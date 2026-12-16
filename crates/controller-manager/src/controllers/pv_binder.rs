use anyhow::{Context, Result};
use rusternetes_common::resources::volume::{
    HostPathType, PersistentVolumeClaimCondition, PersistentVolumeClaimPhase,
    PersistentVolumeClaimStatus, PersistentVolumePhase, PersistentVolumeReclaimPolicy,
};
use rusternetes_common::resources::{
    PersistentVolume, PersistentVolumeClaim, PersistentVolumeStatus, Pod,
};
use rusternetes_common::types::Phase;
use rusternetes_common::Error;
use rusternetes_storage::{build_key, extract_key, Storage, WorkQueue};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::time;
use tracing::{debug, error, info, warn};

pub struct PVBinderController<S: Storage> {
    storage: Arc<S>,
    dynamic_roots: Vec<PathBuf>,
}

impl<S: Storage + 'static> PVBinderController<S> {
    pub fn new(storage: Arc<S>) -> Self {
        Self {
            storage,
            dynamic_roots: vec![
                super::dynamic_provisioner::DEFAULT_DYNAMIC_PV_ROOT.into(),
                // The default before: volumes made there are still reclaimed.
                "/tmp/rusternetes/dynamic-pvs".into(),
            ],
        }
    }

    #[allow(dead_code)]
    pub fn with_dynamic_root(mut self, root: PathBuf) -> Self {
        self.dynamic_roots.push(root);
        self
    }

    pub async fn run(self: Arc<Self>) -> Result<()> {
        use futures::StreamExt;

        info!("Starting PV/PVC Binder Controller");

        let queue = WorkQueue::new();

        let worker_queue = queue.clone();
        let worker_self = Arc::clone(&self);
        tokio::spawn(async move {
            worker_self.worker(worker_queue).await;
        });

        loop {
            self.enqueue_all(&queue).await;

            let prefix = rusternetes_storage::build_prefix("persistentvolumeclaims", None);
            let watch_result = self.storage.watch(&prefix).await;
            let mut watch = match watch_result {
                Ok(w) => w,
                Err(e) => {
                    error!("Failed to establish watch: {}, retrying", e);
                    time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            };
            let mut pods = match self.storage.watch("/registry/pods/").await {
                Ok(watch) => watch,
                Err(e) => {
                    warn!("Failed to establish Pod watch: {e}");
                    time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            };

            let mut resync = tokio::time::interval(std::time::Duration::from_secs(30));
            resync.tick().await;

            let mut watch_broken = false;
            while !watch_broken {
                tokio::select! {
                    event = watch.next() => {
                        match event {
                            Some(Ok(ev)) => {
                                let key = extract_key(&ev);
                                queue.add(key).await;
                            }
                            Some(Err(e)) => {
                                tracing::warn!("Watch error: {}, reconnecting", e);
                                watch_broken = true;
                            }
                            None => {
                                tracing::warn!("Watch stream ended, reconnecting");
                                watch_broken = true;
                            }
                        }
                    }
                    event = pods.next() => {
                        use rusternetes_storage::WatchEvent::{Added, Modified, Deleted};
                        match event {
                            Some(Ok(Added(_, value) | Modified(_, value) | Deleted(_, value))) => {
                                if let Ok(pod) = serde_json::from_str::<Pod>(&value) {
                                    let ns = pod.metadata.namespace.as_deref().unwrap_or("default");
                                    for volume in pod.spec.iter().flat_map(|s| s.volumes.iter().flatten()) {
                                        if let Some(claim) = &volume.persistent_volume_claim {
                                            queue.add(format!("persistentvolumeclaims/{ns}/{}", claim.claim_name)).await;
                                        } else if volume.ephemeral.is_some() {
                                            queue.add(format!("persistentvolumeclaims/{ns}/{}-{}", pod.metadata.name, volume.name)).await;
                                        }
                                    }
                                }
                            }
                            _ => watch_broken = true,
                        }
                    }
                    _ = resync.tick() => {
                        self.enqueue_all(&queue).await;
                    }
                }
            }
        }
    }
    async fn worker(&self, queue: WorkQueue) {
        while let Some(key) = queue.get().await {
            let parts: Vec<&str> = key.splitn(3, '/').collect();
            let (ns, name) = match parts.len() {
                3 => (parts[1], parts[2]),
                _ => {
                    queue.done(&key).await;
                    continue;
                }
            };
            let storage_key = build_key("persistentvolumeclaims", Some(ns), name);
            match self
                .storage
                .get::<PersistentVolumeClaim>(&storage_key)
                .await
            {
                Ok(resource) => {
                    let mut resource = resource;
                    match self.bind_pvc(&mut resource).await {
                        Ok(()) => queue.forget(&key).await,
                        Err(e) => {
                            error!("Failed to reconcile {}: {}", key, e);
                            queue.requeue_rate_limited(key.clone()).await;
                        }
                    }
                }
                Err(_) => {
                    queue.forget(&key).await;
                }
            }
            queue.done(&key).await;
        }
    }

    async fn enqueue_all(&self, queue: &WorkQueue) {
        if let Err(e) = self.reclaim_volumes().await {
            error!("Failed to list persistentvolumes for reclaim: {}", e);
        }

        match self
            .storage
            .list::<PersistentVolumeClaim>("/registry/persistentvolumeclaims/")
            .await
        {
            Ok(items) => {
                for item in &items {
                    let ns = item.metadata.namespace.as_deref().unwrap_or("");
                    let key = format!("persistentvolumeclaims/{}/{}", ns, item.metadata.name);
                    queue.add(key).await;
                }
            }
            Err(e) => {
                error!("Failed to list persistentvolumeclaims for enqueue: {}", e);
            }
        }
    }

    #[allow(dead_code)]
    pub async fn reconcile_all(&self) -> Result<()> {
        self.reclaim_volumes().await?;

        // Get all PVCs
        let pvcs: Vec<PersistentVolumeClaim> = self
            .storage
            .list("/registry/persistentvolumeclaims/")
            .await?;

        for mut pvc in pvcs {
            if let Err(e) = self.bind_pvc(&mut pvc).await {
                error!("Failed to bind PVC {}: {}", pvc.metadata.name, e);
            }
        }

        Ok(())
    }

    async fn reclaim_volumes(&self) -> Result<()> {
        let volumes: Vec<PersistentVolume> =
            self.storage.list("/registry/persistentvolumes/").await?;

        for pv in volumes {
            if let Err(e) = self.reclaim_volume(&pv).await {
                error!("Failed to reclaim PV {}: {}", pv.metadata.name, e);
            }
        }

        Ok(())
    }

    async fn reclaim_volume(&self, pv: &PersistentVolume) -> Result<()> {
        if pv.spec.persistent_volume_reclaim_policy != Some(PersistentVolumeReclaimPolicy::Delete)
            || !pv.status.as_ref().is_some_and(|s| {
                matches!(
                    s.phase,
                    PersistentVolumePhase::Bound | PersistentVolumePhase::Released
                )
            })
            || !pv
                .metadata
                .annotations
                .as_ref()
                .is_some_and(|a| a.contains_key("pv.kubernetes.io/provisioned-by"))
        {
            return Ok(());
        }

        let Some(host_path) = &pv.spec.host_path else {
            return Ok(());
        };
        if host_path.r#type != Some(HostPathType::DirectoryOrCreate) {
            return Ok(());
        }

        let Some(claim) = &pv.spec.claim_ref else {
            return Ok(());
        };
        let (Some(ns), Some(name)) = (&claim.namespace, &claim.name) else {
            return Ok(());
        };

        let claim_key = build_key("persistentvolumeclaims", Some(ns), name);
        match self.storage.get::<PersistentVolumeClaim>(&claim_key).await {
            // A replacement PVC with the same name is not the bound claim.
            Ok(pvc)
                if claim
                    .uid
                    .as_ref()
                    .is_none_or(|uid| *uid == pvc.metadata.uid) =>
            {
                return Ok(());
            }
            Ok(_) | Err(Error::NotFound(_)) => {}
            Err(e) => return Err(e.into()),
        }

        let path = Path::new(&host_path.path);
        let name = &pv.metadata.name;
        // StorageClass parameters and hostPath are API inputs. Only a root
        // configured by the local process may authorize directory removal.
        let managed_root = path
            .parent()
            .filter(|parent| {
                self.dynamic_roots
                    .iter()
                    .any(|root| root.as_path() == *parent)
            })
            .filter(|_| path.file_name() == Some(std::ffi::OsStr::new(name)));

        if let Some(root) = managed_root {
            remove_dynamic_directory(root, path).await?;
        } else {
            warn!("Reclaiming PV {name} without removing unmanaged hostPath {path:?}");
        }

        let key = build_key("persistentvolumes", None, name);
        match self.storage.delete(&key).await {
            Ok(()) | Err(Error::NotFound(_)) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    async fn bind_pvc(&self, pvc: &mut PersistentVolumeClaim) -> Result<()> {
        let pvc_name = &pvc.metadata.name;
        let namespace = pvc.metadata.namespace.as_deref().unwrap_or("default");

        if pvc.metadata.deletion_timestamp.is_some() {
            return Ok(());
        }

        if pvc.spec.volume_name.is_some() {
            return self.reconcile_claim_usage(pvc).await;
        }

        let pvc_spec = &pvc.spec;

        debug!("Looking for PV to bind to PVC {}/{}", namespace, pvc_name);
        debug!(
            "PVC requirements: storage_class={:?}, capacity={:?}, access_modes={:?}",
            pvc_spec.storage_class_name,
            pvc_spec
                .resources
                .requests
                .as_ref()
                .and_then(|r| r.get("storage")),
            pvc_spec.access_modes
        );

        // Get all available PVs.
        //
        // Legacy dynamically-provisioned volumes are named
        // `pvc-<namespace>-<claim>`. Binding used to take the first PV whose
        // class/capacity/access modes matched, so a claim could mount another
        // workload's data directory — even from another namespace when names
        // shared a suffix. Prefer this claim's own PV, never bind another
        // claim's legacy `pvc-...` volume, and keep current `pvc-<uid>` volumes
        // (with explicit ownership labels) binding normally.
        let expected = format!("pvc-{}-{}", namespace, pvc_name);
        let is_uuid_volume = |name: &str| {
            name.strip_prefix("pvc-")
                .is_some_and(|rest| uuid::Uuid::parse_str(rest).is_ok())
        };
        let has_matching_labels = |pv: &PersistentVolume| {
            pv.metadata.labels.as_ref().is_some_and(|labels| {
                labels.get("pvc-name").map(String::as_str) == Some(pvc_name)
                    && labels.get("pvc-namespace").map(String::as_str) == Some(namespace)
                    && labels
                        .get("pvc-uid")
                        .is_none_or(|uid| uid == &pvc.metadata.uid)
            })
        };
        let mut pvs: Vec<PersistentVolume> =
            self.storage.list("/registry/persistentvolumes/").await?;
        pvs.retain(|pv| {
            let name = pv.metadata.name.as_str();
            name == expected
                || !name.starts_with("pvc-")
                || is_uuid_volume(name)
                || has_matching_labels(pv)
        });
        pvs.sort_by_key(|pv| {
            if pv.metadata.name == expected || has_matching_labels(pv) {
                0
            } else {
                1
            }
        });

        debug!("Found {} PVs to check for binding", pvs.len());

        // Find a matching available PV
        for mut pv in pvs {
            debug!("Checking PV {} (storage_class={:?}, capacity={:?}, access_modes={:?}, claim_ref={:?})",
                pv.metadata.name,
                pv.spec.storage_class_name,
                pv.spec.capacity,
                pv.spec.access_modes,
                pv.spec.claim_ref.is_some());

            // Skip if PV is already bound
            if pv.spec.claim_ref.is_some() {
                continue;
            }

            // Dynamically provisioned volumes are created for a particular claim.
            if let Some(labels) = pv.metadata.labels.as_ref().filter(|labels| {
                labels.contains_key("pvc-name")
                    && labels.contains_key("pvc-namespace")
                    && pv
                        .metadata
                        .annotations
                        .as_ref()
                        .is_some_and(|a| a.contains_key("pv.kubernetes.io/provisioned-by"))
            }) {
                if labels.get("pvc-name").map(String::as_str) != Some(pvc_name)
                    || labels.get("pvc-namespace").map(String::as_str) != Some(namespace)
                    || labels
                        .get("pvc-uid")
                        .is_some_and(|uid| uid != &pvc.metadata.uid)
                {
                    continue;
                }
            }

            // Check if PV matches PVC requirements
            let matches = self.pv_matches_pvc(&pv.spec, pvc_spec);
            debug!(
                "PV {} matches PVC requirements: {}",
                pv.metadata.name, matches
            );
            if !matches {
                continue;
            }

            info!(
                "Binding PVC {}/{} to PV {}",
                namespace, pvc_name, pv.metadata.name
            );

            // Clone values we need before mutating pv
            let pv_access_modes = pv.spec.access_modes.clone();
            let pv_capacity = pv.spec.capacity.clone();
            let pv_name = pv.metadata.name.clone();

            // Bind PV to PVC
            pv.spec.claim_ref = Some(
                rusternetes_common::resources::service_account::ObjectReference {
                    kind: Some("PersistentVolumeClaim".to_string()),
                    namespace: Some(namespace.to_string()),
                    name: Some(pvc_name.to_string()),
                    uid: Some(pvc.metadata.uid.clone()),
                    api_version: Some("v1".to_string()),
                    resource_version: None,
                    field_path: None,
                },
            );

            // Update PV status to Bound
            pv.status = Some(PersistentVolumeStatus {
                phase: PersistentVolumePhase::Bound,
                message: None,
                reason: None,
                last_phase_transition_time: None,
            });

            let pv_key = build_key("persistentvolumes", None, &pv_name);
            self.storage.update(&pv_key, &pv).await?;

            // Bind PVC to PV
            pvc.spec.volume_name = Some(pv_name.clone());

            // Update PVC status to Bound
            pvc.status = Some(PersistentVolumeClaimStatus {
                phase: PersistentVolumeClaimPhase::Bound,
                access_modes: Some(pv_access_modes),
                capacity: Some(pv_capacity),
                conditions: None,
                allocated_resources: None,
                allocated_resource_statuses: None,
                resize_status: None,
                current_volume_attributes_class_name: None,
                modify_volume_status: None,
            });

            let pvc_key = build_key("persistentvolumeclaims", Some(namespace), pvc_name);
            let mut saved = self.storage.update(&pvc_key, pvc).await?;

            info!(
                "Successfully bound PVC {}/{} to PV {}",
                namespace, pvc_name, pv.metadata.name
            );
            return self.reconcile_claim_usage(&mut saved).await;
        }

        debug!("No matching PV found for PVC {}/{}", namespace, pvc_name);
        Ok(())
    }

    async fn reconcile_claim_usage(&self, pvc: &mut PersistentVolumeClaim) -> Result<()> {
        let Some(status) = pvc.status.as_mut() else {
            return Ok(());
        };
        if status.phase != PersistentVolumeClaimPhase::Bound {
            return Ok(());
        }

        let namespace = pvc.metadata.namespace.as_deref().unwrap_or("default");
        let prefix = rusternetes_storage::build_prefix("pods", Some(namespace));
        let pods: Vec<Pod> = self.storage.list(&prefix).await?;
        let used =
            pods.iter().any(|pod| {
                if matches!(
                    pod.status.as_ref().and_then(|s| s.phase.as_ref()),
                    Some(Phase::Succeeded | Phase::Failed)
                ) {
                    return false;
                }
                pod.spec
                    .iter()
                    .flat_map(|spec| spec.volumes.iter().flatten())
                    .any(|volume| {
                        volume
                            .persistent_volume_claim
                            .as_ref()
                            .is_some_and(|claim| claim.claim_name == pvc.metadata.name)
                            || (volume.ephemeral.is_some()
                                && format!("{}-{}", pod.metadata.name, volume.name)
                                    == pvc.metadata.name
                                && pvc.metadata.owner_references.iter().flatten().any(|owner| {
                                    owner.kind == "Pod" && owner.uid == pod.metadata.uid
                                }))
                    })
            });

        let (value, reason, message) = if used {
            (
                "False",
                "PodUsingPVC",
                "A pod is currently referencing this PVC",
            )
        } else {
            (
                "True",
                "NoPodsUsingPVC",
                "No pods are currently referencing this PVC",
            )
        };
        let conditions = status.conditions.get_or_insert_with(Vec::new);
        let existing = conditions
            .iter_mut()
            .find(|condition| condition.r#type == "Unused");
        if existing
            .as_ref()
            .is_some_and(|condition| condition.status == value)
        {
            return Ok(());
        }

        let condition = PersistentVolumeClaimCondition {
            r#type: "Unused".into(),
            status: value.into(),
            reason: Some(reason.into()),
            message: Some(message.into()),
            last_transition_time: Some(rusternetes_common::time::k8s_time::format(
                &chrono::Utc::now(),
            )),
            last_probe_time: None,
        };
        if let Some(existing) = existing {
            *existing = condition;
        } else {
            conditions.push(condition);
        }

        let key = build_key(
            "persistentvolumeclaims",
            Some(namespace),
            &pvc.metadata.name,
        );
        self.storage.update(&key, pvc).await?;
        Ok(())
    }

    /// Check if a PV matches the requirements of a PVC
    fn pv_matches_pvc(
        &self,
        pv_spec: &rusternetes_common::resources::PersistentVolumeSpec,
        pvc_spec: &rusternetes_common::resources::PersistentVolumeClaimSpec,
    ) -> bool {
        // Check storage class match
        if pv_spec.storage_class_name.as_deref().unwrap_or("")
            != pvc_spec.storage_class_name.as_deref().unwrap_or("")
        {
            return false;
        }

        // Check capacity
        if let (Some(pv_storage), Some(pvc_storage)) = (
            pv_spec.capacity.get("storage"),
            pvc_spec
                .resources
                .requests
                .as_ref()
                .and_then(|r| r.get("storage")),
        ) {
            // Simple string comparison - in real Kubernetes, this would parse quantities
            // For now, we'll just check if PV storage >= PVC storage
            if !self.storage_sufficient(pv_storage, pvc_storage) {
                return false;
            }
        }

        // Check access modes - PV must support all modes requested by PVC
        for pvc_mode in &pvc_spec.access_modes {
            if !pv_spec.access_modes.contains(pvc_mode) {
                return false;
            }
        }

        true
    }

    /// Check if PV storage is sufficient for PVC
    /// This is a simple string comparison for now
    fn storage_sufficient(&self, pv_storage: &str, pvc_storage: &str) -> bool {
        // Parse the numeric part and unit from storage strings like "10Gi", "5Gi"
        let parse_storage = |s: &str| -> Option<(f64, String)> {
            let numeric_end = s.chars().position(|c| !c.is_numeric() && c != '.')?;
            let (num_str, unit) = s.split_at(numeric_end);
            let num = num_str.parse::<f64>().ok()?;
            Some((num, unit.to_string()))
        };

        match (parse_storage(pv_storage), parse_storage(pvc_storage)) {
            (Some((pv_num, pv_unit)), Some((pvc_num, pvc_unit))) => {
                // Units must match
                if pv_unit != pvc_unit {
                    debug!(
                        "Storage units don't match: PV has {}, PVC needs {}",
                        pv_unit, pvc_unit
                    );
                    return false;
                }
                // PV must have at least as much storage as PVC
                let sufficient = pv_num >= pvc_num;
                debug!(
                    "Storage comparison: PV has {}{}, PVC needs {}{} -> sufficient: {}",
                    pv_num, pv_unit, pvc_num, pvc_unit, sufficient
                );
                sufficient
            }
            _ => {
                debug!(
                    "Failed to parse storage values: PV='{}', PVC='{}'",
                    pv_storage, pvc_storage
                );
                // Fall back to string comparison if parsing fails
                pv_storage >= pvc_storage
            }
        }
    }
}

async fn remove_dynamic_directory(root: &Path, path: &Path) -> Result<()> {
    use std::io::ErrorKind::NotFound;
    use tokio::fs;

    // Never follow a symlink at the root or at the PV directory. remove_dir_all
    // also does not follow symlinks inside the volume.
    let root_info = match fs::symlink_metadata(root).await {
        Ok(info) => info,
        Err(e) if e.kind() == NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    let path_info = match fs::symlink_metadata(path).await {
        Ok(info) => info,
        Err(e) if e.kind() == NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };

    if !root_info.is_dir() || !path_info.is_dir() {
        warn!("Not removing PV directory {path:?}: path or root is not a plain directory");
        return Ok(());
    }

    let canonical_root = fs::canonicalize(root).await?;
    let canonical_path = fs::canonicalize(path).await?;
    if canonical_root != root || canonical_path != path {
        warn!("Not removing PV directory {path:?}: it does not resolve inside {root:?}");
        return Ok(());
    }

    match fs::remove_dir_all(&canonical_path).await {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == NotFound => Ok(()),
        Err(e) => Err(e).with_context(|| format!("remove PV directory {path:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusternetes_storage::memory::MemoryStorage;

    #[tokio::test]
    async fn bound_pvc_unused_condition_tracks_live_pods_and_preserves_other_conditions() {
        let storage = Arc::new(rusternetes_storage::MemoryStorage::new());
        let controller = PVBinderController::new(storage.clone());
        let key = "/registry/persistentvolumeclaims/default/claim";
        let mut claim: PersistentVolumeClaim = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "PersistentVolumeClaim",
            "metadata": {"name": "claim", "namespace": "default"},
            "spec": {"volumeName": "volume", "accessModes": ["ReadWriteOnce"], "resources": {}},
            "status": {"phase": "Bound", "conditions": [{"type": "Resizing", "status": "True"}]}
        }))
        .unwrap();
        storage.create(key, &claim).await.unwrap();

        controller.bind_pvc(&mut claim).await.unwrap();
        let read_conditions = |pvc: PersistentVolumeClaim| pvc.status.unwrap().conditions.unwrap();
        let unused = read_conditions(storage.get(key).await.unwrap());
        assert_eq!(unused[1].status, "True");
        assert_eq!(unused[0].r#type, "Resizing");

        let pod_key = "/registry/pods/default/pod";
        let pod = serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "pod", "namespace": "default"},
            "spec": {
                "containers": [{"name": "test", "image": "pause"}],
                "volumes": [{"name": "volume", "persistentVolumeClaim": {"claimName": "claim"}}]
            }
        });
        storage.create(pod_key, &pod).await.unwrap();
        let mut claim = storage.get(key).await.unwrap();

        controller.bind_pvc(&mut claim).await.unwrap();
        let used = read_conditions(storage.get(key).await.unwrap());
        assert_eq!(used[1].status, "False");

        let mut pod: serde_json::Value = storage.get(pod_key).await.unwrap();
        pod["status"] = serde_json::json!({"phase": "Succeeded"});
        storage.update(pod_key, &pod).await.unwrap();
        let mut claim = storage.get(key).await.unwrap();

        controller.bind_pvc(&mut claim).await.unwrap();
        let unused_again = read_conditions(storage.get(key).await.unwrap());
        assert_eq!(unused_again[1].reason.as_deref(), Some("NoPodsUsingPVC"));
        assert!(unused_again[1].last_transition_time.is_some());
    }

    /// Volumes of the default class are reclaimed where it puts them now,
    /// and where it put them before (/tmp/rusternetes/dynamic-pvs).
    #[test]
    fn default_and_former_dynamic_roots_are_managed() {
        let binder = PVBinderController::new(Arc::new(MemoryStorage::new()));
        for root in [
            super::super::dynamic_provisioner::DEFAULT_DYNAMIC_PV_ROOT,
            "/var/lib/rusternetes/dynamic-pvs",
            "/tmp/rusternetes/dynamic-pvs",
        ] {
            assert!(
                binder.dynamic_roots.iter().any(|r| r == Path::new(root)),
                "{root} is not a managed root"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn reclaim_does_not_remove_unmanaged_directories() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let managed = root.join("volumes-persistent");
        let outside = root.join("outside");
        let target = outside.join("pvc-data");
        std::fs::create_dir_all(&managed).unwrap();
        std::fs::create_dir_all(&target).unwrap();
        std::fs::write(target.join("data"), "keep").unwrap();
        symlink(&target, managed.join("pvc-data")).unwrap();
        let alias = root.join("alias");
        symlink(&root, &alias).unwrap();

        let storage = Arc::new(MemoryStorage::new());
        let binder = PVBinderController::new(storage.clone())
            .with_dynamic_root(managed.clone())
            .with_dynamic_root(alias.join("outside"));
        let key = "/registry/persistentvolumes/pvc-data";

        for path in [
            target.clone(),
            managed.join("pvc-data"),
            alias.join("outside/pvc-data"),
        ] {
            let pv: PersistentVolume = serde_json::from_value(serde_json::json!({
                "apiVersion": "v1",
                "kind": "PersistentVolume",
                "metadata": {
                    "name": "pvc-data",
                    "annotations": {"pv.kubernetes.io/provisioned-by": "rusternetes.io/hostpath"}
                },
                "spec": {
                    "capacity": {"storage": "1Gi"},
                    "accessModes": ["ReadWriteOnce"],
                    "persistentVolumeReclaimPolicy": "Delete",
                    "claimRef": {"name": "removed", "namespace": "demo"},
                    "hostPath": {"path": path, "type": "DirectoryOrCreate"}
                },
                "status": {"phase": "Released"}
            }))
            .unwrap();
            storage.create(key, &pv).await.unwrap();

            binder.reconcile_all().await.unwrap();

            assert!(target.join("data").is_file());
            assert!(matches!(
                storage.get::<PersistentVolume>(key).await,
                Err(Error::NotFound(_))
            ));
        }
    }

    #[tokio::test]
    async fn retain_policy_pv_and_directory_are_preserved_when_pvc_is_deleted() {
        let temp = tempfile::tempdir().unwrap();
        let managed = temp
            .path()
            .canonicalize()
            .unwrap()
            .join("volumes-persistent");
        let volume = managed.join("pvc-retain");
        std::fs::create_dir_all(&volume).unwrap();
        std::fs::write(volume.join("data"), "keep").unwrap();

        let storage = Arc::new(MemoryStorage::new());
        let binder = PVBinderController::new(storage.clone()).with_dynamic_root(managed);
        let pv_key = "/registry/persistentvolumes/pvc-retain";
        let claim_key = "/registry/persistentvolumeclaims/demo/keep-data";

        let pv: PersistentVolume = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "PersistentVolume",
            "metadata": {
                "name": "pvc-retain",
                "annotations": {"pv.kubernetes.io/provisioned-by": "rusternetes.io/hostpath"},
                "labels": {"pvc-name": "keep-data", "pvc-namespace": "demo", "pvc-uid": "retain-claim"}
            },
            "spec": {
                "capacity": {"storage": "1Gi"},
                "accessModes": ["ReadWriteOnce"],
                "persistentVolumeReclaimPolicy": "Retain",
                "storageClassName": "local",
                "hostPath": {"path": volume, "type": "DirectoryOrCreate"}
            },
            "status": {"phase": "Available"}
        }))
        .unwrap();
        let claim: PersistentVolumeClaim = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "PersistentVolumeClaim",
            "metadata": {"name": "keep-data", "namespace": "demo", "uid": "retain-claim"},
            "spec": {
                "accessModes": ["ReadWriteOnce"],
                "resources": {"requests": {"storage": "1Gi"}},
                "storageClassName": "local"
            }
        }))
        .unwrap();

        storage.create(pv_key, &pv).await.unwrap();
        storage.create(claim_key, &claim).await.unwrap();
        binder.reconcile_all().await.unwrap();

        let bound_pv: PersistentVolume = storage.get(pv_key).await.unwrap();
        assert_eq!(
            bound_pv.status.as_ref().unwrap().phase,
            PersistentVolumePhase::Bound
        );

        storage.delete(claim_key).await.unwrap();
        binder.reconcile_all().await.unwrap();

        assert!(volume.join("data").is_file());
        assert!(storage.get::<PersistentVolume>(pv_key).await.is_ok());
    }

    #[tokio::test]
    async fn legacy_pv_never_binds_across_namespaces_even_with_same_claim_suffix() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = PVBinderController::new(storage.clone());
        let other_pv: PersistentVolume = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "PersistentVolume",
            "metadata": {"name": "pvc-ns-b-data"},
            "spec": {
                "capacity": {"storage": "1Gi"},
                "accessModes": ["ReadWriteOnce"],
                "storageClassName": "local",
                "hostPath": {"path": "/var/lib/rusternetes/volumes/pvc-ns-b-data"}
            }
        }))
        .unwrap();
        let own_pv: PersistentVolume = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "PersistentVolume",
            "metadata": {"name": "pvc-ns-a-data"},
            "spec": {
                "capacity": {"storage": "1Gi"},
                "accessModes": ["ReadWriteOnce"],
                "storageClassName": "local",
                "hostPath": {"path": "/var/lib/rusternetes/volumes/pvc-ns-a-data"}
            }
        }))
        .unwrap();
        let mut claim: PersistentVolumeClaim = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "PersistentVolumeClaim",
            "metadata": {"name": "data", "namespace": "ns-a"},
            "spec": {
                "accessModes": ["ReadWriteOnce"],
                "resources": {"requests": {"storage": "1Gi"}},
                "storageClassName": "local"
            }
        }))
        .unwrap();
        storage
            .create("/registry/persistentvolumes/pvc-ns-b-data", &other_pv)
            .await
            .unwrap();
        storage
            .create("/registry/persistentvolumes/pvc-ns-a-data", &own_pv)
            .await
            .unwrap();
        storage
            .create("/registry/persistentvolumeclaims/ns-a/data", &claim)
            .await
            .unwrap();

        controller.bind_pvc(&mut claim).await.unwrap();
        assert_eq!(claim.spec.volume_name.as_deref(), Some("pvc-ns-a-data"));
    }

    #[test]
    fn test_storage_comparison() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = PVBinderController::new(storage);

        assert!(controller.storage_sufficient("10Gi", "5Gi"));
        assert!(controller.storage_sufficient("10Gi", "10Gi"));
        assert!(!controller.storage_sufficient("5Gi", "10Gi"));
        assert!(controller.storage_sufficient("100Mi", "50Mi"));
        assert!(!controller.storage_sufficient("50Mi", "100Mi"));
    }

    #[tokio::test]
    async fn dynamically_provisioned_volume_does_not_bind_another_claim() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = PVBinderController::new(storage.clone());
        let pv: PersistentVolume = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "PersistentVolume",
            "metadata": {
                "name": "pvc-demo-one",
                "annotations": {"pv.kubernetes.io/provisioned-by": "demo.example.io"},
                "labels": {"provisioner": "demo.example.io", "pvc-namespace": "demo", "pvc-name": "one"}
            },
            "spec": {
                "capacity": {"storage": "1Gi"},
                "accessModes": ["ReadWriteOnce"],
                "storageClassName": "demo-local",
                "hostPath": {"path": "/var/lib/rusternetes/volumes/pvc-demo-one"}
            }
        }))
        .unwrap();
        let mut wrong_claim: PersistentVolumeClaim = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "PersistentVolumeClaim",
            "metadata": {"name": "two", "namespace": "demo"},
            "spec": {
                "accessModes": ["ReadWriteOnce"],
                "resources": {"requests": {"storage": "1Gi"}},
                "storageClassName": "demo-local"
            }
        }))
        .unwrap();
        storage
            .create("/registry/persistentvolumes/pvc-demo-one", &pv)
            .await
            .unwrap();
        storage
            .create("/registry/persistentvolumeclaims/demo/two", &wrong_claim)
            .await
            .unwrap();

        controller.bind_pvc(&mut wrong_claim).await.unwrap();

        assert!(wrong_claim.spec.volume_name.is_none());

        let mut external_pv = pv;
        external_pv.metadata.name = "external".to_string();
        external_pv.metadata.labels = Some(std::collections::HashMap::from([(
            "app".to_string(),
            "external".to_string(),
        )]));
        external_pv.spec.storage_class_name = None;
        storage
            .create("/registry/persistentvolumes/external", &external_pv)
            .await
            .unwrap();

        controller.bind_pvc(&mut wrong_claim).await.unwrap();

        assert!(wrong_claim.spec.volume_name.is_none());

        external_pv.spec.storage_class_name = Some("demo-local".to_string());
        storage
            .update("/registry/persistentvolumes/external", &external_pv)
            .await
            .unwrap();
        controller.bind_pvc(&mut wrong_claim).await.unwrap();

        assert_eq!(wrong_claim.spec.volume_name.as_deref(), Some("external"));
    }
}

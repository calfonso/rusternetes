use chrono::{DateTime, Utc};
use rusternetes_common::resources::{
    IntOrString, Pod, PodDisruptionBudget, PodDisruptionBudgetStatus,
};
use rusternetes_common::types::LabelSelector;
use rusternetes_storage::{build_key, build_prefix, extract_key, Storage, WorkQueue};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, error, info, warn};

/// Kubernetes DeletionTimeout (2 minutes) — how long a pod remains in
/// `status.disruptedPods` waiting for its deletion to be observed.
/// K8s ref: pkg/controller/disruption/disruption.go — DeletionTimeout
const DELETION_TIMEOUT_SECS: i64 = 120;

pub struct PodDisruptionBudgetController<S: Storage> {
    storage: Arc<S>,
}

impl<S: Storage + 'static> PodDisruptionBudgetController<S> {
    pub fn new(storage: Arc<S>) -> Self {
        Self { storage }
    }

    pub async fn run(self: Arc<Self>) -> rusternetes_common::Result<()> {
        use futures::StreamExt;

        info!("Starting PodDisruptionBudget controller");

        let queue = WorkQueue::new();

        let worker_queue = queue.clone();
        let worker_self = Arc::clone(&self);
        tokio::spawn(async move {
            worker_self.worker(worker_queue).await;
        });

        loop {
            self.enqueue_all(&queue).await;

            let prefix = build_prefix("poddisruptionbudgets", None);
            let watch_result = self.storage.watch(&prefix).await;
            let mut watch = match watch_result {
                Ok(w) => w,
                Err(e) => {
                    error!("Failed to establish watch: {}, retrying", e);
                    tokio::time::sleep(tokio::time::Duration::from_secs(30)).await;
                    continue;
                }
            };

            let pods_prefix = build_prefix("pods", None);
            let mut pod_watch = self.storage.watch(&pods_prefix).await.ok();

            let mut resync = tokio::time::interval(std::time::Duration::from_secs(10));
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
                                warn!("Watch error: {}, reconnecting", e);
                                watch_broken = true;
                            }
                            None => {
                                warn!("Watch stream ended, reconnecting");
                                watch_broken = true;
                            }
                        }
                    }
                    pod_event = async {
                        match &mut pod_watch {
                            Some(pw) => pw.next().await,
                            None => std::future::pending().await,
                        }
                    } => {
                        match pod_event {
                            Some(Ok(ev)) => {
                                let pod_key = extract_key(&ev);
                                let parts: Vec<&str> = pod_key.splitn(3, '/').collect();
                                if parts.len() == 3 {
                                    self.enqueue_namespace(&queue, parts[1]).await;
                                }
                            }
                            Some(Err(_)) | None => {
                                pod_watch = None;
                            }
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
            let storage_key = build_key("poddisruptionbudgets", Some(ns), name);
            match self.storage.get::<PodDisruptionBudget>(&storage_key).await {
                Ok(resource) => match self.reconcile_pdb(&resource).await {
                    Ok(()) => queue.forget(&key).await,
                    Err(e) => {
                        error!("Failed to reconcile {}: {}", key, e);
                        queue.requeue_rate_limited(key.clone()).await;
                    }
                },
                Err(_) => {
                    // Resource was deleted — nothing to reconcile
                    queue.forget(&key).await;
                }
            }
            queue.done(&key).await;
        }
    }

    async fn enqueue_namespace(&self, queue: &WorkQueue, namespace: &str) {
        let prefix = build_prefix("poddisruptionbudgets", Some(namespace));
        if let Ok(items) = self.storage.list::<PodDisruptionBudget>(&prefix).await {
            for item in &items {
                let ns = item.metadata.namespace.as_deref().unwrap_or(namespace);
                queue
                    .add(format!(
                        "poddisruptionbudgets/{}/{}",
                        ns, item.metadata.name
                    ))
                    .await;
            }
        }
    }

    async fn enqueue_all(&self, queue: &WorkQueue) {
        match self
            .storage
            .list::<PodDisruptionBudget>("/registry/poddisruptionbudgets/")
            .await
        {
            Ok(items) => {
                for item in &items {
                    let key = {
                        let ns = item.metadata.namespace.as_deref().unwrap_or("");
                        format!("poddisruptionbudgets/{}/{}", ns, item.metadata.name)
                    };
                    queue.add(key).await;
                }
            }
            Err(e) => {
                error!("Failed to list poddisruptionbudgets for enqueue: {}", e);
            }
        }
    }

    #[allow(dead_code)]
    pub async fn reconcile_all(&self) -> rusternetes_common::Result<()> {
        debug!("Reconciling all PodDisruptionBudgets");

        // Get all PDBs
        let prefix = build_prefix("poddisruptionbudgets", None);
        let pdbs: Vec<PodDisruptionBudget> = self.storage.list(&prefix).await?;

        for pdb in pdbs {
            if let Err(e) = self.reconcile_pdb(&pdb).await {
                warn!("Failed to reconcile PDB {}: {}", pdb.metadata.name, e);
            }
        }

        Ok(())
    }

    async fn reconcile_pdb(&self, pdb: &PodDisruptionBudget) -> rusternetes_common::Result<()> {
        let namespace = pdb.metadata.namespace.as_deref().unwrap_or("default");

        debug!(
            "Reconciling PodDisruptionBudget: {}/{}",
            namespace, pdb.metadata.name
        );

        // 1. Find all pods matching the selector in the PDB's namespace
        let pods_prefix = build_prefix("pods", Some(namespace));
        let all_pods: Vec<Pod> = self.storage.list(&pods_prefix).await?;

        // 2. Filter pods that match the PDB selector
        let matching_pods: Vec<Pod> = all_pods
            .into_iter()
            .filter(|p| self.pod_matches_selector(p, &pdb.spec.selector))
            .collect();

        // 3. Reconcile status.disruptedPods (K8s buildDisruptedPodMap)
        // Keep pods that still exist, have not yet been marked for deletion,
        // and were disrupted within the 2-minute DeletionTimeout.
        let now = Utc::now();
        let active_disrupted = self.build_disrupted_pod_map(&matching_pods, pdb, now);

        // 4. Count healthy vs unhealthy pods (K8s countHealthyPods)
        // Pods in disruptedPods or marked for deletion are not counted as healthy.
        let total_pods = matching_pods.len() as i32;
        let healthy_pods = matching_pods
            .iter()
            .filter(|p| {
                p.metadata.deletion_timestamp.is_none()
                    && !active_disrupted.contains_key(&p.metadata.name)
                    && self.is_pod_healthy(p)
            })
            .count() as i32;
        let disrupted_pods = (!active_disrupted.is_empty()).then_some(active_disrupted);

        debug!(
            "PDB {}/{}: total={}, healthy={}",
            namespace, pdb.metadata.name, total_pods, healthy_pods
        );

        // 5. Calculate desired_healthy based on min_available or max_unavailable
        let desired_healthy = self.calculate_desired_healthy(pdb, total_pods)?;

        // 6. Calculate disruptions_allowed
        //
        // A budget that is already breached allows no further disruption; it does
        // not allow a negative number of them. Consumers read this as a count —
        // the eviction handler in `pod_subresources` denies eviction on any value
        // <= 0, and users see it as ALLOWED DISRUPTIONS.
        //
        // K8s ref: pkg/controller/disruption/disruption.go — updatePdbStatus:
        //   disruptionsAllowed := currentHealthy - desiredHealthy
        //   if expectedCount <= 0 || disruptionsAllowed <= 0 {
        //       disruptionsAllowed = 0
        //   }
        let disruptions_allowed = if total_pods <= 0 {
            0
        } else {
            (healthy_pods - desired_healthy).max(0)
        };

        debug!(
            "PDB {}/{}: desired_healthy={}, disruptions_allowed={}",
            namespace, pdb.metadata.name, desired_healthy, disruptions_allowed
        );

        // 7. Build desired status
        let new_status = PodDisruptionBudgetStatus {
            current_healthy: healthy_pods,
            desired_healthy,
            disruptions_allowed,
            expected_pods: total_pods,
            observed_generation: pdb.metadata.generation,
            conditions: pdb.status.as_ref().and_then(|s| s.conditions.clone()),
            disrupted_pods,
        };

        // Only write if status actually changed to avoid unnecessary storage writes.
        // Use the reconciled PDB's resourceVersion so concurrent /status PUT or PATCH
        // updates are never overwritten with stale disruptedPods; on conflict the worker
        // requeues and reconciles the fresh object.
        if pdb.status.as_ref() != Some(&new_status) {
            let key = build_key("poddisruptionbudgets", Some(namespace), &pdb.metadata.name);
            let mut updated_pdb = pdb.clone();
            updated_pdb.status = Some(new_status);
            self.storage.update(&key, &updated_pdb).await?;
        }

        Ok(())
    }

    fn build_disrupted_pod_map(
        &self,
        matching_pods: &[Pod],
        pdb: &PodDisruptionBudget,
        now: DateTime<Utc>,
    ) -> HashMap<String, DateTime<Utc>> {
        let Some(existing) = pdb.status.as_ref().and_then(|s| s.disrupted_pods.as_ref()) else {
            return HashMap::new();
        };

        let mut active = HashMap::new();
        for (pod_name, disrupted_at) in existing {
            let Some(pod) = matching_pods.iter().find(|p| &p.metadata.name == pod_name) else {
                continue;
            };
            if pod.metadata.deletion_timestamp.is_some() {
                continue;
            }
            if now.signed_duration_since(*disrupted_at)
                > chrono::Duration::seconds(DELETION_TIMEOUT_SECS)
            {
                continue;
            }
            active.insert(pod_name.clone(), *disrupted_at);
        }

        active
    }

    /// Calculate desired_healthy based on min_available or max_unavailable
    fn calculate_desired_healthy(
        &self,
        pdb: &PodDisruptionBudget,
        total_pods: i32,
    ) -> rusternetes_common::Result<i32> {
        if let Some(ref min_available) = pdb.spec.min_available {
            // Use min_available (either int or percentage)
            match min_available {
                IntOrString::Int(value) => Ok(*value),
                IntOrString::String(s) => {
                    // Parse percentage (e.g., "50%")
                    if let Some(stripped) = s.strip_suffix('%') {
                        let percentage: f64 = stripped.parse().map_err(|_| {
                            rusternetes_common::Error::InvalidResource(format!(
                                "Invalid percentage in minAvailable: {}",
                                s
                            ))
                        })?;
                        let desired = ((total_pods as f64) * (percentage / 100.0)).ceil() as i32;
                        Ok(desired)
                    } else {
                        Err(rusternetes_common::Error::InvalidResource(format!(
                            "Invalid minAvailable string format: {}",
                            s
                        )))
                    }
                }
            }
        } else if let Some(ref max_unavailable) = pdb.spec.max_unavailable {
            // Use max_unavailable (either int or percentage)
            let max_unavailable_count = match max_unavailable {
                IntOrString::Int(value) => *value,
                IntOrString::String(s) => {
                    // Parse percentage (e.g., "20%")
                    if let Some(stripped) = s.strip_suffix('%') {
                        let percentage: f64 = stripped.parse().map_err(|_| {
                            rusternetes_common::Error::InvalidResource(format!(
                                "Invalid percentage in maxUnavailable: {}",
                                s
                            ))
                        })?;
                        ((total_pods as f64) * (percentage / 100.0)).floor() as i32
                    } else {
                        return Err(rusternetes_common::Error::InvalidResource(format!(
                            "Invalid maxUnavailable string format: {}",
                            s
                        )));
                    }
                }
            };
            // desired_healthy = total - max_unavailable, floored at 0.
            // maxUnavailable may legitimately exceed the pod count — it means
            // every pod is disposable — and a count of pods cannot be negative.
            //
            // K8s ref: pkg/controller/disruption/disruption.go:
            //   desiredHealthy = expectedCount - int32(maxUnavailable)
            //   if desiredHealthy < 0 {
            //       desiredHealthy = 0
            //   }
            Ok((total_pods - max_unavailable_count).max(0))
        } else {
            // No min_available or max_unavailable specified - invalid PDB
            Err(rusternetes_common::Error::InvalidResource(
                "PodDisruptionBudget must specify either minAvailable or maxUnavailable"
                    .to_string(),
            ))
        }
    }

    /// Check if a pod is healthy (Running and Ready)
    fn is_pod_healthy(&self, pod: &Pod) -> bool {
        // Check if pod is in Running phase
        let is_running = pod
            .status
            .as_ref()
            .map(|s| matches!(s.phase, Some(rusternetes_common::types::Phase::Running)))
            .unwrap_or(false);

        if !is_running {
            return false;
        }

        // Check if pod has Ready condition set to True
        // For simplicity, we'll consider a pod ready if it's Running
        // In a full implementation, we'd check pod.status.conditions for Ready=True
        true
    }

    /// Check if a pod matches the PDB selector
    fn pod_matches_selector(&self, pod: &Pod, selector: &LabelSelector) -> bool {
        let pod_labels = match &pod.metadata.labels {
            Some(labels) => labels,
            None => return false,
        };

        // Check match_labels
        if let Some(match_labels) = &selector.match_labels {
            for (key, value) in match_labels {
                if pod_labels.get(key) != Some(value) {
                    return false;
                }
            }
        }

        // Check match_expressions
        if let Some(match_expressions) = &selector.match_expressions {
            for expr in match_expressions {
                if !self.pod_matches_expression(pod_labels, expr) {
                    return false;
                }
            }
        }

        true
    }

    /// Check if pod labels satisfy a single label selector expression
    fn pod_matches_expression(
        &self,
        pod_labels: &std::collections::HashMap<String, String>,
        expr: &rusternetes_common::types::LabelSelectorRequirement,
    ) -> bool {
        let label_value = pod_labels.get(&expr.key);
        let empty_vec = vec![];

        match expr.operator.as_str() {
            "In" => {
                let values = expr.values.as_ref().unwrap_or(&empty_vec);
                label_value.map(|v| values.contains(v)).unwrap_or(false)
            }
            "NotIn" => {
                let values = expr.values.as_ref().unwrap_or(&empty_vec);
                label_value.map(|v| !values.contains(v)).unwrap_or(true)
            }
            "Exists" => label_value.is_some(),
            "DoesNotExist" => label_value.is_none(),
            _ => {
                warn!("Unknown label selector operator: {}", expr.operator);
                false
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusternetes_common::resources::{Container, IntOrString, PodDisruptionBudgetSpec, PodSpec};
    use rusternetes_common::types::{ObjectMeta, Phase, TypeMeta};
    use rusternetes_storage::MemoryStorage;
    use std::collections::HashMap;

    #[tokio::test]
    async fn test_calculate_desired_healthy_min_available_int() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = PodDisruptionBudgetController::new(storage);

        let spec = PodDisruptionBudgetSpec {
            min_available: Some(IntOrString::Int(3)),
            max_unavailable: None,
            selector: LabelSelector {
                match_labels: Some(HashMap::new()),
                match_expressions: None,
            },
            unhealthy_pod_eviction_policy: None,
        };

        let pdb = PodDisruptionBudget::new("test-pdb", "default", spec);
        let desired = controller.calculate_desired_healthy(&pdb, 5).unwrap();
        assert_eq!(desired, 3);
    }

    #[tokio::test]
    async fn test_calculate_desired_healthy_min_available_percentage() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = PodDisruptionBudgetController::new(storage);

        let spec = PodDisruptionBudgetSpec {
            min_available: Some(IntOrString::String("50%".to_string())),
            max_unavailable: None,
            selector: LabelSelector {
                match_labels: Some(HashMap::new()),
                match_expressions: None,
            },
            unhealthy_pod_eviction_policy: None,
        };

        let pdb = PodDisruptionBudget::new("test-pdb", "default", spec);
        let desired = controller.calculate_desired_healthy(&pdb, 10).unwrap();
        assert_eq!(desired, 5); // 50% of 10 = 5
    }

    #[tokio::test]
    async fn test_calculate_desired_healthy_max_unavailable_int() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = PodDisruptionBudgetController::new(storage);

        let spec = PodDisruptionBudgetSpec {
            min_available: None,
            max_unavailable: Some(IntOrString::Int(2)),
            selector: LabelSelector {
                match_labels: Some(HashMap::new()),
                match_expressions: None,
            },
            unhealthy_pod_eviction_policy: None,
        };

        let pdb = PodDisruptionBudget::new("test-pdb", "default", spec);
        let desired = controller.calculate_desired_healthy(&pdb, 5).unwrap();
        assert_eq!(desired, 3); // 5 - 2 = 3
    }

    #[tokio::test]
    async fn test_calculate_desired_healthy_max_unavailable_exceeding_pod_count() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = PodDisruptionBudgetController::new(storage);

        // maxUnavailable above the pod count means every pod is disposable, so
        // the number that must stay healthy is 0 — never a negative count.
        for (max_unavailable, total_pods) in [(5, 3), (1, 0), (100, 1)] {
            let spec = PodDisruptionBudgetSpec {
                min_available: None,
                max_unavailable: Some(IntOrString::Int(max_unavailable)),
                selector: LabelSelector {
                    match_labels: Some(HashMap::new()),
                    match_expressions: None,
                },
                unhealthy_pod_eviction_policy: None,
            };

            let pdb = PodDisruptionBudget::new("test-pdb", "default", spec);
            let desired = controller
                .calculate_desired_healthy(&pdb, total_pods)
                .unwrap();

            assert_eq!(
                desired, 0,
                "maxUnavailable={max_unavailable} over {total_pods} pods"
            );
        }
    }

    #[tokio::test]
    async fn test_pod_matches_selector() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = PodDisruptionBudgetController::new(storage);

        let mut pod = Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new("test-pod"),
            spec: Some(PodSpec {
                containers: vec![Container {
                    name: "test".to_string(),
                    image: "nginx".to_string(),
                    image_pull_policy: None,
                    command: None,
                    args: None,
                    ports: None,
                    env: None,
                    volume_mounts: None,
                    liveness_probe: None,
                    readiness_probe: None,
                    startup_probe: None,
                    resources: None,
                    working_dir: None,
                    security_context: None,
                    restart_policy: None,
                    resize_policy: None,
                    lifecycle: None,
                    termination_message_path: None,
                    termination_message_policy: None,
                    stdin: None,
                    stdin_once: None,
                    tty: None,
                    env_from: None,
                    volume_devices: None,
                }],
                init_containers: None,
                restart_policy: None,
                node_selector: None,
                node_name: None,
                volumes: None,
                affinity: None,
                tolerations: None,
                service_account_name: None,
                service_account: None,
                priority: None,
                priority_class_name: None,
                hostname: None,
                subdomain: None,
                host_network: None,
                host_pid: None,
                host_ipc: None,
                automount_service_account_token: None,
                ephemeral_containers: None,
                overhead: None,
                scheduler_name: None,
                topology_spread_constraints: None,
                resource_claims: None,
                active_deadline_seconds: None,
                dns_policy: None,
                dns_config: None,
                security_context: None,
                image_pull_secrets: None,
                share_process_namespace: None,
                readiness_gates: None,
                runtime_class_name: None,
                enable_service_links: None,
                preemption_policy: None,
                host_users: None,
                set_hostname_as_fqdn: None,
                termination_grace_period_seconds: None,
                host_aliases: None,
                os: None,
                scheduling_gates: None,
                resources: None,
            }),
            status: None,
        };

        pod.metadata.labels = Some(HashMap::from([
            ("app".to_string(), "web".to_string()),
            ("tier".to_string(), "frontend".to_string()),
        ]));

        let selector = LabelSelector {
            match_labels: Some(HashMap::from([("app".to_string(), "web".to_string())])),
            match_expressions: None,
        };

        assert!(controller.pod_matches_selector(&pod, &selector));

        let selector_no_match = LabelSelector {
            match_labels: Some(HashMap::from([("app".to_string(), "api".to_string())])),
            match_expressions: None,
        };

        assert!(!controller.pod_matches_selector(&pod, &selector_no_match));
    }

    #[tokio::test]
    async fn test_pod_matches_expression_in() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = PodDisruptionBudgetController::new(storage);

        let labels = HashMap::from([("env".to_string(), "prod".to_string())]);

        let matching = rusternetes_common::types::LabelSelectorRequirement {
            key: "env".to_string(),
            operator: "In".to_string(),
            values: Some(vec!["prod".to_string(), "staging".to_string()]),
        };
        assert!(controller.pod_matches_expression(&labels, &matching));

        let non_matching = rusternetes_common::types::LabelSelectorRequirement {
            key: "env".to_string(),
            operator: "In".to_string(),
            values: Some(vec!["dev".to_string()]),
        };
        assert!(!controller.pod_matches_expression(&labels, &non_matching));

        let missing_key = rusternetes_common::types::LabelSelectorRequirement {
            key: "missing".to_string(),
            operator: "In".to_string(),
            values: Some(vec!["prod".to_string()]),
        };
        assert!(!controller.pod_matches_expression(&labels, &missing_key));
    }

    #[tokio::test]
    async fn test_pod_matches_expression_not_in() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = PodDisruptionBudgetController::new(storage);

        let labels = HashMap::from([("env".to_string(), "prod".to_string())]);

        let matching = rusternetes_common::types::LabelSelectorRequirement {
            key: "env".to_string(),
            operator: "NotIn".to_string(),
            values: Some(vec!["dev".to_string()]),
        };
        assert!(controller.pod_matches_expression(&labels, &matching));

        let non_matching = rusternetes_common::types::LabelSelectorRequirement {
            key: "env".to_string(),
            operator: "NotIn".to_string(),
            values: Some(vec!["prod".to_string()]),
        };
        assert!(!controller.pod_matches_expression(&labels, &non_matching));

        // A missing key trivially satisfies NotIn.
        let missing_key = rusternetes_common::types::LabelSelectorRequirement {
            key: "missing".to_string(),
            operator: "NotIn".to_string(),
            values: Some(vec!["prod".to_string()]),
        };
        assert!(controller.pod_matches_expression(&labels, &missing_key));
    }

    #[tokio::test]
    async fn test_pod_matches_expression_exists() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = PodDisruptionBudgetController::new(storage);

        let labels = HashMap::from([("env".to_string(), "prod".to_string())]);

        let present = rusternetes_common::types::LabelSelectorRequirement {
            key: "env".to_string(),
            operator: "Exists".to_string(),
            values: None,
        };
        assert!(controller.pod_matches_expression(&labels, &present));

        let absent = rusternetes_common::types::LabelSelectorRequirement {
            key: "missing".to_string(),
            operator: "Exists".to_string(),
            values: None,
        };
        assert!(!controller.pod_matches_expression(&labels, &absent));
    }

    #[tokio::test]
    async fn test_pod_matches_expression_does_not_exist() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = PodDisruptionBudgetController::new(storage);

        let labels = HashMap::from([("env".to_string(), "prod".to_string())]);

        let absent = rusternetes_common::types::LabelSelectorRequirement {
            key: "missing".to_string(),
            operator: "DoesNotExist".to_string(),
            values: None,
        };
        assert!(controller.pod_matches_expression(&labels, &absent));

        let present = rusternetes_common::types::LabelSelectorRequirement {
            key: "env".to_string(),
            operator: "DoesNotExist".to_string(),
            values: None,
        };
        assert!(!controller.pod_matches_expression(&labels, &present));
    }

    #[tokio::test]
    async fn test_pod_matches_selector_combined_labels_and_expressions() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = PodDisruptionBudgetController::new(storage);

        let pod = Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta {
                labels: Some(HashMap::from([
                    ("app".to_string(), "web".to_string()),
                    ("env".to_string(), "prod".to_string()),
                ])),
                ..ObjectMeta::new("test-pod")
            },
            spec: None,
            status: None,
        };

        // matchLabels and matchExpressions both satisfied.
        let selector = LabelSelector {
            match_labels: Some(HashMap::from([("app".to_string(), "web".to_string())])),
            match_expressions: Some(vec![rusternetes_common::types::LabelSelectorRequirement {
                key: "env".to_string(),
                operator: "In".to_string(),
                values: Some(vec!["prod".to_string(), "staging".to_string()]),
            }]),
        };
        assert!(controller.pod_matches_selector(&pod, &selector));

        // matchLabels satisfied but matchExpressions is not.
        let selector_expr_fails = LabelSelector {
            match_labels: Some(HashMap::from([("app".to_string(), "web".to_string())])),
            match_expressions: Some(vec![rusternetes_common::types::LabelSelectorRequirement {
                key: "env".to_string(),
                operator: "NotIn".to_string(),
                values: Some(vec!["prod".to_string()]),
            }]),
        };
        assert!(!controller.pod_matches_selector(&pod, &selector_expr_fails));

        // matchExpressions satisfied but matchLabels is not.
        let selector_labels_fail = LabelSelector {
            match_labels: Some(HashMap::from([("app".to_string(), "api".to_string())])),
            match_expressions: Some(vec![rusternetes_common::types::LabelSelectorRequirement {
                key: "env".to_string(),
                operator: "In".to_string(),
                values: Some(vec!["prod".to_string()]),
            }]),
        };
        assert!(!controller.pod_matches_selector(&pod, &selector_labels_fail));

        // A PDB with only matchExpressions (no matchLabels) must not match
        // every pod in the namespace — this is the bug this test guards
        // against.
        let selector_expr_only = LabelSelector {
            match_labels: None,
            match_expressions: Some(vec![rusternetes_common::types::LabelSelectorRequirement {
                key: "env".to_string(),
                operator: "In".to_string(),
                values: Some(vec!["staging".to_string()]),
            }]),
        };
        assert!(!controller.pod_matches_selector(&pod, &selector_expr_only));
    }

    #[tokio::test]
    async fn test_is_pod_healthy() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = PodDisruptionBudgetController::new(storage);

        let mut pod = Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new("test-pod"),
            spec: Some(PodSpec {
                containers: vec![Container {
                    name: "test".to_string(),
                    image: "nginx".to_string(),
                    image_pull_policy: None,
                    command: None,
                    args: None,
                    ports: None,
                    env: None,
                    volume_mounts: None,
                    liveness_probe: None,
                    readiness_probe: None,
                    startup_probe: None,
                    resources: None,
                    working_dir: None,
                    security_context: None,
                    restart_policy: None,
                    resize_policy: None,
                    lifecycle: None,
                    termination_message_path: None,
                    termination_message_policy: None,
                    stdin: None,
                    stdin_once: None,
                    tty: None,
                    env_from: None,
                    volume_devices: None,
                }],
                init_containers: None,
                restart_policy: None,
                node_selector: None,
                node_name: None,
                volumes: None,
                affinity: None,
                tolerations: None,
                service_account_name: None,
                service_account: None,
                priority: None,
                priority_class_name: None,
                hostname: None,
                subdomain: None,
                host_network: None,
                host_pid: None,
                host_ipc: None,
                automount_service_account_token: None,
                ephemeral_containers: None,
                overhead: None,
                scheduler_name: None,
                topology_spread_constraints: None,
                resource_claims: None,
                active_deadline_seconds: None,
                dns_policy: None,
                dns_config: None,
                security_context: None,
                image_pull_secrets: None,
                share_process_namespace: None,
                readiness_gates: None,
                runtime_class_name: None,
                enable_service_links: None,
                preemption_policy: None,
                host_users: None,
                set_hostname_as_fqdn: None,
                termination_grace_period_seconds: None,
                host_aliases: None,
                os: None,
                scheduling_gates: None,
                resources: None,
            }),
            status: Some(rusternetes_common::resources::PodStatus {
                phase: Some(Phase::Running),
                message: None,
                reason: None,
                host_ip: None,
                host_i_ps: None,
                pod_ip: None,
                pod_i_ps: None,
                nominated_node_name: None,
                qos_class: None,
                start_time: None,
                conditions: None,
                container_statuses: None,
                init_container_statuses: None,
                ephemeral_container_statuses: None,
                resize: None,
                resource_claim_statuses: None,
                observed_generation: None,
            }),
        };

        assert!(controller.is_pod_healthy(&pod));

        // Test with Pending pod
        if let Some(ref mut status) = pod.status {
            status.phase = Some(Phase::Pending);
        }
        assert!(!controller.is_pod_healthy(&pod));
    }
}

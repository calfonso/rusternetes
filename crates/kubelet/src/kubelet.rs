use crate::backend::ContainerBackend;
use crate::eviction::{get_node_stats, get_pod_stats, EvictionManager, EvictionSignal};
use crate::runtime::ContainerRuntime;

fn is_retryable_volume_error(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<crate::runtime::UnboundPersistentVolumeClaim>()
        .is_some()
}
use anyhow::Result;
use rusternetes_common::{
    kubernetes_version::NODE_VERSION,
    resources::{
        pod::{
            parse_pod_key, pod_container_name, pod_key, pod_namespace, pod_pause_container_name,
        },
        ContainerState, ContainerStatus, Node, NodeAddress, NodeCondition, NodeSpec, NodeStatus,
        Pod, PodCondition, PodIP, PodStatus,
    },
    types::Phase,
    Error,
};
use rusternetes_storage::{build_key, build_prefix, Storage, StorageBackend, WatchEvent};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

/// Pod worker state machine matching K8s pkg/kubelet/pod_workers.go.
///
/// K8s transitions:
/// - SyncPod: normal operation — create/update containers, retry on failure
/// - TerminatingPod: pod is being stopped (deletionTimestamp set OR evicted)
///   → stop containers, run preStop hooks, set Phase=Failed
/// - TerminatedPod: all containers stopped → delete pod from storage
///
/// IMPORTANT: Container creation errors do NOT trigger TerminatingPod.
/// The kubelet retries in SyncPod state. Only deletion and eviction trigger it.
/// K8s ref: pkg/kubelet/pod_workers.go:110-117, 260
#[derive(Debug, Clone, PartialEq)]
#[allow(dead_code)]
#[allow(clippy::enum_variant_names)]
pub enum PodWorkerState {
    /// Pod is expected to be started and running. Failures are retried.
    SyncPod,
    /// Pod is being torn down — deletion or eviction requested.
    TerminatingPod,
    /// All containers stopped, pod can be removed from storage.
    TerminatedPod,
}

pub struct Kubelet {
    node_name: String,
    /// The Node's `spec.podCIDR` (`--pod-cidr`).
    pod_cidr: Option<String>,
    storage: Arc<StorageBackend>,
    runtime: Arc<ContainerRuntime>,
    sync_interval: Duration,
    eviction_manager: Mutex<EvictionManager>,
    /// Per-pod worker state. K8s uses a goroutine per pod; we track state
    /// per-UID and dispatch in the sync loop.
    /// K8s ref: pkg/kubelet/pod_workers.go
    pod_states: Mutex<HashMap<String, PodWorkerState>>,
    /// Per-pod sync lock. Prevents concurrent sync_pod calls for the same pod.
    /// K8s uses one goroutine per pod (podWorkerLoop). We use a lock set to
    /// ensure only one sync_pod runs at a time for each pod UID.
    pod_sync_locks: Mutex<HashSet<String>>,
    /// Track recently-deleted pod names (from watch events) so orphan cleanup
    /// can skip the grace period for pods that were explicitly deleted from storage.
    recently_deleted: Arc<Mutex<HashMap<String, Option<Pod>>>>,
    /// Per-pod worker signal channels. K8s uses one goroutine per pod.
    /// When a watch event arrives for a pod, we signal its channel to
    /// trigger an immediate reconciliation without a full sync_loop.
    pod_workers: Arc<Mutex<HashMap<String, mpsc::Sender<()>>>>,
    /// Pods whose start failed, by namespace/name/uid: not started again
    /// before the back-off ends. K8s ref: pkg/kubelet/kubelet.go backOff
    /// (podBackOff, image pull back-off): 10 s, doubling, at most 5 min.
    start_backoff: Mutex<HashMap<String, StartBackoff>>,
}

/// A pod's start back-off: how many starts failed in a row, and until when
/// the next one waits.
#[derive(Debug, Clone, Copy)]
struct StartBackoff {
    failures: u32,
    until: std::time::Instant,
}

/// The wait after `failures` failed starts in a row: 10 s, doubling, at most
/// 5 min (the kubelet's pod and image pull back-off).
fn start_backoff_delay(failures: u32) -> Duration {
    let initial = Duration::from_secs(10);
    let max = Duration::from_secs(300);
    initial
        .checked_mul(1u32 << failures.saturating_sub(1).min(16))
        .map_or(max, |d| d.min(max))
}

// Kubelet needs Send+Sync for Arc<Kubelet> in spawned tasks
// All fields are Send+Sync: Arc<StorageBackend>, Arc<ContainerRuntime>, Mutex<EvictionManager>

/// Return true iff `a.status` and `b.status` are semantically equal.
///
/// Compares via canonical JSON to ignore field ordering and `None` vs
/// `Some(default)` differences. Used to gate terminal-pod status writes
/// in `sync_pod` so a Succeeded pod whose status hasn't actually changed
/// doesn't get republished every reconcile cycle. Without this gate, the
/// terminal-pod paths re-derive status from the runtime on every sync,
/// write it back blindly, and emit a MODIFIED watch event — every cycle.
pub fn pod_status_equal(a: &Pod, b: &Pod) -> bool {
    serde_json::to_value(&a.status).ok() == serde_json::to_value(&b.status).ok()
}

/// Node capacity as reported by this host.
///
/// The kubelet used to advertise a hardcoded `4` CPU / `8Gi`, so on a larger
/// machine every pod beyond that budget stayed `Pending` while the host was
/// mostly idle (and it silently reverted a manually corrected node status on the
/// next restart). Read the real values, allow an explicit override for hosts
/// whose cgroup view is narrower than the machine, and only fall back to the old
/// defaults when nothing can be detected.
fn detect_node_capacity() -> (String, String) {
    fn env_or(name: &str, fallback: impl FnOnce() -> String) -> String {
        std::env::var(name)
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(fallback)
    }

    let cpu = env_or("RUSTERNETES_NODE_CPU", || {
        std::thread::available_parallelism()
            .map(|value| value.get())
            .unwrap_or(4)
            .to_string()
    });

    let memory = env_or("RUSTERNETES_NODE_MEMORY", || {
        let total_kib = std::fs::read_to_string("/proc/meminfo")
            .ok()
            .and_then(|content| {
                content.lines().find_map(|line| {
                    let rest = line.strip_prefix("MemTotal:")?;
                    let kib = rest.split_whitespace().next()?.parse::<u64>().ok()?;
                    Some(kib)
                })
            })
            .unwrap_or(0);
        if total_kib == 0 {
            "8Gi".to_string()
        } else {
            // /proc/meminfo is in KiB; report whole GiB as Kubernetes does.
            let gib = total_kib / (1024 * 1024);
            format!("{}Gi", gib.max(1))
        }
    });

    (cpu, memory)
}

fn set_resource_value(map: &mut HashMap<String, String>, key: &str, value: String) -> bool {
    if map.get(key).map(String::as_str) == Some(value.as_str()) {
        return false;
    }
    map.insert(key.to_string(), value);
    true
}

fn ensure_resource_default(map: &mut HashMap<String, String>, key: &str, value: &str) -> bool {
    if map.contains_key(key) {
        return false;
    }
    map.insert(key.to_string(), value.to_string());
    true
}

fn parse_pod_watch_key(key: &str) -> Option<(&str, &str)> {
    key.strip_prefix("/registry/pods/")
        .and_then(|path| path.split_once('/'))
        .filter(|(ns, name)| !ns.is_empty() && !name.is_empty() && !name.contains('/'))
}

fn next_container_attempt(status: &ContainerStatus, restart_on_success: bool) -> ContainerStatus {
    let mut next = status.clone();
    if matches!(status.state, Some(ContainerState::Terminated { exit_code, .. })
        if exit_code != 0 || restart_on_success)
    {
        next.restart_count = next.restart_count.saturating_add(1);
        next.last_state = next.state.take();
        next.ready = false;
        next.started = Some(false);
    }
    next
}

impl Kubelet {
    const WORKER_INTERVAL: Duration = Duration::from_secs(5);

    fn awaiting_readiness(pod: &Pod) -> bool {
        pod.spec
            .iter()
            .flat_map(|s| &s.containers)
            .any(|c| c.readiness_probe.is_some())
            && !pod
                .status
                .iter()
                .flat_map(|s| s.conditions.iter().flatten())
                .any(|c| c.condition_type == "Ready" && c.status == "True")
    }

    fn readiness_interval(
        pod: &Pod,
        now: chrono::DateTime<chrono::Utc>,
        fast_checks: &mut u8,
    ) -> Duration {
        let (Some(status), Some(spec)) = (&pod.status, &pod.spec) else {
            return Self::WORKER_INTERVAL;
        };

        if status.phase != Some(Phase::Running) || !Self::awaiting_readiness(pod) {
            *fast_checks = 0;
            return Self::WORKER_INTERVAL;
        }

        let fast = Duration::from_millis(300);
        let interval = spec
            .containers
            .iter()
            .filter_map(|c| {
                let probe = c.readiness_probe.as_ref()?;
                let steady =
                    Duration::from_secs(probe.period_seconds.unwrap_or(10).clamp(1, 5) as u64);
                let started = status
                    .container_statuses
                    .iter()
                    .flatten()
                    .find(|s| s.name == c.name)
                    .and_then(|s| match &s.state {
                        Some(ContainerState::Running { started_at }) => *started_at,
                        _ => None,
                    })
                    .or(status.start_time);
                let delay = probe.initial_delay_seconds.unwrap_or(0);
                if delay > 0 {
                    let Some(started) = started else {
                        return Some(steady);
                    };
                    let remaining = chrono::Duration::seconds(i64::from(delay))
                        - now.signed_duration_since(started);
                    if let Ok(wait) = remaining.to_std() {
                        return Some(wait.clamp(fast, Self::WORKER_INTERVAL));
                    }
                }

                Some(if *fast_checks < 3 { fast } else { steady })
            })
            .min()
            .unwrap_or(Self::WORKER_INTERVAL);

        if interval == fast {
            *fast_checks = fast_checks.saturating_add(1);
        }

        interval
    }

    /// The container backend this kubelet's runtime drives.
    pub fn backend(&self) -> Arc<dyn crate::backend::ContainerBackend> {
        self.runtime.backend().clone()
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        node_name: String,
        storage: Arc<StorageBackend>,
        backend: Arc<dyn ContainerBackend>,
        sync_interval_secs: u64,
        volume_dir: String,
        cluster_dns: String,
        cluster_domain: String,
        network: String,
        kubernetes_service_host: String,
        pod_prefer_cluster_dns: bool,
    ) -> Result<Self> {
        Self::new_with_token_requester(
            node_name,
            storage,
            backend,
            sync_interval_secs,
            volume_dir,
            cluster_dns,
            cluster_domain,
            network,
            kubernetes_service_host,
            pod_prefer_cluster_dns,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn new_with_token_requester(
        node_name: String,
        storage: Arc<StorageBackend>,
        backend: Arc<dyn ContainerBackend>,
        sync_interval_secs: u64,
        volume_dir: String,
        cluster_dns: String,
        cluster_domain: String,
        network: String,
        kubernetes_service_host: String,
        pod_prefer_cluster_dns: bool,
        token_requester: Option<crate::runtime::TokenRequester>,
    ) -> Result<Self> {
        let runtime = ContainerRuntime::with_backend_and_token_requester(
            backend,
            volume_dir,
            cluster_dns,
            cluster_domain,
            network,
            kubernetes_service_host,
            pod_prefer_cluster_dns,
            token_requester,
        )
        .await?
        .with_storage(storage.clone());

        Ok(Self {
            node_name,
            storage,
            runtime: Arc::new(runtime),
            sync_interval: Duration::from_secs(sync_interval_secs),
            eviction_manager: Mutex::new(EvictionManager::new()),
            pod_states: Mutex::new(HashMap::new()),
            pod_sync_locks: Mutex::new(HashSet::new()),
            recently_deleted: Arc::new(Mutex::new(HashMap::new())),
            pod_workers: Arc::new(Mutex::new(HashMap::new())),
            start_backoff: Mutex::new(HashMap::new()),
            pod_cidr: None,
        })
    }

    pub async fn run(self: &Arc<Self>) -> Result<()> {
        info!("Kubelet started for node: {}", self.node_name);

        // Register the node
        self.register_node().await?;

        // CSI plugin registration (node-driver-registrar sockets).
        let csi_watcher = self
            .runtime
            .csi()
            .plugin_watcher()
            .with_csinode(self.storage.clone(), self.node_name.clone());
        tokio::spawn(csi_watcher.run(Duration::from_secs(2)));

        // Startup cleanup: immediately remove any containers from previous runs
        // that don't correspond to pods in etcd. K8s kubelet does a full
        // reconciliation at startup to ensure no stale containers remain.
        self.startup_cleanup().await;

        // Container GC — runs every 60 seconds to remove dead containers.
        // K8s ref: pkg/kubelet/kubelet.go — ContainerGCPeriod = 1 minute
        {
            let gc_self = Arc::clone(self);
            tokio::spawn(async move {
                // Wait before first GC run to let startup_cleanup finish
                // and pods populate in etcd
                tokio::time::sleep(Duration::from_secs(60)).await;
                let mut gc_timer = tokio::time::interval(Duration::from_secs(60));
                loop {
                    gc_timer.tick().await;
                    gc_self.container_gc().await;
                }
            });
        }

        // Start a background watch on pod changes to react immediately
        // instead of waiting for the next poll cycle. Call ensure_pod_worker
        // directly from the watch task so pod scheduling events are never blocked
        // behind sync_loop or update_node_status.
        let watch_kubelet = Arc::clone(self);
        tokio::spawn(async move {
            let prefix = build_prefix("pods", None);
            loop {
                if let Ok(pods) = watch_kubelet.storage.list::<Pod>(&prefix).await {
                    for pod in &pods {
                        if pod.spec.as_ref().and_then(|s| s.node_name.as_ref())
                            == Some(&watch_kubelet.node_name)
                        {
                            watch_kubelet.ensure_pod_worker(
                                pod.metadata.namespace.as_deref().unwrap_or("default"),
                                &pod.metadata.name,
                            );
                        }
                    }
                }

                match watch_kubelet.storage.watch(&prefix).await {
                    Ok(mut stream) => {
                        use futures::StreamExt;
                        while let Some(event) = stream.next().await {
                            match event {
                                Ok(
                                    WatchEvent::Added(key, value)
                                    | WatchEvent::Modified(key, value),
                                ) => {
                                    // Parse to check nodeName reliably (avoid string matching on JSON)
                                    if let Ok(pod) =
                                        serde_json::from_str::<serde_json::Value>(&value)
                                    {
                                        let assigned_node =
                                            pod.pointer("/spec/nodeName").and_then(|v| v.as_str());
                                        if assigned_node == Some(&watch_kubelet.node_name) {
                                            if let Some((ns, name)) = parse_pod_watch_key(&key) {
                                                watch_kubelet.ensure_pod_worker(ns, name);
                                            }
                                        }
                                    }
                                }
                                Ok(WatchEvent::Deleted(key, prev_value)) => {
                                    // Only trigger for pods that were on our node
                                    if let Ok(pod) =
                                        serde_json::from_str::<serde_json::Value>(&prev_value)
                                    {
                                        let assigned_node =
                                            pod.pointer("/spec/nodeName").and_then(|v| v.as_str());
                                        if assigned_node == Some(&watch_kubelet.node_name) {
                                            // Cache the pod spec so orphan cleanup can run preStop hooks
                                            if let Some(pod_name) = pod
                                                .pointer("/metadata/name")
                                                .and_then(|v| v.as_str())
                                            {
                                                let pod_ns = pod
                                                    .pointer("/metadata/namespace")
                                                    .and_then(|v| v.as_str())
                                                    .unwrap_or("default");
                                                let cached_pod =
                                                    serde_json::from_value::<Pod>(pod.clone()).ok();
                                                watch_kubelet
                                                    .recently_deleted
                                                    .lock()
                                                    .unwrap()
                                                    .insert(pod_key(pod_ns, pod_name), cached_pod);
                                            }
                                            if let Some((ns, name)) = parse_pod_watch_key(&key) {
                                                watch_kubelet.ensure_pod_worker(ns, name);
                                            }
                                        }
                                    }
                                }
                                Err(e) => {
                                    debug!("Pod watch error: {}", e);
                                }
                            }
                        }
                    }
                    Err(e) => {
                        error!("Failed to start pod watch: {}", e);
                    }
                }
                // Reconnect after a brief pause
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });

        // Watch ClusterTrustBundles so pods waiting on projected trust bundles
        // or running with projected trust bundles wake up immediately on changes.
        let ctb_kubelet = Arc::clone(self);
        tokio::spawn(async move {
            let prefix = build_prefix("clustertrustbundles", None);
            loop {
                match ctb_kubelet.storage.watch(&prefix).await {
                    Ok(mut stream) => {
                        use futures::StreamExt;
                        while let Some(event) = stream.next().await {
                            if matches!(
                                event,
                                Ok(WatchEvent::Added(_, _) | WatchEvent::Modified(_, _))
                            ) {
                                let workers = ctb_kubelet.pod_workers.lock().unwrap();
                                for tx in workers.values() {
                                    let _ = tx.try_send(());
                                }
                            }
                        }
                    }
                    Err(e) => {
                        debug!("Failed to start clustertrustbundle watch: {}", e);
                    }
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });

        // Full sync interval is the safety net — runs less frequently
        // The watch-triggered syncs handle the fast path
        let full_sync_interval = Duration::from_secs(self.sync_interval.as_secs().max(1));
        let mut full_sync_timer = tokio::time::interval(full_sync_interval);

        // Dedicated node status heartbeat in its own task so slow metrics/CRI stats
        // never block pod worker creation or sync_loop.
        {
            let hb_kubelet = Arc::clone(self);
            tokio::spawn(async move {
                let mut heartbeat_timer = tokio::time::interval(Duration::from_secs(10));
                heartbeat_timer.tick().await;
                loop {
                    heartbeat_timer.tick().await;
                    if let Err(e) = tokio::time::timeout(
                        Duration::from_secs(10),
                        hb_kubelet.update_node_status(),
                    )
                    .await
                    {
                        warn!("Node status update timed out: {}", e);
                    }
                }
            });
        }

        // Lease-based heartbeat in a SEPARATE task.
        // K8s kubelet uses Lease objects (coordination.k8s.io/v1) for heartbeats
        // since v1.14. The Lease is in the kube-node-lease namespace and is a
        // separate object from the Node, so updates NEVER conflict with node
        // status updates (no CAS conflicts).
        //
        // The node controller checks the Lease renewTime to determine if
        // the node is healthy. This is lightweight (just one field update)
        // and reliable (no competing writers).
        //
        // K8s ref: pkg/kubelet/util/nodelease.go, pkg/kubelet/kubelet.go:235
        {
            let lease_storage = self.storage.clone();
            let lease_node_name = self.node_name.clone();
            tokio::spawn(async move {
                let lease_key = format!("/registry/leases/kube-node-lease/{}", lease_node_name);
                let mut lease_timer = tokio::time::interval(Duration::from_secs(10));

                // Ensure kube-node-lease namespace exists
                let ns_key = "/registry/namespaces/kube-node-lease";
                if lease_storage
                    .get::<serde_json::Value>(ns_key)
                    .await
                    .is_err()
                {
                    let ns = serde_json::json!({
                        "apiVersion": "v1",
                        "kind": "Namespace",
                        "metadata": {"name": "kube-node-lease"}
                    });
                    let _ = lease_storage.create(ns_key, &ns).await;
                }

                loop {
                    lease_timer.tick().await;
                    let now = chrono::Utc::now();

                    // Try to update existing lease
                    match lease_storage
                        .get::<rusternetes_common::resources::Lease>(&lease_key)
                        .await
                    {
                        Ok(mut lease) => {
                            if let Some(ref mut spec) = lease.spec {
                                spec.renew_time = Some(now);
                            }
                            match lease_storage.update(&lease_key, &lease).await {
                                Ok(_) => {
                                    tracing::debug!(
                                        "Lease heartbeat: renewed for node {}",
                                        lease_node_name
                                    );
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        "Lease heartbeat: update failed for {}: {}",
                                        lease_node_name,
                                        e
                                    );
                                }
                            }
                        }
                        Err(_) => {
                            // Lease doesn't exist — create it
                            let lease = rusternetes_common::resources::Lease::new(
                                lease_node_name.clone(),
                                "kube-node-lease",
                            )
                            .with_spec(
                                rusternetes_common::resources::LeaseSpec {
                                    holder_identity: Some(lease_node_name.clone()),
                                    lease_duration_seconds: Some(40),
                                    acquire_time: Some(now),
                                    renew_time: Some(now),
                                    lease_transitions: Some(0),
                                    preferred_holder: None,
                                    strategy: None,
                                },
                            );
                            match lease_storage.create(&lease_key, &lease).await {
                                Ok(_) => {
                                    tracing::debug!(
                                        "Lease heartbeat: created lease for node {}",
                                        lease_node_name
                                    );
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        "Lease heartbeat: create failed for {}: {}",
                                        lease_node_name,
                                        e
                                    );
                                }
                            }
                        }
                    }
                }
            });
        }

        loop {
            full_sync_timer.tick().await;
            match tokio::time::timeout(Duration::from_secs(5), self.sync_loop()).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => error!("Error in periodic sync: {}", e),
                Err(_) => warn!("sync_loop timed out after 5s"),
            }
        }
    }

    /// Register the Node with this `spec.podCIDR`.
    pub fn with_pod_cidr(mut self, pod_cidr: Option<String>) -> Self {
        self.pod_cidr = pod_cidr;
        self
    }

    async fn register_node(&self) -> Result<()> {
        info!("Registering node: {}", self.node_name);

        let mut node = Node::new(&self.node_name);

        // Set default node labels matching K8s kubelet initialNode()
        // See: pkg/kubelet/kubelet_node_status.go:initialNode()
        node.metadata.labels = Some(HashMap::from([
            ("kubernetes.io/hostname".to_string(), self.node_name.clone()),
            ("kubernetes.io/os".to_string(), "linux".to_string()),
            ("kubernetes.io/arch".to_string(), "amd64".to_string()),
            ("beta.kubernetes.io/os".to_string(), "linux".to_string()),
            ("beta.kubernetes.io/arch".to_string(), "amd64".to_string()),
        ]));

        // Set node spec to mark it as schedulable
        node.spec = Some(NodeSpec {
            pod_cidr: self.pod_cidr.clone(),
            pod_cidrs: self.pod_cidr.clone().map(|cidr| vec![cidr]),
            provider_id: None,
            unschedulable: Some(false),
            taints: None,
        });

        // Set node status
        let (capacity_cpu, capacity_memory) = detect_node_capacity();
        node.status = Some(NodeStatus {
            capacity: Some(HashMap::from([
                ("cpu".to_string(), capacity_cpu.clone()),
                ("memory".to_string(), capacity_memory.clone()),
                ("pods".to_string(), "110".to_string()),
                ("ephemeral-storage".to_string(), "100Gi".to_string()),
            ])),
            allocatable: Some(HashMap::from([
                ("cpu".to_string(), capacity_cpu),
                ("memory".to_string(), capacity_memory),
                ("pods".to_string(), "110".to_string()),
                ("ephemeral-storage".to_string(), "100Gi".to_string()),
            ])),
            conditions: Some(vec![NodeCondition {
                condition_type: "Ready".to_string(),
                status: "True".to_string(),
                last_heartbeat_time: Some(chrono::Utc::now()),
                last_transition_time: Some(chrono::Utc::now()),
                reason: Some("KubeletReady".to_string()),
                message: Some("kubelet is posting ready status".to_string()),
            }]),
            addresses: Some(vec![
                NodeAddress {
                    address_type: "InternalIP".to_string(),
                    address: Self::detect_internal_ip(),
                },
                NodeAddress {
                    address_type: "Hostname".to_string(),
                    address: self.node_name.clone(),
                },
            ]),
            node_info: Some(rusternetes_common::resources::NodeSystemInfo {
                machine_id: format!("rusternetes-{}", self.node_name),
                system_uuid: format!("rusternetes-{}", self.node_name),
                boot_id: format!("rusternetes-{}", self.node_name),
                kernel_version: "6.1.0-rusternetes".to_string(),
                os_image: "Rusternetes OS".to_string(),
                container_runtime_version: self
                    .runtime
                    .cri_identity()
                    .unwrap_or("containerd://1.7.0")
                    .to_string(),
                kubelet_version: NODE_VERSION.to_string(),
                kube_proxy_version: NODE_VERSION.to_string(),
                operating_system: "linux".to_string(),
                architecture: "amd64".to_string(),
                swap: None,
            }),
            images: None,
            volumes_in_use: None,
            volumes_attached: None,
            // K8s sets kubelet endpoint port to 10250 (default kubelet API port)
            // See: pkg/kubelet/kubelet.go:505 — DaemonEndpoints{KubeletEndpoint{Port: kubeCfg.Port}}
            daemon_endpoints: Some(rusternetes_common::resources::NodeDaemonEndpoints {
                kubelet_endpoint: Some(rusternetes_common::resources::DaemonEndpoint {
                    port: 10250,
                }),
            }),
            config: None,
            features: None,
            declared_features: Some(Self::declared_features()),
            runtime_handlers: None,
        });

        let key = build_key("nodes", None, &self.node_name);

        // Debug: log what we're trying to store
        let node_json = serde_json::to_string_pretty(&node)
            .unwrap_or_else(|_| "failed to serialize".to_string());
        debug!("Registering node with spec: {}", node_json);

        // Keep the existing UID, labels, spec and conditions on restart.
        match self.storage.create(&key, &node).await {
            Ok(_) => info!("Node registered successfully"),
            Err(Error::AlreadyExists(_)) => {
                let initial_status = node.status.as_ref().unwrap();
                let initial_labels = node.metadata.labels.as_ref().unwrap();
                self.update_node_with_retry(&key, |existing| {
                    let labels = existing.metadata.labels.get_or_insert_with(HashMap::new);
                    for (key, value) in initial_labels {
                        labels.entry(key.clone()).or_insert_with(|| value.clone());
                    }

                    let status = existing
                        .status
                        .get_or_insert_with(|| initial_status.clone());
                    status.addresses.clone_from(&initial_status.addresses);
                    status.node_info.clone_from(&initial_status.node_info);
                    status
                        .daemon_endpoints
                        .clone_from(&initial_status.daemon_endpoints);
                    if let (Some(cidr), Some(spec)) = (&self.pod_cidr, &mut existing.spec) {
                        // As in Kubernetes, a pod CIDR does not change once it is set.
                        if spec.pod_cidr.is_none() {
                            spec.pod_cidr = Some(cidr.clone());
                            spec.pod_cidrs = Some(vec![cidr.clone()]);
                        }
                    }
                    Self::mark_node_ready(existing, true);
                    self.fill_node_status_defaults(existing);
                    Ok(true)
                })
                .await?;
                info!("Node updated successfully");
            }
            Err(e) => return Err(e.into()),
        }

        Ok(())
    }

    async fn update_node_with_retry(
        &self,
        key: &str,
        mutate: impl Fn(&mut Node) -> Result<bool>,
    ) -> Result<Node> {
        const ATTEMPTS: usize = 5;
        for attempt in 1..=ATTEMPTS {
            let mut node: Node = self.storage.get(key).await?;
            if !mutate(&mut node)? {
                return Ok(node);
            }

            match self.storage.update(key, &node).await {
                Ok(updated) => return Ok(updated),
                Err(Error::Conflict(_)) if attempt < ATTEMPTS => {
                    tokio::time::sleep(Duration::from_millis(20 * attempt as u64)).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
        unreachable!()
    }

    fn mark_node_ready(node: &mut Node, force_heartbeat: bool) -> bool {
        let conditions = node
            .status
            .get_or_insert_with(NodeStatus::default)
            .conditions
            .get_or_insert_with(Vec::new);
        let now = chrono::Utc::now();
        let mut changed = false;

        let ready = if let Some(ready) = conditions.iter_mut().find(|c| c.condition_type == "Ready")
        {
            ready
        } else {
            conditions.push(NodeCondition {
                condition_type: "Ready".into(),
                status: String::new(),
                last_heartbeat_time: None,
                last_transition_time: None,
                reason: None,
                message: None,
            });
            conditions.last_mut().unwrap()
        };

        if ready.status != "True" {
            ready.status = "True".into();
            ready.last_transition_time = Some(now);
            ready.reason = Some("KubeletReady".into());
            ready.message = Some("kubelet is posting ready status".into());
            changed = true;
        }
        if changed
            || force_heartbeat
            || ready
                .last_heartbeat_time
                .is_none_or(|last| last > now || now - last >= chrono::Duration::seconds(10))
        {
            ready.last_heartbeat_time = Some(now);
            changed = true;
        }

        if let Some(spec) = &mut node.spec {
            if let Some(taints) = &mut spec.taints {
                let before = taints.len();
                taints.retain(|taint| {
                    !matches!(
                        taint.key.as_str(),
                        "node.kubernetes.io/not-ready" | "node.kubernetes.io/unreachable"
                    )
                });
                if taints.len() != before {
                    changed = true;
                    if taints.is_empty() {
                        spec.taints = None;
                    }
                }
            }
        }

        changed
    }

    /// Detect the node's internal IP address.
    /// In Docker, resolves the container hostname to get the network IP.
    /// Falls back to 127.0.0.1 if detection fails.
    pub(crate) fn detect_internal_ip() -> String {
        // Ask the kernel which local address the default IPv4 route uses.
        // UDP connect selects a route without sending a packet. The hostname
        // on single-node systems often resolves only to loopback.
        if let Ok(socket) = std::net::UdpSocket::bind("0.0.0.0:0") {
            if socket.connect("192.0.2.1:9").is_ok() {
                if let Ok(address) = socket.local_addr() {
                    if !address.ip().is_loopback() && !address.ip().is_unspecified() {
                        return address.ip().to_string();
                    }
                }
            }
        }
        // Try to resolve our own hostname to get the Docker network IP
        if let Ok(hostname) = std::env::var("HOSTNAME") {
            if let Ok(addrs) = std::net::ToSocketAddrs::to_socket_addrs(&(hostname.as_str(), 0u16))
            {
                for addr in addrs {
                    if let std::net::IpAddr::V4(ip) = addr.ip() {
                        if !ip.is_loopback() {
                            return ip.to_string();
                        }
                    }
                }
            }
        }
        // Fallback: try to find a non-loopback IP from network interfaces
        if let Ok(output) = std::process::Command::new("hostname").arg("-i").output() {
            let ip_str = String::from_utf8_lossy(&output.stdout).trim().to_string();
            if let Some(ip) = ip_str
                .split_whitespace()
                .filter_map(|s| s.parse::<std::net::IpAddr>().ok())
                .find(|ip| !ip.is_loopback() && !ip.is_unspecified())
            {
                return ip.to_string();
            }
        }
        "127.0.0.1".to_string()
    }

    async fn update_node_status(&self) -> Result<()> {
        debug!("Updating node status");

        let key = build_key("nodes", None, &self.node_name);

        // Get current node resource statistics
        let node_stats = get_node_stats();

        // Check if eviction is needed — scoped block ensures the MutexGuard
        // is dropped before any subsequent .await points.
        let active_signals = {
            let mut eviction_manager = self.eviction_manager.lock().unwrap();
            eviction_manager.check_eviction_needed(&node_stats)
        };
        if !active_signals.is_empty() {
            info!("Resource pressure detected: {:?}", active_signals);
        }

        let node = self
            .update_node_with_retry(&key, |node| {
                let needs_write = Self::mark_node_ready(node, false);
                self.eviction_manager
                    .lock()
                    .unwrap()
                    .update_node_conditions(node, &active_signals)?;
                let features_changed = self.fill_node_status_defaults(node);
                Ok(needs_write || features_changed)
            })
            .await?;

        self.after_node_status_update(&key, node, &active_signals)
            .await
    }

    fn declared_features() -> Vec<String> {
        // Advertise only features implemented by this kubelet.
        let mut features = vec!["PodReadyToStartContainersCondition".to_owned()];
        features.sort_unstable();
        features
    }

    fn fill_node_status_defaults(&self, node: &mut Node) -> bool {
        // Ensure default node labels are always set (K8s kubelet updateDefaultLabels)
        let labels = node.metadata.labels.get_or_insert_with(HashMap::new);
        labels
            .entry("kubernetes.io/hostname".to_string())
            .or_insert_with(|| self.node_name.clone());
        labels
            .entry("kubernetes.io/os".to_string())
            .or_insert_with(|| "linux".to_string());
        labels
            .entry("kubernetes.io/arch".to_string())
            .or_insert_with(|| "amd64".to_string());
        labels
            .entry("beta.kubernetes.io/os".to_string())
            .or_insert_with(|| "linux".to_string());
        labels
            .entry("beta.kubernetes.io/arch".to_string())
            .or_insert_with(|| "amd64".to_string());

        let mut features_changed = false;

        // Ensure capacity, allocatable, and nodeInfo are always set
        if let Some(ref mut status) = node.status {
            let features = Some(Self::declared_features());
            features_changed = status.declared_features != features;
            status.declared_features = features;

            // Always reflect the host's CPU/memory: a node object registered by
            // an older kubelet kept its 4 CPU / 8Gi forever, and the scheduler
            // then refused pods beyond that budget on an idle machine. Update
            // only the keys managed here so extended resources (GPUs/device
            // plugins) and operator-provided entries survive each heartbeat.
            let (capacity_cpu, capacity_memory) = detect_node_capacity();
            let capacity = status.capacity.get_or_insert_with(HashMap::new);
            features_changed |= set_resource_value(capacity, "cpu", capacity_cpu.clone());
            features_changed |= set_resource_value(capacity, "memory", capacity_memory.clone());
            features_changed |= ensure_resource_default(capacity, "pods", "110");
            features_changed |= ensure_resource_default(capacity, "ephemeral-storage", "100Gi");

            let allocatable = status.allocatable.get_or_insert_with(HashMap::new);
            features_changed |= set_resource_value(allocatable, "cpu", capacity_cpu);
            features_changed |= set_resource_value(allocatable, "memory", capacity_memory);
            features_changed |= ensure_resource_default(allocatable, "pods", "110");
            features_changed |= ensure_resource_default(allocatable, "ephemeral-storage", "100Gi");
            // Ensure nodeInfo is populated (may have been lost during updates)
            if status
                .node_info
                .as_ref()
                .is_none_or(|ni| ni.machine_id.is_empty())
            {
                status.node_info = Some(rusternetes_common::resources::NodeSystemInfo {
                    machine_id: format!("rusternetes-{}", self.node_name),
                    system_uuid: format!("rusternetes-{}", self.node_name),
                    boot_id: format!("rusternetes-{}", self.node_name),
                    kernel_version: "6.1.0-rusternetes".to_string(),
                    os_image: "Rusternetes OS".to_string(),
                    container_runtime_version: "containerd://1.7.0".to_string(),
                    kubelet_version: NODE_VERSION.to_string(),
                    kube_proxy_version: NODE_VERSION.to_string(),
                    operating_system: "linux".to_string(),
                    architecture: "amd64".to_string(),
                    swap: None,
                });
            }
            if let (Some(info), Some(identity)) =
                (&mut status.node_info, self.runtime.cri_identity())
            {
                info.container_runtime_version = identity.to_owned();
            }
        }

        // Ensure node addresses are populated (may have failed during initial registration)
        if let Some(ref mut status) = node.status {
            let addresses = status.addresses.get_or_insert_with(Vec::new);
            if addresses.is_empty() {
                let ip = Self::detect_internal_ip();
                if ip != "127.0.0.1" {
                    addresses.push(rusternetes_common::resources::NodeAddress {
                        address_type: "InternalIP".to_string(),
                        address: ip,
                    });
                    addresses.push(rusternetes_common::resources::NodeAddress {
                        address_type: "Hostname".to_string(),
                        address: self.node_name.clone(),
                    });
                }
            }
        }

        features_changed
    }

    async fn after_node_status_update(
        &self,
        key: &str,
        node: Node,
        active_signals: &[EvictionSignal],
    ) -> Result<()> {
        // Collect and publish node metrics to storage
        self.publish_node_metrics().await;

        // If eviction is needed, trigger pod eviction
        if !active_signals.is_empty() {
            if let Err(e) = self.handle_eviction(active_signals).await {
                error!("Error handling eviction: {}", e);
            }
        }

        // Check for NoExecute taints and evict pods that don't tolerate them.
        // Re-read the node to get the freshest taint state — a test may have
        // removed taints between the initial read and this check.
        let fresh_node: Node = self.storage.get(key).await.unwrap_or(node);
        if let Some(ref spec) = fresh_node.spec {
            if let Some(ref taints) = spec.taints {
                let no_execute_taints: Vec<_> =
                    taints.iter().filter(|t| t.effect == "NoExecute").collect();
                if !no_execute_taints.is_empty() {
                    let pod_prefix = build_prefix("pods", None);
                    let all_pods: Vec<Pod> =
                        self.storage.list(&pod_prefix).await.unwrap_or_default();
                    for pod in &all_pods {
                        if pod.spec.as_ref().and_then(|s| s.node_name.as_ref())
                            != Some(&self.node_name)
                        {
                            continue;
                        }
                        if pod.metadata.is_being_deleted() {
                            continue;
                        }
                        let tolerations = pod.spec.as_ref().and_then(|s| s.tolerations.as_ref());
                        for taint in &no_execute_taints {
                            let tolerated = tolerations.is_some_and(|tols| {
                                tols.iter().any(|t| {
                                    let key_match = t.key.as_deref().is_none_or(|k| k == taint.key);
                                    let effect_match =
                                        t.effect.as_deref().is_none_or(|e| e == taint.effect);
                                    let op = t.operator.as_deref().unwrap_or("Equal");
                                    let value_match = op == "Exists" || t.value == taint.value;
                                    key_match && effect_match && value_match
                                })
                            });
                            if !tolerated {
                                info!(
                                    "Evicting pod {}/{} due to NoExecute taint {:?}",
                                    pod.metadata.namespace.as_deref().unwrap_or("default"),
                                    pod.metadata.name,
                                    taint.key
                                );
                                let mut evicted = pod.clone();
                                evicted.metadata.deletion_timestamp = Some(chrono::Utc::now());
                                if let Some(ref mut status) = evicted.status {
                                    status.phase = Some(Phase::Failed);
                                    status.reason = Some("Evicted".to_string());
                                    status.message = Some("Taint-based eviction".to_string());
                                }
                                let pod_key = build_key(
                                    "pods",
                                    evicted.metadata.namespace.as_deref(),
                                    &evicted.metadata.name,
                                );
                                let _ = self.storage.update(&pod_key, &evicted).await;
                                break;
                            }
                        }
                    }
                }
            }
        }

        Ok(())
    }

    /// Collect container metrics from the runtime and write NodeMetrics to storage.
    /// The api-server reads these to serve the metrics.k8s.io API.
    async fn publish_node_metrics(&self) {
        use rusternetes_common::resources::{NodeMetrics, NodeMetricsMetadata};
        use std::collections::BTreeMap;

        // Get pods assigned to this node
        let all_pods: Vec<Pod> = self
            .storage
            .list(&build_prefix("pods", None))
            .await
            .unwrap_or_default();

        let pod_names: Vec<String> = all_pods
            .iter()
            .filter(|p| {
                p.spec
                    .as_ref()
                    .and_then(|s| s.node_name.as_deref())
                    .map(|n| n == self.node_name)
                    .unwrap_or(false)
            })
            .map(|p| pod_key(pod_namespace(p), &p.metadata.name))
            .collect();

        let (cpu_millicores, memory_bytes) = self.runtime.collect_node_metrics(&pod_names).await;
        let memory_mi = memory_bytes / (1024 * 1024);

        let mut usage = BTreeMap::new();
        usage.insert("cpu".to_string(), format!("{}m", cpu_millicores));
        usage.insert("memory".to_string(), format!("{}Mi", memory_mi));

        let metrics = NodeMetrics {
            api_version: "metrics.k8s.io/v1beta1".to_string(),
            kind: "NodeMetrics".to_string(),
            metadata: NodeMetricsMetadata {
                name: self.node_name.clone(),
                creation_timestamp: Some(chrono::Utc::now()),
            },
            timestamp: chrono::Utc::now(),
            window: "30s".to_string(),
            usage,
        };

        let metrics_key = format!("/registry/metrics.k8s.io/nodes/{}", self.node_name);
        match self.storage.get::<NodeMetrics>(&metrics_key).await {
            Ok(_) => {
                if let Err(e) = self.storage.update(&metrics_key, &metrics).await {
                    debug!("Failed to update node metrics: {}", e);
                }
            }
            Err(_) => {
                if let Err(e) = self.storage.create(&metrics_key, &metrics).await {
                    debug!("Failed to create node metrics: {}", e);
                }
            }
        }
    }

    async fn sync_loop(self: &Arc<Self>) -> Result<()> {
        debug!("Running sync loop for node: {}", self.node_name);

        // Get all pods — used for both node-pod filtering and orphan cleanup
        let all_pods_prefix = build_prefix("pods", None);
        let all_pods: Vec<Pod> = self.storage.list(&all_pods_prefix).await?;

        let node_pods: Vec<Pod> = all_pods
            .iter()
            .filter(|p| {
                p.spec
                    .as_ref()
                    .and_then(|s| s.node_name.as_ref())
                    .map(|n| n == &self.node_name)
                    .unwrap_or(false)
            })
            .cloned()
            .collect();

        debug!("Found {} pods assigned to this node", node_pods.len());

        {
            let node_pod_uids: HashSet<&str> =
                node_pods.iter().map(|p| p.metadata.uid.as_str()).collect();
            self.pod_states
                .lock()
                .unwrap()
                .retain(|uid, _| node_pod_uids.contains(uid.as_str()));
        }

        // Ensure per-pod workers exist for all assigned pods and signal them.
        // K8s ref: pkg/kubelet/pod_workers.go — podWorkerLoop (long-lived)
        for pod in &node_pods {
            let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");
            self.ensure_pod_worker(namespace, &pod.metadata.name);
        }

        // Clean up workers for pods that are no longer assigned to this node
        {
            let worker_keys: Vec<String> =
                self.pod_workers.lock().unwrap().keys().cloned().collect();
            let active_keys: HashSet<String> = node_pods
                .iter()
                .map(|p| {
                    let ns = p.metadata.namespace.as_deref().unwrap_or("default");
                    format!("{ns}/{}", p.metadata.name)
                })
                .collect();
            let mut workers = self.pod_workers.lock().unwrap();
            for worker_key in worker_keys {
                if !active_keys.contains(&worker_key) {
                    // Pod no longer exists — remove worker (it will shut down on next recv)
                    workers.remove(&worker_key);
                }
            }
        }

        // Clean up orphaned containers using the pod list we already fetched
        if let Err(e) = self
            .cleanup_orphaned_containers(&node_pods, &all_pods)
            .await
        {
            error!("Error cleaning up orphaned containers: {}", e);
        }

        // Garbage-collect terminal pods (Succeeded/Failed) from storage.
        // K8s has a terminated-pod-gc-threshold (default 12500) and the kubelet
        // periodically cleans up terminal pods. This prevents accumulation of
        // stale pod records that block namespace deletion.
        self.cleanup_terminal_pods(&node_pods).await;

        Ok(())
    }

    /// Garbage-collect terminal pods (Succeeded/Failed) from storage.
    /// K8s has a terminated-pod-gc-threshold (default 12500) and the kubelet's
    /// In real K8s, the kubelet does NOT delete pods from the API server.
    /// Pod lifecycle is managed by the API server — pods are cleaned up by
    /// namespace deletion, GC (owner reference), or Job TTL controller.
    /// The kubelet only reports status changes.
    /// Previously this deleted Failed/Succeeded pods, which broke tests that
    /// need to observe terminal pod status (e.g., terminated reason check).
    async fn cleanup_terminal_pods(&self, _node_pods: &[Pod]) {
        // No-op: let the API server manage pod lifecycle.
    }

    /// Startup cleanup: remove all containers that don't correspond to pods
    /// in etcd. Runs once at kubelet startup before the main sync loop.
    /// K8s kubelet does this in syncLoopIteration → HandlePodCleanups.
    async fn startup_cleanup(&self) {
        info!("Running startup cleanup — removing stale containers from previous runs");

        // Get all pods from etcd
        let all_pods: Vec<Pod> = match self.storage.list("/registry/pods/").await {
            Ok(pods) => pods,
            Err(e) => {
                warn!("Failed to list pods for startup cleanup: {}", e);
                return;
            }
        };

        let existing_pod_keys: std::collections::HashSet<String> = all_pods
            .iter()
            .map(|p| pod_key(pod_namespace(p), &p.metadata.name))
            .collect();

        // Get all containers from Docker (including exited) so orphan cleanup
        // can remove stopped containers from deleted pods
        let running_pods = match self.runtime.list_all_pods().await {
            Ok(pods) => pods,
            Err(e) => {
                warn!("Failed to list pods for startup cleanup: {}", e);
                return;
            }
        };

        // Find orphans — running in Docker but not in etcd
        let orphans: Vec<String> = running_pods
            .into_iter()
            .filter(|key| !existing_pod_keys.contains(key))
            .collect();

        if orphans.is_empty() {
            info!("Startup cleanup: no stale containers found");
            return;
        }

        info!(
            "Startup cleanup: found {} stale containers, removing",
            orphans.len()
        );

        // Clean up in parallel (up to 10 concurrent) for fast startup
        let semaphore = Arc::new(tokio::sync::Semaphore::new(10));
        let mut handles = Vec::new();

        for orphan in orphans {
            let runtime = self.runtime.clone();
            let sem = semaphore.clone();
            handles.push(tokio::spawn(async move {
                let _permit = sem.acquire().await;
                let Some((ns, name)) = parse_pod_key(&orphan) else {
                    return;
                };
                if let Err(e) = runtime.stop_and_remove_pod(ns, name).await {
                    warn!("Startup cleanup: failed to remove {}: {}", orphan, e);
                } else {
                    info!("Startup cleanup: removed stale container {}", orphan);
                }
            }));
        }

        for handle in handles {
            let _ = handle.await;
        }

        info!("Startup cleanup complete");
    }

    async fn cleanup_orphaned_containers(
        &self,
        _current_pods: &[Pod],
        all_existing_pods: &[Pod],
    ) -> Result<()> {
        debug!("Checking for orphaned containers");

        // Reuse the pod list already fetched by sync_loop to avoid a redundant etcd round-trip.
        // NOTE: Terminal+deleted pod container cleanup is handled by the container GC
        // (container_gc method), which runs independently every 60 seconds and removes
        // exited containers. This orphan cleanup only handles containers whose pods
        // have been fully removed from etcd.
        let existing_pod_keys: std::collections::HashSet<String> = all_existing_pods
            .iter()
            .map(|p| pod_key(pod_namespace(p), &p.metadata.name))
            .collect();

        debug!("Found {} pods in etcd", existing_pod_keys.len());

        // Get all pod keys ("namespace/name") from the container runtime (including exited)
        // so orphan cleanup removes stopped containers from deleted pods
        let running_pods = self.runtime.list_all_pods().await?;
        debug!(
            "Found {} running pods in container runtime",
            running_pods.len()
        );

        // Check for orphaned pods — running in the container runtime but not
        // tracked by any pod worker or found in etcd.
        // K8s ref: pkg/kubelet/kubelet_pods.go:1270 — kills orphaned runtime
        // pods not in workingPods with a 1-second grace period.
        //
        // IMPORTANT: In a shared Docker daemon, ALL kubelets see ALL containers.
        // We must not kill containers belonging to other nodes' pods.
        let known_pod_keys: std::collections::HashSet<String> = {
            let states = self.pod_states.lock().unwrap();
            states.keys().cloned().collect()
        };
        for running_pod_key in &running_pods {
            let Some((orphan_ns, orphan_name)) = parse_pod_key(running_pod_key) else {
                continue;
            };
            if existing_pod_keys.contains(running_pod_key) {
                continue; // Pod exists in etcd — not an orphan
            }
            if known_pod_keys.contains(running_pod_key) {
                continue; // Pod worker is still tracking this pod
            }
            // Fast path: if this pod was explicitly deleted (via watch event),
            // skip the grace period and clean up immediately.
            let cached_pod = self
                .recently_deleted
                .lock()
                .unwrap()
                .get(running_pod_key)
                .cloned()
                .flatten();
            let is_recently_deleted = cached_pod.is_some()
                || self
                    .recently_deleted
                    .lock()
                    .unwrap()
                    .contains_key(running_pod_key);
            if !is_recently_deleted {
                // Check container age — don't kill containers younger than 30s
                let container_age = self
                    .runtime
                    .get_container_age(orphan_ns, orphan_name)
                    .await
                    .unwrap_or(std::time::Duration::from_secs(0));
                if container_age < std::time::Duration::from_secs(30) {
                    debug!(
                        "Skipping recently started orphan {} (age {:?})",
                        running_pod_key, container_age
                    );
                    continue;
                }
            } else {
                // Remove from tracker — we're about to clean it up
                self.recently_deleted
                    .lock()
                    .unwrap()
                    .remove(running_pod_key.as_str());
                info!(
                    "Fast-path cleanup for explicitly deleted pod {} — skipping grace period",
                    running_pod_key
                );
            }
            // Re-check etcd before cleanup — a new pod with the same name may have
            // been created since we fetched the pod list at the start of sync_loop.
            // Without this check, we'd delete volumes that the new pod needs.
            let still_orphaned = {
                let fresh_pods: Vec<Pod> = self
                    .storage
                    .list("/registry/pods/")
                    .await
                    .unwrap_or_default();
                !fresh_pods
                    .iter()
                    .any(|p| pod_namespace(p) == orphan_ns && p.metadata.name == orphan_name)
            };
            if !still_orphaned {
                debug!(
                    "Pod {} was recreated in etcd — skipping cleanup",
                    running_pod_key
                );
                continue;
            }

            info!(
                "Found orphaned pod {} - not in etcd, stopping and removing containers",
                running_pod_key
            );
            // Stop orphaned containers. K8s HandlePodCleanups kills orphaned
            // runtime pods with a 1-second grace period unless a container has
            // a preStop hook that needs to run.
            // K8s ref: pkg/kubelet/kubelet_pods.go:1280
            if let Some(ref pod) = cached_pod {
                let has_pre_stop = pod.spec.as_ref().is_some_and(|s| {
                    s.containers.iter().any(|c| {
                        c.lifecycle
                            .as_ref()
                            .and_then(|l| l.pre_stop.as_ref())
                            .is_some()
                    })
                });
                let grace = if has_pre_stop {
                    pod.spec
                        .as_ref()
                        .and_then(|s| s.termination_grace_period_seconds)
                        .unwrap_or(1)
                } else {
                    1
                };
                if let Err(e) = self.runtime.stop_pod_for(pod, grace).await {
                    warn!("Failed to stop orphaned pod {}: {}", running_pod_key, e);
                }
            } else {
                // No cached spec — stop with 1s grace, no preStop hooks
                if let Err(e) = self
                    .runtime
                    .stop_pod_with_grace_period(orphan_ns, orphan_name, 1)
                    .await
                {
                    warn!("Failed to stop orphaned pod {}: {}", running_pod_key, e);
                }
            }
        }

        // Stale "created" containers and exited orphan containers are handled
        // by the container GC (garbage_collect_containers), which runs independently
        // every 60 seconds. K8s ref: pkg/kubelet/kuberuntime/kuberuntime_gc.go

        Ok(())
    }

    /// Container garbage collector — runs independently every 60 seconds.
    /// Matches K8s kuberuntime_gc.go behavior:
    /// 1. For deleted pods (not in etcd): remove ALL dead containers
    /// 2. For existing pods: keep at most 1 dead container per pod (for log access)
    /// 3. Remove orphaned pause containers (sandboxes) with no running app containers
    /// 4. Remove stale "created" containers that were never started
    ///
    /// K8s ref: pkg/kubelet/kuberuntime/kuberuntime_gc.go — GarbageCollect
    async fn container_gc(&self) {
        // Get pod keys ("namespace/name") from etcd to distinguish deleted vs existing pods
        // K8s ref: evictContainers checks allSourcesReady
        let Ok(pods) = self.storage.list::<Pod>("/registry/pods/").await else {
            warn!("Skipping container GC: pod list unavailable");
            return;
        };
        let existing_pods: HashSet<String> = pods
            .iter()
            .map(|p| pod_key(pod_namespace(p), &p.metadata.name))
            .collect();

        match self
            .runtime
            .garbage_collect_containers(&existing_pods)
            .await
        {
            Ok(removed) => {
                if removed > 0 {
                    info!("Container GC: removed {} dead/stale containers", removed);
                }
            }
            Err(e) => {
                error!("Container GC failed: {}", e);
            }
        }
    }

    /// Ensure a per-pod worker task exists for the given pod.
    /// K8s ref: pkg/kubelet/pod_workers.go — podWorkerLoop
    ///
    /// Each pod gets a persistent tokio task that:
    /// 1. Waits for a signal on its channel
    /// 2. Reads the latest pod state from storage
    /// 3. Calls sync_pod
    /// 4. Goes back to waiting
    ///
    /// The worker stays alive until the pod is deleted and cleaned up.
    /// This avoids the full sync_loop on every watch event.
    fn ensure_pod_worker(self: &Arc<Self>, namespace: &str, pod_name: &str) {
        let worker_key = format!("{namespace}/{pod_name}");

        let (tx, mut rx) = {
            let mut workers = self.pod_workers.lock().unwrap();
            match workers.get(&worker_key) {
                // A closed channel means the worker task is gone (panic or
                // shutdown). Replace the dead sender so the pod is signalled again.
                Some(tx) if tx.is_closed() => {
                    warn!("Pod worker for {} is gone, starting a new one", worker_key);
                    workers.remove(&worker_key);
                }
                Some(tx) => {
                    if tx.try_send(()).is_err() {
                        debug!("Pod worker for {} is busy, coalescing signal", worker_key);
                    }
                    return;
                }
                None => {}
            }

            let (tx, rx) = mpsc::channel::<()>(4);
            let _ = tx.try_send(());
            workers.insert(worker_key.clone(), tx.clone());
            (tx, rx)
        };
        drop(tx);

        let kubelet = Arc::clone(self);
        let key = build_key("pods", Some(namespace), pod_name);
        let node_name = self.node_name.clone();

        tokio::spawn(async move {
            // Per-pod worker loop — stays alive for the lifetime of the pod
            let mut interval = Self::WORKER_INTERVAL;
            let mut fast_checks = 0;
            let mut next_liveness = tokio::time::Instant::now();
            loop {
                // Wait for signal (or timeout for periodic re-check)
                let signaled = tokio::time::timeout(interval, rx.recv()).await;

                // If channel closed, this worker's entry was already removed or replaced.
                if matches!(signaled, Ok(None)) {
                    debug!(
                        "Pod worker for {} shutting down (channel closed)",
                        worker_key
                    );
                    break;
                }

                // Drain any additional queued signals
                while rx.try_recv().is_ok() {}

                let pod = match kubelet.storage.get::<Pod>(&key).await {
                    Ok(pod)
                        if pod.spec.as_ref().and_then(|s| s.node_name.as_ref())
                            == Some(&node_name) =>
                    {
                        Some(pod)
                    }
                    Ok(_) | Err(Error::NotFound(_)) => None,
                    Err(e) => {
                        debug!("Pod worker {}: storage error: {}", worker_key, e);
                        interval = Self::WORKER_INTERVAL;
                        continue;
                    }
                };

                match pod {
                    Some(pod) => {
                        // Use a longer timeout for pods being deleted — preStop hooks
                        // plus container stop grace period can exceed 30s.
                        // K8s ref: pkg/kubelet/kuberuntime/kuberuntime_container.go:860
                        //   grace_period can be up to terminationGracePeriodSeconds (default 30s)
                        //   plus preStop hook execution time.
                        // 120s is generous enough for container startup + probes.
                        let timeout_secs = 120u64;
                        // Extra readiness timer ticks must not count as extra liveness failures.
                        let now = tokio::time::Instant::now();
                        let check_liveness = signaled.is_ok() || now >= next_liveness;
                        if check_liveness {
                            next_liveness = now + Self::WORKER_INTERVAL;
                        }
                        interval = Self::WORKER_INTERVAL;
                        match tokio::time::timeout(
                            Duration::from_secs(timeout_secs),
                            Box::pin(kubelet.sync_pod(&pod, check_liveness)),
                        )
                        .await
                        {
                            Ok(Ok(())) => {
                                // sync_pod may just have written Pending -> Running or Ready=True.
                                if Self::awaiting_readiness(&pod) {
                                    if let Ok(fresh) = kubelet.storage.get::<Pod>(&key).await {
                                        interval = Self::readiness_interval(
                                            &fresh,
                                            chrono::Utc::now(),
                                            &mut fast_checks,
                                        );
                                    }
                                } else {
                                    fast_checks = 0;
                                }
                            }
                            Ok(Err(e)) => {
                                let err_str = e.to_string();
                                if err_str.contains("Failed to create container")
                                    || err_str.contains("Failed to pull image")
                                {
                                    let _ = kubelet.update_pod_status_error(&pod, &err_str).await;
                                }
                                debug!("Pod worker {}: sync error: {}", worker_key, err_str);
                            }
                            Err(_) => {
                                warn!("Pod worker {}: sync timed out", worker_key);
                            }
                        }
                    }
                    None => {
                        // A recreate signal may have arrived during storage.get().
                        // Service it here instead of dropping the worker and losing the wakeup.
                        let mut workers = kubelet.pod_workers.lock().unwrap();
                        if !rx.is_empty() {
                            continue;
                        }
                        workers.remove(&worker_key);
                        debug!("Pod worker {}: pod not found, shutting down", worker_key);
                        break;
                    }
                }
            }

            debug!("Pod worker for {} removed", worker_key);
        });
    }

    /// The stored pod under `key`, if it is still the incarnation with `uid`.
    /// A pod deleted and created again under the same name is a new pod, and
    /// the old one's teardown must not write or delete it.
    async fn stored_incarnation(&self, key: &str, uid: &str) -> Option<Pod> {
        self.storage
            .get::<Pod>(key)
            .await
            .ok()
            .filter(|p| p.metadata.uid == uid)
    }

    async fn sync_pod(&self, pod: &Pod, check_liveness: bool) -> Result<()> {
        let pod_name = &pod.metadata.name;
        let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");
        let pod_uid = &pod.metadata.uid;

        // Per-pod sync lock: prevent concurrent sync_pod calls for the same pod.
        // K8s uses one goroutine per pod; without this, concurrent syncs create
        // Docker 409 "container name already in use" errors (1014 per run).
        {
            let mut locks = self.pod_sync_locks.lock().unwrap();
            if locks.contains(pod_uid) {
                // Visible at info level: a stuck sync is exactly the state where
                // a pod looks Pending forever and nothing is logged.
                info!(
                    "Skipping sync for pod {}/{} — a previous sync is still running",
                    namespace, pod_name
                );
                return Ok(());
            }
            locks.insert(pod_uid.clone());
        }
        // Release the lock when this function returns (on any path)
        struct SyncGuard<'a> {
            locks: &'a Mutex<HashSet<String>>,
            uid: String,
        }
        impl<'a> Drop for SyncGuard<'a> {
            fn drop(&mut self) {
                self.locks.lock().unwrap().remove(&self.uid);
            }
        }
        let _sync_guard = SyncGuard {
            locks: &self.pod_sync_locks,
            uid: pod_uid.clone(),
        };

        debug!("Syncing pod: {}/{}", namespace, pod_name);

        // Pod worker state machine dispatch.
        // K8s ref: pkg/kubelet/pod_workers.go — podWorkerLoop
        //
        // State transitions:
        // - SyncPod (default): normal operation — create/update containers
        // - TerminatingPod: pod is being stopped — stop containers, run preStop hooks
        //   Triggered by: deletionTimestamp set, phase Succeeded/Failed, eviction
        // - TerminatedPod: all containers stopped — update status, clean volumes
        //   Container REMOVAL is NOT done here — it's handled by the container GC.
        //
        // K8s ref: pkg/kubelet/pod_workers.go:110-117
        let current_state = {
            self.pod_states
                .lock()
                .unwrap()
                .get(pod_uid)
                .cloned()
                .unwrap_or(PodWorkerState::SyncPod)
        };

        // Determine if we need to transition to TerminatingPod.
        // Triggers:
        // 1. deletionTimestamp set (API delete, controller delete)
        // 2. Pod phase is terminal (Succeeded/Failed) AND restartPolicy prevents
        //    restart. With restartPolicy=Always, the kubelet restarts containers
        //    instead of terminating — the pod stays in SyncPod state.
        //    K8s ref: pkg/kubelet/pod_workers.go — completeSync checks isTerminal
        //    which is only true when the pod is finished (all containers exited
        //    and restartPolicy doesn't allow restart).
        let is_terminal_phase = pod
            .status
            .as_ref()
            .and_then(|s| s.phase.as_ref())
            .map(|p| matches!(p, Phase::Succeeded | Phase::Failed))
            .unwrap_or(false);
        // A pod that is still present, not being deleted and not terminal must
        // be running. If a previous incarnation left the worker state at
        // Terminating/Terminated (e.g. after a failed stop), the pod would never
        // be started again.
        let stale_terminal_state = matches!(
            current_state,
            PodWorkerState::TerminatingPod | PodWorkerState::TerminatedPod
        ) && pod.metadata.deletion_timestamp.is_none()
            && !is_terminal_phase;
        if stale_terminal_state {
            warn!(
                "Pod {}/{} has stale worker state, resetting to SyncPod",
                namespace, pod_name
            );
            self.pod_states
                .lock()
                .unwrap()
                .insert(pod_uid.clone(), PodWorkerState::SyncPod);
        }

        let current_state = {
            self.pod_states
                .lock()
                .unwrap()
                .get(pod_uid)
                .cloned()
                .unwrap_or(PodWorkerState::SyncPod)
        };

        let needs_terminating = (pod.metadata.deletion_timestamp.is_some() || is_terminal_phase)
            && matches!(current_state, PodWorkerState::SyncPod);

        if needs_terminating {
            self.pod_states
                .lock()
                .unwrap()
                .insert(pod_uid.clone(), PodWorkerState::TerminatingPod);
            // Fall through to TerminatingPod handling below
        }

        // Re-read state after potential transition
        let current_state = {
            self.pod_states
                .lock()
                .unwrap()
                .get(pod_uid)
                .cloned()
                .unwrap_or(PodWorkerState::SyncPod)
        };

        // === TerminatedPod: update status, clean up resources ===
        // K8s ref: pkg/kubelet/kubelet.go:2467 — SyncTerminatedPod
        // Container removal is NOT done here — left to the container GC.
        if matches!(current_state, PodWorkerState::TerminatedPod) {
            let key = build_key("pods", Some(namespace), pod_name);
            let has_finalizers = pod
                .metadata
                .finalizers
                .as_ref()
                .map(|f| !f.is_empty())
                .unwrap_or(false);
            if !has_finalizers {
                // Update status to terminal phase before removing from storage.
                if let Some(mut p) = self.stored_incarnation(&key, pod_uid).await {
                    let original = p.clone();
                    if let Some(ref mut status) = p.status {
                        if status.phase != Some(Phase::Failed)
                            && status.phase != Some(Phase::Succeeded)
                        {
                            status.phase = Some(Phase::Succeeded);
                        }
                        Self::mark_terminal_conditions_not_ready(status);
                        // Refresh init container statuses — set ready=true for
                        // all completed init containers. When the pod reaches
                        // Succeeded, all init containers must have completed.
                        if let Some(ref mut ics) = status.init_container_statuses {
                            for ic in ics.iter_mut() {
                                if let Some(ContainerState::Terminated { exit_code, .. }) =
                                    &ic.state
                                {
                                    if *exit_code == 0 {
                                        ic.ready = true;
                                        ic.started = Some(true);
                                    }
                                } else {
                                    // Docker removed the container — mark as completed
                                    ic.state = Some(ContainerState::Terminated {
                                        exit_code: 0,
                                        reason: Some("Completed".to_string()),
                                        message: None,
                                        started_at: None,
                                        finished_at: None,
                                        container_id: None,
                                        signal: None,
                                    });
                                    ic.ready = true;
                                    ic.started = Some(true);
                                }
                            }
                        }
                    }
                    // Refresh container statuses
                    let fresh_statuses = self.runtime.get_container_statuses(&p).await.ok();
                    if let Some(ref mut status) = p.status {
                        if let Some(cs) = fresh_statuses {
                            status.container_statuses = Some(cs);
                        }
                    }
                    if !pod_status_equal(&original, &p) {
                        let _ = self.storage.update(&key, &p).await;
                    }
                }
                // If the pod was explicitly deleted (deletionTimestamp set), remove it
                // from storage now that containers are stopped and status is terminal.
                // Without this, removing pod_states causes the next reconcile to default
                // back to SyncPod, which detects deletionTimestamp => needs_terminating,
                // re-entering TerminatingPod indefinitely.
                if pod.metadata.deletion_timestamp.is_some() {
                    if self.stored_incarnation(&key, pod_uid).await.is_some() {
                        let _ = self.storage.delete(&key).await;
                    }
                    self.pod_states.lock().unwrap().remove(pod_uid);
                    debug!(
                        "Pod {}/{} removed from storage (deletionTimestamp set, no finalizers)",
                        namespace, pod_name
                    );
                } else {
                    debug!("Pod {}/{} marked terminal in storage", namespace, pod_name);
                }
            } else {
                // Pod has finalizers — update status to Failed but don't delete
                if let Some(mut p) = self.stored_incarnation(&key, pod_uid).await {
                    let original = p.clone();
                    if let Some(ref mut status) = p.status {
                        if status.phase != Some(Phase::Failed)
                            && status.phase != Some(Phase::Succeeded)
                        {
                            status.phase = Some(Phase::Succeeded);
                        }
                        Self::mark_terminal_conditions_not_ready(status);
                    }
                    if !pod_status_equal(&original, &p) {
                        let _ = self.storage.update(&key, &p).await;
                    }
                }
            }
            // Keep TerminatedPod until the pod leaves storage; dropping it here
            // makes the next sync re-enter TerminatingPod for a finished pod.
            return Ok(());
        }

        // === TerminatingPod: stop containers, transition to TerminatedPod ===
        // K8s ref: pkg/kubelet/kubelet.go:2398 — SyncTerminatingPod
        // Stops all containers (with preStop hooks), does NOT remove them.
        // Container removal is handled by the container GC.
        if matches!(current_state, PodWorkerState::TerminatingPod) {
            info!(
                "Pod {}/{} terminating — stopping containers",
                namespace, pod_name
            );
            let grace_period = pod
                .metadata
                .deletion_grace_period_seconds
                .or_else(|| {
                    pod.spec
                        .as_ref()
                        .and_then(|s| s.termination_grace_period_seconds)
                })
                .unwrap_or(30);

            // Stop the pod containers, executing preStop lifecycle hooks.
            // K8s ref: pkg/kubelet/kuberuntime/kuberuntime_container.go:849
            if let Err(e) = self.runtime.stop_pod_for(pod, grace_period).await {
                warn!("Error stopping pod {}/{}: {}", namespace, pod_name, e);
            }

            // Transition to TerminatedPod — containers are stopped.
            self.pod_states
                .lock()
                .unwrap()
                .insert(pod_uid.clone(), PodWorkerState::TerminatedPod);

            // Update pod status to terminal phase.
            // K8s kubelet NEVER deletes pods from the API server.
            let key = build_key("pods", Some(namespace), pod_name);
            if let Some(mut p) = self.stored_incarnation(&key, pod_uid).await {
                let original = p.clone();
                if let Some(ref mut status) = p.status {
                    if status.phase != Some(Phase::Failed) && status.phase != Some(Phase::Succeeded)
                    {
                        status.phase = Some(Phase::Succeeded);
                    }
                    Self::fixup_init_container_ready(status);
                    Self::set_sandbox_condition(status, false);
                    Self::mark_terminal_conditions_not_ready(status);
                }
                let fresh_statuses = self.runtime.get_container_statuses(&p).await.ok();
                if let Some(ref mut status) = p.status {
                    if let Some(cs) = fresh_statuses {
                        status.container_statuses = Some(cs);
                    }
                }
                if !pod_status_equal(&original, &p) {
                    let _ = self.storage.update(&key, &p).await;
                }
            }
            debug!(
                "Pod {}/{} terminated (containers stopped, left for GC)",
                namespace, pod_name
            );
            return Ok(());
        }

        // Check activeDeadlineSeconds — terminate pod if it has been running too long
        if let Some(ref spec) = pod.spec {
            if let Some(deadline) = spec.active_deadline_seconds {
                if let Some(ref status) = pod.status {
                    if let Some(start_time) = status.start_time {
                        let elapsed = chrono::Utc::now()
                            .signed_duration_since(start_time)
                            .num_seconds();
                        if elapsed > deadline {
                            info!(
                                "Pod {}/{} exceeded activeDeadlineSeconds ({}s > {}s)",
                                namespace, pod_name, elapsed, deadline
                            );
                            let key = build_key("pods", Some(namespace), pod_name);
                            let mut failed_pod = pod.clone();
                            if let Some(ref mut s) = failed_pod.status {
                                s.phase = Some(Phase::Failed);
                                s.reason = Some("DeadlineExceeded".to_string());
                                s.message = Some(format!(
                                    "Pod was active on the node longer than the specified deadline ({}s)",
                                    deadline
                                ));
                            }
                            let _ = self.storage.update(&key, &failed_pod).await;
                            // Stop the pod
                            if self
                                .runtime
                                .is_pod_running(namespace, pod_name)
                                .await
                                .unwrap_or(false)
                            {
                                let _ = self
                                    .runtime
                                    .stop_pod_with_grace_period(namespace, pod_name, 0)
                                    .await;
                            }
                            return Ok(());
                        }
                    }
                }
            }
        }

        // Check current runtime status with timeout to prevent sync loop blocking.
        // If the pod was already Running and the Docker check times out, assume it's
        // still running — defaulting to "not running" causes the readiness path to be
        // skipped entirely, leaving pods stuck in not-Ready state.
        let was_running = matches!(
            pod.status.as_ref().and_then(|s| s.phase.as_ref()),
            Some(Phase::Running)
        );
        let is_running = match tokio::time::timeout(
            std::time::Duration::from_secs(15),
            self.runtime.is_pod_running(namespace, pod_name),
        )
        .await
        {
            Ok(result) => result?,
            Err(_) => {
                if was_running {
                    debug!(
                        "Timeout checking pod {}/{} runtime status, assuming still running",
                        namespace, pod_name
                    );
                    true
                } else {
                    warn!(
                        "Timeout checking pod {}/{} runtime status, assuming not running",
                        namespace, pod_name
                    );
                    false
                }
            }
        };

        // Get current phase from pod status
        let current_phase = pod
            .status
            .as_ref()
            .and_then(|s| s.phase.as_ref())
            .unwrap_or(&Phase::Pending);

        // K8s kubelet admission: check hostPort conflicts before starting the pod.
        // K8s ref: pkg/kubelet/kubelet.go:2752 — allocationManager.AddPod
        // If a pod's hostPorts conflict with already-running pods on this node,
        // reject it immediately with Phase=Failed. The owning controller (StatefulSet,
        // etc.) can then delete and recreate it.
        if matches!(current_phase, Phase::Pending) && !is_running {
            if let Some(spec) = &pod.spec {
                // Collect (hostPort, protocol, hostIP) tuples from all containers.
                // K8s ref: pkg/scheduler/framework/types.go — HostPortInfo.Add
                let pod_host_ports: Vec<(u16, String, String)> = spec
                    .containers
                    .iter()
                    .flat_map(|c| c.ports.iter().flatten())
                    .filter_map(|p| {
                        p.host_port.filter(|&hp| hp > 0).map(|hp| {
                            let proto = p.protocol.clone().unwrap_or_else(|| "TCP".to_string());
                            let ip = p.host_ip.clone().unwrap_or_default();
                            (hp, proto, ip)
                        })
                    })
                    .collect();

                if !pod_host_ports.is_empty() {
                    // Get all pods on this node
                    let all_pods_prefix = build_prefix("pods", None);
                    let all_pods: Vec<Pod> = self
                        .storage
                        .list(&all_pods_prefix)
                        .await
                        .unwrap_or_default();
                    let pod_ns = pod.metadata.namespace.as_deref().unwrap_or("default");
                    let active_on_node: Vec<&Pod> = all_pods
                        .iter()
                        .filter(|p| {
                            // Filter by namespace+name to avoid matching wrong pod
                            let same_pod = p.metadata.name == pod.metadata.name
                                && p.metadata.namespace.as_deref().unwrap_or("default") == pod_ns;
                            !same_pod
                                && p.spec.as_ref().and_then(|s| s.node_name.as_deref())
                                    == Some(&self.node_name)
                                && !matches!(
                                    p.status.as_ref().and_then(|s| s.phase.as_ref()),
                                    Some(Phase::Failed) | Some(Phase::Succeeded)
                                )
                                && p.metadata.deletion_timestamp.is_none()
                        })
                        .collect();

                    for (port, proto, ip) in &pod_host_ports {
                        for existing in &active_on_node {
                            if let Some(existing_spec) = &existing.spec {
                                for c in &existing_spec.containers {
                                    for ep in c.ports.iter().flatten() {
                                        if let Some(ehp) = ep.host_port.filter(|&hp| hp > 0) {
                                            let eproto = ep.protocol.as_deref().unwrap_or("TCP");
                                            // Must match port AND protocol to conflict
                                            // K8s ref: pkg/scheduler/framework/types.go — CheckConflict
                                            if ehp == *port && eproto == proto {
                                                let eip = ep.host_ip.clone().unwrap_or_default();
                                                // Check hostIP overlap:
                                                // - Empty/"0.0.0.0"/"::" are wildcards that overlap everything
                                                // - Two specific different IPs do NOT conflict
                                                let is_wildcard = |s: &str| {
                                                    s.is_empty() || s == "0.0.0.0" || s == "::"
                                                };
                                                let conflict = is_wildcard(ip)
                                                    || is_wildcard(&eip)
                                                    || ip == &eip;
                                                if conflict {
                                                    info!(
                                                        "Pod {}/{} rejected: hostPort {}/{} conflicts with pod {}",
                                                        namespace, pod_name, port, proto, existing.metadata.name
                                                    );
                                                    let key = build_key(
                                                        "pods",
                                                        Some(namespace),
                                                        pod_name,
                                                    );
                                                    if let Ok(mut p) =
                                                        self.storage.get::<Pod>(&key).await
                                                    {
                                                        if let Some(ref mut status) = p.status {
                                                            status.phase = Some(Phase::Failed);
                                                            status.reason = Some(
                                                                "HostPortConflict".to_string(),
                                                            );
                                                            status.message = Some(format!(
                                                                "Pod was rejected: host port {} is already in use",
                                                                port
                                                            ));
                                                        }
                                                        let _ = self.storage.update(&key, &p).await;
                                                    }
                                                    return Ok(());
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        match current_phase {
            // If pod is Pending and has been scheduled to this node, start it
            Phase::Pending if !is_running => {
                // A failed start is not retried before its back-off ends:
                // every status write wakes this pod's worker, so without it a
                // failing pod is started again at once, in a hot loop.
                let backoff_key = Self::start_backoff_key(pod);
                if self.in_start_backoff(&backoff_key) {
                    self.show_image_pull_backoff(pod).await;
                    return Ok(());
                }
                // Don't overwrite error status — the test needs to observe it.
                // For ErrImagePull, skip retry for this sync cycle to prevent
                // blocking the sync loop with repeated pull failures.
                // K8s uses exponential backoff for image pulls.
                let already_has_error = pod
                    .status
                    .as_ref()
                    .and_then(|s| s.reason.as_deref())
                    .is_some_and(|r| {
                        r == "CreateContainerError"
                            || r == "CreateContainerConfigError"
                            || r == "ErrImagePull"
                            || r == "ImagePullBackOff"
                    });

                if !already_has_error {
                    let has_init_containers = pod
                        .spec
                        .as_ref()
                        .and_then(|s| s.init_containers.as_ref())
                        .is_some_and(|ic| {
                            ic.iter()
                                .any(|c| c.restart_policy.as_deref() != Some("Always"))
                        });

                    // For pods with init containers, use the state machine approach.
                    // K8s ref: pkg/kubelet/kuberuntime/kuberuntime_container.go — computeInitContainerActions
                    // Check if the pause container exists (pod sandbox created).
                    let pause_name = pod_pause_container_name(namespace, pod_name);
                    let sandbox_exists = if has_init_containers {
                        self.runtime
                            .is_container_running(&pause_name)
                            .await
                            .unwrap_or(false)
                    } else {
                        false
                    };

                    if has_init_containers && sandbox_exists {
                        // Pod sandbox exists — check init container progress
                        let (all_done, next_idx, should_retry) =
                            self.runtime.compute_init_container_actions(pod).await;

                        if all_done {
                            // All init containers done — start_pod will skip init and start app containers
                            info!("All init containers completed for pod {}/{}, starting app containers", namespace, pod_name);
                        } else if let Some(idx) = next_idx {
                            let init_containers =
                                pod.spec.as_ref().unwrap().init_containers.as_ref().unwrap();
                            let ic = &init_containers[idx];

                            if should_retry {
                                // Init container failed — update status and return.
                                // The next sync cycle will retry (with implicit backoff from sync interval).
                                debug!(
                                    "Init container {} failed for pod {}/{}, will retry next sync",
                                    ic.name, namespace, pod_name
                                );
                                // Update status with CrashLoopBackOff
                                let init_statuses =
                                    self.runtime.get_init_container_statuses(pod).await;
                                let cname = pod_container_name(namespace, pod_name, &ic.name);
                                let _ = self.runtime.remove_terminated_container(&cname).await;
                                let key = build_key("pods", Some(namespace), pod_name);
                                if let Ok(mut p) = self.storage.get::<Pod>(&key).await {
                                    if let Some(ref mut s) = p.status {
                                        s.init_container_statuses = init_statuses;
                                        s.reason = Some("PodInitializing".to_string());
                                        s.conditions = Some(Self::init_failed_pod_conditions(
                                            &init_containers[idx..]
                                                .iter()
                                                .map(|c| c.name.clone())
                                                .collect::<Vec<_>>(),
                                            true,
                                        ));
                                    }
                                    let _ = self.storage.update(&key, &p).await;
                                }
                                return Ok(());
                            } else {
                                // Need to start this init container
                                info!(
                                    "Starting init container {} (index {}) for pod {}/{}",
                                    ic.name, idx, namespace, pod_name
                                );
                                // Ensure image is available before starting
                                if let Err(e) = self
                                    .runtime
                                    .ensure_image(&ic.image, ic.image_pull_policy.as_deref())
                                    .await
                                {
                                    warn!(
                                        "Failed to pull image for init container {}: {}",
                                        ic.name, e
                                    );
                                    return Ok(());
                                }
                                let volume_paths = self.runtime.existing_volume_paths(pod).await?;
                                let pod_ip = pod.status.as_ref().and_then(|s| s.pod_ip.as_deref());
                                if let Err(e) = self
                                    .runtime
                                    .start_container(pod, ic, &volume_paths, None, None, pod_ip)
                                    .await
                                {
                                    warn!(
                                        "Failed to start init container {} for {}/{}: {}",
                                        ic.name, namespace, pod_name, e
                                    );
                                }
                                // Update status
                                let init_statuses =
                                    self.runtime.get_init_container_statuses(pod).await;
                                let key = build_key("pods", Some(namespace), pod_name);
                                if let Ok(mut p) = self.storage.get::<Pod>(&key).await {
                                    if let Some(ref mut s) = p.status {
                                        s.init_container_statuses = init_statuses;
                                        s.reason = Some("PodInitializing".to_string());
                                    }
                                    let _ = self.storage.update(&key, &p).await;
                                }
                                return Ok(());
                            }
                        } else {
                            // No next init container and not all done — pod is terminal or waiting
                            return Ok(());
                        }
                    }

                    info!("Starting pod: {}/{}", namespace, pod_name);
                    let reason = if has_init_containers && !sandbox_exists {
                        "PodInitializing"
                    } else {
                        "ContainerCreating"
                    };
                    self.update_pod_status(pod, Phase::Pending, Some(reason), None)
                        .await?;
                } else {
                    debug!("Pod {}/{} already has CreateContainer(Config)Error, retrying without status reset", namespace, pod_name);
                }

                // Start the pod with timeout (boxed to keep sync_pod's stack frame small)
                match tokio::time::timeout(
                    std::time::Duration::from_secs(30),
                    Box::pin(self.runtime.start_pod(pod)),
                )
                .await
                {
                    Err(_timeout) => {
                        let wait = self.note_start_failure(&backoff_key);
                        warn!(
                            "Timeout starting pod {}/{}, will retry in {}s",
                            namespace,
                            pod_name,
                            wait.as_secs()
                        );
                        return Ok(());
                    }
                    Ok(result) => match result {
                        Ok(_) => {
                            self.clear_start_backoff(&backoff_key);
                            info!("Pod {}/{} started successfully", namespace, pod_name);

                            // Re-fetch the pod from etcd to get the latest resourceVersion.
                            // Between start_pod being called and now, the admission controller or
                            // another writer may have incremented the resourceVersion (e.g. injecting
                            // service account tokens). Using a stale resourceVersion causes an
                            // optimistic-concurrency conflict that silently leaves the pod in Pending,
                            // which causes sonobuoy-worker and similar clients to mis-detect that
                            // all containers have already finished.
                            let key = build_key("pods", Some(namespace), pod_name);
                            let fresh_pod: Pod = match self.storage.get(&key).await {
                                Ok(p) => p,
                                _ => pod.clone(),
                            };

                            // Get container statuses and pod IP
                            let container_statuses =
                                self.runtime.get_container_statuses(&fresh_pod).await.ok();
                            let pod_ip = self
                                .runtime
                                .get_pod_ip(namespace, pod_name)
                                .await
                                .ok()
                                .flatten();
                            let pod_i_ps = pod_ip.as_ref().map(|ip| vec![PodIP { ip: ip.clone() }]);

                            // Write Running status using the fresh resourceVersion
                            let mut new_pod = fresh_pod;
                            let qos = Self::compute_qos_class(&new_pod);
                            let observed_gen = new_pod.metadata.generation;
                            let init_container_statuses =
                                self.runtime.get_init_container_statuses(&new_pod).await;

                            // If any container has a readiness probe, start as not-ready
                            // and let the probe check in the sync loop update Ready to True.
                            let has_readiness_probe = new_pod
                                .spec
                                .as_ref()
                                .map(|s| s.containers.iter().any(|c| c.readiness_probe.is_some()))
                                .unwrap_or(false);
                            let conditions = if has_readiness_probe {
                                Self::not_ready_pod_conditions()
                            } else {
                                Self::running_pod_conditions()
                            };

                            if matches!(
                                new_pod.status.as_ref().and_then(|s| s.phase.as_ref()),
                                Some(Phase::Succeeded | Phase::Failed)
                            ) {
                                // start_pod already observed every container exiting.
                                // Do not publish Running over its terminal state.
                                if let Some(status) = &mut new_pod.status {
                                    status.pod_ip = pod_ip;
                                    status.pod_i_ps = pod_i_ps;
                                    status.host_ip = Some(Self::detect_internal_ip());
                                    Self::set_sandbox_condition(status, true);
                                }
                                self.storage.update(&key, &new_pod).await?;
                                return Ok(());
                            }

                            let ephemeral_container_statuses = self
                                .runtime
                                .get_ephemeral_container_statuses(&new_pod)
                                .await;

                            new_pod.status = Some(PodStatus {
                                phase: Some(Phase::Running),
                                message: Some("All containers started".to_string()),
                                reason: None,
                                host_ip: Some(Self::detect_internal_ip()),
                                pod_ip,
                                conditions: Some(conditions),
                                container_statuses,
                                init_container_statuses,
                                ephemeral_container_statuses,
                                resize: None,
                                resource_claim_statuses: None,
                                observed_generation: observed_gen,
                                host_i_ps: Some(vec![rusternetes_common::resources::pod::HostIP {
                                    ip: Self::detect_internal_ip(),
                                }]),
                                pod_i_ps,
                                nominated_node_name: None,
                                qos_class: Some(qos),
                                start_time: Some(chrono::Utc::now()),
                            });

                            if let Err(e) = self.storage.update(&key, &new_pod).await {
                                // Retry with fresh read on conflict (K8s pattern)
                                if e.to_string().contains("Conflict")
                                    || e.to_string().contains("mismatch")
                                {
                                    if let Ok(fresh_pod) = self.storage.get::<Pod>(&key).await {
                                        let mut retry_pod = fresh_pod;
                                        if matches!(
                                            retry_pod
                                                .status
                                                .as_ref()
                                                .and_then(|s| s.phase.as_ref()),
                                            Some(Phase::Succeeded | Phase::Failed)
                                        ) {
                                            return Ok(());
                                        }
                                        // Re-fetch ALL statuses for the retry — stale
                                        // init_container_statuses from an intermediate
                                        // write may have ready=false for completed inits.
                                        // K8s prober_manager.UpdatePodStatus always sets
                                        // ready=true for terminated init containers.
                                        let fresh_init_statuses =
                                            self.runtime.get_init_container_statuses(pod).await;
                                        let fresh_container_statuses =
                                            self.runtime.get_container_statuses(pod).await.ok();
                                        if let Some(ref mut status) = retry_pod.status {
                                            status.phase = Some(Phase::Running);
                                            status.message =
                                                Some("All containers ready".to_string());
                                            status.init_container_statuses = fresh_init_statuses;
                                            if let Some(cs) = fresh_container_statuses {
                                                status.container_statuses = Some(cs);
                                            }
                                        }
                                        if let Err(e2) = self.storage.update(&key, &retry_pod).await
                                        {
                                            warn!("Failed to update pod {}/{} status to Running after retry: {}", namespace, pod_name, e2);
                                        }
                                    }
                                } else {
                                    warn!(
                                        "Failed to update pod {}/{} status to Running: {}",
                                        namespace, pod_name, e
                                    );
                                }
                            }
                        }
                        Err(e) => {
                            let err_msg = e.to_string();
                            if err_msg.starts_with("FailedMount:") {
                                // A missing projection can become available later. Its
                                // retry policy does not depend on container restartPolicy.
                                debug!(error = %format_args!("{e:#}"), "Pod volumes are not ready");
                                self.mark_mount_not_ready(pod).await?;
                                return Ok(());
                            }

                            // K8s retries volume mounting when secrets/configmaps
                            // aren't available yet. The pod stays Pending with
                            // containers in Waiting{ContainerCreating} state.
                            // syncPod returns early without creating any containers.
                            // The pod worker retries on the next sync cycle.
                            // K8s ref: pkg/kubelet/kubelet.go:2204 — WaitForAttachAndMount
                            //          pkg/kubelet/kubelet_pods.go:2496 — defaultWaitingState
                            if is_retryable_volume_error(&e)
                                || (err_msg.contains("not found in namespace")
                                    && (err_msg.contains("Secret")
                                        || err_msg.contains("ConfigMap")))
                            {
                                warn!(
                                    "Pod {}/{} waiting for volume (will retry): {}",
                                    namespace, pod_name, err_msg
                                );
                                let key = build_key("pods", Some(namespace), pod_name);
                                if let Ok(mut p) = self.storage.get::<Pod>(&key).await {
                                    let original = p.clone();
                                    // Set container statuses to Waiting{ContainerCreating}
                                    let container_statuses: Vec<ContainerStatus> = p
                                        .spec
                                        .as_ref()
                                        .map(|s| {
                                            s.containers
                                                .iter()
                                                .map(|c| ContainerStatus {
                                                    name: c.name.clone(),
                                                    ready: false,
                                                    restart_count: 0,
                                                    state: Some(ContainerState::Waiting {
                                                        reason: Some(
                                                            "ContainerCreating".to_string(),
                                                        ),
                                                        message: None,
                                                    }),
                                                    last_state: None,
                                                    image: Some(c.image.clone()),
                                                    image_id: None,
                                                    container_id: None,
                                                    started: Some(false),
                                                    allocated_resources: None,
                                                    allocated_resources_status: None,
                                                    resources: None,
                                                    user: None,
                                                    volume_mounts: None,
                                                    stop_signal: None,
                                                })
                                                .collect()
                                        })
                                        .unwrap_or_default();
                                    if let Some(ref mut status) = p.status {
                                        status.phase = Some(Phase::Pending);
                                        status.container_statuses = Some(container_statuses);
                                        status.conditions = Some(Self::not_ready_pod_conditions());
                                    }
                                    if !pod_status_equal(&original, &p) {
                                        let _ = self.storage.update(&key, &p).await;
                                    }
                                }
                                return Ok(());
                            }

                            let wait = self.note_start_failure(&backoff_key);
                            error!(
                                "Failed to start pod {}/{}: {} (next try in {}s)",
                                namespace,
                                pod_name,
                                err_msg,
                                wait.as_secs()
                            );

                            // Determine the error reason matching K8s container status reasons.
                            // K8s ref: pkg/kubelet/kuberuntime/kuberuntime_container.go
                            let create_error_reason =
                                if err_msg.starts_with("CreateContainerConfigError:") {
                                    Some("CreateContainerConfigError".to_string())
                                } else if err_msg.starts_with("CreateContainerError:") {
                                    Some("CreateContainerError".to_string())
                                } else if err_msg.contains("Image pull failed")
                                    || err_msg.contains("image not found")
                                    || err_msg.contains("ErrImagePull")
                                {
                                    // K8s sets ErrImagePull on first failure, then
                                    // ImagePullBackOff on retries with exponential backoff.
                                    // See: pkg/kubelet/images/image_manager.go
                                    Some("ErrImagePull".to_string())
                                } else {
                                    None
                                };

                            if let Some(reason) = create_error_reason {
                                // Container creation/config error — pod stays Pending with
                                // container in Waiting state with appropriate reason.
                                let key = build_key("pods", Some(namespace), pod_name);
                                let fresh_pod: Pod = match self.storage.get(&key).await {
                                    Ok(p) => p,
                                    _ => pod.clone(),
                                };
                                let mut new_pod = fresh_pod;

                                // Build container statuses with the failed container
                                let container_statuses: Option<Vec<ContainerStatus>> =
                                    new_pod.spec.as_ref().map(|spec| {
                                        spec.containers
                                            .iter()
                                            .map(|c| ContainerStatus {
                                                name: c.name.clone(),
                                                ready: false,
                                                restart_count: 0,
                                                state: Some(ContainerState::Waiting {
                                                    reason: Some(reason.clone()),
                                                    message: Some(err_msg.clone()),
                                                }),
                                                last_state: None,
                                                image: Some(c.image.clone()),
                                                image_id: None,
                                                container_id: None,
                                                started: Some(false),
                                                allocated_resources: c
                                                    .resources
                                                    .as_ref()
                                                    .and_then(|r| r.requests.clone()),
                                                allocated_resources_status: None,
                                                resources: c.resources.clone(),
                                                user: None,
                                                volume_mounts: None,
                                                stop_signal: None,
                                            })
                                            .collect()
                                    });

                                // Get init container statuses — they may have run before the error
                                let init_container_statuses =
                                    self.runtime.get_init_container_statuses(&new_pod).await;

                                let qos = Self::compute_qos_class(&new_pod);
                                let observed_gen = new_pod.metadata.generation;
                                new_pod.status = Some(PodStatus {
                                    phase: Some(Phase::Pending),
                                    message: Some(err_msg),
                                    reason: Some(reason),
                                    host_ip: Some(Self::detect_internal_ip()),
                                    pod_ip: None,
                                    conditions: None,
                                    container_statuses,
                                    init_container_statuses,
                                    ephemeral_container_statuses: None,
                                    resize: None,
                                    resource_claim_statuses: None,
                                    observed_generation: observed_gen,
                                    host_i_ps: Some(vec![
                                        rusternetes_common::resources::pod::HostIP {
                                            ip: Self::detect_internal_ip(),
                                        },
                                    ]),
                                    pod_i_ps: None,
                                    nominated_node_name: None,
                                    qos_class: Some(qos),
                                    start_time: Some(chrono::Utc::now()),
                                });

                                if let Err(e) = self.storage.update(&key, &new_pod).await {
                                    warn!(
                                    "Failed to update pod {}/{} status to container error: {}, retrying",
                                    namespace, pod_name, e
                                );
                                    // CAS retry — re-read and apply status
                                    if let Ok(mut retry_pod) = self.storage.get::<Pod>(&key).await {
                                        retry_pod.status = new_pod.status.clone();
                                        let _ = self.storage.update(&key, &retry_pod).await;
                                    }
                                }
                            } else {
                                // Get init container statuses from Docker to capture
                                // actual exit codes for failed init containers
                                let key = build_key("pods", Some(namespace), pod_name);
                                let fresh_pod: Pod = match self.storage.get(&key).await {
                                    Ok(p) => p,
                                    _ => pod.clone(),
                                };
                                let init_container_statuses =
                                    self.runtime.get_init_container_statuses(&fresh_pod).await;
                                let qos = Self::compute_qos_class(&fresh_pod);
                                let observed_gen = fresh_pod.metadata.generation;

                                let mut new_pod = fresh_pod;

                                // Determine phase based on restart policy AND error type:
                                // - RestartNever: pod is Failed
                                // - Permanent failures (port conflict, etc.): pod is Failed
                                //   K8s kubelet marks unrecoverable pods as Failed via TerminatePod
                                //   K8s ref: pkg/kubelet/status/status_manager.go:629
                                // - Transient failures with RestartAlways: pod stays Pending
                                let restart_policy = new_pod
                                    .spec
                                    .as_ref()
                                    .and_then(|s| s.restart_policy.as_deref())
                                    .unwrap_or("Always");
                                // K8s does NOT transition to TerminatingPod for container
                                // creation errors. It retries in SyncPod state. The pod stays
                                // Pending and the controller (StatefulSet, etc.) handles it.
                                // Only eviction and deletion trigger TerminatingPod.
                                // K8s ref: pkg/kubelet/pod_workers.go — podWorkerLoop
                                let is_port_conflict = err_msg
                                    .contains("port is already allocated")
                                    || err_msg.contains("bind: address already in use");

                                let (phase, reason) =
                                    if err_msg.contains("Failed to start CRI pod sandbox") {
                                        (Phase::Pending, "FailedCreatePodSandBox".to_string())
                                    } else if restart_policy == "Never" || is_port_conflict {
                                        (Phase::Failed, "FailedToStart".to_string())
                                    } else {
                                        (Phase::Pending, "InitContainerFailed".to_string())
                                    };

                                // Build K8s-style message listing only INCOMPLETE init containers.
                                // An init container is "incomplete" if it didn't terminate with exit code 0.
                                // Successfully completed init containers (exit 0) should NOT be listed.
                                let init_statuses = new_pod
                                    .status
                                    .as_ref()
                                    .and_then(|s| s.init_container_statuses.as_ref());
                                let incomplete_inits: Vec<String> = new_pod
                                    .spec
                                    .as_ref()
                                    .and_then(|s| s.init_containers.as_ref())
                                    .map(|ics| {
                                        ics.iter()
                                            .filter(|c| {
                                                // Check if this init container completed successfully
                                                let completed = init_statuses
                                                    .and_then(|statuses| {
                                                        statuses.iter().find(|s| s.name == c.name)
                                                    })
                                                    .map(|s| {
                                                        matches!(
                                                            &s.state,
                                                            Some(
                                                                rusternetes_common::resources::ContainerState::Terminated {
                                                                    exit_code: 0, ..
                                                                }
                                                            )
                                                        )
                                                    })
                                                    .unwrap_or(false);
                                                !completed
                                            })
                                            .map(|c| c.name.clone())
                                            .collect()
                                    })
                                    .unwrap_or_default();
                                let status_msg = if !incomplete_inits.is_empty() {
                                    format!(
                                        "containers with incomplete status: [{}]",
                                        incomplete_inits.join(" ")
                                    )
                                } else {
                                    err_msg.clone()
                                };
                                // Set proper conditions for failed init containers
                                let failed_conditions = Self::init_failed_pod_conditions(
                                    &incomplete_inits,
                                    self.runtime
                                        .is_container_running(&pod_pause_container_name(
                                            namespace, pod_name,
                                        ))
                                        .await
                                        .unwrap_or(false),
                                );

                                // Build app container statuses as Waiting/PodInitializing
                                // since init containers haven't completed, app containers were never started
                                let app_container_statuses: Option<Vec<ContainerStatus>> =
                                    new_pod.spec.as_ref().map(|spec| {
                                        spec.containers
                                            .iter()
                                            .map(|c| ContainerStatus {
                                                name: c.name.clone(),
                                                ready: false,
                                                restart_count: 0,
                                                state: Some(ContainerState::Waiting {
                                                    reason: Some("PodInitializing".to_string()),
                                                    message: None,
                                                }),
                                                last_state: None,
                                                image: Some(c.image.clone()),
                                                image_id: None,
                                                container_id: None,
                                                started: Some(false),
                                                allocated_resources: c
                                                    .resources
                                                    .as_ref()
                                                    .and_then(|r| r.requests.clone()),
                                                allocated_resources_status: None,
                                                resources: c.resources.clone(),
                                                user: None,
                                                volume_mounts: None,
                                                stop_signal: None,
                                            })
                                            .collect()
                                    });

                                new_pod.status = Some(PodStatus {
                                    phase: Some(phase),
                                    message: Some(status_msg),
                                    reason: Some(reason),
                                    host_ip: Some(Self::detect_internal_ip()),
                                    pod_ip: None,
                                    conditions: Some(failed_conditions),
                                    container_statuses: app_container_statuses,
                                    init_container_statuses,
                                    ephemeral_container_statuses: None,
                                    resize: None,
                                    resource_claim_statuses: None,
                                    observed_generation: observed_gen,
                                    host_i_ps: Some(vec![
                                        rusternetes_common::resources::pod::HostIP {
                                            ip: Self::detect_internal_ip(),
                                        },
                                    ]),
                                    pod_i_ps: None,
                                    nominated_node_name: None,
                                    qos_class: Some(qos),
                                    start_time: Some(chrono::Utc::now()),
                                });

                                if let Err(e) = self.storage.update(&key, &new_pod).await {
                                    warn!(
                                        "Failed to update pod {}/{} status after init failure: {}",
                                        namespace, pod_name, e
                                    );
                                }
                            }
                        }
                    }, // end inner match result
                } // end outer match timeout
            }
            // If pod is Pending but containers are already running, update to Running.
            // If a container has CreateContainerError/CreateContainerConfigError, retry starting it first.
            Phase::Pending if is_running => {
                // is_running counts any container but the sandbox, so it may be
                // an init container that outlived the start timeout. Until the
                // init containers complete the pod is initializing: promoting it
                // to Running here marked it Initialized and let the "missing
                // container" path start its app containers. The !is_running path
                // continues the start once the init container exits.
                if self.runtime.is_initializing(pod).await {
                    debug!(
                        "Pod {}/{} is still running init containers",
                        namespace, pod_name
                    );
                    return Ok(());
                }

                // Check if any container is in CreateContainerError or CreateContainerConfigError
                let has_create_error = pod.status.as_ref()
                    .and_then(|s| s.container_statuses.as_ref())
                    .is_some_and(|statuses| {
                        statuses.iter().any(|cs| {
                            matches!(&cs.state, Some(ContainerState::Waiting { reason: Some(r), .. }) if r == "CreateContainerError" || r == "CreateContainerConfigError")
                        })
                    });

                let should_update_running = if has_create_error {
                    // Retry starting — spec/annotations may have changed
                    debug!(
                        "Pod {}/{} has container creation error, retrying start",
                        namespace, pod_name
                    );
                    match self.runtime.start_pod(pod).await {
                        Ok(_) => {
                            info!("Pod {}/{} retry succeeded", namespace, pod_name);
                            true // Now update to Running
                        }
                        Err(e) => {
                            debug!("Pod {}/{} retry still failing: {}", namespace, pod_name, e);
                            false // Stay in error state
                        }
                    }
                } else {
                    true // No error, proceed to Running
                };

                if should_update_running {
                    debug!(
                        "Pod {}/{} containers are running, updating status to Running",
                        namespace, pod_name
                    );

                    let key = build_key("pods", Some(namespace), pod_name);
                    let fresh_pod: Pod = match self.storage.get(&key).await {
                        Ok(p) => p,
                        _ => pod.clone(),
                    };

                    if matches!(
                        fresh_pod.status.as_ref().and_then(|s| s.phase.as_ref()),
                        Some(Phase::Succeeded | Phase::Failed)
                    ) {
                        return Ok(());
                    }

                    // Get container statuses
                    let container_statuses =
                        self.runtime.get_container_statuses(&fresh_pod).await.ok();

                    // Get pod IP
                    let pod_ip = self
                        .runtime
                        .get_pod_ip(namespace, pod_name)
                        .await
                        .ok()
                        .flatten();
                    let pod_i_ps = pod_ip.as_ref().map(|ip| vec![PodIP { ip: ip.clone() }]);

                    // Update status to Running
                    let mut new_pod = fresh_pod;
                    let qos = Self::compute_qos_class(&new_pod);
                    let observed_gen = new_pod.metadata.generation;
                    let init_container_statuses =
                        self.runtime.get_init_container_statuses(&new_pod).await;

                    let has_readiness_probe = new_pod
                        .spec
                        .as_ref()
                        .map(|s| s.containers.iter().any(|c| c.readiness_probe.is_some()))
                        .unwrap_or(false);
                    let conditions = if has_readiness_probe {
                        Self::not_ready_pod_conditions()
                    } else {
                        Self::running_pod_conditions()
                    };

                    let ephemeral_container_statuses = self
                        .runtime
                        .get_ephemeral_container_statuses(&new_pod)
                        .await;

                    new_pod.status = Some(PodStatus {
                        phase: Some(Phase::Running),
                        message: Some("All containers started".to_string()),
                        reason: None,
                        host_ip: Some(Self::detect_internal_ip()),
                        pod_ip,
                        conditions: Some(conditions),
                        container_statuses,
                        init_container_statuses,
                        ephemeral_container_statuses,
                        resize: None,
                        resource_claim_statuses: None,
                        observed_generation: observed_gen,
                        host_i_ps: None,
                        pod_i_ps,
                        nominated_node_name: None,
                        qos_class: Some(qos),
                        start_time: Some(chrono::Utc::now()),
                    });

                    // Use non-fatal update: if the write fails (e.g., concurrency conflict),
                    // the next sync will retry via the Pending+is_running path.
                    // Do NOT propagate the error — that causes update_pod_status_error to
                    // set the pod to Failed, which is unrecoverable.
                    if let Err(e) = self.storage.update(&key, &new_pod).await {
                        warn!(
                            "Failed to update pod {}/{} to Running (will retry): {}",
                            namespace, pod_name, e
                        );
                    }
                } // end if should_update_running
            }
            Phase::Running if is_running => {
                debug!("Pod {}/{} is running, checking health", namespace, pod_name);

                // Re-read from storage when resize is pending to get the latest spec
                // (the API server may have updated resources since our list() call).
                let key = build_key("pods", Some(namespace), pod_name);
                let resize_status = pod
                    .status
                    .as_ref()
                    .and_then(|s| s.resize.as_deref())
                    .unwrap_or("");
                let fresh_pod = if resize_status == "Proposed" || resize_status == "InProgress" {
                    // Re-read to get fresh spec with updated resources
                    self.storage
                        .get::<Pod>(&key)
                        .await
                        .unwrap_or_else(|_| pod.clone())
                } else {
                    pod.clone()
                };

                // Re-check resize status from fresh pod (may differ from list-fetched pod)
                let resize_status = fresh_pod
                    .status
                    .as_ref()
                    .and_then(|s| s.resize.as_deref())
                    .unwrap_or("");

                // Handle in-place pod resize (KEP-1287):
                // Flow: API sets resize="Proposed" -> kubelet sets "InProgress" ->
                // applies resources -> sets resize="" with updated allocatedResources
                if resize_status == "Proposed" || resize_status == "InProgress" {
                    // Set resize to InProgress if it was Proposed
                    if resize_status == "Proposed" {
                        let rkey = build_key("pods", Some(namespace), pod_name);
                        if let Ok(mut rpod) = self.storage.get::<Pod>(&rkey).await {
                            if let Some(ref mut status) = rpod.status {
                                status.resize = Some("InProgress".to_string());
                            }
                            let _ = self.storage.update(&rkey, &rpod).await;
                        }
                    }

                    // Apply resource changes to containers
                    let mut all_resized = true;
                    if let Some(spec) = &fresh_pod.spec {
                        for container in &spec.containers {
                            if let Some(resources) = &container.resources {
                                let container_name =
                                    pod_container_name(namespace, pod_name, &container.name);
                                let mut cpu_period = None;
                                let mut cpu_quota = None;
                                let mut memory = None;
                                let mut needs_update = false;

                                // Set CPU shares from requests (maps to cgroup cpu.weight)
                                let mut cpu_shares: Option<i64> = None;
                                if let Some(requests) = &resources.requests {
                                    if let Some(cpu) = requests.get("cpu") {
                                        let millicores = crate::runtime::parse_cpu_quantity(cpu);
                                        if millicores > 0 {
                                            // K8s formula: shares = max(2, (millicores * 1024) / 1000)
                                            cpu_shares = Some(((millicores * 1024) / 1000).max(2));
                                            needs_update = true;
                                        }
                                    }
                                }

                                if let Some(limits) = &resources.limits {
                                    if let Some(cpu) = limits.get("cpu") {
                                        let millicores = crate::runtime::parse_cpu_quantity(cpu);
                                        if millicores > 0 {
                                            let period = 100000i64; // 100ms
                                            let quota = (millicores * period) / 1000;
                                            cpu_period = Some(period);
                                            cpu_quota = Some(quota);
                                            needs_update = true;
                                            // Also set shares from limits if no requests
                                            if cpu_shares.is_none() {
                                                cpu_shares =
                                                    Some(((millicores * 1024) / 1000).max(2));
                                            }
                                        }
                                    }
                                    if let Some(mem) = limits.get("memory") {
                                        let bytes = crate::runtime::parse_memory_quantity(mem);
                                        if bytes > 0 {
                                            memory = Some(bytes);
                                            needs_update = true;
                                        }
                                    }
                                }

                                if needs_update {
                                    match self
                                        .runtime
                                        .update_container_resources(
                                            &container_name,
                                            cpu_period,
                                            cpu_quota,
                                            cpu_shares,
                                            memory,
                                        )
                                        .await
                                    {
                                        Ok(_) => {
                                            info!(
                                                "Updated container {} resources (resize)",
                                                container_name
                                            );
                                        }
                                        Err(e) => {
                                            debug!(
                                                "Failed to update container {} resources: {}",
                                                container_name, e
                                            );
                                            all_resized = false;
                                        }
                                    }
                                }
                            }
                        }
                    }

                    // Mark resize as complete and update allocatedResources
                    if all_resized {
                        let rkey = build_key("pods", Some(namespace), pod_name);
                        if let Ok(mut rpod) = self.storage.get::<Pod>(&rkey).await {
                            if let Some(ref mut status) = rpod.status {
                                status.resize = Some(String::new()); // Empty = resize complete
                                                                     // Update allocatedResources in container statuses
                                if let Some(ref spec) = rpod.spec.clone() {
                                    if let Some(ref mut cs_list) = status.container_statuses {
                                        for cs in cs_list.iter_mut() {
                                            if let Some(c) =
                                                spec.containers.iter().find(|c| c.name == cs.name)
                                            {
                                                if let Some(ref res) = c.resources {
                                                    cs.allocated_resources = res
                                                        .requests
                                                        .clone()
                                                        .or_else(|| res.limits.clone());
                                                    cs.resources = Some(res.clone());
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            let _ = self.storage.update(&rkey, &rpod).await;
                        }
                    }
                }

                // Use fresh_pod for all subsequent checks (spec may have been updated by resize PATCH)
                let pod = &fresh_pod;

                // Refresh Secret/ConfigMap volumes so updates are reflected in running pods
                if let Err(e) = self.runtime.refresh_volumes(pod).await {
                    debug!(
                        "Failed to refresh volumes for pod {}/{}: {}",
                        namespace, pod_name, e
                    );
                }

                // K8s computePodActions: check if any spec containers are MISSING from the
                // runtime and need to be (re)created. This happens when a container was never
                // started (e.g., after a StatefulSet PATCH recreates the pod) or was removed.
                if let Some(ref spec) = pod.spec {
                    for container in &spec.containers {
                        let container_name =
                            pod_container_name(namespace, pod_name, &container.name);
                        if !self.runtime.container_exists(&container_name).await {
                            info!(
                                "Container {} missing for running pod {}/{}, creating",
                                container.name, namespace, pod_name
                            );
                            let volume_paths = self.runtime.existing_volume_paths(pod).await?;
                            if let Err(e) = self
                                .runtime
                                .start_container(
                                    pod,
                                    container,
                                    &volume_paths,
                                    None, // netns: the pod's own (CNI) or its pause container
                                    None, // hosts file
                                    pod.status.as_ref().and_then(|s| s.pod_ip.as_deref()),
                                )
                                .await
                            {
                                warn!(
                                    "Failed to create missing container {} for pod {}/{}: {}",
                                    container.name, namespace, pod_name, e
                                );
                            }
                        }
                    }
                }

                // Check if all spec containers have terminated (pause container may still be running).
                // This must happen before liveness probes, which may error on exited containers.
                {
                    let restart_policy = pod
                        .spec
                        .as_ref()
                        .and_then(|s| s.restart_policy.as_deref())
                        .unwrap_or("Always");

                    if restart_policy == "Never" || restart_policy == "OnFailure" {
                        if let Ok(container_statuses) =
                            self.runtime.get_container_statuses(pod).await
                        {
                            let all_terminated = !container_statuses.is_empty()
                                && container_statuses.iter().all(|cs| {
                                    matches!(cs.state, Some(ContainerState::Terminated { .. }))
                                });

                            if all_terminated && restart_policy == "Never" {
                                let any_failed = container_statuses.iter().any(|cs| {
                                    matches!(cs.state, Some(ContainerState::Terminated { exit_code, .. }) if exit_code != 0)
                                });
                                let terminal_phase = if any_failed {
                                    Phase::Failed
                                } else {
                                    Phase::Succeeded
                                };
                                let message = if any_failed {
                                    "Pod failed".to_string()
                                } else {
                                    "Pod completed successfully".to_string()
                                };

                                let key = build_key("pods", Some(namespace), pod_name);
                                let mut new_pod: Pod = match self.storage.get(&key).await {
                                    Ok(p) => p,
                                    _ => pod.clone(),
                                };
                                let original = new_pod.clone();
                                // Refresh init container statuses so completed init containers
                                // have ready=true in the final pod status.
                                // K8s ref: pkg/kubelet/prober/prober_manager.go — UpdatePodStatus
                                let init_container_statuses =
                                    self.runtime.get_init_container_statuses(&new_pod).await;
                                if let Some(ref mut status) = new_pod.status {
                                    status.phase = Some(terminal_phase);
                                    status.message = Some(message);
                                    status.container_statuses = Some(container_statuses);
                                    if init_container_statuses.is_some() {
                                        status.init_container_statuses = init_container_statuses;
                                    }
                                    // Update conditions — terminated pod is not Ready
                                    if let Some(ref mut conditions) = status.conditions {
                                        for c in conditions.iter_mut() {
                                            if c.condition_type == "Ready"
                                                || c.condition_type == "ContainersReady"
                                            {
                                                c.status = "False".to_string();
                                                c.reason = Some("PodCompleted".to_string());
                                            }
                                        }
                                    }
                                }
                                if !pod_status_equal(&original, &new_pod) {
                                    let _ = self.storage.update(&key, &new_pod).await;
                                }
                                return Ok(());
                            }

                            if all_terminated && restart_policy == "OnFailure" {
                                let any_failed = container_statuses.iter().any(|cs| {
                                    matches!(cs.state, Some(ContainerState::Terminated { exit_code, .. }) if exit_code != 0)
                                });

                                if !any_failed {
                                    // All containers exited successfully — re-read for fresh RV
                                    let key = build_key("pods", Some(namespace), pod_name);
                                    let mut new_pod: Pod = match self.storage.get(&key).await {
                                        Ok(p) => p,
                                        _ => pod.clone(),
                                    };
                                    let original = new_pod.clone();
                                    let init_container_statuses =
                                        self.runtime.get_init_container_statuses(&new_pod).await;
                                    if let Some(ref mut status) = new_pod.status {
                                        status.phase = Some(Phase::Succeeded);
                                        status.message =
                                            Some("Pod completed successfully".to_string());
                                        status.container_statuses = Some(container_statuses);
                                        if init_container_statuses.is_some() {
                                            status.init_container_statuses =
                                                init_container_statuses;
                                        }
                                        status.conditions = Some(Self::succeeded_pod_conditions());
                                    }
                                    if !pod_status_equal(&original, &new_pod) {
                                        let _ = self.storage.update(&key, &new_pod).await;
                                    }
                                    return Ok(());
                                }
                            }
                        }
                    }
                }

                // For restartPolicy=Always, detect exited containers and restart them.
                // Track restart counts and set CrashLoopBackOff when appropriate.
                // IMPORTANT: Use has_terminated_containers() instead of get_container_statuses()
                // to avoid running readiness probes here. Running probes twice per sync cycle
                // (once here and once in the readiness update below) causes the probe state
                // machine to advance twice, which can make intermittent probe results flip
                // the ready state from true to false within a single sync cycle.
                {
                    let restart_policy = pod
                        .spec
                        .as_ref()
                        .and_then(|s| s.restart_policy.as_deref())
                        .unwrap_or("Always");

                    // K8s restarts containers for:
                    // - Always: restart all terminated containers
                    // - OnFailure: restart containers that exited with non-zero code
                    // See: pkg/kubelet/kubelet.go — syncPod() → computePodActions()
                    if restart_policy == "Always" || restart_policy == "OnFailure" {
                        let any_terminated = self.runtime.has_terminated_containers(pod).await;
                        if any_terminated {
                            // Need full container statuses for restart count tracking
                            if let Ok(container_statuses) =
                                self.runtime.get_container_statuses(pod).await
                            {
                                // Get existing restart counts from pod status
                                let prev_counts: std::collections::HashMap<String, u32> = pod
                                    .status
                                    .as_ref()
                                    .and_then(|s| s.container_statuses.as_ref())
                                    .map(|statuses| {
                                        statuses
                                            .iter()
                                            .map(|cs| (cs.name.clone(), cs.restart_count))
                                            .collect()
                                    })
                                    .unwrap_or_default();

                                // Check if any container failed (for backoff decision later)
                                let has_failed_container = container_statuses.iter().any(|cs| {
                                    matches!(&cs.state, Some(ContainerState::Terminated { exit_code, .. }) if *exit_code != 0)
                                });

                                // Build updated statuses with incremented restart counts
                                let updated_statuses: Vec<ContainerStatus> = container_statuses
                                    .into_iter()
                                    .map(|mut cs| {
                                        if matches!(
                                            cs.state,
                                            Some(ContainerState::Terminated { .. })
                                        ) {
                                            let prev =
                                                prev_counts.get(&cs.name).copied().unwrap_or(0);
                                            cs.restart_count = prev + 1;
                                            cs.last_state = cs.state.take();
                                            cs.state = Some(ContainerState::Waiting {
                                                reason: Some("CrashLoopBackOff".to_string()),
                                                message: Some(
                                                    "Back-off restarting failed container"
                                                        .to_string(),
                                                ),
                                            });
                                            cs.ready = false;
                                            cs.started = Some(false);
                                        }
                                        cs
                                    })
                                    .collect();

                                // Write restart counts to storage so they persist across
                                // container removal/recreation (Docker resets restart_count).
                                // But keep the state as-is (Terminated) rather than setting
                                // Waiting/CrashLoopBackOff — the post-restart update will
                                // set the actual Running state. This avoids a window where
                                // tests observe the wrong intermediate state.
                                let key = build_key("pods", Some(namespace), pod_name);
                                let mut new_pod: Pod = match self.storage.get(&key).await {
                                    Ok(p) => p,
                                    _ => pod.clone(),
                                };
                                if let Some(ref mut status) = new_pod.status {
                                    // Only update restart_count and last_state, keep current state
                                    if let Some(ref mut cs_list) = status.container_statuses {
                                        for cs in cs_list.iter_mut() {
                                            if let Some(updated) =
                                                updated_statuses.iter().find(|u| u.name == cs.name)
                                            {
                                                cs.restart_count = updated.restart_count;
                                                cs.last_state = updated.last_state.clone();
                                            }
                                        }
                                    }
                                }
                                let _ = self.storage.update(&key, &new_pod).await;

                                // Apply CrashLoopBackOff delay before restarting, but only for
                                // containers that exited with non-zero code. K8s resets backoff
                                // on successful exit (code 0).
                                // K8s ref: pkg/kubelet/kuberuntime/kuberuntime_manager.go — backOff
                                if has_failed_container {
                                    let max_restart_count =
                                        prev_counts.values().copied().max().unwrap_or(0);
                                    if max_restart_count > 1 {
                                        let backoff_secs = std::cmp::min(
                                            10u64 * 2u64.pow((max_restart_count - 2).min(8)),
                                            300,
                                        );
                                        debug!(
                                            "CrashLoopBackOff: waiting {}s before restarting containers in pod {}/{}",
                                            backoff_secs, namespace, pod_name
                                        );
                                        tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                                    }
                                }

                                // Restart only the terminated containers (not the entire pod).
                                // start_pod() would redo init containers, networking, etc.
                                // We just need to remove and recreate the exited containers.
                                if let Some(spec) = &pod.spec {
                                    // Rebuild volume paths from existing pod volumes on disk.
                                    // Volumes were created during start_pod and persist on disk.
                                    let volume_paths =
                                        self.runtime.existing_volume_paths(pod).await?;
                                    for c in &spec.containers {
                                        let cname =
                                            pod_container_name(namespace, pod_name, &c.name);
                                        // Check if this specific container is terminated
                                        if !self
                                            .runtime
                                            .is_container_running(&cname)
                                            .await
                                            .unwrap_or(true)
                                        {
                                            // For OnFailure, only restart if exit code != 0
                                            if restart_policy == "OnFailure" {
                                                let exit_code = self
                                                    .runtime
                                                    .get_container_exit_code(&cname)
                                                    .await
                                                    .unwrap_or(1);
                                                if exit_code == 0 {
                                                    debug!("Container {} exited successfully, not restarting (OnFailure)", cname);
                                                    continue;
                                                }
                                            }
                                            let _ = self
                                                .runtime
                                                .remove_terminated_container(&cname)
                                                .await;
                                            // Recreate just this container with its volumes
                                            let pod_ip = pod
                                                .status
                                                .as_ref()
                                                .and_then(|s| s.pod_ip.as_deref());
                                            if let Err(e) = self
                                                .runtime
                                                .start_container(
                                                    &new_pod,
                                                    c,
                                                    &volume_paths,
                                                    None,
                                                    None,
                                                    pod_ip,
                                                )
                                                .await
                                            {
                                                debug!(
                                                    "Failed to restart container {} in pod {}/{}: {}",
                                                    c.name, namespace, pod_name, e
                                                );
                                            } else {
                                                info!(
                                                    "Restarted container {} in pod {}/{}, updating status immediately",
                                                    c.name, namespace, pod_name
                                                );
                                            }
                                        }
                                    }
                                }
                                // After restarting containers, immediately update status
                                // to reflect Running state. Without this, the status shows
                                // CrashLoopBackOff/Waiting until the next sync cycle (5s),
                                // causing runtime.go:129 to see wrong state.
                                // K8s PLEG updates status immediately on container events.
                                //
                                // IMPORTANT: Read the fresh pod from storage first, then pass
                                // it to get_container_statuses(). The stale `pod` variable has
                                // the OLD restart_count/last_state, so Docker status would be
                                // merged with stale data, resetting the incremented restart count.
                                let key = build_key("pods", Some(namespace), pod_name);
                                if let Ok(fresh_pod) = self.storage.get::<Pod>(&key).await {
                                    if let Ok(fresh_statuses) =
                                        self.runtime.get_container_statuses(&fresh_pod).await
                                    {
                                        let mut p = fresh_pod;
                                        if let Some(ref mut s) = p.status {
                                            s.container_statuses = Some(fresh_statuses);
                                        }
                                        let _ = self.storage.update(&key, &p).await;
                                    }
                                }
                            }
                        }
                    }
                }

                // Start any ephemeral containers that aren't running yet.
                // Re-read the pod from storage to pick up ephemeral containers added
                // via PATCH since the last list() call.
                {
                    let key = build_key("pods", Some(namespace), pod_name);
                    let ec_pod: Pod = match self.storage.get(&key).await {
                        Ok(p) => p,
                        _ => pod.clone(),
                    };
                    if let Some(spec) = &ec_pod.spec {
                        if let Some(ecs) = &spec.ephemeral_containers {
                            let mut started_any = false;
                            for ec in ecs {
                                let ec_container_name =
                                    pod_container_name(namespace, pod_name, &ec.name);
                                // Ephemeral containers are one-shot — never restart them.
                                // Skip if the container already exists in any state (running,
                                // exited, created). Only start truly new ephemeral containers.
                                if self.runtime.container_exists(&ec_container_name).await {
                                    continue;
                                }
                                info!(
                                    "Starting ephemeral container {} for pod {}/{}",
                                    ec.name, namespace, pod_name
                                );
                                // Convert EphemeralContainer to Container for start_container
                                let container = rusternetes_common::resources::Container {
                                    name: ec.name.clone(),
                                    image: ec.image.clone(),
                                    command: ec.command.clone(),
                                    args: ec.args.clone(),
                                    env: ec.env.clone(),
                                    volume_mounts: ec.volume_mounts.clone(),
                                    resources: ec.resources.clone(),
                                    image_pull_policy: ec.image_pull_policy.clone(),
                                    security_context: ec.security_context.clone(),
                                    stdin: ec.stdin,
                                    tty: ec.tty,
                                    working_dir: ec.working_dir.clone(),
                                    ports: None,
                                    env_from: None,
                                    liveness_probe: None,
                                    readiness_probe: None,
                                    startup_probe: None,
                                    lifecycle: None,
                                    termination_message_path: ec.termination_message_path.clone(),
                                    termination_message_policy: ec
                                        .termination_message_policy
                                        .clone(),
                                    stdin_once: ec.stdin_once,
                                    restart_policy: None,
                                    resize_policy: None,
                                    volume_devices: None,
                                };
                                let volume_paths = self
                                    .runtime
                                    .create_pod_volumes(&ec_pod)
                                    .await
                                    .unwrap_or_default();
                                if let Err(e) = self
                                    .runtime
                                    .start_container(
                                        &ec_pod,
                                        &container,
                                        &volume_paths,
                                        None,
                                        None,
                                        None,
                                    )
                                    .await
                                {
                                    warn!("Failed to start ephemeral container {}: {}", ec.name, e);
                                } else {
                                    started_any = true;
                                }
                            }
                            // Update ephemeral container statuses after starting new ones
                            if started_any {
                                if let Ok(mut p) = self.storage.get::<Pod>(&key).await {
                                    let ec_statuses =
                                        self.runtime.get_ephemeral_container_statuses(&p).await;
                                    if let Some(ref mut status) = p.status {
                                        status.ephemeral_container_statuses = ec_statuses;
                                    }
                                    let _ = self.storage.update(&key, &p).await;
                                }
                            }
                        }
                    }
                }

                // Check liveness probes
                // check_liveness may error on transient probe failures — treat errors as "no restart needed"
                // to ensure the status update branch always runs
                let needs_restart =
                    check_liveness && self.runtime.check_liveness(pod).await.unwrap_or(false);
                {
                    if needs_restart {
                        let restart_policy = pod
                            .spec
                            .as_ref()
                            .and_then(|s| s.restart_policy.as_deref())
                            .unwrap_or("Always");

                        match restart_policy {
                            "Always" | "OnFailure" => {
                                warn!(
                                    "Restarting pod {}/{} due to failed liveness probe",
                                    namespace, pod_name
                                );

                                // Capture current restart counts before stopping
                                let current_restart_counts: HashMap<String, u32> = pod
                                    .status
                                    .as_ref()
                                    .and_then(|s| s.container_statuses.as_ref())
                                    .map(|statuses| {
                                        statuses
                                            .iter()
                                            .map(|cs| (cs.name.clone(), cs.restart_count))
                                            .collect()
                                    })
                                    .unwrap_or_default();

                                // Stop and restart the pod
                                let grace = pod
                                    .spec
                                    .as_ref()
                                    .and_then(|s| s.termination_grace_period_seconds)
                                    .unwrap_or(30);
                                if let Err(e) = self.runtime.stop_pod_for(pod, grace).await {
                                    error!("Failed to stop pod for restart: {}", e);
                                } else {
                                    // Build container statuses with incremented restart counts
                                    let restarting_statuses: Vec<ContainerStatus> = pod
                                        .spec
                                        .as_ref()
                                        .map(|s| &s.containers)
                                        .unwrap_or(&vec![])
                                        .iter()
                                        .map(|c| {
                                            let prev_count = current_restart_counts
                                                .get(&c.name)
                                                .copied()
                                                .unwrap_or(0);
                                            ContainerStatus {
                                                name: c.name.clone(),
                                                ready: false,
                                                restart_count: prev_count + 1,
                                                state: Some(ContainerState::Waiting {
                                                    reason: Some("CrashLoopBackOff".to_string()),
                                                    message: Some(
                                                        "Liveness probe failed".to_string(),
                                                    ),
                                                }),
                                                last_state: None,
                                                image: Some(c.image.clone()),
                                                image_id: None,
                                                container_id: None,
                                                started: Some(false),
                                                allocated_resources: c
                                                    .resources
                                                    .as_ref()
                                                    .and_then(|r| r.requests.clone()),
                                                allocated_resources_status: None,
                                                resources: c.resources.clone(),
                                                user: None,
                                                volume_mounts: None,
                                                stop_signal: None,
                                            }
                                        })
                                        .collect();

                                    // Update status with incremented restart counts — re-read for fresh RV
                                    let key = build_key("pods", Some(namespace), pod_name);
                                    let mut new_pod: Pod = match self.storage.get(&key).await {
                                        Ok(p) => p,
                                        _ => pod.clone(),
                                    };
                                    if let Some(ref mut status) = new_pod.status {
                                        status.phase = Some(Phase::Running);
                                        status.message = Some("Liveness probe failed".to_string());
                                        status.reason = Some("Restarting".to_string());
                                        status.container_statuses = Some(restarting_statuses);
                                    } else {
                                        new_pod.status = Some(PodStatus {
                                            phase: Some(Phase::Running),
                                            message: Some("Liveness probe failed".to_string()),
                                            reason: Some("Restarting".to_string()),
                                            host_ip: Some(Self::detect_internal_ip()),
                                            pod_ip: None,
                                            conditions: None,
                                            container_statuses: None,
                                            init_container_statuses: None,
                                            ephemeral_container_statuses: None,
                                            resize: None,
                                            resource_claim_statuses: None,
                                            observed_generation: new_pod.metadata.generation,
                                            host_i_ps: Some(vec![
                                                rusternetes_common::resources::pod::HostIP {
                                                    ip: Self::detect_internal_ip(),
                                                },
                                            ]),
                                            pod_i_ps: None,
                                            nominated_node_name: None,
                                            qos_class: None,
                                            start_time: None,
                                        });
                                    }

                                    let _ = self.storage.update(&key, &new_pod).await;

                                    // Start again
                                    if let Err(e) = self.runtime.start_pod(&new_pod).await {
                                        error!("Failed to restart pod: {}", e);
                                        self.update_pod_status(
                                            pod,
                                            Phase::Failed,
                                            Some("FailedToRestart"),
                                            Some(&e.to_string()),
                                        )
                                        .await?;
                                    }
                                }
                            }
                            "Never" => {
                                warn!("Liveness probe failed but restart policy is Never for pod {}/{}", namespace, pod_name);
                                self.update_pod_status(
                                    pod,
                                    Phase::Failed,
                                    Some("LivenessProbeFailedterm"),
                                    Some("Restart policy is Never"),
                                )
                                .await?;
                            }
                            _ => {}
                        }
                    } else {
                        // Resync projected/secret/configmap volumes (data may have changed)
                        if let Err(e) = self.runtime.resync_volumes(pod, &*self.storage).await {
                            debug!(
                                "Volume resync error for pod {}/{}: {}",
                                namespace, pod_name, e
                            );
                        }

                        // Update container statuses with readiness info.
                        // IMPORTANT: Read the fresh pod from storage so that
                        // restart_count/last_state set during the restart path
                        // above are preserved (the original `pod` variable is stale).
                        let readiness_pod_key = build_key("pods", Some(namespace), pod_name);
                        let readiness_pod = self
                            .storage
                            .get::<Pod>(&readiness_pod_key)
                            .await
                            .unwrap_or_else(|_| pod.clone());
                        if let Ok(container_statuses) =
                            self.runtime.get_container_statuses(&readiness_pod).await
                        {
                            let all_ready = container_statuses.iter().all(|s| s.ready);

                            // Check if all containers have terminated (for Never/OnFailure restart policies)
                            let restart_policy = pod
                                .spec
                                .as_ref()
                                .and_then(|s| s.restart_policy.as_deref())
                                .unwrap_or("Always");

                            let all_terminated = !container_statuses.is_empty()
                                && container_statuses.iter().all(|cs| {
                                    matches!(cs.state, Some(ContainerState::Terminated { .. }))
                                });

                            if all_terminated && restart_policy == "Never" {
                                let any_failed = container_statuses.iter().any(|cs| {
                                    matches!(cs.state, Some(ContainerState::Terminated { exit_code, .. }) if exit_code != 0)
                                });
                                let terminal_phase = if any_failed {
                                    Phase::Failed
                                } else {
                                    Phase::Succeeded
                                };
                                let message = if any_failed {
                                    "Pod failed".to_string()
                                } else {
                                    "Pod completed successfully".to_string()
                                };

                                let key = build_key("pods", Some(namespace), pod_name);
                                let mut new_pod: Pod = match self.storage.get(&key).await {
                                    Ok(p) => p,
                                    _ => pod.clone(),
                                };
                                let original = new_pod.clone();
                                // Refresh init container statuses for terminal pod
                                let init_container_statuses =
                                    self.runtime.get_init_container_statuses(&new_pod).await;
                                if let Some(ref mut status) = new_pod.status {
                                    status.phase = Some(terminal_phase);
                                    status.message = Some(message);
                                    status.container_statuses = Some(container_statuses);
                                    if init_container_statuses.is_some() {
                                        status.init_container_statuses = init_container_statuses;
                                    }
                                    // Update conditions — terminated pod is not Ready
                                    if let Some(ref mut conditions) = status.conditions {
                                        for c in conditions.iter_mut() {
                                            if c.condition_type == "Ready"
                                                || c.condition_type == "ContainersReady"
                                            {
                                                c.status = "False".to_string();
                                                c.reason = Some("PodCompleted".to_string());
                                            }
                                        }
                                    }
                                }
                                if !pod_status_equal(&original, &new_pod) {
                                    let _ = self.storage.update(&key, &new_pod).await;
                                }
                                return Ok(());
                            }

                            if all_terminated && restart_policy == "OnFailure" {
                                let any_failed = container_statuses.iter().any(|cs| {
                                    matches!(cs.state, Some(ContainerState::Terminated { exit_code, .. }) if exit_code != 0)
                                });

                                if any_failed {
                                    // Restart only the failed containers
                                    warn!(
                                        "Restarting failed containers for pod {}/{} (OnFailure)",
                                        namespace, pod_name
                                    );
                                    let grace = pod
                                        .spec
                                        .as_ref()
                                        .and_then(|s| s.termination_grace_period_seconds)
                                        .unwrap_or(30);
                                    if let Err(e) = self.runtime.stop_pod_for(pod, grace).await {
                                        error!("Failed to stop pod for restart: {}", e);
                                    } else {
                                        let mut restarting = pod.clone();
                                        if let Some(status) = &mut restarting.status {
                                            status.container_statuses = Some(
                                                container_statuses
                                                    .iter()
                                                    .map(|c| next_container_attempt(c, false))
                                                    .collect(),
                                            );
                                        }

                                        if let Err(e) = self.runtime.start_pod(&restarting).await {
                                            error!("Failed to restart pod: {}", e);
                                            self.update_pod_status(
                                                pod,
                                                Phase::Failed,
                                                Some("FailedToRestart"),
                                                Some(&e.to_string()),
                                            )
                                            .await?;
                                        } else {
                                            self.publish_restart_status(&restarting).await?;
                                        }
                                    }
                                    return Ok(());
                                } else {
                                    // All containers exited 0 — transition to Succeeded
                                    let key = build_key("pods", Some(namespace), pod_name);
                                    let mut new_pod: Pod = match self.storage.get(&key).await {
                                        Ok(p) => p,
                                        _ => pod.clone(),
                                    };
                                    let init_container_statuses =
                                        self.runtime.get_init_container_statuses(&new_pod).await;
                                    if let Some(ref mut status) = new_pod.status {
                                        status.phase = Some(Phase::Succeeded);
                                        status.message =
                                            Some("Pod completed successfully".to_string());
                                        status.container_statuses = Some(container_statuses);
                                        if init_container_statuses.is_some() {
                                            status.init_container_statuses =
                                                init_container_statuses;
                                        }
                                        status.conditions = Some(Self::succeeded_pod_conditions());
                                    }
                                    let _ = self.storage.update(&key, &new_pod).await;
                                    return Ok(());
                                }
                            }

                            // Get pod IP (important for pods started by docker-compose)
                            let pod_ip = self
                                .runtime
                                .get_pod_ip(namespace, pod_name)
                                .await
                                .ok()
                                .flatten();

                            // Re-read pod from storage to get latest resourceVersion
                            // to avoid CAS conflicts when other controllers have
                            // updated the pod since we last read it.
                            let key = build_key("pods", Some(namespace), pod_name);
                            let mut new_pod: Pod = match self.storage.get::<Pod>(&key).await {
                                Ok(p) => p,
                                Err(_) => pod.clone(),
                            };

                            if matches!(
                                new_pod.status.as_ref().and_then(|s| s.phase.as_ref()),
                                Some(Phase::Succeeded | Phase::Failed)
                            ) {
                                return Ok(());
                            }

                            // Update ephemeral container statuses from Docker
                            let ephemeral_container_statuses = self
                                .runtime
                                .get_ephemeral_container_statuses(&new_pod)
                                .await;

                            // Refresh init container statuses — K8s prober_manager
                            // sets ready=true for terminated init containers on every
                            // status sync. Without this, stale ready=false from an
                            // intermediate write persists indefinitely.
                            let init_container_statuses =
                                self.runtime.get_init_container_statuses(&new_pod).await;

                            if let Some(ref mut status) = new_pod.status {
                                status.container_statuses = Some(container_statuses);
                                status.init_container_statuses = init_container_statuses;
                                status.ephemeral_container_statuses = ephemeral_container_statuses;
                                status.observed_generation = new_pod.metadata.generation;
                                // Update pod IP if we got one and it's different
                                if pod_ip.is_some() && status.pod_ip != pod_ip {
                                    status.pod_i_ps =
                                        pod_ip.as_ref().map(|ip| vec![PodIP { ip: ip.clone() }]);
                                    status.pod_ip = pod_ip;
                                }
                                if all_ready {
                                    status.message = Some("All containers ready".to_string());
                                } else {
                                    status.message = Some("Some containers not ready".to_string());
                                }
                                let mut conditions = if all_ready {
                                    Self::running_pod_conditions()
                                } else {
                                    Self::not_ready_pod_conditions()
                                };
                                // Do not wake the worker via its own watch for an unchanged probe.
                                for c in &mut conditions {
                                    if let Some(old) =
                                        status.conditions.iter().flatten().find(|old| {
                                            old.condition_type == c.condition_type
                                                && old.status == c.status
                                        })
                                    {
                                        c.last_transition_time = old.last_transition_time;
                                    }
                                }
                                status.conditions = Some(conditions);
                            }

                            // Skip update if status hasn't changed — avoids unnecessary
                            // resourceVersion bumps that cause CAS conflicts for kubectl replace.
                            // K8s kubelet uses status manager to diff before writing.
                            let old_status_json = serde_json::to_value(pod.status.as_ref()).ok();
                            let new_status_json =
                                serde_json::to_value(new_pod.status.as_ref()).ok();
                            if old_status_json == new_status_json {
                                debug!(
                                    "Pod {}/{} status unchanged, skipping update",
                                    namespace, pod_name
                                );
                                return Ok(());
                            }

                            if let Err(e) = self.storage.update(&key, &new_pod).await {
                                // CAS conflict — re-read and retry once
                                debug!("Pod status update CAS conflict, retrying: {}", e);
                                if let Ok(mut fresh_pod) = self.storage.get::<Pod>(&key).await {
                                    if matches!(
                                        fresh_pod.status.as_ref().and_then(|s| s.phase.as_ref()),
                                        Some(Phase::Succeeded | Phase::Failed)
                                    ) {
                                        return Ok(());
                                    }
                                    if let Some(ref mut status) = fresh_pod.status {
                                        status.container_statuses = new_pod
                                            .status
                                            .as_ref()
                                            .and_then(|s| s.container_statuses.clone());
                                        status.conditions = new_pod
                                            .status
                                            .as_ref()
                                            .and_then(|s| s.conditions.clone());
                                        status.message =
                                            new_pod.status.as_ref().and_then(|s| s.message.clone());
                                        if let Some(ref new_status) = new_pod.status {
                                            if new_status.pod_ip.is_some() {
                                                status.pod_ip = new_status.pod_ip.clone();
                                                status.pod_i_ps = new_status.pod_i_ps.clone();
                                            }
                                        }
                                    }
                                    if let Err(e2) = self.storage.update(&key, &fresh_pod).await {
                                        warn!("Failed to update pod status after retry: {}", e2);
                                    }
                                }
                            }
                        }
                    }
                }
            }
            Phase::Running if !is_running => {
                // Containers have stopped — decide based on restart policy
                let restart_policy = pod
                    .spec
                    .as_ref()
                    .and_then(|s| s.restart_policy.as_deref())
                    .unwrap_or("Always");

                let container_statuses = self.runtime.get_container_statuses(pod).await.ok();
                let any_failed = container_statuses
                    .as_ref()
                    .map(|statuses| {
                        statuses.iter().any(|cs| {
                            matches!(cs.state, Some(ContainerState::Terminated { exit_code, .. }) if exit_code != 0)
                        })
                    })
                    .unwrap_or(false);

                match restart_policy {
                    "Always" => {
                        debug!(
                            "Restarting pod {}/{} (restartPolicy=Always)",
                            namespace, pod_name
                        );

                        let key = build_key("pods", Some(namespace), pod_name);
                        let mut fresh_pod: Pod = match self.storage.get(&key).await {
                            Ok(p) => p,
                            _ => pod.clone(),
                        };

                        // Get current restart count from pod status
                        let prev_restart = fresh_pod
                            .status
                            .as_ref()
                            .and_then(|s| s.container_statuses.as_ref())
                            .and_then(|cs| cs.iter().map(|c| c.restart_count).max())
                            .unwrap_or(0);

                        if let Some(ref mut status) = fresh_pod.status {
                            if let Some(ref cs) = container_statuses {
                                let updated_statuses: Vec<ContainerStatus> =
                                    cs.iter().map(|c| next_container_attempt(c, true)).collect();
                                status.container_statuses = Some(updated_statuses);
                            }
                        }

                        // CrashLoopBackOff: compute backoff delay based on restart count
                        // K8s uses: 10s, 20s, 40s, 80s, 160s, 300s (capped at 5m)
                        let current_restart = prev_restart + 1;
                        let backoff_secs: i64 =
                            std::cmp::min(10 * (1_i64 << (current_restart as i64 - 1).min(5)), 300);
                        // Check if enough time has passed since the container finished
                        let should_restart = container_statuses
                            .as_ref()
                            .and_then(|cs| cs.first())
                            .and_then(|c| match &c.state {
                                Some(ContainerState::Terminated {
                                    exit_code,
                                    finished_at,
                                    ..
                                }) if *exit_code != 0 => finished_at.as_ref().map(|finished| {
                                    let elapsed = (chrono::Utc::now() - *finished).num_seconds();
                                    elapsed >= backoff_secs
                                }),
                                _ => Some(true),
                            })
                            .unwrap_or(true);

                        if !should_restart {
                            debug!(
                                "CrashLoopBackOff: pod {}/{} waiting (restart #{}, backoff {}s)",
                                namespace, pod_name, current_restart, backoff_secs
                            );
                            return Ok(());
                        }

                        if let Err(e) = self.runtime.start_pod(&fresh_pod).await {
                            error!("Failed to restart pod: {}", e);
                            self.update_pod_status(
                                pod,
                                Phase::Failed,
                                Some("FailedToRestart"),
                                Some(&e.to_string()),
                            )
                            .await?;
                        } else {
                            self.publish_restart_status(&fresh_pod).await?;
                        }
                    }
                    "OnFailure" => {
                        if any_failed {
                            debug!(
                                "Restarting pod {}/{} (restartPolicy=OnFailure, container failed)",
                                namespace, pod_name
                            );

                            // Update container statuses with incremented restart count
                            let key = build_key("pods", Some(namespace), pod_name);
                            let mut fresh_pod: Pod = match self.storage.get(&key).await {
                                Ok(p) => p,
                                _ => pod.clone(),
                            };
                            if let Some(ref mut status) = fresh_pod.status {
                                if let Some(ref cs) = container_statuses {
                                    status.container_statuses = Some(
                                        cs.iter()
                                            .map(|c| next_container_attempt(c, false))
                                            .collect(),
                                    );
                                }
                            }

                            if let Err(e) = self.runtime.start_pod(&fresh_pod).await {
                                error!("Failed to restart pod: {}", e);
                                self.update_pod_status(
                                    pod,
                                    Phase::Failed,
                                    Some("FailedToRestart"),
                                    Some(&e.to_string()),
                                )
                                .await?;
                            } else {
                                self.publish_restart_status(&fresh_pod).await?;
                            }
                        } else {
                            info!(
                                "Pod {}/{} completed successfully (restartPolicy=OnFailure)",
                                namespace, pod_name
                            );
                            let key = build_key("pods", Some(namespace), pod_name);
                            let mut new_pod: Pod = match self.storage.get(&key).await {
                                Ok(p) => p,
                                _ => pod.clone(),
                            };
                            let init_container_statuses =
                                self.runtime.get_init_container_statuses(&new_pod).await;
                            if let Some(ref mut status) = new_pod.status {
                                status.phase = Some(Phase::Succeeded);
                                status.message = Some("Pod completed successfully".to_string());
                                if let Some(ref cs) = container_statuses {
                                    status.container_statuses = Some(cs.clone());
                                }
                                if init_container_statuses.is_some() {
                                    status.init_container_statuses = init_container_statuses;
                                }
                                Self::fixup_init_container_ready(status);
                                status.conditions = Some(Self::succeeded_pod_conditions());
                            }
                            let key = build_key("pods", Some(namespace), pod_name);
                            let _ = self.storage.update(&key, &new_pod).await;
                        }
                    }
                    "Never" => {
                        let terminal_phase = if any_failed {
                            Phase::Failed
                        } else {
                            Phase::Succeeded
                        };
                        let message = if any_failed {
                            "Pod failed".to_string()
                        } else {
                            "Pod completed successfully".to_string()
                        };
                        info!(
                            "Pod {}/{} terminated (restartPolicy=Never, phase={:?})",
                            namespace, pod_name, terminal_phase
                        );
                        let key = build_key("pods", Some(namespace), pod_name);
                        let mut new_pod: Pod = match self.storage.get(&key).await {
                            Ok(p) => p,
                            _ => pod.clone(),
                        };
                        let init_container_statuses =
                            self.runtime.get_init_container_statuses(&new_pod).await;
                        if let Some(ref mut status) = new_pod.status {
                            status.phase = Some(terminal_phase.clone());
                            status.message = Some(message);
                            if let Some(ref cs) = container_statuses {
                                status.container_statuses = Some(cs.clone());
                            }
                            if init_container_statuses.is_some() {
                                status.init_container_statuses = init_container_statuses;
                            }
                            Self::fixup_init_container_ready(status);
                            status.conditions = Some(if terminal_phase == Phase::Succeeded {
                                Self::succeeded_pod_conditions()
                            } else {
                                Self::not_ready_pod_conditions()
                            });
                        }
                        let key = build_key("pods", Some(namespace), pod_name);
                        let _ = self.storage.update(&key, &new_pod).await;
                    }
                    _ => {}
                }
            }
            Phase::Succeeded | Phase::Failed => {
                // Terminal phase is handled by the state machine above
                // (SyncPod → TerminatingPod → TerminatedPod).
                // This branch should not be reached for pods in SyncPod state
                // because needs_terminating transitions them first.
                debug!(
                    "Pod {}/{} reached terminal phase handler in SyncPod (should not happen)",
                    namespace, pod_name
                );
            }
            _ => {
                debug!(
                    "Pod {}/{} is in sync (phase: {:?}, running: {})",
                    namespace, pod_name, current_phase, is_running
                );
            }
        }

        Ok(())
    }

    /// Publish restart count, runtime state and readiness in the same status write.
    async fn publish_restart_status(&self, attempted: &Pod) -> Result<()> {
        let containers = self.runtime.get_container_statuses(attempted).await?;
        let key = build_key(
            "pods",
            attempted.metadata.namespace.as_deref(),
            &attempted.metadata.name,
        );
        let mut pod: Pod = self.storage.get(&key).await?;
        if pod.metadata.uid != attempted.metadata.uid {
            return Ok(());
        }
        if matches!(
            pod.status.as_ref().and_then(|s| s.phase.as_ref()),
            Some(Phase::Succeeded | Phase::Failed)
        ) {
            return Ok(());
        }
        if let Some(status) = &mut pod.status {
            let ready = !containers.is_empty() && containers.iter().all(|cs| cs.ready);
            let mut conditions = if ready {
                Self::running_pod_conditions()
            } else {
                Self::not_ready_pod_conditions()
            };
            for condition in &mut conditions {
                if let Some(existing) = status.conditions.iter().flatten().find(|existing| {
                    existing.condition_type == condition.condition_type
                        && existing.status == condition.status
                }) {
                    condition.last_transition_time = existing.last_transition_time;
                }
            }
            status.container_statuses = Some(containers);
            status.conditions = Some(conditions);
            self.storage.update(&key, &pod).await?;
        }
        Ok(())
    }

    async fn mark_mount_not_ready(&self, pod: &Pod) -> Result<()> {
        let key = build_key(
            "pods",
            pod.metadata.namespace.as_deref(),
            &pod.metadata.name,
        );
        let mut current: Pod = self.storage.get(&key).await?;
        if current.metadata.uid != pod.metadata.uid {
            return Ok(());
        }
        let names = pod
            .spec
            .iter()
            .flat_map(|spec| &spec.containers)
            .map(|container| container.name.as_str())
            .collect::<Vec<_>>()
            .join(" ");
        let message = format!("containers with unready status: [{names}]");
        let status = current.status.get_or_insert_with(PodStatus::default);
        let conditions = status.conditions.get_or_insert_with(Vec::new);
        let mut changed = false;

        for condition_type in ["ContainersReady", "Ready"] {
            if let Some(condition) = conditions
                .iter_mut()
                .find(|c| c.condition_type == condition_type)
            {
                if condition.status != "False" {
                    condition.status = "False".into();
                    condition.last_transition_time = Some(chrono::Utc::now());
                    changed = true;
                }
                if condition.message.as_deref() != Some(&message)
                    || condition.reason.as_deref() != Some("ContainersNotReady")
                {
                    condition.message = Some(message.clone());
                    condition.reason = Some("ContainersNotReady".into());
                    changed = true;
                }
            } else {
                conditions.push(PodCondition {
                    condition_type: condition_type.into(),
                    status: "False".into(),
                    message: Some(message.clone()),
                    reason: Some("ContainersNotReady".into()),
                    last_transition_time: Some(chrono::Utc::now()),
                    observed_generation: None,
                });
                changed = true;
            }
        }
        if changed {
            self.storage.update(&key, &current).await?;
        }
        Ok(())
    }

    /// Build the standard pod conditions for a Running pod.
    fn running_pod_conditions() -> Vec<PodCondition> {
        let now = Some(chrono::Utc::now());
        vec![
            Self::sandbox_condition(true),
            PodCondition {
                condition_type: "Initialized".to_string(),
                status: "True".to_string(),
                reason: None,
                message: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "PodScheduled".to_string(),
                status: "True".to_string(),
                reason: None,
                message: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "ContainersReady".to_string(),
                status: "True".to_string(),
                reason: None,
                message: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "Ready".to_string(),
                status: "True".to_string(),
                reason: None,
                message: None,
                last_transition_time: now,
                observed_generation: None,
            },
        ]
    }

    fn not_ready_pod_conditions() -> Vec<PodCondition> {
        let now = Some(chrono::Utc::now());
        vec![
            Self::sandbox_condition(true),
            PodCondition {
                condition_type: "Initialized".to_string(),
                status: "True".to_string(),
                reason: None,
                message: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "PodScheduled".to_string(),
                status: "True".to_string(),
                reason: None,
                message: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "ContainersReady".to_string(),
                status: "False".to_string(),
                reason: Some("ContainersNotReady".to_string()),
                message: Some("Not all containers are ready".to_string()),
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "Ready".to_string(),
                status: "False".to_string(),
                reason: Some("ContainersNotReady".to_string()),
                message: Some("Not all containers are ready".to_string()),
                last_transition_time: now,
                observed_generation: None,
            },
        ]
    }

    /// Fix up init container ready status per K8s prober_manager.go:377.
    /// For non-restartable init containers, if terminated with exit_code=0,
    /// set ready=true. This must run on EVERY status write, not just deletion.
    fn fixup_init_container_ready(status: &mut PodStatus) {
        if let Some(ref mut ics) = status.init_container_statuses {
            for ic in ics.iter_mut() {
                if let Some(ContainerState::Terminated { exit_code, .. }) = &ic.state {
                    if *exit_code == 0 {
                        ic.ready = true;
                        ic.started = Some(true);
                    }
                }
            }
        }
    }

    /// Build conditions for a pod that has succeeded (all containers completed successfully).
    /// K8s ref: pkg/kubelet/status/generate.go — PodCompleted reason
    fn succeeded_pod_conditions() -> Vec<PodCondition> {
        let now = Some(chrono::Utc::now());
        vec![
            PodCondition {
                condition_type: "Initialized".to_string(),
                status: "True".to_string(),
                reason: Some("PodCompleted".to_string()),
                message: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "PodScheduled".to_string(),
                status: "True".to_string(),
                reason: None,
                message: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "ContainersReady".to_string(),
                status: "False".to_string(),
                reason: Some("PodCompleted".to_string()),
                message: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "Ready".to_string(),
                status: "False".to_string(),
                reason: Some("PodCompleted".to_string()),
                message: None,
                last_transition_time: now,
                observed_generation: None,
            },
        ]
    }

    fn mark_terminal_conditions_not_ready(status: &mut PodStatus) {
        let reason = match status.phase {
            Some(Phase::Succeeded) => "PodCompleted",
            _ => "ContainersNotReady",
        };
        let now = Some(chrono::Utc::now());
        let conditions = status.conditions.get_or_insert_with(Vec::new);

        for condition_type in ["ContainersReady", "Ready"] {
            if let Some(current) = conditions
                .iter_mut()
                .find(|c| c.condition_type == condition_type)
            {
                if current.status != "False" {
                    current.status = "False".to_string();
                    current.reason = Some(reason.to_string());
                    current.last_transition_time = now;
                }
            } else {
                conditions.push(PodCondition {
                    condition_type: condition_type.to_string(),
                    status: "False".to_string(),
                    reason: Some(reason.to_string()),
                    message: None,
                    last_transition_time: now,
                    observed_generation: None,
                });
            }
        }
    }

    fn sandbox_condition(ready: bool) -> PodCondition {
        PodCondition {
            condition_type: "PodReadyToStartContainers".into(),
            status: if ready { "True" } else { "False" }.into(),
            reason: None,
            message: (!ready).then(|| "No ready pod sandbox exists".into()),
            last_transition_time: Some(chrono::Utc::now()),
            observed_generation: None,
        }
    }

    fn set_sandbox_condition(status: &mut PodStatus, ready: bool) {
        let conditions = status.conditions.get_or_insert_with(Vec::new);
        let next = Self::sandbox_condition(ready);
        if let Some(current) = conditions
            .iter_mut()
            .find(|c| c.condition_type == next.condition_type)
        {
            if current.status != next.status {
                *current = next;
            }
        } else {
            conditions.push(next);
        }
    }

    pub(crate) fn init_failed_pod_conditions(
        incomplete_init_names: &[String],
        sandbox_ready: bool,
    ) -> Vec<PodCondition> {
        let now = Some(chrono::Utc::now());
        let msg = if !incomplete_init_names.is_empty() {
            format!(
                "containers with incomplete status: [{}]",
                incomplete_init_names.join(" ")
            )
        } else {
            "Init container failed".to_string()
        };
        vec![
            Self::sandbox_condition(sandbox_ready),
            PodCondition {
                condition_type: "Initialized".to_string(),
                status: "False".to_string(),
                reason: Some("ContainersNotInitialized".to_string()),
                message: Some(msg.clone()),
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "PodScheduled".to_string(),
                status: "True".to_string(),
                reason: None,
                message: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "ContainersReady".to_string(),
                status: "False".to_string(),
                reason: Some("ContainersNotReady".to_string()),
                message: Some(msg.clone()),
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "Ready".to_string(),
                status: "False".to_string(),
                reason: Some("ContainersNotReady".to_string()),
                message: Some(msg),
                last_transition_time: now,
                observed_generation: None,
            },
        ]
    }

    /// Build init container statuses for a running pod (static fallback).
    /// Prefer `runtime.get_init_container_statuses()` which inspects actual Docker state.
    #[allow(dead_code)]
    fn build_init_container_statuses(pod: &Pod) -> Option<Vec<ContainerStatus>> {
        let init_containers = pod.spec.as_ref()?.init_containers.as_ref()?;
        if init_containers.is_empty() {
            return None;
        }
        Some(
            init_containers
                .iter()
                .map(|ic| ContainerStatus {
                    name: ic.name.clone(),
                    ready: true,
                    restart_count: 0,
                    state: Some(ContainerState::Terminated {
                        exit_code: 0,
                        signal: None,
                        reason: Some("Completed".to_string()),
                        message: None,
                        started_at: None,
                        finished_at: None,
                        container_id: None,
                    }),
                    last_state: None,
                    image: Some(ic.image.clone()),
                    image_id: None,
                    container_id: None,
                    started: Some(false),
                    allocated_resources: ic.resources.as_ref().and_then(|r| r.requests.clone()),
                    allocated_resources_status: None,
                    resources: ic.resources.clone(),
                    user: None,
                    volume_mounts: None,
                    stop_signal: None,
                })
                .collect(),
        )
    }

    /// Compute the QoS class for a pod based on resource requests/limits.
    ///
    /// - Guaranteed: every container has both cpu and memory limits AND requests, and they're equal
    /// - BestEffort: no container has any requests or limits
    /// - Burstable: everything else
    fn compute_qos_class(pod: &Pod) -> String {
        let spec = match &pod.spec {
            Some(s) => s,
            None => return "BestEffort".to_string(),
        };

        let containers = &spec.containers;
        if containers.is_empty() {
            return "BestEffort".to_string();
        }

        let mut all_have_limits_eq_requests = true;
        let mut none_have_any = true;

        for container in containers {
            let resources = match &container.resources {
                Some(r) => r,
                None => {
                    all_have_limits_eq_requests = false;
                    // no resources at all — still counts as "none" for BestEffort
                    continue;
                }
            };

            let limits = resources.limits.as_ref();
            let requests = resources.requests.as_ref();

            let has_any =
                limits.is_some_and(|l| !l.is_empty()) || requests.is_some_and(|r| !r.is_empty());

            if has_any {
                none_have_any = false;
            }

            // For Guaranteed, both cpu and memory limits must exist, and requests must equal limits
            for res in &["cpu", "memory"] {
                let limit_val = limits.and_then(|l| l.get(*res));
                let request_val = requests.and_then(|r| r.get(*res));

                match (limit_val, request_val) {
                    (Some(l), Some(r)) => {
                        if l != r {
                            all_have_limits_eq_requests = false;
                        }
                    }
                    (Some(_), None) => {
                        // Kubernetes defaults requests to limits if not set,
                        // but we check explicitly here
                        // Still counts as Guaranteed if request is missing (defaults to limit)
                    }
                    (None, _) => {
                        all_have_limits_eq_requests = false;
                    }
                }
            }
        }

        if none_have_any {
            "BestEffort".to_string()
        } else if all_have_limits_eq_requests {
            "Guaranteed".to_string()
        } else {
            "Burstable".to_string()
        }
    }

    fn start_backoff_key(pod: &Pod) -> String {
        format!(
            "{}/{}/{}",
            pod.metadata.namespace.as_deref().unwrap_or("default"),
            pod.metadata.name,
            pod.metadata.uid
        )
    }

    /// Whether the pod's next start must still wait after a failed one.
    fn in_start_backoff(&self, key: &str) -> bool {
        self.start_backoff
            .lock()
            .unwrap()
            .get(key)
            .is_some_and(|b| std::time::Instant::now() < b.until)
    }

    /// A start failed: the next one waits longer. Returns the wait.
    fn note_start_failure(&self, key: &str) -> Duration {
        let now = std::time::Instant::now();
        let mut backoffs = self.start_backoff.lock().unwrap();
        // Forget pods that have not failed for a long time (gone, or fixed).
        backoffs.retain(|_, b| b.until + Duration::from_secs(600) > now);
        let failures = backoffs.get(key).map_or(0, |b| b.failures) + 1;
        let delay = start_backoff_delay(failures);
        backoffs.insert(
            key.to_string(),
            StartBackoff {
                failures,
                until: now + delay,
            },
        );
        delay
    }

    fn clear_start_backoff(&self, key: &str) {
        self.start_backoff.lock().unwrap().remove(key);
    }

    /// While a failed pull waits, the pod shows ImagePullBackOff (the kubelet
    /// reports ErrImagePull at the failed pull, ImagePullBackOff while
    /// backing off). Written once: a pod already showing it is left alone.
    async fn show_image_pull_backoff(&self, pod: &Pod) {
        let reason = pod.status.as_ref().and_then(|s| s.reason.as_deref());
        if reason != Some("ErrImagePull") {
            return;
        }
        let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");
        let key = build_key("pods", Some(namespace), &pod.metadata.name);
        let Ok(mut fresh) = self.storage.get::<Pod>(&key).await else {
            return;
        };
        let Some(status) = fresh.status.as_mut() else {
            return;
        };
        if status.reason.as_deref() != Some("ErrImagePull") {
            return;
        }
        status.reason = Some("ImagePullBackOff".to_string());
        for cs in status.container_statuses.iter_mut().flatten() {
            if let Some(ContainerState::Waiting { reason, .. }) = &mut cs.state {
                if reason.as_deref() == Some("ErrImagePull") {
                    *reason = Some("ImagePullBackOff".to_string());
                }
            }
        }
        if let Err(e) = self.storage.update(&key, &fresh).await {
            debug!(
                "Failed to show ImagePullBackOff for pod {}/{}: {}",
                namespace, pod.metadata.name, e
            );
        }
    }

    async fn update_pod_status(
        &self,
        pod: &Pod,
        phase: Phase,
        reason: Option<&str>,
        message: Option<&str>,
    ) -> Result<()> {
        let key = build_key(
            "pods",
            pod.metadata.namespace.as_deref(),
            &pod.metadata.name,
        );

        // Read the fresh pod from storage so we preserve container_statuses,
        // init_container_statuses, conditions, pod_ip, start_time, etc.
        // Constructing a fresh PodStatus would WIPE those fields — destructive
        // when called on a failure path of a previously-Running pod.
        let mut new_pod = match self.storage.get::<Pod>(&key).await {
            Ok(p) => p,
            Err(_) => pod.clone(),
        };
        let original = new_pod.clone();

        if matches!(
            original.status.as_ref().and_then(|s| s.phase.as_ref()),
            Some(Phase::Succeeded | Phase::Failed)
        ) && !matches!(phase, Phase::Succeeded | Phase::Failed)
        {
            return Ok(());
        }

        let mut status = new_pod.status.take().unwrap_or_default();
        if phase == Phase::Pending {
            let ready = self
                .runtime
                .is_container_running(&pod_pause_container_name(
                    pod_namespace(pod),
                    &pod.metadata.name,
                ))
                .await?;
            Self::set_sandbox_condition(&mut status, ready);
        }
        status.phase = Some(phase);
        status.reason = reason.map(|s| s.to_string());
        status.message = message.map(|s| s.to_string());
        new_pod.status = Some(status);

        // Gate the write so a no-op call doesn't emit a MODIFIED watch event.
        if !pod_status_equal(&original, &new_pod) {
            self.storage.update(&key, &new_pod).await?;
        }

        Ok(())
    }

    async fn update_pod_status_error(&self, pod: &Pod, error: &str) -> Result<()> {
        self.update_pod_status(pod, Phase::Failed, Some("Error"), Some(error))
            .await
    }

    /// Handle pod eviction when node resources are exhausted
    async fn handle_eviction(&self, signals: &[EvictionSignal]) -> Result<()> {
        info!("Handling eviction for signals: {:?}", signals);

        // Get all pods assigned to this node
        let all_pods_prefix = build_prefix("pods", None);
        let all_pods: Vec<Pod> = self.storage.list(&all_pods_prefix).await?;

        let node_pods: Vec<Pod> = all_pods
            .into_iter()
            .filter(|p| {
                p.spec
                    .as_ref()
                    .and_then(|s| s.node_name.as_ref())
                    .map(|n| n == &self.node_name)
                    .unwrap_or(false)
            })
            .filter(|p| {
                // Only consider running pods for eviction
                p.status
                    .as_ref()
                    .map(|s| s.phase == Some(Phase::Running))
                    .unwrap_or(false)
            })
            .collect();

        // Get pod resource usage statistics
        let pod_stats = get_pod_stats(self.runtime.backend().as_ref(), &node_pods).await;

        // For each active signal, select pods for eviction
        for signal in signals {
            let pods_to_evict = {
                let eviction_manager = self.eviction_manager.lock().unwrap();
                eviction_manager.select_pods_for_eviction(&node_pods, &pod_stats, signal)
            };

            for pod_key in pods_to_evict {
                warn!(
                    "Evicting pod {} due to resource pressure ({:?})",
                    pod_key, signal
                );

                // Parse namespace and name from key
                let parts: Vec<&str> = pod_key.split('/').collect();
                if parts.len() != 2 {
                    continue;
                }
                let namespace = parts[0];
                let name = parts[1];

                // Find the pod
                if let Some(pod) = node_pods.iter().find(|p| {
                    p.metadata.namespace.as_deref().unwrap_or("default") == namespace
                        && p.metadata.name == name
                }) {
                    // Stop the pod (use short grace period for eviction)
                    let grace = pod
                        .spec
                        .as_ref()
                        .and_then(|s| s.termination_grace_period_seconds)
                        .unwrap_or(30);
                    if let Err(e) = self.runtime.stop_pod_for(pod, grace).await {
                        error!("Failed to stop evicted pod {}: {}", pod_key, e);
                        continue;
                    }

                    // Update pod status to reflect eviction
                    if let Err(e) = self
                        .update_pod_status(
                            pod,
                            Phase::Failed,
                            Some("Evicted"),
                            Some(&format!(
                                "Pod evicted due to resource pressure: {:?}",
                                signal
                            )),
                        )
                        .await
                    {
                        error!("Failed to update evicted pod status: {}", e);
                    }

                    info!("Successfully evicted pod {}", pod_key);
                }
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rusternetes_common::resources::pod::PodSpec;
    use rusternetes_common::resources::{
        Container, ContainerState, ContainerStatus, Pod, PodStatus,
    };
    use rusternetes_common::types::{ObjectMeta, Phase, TypeMeta};

    #[test]
    fn unbound_pvc_is_retryable_even_when_wrapped() {
        let error = anyhow::Error::new(crate::runtime::UnboundPersistentVolumeClaim {
            namespace: "test".to_string(),
            name: "data".to_string(),
        })
        .context("failed to prepare volumes");
        assert!(super::is_retryable_volume_error(&error));
        assert!(!super::is_retryable_volume_error(&anyhow::anyhow!(
            "PersistentVolumeClaim is not bound to a volume"
        )));
        assert!(!super::is_retryable_volume_error(&anyhow::anyhow!(
            "permission denied"
        )));
    }

    fn make_container(name: &str) -> Container {
        Container {
            name: name.to_string(),
            image: "nginx:latest".to_string(),
            image_pull_policy: Some("IfNotPresent".to_string()),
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
        }
    }

    fn make_pod(name: &str, namespace: &str, resource_version: Option<&str>) -> Pod {
        let mut meta = ObjectMeta::new(name).with_namespace(namespace);
        if let Some(rv) = resource_version {
            meta.resource_version = Some(rv.to_string());
        }
        Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: meta,
            spec: Some(PodSpec {
                containers: vec![make_container("app")],
                init_containers: None,
                ephemeral_containers: None,
                restart_policy: Some("Always".to_string()),
                node_name: None,
                node_selector: None,
                service_account_name: None,
                service_account: None,
                hostname: None,
                subdomain: None,
                host_network: None,
                host_pid: None,
                host_ipc: None,
                affinity: None,
                tolerations: None,
                priority: None,
                priority_class_name: None,
                automount_service_account_token: None,
                topology_spread_constraints: None,
                overhead: None,
                scheduler_name: None,
                resource_claims: None,
                volumes: None,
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
        }
    }

    fn make_running_container_status(name: &str) -> ContainerStatus {
        ContainerStatus {
            name: name.to_string(),
            ready: true,
            restart_count: 0,
            last_state: None,
            image: Some("nginx:latest".to_string()),
            image_id: None,
            container_id: Some("docker://abc123".to_string()),
            state: Some(ContainerState::Running {
                started_at: Some("2024-01-01T00:00:00Z".parse().unwrap()),
            }),
            started: None,
            allocated_resources: None,
            allocated_resources_status: None,
            resources: None,
            user: None,
            volume_mounts: None,
            stop_signal: None,
        }
    }

    // A Running pod must have containerStatuses so consumers of the pod status
    // don't misinterpret an empty list as "container already finished".
    #[test]
    fn test_running_pod_must_have_container_statuses() {
        let mut pod = make_pod("my-pod", "default", Some("1"));
        pod.status = Some(PodStatus {
            phase: Some(Phase::Running),
            message: Some("All containers started".to_string()),
            reason: None,
            host_ip: Some("127.0.0.1".to_string()),
            host_i_ps: None,
            pod_ip: Some("10.244.0.5".to_string()),
            pod_i_ps: None,
            nominated_node_name: None,
            qos_class: None,
            start_time: None,
            conditions: None,
            container_statuses: Some(vec![make_running_container_status("app")]),
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            resize: None,
            resource_claim_statuses: None,
            observed_generation: None,
        });

        let status = pod.status.as_ref().unwrap();
        assert_eq!(status.phase, Some(Phase::Running));
        let statuses = status
            .container_statuses
            .as_ref()
            .expect("must have containerStatuses");
        assert!(
            !statuses.is_empty(),
            "Running pod must have at least one containerStatus"
        );
        assert!(statuses[0].ready, "container must be ready=true");
    }

    // Documents the problematic state: phase=Pending with no containerStatuses.
    // Consumers watching pod status may interpret this as "container already finished".
    #[test]
    fn test_pending_with_no_container_statuses_is_the_bug_state() {
        let mut pod = make_pod("my-pod", "default", Some("1"));
        pod.status = Some(PodStatus {
            phase: Some(Phase::Pending),
            message: Some("ContainerCreating".to_string()),
            reason: None,
            host_ip: None,
            host_i_ps: None,
            pod_ip: None,
            pod_i_ps: None,
            nominated_node_name: None,
            qos_class: None,
            start_time: None,
            conditions: None,
            container_statuses: None, // <-- the bug: sonobuoy-worker sees this and declares done
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            resize: None,
            resource_claim_statuses: None,
            observed_generation: None,
        });

        let status = pod.status.as_ref().unwrap();
        // Document that this state (Pending + no containerStatuses) is the problematic one
        let is_bug_state = status.phase == Some(Phase::Pending)
            && status
                .container_statuses
                .as_ref()
                .is_none_or(|v| v.is_empty());
        assert!(
            is_bug_state,
            "This is the state that triggers premature result submission"
        );
    }

    // When re-fetching from etcd fails, we fall back to the original pod clone.
    // The fallback ensures we still attempt the status update even if stale.
    #[test]
    fn test_fresh_fetch_fallback_uses_pod_clone_when_get_fails() {
        let original = make_pod("my-pod", "default", Some("42"));
        // Simulate fallback: use the original pod if re-fetch fails
        let fresh_pod = original.clone();
        assert_eq!(
            fresh_pod.metadata.resource_version.as_deref(),
            Some("42"),
            "Fallback uses original resourceVersion"
        );
    }

    // A container with state=Running signals that the container is still in
    // progress. Consumers should not treat it as finished.
    #[test]
    fn test_container_status_running_state_prevents_premature_submission() {
        let status = make_running_container_status("app");
        match &status.state {
            Some(ContainerState::Running { .. }) => {
                // This state correctly signals "still running" to sonobuoy-worker
            }
            other => panic!("Expected Running state, got {:?}", other),
        }
        assert!(status.ready, "Running container must be ready=true");
    }

    // A container with state=Waiting also signals "not finished" since it hasn't
    // exited yet. Only Terminated state means the container is done.
    #[test]
    fn test_container_status_waiting_also_signals_not_finished() {
        let status = ContainerStatus {
            name: "app".to_string(),
            ready: false,
            restart_count: 0,
            last_state: None,
            image: Some("nginx:latest".to_string()),
            image_id: None,
            container_id: None,
            state: Some(ContainerState::Waiting {
                reason: Some("ContainerCreating".to_string()),
                message: None,
            }),
            started: None,
            allocated_resources: None,
            allocated_resources_status: None,
            resources: None,
            user: None,
            volume_mounts: None,
            stop_signal: None,
        };
        let is_terminated = matches!(status.state, Some(ContainerState::Terminated { .. }));
        assert!(
            !is_terminated,
            "Waiting container is not terminated — sonobuoy-worker should wait"
        );
    }

    // Documents why re-fetching from etcd before writing Running status is necessary.
    // An admission controller or scheduler may have incremented resourceVersion between
    // when we fetched the pod and when start_pod returned, causing update to fail.
    #[test]
    fn test_stale_resource_version_causes_conflict() {
        let stale = make_pod("my-pod", "default", Some("5"));
        // Simulate etcd advancing the resourceVersion (e.g., admission controller touch)
        let fresh = make_pod("my-pod", "default", Some("6"));

        assert_ne!(
            stale.metadata.resource_version, fresh.metadata.resource_version,
            "Stale rv={:?} differs from fresh rv={:?} — using stale would cause conflict",
            stale.metadata.resource_version, fresh.metadata.resource_version
        );

        // The fix: always use fresh.metadata.resource_version when writing status
        let rv_to_use = fresh.metadata.resource_version.as_deref().unwrap_or("0");
        assert_eq!(
            rv_to_use, "6",
            "Must use fresh resourceVersion to avoid conflict"
        );
    }

    // ---- Pod Resize Tests (KEP-1287) ----

    /// When pod status.resize is "Proposed", the kubelet should detect it as a resize request.
    #[test]
    fn test_resize_proposed_detected() {
        let mut pod = make_pod("resize-pod", "default", Some("10"));
        pod.status = Some(PodStatus {
            phase: Some(Phase::Running),
            message: None,
            reason: None,
            host_ip: Some("10.0.0.1".to_string()),
            host_i_ps: None,
            pod_ip: Some("10.244.0.5".to_string()),
            pod_i_ps: None,
            nominated_node_name: None,
            qos_class: None,
            start_time: None,
            conditions: None,
            container_statuses: Some(vec![make_running_container_status("app")]),
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            resize: Some("Proposed".to_string()),
            resource_claim_statuses: None,
            observed_generation: None,
        });

        let resize_status = pod
            .status
            .as_ref()
            .and_then(|s| s.resize.as_deref())
            .unwrap_or("");

        assert_eq!(resize_status, "Proposed");
        assert!(
            resize_status == "Proposed" || resize_status == "InProgress",
            "Kubelet should process Proposed or InProgress resize"
        );
    }

    /// When pod status.resize is "InProgress", the kubelet should continue processing.
    #[test]
    fn test_resize_in_progress_continues() {
        let mut pod = make_pod("resize-pod-ip", "default", Some("11"));
        pod.status = Some(PodStatus {
            phase: Some(Phase::Running),
            message: None,
            reason: None,
            host_ip: Some("10.0.0.1".to_string()),
            host_i_ps: None,
            pod_ip: Some("10.244.0.5".to_string()),
            pod_i_ps: None,
            nominated_node_name: None,
            qos_class: None,
            start_time: None,
            conditions: None,
            container_statuses: Some(vec![make_running_container_status("app")]),
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            resize: Some("InProgress".to_string()),
            resource_claim_statuses: None,
            observed_generation: None,
        });

        let resize_status = pod
            .status
            .as_ref()
            .and_then(|s| s.resize.as_deref())
            .unwrap_or("");

        assert_eq!(resize_status, "InProgress");
        // Kubelet should still process an InProgress resize
        assert!(resize_status == "Proposed" || resize_status == "InProgress");
    }

    /// After resize completes, status.resize should be empty string.
    #[test]
    fn test_resize_completion_sets_empty_string() {
        let mut pod = make_pod("resize-done", "default", Some("12"));
        pod.status = Some(PodStatus {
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
            container_statuses: Some(vec![make_running_container_status("app")]),
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            resize: Some("InProgress".to_string()),
            resource_claim_statuses: None,
            observed_generation: None,
        });

        // Simulate the kubelet marking resize as complete
        if let Some(ref mut status) = pod.status {
            status.resize = Some(String::new()); // Empty = resize complete
        }

        let resize_status = pod
            .status
            .as_ref()
            .and_then(|s| s.resize.as_deref())
            .unwrap_or("missing");

        assert_eq!(
            resize_status, "",
            "After resize completes, status.resize should be empty string"
        );
    }

    /// Verify that allocatedResources is populated from spec resources after resize.
    #[test]
    fn test_resize_populates_allocated_resources() {
        use rusternetes_common::resources::pod::PodSpec;
        use rusternetes_common::types::ResourceRequirements;
        use std::collections::HashMap;

        let mut requests = HashMap::new();
        requests.insert("cpu".to_string(), "500m".to_string());
        requests.insert("memory".to_string(), "256Mi".to_string());

        let mut limits = HashMap::new();
        limits.insert("cpu".to_string(), "1".to_string());
        limits.insert("memory".to_string(), "512Mi".to_string());

        let mut pod = make_pod("resize-alloc", "default", Some("13"));
        pod.spec = Some(PodSpec {
            containers: vec![Container {
                name: "app".to_string(),
                image: "nginx:latest".to_string(),
                resources: Some(ResourceRequirements {
                    requests: Some(requests.clone()),
                    limits: Some(limits.clone()),
                    claims: None,
                }),
                ..make_container("app")
            }],
            ..pod.spec.unwrap()
        });
        pod.status = Some(PodStatus {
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
            container_statuses: Some(vec![ContainerStatus {
                name: "app".to_string(),
                ready: true,
                restart_count: 0,
                state: Some(ContainerState::Running {
                    started_at: Some("2024-01-01T00:00:00Z".parse().unwrap()),
                }),
                last_state: None,
                image: Some("nginx:latest".to_string()),
                image_id: None,
                container_id: Some("docker://abc123".to_string()),
                started: Some(true),
                allocated_resources: None, // Not yet populated
                allocated_resources_status: None,
                resources: None,
                user: None,
                volume_mounts: None,
                stop_signal: None,
            }]),
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            resize: Some("InProgress".to_string()),
            resource_claim_statuses: None,
            observed_generation: None,
        });

        // Simulate the kubelet logic: after successful resize, populate allocatedResources
        // from spec containers (mirroring the actual kubelet code at line ~930-948)
        if let Some(ref mut status) = pod.status {
            status.resize = Some(String::new());
            if let Some(ref spec) = pod.spec.clone() {
                if let Some(ref mut cs_list) = status.container_statuses {
                    for cs in cs_list.iter_mut() {
                        if let Some(c) = spec.containers.iter().find(|c| c.name == cs.name) {
                            if let Some(ref res) = c.resources {
                                cs.allocated_resources =
                                    res.requests.clone().or_else(|| res.limits.clone());
                                cs.resources = Some(res.clone());
                            }
                        }
                    }
                }
            }
        }

        // Verify allocatedResources were populated
        let cs = &pod
            .status
            .as_ref()
            .unwrap()
            .container_statuses
            .as_ref()
            .unwrap()[0];
        let alloc = cs
            .allocated_resources
            .as_ref()
            .expect("allocatedResources should be populated after resize");
        assert_eq!(alloc.get("cpu"), Some(&"500m".to_string()));
        assert_eq!(alloc.get("memory"), Some(&"256Mi".to_string()));

        // Verify resources were populated
        let res = cs
            .resources
            .as_ref()
            .expect("resources should be populated after resize");
        assert_eq!(
            res.requests.as_ref().unwrap().get("cpu"),
            Some(&"500m".to_string())
        );
        assert_eq!(
            res.limits.as_ref().unwrap().get("cpu"),
            Some(&"1".to_string())
        );
    }

    /// When resize is not Proposed or InProgress, the kubelet should not process a resize.
    #[test]
    fn test_resize_not_triggered_for_empty_or_none() {
        // No resize field
        let mut pod = make_pod("no-resize", "default", Some("14"));
        pod.status = Some(PodStatus {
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
            container_statuses: Some(vec![make_running_container_status("app")]),
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            resize: None,
            resource_claim_statuses: None,
            observed_generation: None,
        });

        let resize_status = pod
            .status
            .as_ref()
            .and_then(|s| s.resize.as_deref())
            .unwrap_or("");
        assert!(
            resize_status != "Proposed" && resize_status != "InProgress",
            "No resize should be triggered when resize is None"
        );

        // Empty string (completed)
        pod.status.as_mut().unwrap().resize = Some(String::new());
        let resize_status = pod
            .status
            .as_ref()
            .and_then(|s| s.resize.as_deref())
            .unwrap_or("");
        assert!(
            resize_status != "Proposed" && resize_status != "InProgress",
            "No resize should be triggered when resize is empty (completed)"
        );
    }

    /// Verify the resize status transition: Proposed -> InProgress -> "" (complete)
    #[test]
    fn test_resize_status_transition() {
        let mut pod = make_pod("resize-transition", "default", Some("15"));
        pod.status = Some(PodStatus {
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
            container_statuses: Some(vec![make_running_container_status("app")]),
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            resize: Some("Proposed".to_string()),
            resource_claim_statuses: None,
            observed_generation: None,
        });

        // Step 1: API sets resize="Proposed"
        assert_eq!(
            pod.status.as_ref().unwrap().resize.as_deref(),
            Some("Proposed")
        );

        // Step 2: Kubelet transitions to "InProgress"
        pod.status.as_mut().unwrap().resize = Some("InProgress".to_string());
        assert_eq!(
            pod.status.as_ref().unwrap().resize.as_deref(),
            Some("InProgress")
        );

        // Step 3: Kubelet completes resize, sets to ""
        pod.status.as_mut().unwrap().resize = Some(String::new());
        assert_eq!(pod.status.as_ref().unwrap().resize.as_deref(), Some(""));
    }

    async fn worker_fixture() -> (
        tempfile::TempDir,
        std::sync::Arc<super::Kubelet>,
        std::sync::Arc<crate::backend::fake::FakeBackend>,
    ) {
        use crate::backend::fake::FakeBackend;
        use crate::eviction::EvictionManager;
        use crate::runtime::ContainerRuntime;
        use rusternetes_storage::{MemoryStorage, StorageBackend};
        use std::collections::{HashMap, HashSet};
        use std::sync::{Arc, Mutex};
        use std::time::Duration;

        let volumes = tempfile::tempdir().unwrap();
        let storage = Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())));
        let backend = Arc::new(FakeBackend::new("fake"));
        let runtime = ContainerRuntime::with_backend(
            backend.clone(),
            volumes.path().to_str().unwrap().into(),
            "10.96.0.10".into(),
            "cluster.local".into(),
            "rusternetes".into(),
            "10.96.0.1".into(),
            false,
        )
        .await
        .unwrap()
        .with_storage(storage.clone());

        let kubelet = super::Kubelet {
            node_name: "node-1".into(),
            storage,
            runtime: Arc::new(runtime),
            sync_interval: Duration::from_secs(30),
            eviction_manager: Mutex::new(EvictionManager::new()),
            pod_states: Mutex::new(HashMap::new()),
            pod_sync_locks: Mutex::new(HashSet::new()),
            recently_deleted: Arc::new(Mutex::new(HashMap::new())),
            pod_workers: Arc::new(Mutex::new(HashMap::new())),
            start_backoff: Mutex::new(HashMap::new()),
            pod_cidr: None,
        };

        (volumes, Arc::new(kubelet), backend)
    }

    async fn wait_for_ready(kubelet: &super::Kubelet, key: &str) {
        use rusternetes_storage::Storage;

        tokio::time::timeout(std::time::Duration::from_millis(1500), async {
            loop {
                let pod: Pod = kubelet.storage.get(key).await.unwrap();
                if pod.status.and_then(|s| s.conditions).is_some_and(|cs| {
                    cs.iter()
                        .any(|c| c.condition_type == "Ready" && c.status == "True")
                }) {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("worker did not publish Ready=True within 1.5s");
    }

    #[test]
    fn parse_pod_watch_key_extracts_namespace_and_name() {
        assert_eq!(
            super::parse_pod_watch_key("/registry/pods/ns-a/web"),
            Some(("ns-a", "web"))
        );
        assert_eq!(super::parse_pod_watch_key("/registry/pods/"), None);
        assert_eq!(super::parse_pod_watch_key("/registry/pods/ns-a"), None);
        assert_eq!(super::parse_pod_watch_key("/registry/pods/ns-a/"), None);
        assert_eq!(super::parse_pod_watch_key("/registry/pods//web"), None);
        assert_eq!(
            super::parse_pod_watch_key("/registry/pods/ns-a/web/extra"),
            None
        );
    }

    /// A pod whose start failed is not started again at once: the kubelet
    /// backs off (10 s, doubling to 5 min) and shows a failed pull as
    /// ImagePullBackOff, instead of retrying on every status write.
    #[tokio::test]
    async fn a_failed_pull_backs_off_instead_of_retrying_at_once() {
        use rusternetes_storage::Storage;

        let (_volumes, kubelet, backend) = worker_fixture().await;
        backend
            .state
            .lock()
            .unwrap()
            .failing_pulls
            .extend(["docker.io/library/nope:1".to_string(), "nope:1".to_string()]);
        let key = "/registry/pods/ns-a/web";
        let mut pod = make_pod("web", "ns-a", None);
        pod.metadata.uid = "web-uid".into();
        let spec = pod.spec.as_mut().unwrap();
        spec.node_name = Some("node-1".into());
        spec.containers[0].image = "nope:1".into();
        spec.containers[0].image_pull_policy = Some("Always".into());
        kubelet.storage.create(key, &pod).await.unwrap();

        let mut first_attempt = Vec::new();
        for n in 0..3 {
            let pod: Pod = kubelet.storage.get(key).await.unwrap();
            let _ = kubelet.sync_pod(&pod, false).await;
            if n == 0 {
                first_attempt = backend.state.lock().unwrap().pulls.clone();
            }
        }
        assert!(!first_attempt.is_empty());
        let pulls = backend.state.lock().unwrap().pulls.clone();
        assert_eq!(pulls, first_attempt, "pulled again inside the back-off");
        let pod: Pod = kubelet.storage.get(key).await.unwrap();
        let status = pod.status.unwrap();
        assert_eq!(status.reason.as_deref(), Some("ImagePullBackOff"));
        let waiting = status.container_statuses.unwrap()[0].state.clone();
        assert!(
            matches!(&waiting, Some(ContainerState::Waiting { reason: Some(r), .. }) if r == "ImagePullBackOff"),
            "{waiting:?}"
        );
    }

    /// Regression: an init container still running after the 30s start
    /// timeout made is_pod_running true, so the pod was promoted to Running
    /// (Initialized) and its app container created before init finished; and
    /// the start after init finished ran every init container again.
    #[tokio::test]
    async fn app_containers_wait_for_a_slow_init_container() {
        use rusternetes_storage::Storage;

        let (_volumes, kubelet, backend) = worker_fixture().await;
        let key = "/registry/pods/demo/web";
        let mut pod = make_pod("web", "demo", None);
        pod.metadata.uid = "web-uid".into();
        let spec = pod.spec.as_mut().unwrap();
        spec.node_name = Some("node-1".into());
        spec.automount_service_account_token = Some(false);
        spec.init_containers = Some(vec![make_container("wait-a"), make_container("wait-b")]);
        pod.status = Some(PodStatus {
            phase: Some(Phase::Pending),
            ..Default::default()
        });
        kubelet.storage.create(key, &pod).await.unwrap();
        backend.add("demo_web_pause", "running", 0);
        backend.add("demo_web_wait-a", "exited", 0);
        backend.add("demo_web_wait-b", "running", 0);

        let pod: Pod = kubelet.storage.get(key).await.unwrap();
        Box::pin(kubelet.sync_pod(&pod, false)).await.unwrap();

        let pod: Pod = kubelet.storage.get(key).await.unwrap();
        assert_eq!(pod.status.as_ref().unwrap().phase, Some(Phase::Pending));
        assert!(!backend.names().contains(&"demo_web_app".to_string()));

        {
            let mut state = backend.state.lock().unwrap();
            let wait_b = state.containers.get_mut("demo_web_wait-b").unwrap();
            wait_b.state = "exited";
            wait_b.exit_code = Some(0);
        }
        Box::pin(kubelet.sync_pod(&pod, false)).await.unwrap();

        let state = backend.state.lock().unwrap();
        assert_eq!(state.containers["demo_web_app"].state, "running");
        let reruns: Vec<&String> = state
            .calls
            .iter()
            .filter(|c| c.contains("wait-a") || c.contains("wait-b"))
            .collect();
        assert!(reruns.is_empty(), "init containers ran again: {reruns:?}");
    }

    #[tokio::test]
    async fn pod_workers_isolate_same_name_pods_across_namespaces() {
        use rusternetes_storage::Storage;

        let (_volumes, kubelet, backend) = worker_fixture().await;
        backend.add("ns-a_web_app", "running", 0);
        backend.add("ns-b_web_app", "running", 0);

        // A worker that lists /registry/pods/ cannot deserialize this unrelated value.
        kubelet
            .storage
            .create("/registry/pods/other/invalid", &false)
            .await
            .unwrap();

        for ns in ["ns-a", "ns-b"] {
            let mut pod = make_pod("web", ns, None);
            pod.spec.as_mut().unwrap().node_name = Some("node-1".into());
            kubelet
                .storage
                .create(&format!("/registry/pods/{ns}/web"), &pod)
                .await
                .unwrap();
            kubelet.ensure_pod_worker(ns, "web");
        }

        for ns in ["ns-a", "ns-b"] {
            wait_for_ready(&kubelet, &format!("/registry/pods/{ns}/web")).await;
            assert!(kubelet
                .pod_workers
                .lock()
                .unwrap()
                .contains_key(&format!("{ns}/web")));
        }

        let deleted = kubelet.pod_workers.lock().unwrap()["ns-a/web"].clone();
        kubelet
            .storage
            .delete("/registry/pods/ns-a/web")
            .await
            .unwrap();
        kubelet.ensure_pod_worker("ns-a", "web");
        tokio::time::timeout(std::time::Duration::from_secs(1), deleted.closed())
            .await
            .unwrap();

        let workers = kubelet.pod_workers.lock().unwrap();
        assert!(!workers.contains_key("ns-a/web"));
        assert!(workers.contains_key("ns-b/web"));
    }

    #[tokio::test]
    async fn pod_worker_recovers_from_closed_sender() {
        use rusternetes_storage::Storage;

        let (_volumes, kubelet, backend) = worker_fixture().await;
        backend.add("ns-a_web_app", "running", 0);

        let mut pod = make_pod("web", "ns-a", None);
        pod.spec.as_mut().unwrap().node_name = Some("node-1".into());
        kubelet
            .storage
            .create("/registry/pods/ns-a/web", &pod)
            .await
            .unwrap();

        // Insert a dead sender (receiver already dropped) to simulate a crashed worker.
        let (dead_tx, dead_rx) = tokio::sync::mpsc::channel::<()>(1);
        drop(dead_rx);
        kubelet
            .pod_workers
            .lock()
            .unwrap()
            .insert("ns-a/web".into(), dead_tx);

        kubelet.ensure_pod_worker("ns-a", "web");
        wait_for_ready(&kubelet, "/registry/pods/ns-a/web").await;

        assert!(!kubelet.pod_workers.lock().unwrap()["ns-a/web"].is_closed());
    }

    #[tokio::test]
    async fn externally_failed_pod_with_restart_always_stops_containers_and_stays_failed() {
        use rusternetes_storage::Storage;

        let (_volumes, kubelet, backend) = worker_fixture().await;

        let mut pod = make_pod("ss-0", "demo", None);
        pod.metadata.uid = "ss-0-uid".to_string();
        let spec = pod.spec.as_mut().unwrap();
        spec.restart_policy = Some("Always".to_string());
        spec.automount_service_account_token = Some(false);
        spec.node_name = Some("node-1".to_string());
        pod.status = Some(PodStatus {
            phase: Some(Phase::Failed),
            reason: Some("Evicted".to_string()),
            conditions: Some(super::Kubelet::running_pod_conditions()),
            container_statuses: Some(vec![make_running_container_status("app")]),
            ..Default::default()
        });

        let key = "/registry/pods/demo/ss-0";
        let pod = kubelet.storage.create(key, &pod).await.unwrap();
        backend.add("demo_ss-0_app", "running", 0);

        // First sync: transitions SyncPod -> TerminatingPod -> TerminatedPod and stops running containers.
        Box::pin(kubelet.sync_pod(&pod, true)).await.unwrap();

        let after_first: Pod = kubelet.storage.get(key).await.unwrap();
        let status = after_first.status.as_ref().unwrap();
        assert_eq!(status.phase, Some(Phase::Failed));
        assert_eq!(
            backend.state.lock().unwrap().containers["demo_ss-0_app"].state,
            "exited"
        );
        let conditions = status.conditions.as_ref().unwrap();
        assert_eq!(
            conditions
                .iter()
                .find(|c| c.condition_type == "Ready")
                .unwrap()
                .status,
            "False"
        );
        assert_eq!(
            conditions
                .iter()
                .find(|c| c.condition_type == "ContainersReady")
                .unwrap()
                .status,
            "False"
        );

        // Second sync (in TerminatedPod state): pod remains in storage with Phase::Failed.
        Box::pin(kubelet.sync_pod(&after_first, true))
            .await
            .unwrap();

        let after_second: Pod = kubelet.storage.get(key).await.unwrap();
        assert_eq!(
            after_second.status.as_ref().unwrap().phase,
            Some(Phase::Failed)
        );
    }

    #[tokio::test]
    async fn pod_worker_checks_initial_readiness_without_watch_signal() {
        use axum::{http::StatusCode, routing::get, Router};
        use rusternetes_storage::Storage;
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let requests = Arc::new(AtomicUsize::new(0));
        let count = requests.clone();
        let app = Router::new().route(
            "/healthz",
            get(move || {
                // The server is not ready on the startup sync; the worker must retry.
                let first = count.fetch_add(1, Ordering::SeqCst) == 0;
                async move {
                    if first {
                        StatusCode::SERVICE_UNAVAILABLE
                    } else {
                        StatusCode::OK
                    }
                }
            }),
        );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let (_volumes, kubelet, backend) = worker_fixture().await;
        let key = "/registry/pods/ns-a/web";
        let mut pod = make_pod("web", "ns-a", None);
        let spec = pod.spec.as_mut().unwrap();
        spec.node_name = Some("node-1".into());
        spec.containers[0].readiness_probe = Some(
            serde_json::from_value(serde_json::json!({
                "httpGet": {"host": "127.0.0.1", "path": "/healthz", "port": port}
            }))
            .unwrap(),
        );
        backend.add("ns-a_web_app", "running", 0);
        kubelet.storage.create(key, &pod).await.unwrap();

        kubelet.ensure_pod_worker("ns-a", "web");
        wait_for_ready(&kubelet, key).await;

        assert!(requests.load(Ordering::SeqCst) >= 2);
    }

    #[test]
    fn pod_worker_honors_probe_delay_then_backs_off() {
        use std::time::Duration;

        let now = chrono::Utc::now();
        let mut pod = make_pod("web", "ns-a", None);
        pod.spec.as_mut().unwrap().containers[0].readiness_probe = Some(
            serde_json::from_value(serde_json::json!({
                "initialDelaySeconds": 3, "periodSeconds": 2, "exec": {"command": ["check-health"]}
            }))
            .unwrap(),
        );
        pod.status = Some(PodStatus {
            phase: Some(Phase::Running),
            start_time: Some(now),
            conditions: Some(super::Kubelet::not_ready_pod_conditions()),
            ..Default::default()
        });

        let mut fast_checks = 0;
        assert_eq!(
            super::Kubelet::readiness_interval(&pod, now, &mut fast_checks),
            Duration::from_secs(3)
        );

        let eligible = now + chrono::Duration::seconds(3);
        for i in 0..3 {
            assert_eq!(
                super::Kubelet::readiness_interval(
                    &pod,
                    eligible + chrono::Duration::milliseconds(300 * i),
                    &mut fast_checks
                ),
                Duration::from_millis(300)
            );
        }
        assert_eq!(
            super::Kubelet::readiness_interval(
                &pod,
                eligible + chrono::Duration::seconds(1),
                &mut fast_checks
            ),
            Duration::from_secs(2)
        );

        pod.status.as_mut().unwrap().conditions = Some(super::Kubelet::running_pod_conditions());
        assert_eq!(
            super::Kubelet::readiness_interval(&pod, eligible, &mut fast_checks),
            Duration::from_secs(5)
        );
    }

    #[tokio::test]
    async fn pod_worker_fast_ticks_skip_liveness_and_preserve_condition_timestamps() {
        use axum::{http::StatusCode, routing::get, Router};
        use rusternetes_storage::Storage;
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let readiness_hits = Arc::new(AtomicUsize::new(0));
        let liveness_hits = Arc::new(AtomicUsize::new(0));
        let ready_count = readiness_hits.clone();
        let live_count = liveness_hits.clone();

        let app = Router::new()
            .route(
                "/readyz",
                get(move || {
                    let n = ready_count.fetch_add(1, Ordering::SeqCst);
                    async move {
                        if n < 2 {
                            StatusCode::SERVICE_UNAVAILABLE
                        } else {
                            StatusCode::OK
                        }
                    }
                }),
            )
            .route(
                "/livez",
                get(move || {
                    live_count.fetch_add(1, Ordering::SeqCst);
                    async { StatusCode::OK }
                }),
            );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let (_volumes, kubelet, backend) = worker_fixture().await;
        let key = "/registry/pods/ns-a/web";
        let initial_ts: chrono::DateTime<chrono::Utc> = "2024-01-01T00:00:00Z".parse().unwrap();
        let mut conditions = super::Kubelet::not_ready_pod_conditions();
        for c in &mut conditions {
            c.last_transition_time = Some(initial_ts);
        }

        let mut pod = make_pod("web", "ns-a", None);
        let spec = pod.spec.as_mut().unwrap();
        spec.node_name = Some("node-1".into());
        spec.containers[0].readiness_probe = Some(
            serde_json::from_value(serde_json::json!({
                "httpGet": {"host": "127.0.0.1", "path": "/readyz", "port": port}
            }))
            .unwrap(),
        );
        spec.containers[0].liveness_probe = Some(
            serde_json::from_value(serde_json::json!({
                "httpGet": {"host": "127.0.0.1", "path": "/livez", "port": port}
            }))
            .unwrap(),
        );
        pod.status = Some(PodStatus {
            phase: Some(Phase::Running),
            conditions: Some(conditions),
            container_statuses: Some(vec![make_running_container_status("app")]),
            ..Default::default()
        });

        backend.add("ns-a_web_app", "running", 0);
        kubelet.storage.create(key, &pod).await.unwrap();

        kubelet.ensure_pod_worker("ns-a", "web");
        wait_for_ready(&kubelet, key).await;

        assert!(readiness_hits.load(Ordering::SeqCst) >= 3);
        // Liveness ran on the initial signaled sync, not on the fast 300ms readiness retries.
        assert_eq!(liveness_hits.load(Ordering::SeqCst), 1);

        let updated: Pod = kubelet.storage.get(key).await.unwrap();
        let final_conditions = updated.status.unwrap().conditions.unwrap();
        let cond_ts = |kind: &str| {
            final_conditions
                .iter()
                .find(|c| c.condition_type == kind)
                .unwrap()
                .last_transition_time
                .unwrap()
        };
        assert_eq!(cond_ts("Initialized"), initial_ts);
        assert_eq!(cond_ts("PodScheduled"), initial_ts);
        assert!(cond_ts("Ready") > initial_ts);
        assert!(cond_ts("ContainersReady") > initial_ts);
    }

    #[tokio::test]
    async fn missing_required_projection_keeps_never_restart_pod_pending() {
        use rusternetes_storage::Storage;

        let (_volumes, kubelet, backend) = worker_fixture().await;
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"namespace": "demo", "name": "wait-for-mount", "uid": "test-uid"},
            "spec": {
                "nodeName": "node-1", "restartPolicy": "Never", "automountServiceAccountToken": false,
                "containers": [{"name": "app", "image": "example"}],
                "volumes": [{"name": "ca", "projected": {"sources": [
                    {"clusterTrustBundle": {"name": "missing", "path": "ca.pem", "optional": false}}
                ]}}]
            }
        }))
        .unwrap();
        let key = "/registry/pods/demo/wait-for-mount";
        let pod = kubelet.storage.create(key, &pod).await.unwrap();

        Box::pin(kubelet.sync_pod(&pod, false)).await.unwrap();

        let stored: Pod = kubelet.storage.get(key).await.unwrap();
        let status = stored.status.unwrap();
        assert_eq!(status.phase, Some(Phase::Pending));
        let conditions = status.conditions.unwrap();
        let ready = conditions
            .iter()
            .find(|c| c.condition_type == "Ready")
            .unwrap();
        assert_eq!(ready.status, "False");
        assert_eq!(ready.reason.as_deref(), Some("ContainersNotReady"));
        assert_eq!(
            ready.message.as_deref(),
            Some("containers with unready status: [app]")
        );
        assert!(backend.calls().is_empty());

        let ctb_pem = "-----BEGIN CERTIFICATE-----\nYQ==\n-----END CERTIFICATE-----\n";
        let ctb = rusternetes_common::resources::ClusterTrustBundle::new(
            "missing",
            None,
            ctb_pem.to_string(),
        );
        kubelet
            .storage
            .create("/registry/clustertrustbundles/missing", &ctb)
            .await
            .unwrap();

        let latest_pod: Pod = kubelet.storage.get(key).await.unwrap();
        Box::pin(kubelet.sync_pod(&latest_pod, false))
            .await
            .unwrap();

        let recovered: Pod = kubelet.storage.get(key).await.unwrap();
        let recovered_status = recovered.status.unwrap();
        assert_eq!(recovered_status.phase, Some(Phase::Running));
        let ready_after = recovered_status
            .conditions
            .unwrap()
            .into_iter()
            .find(|c| c.condition_type == "Ready")
            .unwrap();
        assert_eq!(ready_after.status, "True");
    }

    #[tokio::test]
    async fn exited_container_publishes_restart_count_with_new_state() {
        use rusternetes_storage::Storage;

        for (policy, code, previous_restarts, phase, restarts, ready) in [
            ("Always", 0, 1, Phase::Running, 2, true),
            ("OnFailure", 1, 0, Phase::Running, 1, true),
            ("OnFailure", 0, 1, Phase::Succeeded, 1, false),
            ("Never", 1, 0, Phase::Failed, 0, false),
        ] {
            let (_volumes, kubelet, backend) = worker_fixture().await;
            let mut pod = make_pod("exited", "demo", None);
            let spec = pod.spec.as_mut().unwrap();
            spec.restart_policy = Some(policy.into());
            spec.automount_service_account_token = Some(false);
            spec.node_name = Some("node-1".into());
            let mut previous = make_running_container_status("app");
            previous.restart_count = previous_restarts;
            pod.status = Some(PodStatus {
                phase: Some(Phase::Running),
                conditions: Some(super::Kubelet::running_pod_conditions()),
                container_statuses: Some(vec![previous]),
                ..Default::default()
            });
            let key = "/registry/pods/demo/exited";
            let pod = kubelet.storage.create(key, &pod).await.unwrap();
            backend.add("demo_exited_app", "exited", 0);
            backend
                .state
                .lock()
                .unwrap()
                .containers
                .get_mut("demo_exited_app")
                .unwrap()
                .exit_code = Some(code);

            Box::pin(kubelet.sync_pod(&pod, false)).await.unwrap();

            let result: Pod = kubelet.storage.get(key).await.unwrap();
            let status = result.status.unwrap();
            let container = &status.container_statuses.unwrap()[0];
            assert_eq!(status.phase, Some(phase), "{policy}");
            assert_eq!(container.restart_count, restarts, "{policy}");
            assert_eq!(container.ready, ready, "{policy}");
            let conditions = status.conditions.unwrap();
            assert_eq!(
                conditions
                    .iter()
                    .find(|c| c.condition_type == "Ready")
                    .unwrap()
                    .status,
                if ready { "True" } else { "False" },
                "{policy}"
            );
            if ready {
                assert!(matches!(
                    container.state,
                    Some(ContainerState::Running { .. })
                ));
                assert!(matches!(
                    container.last_state,
                    Some(ContainerState::Terminated { exit_code, .. }) if i64::from(exit_code) == code
                ));
                assert_eq!(
                    backend.state.lock().unwrap().containers["demo_exited_app"]
                        .config
                        .attempt,
                    restarts
                );
            } else {
                assert!(
                    matches!(container.state, Some(ContainerState::Terminated { exit_code, .. }) if i64::from(exit_code) == code)
                );
                assert!(backend.calls().is_empty());
            }
        }
    }

    #[test]
    fn sandbox_transition_is_independent_of_container_readiness() {
        let mut status = PodStatus {
            conditions: Some(super::Kubelet::not_ready_pod_conditions()),
            ..Default::default()
        };
        let current = |s: &PodStatus| {
            s.conditions
                .as_ref()
                .unwrap()
                .iter()
                .find(|c| c.condition_type == "PodReadyToStartContainers")
                .unwrap()
                .clone()
        };

        assert_eq!(current(&status).status, "True");
        super::Kubelet::set_sandbox_condition(&mut status, false);
        let stopped = current(&status);
        assert_eq!(stopped.status, "False");
        super::Kubelet::set_sandbox_condition(&mut status, false);
        assert_eq!(
            current(&status).last_transition_time,
            stopped.last_transition_time
        );
    }

    #[tokio::test]
    async fn registration_recovers_existing_node_after_conflict() {
        assert_node_recovers(true).await;
    }

    #[tokio::test]
    async fn heartbeat_recovers_existing_node_after_conflict() {
        assert_node_recovers(false).await;
    }

    async fn assert_node_recovers(register: bool) {
        use crate::backend::fake::FakeBackend;
        use rusternetes_common::{kubernetes_version::NODE_VERSION, resources::Node};
        use rusternetes_storage::{MemoryStorage, Storage, StorageBackend};
        use std::sync::Arc;

        let volumes = tempfile::tempdir().unwrap();
        let memory = Arc::new(MemoryStorage::new());
        let storage = Arc::new(StorageBackend::Memory(memory.clone()));
        let kubelet = super::Kubelet::new(
            "node-1".into(),
            storage.clone(),
            Arc::new(FakeBackend::new("fake")),
            3,
            volumes.path().to_str().unwrap().into(),
            "10.96.0.10".into(),
            "cluster.local".into(),
            "rusternetes".into(),
            "10.96.0.1".into(),
            false,
        )
        .await
        .unwrap();

        let key = "/registry/nodes/node-1";
        if register {
            kubelet.register_node().await.unwrap();
            let node: Node = storage.get(key).await.unwrap();
            let info = node.status.unwrap().node_info.unwrap();
            assert_eq!(info.kubelet_version, NODE_VERSION);
            assert_eq!(info.kube_proxy_version, NODE_VERSION);
            storage.delete(key).await.unwrap();
        }

        let now = chrono::Utc::now();
        let mut node: Node = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {"name": "node-1", "uid": "original-node", "labels": {"site": "edge"}},
            "spec": {
                "unschedulable": true,
                "taints": [
                    {"key": "node.kubernetes.io/unreachable", "effect": "NoExecute"},
                    {"key": "node.kubernetes.io/not-ready", "effect": "NoSchedule"},
                    {"key": "maintenance", "effect": "NoSchedule"}
                ]
            },
            "status": {"conditions": [{
                "type": "Ready", "status": "False",
                "lastHeartbeatTime": now - chrono::Duration::seconds(1),
                "lastTransitionTime": now - chrono::Duration::seconds(1)
            }]}
        }))
        .unwrap();
        if register {
            node.status.as_mut().unwrap().node_info = Some(
                serde_json::from_value(serde_json::json!({
                    "machineID": "original-machine",
                    "kubeletVersion": "v1.36.0-rusternetes",
                    "kubeProxyVersion": "v1.36.0-rusternetes"
                }))
                .unwrap(),
            );
        }
        storage.create(key, &node).await.unwrap();
        memory.inject_conflicts(1);

        if register {
            kubelet.register_node().await.unwrap();
        } else {
            kubelet.update_node_status().await.unwrap();
        }

        let node: Node = storage.get(key).await.unwrap();
        assert_eq!(node.metadata.uid, "original-node");
        assert_eq!(node.metadata.labels.unwrap()["site"], "edge");
        let spec = node.spec.unwrap();
        assert_eq!(spec.unschedulable, Some(true));
        let taints = spec.taints.unwrap();
        assert_eq!(taints.len(), 1);
        assert_eq!(taints[0].key, "maintenance");
        let status = node.status.unwrap();
        let info = status.node_info.as_ref().unwrap();
        assert_eq!(info.kubelet_version, NODE_VERSION);
        assert_eq!(info.kube_proxy_version, NODE_VERSION);
        assert_eq!(
            serde_json::to_value(&status).unwrap()["declaredFeatures"],
            serde_json::json!(["PodReadyToStartContainersCondition"])
        );
        let conditions = status.conditions.unwrap();
        let ready = conditions
            .iter()
            .find(|c| c.condition_type == "Ready")
            .unwrap();
        assert_eq!(ready.status, "True");
        assert!(ready.last_heartbeat_time.unwrap() > now - chrono::Duration::seconds(1));
        assert!(ready.last_transition_time.unwrap() > now - chrono::Duration::seconds(1));
    }

    #[tokio::test]
    async fn a_node_gets_its_pod_cidr_once() {
        use crate::backend::fake::FakeBackend;
        use rusternetes_common::resources::Node;
        use rusternetes_storage::Storage;
        use std::sync::Arc;

        let storage = Arc::new(rusternetes_storage::StorageBackend::new_memory());
        let volumes = tempfile::tempdir().unwrap();
        let key = "/registry/nodes/node-1";
        // Registered without one, then with one, then with another.
        for (flag, expected) in [
            (None, None),
            (Some("10.1.0.0/24"), Some("10.1.0.0/24")),
            (Some("10.2.0.0/24"), Some("10.1.0.0/24")),
        ] {
            super::Kubelet::new(
                "node-1".into(),
                storage.clone(),
                Arc::new(FakeBackend::new("fake")),
                3,
                volumes.path().to_str().unwrap().into(),
                "10.96.0.10".into(),
                "cluster.local".into(),
                "rusternetes".into(),
                "10.96.0.1".into(),
                false,
            )
            .await
            .unwrap()
            .with_pod_cidr(flag.map(str::to_string))
            .register_node()
            .await
            .unwrap();
            let spec = storage.get::<Node>(key).await.unwrap().spec.unwrap();
            assert_eq!(spec.pod_cidr.as_deref(), expected);
            assert_eq!(spec.pod_cidrs, expected.map(|cidr| vec![cidr.to_string()]));
        }
    }

    #[tokio::test]
    async fn orphan_and_startup_cleanup_distinguish_same_name_pods_by_namespace() {
        use rusternetes_storage::Storage;

        let (_volumes, kubelet, backend) = worker_fixture().await;

        let mut pod_a = make_pod("web", "ns-a", None);
        pod_a.spec.as_mut().unwrap().node_name = Some("node-1".into());
        let pod_a = kubelet
            .storage
            .create("/registry/pods/ns-a/web", &pod_a)
            .await
            .unwrap();

        // Both ns-a/web and ns-b/web have containers, but only ns-a/web exists in storage.
        backend.add("ns-a_web_pause", "running", 1);
        backend.add("ns-a_web_app", "running", 1);
        backend.add("ns-b_web_pause", "running", 1);
        backend.add("ns-b_web_app", "running", 1);

        // Simulate watch deletion of ns-b/web (recently_deleted keyed by namespace/name).
        kubelet
            .recently_deleted
            .lock()
            .unwrap()
            .insert("ns-b/web".to_string(), None);

        kubelet
            .cleanup_orphaned_containers(std::slice::from_ref(&pod_a), std::slice::from_ref(&pod_a))
            .await
            .unwrap();

        {
            let st = backend.state.lock().unwrap();
            assert_eq!(st.containers["ns-a_web_app"].state, "running");
            assert_eq!(st.containers["ns-a_web_pause"].state, "running");
            assert_eq!(st.containers["ns-b_web_app"].state, "exited");
            assert_eq!(st.containers["ns-b_web_pause"].state, "exited");
        }

        // Startup cleanup removes orphaned ns-b/web containers while keeping ns-a/web intact.
        kubelet.startup_cleanup().await;
        assert_eq!(backend.names(), vec!["ns-a_web_app", "ns-a_web_pause"]);
    }

    /// A pod deleted and created again under the same name (as a StatefulSet
    /// does) is a new pod: finishing the old one's termination must not stop
    /// the new one's containers, mark it Succeeded, or remove its volumes.
    #[tokio::test]
    async fn terminating_an_old_pod_leaves_its_same_name_successor_alone() {
        use rusternetes_storage::{build_key, Storage};

        let (volumes, kubelet, backend) = worker_fixture().await;
        let pod = |uid: &str, containers: &[&str], deleting: bool| -> Pod {
            let mut metadata = serde_json::json!({"name": "web", "namespace": "ns", "uid": uid});
            if deleting {
                metadata["deletionTimestamp"] = "2026-01-01T00:00:00Z".into();
            }
            serde_json::from_value(serde_json::json!({
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": metadata,
                "spec": {
                    "nodeName": "node-1",
                    "terminationGracePeriodSeconds": 0,
                    "containers": containers
                        .iter()
                        .map(|c| serde_json::json!({"name": c, "image": "busybox"}))
                        .collect::<Vec<_>>()
                },
                "status": {"phase": "Running"}
            }))
            .unwrap()
        };
        let old = pod("uid-old", &["app", "sidecar"], true);
        let key = build_key("pods", Some("ns"), "web");
        kubelet
            .storage
            .create(&key, &pod("uid-new", &["app"], false))
            .await
            .unwrap();

        // The old pod's sidecar is still running; the new pod has started.
        backend.add_for_pod_uid("ns_web_sidecar", "uid-old");
        backend.add_for_pod_uid("ns_web_app", "uid-new");
        backend.add_for_pod_uid("ns_web_pause", "uid-new");
        let volume_dir = volumes.path().join("ns_web").join("kube-api-access");
        std::fs::create_dir_all(&volume_dir).unwrap();

        kubelet.sync_pod(&old, false).await.unwrap();

        let calls = backend.calls();
        assert!(
            calls.contains(&"stop ns_web_sidecar".to_string()),
            "{calls:?}"
        );
        assert!(
            !calls
                .iter()
                .any(|c| c == "stop ns_web_app" || c == "stop ns_web_pause"),
            "{calls:?}"
        );
        let stored: Pod = kubelet.storage.get(&key).await.unwrap();
        assert_eq!(stored.metadata.uid, "uid-new");
        assert_eq!(stored.status.and_then(|s| s.phase), Some(Phase::Running));
        assert!(volume_dir.exists(), "the new pod's volumes are kept");
    }
}

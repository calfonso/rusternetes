use anyhow::Result;
use chrono::{Duration, Utc};
use futures::StreamExt;
use rusternetes_common::resources::{Node, NodeCondition, NodeStatus, Pod, PodStatus};
use rusternetes_common::types::Phase;
use rusternetes_storage::{build_key, build_prefix, extract_key, Storage, WorkQueue};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, error, info, warn};

/// NodeController monitors node health and manages node lifecycle.
///
/// Responsibilities:
/// 1. Monitor node heartbeats (via status updates)
/// 2. Mark nodes as NotReady when heartbeats are missed
/// 3. Mark the pods of a NotReady node as not ready
/// 4. Evict pods from failed nodes
/// 5. Manage node taints based on conditions
/// 6. Update node status
const NODE_MONITOR_GRACE_PERIOD_SECONDS: i64 = 40;
const POD_EVICTION_TIMEOUT_SECONDS: i64 = 300; // 5 minutes
const NODE_STARTUP_GRACE_PERIOD_SECS: u64 = 60;

pub struct NodeController<S: Storage> {
    storage: Arc<S>,
    first_seen: Arc<std::sync::Mutex<HashMap<String, std::time::Instant>>>,
}

impl<S: Storage + 'static> NodeController<S> {
    pub fn new(storage: Arc<S>) -> Self {
        Self {
            storage,
            first_seen: Arc::new(std::sync::Mutex::new(HashMap::new())),
        }
    }

    /// Test helper: mark `node_name` as first seen long enough ago that the
    /// startup grace period is over. Reconcile_node skips condition updates
    /// within the K8s-standard 60s startup grace; this lets tests observe the
    /// Ready-flip behavior deterministically without sleeping.
    #[doc(hidden)]
    #[allow(dead_code)]
    pub fn seed_first_seen_for_test(&self, node_name: &str) {
        let past = std::time::Instant::now()
            .checked_sub(std::time::Duration::from_secs(
                NODE_STARTUP_GRACE_PERIOD_SECS * 2,
            ))
            .unwrap_or_else(std::time::Instant::now);
        self.first_seen
            .lock()
            .unwrap()
            .insert(node_name.to_string(), past);
    }

    /// Watch-based run loop. Performs an initial full reconciliation, then watches
    /// for node changes. Falls back to periodic resync every 30s.
    pub async fn run(self: Arc<Self>) -> Result<()> {
        let queue = WorkQueue::new();

        let worker_queue = queue.clone();
        let worker_self = Arc::clone(&self);
        tokio::spawn(async move {
            worker_self.worker(worker_queue).await;
        });

        loop {
            self.enqueue_all(&queue).await;

            let prefix = build_prefix("nodes", None);
            let watch_result = self.storage.watch(&prefix).await;
            let mut watch = match watch_result {
                Ok(w) => w,
                Err(e) => {
                    tracing::error!("Failed to establish watch: {}, retrying", e);
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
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
                    _ = resync.tick() => {
                        self.enqueue_all(&queue).await;
                    }
                }
            }
        }
    }

    /// Main reconciliation loop - monitors all nodes
    async fn worker(&self, queue: WorkQueue) {
        while let Some(key) = queue.get().await {
            let name = key.strip_prefix("nodes/").unwrap_or(&key);
            let storage_key = build_key("nodes", None, name);
            match self.storage.get::<Node>(&storage_key).await {
                Ok(resource) => match self.reconcile_node(&resource).await {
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

    async fn enqueue_all(&self, queue: &WorkQueue) {
        match self.storage.list::<Node>("/registry/nodes/").await {
            Ok(items) => {
                for item in &items {
                    let key = format!("nodes/{}", item.metadata.name);
                    queue.add(key).await;
                }
            }
            Err(e) => {
                error!("Failed to list nodes for enqueue: {}", e);
            }
        }
    }

    #[allow(dead_code)]
    pub async fn reconcile_all(&self) -> Result<()> {
        debug!("Starting node reconciliation");

        // List all nodes
        let nodes: Vec<Node> = self.storage.list("/registry/nodes/").await?;

        for node in nodes {
            if let Err(e) = self.reconcile_node(&node).await {
                error!("Failed to reconcile node {}: {}", &node.metadata.name, e);
            }
        }

        Ok(())
    }

    /// Reconcile a single node
    async fn reconcile_node(&self, node: &Node) -> Result<()> {
        let node_name = &node.metadata.name;

        // Don't change node conditions during startup grace period (K8s: nodeStartupGracePeriod = 60s)
        let first_seen_time = {
            let mut first_seen = self.first_seen.lock().unwrap();
            *first_seen
                .entry(node_name.clone())
                .or_insert_with(std::time::Instant::now)
        };
        if first_seen_time.elapsed()
            < std::time::Duration::from_secs(NODE_STARTUP_GRACE_PERIOD_SECS)
        {
            // Node is still in startup grace period — don't modify its conditions
            return Ok(());
        }

        // Check if node is ready based on heartbeat AND Lease
        let is_ready = self.is_node_ready_async(node).await;

        // Get current ready condition
        let current_ready_condition = node
            .status
            .as_ref()
            .and_then(|s| s.conditions.as_ref())
            .and_then(|conditions| conditions.iter().find(|c| c.condition_type == "Ready"));

        let needs_update = match current_ready_condition {
            Some(condition) => {
                let current_is_ready = condition.status == "True";
                current_is_ready != is_ready
            }
            None => true, // No ready condition exists, need to create one
        };

        if needs_update {
            info!("Node {} ready status changed to: {}", node_name, is_ready);
            self.update_node_status(node, is_ready).await?;
        }

        // Manage not-ready/unreachable taints (K8s node lifecycle controller pattern).
        // Always check taints regardless of needs_update — the taint may have been
        // set during initial registration and never removed.
        if !is_ready {
            self.add_not_ready_taint(node).await?;
        } else {
            // Node is Ready — ensure not-ready taint is removed
            self.remove_not_ready_taint(node).await?;
        }

        // The kubelet can no longer say that its pods are not ready, so it is done here.
        // An error must not hold up the eviction below; it is returned afterwards, for a retry.
        let marked = if is_ready {
            Ok(())
        } else {
            self.mark_pods_not_ready(node_name).await
        };

        // Evict pods from nodes that have been NotReady for too long
        if !is_ready && self.should_evict_pods(node) {
            info!("Evicting pods from NotReady node {}", node_name);
            self.evict_pods_from_node(node_name).await?;
        }

        marked
    }

    /// Check if a node is ready based on its last heartbeat
    /// Check if a node is ready by examining BOTH:
    /// 1. The node's Ready condition heartbeat time
    /// 2. The node's Lease renewTime in kube-node-lease namespace
    ///
    /// K8s uses Lease-based heartbeats since v1.14. The Lease is updated
    /// by a separate kubelet task that doesn't conflict with node status
    /// updates. The node controller checks the Lease first (more reliable),
    /// then falls back to the node condition heartbeat.
    ///
    /// K8s ref: pkg/controller/nodelifecycle/node_lifecycle_controller.go
    fn is_node_ready(&self, node: &Node) -> bool {
        let status = match &node.status {
            Some(s) => s,
            None => return false,
        };

        // Get the Ready condition
        let ready_condition = match &status.conditions {
            Some(conditions) => conditions.iter().find(|c| c.condition_type == "Ready"),
            None => return false,
        };

        let ready_condition = match ready_condition {
            Some(c) => c,
            None => return false,
        };

        // If condition says NotReady, check if Lease says otherwise
        // (Lease is more reliable — no CAS conflicts)
        if ready_condition.status != "True" {
            return false;
        }

        // Check last heartbeat time from node condition
        if let Some(last_heartbeat) = &ready_condition.last_heartbeat_time {
            let now = Utc::now();
            let elapsed = now.signed_duration_since(*last_heartbeat);

            if elapsed < Duration::seconds(NODE_MONITOR_GRACE_PERIOD_SECONDS) {
                return true; // Node condition heartbeat is fresh
            }
        }

        // Node condition heartbeat is stale — check Lease as fallback.
        // The Lease is updated by a separate kubelet task that doesn't
        // compete with node status updates.
        self.is_node_lease_fresh(&node.metadata.name)
    }

    /// Async version that checks BOTH node condition AND Lease.
    async fn is_node_ready_async(&self, node: &Node) -> bool {
        // First check node condition heartbeat (fast, no storage read)
        if self.is_node_ready(node) {
            return true;
        }

        // Node condition heartbeat stale — check Lease (reliable, separate object)
        let lease_key = format!("/registry/leases/kube-node-lease/{}", node.metadata.name);
        if let Ok(lease) = self
            .storage
            .get::<rusternetes_common::resources::Lease>(&lease_key)
            .await
        {
            if let Some(ref spec) = lease.spec {
                if let Some(renew_time) = spec.renew_time {
                    let now = Utc::now();
                    let elapsed = now.signed_duration_since(renew_time);
                    if elapsed < Duration::seconds(NODE_MONITOR_GRACE_PERIOD_SECONDS) {
                        debug!(
                            "Node {} lease is fresh (renewed {}s ago)",
                            node.metadata.name,
                            elapsed.num_seconds()
                        );
                        return true;
                    }
                }
            }
        }

        false
    }

    /// Check if the node's Lease in kube-node-lease namespace has a
    /// recent renewTime. Returns true if the Lease exists and was
    /// renewed within the grace period.
    fn is_node_lease_fresh(&self, _node_name: &str) -> bool {
        // Sync stub — async version in is_node_ready_async
        false
    }

    /// Check if pods should be evicted from a node
    fn should_evict_pods(&self, node: &Node) -> bool {
        let status = match &node.status {
            Some(s) => s,
            None => return false,
        };

        let ready_condition = match &status.conditions {
            Some(conditions) => conditions.iter().find(|c| c.condition_type == "Ready"),
            None => return false,
        };

        let ready_condition = match ready_condition {
            Some(c) => c,
            None => return false,
        };

        // Only evict if node has been NotReady for a while
        if ready_condition.status == "True" {
            return false;
        }

        // Check when the node became NotReady
        if let Some(transition_time) = &ready_condition.last_transition_time {
            let now = Utc::now();
            let elapsed = now.signed_duration_since(*transition_time);

            // Evict pods after timeout
            return elapsed > Duration::seconds(POD_EVICTION_TIMEOUT_SECONDS);
        }

        false
    }

    /// Update node status
    async fn update_node_status(&self, node: &Node, is_ready: bool) -> Result<()> {
        let node_name = &node.metadata.name;
        let node_key = build_key("nodes", None, node_name);

        // Use the resource version from the readiness check. A heartbeat that
        // arrived since that check must win over this now-stale decision.
        let mut updated_node = node.clone();

        // Initialize status if needed
        if updated_node.status.is_none() {
            updated_node.status = Some(NodeStatus {
                conditions: None,
                addresses: None,
                capacity: None,
                allocatable: None,
                node_info: None,
                images: None,
                volumes_in_use: None,
                volumes_attached: None,
                daemon_endpoints: None,
                config: None,
                features: None,
                declared_features: None,
                runtime_handlers: None,
            });
        }

        let status = updated_node.status.as_mut().unwrap();

        // Initialize conditions if needed
        if status.conditions.is_none() {
            status.conditions = Some(Vec::new());
        }

        let conditions = status.conditions.as_mut().unwrap();

        // Update or create Ready condition
        let now = Utc::now();
        let ready_status = if is_ready { "True" } else { "False" };
        let reason = if is_ready {
            "KubeletReady"
        } else {
            "KubeletNotReady"
        };
        let message = if is_ready {
            "kubelet is posting ready status"
        } else {
            "kubelet stopped posting node status"
        };

        if let Some(ready_condition) = conditions.iter_mut().find(|c| c.condition_type == "Ready") {
            // Update existing condition
            if ready_condition.status != ready_status {
                ready_condition.last_transition_time = Some(now);
            }
            ready_condition.status = ready_status.to_string();
            ready_condition.reason = Some(reason.to_string());
            ready_condition.message = Some(message.to_string());
            ready_condition.last_heartbeat_time = Some(now);
        } else {
            // Create new Ready condition
            conditions.push(NodeCondition {
                condition_type: "Ready".to_string(),
                status: ready_status.to_string(),
                last_heartbeat_time: Some(now),
                last_transition_time: Some(now),
                reason: Some(reason.to_string()),
                message: Some(message.to_string()),
            });
        }

        // Update the node in storage
        self.storage.update(&node_key, &updated_node).await?;

        info!("Updated node {} status to ready={}", node_name, is_ready);
        Ok(())
    }

    /// Add not-ready and unreachable taints to a NotReady node.
    /// K8s node lifecycle controller adds these taints so that:
    /// 1. New pods aren't scheduled on NotReady nodes (NoSchedule)
    /// 2. The conformance framework can distinguish real vs fake/dead nodes
    async fn add_not_ready_taint(&self, node: &Node) -> Result<()> {
        let node_name = &node.metadata.name;
        let key = build_key("nodes", None, node_name);
        let mut updated_node: Node = self.storage.get(&key).await?;
        if self.is_node_ready(&updated_node) {
            return Ok(());
        }

        let not_ready_taint = rusternetes_common::resources::node::Taint {
            key: "node.kubernetes.io/not-ready".to_string(),
            value: Some("".to_string()),
            effect: "NoSchedule".to_string(),
            time_added: None,
        };

        let spec = updated_node
            .spec
            .get_or_insert(rusternetes_common::resources::NodeSpec {
                pod_cidr: None,
                pod_cidrs: None,
                provider_id: None,
                unschedulable: None,
                taints: None,
            });
        let taints = spec.taints.get_or_insert_with(Vec::new);
        if !taints.iter().any(|t| t.key == not_ready_taint.key) {
            taints.push(not_ready_taint);
            self.storage.update(&key, &updated_node).await?;
            debug!("Added not-ready taint to node {}", node_name);
        }
        Ok(())
    }

    /// Remove not-ready taint from a node that became Ready.
    async fn remove_not_ready_taint(&self, node: &Node) -> Result<()> {
        let node_name = &node.metadata.name;
        let key = build_key("nodes", None, node_name);
        let mut updated_node: Node = self.storage.get(&key).await?;

        if let Some(ref mut spec) = updated_node.spec {
            if let Some(ref mut taints) = spec.taints {
                let before = taints.len();
                taints.retain(|t| t.key != "node.kubernetes.io/not-ready");
                if taints.len() < before {
                    if taints.is_empty() {
                        spec.taints = None;
                    }
                    self.storage.update(&key, &updated_node).await?;
                    debug!("Removed not-ready taint from node {}", node_name);
                }
            }
        }
        Ok(())
    }

    /// The pods that are bound to a node, in all namespaces
    async fn pods_on_node(&self, node_name: &str) -> Result<Vec<Pod>> {
        let mut pods: Vec<Pod> = self.storage.list("/registry/pods/").await?;
        pods.retain(|pod| {
            pod.spec.as_ref().and_then(|s| s.node_name.as_deref()) == Some(node_name)
        });
        Ok(pods)
    }

    /// Set the Ready condition of every pod on a NotReady node to False, so that Services stop
    /// sending traffic to them. The kubelet sets it back to True when the node returns.
    ///
    /// K8s ref: pkg/controller/util/node/controller_utils.go, MarkPodsNotReady
    async fn mark_pods_not_ready(&self, node_name: &str) -> Result<()> {
        let mut failed = 0;
        for mut pod in self.pods_on_node(node_name).await? {
            let Some(ready) = pod
                .status
                .as_mut()
                .and_then(|s| s.conditions.as_mut())
                .and_then(|c| c.iter_mut().find(|c| c.condition_type == "Ready"))
                .filter(|c| c.status == "True")
            else {
                continue;
            };
            ready.status = "False".to_string();
            ready.last_transition_time = Some(Utc::now());

            let namespace = pod.metadata.namespace.as_deref();
            let pod_name = &pod.metadata.name;
            let pod_key = build_key("pods", namespace, pod_name);
            match self.storage.update(&pod_key, &pod).await {
                Ok(_) => info!(
                    "Marked pod {}/{} not ready: node {} is NotReady",
                    namespace.unwrap_or_default(),
                    pod_name,
                    node_name
                ),
                Err(rusternetes_common::Error::NotFound(_)) => {}
                Err(e) => {
                    warn!("Failed to mark pod {} not ready: {}", pod_name, e);
                    failed += 1;
                }
            }
        }
        anyhow::ensure!(
            failed == 0,
            "{failed} pods on node {node_name} are not marked not ready"
        );
        Ok(())
    }

    /// Evict all pods from a failed node
    async fn evict_pods_from_node(&self, node_name: &str) -> Result<()> {
        info!("Evicting pods from node {}", node_name);

        let pods_on_node = self.pods_on_node(node_name).await?;

        info!("Found {} pods on node {}", pods_on_node.len(), node_name);

        // Delete each pod
        for pod in pods_on_node {
            let namespace = pod
                .metadata
                .namespace
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("Pod has no namespace"))?;
            let pod_name = &pod.metadata.name;

            let pod_key = build_key("pods", Some(namespace), pod_name);

            match self.storage.delete(&pod_key).await {
                Ok(_) => {
                    info!(
                        "Evicted pod {}/{} from node {}",
                        namespace, pod_name, node_name
                    );
                }
                Err(rusternetes_common::Error::NotFound(_)) => {
                    // Pod already deleted
                    debug!("Pod {}/{} already deleted", namespace, pod_name);
                }
                Err(e) => {
                    warn!("Failed to evict pod {}/{}: {}", namespace, pod_name, e);
                }
            }
        }

        Ok(())
    }

    /// Mark a pod as failed due to node failure
    #[allow(dead_code)]
    async fn mark_pod_failed(&self, namespace: &str, pod_name: &str, reason: &str) -> Result<()> {
        let pod_key = build_key("pods", Some(namespace), pod_name);

        let mut pod: Pod = match self.storage.get(&pod_key).await {
            Ok(p) => p,
            Err(rusternetes_common::Error::NotFound(_)) => return Ok(()),
            Err(e) => return Err(e.into()),
        };

        // Initialize status if needed
        if pod.status.is_none() {
            pod.status = Some(PodStatus {
                phase: Some(Phase::Pending),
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
            });
        }

        let status = pod.status.as_mut().unwrap();
        status.phase = Some(Phase::Failed);
        status.reason = Some(reason.to_string());
        status.message = Some(format!("Node {} is not ready", reason));

        // Update pod
        self.storage.update(&pod_key, &pod).await?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusternetes_common::types::{ObjectMeta, TypeMeta};
    use rusternetes_storage::memory::MemoryStorage;

    #[tokio::test]
    async fn test_node_controller_creation() {
        let storage = Arc::new(MemoryStorage::new());
        let _controller = NodeController::new(storage);
    }

    #[test]
    fn test_node_ready_check() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = NodeController::new(storage);

        // Node with recent heartbeat
        let node_ready = Node {
            type_meta: TypeMeta {
                kind: "Node".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta {
                name: "test-node".to_string(),
                namespace: None,
                uid: String::new(),
                resource_version: None,
                deletion_grace_period_seconds: None,
                finalizers: None,
                owner_references: None,
                creation_timestamp: None,
                deletion_timestamp: None,
                labels: None,
                annotations: None,
                generate_name: None,
                generation: None,
                managed_fields: None,
            },
            spec: None,
            status: Some(NodeStatus {
                conditions: Some(vec![NodeCondition {
                    condition_type: "Ready".to_string(),
                    status: "True".to_string(),
                    last_heartbeat_time: Some(Utc::now()),
                    last_transition_time: Some(Utc::now()),
                    reason: Some("KubeletReady".to_string()),
                    message: Some("kubelet is ready".to_string()),
                }]),
                addresses: None,
                capacity: None,
                allocatable: None,
                node_info: None,
                images: None,
                volumes_in_use: None,
                volumes_attached: None,
                daemon_endpoints: None,
                config: None,
                features: None,
                declared_features: None,
                runtime_handlers: None,
            }),
        };

        assert!(controller.is_node_ready(&node_ready));

        // Node with old heartbeat
        let old_time = Utc::now() - Duration::seconds(60);
        let node_not_ready = Node {
            status: Some(NodeStatus {
                conditions: Some(vec![NodeCondition {
                    condition_type: "Ready".to_string(),
                    status: "True".to_string(),
                    last_heartbeat_time: Some(old_time),
                    last_transition_time: Some(old_time),
                    reason: Some("KubeletReady".to_string()),
                    message: Some("kubelet is ready".to_string()),
                }]),
                addresses: None,
                capacity: None,
                allocatable: None,
                node_info: None,
                images: None,
                volumes_in_use: None,
                volumes_attached: None,
                daemon_endpoints: None,
                config: None,
                features: None,
                declared_features: None,
                runtime_handlers: None,
            }),
            ..node_ready
        };

        assert!(!controller.is_node_ready(&node_not_ready));
    }
}

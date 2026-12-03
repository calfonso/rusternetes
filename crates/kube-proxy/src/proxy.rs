use anyhow::{Context, Result};
use rusternetes_common::resources::{
    EndpointSlice, Endpoints, Namespace, NetworkPolicy, Pod, Service, ServicePort, ServiceType,
};
use rusternetes_storage::{Storage, StorageBackend};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, error, info};

use crate::iptables::IptablesManager;
use crate::network_policy::compile_network_policy_rules;

type Backends = HashMap<String, Vec<(String, Option<String>, u16)>>;

pub(crate) fn backends_for_port(
    entries: Option<&Vec<(String, Option<String>, u16)>>,
    port: &ServicePort,
) -> Vec<(String, u16)> {
    let name = port.name.as_deref().unwrap_or_default();

    entries
        .into_iter()
        .flatten()
        .filter(|(_, endpoint_name, number)| {
            endpoint_name.as_deref().unwrap_or_default() == name && *number > 0
        })
        .map(|(ip, _, number)| (ip.clone(), *number))
        .collect()
}

fn service_backends(slices: &[EndpointSlice], endpoints: &[Endpoints]) -> Backends {
    let mut backends = Backends::new();

    for slice in slices.iter().filter(|slice| slice.address_type == "IPv4") {
        let Some(service) = slice
            .metadata
            .labels
            .as_ref()
            .and_then(|labels| labels.get("kubernetes.io/service-name"))
        else {
            continue;
        };

        let namespace = slice.metadata.namespace.as_deref().unwrap_or("default");
        let key = format!("{namespace}/{service}");
        let entries = backends.entry(key).or_default();

        for endpoint in &slice.endpoints {
            if endpoint
                .conditions
                .as_ref()
                .is_some_and(|conditions| conditions.ready == Some(false))
            {
                continue;
            }

            for port in &slice.ports {
                let Some(number) = port
                    .port
                    .and_then(|port| u16::try_from(port).ok())
                    .filter(|port| *port > 0)
                else {
                    continue;
                };

                entries.extend(
                    endpoint
                        .addresses
                        .iter()
                        .filter(|ip| ip.parse::<std::net::Ipv4Addr>().is_ok())
                        .map(|ip| (ip.clone(), port.name.clone(), number)),
                );
            }
        }
    }

    // Use legacy Endpoints only for Services that have no EndpointSlices.
    for ep in endpoints {
        let namespace = ep.metadata.namespace.as_deref().unwrap_or("default");
        let key = format!("{namespace}/{}", ep.metadata.name);

        backends.entry(key).or_insert_with(|| {
            ep.subsets
                .iter()
                .flat_map(|subset| {
                    subset
                        .addresses
                        .iter()
                        .flatten()
                        .filter(|address| address.ip.parse::<std::net::Ipv4Addr>().is_ok())
                        .flat_map(|address| {
                            subset
                                .ports
                                .iter()
                                .flatten()
                                .filter(|port| port.port > 0)
                                .map(|port| (address.ip.clone(), port.name.clone(), port.port))
                        })
                })
                .collect()
        });
    }

    for entries in backends.values_mut() {
        entries.sort_unstable();
        entries.dedup();
    }

    backends
}

/// KubeProxy manages service networking and NetworkPolicy filtering through iptables rules
pub struct KubeProxy {
    storage: Arc<StorageBackend>,
    programmer: IptablesSync,
}

/// Programs node networking from a caller-provided set of Kubernetes resources.
pub struct IptablesSync {
    iptables: IptablesManager,
    /// Hash of last synced state to avoid unnecessary flush+rebuild cycles.
    /// K8s uses iptables-restore for atomic updates; we approximate by skipping
    /// sync when state hasn't changed, eliminating the flush gap.
    last_sync_hash: Option<u64>,
    /// Last applied canonical NetworkPolicy filter ruleset for idempotent sync.
    last_netpol_rules: Option<String>,
}

impl KubeProxy {
    pub fn new(storage: Arc<StorageBackend>) -> Result<Self> {
        Ok(Self {
            storage,
            programmer: IptablesSync::new()?,
        })
    }

    /// Sync all services, endpoints, and network policies
    pub async fn sync(&mut self) -> Result<()> {
        info!("Starting kube-proxy sync");

        let services: Vec<Service> = self
            .storage
            .list("/registry/services/")
            .await
            .context("Failed to list services")?;

        let all_endpoints: Vec<Endpoints> = self
            .storage
            .list("/registry/endpoints/")
            .await
            .context("Failed to list endpoints")?;

        let all_endpointslices: Vec<EndpointSlice> = self
            .storage
            .list("/registry/endpointslices/")
            .await
            .unwrap_or_default();

        let all_policies: Vec<NetworkPolicy> = self
            .storage
            .list("/registry/networkpolicies/")
            .await
            .context("Failed to list networkpolicies")?;

        let all_pods: Vec<Pod> = self
            .storage
            .list("/registry/pods/")
            .await
            .context("Failed to list pods")?;

        let all_namespaces: Vec<Namespace> = self
            .storage
            .list("/registry/namespaces/")
            .await
            .context("Failed to list namespaces")?;

        self.programmer
            .sync_with_policies(
                &services,
                &all_endpoints,
                &all_endpointslices,
                &all_policies,
                &all_pods,
                &all_namespaces,
            )
            .await
    }
}

impl IptablesSync {
    pub fn new() -> Result<Self> {
        let iptables = IptablesManager::new();
        iptables.initialize()?;

        Ok(Self {
            iptables,
            last_sync_hash: None,
            last_netpol_rules: None,
        })
    }

    /// Program service NAT rules and clear/keep an empty NetworkPolicy filter ruleset.
    /// Callers that also enforce `NetworkPolicy` objects should call `sync_with_policies`.
    pub async fn sync(
        &mut self,
        services: &[Service],
        all_endpoints: &[Endpoints],
        all_endpointslices: &[EndpointSlice],
    ) -> Result<()> {
        self.sync_with_policies(services, all_endpoints, all_endpointslices, &[], &[], &[])
            .await
    }

    /// Program both service NAT rules and `NetworkPolicy` `filter` table rules from a snapshot.
    pub async fn sync_with_policies(
        &mut self,
        services: &[Service],
        all_endpoints: &[Endpoints],
        all_endpointslices: &[EndpointSlice],
        all_policies: &[NetworkPolicy],
        all_pods: &[Pod],
        all_namespaces: &[Namespace],
    ) -> Result<()> {
        self.sync_services(services, all_endpoints, all_endpointslices)
            .await?;
        self.sync_network_policies(all_policies, all_pods, all_namespaces)
            .await
    }

    /// Sync all services and their endpoints into NAT rules.
    async fn sync_services(
        &mut self,
        services: &[Service],
        all_endpoints: &[Endpoints],
        all_endpointslices: &[EndpointSlice],
    ) -> Result<()> {
        let endpointslice_map = service_backends(all_endpointslices, all_endpoints);

        debug!(
            "Kube-proxy sync: {} services, {} endpoints, {} endpointslices",
            services.len(),
            all_endpoints.len(),
            all_endpointslices.len()
        );

        // Compute an ORDER-INDEPENDENT hash of the current state.
        // Services and endpoints come back from etcd in arbitrary order,
        // so we must use a commutative hash (XOR of per-item hashes) to
        // avoid false "changed" detections that cause unnecessary flush+rebuild.
        // K8s uses atomic iptables-restore; we skip no-op syncs instead.
        use std::hash::{Hash, Hasher};

        let mut current_hash: u64 = 0;
        current_hash ^= services.len() as u64;
        current_hash ^= (all_endpoints.len() as u64).wrapping_mul(31);
        current_hash ^= (all_endpointslices.len() as u64).wrapping_mul(37);

        for svc in services {
            let mut h = std::collections::hash_map::DefaultHasher::new();
            svc.metadata.namespace.hash(&mut h);
            svc.metadata.name.hash(&mut h);
            svc.spec.cluster_ip.hash(&mut h);
            svc.spec.session_affinity.hash(&mut h);
            // Include session affinity timeout in hash so config changes trigger resync
            svc.spec
                .session_affinity_config
                .as_ref()
                .and_then(|c| c.client_ip.as_ref())
                .and_then(|c| c.timeout_seconds)
                .hash(&mut h);

            for port in &svc.spec.ports {
                port.port.hash(&mut h);
                port.name.hash(&mut h);
                port.protocol.hash(&mut h);
                port.node_port.hash(&mut h);
                match &port.target_port {
                    Some(rusternetes_common::resources::IntOrString::Int(value)) => {
                        value.hash(&mut h)
                    }
                    Some(rusternetes_common::resources::IntOrString::String(value)) => {
                        value.hash(&mut h)
                    }
                    None => {}
                }
            }

            // XOR makes it order-independent
            current_hash ^= h.finish();
        }

        for (key, entries) in &endpointslice_map {
            let mut h = std::collections::hash_map::DefaultHasher::new();
            key.hash(&mut h);
            entries.len().hash(&mut h);

            // XOR individual entry hashes for order-independence within entries
            let mut entries_hash: u64 = 0;
            for (ip, name, port) in entries {
                let mut eh = std::collections::hash_map::DefaultHasher::new();
                ip.hash(&mut eh);
                name.hash(&mut eh);
                port.hash(&mut eh);
                entries_hash ^= eh.finish();
            }

            entries_hash.hash(&mut h);
            current_hash ^= h.finish();
        }

        if Some(current_hash) == self.last_sync_hash {
            debug!("Kube-proxy: state unchanged, skipping sync");
            return Ok(());
        }

        // K8s uses iptables-restore to atomically replace all NAT rules.
        // Individual iptables -F + -A creates a gap where no rules exist,
        // causing "connection refused" for any ClusterIP traffic during rebuild.
        // See: pkg/proxy/iptables/proxier.go:1495 — RestoreAll with NoFlushTables
        //
        // Build all rules in memory, then apply atomically.
        info!(
            "Kube-proxy sync: {} services, {} endpoint entries",
            services.len(),
            endpointslice_map.len()
        );
        let nat_rules = self
            .iptables
            .build_nat_rules(services, &endpointslice_map)
            .await;
        info!("Kube-proxy built {} bytes of NAT rules", nat_rules.len());

        // Apply atomically via iptables-restore --noflush
        if let Err(e) = self.iptables.apply_nat_rules_atomic(&nat_rules) {
            error!(
                "Failed atomic iptables-restore, falling back to flush+rebuild: {}",
                e
            );

            // Fallback: flush and rebuild (has gap but better than nothing)
            self.iptables.flush_rules()?;
            let mut failure = None;
            for service in services {
                if let Err(err) = self.sync_service(service, &endpointslice_map).await {
                    error!(
                        "Failed to sync service {:?}/{}: {err}",
                        service.metadata.namespace, service.metadata.name
                    );
                    failure = Some(err);
                }
            }

            if let Some(err) = failure {
                return Err(err);
            }
        }

        self.last_sync_hash = Some(current_hash);
        debug!("Kube-proxy NAT sync completed");
        Ok(())
    }

    /// Compile and atomically apply Kubernetes `NetworkPolicy` `filter` table rules.
    pub async fn sync_network_policies(
        &mut self,
        all_policies: &[NetworkPolicy],
        all_pods: &[Pod],
        all_namespaces: &[Namespace],
    ) -> Result<()> {
        let compiled = compile_network_policy_rules(all_policies, all_pods, all_namespaces);

        if self.last_netpol_rules.as_deref() == Some(compiled.iptables_restore_rules.as_str()) {
            debug!("Kube-proxy: NetworkPolicy rules unchanged, skipping filter sync");
            return Ok(());
        }

        info!(
            "Kube-proxy NetworkPolicy sync: {} policies, {} pods ({} ingress-isolated, {} egress-isolated), {} bytes of filter rules",
            all_policies.len(),
            all_pods.len(),
            compiled.isolated_ingress_pods,
            compiled.isolated_egress_pods,
            compiled.iptables_restore_rules.len(),
        );

        self.iptables.apply_filter_rules_atomic(&compiled)?;
        self.last_netpol_rules = Some(compiled.iptables_restore_rules);
        debug!("Kube-proxy NetworkPolicy sync completed");
        Ok(())
    }

    /// Sync a single service
    async fn sync_service(
        &mut self,
        service: &Service,
        endpointslice_map: &Backends,
    ) -> Result<()> {
        let namespace = service
            .metadata
            .namespace
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Service has no namespace"))?;
        let name = &service.metadata.name;

        debug!("Syncing service {}/{}", namespace, name);

        // Get service type
        let service_type = service
            .spec
            .service_type
            .as_ref()
            .cloned()
            .unwrap_or(ServiceType::ClusterIP);

        // Skip ExternalName services (they don't need iptables rules)
        if service_type == ServiceType::ExternalName {
            debug!("Skipping ExternalName service {}/{}", namespace, name);
            return Ok(());
        }

        // Get ClusterIP (required for ClusterIP/NodePort/LoadBalancer services)
        let cluster_ip = service.spec.cluster_ip.as_ref();
        debug!(
            "Service {}/{} - clusterIP field value: {:?}",
            namespace, name, cluster_ip
        );
        debug!(
            "Service {}/{} - full spec: {:?}",
            namespace, name, service.spec
        );
        let has_valid_cluster_ip = cluster_ip
            .map(|ip| {
                !ip.is_empty() && ip.as_str() != "None" && ip.as_str() != "null" && ip.contains('.')
            })
            .unwrap_or(false);
        if !has_valid_cluster_ip {
            debug!(
                "Service {}/{} has no valid ClusterIP ({:?}), skipping iptables rules",
                namespace, name, cluster_ip
            );
            return Ok(());
        }

        // Use the same backend set as atomic sync, including resolved ports.
        let endpoint_key = format!("{}/{}", namespace, name);
        let endpointslice_entries = endpointslice_map.get(&endpoint_key);

        if endpointslice_entries.is_none_or(|e| e.is_empty()) {
            debug!(
                "Service {}/{} (ClusterIP={}) has no ready endpoints, rules will have 0 backends",
                namespace,
                name,
                cluster_ip.unwrap_or(&String::new())
            );
        }

        // Check session affinity
        let use_session_affinity = service.spec.session_affinity.as_deref() == Some("ClientIP");

        // Get session affinity timeout (default 10800 seconds = 3 hours, per K8s spec)
        let affinity_timeout = service
            .spec
            .session_affinity_config
            .as_ref()
            .and_then(|c| c.client_ip.as_ref())
            .and_then(|c| c.timeout_seconds)
            .unwrap_or(10800);

        // Process each service port
        for service_port in &service.spec.ports {
            let protocol = service_port.protocol.as_deref().unwrap_or("TCP");
            let endpoints_with_port = backends_for_port(endpointslice_entries, service_port);

            // Add ClusterIP rules (for ClusterIP, NodePort, and LoadBalancer)
            if let Some(cluster_ip_str) = cluster_ip {
                self.iptables.add_clusterip_rules(
                    cluster_ip_str,
                    service_port.port,
                    &endpoints_with_port,
                    protocol,
                    use_session_affinity,
                    affinity_timeout,
                )?;
            }

            // Add NodePort rules (for NodePort and LoadBalancer)
            if matches!(
                service_type,
                ServiceType::NodePort | ServiceType::LoadBalancer
            ) {
                if let Some(node_port) = service_port.node_port {
                    self.iptables.add_nodeport_rules(
                        node_port,
                        &endpoints_with_port,
                        protocol,
                        use_session_affinity,
                        affinity_timeout,
                    )?;
                }
            }
        }

        Ok(())
    }
}

impl Drop for KubeProxy {
    fn drop(&mut self) {
        info!("Shutting down kube-proxy");
    }
}

#[cfg(test)]
mod tests {
    use super::{backends_for_port, service_backends, IptablesManager};
    use rusternetes_common::resources::endpointslice::EndpointPort as ESEndpointPort;
    use rusternetes_common::resources::{
        Endpoint, EndpointConditions, EndpointSlice, Endpoints, Service, ServicePort,
    };
    use rusternetes_common::types::ObjectMeta;
    use std::collections::HashMap;

    #[tokio::test]
    async fn test_endpointslice_port_aware_map_building() {
        let mut labels = HashMap::new();
        labels.insert(
            "kubernetes.io/service-name".to_string(),
            "my-svc".to_string(),
        );
        let mut es = EndpointSlice {
            metadata: ObjectMeta {
                name: "my-svc-abc12".to_string(),
                namespace: Some("default".to_string()),
                labels: Some(labels),
                ..ObjectMeta::default()
            },
            address_type: "IPv4".to_string(),
            endpoints: vec![
                Endpoint {
                    addresses: vec!["10.0.0.1".to_string()],
                    conditions: Some(EndpointConditions {
                        ready: Some(true),
                        serving: None,
                        terminating: None,
                    }),
                    hostname: None,
                    target_ref: None,
                    node_name: None,
                    zone: None,
                    hints: None,
                    deprecated_topology: None,
                },
                Endpoint {
                    addresses: vec!["10.0.0.2".to_string()],
                    conditions: None, // no conditions = assumed ready
                    hostname: None,
                    target_ref: None,
                    node_name: None,
                    zone: None,
                    hints: None,
                    deprecated_topology: None,
                },
            ],
            ports: vec![
                ESEndpointPort {
                    name: Some("http".to_string()),
                    port: Some(8080),
                    protocol: Some("TCP".to_string()),
                    app_protocol: None,
                },
                ESEndpointPort {
                    name: Some("https".to_string()),
                    port: Some(8443),
                    protocol: Some("TCP".to_string()),
                    app_protocol: None,
                },
            ],
            ..EndpointSlice::new("my-svc-abc12", "IPv4")
        };

        let mut second = es.clone();
        second.metadata.name = "my-svc-def34".into();
        second.ports.remove(0);
        es.ports.pop();

        let endpointslice_map = service_backends(&[es.clone(), second, es], &[]);
        let entries = endpointslice_map.get("default/my-svc").unwrap();

        // 2 ports * 2 endpoints = 4 tuples
        assert_eq!(entries.len(), 4, "expected 4 (ip, port_name, port) tuples");

        // Verify http port entries
        let http_entries: Vec<_> = entries
            .iter()
            .filter(|(_, name, _)| name.as_deref() == Some("http"))
            .collect();
        assert_eq!(http_entries.len(), 2);
        assert!(http_entries.iter().all(|(_, _, port)| *port == 8080));

        // Verify https port entries
        let https_entries: Vec<_> = entries
            .iter()
            .filter(|(_, name, _)| name.as_deref() == Some("https"))
            .collect();
        assert_eq!(https_entries.len(), 2);
        assert!(https_entries.iter().all(|(_, _, port)| *port == 8443));

        // Verify both IPs are present
        let ips: Vec<&str> = entries.iter().map(|(ip, _, _)| ip.as_str()).collect();
        assert!(ips.contains(&"10.0.0.1"));
        assert!(ips.contains(&"10.0.0.2"));

        let svc: Service = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": { "name": "my-svc", "namespace": "default" },
            "spec": { "clusterIP": "10.96.0.12", "ports": [
                { "name": "http", "port": 80 }, { "name": "https", "port": 81 }
            ] }
        }))
        .unwrap();

        let rules = IptablesManager::for_testing(false)
            .build_nat_rules(&[svc], &endpointslice_map)
            .await;

        assert!(rules
            .lines()
            .filter(|line| line.contains("--dport 80 "))
            .all(|line| line.contains(":8080")));
        assert!(rules
            .lines()
            .filter(|line| line.contains("--dport 81 "))
            .all(|line| line.contains(":8443")));
        assert_eq!(rules.matches("--to-destination").count(), 4);
    }

    #[test]
    fn legacy_endpoints_use_the_subset_port() {
        let endpoint: Endpoints = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Endpoints",
            "metadata": { "name": "manual", "namespace": "default" },
            "subsets": [
                {"addresses": [{"ip": "10.0.0.8"}], "ports": [{"name": "http", "port": 8080}]}
            ]
        }))
        .unwrap();

        let backends = service_backends(&[], &[endpoint]);

        assert_eq!(
            backends["default/manual"],
            [("10.0.0.8".into(), Some("http".into()), 8080)]
        );
    }

    #[tokio::test]
    async fn multi_port_service_does_not_cross_match_colliding_port_numbers() {
        // Regression test: when port "http" has service port 8080 -> container 9000
        // and port "metrics" has service port 9090 -> container 8080, traffic to
        // service port 8080 must NOT match the "metrics" backend (:8080).
        let slice: EndpointSlice = serde_json::from_value(serde_json::json!({
            "apiVersion": "discovery.k8s.io/v1",
            "kind": "EndpointSlice",
            "metadata": {
                "name": "collide-svc-1",
                "namespace": "default",
                "labels": { "kubernetes.io/service-name": "collide-svc" }
            },
            "addressType": "IPv4",
            "endpoints": [
                { "addresses": ["10.0.0.10"], "conditions": { "ready": true } }
            ],
            "ports": [
                { "name": "http", "port": 9000, "protocol": "TCP" },
                { "name": "metrics", "port": 8080, "protocol": "TCP" }
            ]
        }))
        .unwrap();

        let svc: Service = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": { "name": "collide-svc", "namespace": "default" },
            "spec": {
                "clusterIP": "10.96.0.20",
                "type": "NodePort",
                "ports": [
                    { "name": "http", "port": 8080, "targetPort": 9000, "nodePort": 30090 },
                    { "name": "metrics", "port": 9090, "targetPort": 8080, "nodePort": 30091 }
                ]
            }
        }))
        .unwrap();

        let backends = service_backends(&[slice], &[]);
        let rules = IptablesManager::for_testing(false)
            .build_nat_rules(&[svc], &backends)
            .await;

        let dport_8080: Vec<_> = rules
            .lines()
            .filter(|line| line.contains("--dport 8080 "))
            .collect();
        assert_eq!(dport_8080.len(), 1, "rules:\n{rules}");
        assert!(dport_8080[0].contains("--to-destination 10.0.0.10:9000"));

        let dport_9090: Vec<_> = rules
            .lines()
            .filter(|line| line.contains("--dport 9090 "))
            .collect();
        assert_eq!(dport_9090.len(), 1, "rules:\n{rules}");
        assert!(dport_9090[0].contains("--to-destination 10.0.0.10:8080"));

        let nodeport_30090: Vec<_> = rules
            .lines()
            .filter(|line| line.contains("--dport 30090 "))
            .collect();
        assert_eq!(nodeport_30090.len(), 1, "rules:\n{rules}");
        assert!(nodeport_30090[0].contains("--to-destination 10.0.0.10:9000"));
    }

    #[test]
    fn unnamed_single_port_matches_none_and_empty_endpoint_port_names() {
        let entries = vec![
            ("10.0.0.1".to_string(), None, 8080),
            ("10.0.0.2".to_string(), Some(String::new()), 8080),
            ("10.0.0.3".to_string(), Some("other".to_string()), 8080),
        ];
        let unnamed_port = ServicePort {
            name: None,
            port: 80,
            target_port: None,
            protocol: Some("TCP".to_string()),
            node_port: None,
            app_protocol: None,
        };

        let matched = backends_for_port(Some(&entries), &unnamed_port);

        assert_eq!(
            matched,
            vec![("10.0.0.1".into(), 8080), ("10.0.0.2".into(), 8080)]
        );
    }

    #[test]
    fn endpointslice_takes_precedence_over_legacy_endpoints() {
        let slice: EndpointSlice = serde_json::from_value(serde_json::json!({
            "apiVersion": "discovery.k8s.io/v1",
            "kind": "EndpointSlice",
            "metadata": {
                "name": "dual-svc",
                "namespace": "default",
                "labels": { "kubernetes.io/service-name": "dual-svc" }
            },
            "addressType": "IPv4",
            "endpoints": [
                { "addresses": ["10.0.0.1"], "conditions": { "ready": false } }
            ],
            "ports": [
                { "name": "", "port": 8080, "protocol": "TCP" }
            ]
        }))
        .unwrap();

        let stale_endpoints: Endpoints = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Endpoints",
            "metadata": { "name": "dual-svc", "namespace": "default" },
            "subsets": [
                { "addresses": [{ "ip": "10.0.0.1" }], "ports": [{ "name": "", "port": 8080 }] }
            ]
        }))
        .unwrap();

        let backends = service_backends(&[slice], &[stale_endpoints]);

        assert!(
            backends["default/dual-svc"].is_empty(),
            "stale Endpoints must not override an existing unready EndpointSlice"
        );
    }
}

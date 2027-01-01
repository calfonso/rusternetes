use anyhow::{Context, Result};
use rusternetes_common::resources::{
    service::{ServicePort, ServiceSpec},
    ConfigMap, EndpointSlice, Endpoints, IntOrString, PriorityClass, Service, ServiceType,
};
use rusternetes_common::Error;
use rusternetes_storage::Storage;
use rusternetes_storage::StorageBackend;
use std::sync::Arc;
use tracing::{info, warn};

/// Select the root CA PEM to publish into `kube-root-ca.crt` ConfigMaps.
///
/// Prefers an explicitly configured `--client-ca-file` (failing if it cannot be
/// read or is empty), then the API server's serving certificate PEM, and
/// finally well-known default CA paths on disk.
pub fn root_ca_pem(
    client_ca_file: Option<&str>,
    tls_cert_pem: Option<String>,
) -> Result<Option<String>> {
    if let Some(path) = client_ca_file {
        let pem = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read configured client CA {path}"))?;
        anyhow::ensure!(
            !pem.trim().is_empty(),
            "configured client CA {path} is empty"
        );
        return Ok(Some(pem));
    }

    if let Some(pem) = tls_cert_pem.filter(|pem| !pem.trim().is_empty()) {
        return Ok(Some(pem));
    }

    Ok([
        "/etc/rusternetes/pki/ca.crt",
        "/etc/kubernetes/pki/ca.crt",
        "/root/.rusternetes/certs/ca.crt",
    ]
    .into_iter()
    .find_map(|path| {
        std::fs::read_to_string(path)
            .ok()
            .filter(|pem| !pem.trim().is_empty())
    }))
}

pub(crate) async fn publish_root_ca(
    storage: &impl Storage,
    namespace: &str,
    pem: Option<&str>,
) -> rusternetes_common::Result<()> {
    let key = rusternetes_storage::build_key("configmaps", Some(namespace), "kube-root-ca.crt");
    let data = Some(std::collections::HashMap::from([(
        "ca.crt".into(),
        pem.unwrap_or_default().into(),
    )]));

    match storage.get::<ConfigMap>(&key).await {
        Ok(mut cm) => {
            // Do not replace a previously published trust bundle with an empty one.
            if pem.is_some() && cm.data != data {
                cm.data = data;
                storage.update(&key, &cm).await?;
            }
        }
        Err(Error::NotFound(_)) => {
            use rusternetes_common::types::{ObjectMeta, TypeMeta};

            let mut metadata = ObjectMeta::new("kube-root-ca.crt").with_namespace(namespace);
            metadata.ensure_uid();
            metadata.ensure_creation_timestamp();

            let cm = ConfigMap {
                type_meta: TypeMeta {
                    kind: "ConfigMap".into(),
                    api_version: "v1".into(),
                },
                metadata,
                data,
                binary_data: None,
                immutable: None,
            };

            match storage.create(&key, &cm).await {
                Ok(_) | Err(Error::AlreadyExists(_)) => {}
                Err(e) => return Err(e),
            }
        }
        Err(e) => return Err(e),
    }

    Ok(())
}

async fn seed_priority_classes(storage: &impl Storage) -> rusternetes_common::Result<()> {
    for (name, value, description) in [
        (
            "system-cluster-critical",
            2_000_000_000,
            "Used for system critical pods that must run in the cluster.",
        ),
        (
            "system-node-critical",
            2_000_001_000,
            "Used for system critical pods that must run on a specific node.",
        ),
    ] {
        let key = rusternetes_storage::build_key("priorityclasses", None, name);
        // A create is a write for the store, also when the class exists already.
        match storage.get::<PriorityClass>(&key).await {
            Ok(_) => continue,
            Err(Error::NotFound(_)) => {}
            Err(e) => return Err(e),
        }
        let mut priority = PriorityClass::new(name, value);
        priority.global_default = Some(false);
        priority.description = Some(description.into());
        priority.preemption_policy = Some("PreemptLowerPriority".into());
        priority.metadata.ensure_uid();
        priority.metadata.ensure_creation_timestamp();

        match storage.create(&key, &priority).await {
            Ok(_) | Err(Error::AlreadyExists(_)) => {}
            Err(e) => return Err(e),
        }
    }

    Ok(())
}

/// Get the API server's IP address from the network interface
/// This discovers the container's IP on the Docker/Podman network
fn get_api_server_ip() -> Result<String> {
    // Try to get IP from network interfaces
    // Look for non-loopback IPv4 addresses
    let interfaces = match get_if_addrs::get_if_addrs() {
        Ok(addrs) => addrs,
        Err(e) => {
            warn!("Failed to get network interfaces: {}", e);
            return Err(anyhow::anyhow!("Failed to get network interfaces: {}", e));
        }
    };

    // Find the first non-loopback IPv4 address
    for iface in interfaces {
        if !iface.is_loopback() {
            if let get_if_addrs::IfAddr::V4(addr) = iface.addr {
                let ip = addr.ip.to_string();
                info!(
                    "Discovered API server IP: {} (interface: {})",
                    ip, iface.name
                );
                return Ok(ip);
            }
        }
    }

    Err(anyhow::anyhow!("No non-loopback IPv4 address found"))
}

pub const KUBERNETES_SERVICE_IP: &str = "10.96.0.1";

/// The namespaces every Kubernetes API server keeps in existence: `default`,
/// `kube-system`, `kube-public` and `kube-node-lease` (upstream: the
/// `system-namespaces` controller, `pkg/controlplane/controller/systemnamespaces`).
/// Components such as CNI agents and operators look their namespace up at
/// start and refuse to run when it is missing.
pub const SYSTEM_NAMESPACES: [&str; 4] =
    ["default", "kube-system", "kube-public", "kube-node-lease"];

/// Create each of [`SYSTEM_NAMESPACES`] that the store does not hold yet.
pub async fn bootstrap_system_namespaces(storage: Arc<StorageBackend>) -> Result<()> {
    use rusternetes_common::resources::{Namespace, NamespaceStatus};
    for name in SYSTEM_NAMESPACES {
        let key = rusternetes_storage::build_key("namespaces", None, name);
        if storage.get::<Namespace>(&key).await.is_ok() {
            continue;
        }
        let mut ns = Namespace::new(name);
        crate::handlers::namespace::default_finalizer(&mut ns);
        ns.metadata.ensure_uid();
        ns.metadata.ensure_creation_timestamp();
        ns.status = Some(NamespaceStatus {
            phase: Some(rusternetes_common::types::Phase::Active),
            conditions: None,
        });
        match storage.create(&key, &ns).await {
            Ok(_) => info!("Created system namespace {}", name),
            // Another API server instance may have won the race.
            Err(rusternetes_common::Error::AlreadyExists(_)) => {}
            Err(e) => return Err(e).with_context(|| format!("create namespace {name}")),
        }
    }
    Ok(())
}

/// Publish `kube-root-ca.crt` into each of [`SYSTEM_NAMESPACES`].
pub async fn bootstrap_root_ca(storage: Arc<StorageBackend>, root_ca: Option<&str>) -> Result<()> {
    for name in SYSTEM_NAMESPACES {
        publish_root_ca(storage.as_ref(), name, root_ca)
            .await
            .with_context(|| format!("publish kube-root-ca.crt in namespace {name}"))?;
    }

    Ok(())
}

/// Bootstrap the kubernetes Service and Endpoints in the default namespace
/// This ensures the "kubernetes" service always points to this API server
pub async fn bootstrap_kubernetes_service(
    storage: Arc<StorageBackend>,
    api_server_port: u16,
) -> Result<()> {
    info!("Bootstrapping kubernetes Service and Endpoints");

    seed_priority_classes(storage.as_ref()).await?;
    ensure_kubernetes_service(storage.as_ref(), api_server_port).await?;

    // Get the API server's IP address
    let api_server_ip = get_api_server_ip().context("Failed to discover API server IP address")?;

    info!(
        "API server IP: {}, Port: {}",
        api_server_ip, api_server_port
    );

    // Check if the kubernetes Endpoints already exist
    let endpoints_key = "/registry/endpoints/default/kubernetes";

    match storage.get::<Endpoints>(endpoints_key).await {
        Ok(mut endpoints) => {
            // Update existing endpoints
            info!("Updating existing kubernetes Endpoints");
            // endpoints.subsets is Vec<EndpointSubset>
            if let Some(subset) = endpoints.subsets.first_mut() {
                // subset.addresses is Option<Vec<EndpointAddress>>
                if let Some(addresses) = &mut subset.addresses {
                    if let Some(addr) = addresses.first_mut() {
                        if addr.ip != api_server_ip {
                            info!(
                                "Updating API server IP from {} to {}",
                                addr.ip, api_server_ip
                            );
                            addr.ip = api_server_ip.clone();
                            storage
                                .update(endpoints_key, &endpoints)
                                .await
                                .context("Failed to update kubernetes Endpoints")?;
                        } else {
                            info!("API server IP already correct: {}", api_server_ip);
                        }
                    }
                }
            }
        }
        Err(_) => {
            // Create new Endpoints if they don't exist
            info!("kubernetes Endpoints not found - creating new Endpoints");
            use rusternetes_common::resources::{EndpointAddress, EndpointPort, EndpointSubset};
            use rusternetes_common::types::{ObjectMeta, TypeMeta};

            let mut metadata = ObjectMeta::new("kubernetes");
            metadata.namespace = Some("default".to_string());

            let endpoints = Endpoints {
                type_meta: TypeMeta {
                    kind: "Endpoints".to_string(),
                    api_version: "v1".to_string(),
                },
                metadata,
                subsets: vec![EndpointSubset {
                    addresses: Some(vec![EndpointAddress {
                        ip: api_server_ip.clone(),
                        hostname: None,
                        node_name: None,
                        target_ref: None,
                    }]),
                    not_ready_addresses: None,
                    ports: Some(vec![EndpointPort {
                        name: Some("https".to_string()),
                        port: api_server_port,
                        protocol: Some("TCP".to_string()),
                        app_protocol: None,
                    }]),
                }],
            };

            storage
                .create(endpoints_key, &endpoints)
                .await
                .context("Failed to create kubernetes Endpoints")?;
            info!("Created kubernetes Endpoints with IP: {}", api_server_ip);
        }
    }

    // Also create/update an EndpointSlice for the kubernetes service.
    // The conformance test "should have Endpoints and EndpointSlices pointing to API Server"
    // (apiserver.go) expects both Endpoints AND EndpointSlices to exist for the "kubernetes" service.
    // The mirroring controller would handle this eventually, but bootstrapping it directly
    // ensures it's available immediately.
    let es_key = "/registry/endpointslices/default/kubernetes";
    match storage.get::<EndpointSlice>(es_key).await {
        Ok(mut es) => {
            // Update existing EndpointSlice
            let needs_update = es
                .endpoints
                .first()
                .map(|ep| ep.addresses.first().map(|a| a.as_str()) != Some(api_server_ip.as_str()))
                .unwrap_or(true);
            if needs_update {
                es.endpoints = vec![rusternetes_common::resources::endpointslice::Endpoint {
                    addresses: vec![api_server_ip.clone()],
                    conditions: Some(
                        rusternetes_common::resources::endpointslice::EndpointConditions {
                            ready: Some(true),
                            serving: Some(true),
                            terminating: Some(false),
                        },
                    ),
                    hostname: None,
                    target_ref: None,
                    node_name: None,
                    zone: None,
                    hints: None,
                    deprecated_topology: None,
                }];
                storage
                    .update(es_key, &es)
                    .await
                    .context("Failed to update kubernetes EndpointSlice")?;
                info!(
                    "Updated kubernetes EndpointSlice with IP: {}",
                    api_server_ip
                );
            }
        }
        Err(_) => {
            use rusternetes_common::resources::endpointslice::{
                Endpoint, EndpointConditions, EndpointPort,
            };
            use rusternetes_common::types::ObjectMeta;

            let mut metadata = ObjectMeta::new("kubernetes");
            metadata.namespace = Some("default".to_string());
            let mut labels = std::collections::HashMap::new();
            labels.insert(
                "kubernetes.io/service-name".to_string(),
                "kubernetes".to_string(),
            );
            labels.insert(
                "endpointslice.kubernetes.io/managed-by".to_string(),
                "endpointslice-mirroring-controller.k8s.io".to_string(),
            );
            metadata.labels = Some(labels);
            metadata.ensure_uid();
            metadata.ensure_creation_timestamp();

            let es = EndpointSlice {
                type_meta: rusternetes_common::types::TypeMeta {
                    kind: "EndpointSlice".to_string(),
                    api_version: "discovery.k8s.io/v1".to_string(),
                },
                metadata,
                address_type: "IPv4".to_string(),
                endpoints: vec![Endpoint {
                    addresses: vec![api_server_ip.clone()],
                    conditions: Some(EndpointConditions {
                        ready: Some(true),
                        serving: Some(true),
                        terminating: Some(false),
                    }),
                    hostname: None,
                    target_ref: None,
                    node_name: None,
                    zone: None,
                    hints: None,
                    deprecated_topology: None,
                }],
                ports: vec![EndpointPort {
                    name: Some("https".to_string()),
                    port: Some(api_server_port as i32),
                    protocol: Some("TCP".to_string()),
                    app_protocol: None,
                }],
            };

            storage
                .create(es_key, &es)
                .await
                .context("Failed to create kubernetes EndpointSlice")?;
            info!(
                "Created kubernetes EndpointSlice with IP: {}",
                api_server_ip
            );
        }
    }

    Ok(())
}

async fn ensure_kubernetes_service(storage: &impl Storage, api_server_port: u16) -> Result<()> {
    const KEY: &str = "/registry/services/default/kubernetes";
    const CLUSTER_IP: &str = KUBERNETES_SERVICE_IP;

    match storage.get::<Service>(KEY).await {
        Ok(_) => return Ok(()),
        Err(Error::NotFound(_)) => {}
        Err(e) => return Err(e.into()),
    }

    let services = storage.list::<Service>("/registry/services/").await?;
    anyhow::ensure!(
        !services.iter().any(|service| {
            service.spec.cluster_ip.as_deref() == Some(CLUSTER_IP)
                || service
                    .spec
                    .cluster_ips
                    .iter()
                    .flatten()
                    .any(|ip| ip == CLUSTER_IP)
        }),
        "Cannot bootstrap default/kubernetes: ClusterIP {CLUSTER_IP} is in use"
    );

    let mut service = Service::new(
        "kubernetes",
        ServiceSpec {
            cluster_ip: Some(CLUSTER_IP.into()),
            cluster_ips: Some(vec![CLUSTER_IP.into()]),
            service_type: Some(ServiceType::ClusterIP),
            ports: vec![ServicePort {
                name: Some("https".into()),
                port: 443,
                target_port: Some(IntOrString::Int(api_server_port.into())),
                protocol: Some("TCP".into()),
                node_port: None,
                app_protocol: None,
            }],
            ..Default::default()
        },
    );
    service.metadata.namespace = Some("default".into());
    service.metadata.labels = Some(std::collections::HashMap::from([
        ("component".into(), "apiserver".into()),
        ("provider".into(), "kubernetes".into()),
    ]));
    service.metadata.ensure_uid();
    service.metadata.ensure_creation_timestamp();

    match storage.create(KEY, &service).await {
        Ok(_) => {
            info!(
                "Created kubernetes Service with ClusterIP {} -> port {}",
                CLUSTER_IP, api_server_port
            );
            Ok(())
        }
        Err(Error::AlreadyExists(_)) => Ok(()),
        Err(e) => Err(e).context("Failed to create kubernetes Service"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ip_allocator::ClusterIPAllocator;
    use rusternetes_common::resources::Namespace;
    use rusternetes_common::Result as StoreResult;
    use rusternetes_storage::WatchStream;
    use serde::{de::DeserializeOwned, Serialize};

    #[tokio::test]
    async fn the_system_namespaces_exist_after_start_and_a_second_run_keeps_them() {
        let storage = Arc::new(StorageBackend::new_memory());
        bootstrap_system_namespaces(storage.clone()).await.unwrap();
        bootstrap_system_namespaces(storage.clone()).await.unwrap();
        for name in SYSTEM_NAMESPACES {
            let ns: Namespace = storage
                .get(&rusternetes_storage::build_key("namespaces", None, name))
                .await
                .unwrap_or_else(|_| panic!("namespace {name}"));
            assert_eq!(ns.metadata.name, name);
            let phase = ns.status.and_then(|s| s.phase);
            assert_eq!(phase, Some(rusternetes_common::types::Phase::Active));
        }
    }

    #[tokio::test]
    async fn empty_storage_gets_kubernetes_service_and_restart_preserves_it() {
        let storage = StorageBackend::new_memory();
        let key = "/registry/services/default/kubernetes";

        ensure_kubernetes_service(&storage, 6443).await.unwrap();
        let service: Service = storage.get(key).await.unwrap();
        ensure_kubernetes_service(&storage, 6443).await.unwrap();
        let after: Service = storage.get(key).await.unwrap();

        assert_eq!(service.metadata.uid, after.metadata.uid);
        assert_eq!(service.metadata.namespace.as_deref(), Some("default"));
        assert_eq!(service.spec.cluster_ip.as_deref(), Some("10.96.0.1"));
        assert_eq!(service.spec.cluster_ips, Some(vec!["10.96.0.1".into()]));
        assert_eq!(service.spec.ports[0].port, 443);
        assert_eq!(
            service.spec.ports[0].target_port,
            Some(IntOrString::Int(6443))
        );
        let labels = service.metadata.labels.as_ref().unwrap();
        assert_eq!(
            labels.get("component").map(String::as_str),
            Some("apiserver")
        );
        assert_eq!(
            labels.get("provider").map(String::as_str),
            Some("kubernetes")
        );
    }

    #[tokio::test]
    async fn bootstrap_fails_when_another_service_holds_cluster_ip() {
        let storage = StorageBackend::new_memory();
        let mut other = Service::new(
            "existing",
            ServiceSpec {
                cluster_ip: Some("10.96.0.1".into()),
                ..Default::default()
            },
        );
        other.metadata.namespace = Some("default".into());
        storage
            .create("/registry/services/default/existing", &other)
            .await
            .unwrap();

        let err = ensure_kubernetes_service(&storage, 6443).await.unwrap_err();
        assert!(err.to_string().contains("10.96.0.1"));
    }

    #[tokio::test]
    async fn bootstrapped_kubernetes_service_reserves_first_cluster_ip_in_allocator() {
        let storage = StorageBackend::new_memory();
        ensure_kubernetes_service(&storage, 6443).await.unwrap();

        let allocator = ClusterIPAllocator::new();
        let services: Vec<Service> = storage.list("/registry/services/").await.unwrap();
        for svc in &services {
            if let Some(ref ip) = svc.spec.cluster_ip {
                if ip != "None" && !ip.is_empty() {
                    allocator.mark_allocated(ip.clone());
                }
            }
        }

        assert_eq!(allocator.allocate().as_deref(), Some("10.96.0.2"));
    }

    #[tokio::test]
    async fn root_ca_publisher_uses_and_preserves_the_supplied_bundle() {
        let storage = StorageBackend::new_memory();
        let key = "/registry/configmaps/default/kube-root-ca.crt";

        publish_root_ca(&storage, "default", Some("ca one"))
            .await
            .unwrap();
        let before: ConfigMap = storage.get(key).await.unwrap();

        publish_root_ca(&storage, "default", Some("ca two"))
            .await
            .unwrap();
        publish_root_ca(&storage, "default", None).await.unwrap();
        let after: ConfigMap = storage.get(key).await.unwrap();

        assert_eq!(after.data.unwrap()["ca.crt"], "ca two");
        assert_eq!(before.metadata.uid, after.metadata.uid);
    }

    #[test]
    fn configured_client_ca_takes_precedence_over_serving_certificate() {
        let path = std::env::temp_dir().join(format!("rusternetes-ca-{}", uuid::Uuid::new_v4()));
        std::fs::write(&path, "client CA bundle").unwrap();

        let selected = root_ca_pem(path.to_str(), Some("serving certificate".into()));
        std::fs::remove_file(&path).unwrap();

        assert_eq!(selected.unwrap().as_deref(), Some("client CA bundle"));
        assert!(root_ca_pem(path.to_str(), Some("serving certificate".into())).is_err());
        assert_eq!(
            root_ca_pem(None, Some("serving certificate".into()))
                .unwrap()
                .as_deref(),
            Some("serving certificate")
        );
    }

    #[tokio::test]
    async fn bootstrap_root_ca_publishes_configured_client_ca_to_system_namespaces() {
        let path =
            std::env::temp_dir().join(format!("rusternetes-client-ca-{}", uuid::Uuid::new_v4()));
        let expected_ca =
            "-----BEGIN CERTIFICATE-----\nconfigured-client-ca\n-----END CERTIFICATE-----\n";
        std::fs::write(&path, expected_ca).unwrap();

        let selected_ca = root_ca_pem(path.to_str(), Some("serving certificate".into())).unwrap();
        std::fs::remove_file(&path).unwrap();

        let storage = Arc::new(StorageBackend::new_memory());
        bootstrap_system_namespaces(storage.clone()).await.unwrap();
        bootstrap_root_ca(storage.clone(), selected_ca.as_deref())
            .await
            .unwrap();

        for name in SYSTEM_NAMESPACES {
            let cm: ConfigMap = storage
                .get(&format!("/registry/configmaps/{name}/kube-root-ca.crt"))
                .await
                .unwrap_or_else(|_| panic!("kube-root-ca.crt missing in {name}"));
            assert_eq!(
                cm.data
                    .as_ref()
                    .and_then(|d| d.get("ca.crt"))
                    .map(String::as_str),
                Some(expected_ca)
            );
            assert!(!cm.metadata.uid.is_empty());
        }
    }

    #[tokio::test]
    async fn bootstrap_keeps_existing_priority_classes() {
        let storage = StorageBackend::new_memory();
        seed_priority_classes(&storage).await.unwrap();

        for (name, expected) in [
            ("system-cluster-critical", 2_000_000_000),
            ("system-node-critical", 2_000_001_000),
        ] {
            let key = rusternetes_storage::build_key("priorityclasses", None, name);
            let before: PriorityClass = storage.get(&key).await.unwrap();

            seed_priority_classes(&storage).await.unwrap();
            let after: PriorityClass = storage.get(&key).await.unwrap();

            assert_eq!(after.value, expected);
            assert_eq!(before.metadata.uid, after.metadata.uid);
            assert_eq!(after.global_default, Some(false));
        }
    }

    /// A store that can only be read.
    struct ReadOnly<'a>(&'a StorageBackend);

    #[async_trait::async_trait]
    impl Storage for ReadOnly<'_> {
        async fn get<T>(&self, key: &str) -> StoreResult<T>
        where
            T: DeserializeOwned + Send + Sync,
        {
            self.0.get(key).await
        }
        async fn create<T>(&self, key: &str, _: &T) -> StoreResult<T>
        where
            T: Serialize + DeserializeOwned + Send + Sync,
        {
            Err(Error::Storage(format!("create of {key}")))
        }
        async fn update<T>(&self, _: &str, _: &T) -> StoreResult<T>
        where
            T: Serialize + DeserializeOwned + Send + Sync,
        {
            unimplemented!()
        }
        async fn update_raw(&self, _: &str, _: &serde_json::Value) -> StoreResult<()> {
            unimplemented!()
        }
        async fn delete(&self, _: &str) -> StoreResult<()> {
            unimplemented!()
        }
        async fn list<T>(&self, _: &str) -> StoreResult<Vec<T>>
        where
            T: Serialize + DeserializeOwned + Send + Sync,
        {
            unimplemented!()
        }
        async fn watch(&self, _: &str) -> StoreResult<WatchStream> {
            unimplemented!()
        }
        async fn watch_from_revision(&self, _: &str, _: i64) -> StoreResult<WatchStream> {
            unimplemented!()
        }
        async fn current_revision(&self) -> StoreResult<i64> {
            unimplemented!()
        }
        async fn is_revision_compacted(&self, _: i64) -> StoreResult<bool> {
            unimplemented!()
        }
    }

    #[tokio::test]
    async fn priority_classes_that_exist_are_not_written_again() {
        let storage = StorageBackend::new_memory();
        assert!(seed_priority_classes(&ReadOnly(&storage)).await.is_err());

        seed_priority_classes(&storage).await.unwrap();
        seed_priority_classes(&ReadOnly(&storage)).await.unwrap();
    }
}

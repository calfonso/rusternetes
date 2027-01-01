#[allow(dead_code)]
pub mod backend;
pub mod cni;
pub mod config;
pub mod csi;
#[allow(dead_code)]
pub mod eviction;
pub mod kubelet;
pub mod netns;
mod pod_dns;
pub mod runtime;
pub mod serving_tls;
pub mod streaming;

pub use kubelet::PodWorkerState;

use config::KubeletConfiguration;
use rusternetes_storage::{Storage, StorageBackend};
use std::sync::Arc;
use tracing::info;

/// Configuration for the kubelet component.
#[derive(Clone)]
pub struct KubeletConfig {
    pub runtime: backend::RuntimeOptions,
    pub node_name: String,
    pub volume_dir: String,
    pub cluster_dns: String,
    pub cluster_domain: String,
    pub network: String,
    pub sync_interval: u64,
    pub metrics_port: u16,
    pub kubernetes_service_host: String,
    pub pod_prefer_cluster_dns: bool,
    pub api_server_url: Option<String>,
    pub ca_cert_file: Option<String>,
    pub client_cert_file: Option<String>,
    pub client_key_file: Option<String>,
    /// Serve the node server over mutual TLS, with exec and attach. `None`:
    /// plain HTTP, without them.
    pub serving_tls: Option<serving_tls::ServingTls>,
}

impl Default for KubeletConfig {
    fn default() -> Self {
        Self {
            runtime: Default::default(),
            node_name: "node-1".to_string(),
            volume_dir: "./volumes".to_string(),
            cluster_dns: "10.96.0.10".to_string(),
            cluster_domain: "cluster.local".to_string(),
            network: "rusternetes-network".to_string(),
            sync_interval: 3,
            metrics_port: 10250,
            kubernetes_service_host: "127.0.0.1".to_string(),
            pod_prefer_cluster_dns: false,
            api_server_url: None,
            ca_cert_file: None,
            client_cert_file: None,
            client_key_file: None,
            serving_tls: None,
        }
    }
}

/// Run the kubelet component.
///
/// This is the main entry point for embedding the kubelet in the all-in-one binary.
/// Starts the kubelet sync loop and metrics server, blocks until shutdown.
pub async fn run(storage: Arc<StorageBackend>, config: KubeletConfig) -> anyhow::Result<()> {
    let backend = config.runtime.connect(&config.network).await?;
    run_with_backend(storage, config, backend).await
}

/// Run with a backend shared with another component of the embedded binary.
pub async fn run_with_backend(
    storage: Arc<StorageBackend>,
    config: KubeletConfig,
    backend: Arc<dyn backend::ContainerBackend>,
) -> anyhow::Result<()> {
    info!(
        "Starting Rusternetes Kubelet for node: {}",
        config.node_name
    );

    // Discover cluster DNS if not hardcoded
    KubeletConfiguration::check_cgroup_version(true, std::path::Path::new("/sys/fs/cgroup"))?;

    let cluster_dns = {
        use rusternetes_common::resources::Service;
        match storage
            .get::<Service>("/registry/services/kube-system/kube-dns")
            .await
        {
            Ok(service) => {
                if let Some(ref cluster_ip) = service.spec.cluster_ip {
                    info!("Discovered cluster DNS IP: {}", cluster_ip);
                    cluster_ip.clone()
                } else {
                    config.cluster_dns.clone()
                }
            }
            Err(_) => config.cluster_dns.clone(),
        }
    };

    // Metrics server
    let metrics =
        Arc::new(rusternetes_common::observability::MetricsRegistry::new().with_kubelet_metrics()?);
    let metrics_clone = metrics.clone();

    let kubelet_config = KubeletConfiguration {
        fail_cgroup_v1: Some(true),
        api_version: "kubelet.config.k8s.io/v1beta1".to_string(),
        kind: "KubeletConfiguration".to_string(),
        root_dir: None,
        volume_dir: Some(config.volume_dir.clone()),
        volume_plugin_dir: None,
        sync_frequency: Some(config.sync_interval),
        metrics_bind_port: Some(config.metrics_port),
        log_level: Some("info".to_string()),
        cluster_service_cidr: None,
    };
    let kubelet_config = Arc::new(kubelet_config);
    let kubelet_config_clone = kubelet_config.clone();

    let metrics_addr = format!("0.0.0.0:{}", config.metrics_port);
    info!(
        "Starting kubelet API server on {} (metrics + configz)",
        metrics_addr
    );

    let token_requester = if let Some(ref api_url) = config.api_server_url {
        Some(runtime::TokenRequester::new(
            api_url.clone(),
            config.ca_cert_file.as_deref(),
            config.client_cert_file.as_deref(),
            config.client_key_file.as_deref(),
        )?)
    } else {
        None
    };

    let k = Arc::new(
        kubelet::Kubelet::new_with_token_requester(
            config.node_name,
            storage,
            backend,
            config.sync_interval,
            config.volume_dir,
            cluster_dns,
            config.cluster_domain,
            config.network,
            config.kubernetes_service_host,
            config.pod_prefer_cluster_dns,
            token_requester,
        )
        .await?,
    );
    let logs_backend = k.backend();
    let serving_tls = config.serving_tls.clone();
    tokio::spawn(async move {
        use axum::{routing::get, Json, Router};
        let streams = serving_tls
            .as_ref()
            .map(|_| streaming::routes(logs_backend.clone()));
        let app = Router::new()
            .route(
                "/containerLogs/:namespace/:pod/:container",
                get(move |path, query| container_logs(logs_backend.clone(), path, query)),
            )
            .route("/metrics", get(|| async move { metrics_clone.gather() }))
            .route(
                "/configz",
                get(|| async move { Json(kubelet_config_clone.as_ref().clone()) }),
            )
            .merge(streams.unwrap_or_default());
        match serving_tls {
            Some(tls) => {
                axum_server::bind_rustls(metrics_addr.parse().unwrap(), tls.into())
                    .serve(app.into_make_service())
                    .await
                    .unwrap();
            }
            None => {
                let listener = tokio::net::TcpListener::bind(&metrics_addr).await.unwrap();
                axum::serve(listener, app).await.unwrap();
            }
        }
    });

    k.run().await?;

    Ok(())
}

/// `GET /containerLogs/{namespace}/{pod}/{container}[?tailLines=N][&follow=true]`
/// — a container's output from this node's backend, so the API server can serve
/// `pods/log` for pods on any node.
async fn container_logs(
    backend: Arc<dyn backend::ContainerBackend>,
    axum::extract::Path((namespace, pod, container)): axum::extract::Path<(String, String, String)>,
    axum::extract::Query(q): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> std::result::Result<axum::body::Body, (axum::http::StatusCode, String)> {
    let name = rusternetes_common::resources::pod::pod_container_name(&namespace, &pod, &container);
    let opts = backend::LogsOptions {
        stdout: true,
        stderr: true,
        tail: q
            .get("tailLines")
            .cloned()
            .unwrap_or_else(|| "all".to_string()),
        follow: q.get("follow").is_some_and(|f| f == "true"),
    };
    // a followed log may be silent for long: a missing container is said first
    if let Err(e) = backend.inspect_container(&name).await {
        return Err((axum::http::StatusCode::NOT_FOUND, e.to_string()));
    }
    Ok(axum::body::Body::from_stream(async_stream::stream! {
        for await chunk in backend.logs(&name, opts) {
            yield chunk.map(backend::LogOutput::into_bytes);
        }
    }))
}

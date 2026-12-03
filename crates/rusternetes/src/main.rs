//! Rusternetes — all-in-one Kubernetes in a single binary.
//!
//! Runs the API server, scheduler, controller manager, kubelet, and kube-proxy
//! as concurrent tokio tasks sharing a single storage backend.
//!
//! Usage:
//!   rusternetes                                   # SQLite at ./data/rusternetes.db
//!   rusternetes --data-dir /var/lib/rusternetes.db # custom path
//!   rusternetes --etcd-servers http://etcd:2379    # use etcd instead

use anyhow::{ensure, Result};
use clap::Parser;
use rusternetes_kubelet::backend::{CriBackend, RuntimeKind};
use rusternetes_storage::{StorageBackend, StorageConfig};
use std::sync::Arc;
use tracing::{error, info, Level};

mod backup;
mod cri_api;
mod dns;

#[derive(Parser, Debug)]
#[command(name = "rusternetes")]
#[command(about = "Rusternetes — all-in-one Kubernetes in a single binary")]
#[command(version)]
struct Args {
    #[command(subcommand)]
    command: Option<backup::BackupCommand>,

    #[command(flatten)]
    runtime: rusternetes_kubelet::backend::RuntimeOptions,

    /// Storage backend: "sqlite", "etcd", "redis", or "redb"
    #[arg(long, default_value = "sqlite")]
    storage_backend: String,

    /// SQLite database path (only used when --storage-backend=sqlite)
    #[arg(long, default_value = "./data/rusternetes.db")]
    data_dir: String,

    /// Etcd endpoints, comma-separated (only used when --storage-backend=etcd)
    #[arg(long, default_value = "http://localhost:2379")]
    etcd_servers: String,

    /// Redis URL (only used when --storage-backend=redis)
    #[arg(long, default_value = "redis://localhost:6379")]
    redis_url: String,

    /// API server bind address
    #[arg(long, default_value = "0.0.0.0:6443")]
    bind_address: String,

    /// Node name for the embedded kubelet
    #[arg(long, default_value = "node-1")]
    node_name: String,

    /// Run only the kubelet, kube-proxy, and mTLS worker CRI listener.
    #[arg(
        long,
        requires_all = ["tls_cert_file", "tls_key_file", "client_ca_file"],
        conflicts_with = "components"
    )]
    worker_only: bool,

    /// HTTPS port for worker CRI requests (separate from kubelet metrics).
    #[arg(long, default_value_t = 10255)]
    cri_proxy_port: u16,

    /// Client certificate for API server requests to remote worker CRI endpoints.
    #[arg(
        long,
        requires_all = ["kubelet_client_key_file", "client_ca_file"],
        conflicts_with = "worker_only"
    )]
    kubelet_client_cert_file: Option<String>,

    /// Client private key for API server requests to remote worker CRI endpoints.
    #[arg(long, requires = "kubelet_client_cert_file")]
    kubelet_client_key_file: Option<String>,

    /// Volume directory for pod volumes
    #[arg(long, default_value = "./data/volumes")]
    volume_dir: String,

    /// Cluster DNS IP
    #[arg(long, default_value = "10.96.0.10")]
    cluster_dns: String,

    /// IPv4 address and port for DNS (UDP and TCP). 0.0.0.0 selects the node's primary IPv4.
    #[arg(long, default_value = "0.0.0.0:10053")]
    dns_listen_addr: std::net::SocketAddrV4,

    /// Disable embedded DNS when using an external cluster DNS provider.
    #[arg(long)]
    disable_dns: bool,

    /// Container network name
    #[arg(long, default_value = "rusternetes-network")]
    network: String,

    /// Enable TLS with self-signed certificates
    #[arg(long)]
    tls: bool,

    /// TLS certificate file
    #[arg(long)]
    tls_cert_file: Option<String>,

    /// TLS private key file
    #[arg(long)]
    tls_key_file: Option<String>,

    /// TLS Subject Alternative Names (comma-separated)
    #[arg(long, default_value = "localhost,127.0.0.1")]
    tls_san: String,

    /// Log level
    #[arg(long, default_value = "info")]
    log_level: String,

    /// Controller sync interval in seconds
    #[arg(long, default_value = "5")]
    sync_interval: u64,

    /// Scheduler interval in seconds
    #[arg(long, default_value = "2")]
    scheduler_interval: u64,

    /// Kubelet sync interval in seconds
    #[arg(long, default_value = "3")]
    kubelet_sync_interval: u64,

    /// Kube-proxy sync interval in seconds
    #[arg(long, default_value = "1")]
    proxy_sync_interval: u64,

    /// Skip authentication (insecure, for development)
    #[arg(long, default_value = "true", num_args = 0..=1, default_missing_value = "true")]
    skip_auth: bool,

    /// Disable kube-proxy (useful when iptables is not available)
    #[arg(long)]
    disable_proxy: bool,

    /// Path to the console SPA build directory (enables web console at /console/)
    #[arg(long)]
    console_dir: Option<String>,

    /// Kubernetes service host override for pods (e.g. "api-server" in containerized deployments).
    /// Falls back to KUBERNETES_SERVICE_HOST_OVERRIDE env var if not set.
    #[arg(long)]
    kubernetes_service_host: Option<String>,

    /// Client CA certificate file for mTLS client certificate authentication
    #[arg(long)]
    client_ca_file: Option<String>,

    /// Directories to auto-apply YAML/JSON/Kustomize manifests from on startup
    /// (repeatable or comma-separated; missing directories are skipped).
    #[arg(
        long,
        value_delimiter = ',',
        default_value = "/etc/rusternetes/manifests"
    )]
    manifests_dir: Vec<String>,

    /// Disable automatic startup manifest application.
    #[arg(long)]
    disable_manifests: bool,

    /// By default, a pod's resolv.conf lists the node's own DNS server first
    /// so pods can resolve sibling container names under Docker Compose.
    /// Set this flag outside Compose so pods resolve cluster Service names.
    #[arg(long, default_value = "false")]
    pod_prefer_cluster_dns: bool,

    /// With `--storage-backend redb`: also serve the embedded store as etcd v3
    /// on this address, so kubelets on other nodes can use it
    /// (`--storage-backend etcd --etcd-servers http://<this>`). Plaintext.
    #[arg(long)]
    serve_etcd: Option<String>,

    /// Components to run, comma-separated. A worker node runs only
    /// `kubelet` against a remote store (`--storage-backend etcd`).
    #[arg(
        long,
        value_delimiter = ',',
        default_value = "api-server,scheduler,controller-manager,kubelet,kube-proxy"
    )]
    components: Vec<String>,
}

fn main() -> Result<()> {
    // Built by hand rather than with `#[tokio::main]` so the worker threads get
    // a stack large enough for the kubelet's pod sync path — see
    // `worker_stack_size`. Everything else matches what the macro expands to.
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(rusternetes_common::async_runtime::worker_stack_size())
        .build()?
        .block_on(run())
}

async fn run() -> Result<()> {
    let mut args = Args::parse();
    if let Some(command) = args.command.take() {
        return command.run().await;
    }

    let level = match args.log_level.as_str() {
        "trace" => Level::TRACE,
        "debug" => Level::DEBUG,
        "info" => Level::INFO,
        "warn" => Level::WARN,
        "error" => Level::ERROR,
        _ => Level::INFO,
    };

    tracing_subscriber::fmt().with_max_level(level).init();

    let serve_worker_cri = resolve_and_validate_worker_cri(&mut args)?;
    info!(worker_only = args.worker_only, "Starting Rusternetes");

    let _backup_guard =
        backup::server_guard(&args.storage_backend, &args.data_dir, &args.volume_dir)?;

    // Initialize storage — all components share one instance
    let storage_config = match args.storage_backend.as_str() {
        #[cfg(feature = "redb")]
        "redb" => {
            info!("Using embedded redb storage at: {}", args.data_dir);
            StorageConfig::Redb {
                path: args.data_dir,
            }
        }
        #[cfg(feature = "sqlite")]
        "sqlite" => {
            info!("Storage: SQLite at {}", args.data_dir);
            StorageConfig::Sqlite {
                path: args.data_dir,
            }
        }
        "etcd" => {
            let endpoints: Vec<String> = args
                .etcd_servers
                .split(',')
                .map(|s| s.trim().to_string())
                .collect();
            info!("Storage: etcd at {:?}", endpoints);
            StorageConfig::Etcd { endpoints }
        }
        #[cfg(feature = "redis")]
        "redis" => {
            info!("Storage: Redis at {}", args.redis_url);
            StorageConfig::Redis {
                url: args.redis_url,
            }
        }
        other => {
            anyhow::bail!(
                "Unknown storage backend: {}. Use 'sqlite', 'etcd', 'redis', or 'redb'.",
                other
            );
        }
    };
    let storage = Arc::new(StorageBackend::new(storage_config).await?);

    info!("Storage initialized, starting components...");
    let on = |c: &str| args.components.iter().any(|x| x == c);

    // --- Embedded cluster DNS ---
    if on("api-server") && !args.disable_dns {
        dns::start(
            storage.clone(),
            args.dns_listen_addr,
            args.cluster_dns.parse()?,
            args.node_name.clone(),
        )
        .await?;
    }

    // --- The embedded store, served to other nodes as etcd v3 ---
    if let Some(addr) = args.serve_etcd.clone() {
        #[cfg(feature = "redb")]
        {
            let StorageBackend::Redb(redb) = storage.as_ref() else {
                anyhow::bail!("--serve-etcd needs --storage-backend redb");
            };
            let store = redb.store().clone();
            let listener = tokio::net::TcpListener::bind(&addr).await?;
            info!("Serving the embedded store as etcd v3 on {}", addr);
            let opts = tunnr_etcd::server::ServeOptions {
                client_url: format!("http://{}", addr),
                ..Default::default()
            };
            tokio::spawn(async move {
                if let Err(e) =
                    tunnr_etcd::server::serve(store, listener, opts, std::future::pending()).await
                {
                    error!("etcd server error: {}", e);
                }
            });
        }
        #[cfg(not(feature = "redb"))]
        anyhow::bail!("--serve-etcd {} needs the redb feature", addr);
    }

    // --- CRI Backend & Worker CRI Listener ---
    let local_cri = if on("kubelet") && args.runtime.container_runtime == RuntimeKind::Crio {
        Some(Arc::new(
            CriBackend::connect_on_network(&args.runtime.cri_endpoint, args.network.clone())
                .await?,
        ))
    } else {
        None
    };

    let worker_cri_handle = if serve_worker_cri {
        let backend = local_cri
            .clone()
            .expect("Worker CRI requires kubelet with CRI-O");
        let tls = cri_api::worker_tls(
            args.client_ca_file
                .as_deref()
                .expect("required by worker CRI"),
            args.tls_cert_file
                .as_deref()
                .expect("required by worker CRI"),
            args.tls_key_file
                .as_deref()
                .expect("required by worker CRI"),
        )?;
        let listener = std::net::TcpListener::bind(("0.0.0.0", args.cri_proxy_port))?;
        let local = Arc::new(cri_api::NodeCri {
            backend,
            node_name: args.node_name.clone(),
        });
        let port = args.cri_proxy_port;

        info!(port, "Starting mTLS worker CRI listener");
        Some(tokio::spawn(async move {
            if let Err(e) = cri_api::serve_worker(listener, tls, local).await {
                error!("Worker CRI listener error: {e:#}");
            }
        }))
    } else {
        None
    };

    // --- API Server ---
    let worker_client = args
        .kubelet_client_cert_file
        .as_deref()
        .map(|cert| {
            cri_api::worker_client(
                args.client_ca_file
                    .as_deref()
                    .expect("required with client cert"),
                cert,
                args.kubelet_client_key_file
                    .as_deref()
                    .expect("required with client cert"),
            )
        })
        .transpose()?;

    let local_pod_runtime = if on("api-server") && (local_cri.is_some() || worker_client.is_some())
    {
        Some(Arc::new(cri_api::LocalCri {
            local: local_cri.as_ref().map(|backend| {
                Arc::new(cri_api::NodeCri {
                    backend: backend.clone(),
                    node_name: args.node_name.clone(),
                }) as Arc<dyn rusternetes_api_server::state::LocalPodRuntime>
            }),
            node_name: args.node_name.clone(),
            storage: storage.clone(),
            remote: worker_client,
            proxy_port: args.cri_proxy_port,
        })
            as Arc<dyn rusternetes_api_server::state::LocalPodRuntime>)
    } else {
        None
    };

    let api_storage = storage.clone();
    let api_config = rusternetes_api_server::ApiServerConfig {
        local_pod_runtime,
        bind_address: args.bind_address.clone(),
        tls: args.tls,
        tls_cert_file: args.tls_cert_file.clone(),
        tls_key_file: args.tls_key_file.clone(),
        tls_self_signed: args.tls,
        tls_san: args.tls_san.clone(),
        skip_auth: args.skip_auth,
        console_dir: args.console_dir.map(std::path::PathBuf::from),
        client_ca_file: args.client_ca_file.clone(),
        ..Default::default()
    };
    let api_handle = if on("api-server") {
        Some(tokio::spawn(async move {
            if let Err(e) = rusternetes_api_server::run(api_storage, api_config).await {
                error!("API server error: {}", e);
            }
        }))
    } else {
        None
    };

    // --- Startup manifest auto-applier ---
    if should_run_manifest_applier(&args.components, args.disable_manifests) {
        let manifests_dirs: Vec<std::path::PathBuf> = args
            .manifests_dir
            .iter()
            .map(|p| p.trim())
            .filter(|p| !p.is_empty())
            .map(std::path::PathBuf::from)
            .collect();

        if !manifests_dirs.is_empty() {
            let applier_config = rusternetes::manifests::ManifestApplierConfig {
                manifests_dirs,
                bind_address: args.bind_address.clone(),
                tls: args.tls,
                client_ca_file: args.client_ca_file.as_deref().map(std::path::PathBuf::from),
                client_cert_file: None,
                client_key_file: None,
                ready_timeout: std::time::Duration::from_secs(120),
            };

            tokio::spawn(async move {
                if let Err(e) = rusternetes::manifests::run_manifest_applier(applier_config).await {
                    error!("Startup manifest auto-applier failed: {e:#}");
                }
            });
        }
    }

    // Give API server a moment to bind before starting clients
    if on("api-server") {
        tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
    }

    // --- Scheduler ---
    let sched_storage = storage.clone();
    let sched_config = rusternetes_scheduler::SchedulerConfig {
        interval: args.scheduler_interval,
    };
    if on("scheduler") {
        tokio::spawn(async move {
            if let Err(e) = rusternetes_scheduler::run(sched_storage, sched_config).await {
                error!("Scheduler error: {}", e);
            }
        });
    }

    // --- Controller Manager ---
    let cm_storage = storage.clone();
    let cm_config = rusternetes_controller_manager::ControllerManagerConfig {
        sync_interval: args.sync_interval,
        admission_plugins: vec![Arc::new(
            rusternetes_api_server::admission::ServiceAccountTokenAdmission,
        )],
        extra_local_provisioners: Vec::new(),
        extra_namespaced_resources: Vec::new(),
    };
    if on("controller-manager") {
        tokio::spawn(async move {
            if let Err(e) = rusternetes_controller_manager::run(cm_storage, cm_config).await {
                error!("Controller manager error: {}", e);
            }
        });
    }

    // --- Kubelet ---
    let kubelet_storage = storage.clone();
    let kubelet_config = rusternetes_kubelet::KubeletConfig {
        runtime: args.runtime,
        node_name: args.node_name.clone(),
        volume_dir: args.volume_dir,
        cluster_dns: args.cluster_dns,
        cluster_domain: dns::DOMAIN.to_string(),
        network: args.network,
        sync_interval: args.kubelet_sync_interval,
        metrics_port: 10250,
        kubernetes_service_host: resolve_kubernetes_service_host(
            args.kubernetes_service_host,
            std::env::var("KUBERNETES_SERVICE_HOST_OVERRIDE").ok(),
        ),
        pod_prefer_cluster_dns: args.pod_prefer_cluster_dns,
    };
    let kubelet_handle = if on("kubelet") {
        Some(tokio::spawn(async move {
            let result = if let Some(backend) = local_cri {
                rusternetes_kubelet::run_with_backend(kubelet_storage, kubelet_config, backend)
                    .await
            } else {
                rusternetes_kubelet::run(kubelet_storage, kubelet_config).await
            };
            if let Err(e) = result {
                error!("Kubelet error: {}", e);
            }
        }))
    } else {
        None
    };

    // --- Kube-proxy ---
    if on("kube-proxy") && !args.disable_proxy {
        let proxy_storage = storage.clone();
        let proxy_config = rusternetes_kube_proxy::KubeProxyConfig {
            node_name: args.node_name,
            sync_interval: args.proxy_sync_interval,
        };
        tokio::spawn(async move {
            if let Err(e) = rusternetes_kube_proxy::run(proxy_storage, proxy_config).await {
                error!("Kube-proxy error: {}", e);
            }
        });
    } else {
        info!("Kube-proxy disabled");
    }

    info!("All components started");

    // The API server task blocks on its listener — wait for it or ctrl-c.
    // Without an API server (a worker node), wait for the worker CRI listener and kubelet.
    let main_task = async move {
        if let Some(api) = api_handle {
            api.await
        } else {
            match (worker_cri_handle, kubelet_handle) {
                (Some(cri), Some(kubelet)) => tokio::select! {
                    res = cri => res,
                    res = kubelet => res,
                },
                (Some(h), None) | (None, Some(h)) => h.await,
                (None, None) => std::future::pending().await,
            }
        }
    };
    tokio::select! {
        result = main_task => {
            if let Err(e) = result {
                error!("Main component task panicked: {}", e);
            }
        }
        _ = tokio::signal::ctrl_c() => {
            info!("Received shutdown signal, stopping rusternetes");
        }
    }

    Ok(())
}

fn resolve_and_validate_worker_cri(args: &mut Args) -> Result<bool> {
    if args.worker_only {
        args.components = vec!["kubelet".to_string(), "kube-proxy".to_string()];
    }

    for c in &args.components {
        if ![
            "api-server",
            "scheduler",
            "controller-manager",
            "kubelet",
            "kube-proxy",
        ]
        .contains(&c.as_str())
        {
            anyhow::bail!("Unknown component: {}", c);
        }
    }

    let on = |c: &str| args.components.iter().any(|x| x == c);
    let serve_worker_cri = !on("api-server")
        && (args.worker_only || args.tls_cert_file.is_some() || args.tls_key_file.is_some());

    if serve_worker_cri {
        ensure!(on("kubelet"), "Worker CRI requires the kubelet component");
        ensure!(
            args.tls_cert_file.is_some()
                && args.tls_key_file.is_some()
                && args.client_ca_file.is_some(),
            "Worker CRI requires --tls-cert-file, --tls-key-file, and --client-ca-file"
        );
    }

    if args.kubelet_client_cert_file.is_some() {
        ensure!(
            on("api-server"),
            "--kubelet-client-cert-file requires the api-server component"
        );
    }

    if serve_worker_cri || args.kubelet_client_cert_file.is_some() {
        ensure!(
            args.runtime.container_runtime == RuntimeKind::Crio,
            "Worker CRI requires --container-runtime crio"
        );
        ensure!(
            !matches!(args.cri_proxy_port, 0 | 10250),
            "Worker CRI needs a nonzero port other than the kubelet metrics port (10250)"
        );
    }

    Ok(serve_worker_cri)
}

fn should_run_manifest_applier(components: &[String], disable_manifests: bool) -> bool {
    components.iter().any(|c| c == "api-server") && !disable_manifests
}

fn resolve_kubernetes_service_host(
    cli_override: Option<String>,
    env_override: Option<String>,
) -> String {
    cli_override
        .or(env_override)
        .unwrap_or_else(|| rusternetes_api_server::bootstrap::KUBERNETES_SERVICE_IP.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_only_requires_certificate_files_and_uses_a_distinct_port() {
        assert!(Args::try_parse_from(["rusternetes", "--worker-only"]).is_err());
        assert!(Args::try_parse_from([
            "rusternetes",
            "--worker-only",
            "--components",
            "kubelet",
            "--tls-cert-file",
            "server.crt",
            "--tls-key-file",
            "server.key",
            "--client-ca-file",
            "ca.crt",
        ])
        .is_err());

        let mut missing_crio = Args::try_parse_from([
            "rusternetes",
            "--worker-only",
            "--tls-cert-file",
            "server.crt",
            "--tls-key-file",
            "server.key",
            "--client-ca-file",
            "ca.crt",
        ])
        .unwrap();
        assert!(resolve_and_validate_worker_cri(&mut missing_crio).is_err());

        let mut args = Args::try_parse_from([
            "rusternetes",
            "--worker-only",
            "--container-runtime",
            "crio",
            "--tls-cert-file",
            "server.crt",
            "--tls-key-file",
            "server.key",
            "--client-ca-file",
            "ca.crt",
        ])
        .unwrap();
        let serve_worker_cri = resolve_and_validate_worker_cri(&mut args).unwrap();

        assert!(args.worker_only);
        assert!(serve_worker_cri);
        assert_eq!(args.cri_proxy_port, 10255);
        assert_eq!(args.components, vec!["kubelet", "kube-proxy"]);
        assert!(!should_run_manifest_applier(
            &args.components,
            args.disable_manifests
        ));

        args.cri_proxy_port = 10250;
        assert!(resolve_and_validate_worker_cri(&mut args).is_err());
    }

    #[test]
    fn components_worker_aligns_with_optional_mtls_cri() {
        let mut plain_worker =
            Args::try_parse_from(["rusternetes", "--components", "kubelet"]).unwrap();
        assert!(!resolve_and_validate_worker_cri(&mut plain_worker).unwrap());

        let mut incomplete_tls_worker = Args::try_parse_from([
            "rusternetes",
            "--components",
            "kubelet",
            "--container-runtime",
            "crio",
            "--tls-cert-file",
            "server.crt",
        ])
        .unwrap();
        assert!(resolve_and_validate_worker_cri(&mut incomplete_tls_worker).is_err());

        let mut mtls_worker = Args::try_parse_from([
            "rusternetes",
            "--components",
            "kubelet,kube-proxy",
            "--container-runtime",
            "crio",
            "--tls-cert-file",
            "server.crt",
            "--tls-key-file",
            "server.key",
            "--client-ca-file",
            "ca.crt",
        ])
        .unwrap();
        assert!(resolve_and_validate_worker_cri(&mut mtls_worker).unwrap());

        let mut control_plane = Args::try_parse_from([
            "rusternetes",
            "--components",
            "api-server,scheduler,controller-manager",
            "--container-runtime",
            "crio",
            "--client-ca-file",
            "ca.crt",
            "--kubelet-client-cert-file",
            "client.crt",
            "--kubelet-client-key-file",
            "client.key",
        ])
        .unwrap();
        assert!(!resolve_and_validate_worker_cri(&mut control_plane).unwrap());
    }

    #[test]
    fn manifests_dir_flag_supports_default_comma_and_repeat() {
        let defaults = Args::try_parse_from(["rusternetes"]).unwrap();
        assert_eq!(defaults.manifests_dir, vec!["/etc/rusternetes/manifests"]);
        assert!(!defaults.disable_manifests);
        assert!(should_run_manifest_applier(
            &defaults.components,
            defaults.disable_manifests
        ));

        let comma = Args::try_parse_from(["rusternetes", "--manifests-dir", "/a,/b"]).unwrap();
        assert_eq!(comma.manifests_dir, vec!["/a", "/b"]);

        let repeated = Args::try_parse_from([
            "rusternetes",
            "--manifests-dir",
            "/one",
            "--manifests-dir",
            "/two",
        ])
        .unwrap();
        assert_eq!(repeated.manifests_dir, vec!["/one", "/two"]);

        let disabled = Args::try_parse_from(["rusternetes", "--disable-manifests"]).unwrap();
        assert!(disabled.disable_manifests);
        assert!(!should_run_manifest_applier(
            &disabled.components,
            disabled.disable_manifests
        ));
    }

    #[test]
    fn manifest_applier_skipped_without_api_server_component() {
        let worker = Args::try_parse_from(["rusternetes", "--components", "kubelet"]).unwrap();
        assert!(!should_run_manifest_applier(
            &worker.components,
            worker.disable_manifests
        ));

        let control_plane =
            Args::try_parse_from(["rusternetes", "--components", "api-server,scheduler"]).unwrap();
        assert!(should_run_manifest_applier(
            &control_plane.components,
            control_plane.disable_manifests
        ));
    }

    #[test]
    fn kubernetes_service_host_defaults_to_cluster_ip_unless_overridden() {
        assert_eq!(resolve_kubernetes_service_host(None, None), "10.96.0.1");
        assert_eq!(
            resolve_kubernetes_service_host(None, Some("10.0.0.5".into())),
            "10.0.0.5"
        );
        assert_eq!(
            resolve_kubernetes_service_host(Some("api.internal".into()), Some("10.0.0.5".into())),
            "api.internal"
        );
    }
}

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
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info, Level};

mod backup;
mod cri_api;
mod dns;
#[cfg(feature = "store-raft")]
mod store_replica;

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

    /// CA of the etcd servers (PEM). Connects to https:// endpoints with a client certificate.
    #[cfg(feature = "etcd-tls")]
    #[arg(long, requires_all = ["etcd_certfile", "etcd_keyfile"])]
    etcd_cafile: Option<String>,

    /// Client certificate for etcd (PEM).
    #[cfg(feature = "etcd-tls")]
    #[arg(long, requires = "etcd_cafile")]
    etcd_certfile: Option<String>,

    /// Key of --etcd-certfile (PEM).
    #[cfg(feature = "etcd-tls")]
    #[arg(long, requires = "etcd_cafile")]
    etcd_keyfile: Option<String>,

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
        requires_all = [
            "tls_cert_file",
            "tls_key_file",
            "client_ca_file",
            "api_server_url",
            "kubelet_client_cert_file",
            "kubelet_client_key_file"
        ],
        conflicts_with = "components"
    )]
    worker_only: bool,

    /// HTTPS port for worker CRI requests (separate from kubelet metrics).
    #[arg(long, default_value_t = 10255)]
    cri_proxy_port: u16,

    /// API server base URL for kubelet TokenRequest calls (required in --worker-only mode;
    /// defaults to the local API server in all-in-one mode).
    #[arg(long)]
    api_server_url: Option<String>,

    /// Client certificate for API server requests to remote worker CRI endpoints and
    /// worker kubelet TokenRequest authentication.
    #[arg(long, requires_all = ["kubelet_client_key_file", "client_ca_file"])]
    kubelet_client_cert_file: Option<String>,

    /// Client private key for API server requests to remote worker CRI endpoints and
    /// worker kubelet TokenRequest authentication.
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
    /// (`--storage-backend etcd --etcd-servers http://<this>`). Plaintext,
    /// unless --serve-etcd-cert-file is given.
    #[arg(long)]
    serve_etcd: Option<String>,

    /// Certificate of --serve-etcd (PEM). Only clients with a certificate from
    /// --serve-etcd-client-ca-file can connect.
    #[cfg(feature = "etcd-tls")]
    #[arg(long, requires_all = ["serve_etcd", "serve_etcd_key_file", "serve_etcd_client_ca_file"])]
    serve_etcd_cert_file: Option<String>,

    /// Key of --serve-etcd-cert-file (PEM).
    #[cfg(feature = "etcd-tls")]
    #[arg(long, requires = "serve_etcd_cert_file")]
    serve_etcd_key_file: Option<String>,

    /// CA of the clients of --serve-etcd (PEM).
    #[cfg(feature = "etcd-tls")]
    #[arg(long, requires = "serve_etcd_cert_file")]
    serve_etcd_client_ca_file: Option<String>,

    /// Limit a client of --serve-etcd to what its certificate says:
    /// `O=system:masters` may do everything, `CN=system:node:<name>` what the
    /// kubelet of that node needs, any other nothing. Without it, every client
    /// with a certificate may do everything.
    #[cfg(feature = "etcd-tls")]
    #[arg(long, requires = "serve_etcd_cert_file")]
    serve_etcd_node_authz: bool,

    #[cfg(feature = "store-raft")]
    #[command(flatten)]
    store_replica: store_replica::StoreReplicaArgs,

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
    rusternetes_common::tls::ensure_crypto_provider();
    // Built by hand rather than with `#[tokio::main]` so the worker threads get
    // a stack large enough for the kubelet's pod sync path — see
    // `worker_stack_size`. Everything else matches what the macro expands to.
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(rusternetes_common::async_runtime::worker_stack_size())
        .build()?
        .block_on(run())
}

async fn supervise_component<F>(name: &str, mut run: impl FnMut() -> F)
where
    F: Future<Output = Result<()>>,
{
    while let Err(e) = run().await {
        error!("{name} failed: {e:#}; retrying in 1s");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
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
    // --- The store as a Raft replica, before the components connect to it ---
    #[cfg(feature = "store-raft")]
    let store_replica = args.store_replica.enabled();
    #[cfg(not(feature = "store-raft"))]
    let store_replica = false;
    #[cfg(feature = "store-raft")]
    if store_replica {
        ensure!(
            args.storage_backend == "etcd",
            "--store-raft-id needs --storage-backend etcd"
        );
        let addr = args.serve_etcd.as_deref().unwrap_or_default();
        let options = serve_etcd_options(&args, addr)?;
        args.store_replica.start(addr, options).await?;
    }

    let storage_config = match args.storage_backend.as_str() {
        #[cfg(feature = "redb")]
        "redb" => {
            info!("Using embedded redb storage at: {}", args.data_dir);
            StorageConfig::Redb {
                path: args.data_dir.clone(),
            }
        }
        #[cfg(feature = "sqlite")]
        "sqlite" => {
            info!("Storage: SQLite at {}", args.data_dir);
            StorageConfig::Sqlite {
                path: args.data_dir.clone(),
            }
        }
        "etcd" => {
            let endpoints: Vec<String> = args
                .etcd_servers
                .split(',')
                .map(|s| s.trim().to_string())
                .collect();
            info!("Storage: etcd at {:?}", endpoints);
            etcd_config(&args, endpoints)
        }
        #[cfg(feature = "redis")]
        "redis" => {
            info!("Storage: Redis at {}", args.redis_url);
            StorageConfig::Redis {
                url: args.redis_url.clone(),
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
    if let Some(addr) = args.serve_etcd.clone().filter(|_| !store_replica) {
        #[cfg(feature = "redb")]
        {
            let StorageBackend::Redb(redb) = storage.as_ref() else {
                anyhow::bail!("--serve-etcd needs --storage-backend redb");
            };
            let store = redb.store().clone();
            let listener = tokio::net::TcpListener::bind(&addr).await?;
            info!("Serving the embedded store as etcd v3 on {}", addr);
            let opts = serve_etcd_options(&args, &addr)?;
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
    let worker_client = if on("api-server") && args.runtime.container_runtime == RuntimeKind::Crio {
        args.kubelet_client_cert_file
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
            .transpose()?
    } else {
        None
    };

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
    let sched_interval = args.scheduler_interval;
    if on("scheduler") {
        tokio::spawn(supervise_component("Scheduler", move || {
            let sched_config = rusternetes_scheduler::SchedulerConfig {
                interval: sched_interval,
            };
            rusternetes_scheduler::run(sched_storage.clone(), sched_config)
        }));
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
        tokio::spawn(supervise_component("Controller manager", move || {
            rusternetes_controller_manager::run(cm_storage.clone(), cm_config.clone())
        }));
    }

    // --- Kubelet ---
    let kubelet_storage = storage.clone();
    let api_server_url = args
        .api_server_url
        .clone()
        .or_else(|| on("api-server").then(|| local_api_server_url(&args.bind_address, args.tls)));
    let (client_cert_file, client_key_file) = match (
        &args.kubelet_client_cert_file,
        &args.kubelet_client_key_file,
    ) {
        (Some(c), Some(k)) => (Some(c.clone()), Some(k.clone())),
        _ => args
            .client_ca_file
            .as_deref()
            .map(discover_sibling_client_identity)
            .unwrap_or((None, None)),
    };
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
        api_server_url,
        ca_cert_file: args.client_ca_file,
        client_cert_file,
        client_key_file,
    };
    let kubelet_handle = if on("kubelet") {
        Some(tokio::spawn(supervise_component("Kubelet", move || {
            let storage = kubelet_storage.clone();
            let config = kubelet_config.clone();
            let backend = local_cri.clone();
            async move {
                if let Some(backend) = backend {
                    rusternetes_kubelet::run_with_backend(storage, config, backend).await
                } else {
                    rusternetes_kubelet::run(storage, config).await
                }
            }
        })))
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
            on("api-server") || on("kubelet"),
            "--kubelet-client-cert-file requires the api-server or kubelet component"
        );
    }

    let remote_worker_cri_client =
        on("api-server") && !on("kubelet") && args.kubelet_client_cert_file.is_some();
    if serve_worker_cri
        || remote_worker_cri_client
        || (on("api-server")
            && args.kubelet_client_cert_file.is_some()
            && args.runtime.container_runtime == RuntimeKind::Crio)
    {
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

fn discover_sibling_client_identity(ca_path: &str) -> (Option<String>, Option<String>) {
    let Some(dir) = std::path::Path::new(ca_path).parent() else {
        return (None, None);
    };
    for (c, k) in [
        ("client.crt", "client.key"),
        ("kubelet-client.crt", "kubelet-client.key"),
    ] {
        let cert = dir.join(c);
        let key = dir.join(k);
        if cert.is_file() && key.is_file() {
            return (
                Some(cert.to_string_lossy().into_owned()),
                Some(key.to_string_lossy().into_owned()),
            );
        }
    }
    (None, None)
}

fn local_api_server_url(bind_address: &str, tls: bool) -> String {
    let scheme = if tls { "https" } else { "http" };
    let host_port = match bind_address.parse::<std::net::SocketAddr>() {
        Ok(std::net::SocketAddr::V4(v4)) => {
            let ip = if v4.ip().is_unspecified() {
                "127.0.0.1".to_string()
            } else {
                v4.ip().to_string()
            };
            format!("{ip}:{}", v4.port())
        }
        Ok(std::net::SocketAddr::V6(v6)) => {
            let ip = if v6.ip().is_unspecified() {
                "::1".to_string()
            } else {
                v6.ip().to_string()
            };
            format!("[{ip}]:{}", v6.port())
        }
        Err(_) => bind_address.to_string(),
    };
    format!("{scheme}://{host_port}")
}

fn etcd_config(_args: &Args, endpoints: Vec<String>) -> StorageConfig {
    #[cfg(feature = "etcd-tls")]
    if let (Some(ca), Some(cert), Some(key)) = (
        &_args.etcd_cafile,
        &_args.etcd_certfile,
        &_args.etcd_keyfile,
    ) {
        let files = rusternetes_storage::EtcdTlsFiles {
            ca: ca.clone(),
            cert: cert.clone(),
            key: key.clone(),
        };
        return StorageConfig::EtcdTls { endpoints, files };
    }
    StorageConfig::Etcd { endpoints }
}

#[cfg(feature = "redb")]
fn serve_etcd_options(_args: &Args, addr: &str) -> Result<tunnr_etcd::server::ServeOptions> {
    #[cfg(feature = "etcd-tls")]
    if let (Some(cert), Some(key), Some(ca)) = (
        &_args.serve_etcd_cert_file,
        &_args.serve_etcd_key_file,
        &_args.serve_etcd_client_ca_file,
    ) {
        use anyhow::Context;
        rusternetes_common::tls::ensure_crypto_provider();
        let read = |path: &str| std::fs::read(path).with_context(|| path.to_string());
        return Ok(tunnr_etcd::server::ServeOptions {
            client_url: format!("https://{addr}"),
            tls: Some(tunnr_etcd::server::ServeTls {
                cert_pem: read(cert)?,
                key_pem: read(key)?,
                client_ca_pem: read(ca)?,
            }),
            node_authz: _args
                .serve_etcd_node_authz
                .then(tunnr_etcd::server::NodeAuthz::default),
            ..Default::default()
        });
    }
    Ok(tunnr_etcd::server::ServeOptions {
        client_url: format!("http://{addr}"),
        ..Default::default()
    })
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
            "--api-server-url",
            "https://192.168.122.10:6443",
            "--kubelet-client-cert-file",
            "kubelet-client.crt",
            "--kubelet-client-key-file",
            "kubelet-client.key",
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
            "--api-server-url",
            "https://192.168.122.10:6443",
            "--kubelet-client-cert-file",
            "kubelet-client.crt",
            "--kubelet-client-key-file",
            "kubelet-client.key",
        ])
        .unwrap();
        let serve_worker_cri = resolve_and_validate_worker_cri(&mut args).unwrap();

        assert!(args.worker_only);
        assert!(serve_worker_cri);
        assert_eq!(args.cri_proxy_port, 10255);
        assert_eq!(
            args.api_server_url.as_deref(),
            Some("https://192.168.122.10:6443")
        );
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

    #[tokio::test]
    async fn container_runtime_token_requester_passes_api_server_token_review() {
        use axum_server::tls_rustls::RustlsConfig;
        use rusternetes_api_server::{
            middleware::ClientIdentityAcceptor, router::build_router, state::ApiServerState,
        };
        use rusternetes_common::{
            auth::TokenManager,
            authz::RBACAuthorizer,
            observability::MetricsRegistry,
            resources::{Node, Pod, ServiceAccount},
            tls::TlsConfig,
        };
        use rusternetes_kubelet::{
            backend::{
                BackendStream, ContainerBackend, ContainerConfig, ContainerInspect,
                ContainerSummary, CreateExecOptions, ImageInspect, ListContainersOptions,
                LogOutput, LogsOptions, PullProgress, RemoveContainerOptions, StartExecResults,
                StatsOptions, StopContainerOptions, UpdateContainerOptions,
            },
            runtime::{ContainerRuntime, TokenRequester},
        };
        use rusternetes_storage::{Storage, StorageBackend};
        use serde_json::{json, Value};
        use std::{sync::Arc, time::Duration};

        struct DummyBackend;

        #[async_trait::async_trait]
        impl ContainerBackend for DummyBackend {
            fn manages_pod_network(&self) -> bool {
                true
            }
            async fn version_identity(&self) -> anyhow::Result<String> {
                Ok("cri-o://dummy".to_string())
            }
            async fn inspect_image(&self, _image: &str) -> anyhow::Result<ImageInspect> {
                Ok(ImageInspect::default())
            }
            fn pull_image<'a>(&'a self, _image: &'a str) -> BackendStream<'a, PullProgress> {
                Box::pin(futures::stream::empty())
            }
            async fn create_container(
                &self,
                _name: &str,
                _config: ContainerConfig,
            ) -> anyhow::Result<String> {
                Ok("id".to_string())
            }
            async fn start_container(&self, _name: &str) -> anyhow::Result<()> {
                Ok(())
            }
            async fn stop_container(
                &self,
                _name: &str,
                _options: StopContainerOptions,
            ) -> anyhow::Result<()> {
                Ok(())
            }
            async fn remove_container(
                &self,
                _name: &str,
                _options: RemoveContainerOptions,
            ) -> anyhow::Result<()> {
                Ok(())
            }
            async fn list_containers(
                &self,
                _options: ListContainersOptions,
            ) -> anyhow::Result<Vec<ContainerSummary>> {
                Ok(vec![])
            }
            async fn inspect_container(&self, _name: &str) -> anyhow::Result<ContainerInspect> {
                anyhow::bail!("not found")
            }
            async fn update_container(
                &self,
                _name: &str,
                _options: UpdateContainerOptions,
            ) -> anyhow::Result<()> {
                Ok(())
            }
            fn logs<'a>(
                &'a self,
                _name: &'a str,
                _options: LogsOptions,
            ) -> BackendStream<'a, LogOutput> {
                Box::pin(futures::stream::empty())
            }
            fn stats<'a>(
                &'a self,
                _name: &'a str,
                _options: StatsOptions,
            ) -> BackendStream<'a, rusternetes_kubelet::backend::ContainerStats> {
                Box::pin(futures::stream::empty())
            }
            async fn create_exec(
                &self,
                _container: &str,
                _config: CreateExecOptions,
            ) -> anyhow::Result<String> {
                Ok("exec".to_string())
            }
            async fn start_exec(&self, _exec_id: &str) -> anyhow::Result<StartExecResults> {
                anyhow::bail!("unused")
            }
            async fn inspect_exec(
                &self,
                _exec_id: &str,
            ) -> anyhow::Result<rusternetes_kubelet::backend::ExecInspect> {
                anyhow::bail!("unused")
            }
            fn download_from_container<'a>(
                &'a self,
                _name: &'a str,
                _path: &'a str,
            ) -> BackendStream<'a, Vec<u8>> {
                Box::pin(futures::stream::empty())
            }
            async fn list_volumes(&self) -> anyhow::Result<Vec<String>> {
                Ok(vec![])
            }
            async fn remove_volume(&self, _name: &str) -> anyhow::Result<()> {
                Ok(())
            }
        }

        let storage = Arc::new(StorageBackend::new_memory());
        let mut account = ServiceAccount::new("default", "default");
        account.metadata.uid = "sa-uid-e2e".into();
        storage
            .create("/registry/serviceaccounts/default/default", &account)
            .await
            .unwrap();

        let node: Node = serde_json::from_value(json!({
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {"name": "node-2", "uid": "node-2-uid-e2e"}
        }))
        .unwrap();
        storage
            .create("/registry/nodes/node-2", &node)
            .await
            .unwrap();

        let pod: Pod = serde_json::from_value(json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "worker-e2e-pod", "namespace": "default", "uid": "pod-uid-e2e"},
            "spec": {
                "nodeName": "node-2",
                "serviceAccountName": "default",
                "containers": [{"name": "app", "image": "example"}],
                "volumes": [{
                    "name": "kube-api-access-e2e",
                    "projected": {
                        "sources": [{
                            "serviceAccountToken": {
                                "path": "token",
                                "expirationSeconds": 3600
                            }
                        }]
                    }
                }]
            }
        }))
        .unwrap();
        storage
            .create("/registry/pods/default/worker-e2e-pod", &pod)
            .await
            .unwrap();

        // API server uses its own unique ES256 keypair
        let api_key = rcgen::KeyPair::generate().unwrap().serialize_pem();
        let api_tm = Arc::new(TokenManager::new_es256(api_key.as_bytes()).unwrap());
        let state = Arc::new(
            ApiServerState::new(
                storage.clone(),
                api_tm,
                Arc::new(RBACAuthorizer::new(storage.clone())),
                Arc::new(MetricsRegistry::new()),
                false,
            )
            .with_tls_credentials_required(true),
        );
        let router = build_router(state, None);

        // Generate mTLS CA, server cert, and worker client cert (CN=system:node:node-2, O=system:nodes)
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let mut ca_params = rcgen::CertificateParams::default();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();

        let server_key = rcgen::KeyPair::generate().unwrap();
        let server_cert = rcgen::CertificateParams::new(vec!["127.0.0.1".into()])
            .unwrap()
            .signed_by(&server_key, &ca_cert, &ca_key)
            .unwrap();

        let worker_key = rcgen::KeyPair::generate().unwrap();
        let mut worker_params = rcgen::CertificateParams::default();
        let mut dn = rcgen::DistinguishedName::new();
        dn.push(rcgen::DnType::CommonName, "system:node:node-2");
        dn.push(rcgen::DnType::OrganizationName, "system:nodes");
        worker_params.distinguished_name = dn;
        let worker_cert = worker_params
            .signed_by(&worker_key, &ca_cert, &ca_key)
            .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let ca_path = dir.path().join("ca.crt");
        let server_cert_path = dir.path().join("server.crt");
        let server_key_path = dir.path().join("server.key");
        let worker_cert_path = dir.path().join("worker-client.crt");
        let worker_key_path = dir.path().join("worker-client.key");

        std::fs::write(&ca_path, ca_cert.pem()).unwrap();
        std::fs::write(&server_cert_path, server_cert.pem()).unwrap();
        std::fs::write(&server_key_path, server_key.serialize_pem()).unwrap();
        std::fs::write(&worker_cert_path, worker_cert.pem()).unwrap();
        std::fs::write(&worker_key_path, worker_key.serialize_pem()).unwrap();

        let tls = TlsConfig::from_pem_files(
            server_cert_path.to_str().unwrap(),
            server_key_path.to_str().unwrap(),
        )
        .unwrap();
        let server_config = tls
            .into_mtls_server_config(ca_path.to_str().unwrap())
            .unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(
            axum_server::from_tcp(listener)
                .acceptor(ClientIdentityAcceptor::new(RustlsConfig::from_config(
                    server_config,
                )))
                .serve(router.into_make_service()),
        );

        let base_url = format!("https://{addr}");

        // Configure ContainerRuntime with TokenRequester pointing at API server (no local signing key)
        let requester = TokenRequester::new(
            base_url.clone(),
            Some(ca_path.to_str().unwrap()),
            Some(worker_cert_path.to_str().unwrap()),
            Some(worker_key_path.to_str().unwrap()),
        )
        .unwrap();

        let volumes_dir = tempfile::tempdir().unwrap();
        let runtime = ContainerRuntime::with_backend_and_token_requester(
            Arc::new(DummyBackend),
            volumes_dir.path().to_string_lossy().into_owned(),
            "10.96.0.10".to_string(),
            "cluster.local".to_string(),
            "rusternetes".to_string(),
            "10.96.0.1".to_string(),
            false,
            Some(requester),
        )
        .await
        .unwrap()
        .with_storage(storage);

        let paths = runtime.create_pod_volumes(&pod).await.unwrap();
        let mounted_token = std::fs::read_to_string(
            std::path::Path::new(&paths["kube-api-access-e2e"]).join("token"),
        )
        .unwrap();

        // Verify via POST /apis/authentication.k8s.io/v1/tokenreviews using system:masters reviewer
        let admin_key = rcgen::KeyPair::generate().unwrap();
        let mut admin_params = rcgen::CertificateParams::default();
        let mut admin_dn = rcgen::DistinguishedName::new();
        admin_dn.push(rcgen::DnType::CommonName, "kube-admin");
        admin_dn.push(rcgen::DnType::OrganizationName, "system:masters");
        admin_params.distinguished_name = admin_dn;
        let admin_cert = admin_params
            .signed_by(&admin_key, &ca_cert, &ca_key)
            .unwrap();
        let identity_pem = format!("{}\n{}", admin_cert.pem(), admin_key.serialize_pem());
        let client = reqwest::Client::builder()
            .use_rustls_tls()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .add_root_certificate(reqwest::Certificate::from_pem(ca_cert.pem().as_bytes()).unwrap())
            .identity(reqwest::Identity::from_pem(identity_pem.as_bytes()).unwrap())
            .build()
            .unwrap();

        let review: Value = client
            .post(format!(
                "{base_url}/apis/authentication.k8s.io/v1/tokenreviews"
            ))
            .json(&json!({
                "apiVersion": "authentication.k8s.io/v1",
                "kind": "TokenReview",
                "spec": {"token": mounted_token}
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();

        assert_eq!(review["status"]["authenticated"], true);
        assert_eq!(
            review["status"]["user"]["username"],
            "system:serviceaccount:default:default"
        );
        assert_eq!(review["status"]["user"]["uid"], "sa-uid-e2e");
        assert_eq!(
            review["status"]["user"]["extra"]["authentication.kubernetes.io/pod-name"],
            json!(["worker-e2e-pod"])
        );
        assert_eq!(
            review["status"]["user"]["extra"]["authentication.kubernetes.io/pod-uid"],
            json!(["pod-uid-e2e"])
        );
        assert_eq!(
            review["status"]["user"]["extra"]["authentication.kubernetes.io/node-name"],
            json!(["node-2"])
        );
        assert_eq!(
            review["status"]["user"]["extra"]["authentication.kubernetes.io/node-uid"],
            json!(["node-2-uid-e2e"])
        );

        server.abort();
    }
}

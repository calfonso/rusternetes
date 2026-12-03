use crate::admission_webhook::AdmissionWebhookManager;
use crate::ip_allocator::ClusterIPAllocator;
use crate::prometheus_client::PrometheusClient;
use crate::watch_cache::WatchCache;
use rusternetes_common::auth::{BootstrapTokenManager, TokenManager};
use rusternetes_common::authz::Authorizer;
use rusternetes_common::observability::MetricsRegistry;
use rusternetes_storage::StorageBackend;
use std::sync::Arc;

/// Shared state for the API server
pub struct ApiServerState {
    pub storage: Arc<StorageBackend>,
    pub token_manager: Arc<TokenManager>,
    pub bootstrap_token_manager: Arc<BootstrapTokenManager>,
    pub authorizer: Arc<dyn Authorizer>,
    pub metrics: Arc<MetricsRegistry>,
    pub skip_auth: bool,
    pub(crate) require_tls_credentials: bool,
    pub ip_allocator: Arc<ClusterIPAllocator>,
    pub webhook_manager: Arc<AdmissionWebhookManager<StorageBackend>>,
    pub watch_cache: Arc<WatchCache>,
    pub ca_cert_pem: Option<String>,
    pub(crate) front_proxy_identity: Option<reqwest::Identity>,
    pub prometheus_client: Option<Arc<PrometheusClient>>,
}

impl ApiServerState {
    pub fn new(
        storage: Arc<StorageBackend>,
        token_manager: Arc<TokenManager>,
        authorizer: Arc<dyn Authorizer>,
        metrics: Arc<MetricsRegistry>,
        skip_auth: bool,
    ) -> Self {
        let webhook_manager = Arc::new(AdmissionWebhookManager::new(storage.clone()));
        let watch_cache = Arc::new(WatchCache::new(storage.clone()));

        Self {
            storage,
            token_manager,
            bootstrap_token_manager: Arc::new(BootstrapTokenManager::new()),
            authorizer,
            metrics,
            skip_auth,
            require_tls_credentials: false,
            ip_allocator: Arc::new(ClusterIPAllocator::new()),
            webhook_manager,
            watch_cache,
            ca_cert_pem: None,
            front_proxy_identity: None,
            prometheus_client: None,
        }
    }

    pub fn with_tls_credentials_required(mut self, required: bool) -> Self {
        self.require_tls_credentials = required;
        self
    }

    /// Set the CA certificate PEM for distribution to service accounts
    pub fn with_ca_cert(mut self, ca_cert_pem: Option<String>) -> Self {
        if let Some(client_ca) = ca_cert_pem.as_ref() {
            match rusternetes_common::tls::FrontProxyIdentity::generate().and_then(|front_proxy| {
                let identity = reqwest::Identity::from_pem(front_proxy.identity_pem.as_bytes())?;
                Ok((identity, front_proxy.ca_pem))
            }) {
                Ok((identity, proxy_ca)) => {
                    let storage = self.storage.clone();
                    let client_ca = client_ca.clone();
                    if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                        runtime.spawn(async move {
                            for delay in [0, 1, 2, 4, 8] {
                                tokio::time::sleep(std::time::Duration::from_secs(delay)).await;
                                match crate::handlers::generic::publish_front_proxy_trust(
                                    storage.as_ref(),
                                    &client_ca,
                                    &proxy_ca,
                                )
                                .await
                                {
                                    Ok(()) => return,
                                    Err(error) => {
                                        tracing::warn!(%error, "Cannot publish aggregator trust")
                                    }
                                }
                            }
                        });
                        self.front_proxy_identity = Some(identity);
                    }
                }
                Err(error) => tracing::warn!(%error, "Cannot generate aggregator client identity"),
            }
        }
        self.ca_cert_pem = ca_cert_pem;
        self
    }

    /// Set the Prometheus client for custom metrics
    pub fn with_prometheus_client(
        mut self,
        prometheus_client: Option<Arc<PrometheusClient>>,
    ) -> Self {
        self.prometheus_client = prometheus_client;
        self
    }
}

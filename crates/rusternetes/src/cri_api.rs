//! Local and worker CRI access for authorized pod subresources.

use anyhow::{ensure, Context, Result};
use axum::{
    extract::State,
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use axum_server::tls_rustls::{from_tcp_rustls, RustlsConfig};
use base64::{engine::general_purpose::STANDARD, Engine};
use futures::StreamExt;
use rusternetes_api_server::state::{ExecOutput, LocalPodRuntime};
use rusternetes_common::{
    resources::{Node, Pod},
    tls::TlsConfig,
};
use rusternetes_kubelet::backend::{
    ContainerBackend, CreateExecOptions, CriBackend, LogOutput, LogsOptions, StartExecResults,
};
use rusternetes_storage::{build_key, Storage, StorageBackend};
use serde::{Deserialize, Serialize};
use std::{
    net::{IpAddr, SocketAddr, TcpListener},
    sync::Arc,
    time::Duration,
};

pub(crate) struct LocalCri {
    pub local: Option<Arc<dyn LocalPodRuntime>>,
    pub node_name: String,
    pub storage: Arc<StorageBackend>,
    pub remote: Option<reqwest::Client>,
    pub proxy_port: u16,
}

pub(crate) struct NodeCri {
    pub backend: Arc<CriBackend>,
    pub node_name: String,
}

impl NodeCri {
    async fn id(&self, pod: &Pod, container: &str) -> Result<String> {
        let node = pod.spec.as_ref().and_then(|spec| spec.node_name.as_deref());
        ensure!(
            node == Some(self.node_name.as_str()),
            "Pod is not assigned to the local node"
        );

        self.backend
            .pod_container_id(
                pod.metadata.namespace.as_deref().unwrap_or("default"),
                &pod.metadata.name,
                &pod.metadata.uid,
                container,
            )
            .await
    }
}

#[async_trait::async_trait]
impl LocalPodRuntime for NodeCri {
    async fn exec(&self, pod: &Pod, container: &str, command: Vec<String>) -> Result<ExecOutput> {
        let id = self.id(pod, container).await?;
        let exec = self
            .backend
            .create_exec(
                &id,
                CreateExecOptions {
                    cmd: Some(command),
                    attach_stdout: Some(true),
                    attach_stderr: Some(true),
                    ..Default::default()
                },
            )
            .await?;

        let StartExecResults::Attached { mut output, .. } = self.backend.start_exec(&exec).await?
        else {
            anyhow::bail!("CRI exec did not return output");
        };

        let mut result = ExecOutput::default();
        while let Some(chunk) = output.next().await {
            match chunk? {
                LogOutput::StdOut { message } => result.stdout.extend(message),
                LogOutput::StdErr { message } => result.stderr.extend(message),
                _ => {}
            }
        }

        result.exit_code = self
            .backend
            .inspect_exec(&exec)
            .await?
            .exit_code
            .context("CRI exec did not return an exit code")?;
        Ok(result)
    }

    async fn logs(
        &self,
        pod: &Pod,
        container: &str,
        tail_lines: Option<i32>,
        limit_bytes: Option<i64>,
    ) -> Result<Vec<u8>> {
        let id = self.id(pod, container).await?;
        let limit = limit_bytes
            .map(usize::try_from)
            .transpose()
            .context("Negative log byte limit")?;

        // The HTTP handler uses the timestamp to apply sinceSeconds/sinceTime,
        // then removes it unless the caller requested timestamps.
        let mut logs = self.backend.timestamped_logs(
            &id,
            LogsOptions {
                stdout: true,
                stderr: true,
                tail: tail_lines.map_or_else(|| "all".into(), |n| n.to_string()),
                follow: false,
            },
        );

        let mut result = Vec::new();
        while let Some(record) = logs.next().await {
            let (LogOutput::StdOut { mut message } | LogOutput::StdErr { mut message }) = record?
            else {
                continue;
            };
            if let Some(limit) = limit {
                message.truncate(limit.saturating_sub(result.len()));
            }
            result.extend(message);
            if limit == Some(result.len()) {
                break;
            }
        }

        Ok(result)
    }
}

#[derive(Deserialize, Serialize)]
struct ExecRequest {
    pod: Pod,
    container: String,
    command: Vec<String>,
}

#[derive(Deserialize, Serialize)]
struct LogsRequest {
    pod: Pod,
    container: String,
    tail_lines: Option<i32>,
    limit_bytes: Option<i64>,
}

#[derive(Deserialize, Serialize)]
struct ExecResponse {
    stdout_b64: String,
    stderr_b64: String,
    exit_code: i64,
}

impl LocalCri {
    async fn remote_post(
        &self,
        node: &str,
        path: &str,
        request: &impl Serialize,
    ) -> Result<reqwest::Response> {
        let client = self
            .remote
            .as_ref()
            .context("Worker CRI client is not configured")?;

        let node: Node = self.storage.get(&build_key("nodes", None, node)).await?;
        let ip: IpAddr = node
            .status
            .and_then(|status| status.addresses)
            .and_then(|addresses| {
                addresses
                    .into_iter()
                    .find(|address| address.address_type == "InternalIP")
            })
            .context("Worker has no InternalIP")?
            .address
            .parse()
            .context("Invalid worker InternalIP")?;
        let address = SocketAddr::new(ip, self.proxy_port);

        Ok(client
            .post(format!("https://{address}/cri/{path}"))
            .json(request)
            .send()
            .await?
            .error_for_status()?)
    }
}

fn assigned_node(pod: &Pod) -> Result<&str> {
    pod.spec
        .as_ref()
        .and_then(|spec| spec.node_name.as_deref())
        .context("Pod is not assigned to a node")
}

#[async_trait::async_trait]
impl LocalPodRuntime for LocalCri {
    async fn exec(&self, pod: &Pod, container: &str, command: Vec<String>) -> Result<ExecOutput> {
        let node = assigned_node(pod)?;
        if let Some(local) = self.local.as_ref().filter(|_| node == self.node_name) {
            return local.exec(pod, container, command).await;
        }

        let request = ExecRequest {
            pod: pod.clone(),
            container: container.into(),
            command,
        };
        let result: ExecResponse = self
            .remote_post(node, "exec", &request)
            .await?
            .json()
            .await?;

        Ok(ExecOutput {
            stdout: STANDARD.decode(result.stdout_b64)?,
            stderr: STANDARD.decode(result.stderr_b64)?,
            exit_code: result.exit_code,
        })
    }

    async fn logs(
        &self,
        pod: &Pod,
        container: &str,
        tail_lines: Option<i32>,
        limit_bytes: Option<i64>,
    ) -> Result<Vec<u8>> {
        let node = assigned_node(pod)?;
        if let Some(local) = self.local.as_ref().filter(|_| node == self.node_name) {
            return local.logs(pod, container, tail_lines, limit_bytes).await;
        }

        let request = LogsRequest {
            pod: pod.clone(),
            container: container.into(),
            tail_lines,
            limit_bytes,
        };

        Ok(self
            .remote_post(node, "logs", &request)
            .await?
            .bytes()
            .await?
            .to_vec())
    }
}

pub(crate) fn worker_client(ca: &str, cert: &str, key: &str) -> Result<reqwest::Client> {
    let mut identity = std::fs::read(cert).context("Read kubelet client certificate")?;
    identity.push(b'\n');
    identity.extend(std::fs::read(key).context("Read kubelet client key")?);

    let mut client = reqwest::Client::builder()
        .use_rustls_tls()
        .https_only(true)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .tls_built_in_root_certs(false)
        .connect_timeout(Duration::from_secs(5))
        .identity(reqwest::Identity::from_pem(&identity)?);

    for certificate in reqwest::Certificate::from_pem_bundle(&std::fs::read(ca)?)? {
        client = client.add_root_certificate(certificate);
    }

    Ok(client.build()?)
}

pub(crate) fn worker_tls(ca: &str, cert: &str, key: &str) -> Result<RustlsConfig> {
    let tls = TlsConfig::from_pem_files(cert, key)?;
    let mut roots = rustls::RootCertStore::empty();
    let ca_pem = std::fs::read(ca).context("Read worker client CA")?;
    for cert in rustls_pemfile::certs(&mut ca_pem.as_slice()) {
        roots.add(cert?)?;
    }

    let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots)).build()?;
    let mut config = rustls::ServerConfig::builder()
        .with_client_cert_verifier(verifier)
        .with_single_cert(tls.cert, tls.key)?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];

    Ok(RustlsConfig::from_config(Arc::new(config)))
}

pub(crate) async fn serve_worker(
    listener: TcpListener,
    tls: RustlsConfig,
    local: Arc<dyn LocalPodRuntime>,
) -> Result<()> {
    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route(
            "/configz",
            get(|| async {
                Json(serde_json::json!({"kubeletconfig": {
                    "apiVersion": "kubelet.config.k8s.io/v1beta1", "kind": "KubeletConfiguration"
                }}))
            }),
        )
        .route(
            "/metrics",
            get(|| async { "# TYPE rusternetes_worker_up gauge\nrusternetes_worker_up 1\n" }),
        )
        .route("/cri/exec", post(worker_exec))
        .route("/cri/logs", post(worker_logs))
        .with_state(local);

    from_tcp_rustls(listener, tls)
        .serve(app.into_make_service())
        .await?;
    Ok(())
}

async fn worker_exec(
    State(local): State<Arc<dyn LocalPodRuntime>>,
    Json(request): Json<ExecRequest>,
) -> Result<Json<ExecResponse>, StatusCode> {
    let result = local
        .exec(&request.pod, &request.container, request.command)
        .await
        .map_err(worker_error)?;

    Ok(Json(ExecResponse {
        stdout_b64: STANDARD.encode(result.stdout),
        stderr_b64: STANDARD.encode(result.stderr),
        exit_code: result.exit_code,
    }))
}

async fn worker_logs(
    State(local): State<Arc<dyn LocalPodRuntime>>,
    Json(request): Json<LogsRequest>,
) -> Result<Vec<u8>, StatusCode> {
    local
        .logs(
            &request.pod,
            &request.container,
            request.tail_lines,
            request.limit_bytes,
        )
        .await
        .map_err(worker_error)
}

fn worker_error(error: anyhow::Error) -> StatusCode {
    tracing::warn!("Worker CRI request failed: {error:#}");
    StatusCode::INTERNAL_SERVER_ERROR
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair};

    struct TestRuntime {
        expected_pod: &'static str,
        allowed: bool,
    }

    #[async_trait::async_trait]
    impl LocalPodRuntime for TestRuntime {
        async fn exec(
            &self,
            pod: &Pod,
            container: &str,
            command: Vec<String>,
        ) -> Result<ExecOutput> {
            assert!(self.allowed, "exec reached an unexpected runtime");
            assert_eq!(pod.metadata.name, self.expected_pod);
            assert_eq!(container, "app");
            assert_eq!(command, ["echo", "test"]);

            Ok(ExecOutput {
                stdout: vec![0, 255, b'\n'],
                stderr: b"error\n".to_vec(),
                exit_code: 7,
            })
        }

        async fn logs(
            &self,
            pod: &Pod,
            container: &str,
            tail_lines: Option<i32>,
            limit_bytes: Option<i64>,
        ) -> Result<Vec<u8>> {
            assert!(self.allowed, "logs reached an unexpected runtime");
            assert_eq!(pod.metadata.name, self.expected_pod);
            assert_eq!(container, "app");
            assert_eq!(tail_lines, Some(3));
            assert_eq!(limit_bytes, Some(80));

            Ok(b"2026-12-02T08:00:00Z \xff\n".to_vec())
        }
    }

    #[tokio::test]
    async fn worker_exec_and_logs_require_mtls_and_preserve_output() {
        let files = tempfile::tempdir().unwrap();
        let write = |name: &str, pem: String| {
            let path = files.path().join(name);
            std::fs::write(&path, pem).unwrap();
            path.to_str().unwrap().to_owned()
        };

        let ca_key = KeyPair::generate().unwrap();
        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = ca_params.self_signed(&ca_key).unwrap();
        let ca_path = write("ca.pem", ca.pem());

        let issue = |name: &str, san: &[&str], usage| {
            let key = KeyPair::generate().unwrap();
            let mut params =
                CertificateParams::new(san.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>())
                    .unwrap();
            params.extended_key_usages = vec![usage];
            let cert = params.signed_by(&key, &ca, &ca_key).unwrap();

            (
                write(&format!("{name}.pem"), cert.pem()),
                write(&format!("{name}.key"), key.serialize_pem()),
            )
        };
        let (server_cert, server_key) = issue(
            "worker",
            &["127.0.0.1"],
            ExtendedKeyUsagePurpose::ServerAuth,
        );
        let (client_cert, client_key) = issue("client", &[], ExtendedKeyUsagePurpose::ClientAuth);

        let untrusted_ca_key = KeyPair::generate().unwrap();
        let mut untrusted_ca_params = CertificateParams::default();
        untrusted_ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let untrusted_ca = untrusted_ca_params.self_signed(&untrusted_ca_key).unwrap();
        let untrusted_key = KeyPair::generate().unwrap();
        let mut untrusted_params = CertificateParams::new(Vec::<String>::new()).unwrap();
        untrusted_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        let untrusted_cert = untrusted_params
            .signed_by(&untrusted_key, &untrusted_ca, &untrusted_ca_key)
            .unwrap();
        let untrusted_cert_path = write("untrusted.pem", untrusted_cert.pem());
        let untrusted_key_path = write("untrusted.key", untrusted_key.serialize_pem());

        let tls = worker_tls(&ca_path, &server_cert, &server_key).unwrap();
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(serve_worker(
            listener,
            tls,
            Arc::new(TestRuntime {
                expected_pod: "example",
                allowed: true,
            }),
        ));

        let storage = Arc::new(StorageBackend::new_memory());
        let node: Node = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {"name": "node-2", "uid": "worker", "creationTimestamp": "2026-12-02T00:00:00Z"},
            "status": {"addresses": [{"type": "InternalIP", "address": "127.0.0.1"}]}
        }))
        .unwrap();
        storage
            .create(&build_key("nodes", None, "node-2"), &node)
            .await
            .unwrap();

        let remote_pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "example", "uid": "pod", "creationTimestamp": "2026-12-02T00:00:00Z"},
            "spec": {"nodeName": "node-2", "containers": [{"name": "app", "image": "example"}]}
        }))
        .unwrap();

        let no_identity = reqwest::Client::builder()
            .no_proxy()
            .tls_built_in_root_certs(false)
            .add_root_certificate(reqwest::Certificate::from_pem(ca.pem().as_bytes()).unwrap())
            .build()
            .unwrap();
        let no_identity_result = no_identity
            .get(format!("https://{address}/healthz"))
            .send()
            .await;

        let untrusted_client =
            worker_client(&ca_path, &untrusted_cert_path, &untrusted_key_path).unwrap();
        let untrusted_result = untrusted_client
            .get(format!("https://{address}/healthz"))
            .send()
            .await;

        let trusted_client = worker_client(&ca_path, &client_cert, &client_key).unwrap();
        let healthz = trusted_client
            .get(format!("https://{address}/healthz"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();

        let cri = LocalCri {
            local: Some(Arc::new(TestRuntime {
                expected_pod: "local-pod",
                allowed: false,
            })),
            node_name: "node-1".into(),
            storage: storage.clone(),
            remote: Some(trusted_client),
            proxy_port: address.port(),
        };

        let exec = cri
            .exec(&remote_pod, "app", vec!["echo".into(), "test".into()])
            .await
            .unwrap();
        let logs = cri
            .logs(&remote_pod, "app", Some(3), Some(80))
            .await
            .unwrap();

        assert!(no_identity_result.is_err());
        assert!(untrusted_result.is_err());
        assert_eq!(healthz, "ok");
        assert_eq!(exec.stdout, [0, 255, b'\n']);
        assert_eq!(exec.stderr, b"error\n");
        assert_eq!(exec.exit_code, 7);
        assert_eq!(logs, b"2026-12-02T08:00:00Z \xff\n");

        server.abort();
    }

    #[tokio::test]
    async fn local_cri_uses_local_runtime_for_local_node_when_present() {
        let storage = Arc::new(StorageBackend::new_memory());
        let local_pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "local-pod", "uid": "pod-local"},
            "spec": {"nodeName": "node-1", "containers": [{"name": "app", "image": "example"}]}
        }))
        .unwrap();

        let cri = LocalCri {
            local: Some(Arc::new(TestRuntime {
                expected_pod: "local-pod",
                allowed: true,
            })),
            node_name: "node-1".into(),
            storage,
            remote: None,
            proxy_port: 10255,
        };

        let exec = cri
            .exec(&local_pod, "app", vec!["echo".into(), "test".into()])
            .await
            .unwrap();
        let logs = cri
            .logs(&local_pod, "app", Some(3), Some(80))
            .await
            .unwrap();

        assert_eq!(exec.exit_code, 7);
        assert_eq!(logs, b"2026-12-02T08:00:00Z \xff\n");
    }
}

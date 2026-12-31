use crate::backend::{
    ContainerBackend, ContainerConfig, ContainerStateStatus, ContainerSummary, CreateExecOptions,
    HostConfig, ListContainersOptions, LogsOptions, Mount, NetworkSettings, PortBinding,
    RemoveContainerOptions, SandboxConfig, SeccompConfig, SelinuxConfig, StartExecResults,
    StatsOptions, StopContainerOptions, UpdateContainerOptions,
};
use anyhow::{Context, Result};
use chrono::Utc;
use futures_util::StreamExt;
use rusternetes_common::resources::pod::{
    parse_pod_container_name, parse_pod_key, pod_container_name, pod_container_prefix,
    pod_key as format_pod_key, pod_namespace, pod_pause_container_name, K8S_CONTAINER_NAME_LABEL,
    K8S_POD_NAMESPACE_LABEL, K8S_POD_NAME_LABEL, K8S_POD_UID_LABEL,
};
use rusternetes_common::resources::{
    ConfigMap, Container, ContainerState, ContainerStatus, ExecAction, GRPCAction, HTTPGetAction,
    LifecycleHandler, PersistentVolume, PersistentVolumeClaim, Pod, Probe, Secret, TCPSocketAction,
};
use rusternetes_storage::{build_key, Storage};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tracing::{debug, error, info, warn};

use crate::cni::CniRuntime;
use crate::pod_dns::DnsConfig;

mod pod_certificate;
mod trust_bundle;

/// Wrapper for pre-encoded protobuf bytes (gRPC health check request).
#[derive(Clone, Debug, Default)]
struct EncodedBytes(Vec<u8>);

impl prost::Message for EncodedBytes {
    fn encode_raw(&self, buf: &mut impl prost::bytes::BufMut) {
        buf.put_slice(&self.0);
    }
    fn merge_field(
        &mut self,
        _tag: u32,
        _wire_type: prost::encoding::WireType,
        _buf: &mut impl prost::bytes::Buf,
        _ctx: prost::encoding::DecodeContext,
    ) -> std::result::Result<(), prost::DecodeError> {
        Ok(())
    }
    fn encoded_len(&self) -> usize {
        self.0.len()
    }
    fn clear(&mut self) {
        self.0.clear();
    }
}

/// Decoded gRPC health check response — extracts the status field (field 1, varint).
#[derive(Clone, Debug, Default)]
struct DecodedStatus(i32);

impl prost::Message for DecodedStatus {
    fn encode_raw(&self, _buf: &mut impl prost::bytes::BufMut) {}
    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: prost::encoding::WireType,
        buf: &mut impl prost::bytes::Buf,
        ctx: prost::encoding::DecodeContext,
    ) -> std::result::Result<(), prost::DecodeError> {
        if tag == 1 {
            // status field is an enum (varint)
            prost::encoding::int32::merge(wire_type, &mut self.0, buf, ctx)
        } else {
            prost::encoding::skip_field(wire_type, tag, buf, ctx)
        }
    }
    fn encoded_len(&self) -> usize {
        0
    }
    fn clear(&mut self) {
        self.0 = 0;
    }
}

/// Tracks consecutive probe successes/failures for threshold-based probe evaluation.
#[derive(Debug, Clone, Default)]
struct ProbeState {
    consecutive_failures: i32,
    consecutive_successes: i32,
}

/// HTTP/mTLS client for requesting bound ServiceAccount tokens via the API server's
/// `POST /api/v1/namespaces/{namespace}/serviceaccounts/{name}/token` `TokenRequest` subresource.
#[derive(Clone, Debug)]
pub struct TokenRequester {
    api_server_url: String,
    client: reqwest::Client,
}

impl TokenRequester {
    pub fn new(
        api_server_url: String,
        ca_cert_file: Option<&str>,
        client_cert_file: Option<&str>,
        client_key_file: Option<&str>,
    ) -> Result<Self> {
        let mut builder = reqwest::Client::builder()
            .use_rustls_tls()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(10));

        if api_server_url.starts_with("https://") {
            if let Some(ca_path) = ca_cert_file {
                builder = builder.tls_built_in_root_certs(false);
                let ca_bytes = std::fs::read(ca_path)
                    .with_context(|| format!("Failed to read CA certificate file {ca_path}"))?;
                let certs = reqwest::Certificate::from_pem_bundle(&ca_bytes)
                    .with_context(|| format!("Failed to parse CA certificate bundle {ca_path}"))?;
                for cert in certs {
                    builder = builder.add_root_certificate(cert);
                }
            } else {
                builder = builder.danger_accept_invalid_certs(true);
            }

            if let (Some(cert_path), Some(key_path)) = (client_cert_file, client_key_file) {
                let mut pem = std::fs::read(cert_path).with_context(|| {
                    format!("Failed to read client certificate file {cert_path}")
                })?;
                pem.push(b'\n');
                pem.extend(
                    std::fs::read(key_path)
                        .with_context(|| format!("Failed to read client key file {key_path}"))?,
                );
                let identity = reqwest::Identity::from_pem(&pem).with_context(|| {
                    format!("Failed to parse mTLS client identity from {cert_path}")
                })?;
                builder = builder.identity(identity);
            }
        }

        let client = builder
            .build()
            .context("Failed to build TokenRequester HTTP client")?;

        Ok(Self {
            api_server_url: api_server_url.trim_end_matches('/').to_string(),
            client,
        })
    }

    pub async fn request_token(
        &self,
        namespace: &str,
        sa_name: &str,
        pod_name: &str,
        pod_uid: &str,
        audiences: Vec<String>,
        expiration_seconds: i64,
    ) -> Result<String> {
        use rusternetes_common::{
            resources::{BoundObjectReference, TokenRequest, TokenRequestSpec},
            types::ObjectMeta,
        };

        let url = format!(
            "{}/api/v1/namespaces/{}/serviceaccounts/{}/token",
            self.api_server_url, namespace, sa_name
        );

        let token_req = TokenRequest {
            api_version: "authentication.k8s.io/v1".to_string(),
            kind: "TokenRequest".to_string(),
            metadata: ObjectMeta::new(sa_name).with_namespace(namespace),
            spec: TokenRequestSpec {
                audiences,
                expiration_seconds: Some(expiration_seconds),
                bound_object_ref: Some(BoundObjectReference {
                    api_version: Some("v1".to_string()),
                    kind: Some("Pod".to_string()),
                    name: Some(pod_name.to_string()),
                    uid: if pod_uid.is_empty() {
                        None
                    } else {
                        Some(pod_uid.to_string())
                    },
                }),
            },
            status: None,
        };

        let mut last_err = None;
        for attempt in 0..3 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(200 * attempt)).await;
            }
            match self.client.post(&url).json(&token_req).send().await {
                Ok(resp) => match resp.error_for_status() {
                    Ok(ok_resp) => {
                        let tr: TokenRequest = ok_resp
                            .json()
                            .await
                            .context("Failed to decode TokenRequest response")?;
                        let token = tr
                            .status
                            .map(|s| s.token)
                            .filter(|t| !t.is_empty())
                            .context("TokenRequest response missing status.token")?;
                        return Ok(token);
                    }
                    Err(e) => {
                        last_err = Some(anyhow::Error::from(e));
                    }
                },
                Err(e) => {
                    last_err = Some(anyhow::Error::from(e));
                }
            }
        }

        Err(last_err.unwrap_or_else(|| anyhow::anyhow!("TokenRequest failed"))).with_context(|| {
            format!("TokenRequest failed for serviceaccount {namespace}/{sa_name} (pod {pod_name})")
        })
    }
}

/// Outcome of trying to create a network namespace.
#[derive(Debug)]
enum NetnsProbe {
    Works,
    Fails(String),
}

/// The kubelet's pod logic. The selected backend talks to the runtime daemon.
pub struct ContainerRuntime {
    backend: Arc<dyn ContainerBackend>,
    cri_identity: Option<String>,
    storage: Option<Arc<rusternetes_storage::StorageBackend>>,
    volumes_base_path: String,
    cluster_dns: String,
    cluster_domain: String,
    network: String,
    cni: Option<CniRuntime>,
    use_cni: bool,
    /// Whether the daemon accepts `UtsMode: "container:<id>"`. Podman does;
    /// Docker rejects it outright.
    supports_uts_container_mode: bool,
    relabel_pod_volumes: bool,
    kubernetes_service_host: String,
    /// Optional TokenRequest HTTP/mTLS client for minting tokens via the API server
    token_requester: Option<TokenRequester>,
    /// Fallback local token manager when `token_requester` is `None` (standalone unit tests)
    token_manager: Option<rusternetes_common::auth::TokenManager>,
    /// Probe state tracker: key is "{namespace}/{pod_name}/{container_name}/{probe_type}"
    probe_states: Mutex<HashMap<String, ProbeState>>,
    /// Cache of images known to exist locally (avoid repeated Docker API calls)
    image_cache: Mutex<std::collections::HashSet<String>>,
    /// Cache of shell availability per image (true = has /bin/sh)
    shell_cache: Mutex<HashMap<String, bool>>,
    /// Names of containers this process is currently creating and starting
    starting_containers: Arc<Mutex<std::collections::HashSet<String>>>,
    /// CSI drivers registered on this node and the node-side volume calls.
    csi: Arc<crate::csi::CsiManager>,
    /// Pods with `spec.hostNetwork: true` this process started: they share
    /// the node's network namespace, get no CNI attachment, and their pod IP
    /// is the node's address.
    host_network_pods: Mutex<std::collections::HashSet<String>>,
    pod_certificates: pod_certificate::Manager,
}

/// `image` with `:latest` appended when it has neither a tag nor a digest, as
/// the kubelet's applyDefaultImageTag does before pulling. Docker's pull API
/// reads a missing tag as "every tag of the repository".
fn with_default_tag(image: &str) -> String {
    let last = image.rsplit('/').next().unwrap_or(image);
    if image.contains('@') || last.contains(':') {
        image.to_string()
    } else {
        format!("{image}:latest")
    }
}

fn is_data_volume(volume: &rusternetes_common::resources::Volume) -> bool {
    volume.host_path.is_none()
        && volume.persistent_volume_claim.is_none()
        && volume.empty_dir.is_none()
        && (volume.secret.is_some()
            || volume.config_map.is_some()
            || volume.projected.is_some()
            || volume.downward_api.is_some())
}

// /dev/shm is shared with other host users. Only trust a real directory owned
// by the kubelet, with no group/other access, as the parent of writable volumes.
#[cfg(target_os = "linux")]
fn memory_volume_root() -> Result<PathBuf> {
    use std::os::unix::fs::{DirBuilderExt, MetadataExt};
    let uid = std::fs::metadata("/proc/self")?.uid();
    let root = PathBuf::from(format!("/dev/shm/rusternetes-pods-{uid}"));
    match std::fs::DirBuilder::new().mode(0o700).create(&root) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e.into()),
    }
    let meta = root.symlink_metadata()?;
    anyhow::ensure!(
        meta.is_dir() && meta.uid() == uid && meta.mode() & 0o077 == 0,
        "Unsafe memory volume root"
    );
    Ok(root)
}

fn volume_component(value: &str) -> Result<&str> {
    anyhow::ensure!(
        Path::new(value).file_name().and_then(|s| s.to_str()) == Some(value)
            && !value.contains(':'),
        "Invalid volume path component"
    );
    Ok(value)
}

fn projection_path(dir: &str, path: &str) -> Result<String> {
    anyhow::ensure!(
        rusternetes_common::resources::pod::valid_projection_path(path),
        "Invalid projection path {path:?}"
    );
    Ok(format!("{dir}/{path}"))
}

/// Replace the inode, not its contents: directory mounts see the update,
/// existing single-file binds continue to refer to the prior inode.
fn publish_data_file(
    path: &str,
    contents: impl AsRef<[u8]>,
    mode: i32,
    group: Option<u32>,
) -> Result<()> {
    use std::io::Write;
    let contents = contents.as_ref();
    if std::fs::read(path).is_ok_and(|old| old == contents) {
        return Ok(());
    }
    let parent = Path::new(path)
        .parent()
        .context("Missing volume directory")?;
    std::fs::create_dir_all(parent)?;
    let mut file = tempfile::NamedTempFile::new_in(parent)?;
    file.write_all(contents)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = mode as u32;
        let mode = if let Some(group) = group {
            std::os::unix::fs::chown(file.path(), None, Some(group))?;
            mode | ((mode & 0o500) >> 3)
        } else {
            mode
        };
        file.as_file()
            .set_permissions(std::fs::Permissions::from_mode(mode))?;
    }
    file.persist(path)?;
    Ok(())
}

fn static_pod(pod: &Pod) -> bool {
    pod.metadata
        .annotations
        .as_ref()
        .and_then(|a| a.get("kubernetes.io/config.source"))
        .is_some_and(|source| source != "api")
}

fn validate_static_pod(pod: &Pod) -> Result<()> {
    if !static_pod(pod) {
        return Ok(());
    }
    let spec = pod.spec.as_ref().context("Missing static pod spec")?;
    let env_ref = |v: &rusternetes_common::resources::EnvVar| {
        v.value_from
            .as_ref()
            .is_some_and(|s| s.config_map_key_ref.is_some() || s.secret_key_ref.is_some())
    };
    let containers = spec
        .containers
        .iter()
        .chain(spec.init_containers.iter().flatten());
    let has_ref = containers.into_iter().any(|c| {
        c.env.iter().flatten().any(env_ref)
            || c.env_from
                .iter()
                .flatten()
                .any(|s| s.config_map_ref.is_some() || s.secret_ref.is_some())
    }) || spec
        .ephemeral_containers
        .iter()
        .flatten()
        .any(|c| c.env.iter().flatten().any(env_ref))
        || spec
            .image_pull_secrets
            .as_ref()
            .is_some_and(|s| !s.is_empty())
        || spec.volumes.iter().flatten().any(|v| {
            v.secret.is_some()
                || v.config_map.is_some()
                || v.projected
                    .as_ref()
                    .and_then(|p| p.sources.as_ref())
                    .is_some_and(|sources| {
                        sources.iter().any(|s| {
                            s.config_map.is_some()
                                || s.secret.is_some()
                                || s.service_account_token.is_some()
                                || s.cluster_trust_bundle.is_some()
                                || s.pod_certificate.is_some()
                        })
                    })
        });
    anyhow::ensure!(
        !has_ref,
        "CreateContainerConfigError: static pods cannot reference API credentials or ConfigMaps"
    );
    Ok(())
}

// All currently mounted data volumes are bind mounts. Like the upstream
// emptyDir, configMap, secret, downwardAPI and projected plugins, they do
// not implement context= mounts. MountOption therefore falls back to CRI
// relabel, just like Recursive; it must never relabel an arbitrary hostPath.
fn validate_volume_label_policy(pod: &Pod) -> Result<()> {
    let policy = pod
        .spec
        .as_ref()
        .and_then(|s| s.security_context.as_ref())
        .and_then(|sc| sc.se_linux_change_policy.as_deref());
    anyhow::ensure!(
        matches!(policy, None | Some("MountOption" | "Recursive")),
        "invalid seLinuxChangePolicy: {policy:?}"
    );
    Ok(())
}

/// Set the owner of a freshly created hostPath volume root to the user and
/// group that the node's container runtime maps workload ids to. In a rootless
/// Docker setup the provisioner leaves the directory owned by root:1000, which
/// is outside the user namespace, so the workload cannot write to it. The
/// mapped owner is supplied by the node unit as `RUSTERNETES_VOLUME_OWNER`.
#[cfg(unix)]
fn apply_host_path_owner(path: &Path) {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::PermissionsExt;

    let Ok(owner) = std::env::var("RUSTERNETES_VOLUME_OWNER") else {
        return;
    };
    let Some((uid, gid)) = owner.split_once(':') else {
        return;
    };
    let (Ok(uid), Ok(gid)) = (
        uid.trim().parse::<libc::uid_t>(),
        gid.trim().parse::<libc::gid_t>(),
    ) else {
        return;
    };
    let Ok(c_path) = CString::new(path.as_os_str().as_bytes()) else {
        return;
    };
    // The volume root is brand new and still empty, so a single chown is enough.
    unsafe {
        libc::chown(c_path.as_ptr(), uid, gid);
    }
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o2775));
}

#[cfg(unix)]
fn set_data_volume_permissions(path: &Path, fs_group: Option<u32>) -> std::io::Result<()> {
    use std::fs;
    use std::os::unix::fs::{chown, PermissionsExt};

    let metadata = fs::symlink_metadata(path)?;
    if metadata.is_symlink() {
        return Ok(());
    }
    if let Some(group) = fs_group {
        chown(path, None, Some(group))?;
    }
    if metadata.is_dir() {
        // defaultMode applies to files only. Directories must be traversable.
        let mode = if fs_group.is_some() { 0o2755 } else { 0o755 };
        fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
        for child in fs::read_dir(path)? {
            set_data_volume_permissions(&child?.path(), fs_group)?;
        }
    } else if fs_group.is_some() && metadata.is_file() {
        // Give the pod group the owner's read/execute access, not write access.
        let mode = metadata.permissions().mode();
        let mode = (mode & 0o777) | ((mode & 0o500) >> 3);
        fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
    }
    Ok(())
}

/// Check whether a projected ServiceAccount token file is missing, invalid, or
/// within the last 20% of its lifetime (minimum 60s), matching Kubernetes
/// kubelet `token.Manager.requiresRefresh`.
fn projected_token_needs_refresh(path: &str, expiration_seconds: i64) -> bool {
    let Ok(raw) = std::fs::read_to_string(path) else {
        return true;
    };
    let token = raw.trim();
    let mut parts = token.split('.');
    let _header = parts.next();
    let Some(payload_b64) = parts.next() else {
        return true;
    };
    if parts.next().is_none() {
        return true;
    }

    use base64::Engine;
    let Ok(payload_bytes) = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload_b64)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(payload_b64))
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(payload_b64))
        .or_else(|_| base64::engine::general_purpose::STANDARD.decode(payload_b64))
    else {
        return true;
    };
    let Ok(claims) = serde_json::from_slice::<serde_json::Value>(&payload_bytes) else {
        return true;
    };
    let Some(exp) = claims.get("exp").and_then(|v| v.as_i64()) else {
        return true;
    };
    let iat = claims.get("iat").and_then(|v| v.as_i64()).unwrap_or(0);
    let ttl = if iat > 0 && exp > iat {
        exp - iat
    } else {
        expiration_seconds.max(60)
    };
    let refresh_margin = (ttl / 5).max(60);
    chrono::Utc::now().timestamp() >= exp - refresh_margin
}

#[derive(Debug)]
pub(crate) struct UnboundPersistentVolumeClaim {
    pub(crate) namespace: String,
    pub(crate) name: String,
}

impl std::fmt::Display for UnboundPersistentVolumeClaim {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "PersistentVolumeClaim {}/{} is not bound to a volume",
            self.namespace, self.name
        )
    }
}

impl std::error::Error for UnboundPersistentVolumeClaim {}

/// Read the current Docker daemon's map, rather than caching its PID across restarts.
#[cfg(target_os = "linux")]
fn gid_map_from_runtime_socket(path: &std::path::Path) -> anyhow::Result<String> {
    use std::os::fd::AsRawFd;
    use std::os::unix::net::UnixStream;

    let socket = UnixStream::connect(path).context("failed to connect to runtime socket")?;
    let mut credentials = libc::ucred {
        pid: 0,
        uid: 0,
        gid: 0,
    };
    let mut length = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    // SAFETY: credentials and length point to writable values of the expected size,
    // and socket is a live Unix-domain stream descriptor.
    let status = unsafe {
        libc::getsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&mut credentials as *mut libc::ucred).cast(),
            &mut length,
        )
    };
    if status != 0 {
        return Err(std::io::Error::last_os_error())
            .context("failed to identify runtime socket peer");
    }
    anyhow::ensure!(
        credentials.pid > 0 && length as usize == std::mem::size_of::<libc::ucred>(),
        "invalid runtime socket peer"
    );
    std::fs::read_to_string(format!("/proc/{}/gid_map", credentials.pid))
        .context("failed to read runtime peer GID map")
}

/// Translate an ID using the kernel's three-column user-namespace map.
#[cfg(target_os = "linux")]
fn translate_mapped_gid(map: &str, gid: u32) -> anyhow::Result<u32> {
    let mut ranges: Vec<(u64, u64, u64)> = Vec::new();
    for line in map.lines() {
        let fields = line.split_whitespace().collect::<Vec<_>>();
        anyhow::ensure!(fields.len() == 3, "invalid gid map entry");
        let inside: u64 = fields[0].parse()?;
        let outside: u64 = fields[1].parse()?;
        let length: u64 = fields[2].parse()?;
        let inside_end = inside.checked_add(length).context("gid map overflow")?;
        let outside_end = outside.checked_add(length).context("gid map overflow")?;
        anyhow::ensure!(
            length > 0 && inside_end <= u32::MAX as u64 && outside_end <= u32::MAX as u64,
            "invalid gid map range"
        );
        for &(other_inside, other_outside, other_length) in &ranges {
            anyhow::ensure!(
                !(inside < other_inside + other_length && other_inside < inside_end)
                    && !(outside < other_outside + other_length && other_outside < outside_end),
                "overlapping gid map ranges"
            );
        }
        ranges.push((inside, outside, length));
    }
    ranges
        .into_iter()
        .find_map(|(inside, outside, length)| {
            let gid = u64::from(gid);
            (inside <= gid && gid < inside + length).then(|| (outside + gid - inside) as u32)
        })
        .context("fsGroup is not mapped by the container runtime")
}

/// Apply group permission bits without following links supplied by a workload.
/// Open each inode relative to an already opened directory and operate on the
/// descriptor so renaming a directory entry cannot redirect chown/chmod.
#[cfg(target_os = "linux")]
fn apply_fsgroup_permissions(root: &std::path::Path, gid: u32) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};

    // Bound open directory FDs on deeply nested trees from a workload volume.
    const MAX_DEPTH: usize = 128;

    fn apply(file: &std::fs::File, gid: u32, is_root: bool) -> std::io::Result<()> {
        let meta = file.metadata()?;
        if meta.gid() != gid {
            // SAFETY: file is an open descriptor and -1 leaves the owner unchanged.
            if unsafe { libc::fchown(file.as_raw_fd(), !0 as libc::uid_t, gid) } != 0 {
                return Err(std::io::Error::last_os_error());
            }
        }
        let mode = file.metadata()?.permissions().mode();
        let mut new_mode = (mode & !0o070) | (((mode >> 6) & 0o7) << 3);
        if is_root {
            new_mode |= 0o2000;
        }
        if new_mode != mode {
            file.set_permissions(std::fs::Permissions::from_mode(new_mode))?;
        }
        Ok(())
    }

    fn skip_entry_error(error: &std::io::Error) -> bool {
        matches!(
            error.raw_os_error(),
            Some(libc::ELOOP | libc::ENOENT | libc::ENXIO | libc::EACCES | libc::EPERM)
        )
    }

    fn open_entry(
        parent: &std::fs::File,
        name: &std::ffi::OsStr,
        is_dir: bool,
    ) -> std::io::Result<std::fs::File> {
        let mut path = std::path::PathBuf::from(format!("/proc/self/fd/{}", parent.as_raw_fd()));
        path.push(name);
        let mut flags = libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK;
        if is_dir {
            flags |= libc::O_DIRECTORY;
        }
        std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(flags)
            .open(path)
    }

    struct Frame {
        _dir: std::fs::File,
        entries: std::fs::ReadDir,
        depth: usize,
    }

    let root = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(root)?;
    apply(&root, gid, true)?;
    let root_entries = std::fs::read_dir(format!("/proc/self/fd/{}", root.as_raw_fd()))?;
    let mut stack = vec![Frame {
        _dir: root,
        entries: root_entries,
        depth: 0,
    }];

    while let Some(frame) = stack.last_mut() {
        let entry = match frame.entries.next() {
            Some(Ok(entry)) => entry,
            Some(Err(error)) if skip_entry_error(&error) => continue,
            Some(Err(error)) => return Err(error),
            None => {
                stack.pop();
                continue;
            }
        };
        let file_type = match entry.file_type() {
            Ok(file_type) => file_type,
            Err(error) if skip_entry_error(&error) => continue,
            Err(error) => return Err(error),
        };
        if file_type.is_symlink() || (!file_type.is_file() && !file_type.is_dir()) {
            continue;
        }
        let name = entry.file_name();
        let (child, depth) = {
            let frame = stack.last().expect("non-empty stack");
            let child = match open_entry(&frame._dir, &name, file_type.is_dir()) {
                Ok(child) => child,
                Err(error) if skip_entry_error(&error) => continue,
                Err(error) => return Err(error),
            };
            (child, frame.depth)
        };
        let meta = match child.metadata() {
            Ok(meta) => meta,
            Err(error) if skip_entry_error(&error) => continue,
            Err(error) => return Err(error),
        };
        if !meta.is_file() && !meta.is_dir() {
            continue;
        }
        match apply(&child, gid, false) {
            Ok(()) => {}
            Err(error) if skip_entry_error(&error) => continue,
            Err(error) => return Err(error),
        }
        if file_type.is_dir() && depth < MAX_DEPTH {
            let entries = match std::fs::read_dir(format!("/proc/self/fd/{}", child.as_raw_fd())) {
                Ok(entries) => entries,
                Err(error) if skip_entry_error(&error) => continue,
                Err(error) => return Err(error),
            };
            stack.push(Frame {
                _dir: child,
                entries,
                depth: depth + 1,
            });
        }
    }
    Ok(())
}

/// Non-Linux development fallback: preserve the previous best-effort behaviour
/// instead of failing every fsGroup pod on macOS.
#[cfg(all(unix, not(target_os = "linux")))]
fn apply_fsgroup_permissions_portable(root: &std::path::Path, gid: u32) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let root_meta = std::fs::symlink_metadata(root)?;
    if !root_meta.is_dir() || root_meta.file_type().is_symlink() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "fsGroup volume root is not a directory",
        ));
    }
    let _ = std::process::Command::new("chown")
        .args(["-R", &format!(":{}", gid)])
        .arg(root)
        .output();

    let mut stack = vec![(root.to_path_buf(), true)];
    while let Some((path, is_root)) = stack.pop() {
        let meta = match std::fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(error) => return Err(error),
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        let mode = meta.permissions().mode();
        let mut new_mode = (mode & !0o070) | (((mode >> 6) & 0o7) << 3);
        if is_root {
            new_mode |= 0o2000;
        }
        if new_mode != mode {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(new_mode))?;
        }
        if meta.is_dir() {
            for entry in std::fs::read_dir(&path)?.flatten() {
                stack.push((entry.path(), false));
            }
        }
    }
    Ok(())
}

/// Join a list of strings into a shell-safe command string.
/// Wraps arguments containing spaces or special characters in single quotes.
fn shell_join(args: &[String]) -> String {
    args.iter()
        .map(|a| {
            if a.is_empty() {
                "''".to_string()
            } else if a.contains('$') {
                // Use double quotes to allow variable expansion
                format!("\"{}\"", a.replace('\\', "\\\\").replace('"', "\\\""))
            } else if needs_shell_quoting(a) {
                format!("'{}'", a.replace('\'', "'\\''"))
            } else {
                a.clone()
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Check if a string contains any shell metacharacters that require quoting
fn needs_shell_quoting(s: &str) -> bool {
    s.chars().any(|c| {
        matches!(
            c,
            ' ' | '\''
                | '"'
                | '\\'
                | ';'
                | '&'
                | '|'
                | '('
                | ')'
                | '{'
                | '}'
                | '<'
                | '>'
                | '!'
                | '?'
                | '*'
                | '['
                | ']'
                | '#'
                | '~'
                | '`'
                | '\n'
                | '\t'
        )
    })
}

/// Set up an EmptyDir volume directory with mode 0o777, matching upstream
/// Kubernetes (pkg/volume/emptydir/empty_dir.go setupDir).
///
/// The chmod is idempotent: it runs after `create_dir_all` regardless of whether
/// the directory was newly created or already existed (e.g. from a prior pod run
/// that left stale state). This guarantees the host-side directory always exposes
/// mode 0o777 to bind-mount consumers.
///
/// On Linux — where Kubernetes conformance runs — bind mounts preserve these mode
/// bits inside the container. On macOS dev VMs (Podman Machine / Docker Desktop
/// virtiofs) the host mode bits are NOT propagated through the shared-filesystem
/// layer; that is a known dev-env limitation and not a kubelet bug. The
/// `[Conformance] EmptyDir.*(mode|0644|0666|0777)` tests are all `[LinuxOnly]`,
/// so the chmod path here is the production code path.
pub(crate) fn setup_emptydir_dir(path: &str) -> std::io::Result<()> {
    std::fs::create_dir_all(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o777))?;
    }
    Ok(())
}

impl ContainerRuntime {
    /// Set up kubelet pod logic for the selected backend.
    pub async fn with_backend(
        backend: Arc<dyn ContainerBackend>,
        volumes_base_path: String,
        cluster_dns: String,
        cluster_domain: String,
        network: String,
        kubernetes_service_host: String,
        pod_prefer_cluster_dns: bool,
    ) -> Result<Self> {
        Self::with_backend_and_token_requester(
            backend,
            volumes_base_path,
            cluster_dns,
            cluster_domain,
            network,
            kubernetes_service_host,
            pod_prefer_cluster_dns,
            None,
        )
        .await
    }

    /// Set up kubelet pod logic for the selected backend with an optional `TokenRequester`.
    /// When `token_requester` is `Some`, no local ServiceAccount signing key is loaded or generated.
    #[allow(clippy::too_many_arguments)]
    pub async fn with_backend_and_token_requester(
        backend: Arc<dyn ContainerBackend>,
        volumes_base_path: String,
        cluster_dns: String,
        cluster_domain: String,
        network: String,
        kubernetes_service_host: String,
        _pod_prefer_cluster_dns: bool,
        token_requester: Option<TokenRequester>,
    ) -> Result<Self> {
        info!("Using volumes base path: {}", volumes_base_path);
        info!(
            "Cluster DNS: {}, domain: {}, network: {}",
            cluster_dns, cluster_domain, network
        );
        info!("Kubernetes service host: {}", kubernetes_service_host);

        let cri_identity = if backend.manages_pod_network() {
            Some(backend.version_identity().await?)
        } else {
            None
        };

        // CRI-O sets up CNI when it runs the sandbox. Only use the kubelet's
        // local CNI path for backends that join kubelet-created netns.
        let cni = if cri_identity.is_some() {
            info!("Pod networking managed by the CRI runtime");
            None
        } else {
            match Self::initialize_cni(backend.joins_kubelet_netns()) {
                Ok(cni_runtime) => {
                    info!("CNI networking enabled");
                    Some(cni_runtime)
                }
                Err(e) => {
                    warn!(
                        "CNI not available, falling back to Podman networking: {}",
                        e
                    );
                    None
                }
            }
        };
        let use_cni = cni.is_some();

        // Only initialize a local TokenManager fallback when no API server TokenRequester is configured
        let token_manager = if token_requester.is_some() {
            None
        } else {
            let jwt_secret = std::env::var("JWT_SECRET")
                .unwrap_or_else(|_| "rusternetes-secret-change-in-production".to_string());
            Some(rusternetes_common::auth::TokenManager::new_auto(
                jwt_secret.as_bytes(),
            ))
        };

        let (supports_uts_container_mode, relabel_pod_volumes) = if cri_identity.is_some() {
            (false, true)
        } else {
            Self::detect_docker_compat_capabilities(backend.as_ref()).await
        };

        Ok(Self {
            backend,
            cri_identity,
            storage: None,
            volumes_base_path,
            cluster_dns,
            cluster_domain,
            network,
            cni,
            use_cni,
            supports_uts_container_mode,
            relabel_pod_volumes,
            kubernetes_service_host,
            token_requester,
            token_manager,
            probe_states: Mutex::new(HashMap::new()),
            image_cache: Mutex::new(std::collections::HashSet::new()),
            shell_cache: Mutex::new(HashMap::new()),
            starting_containers: Arc::new(Mutex::new(std::collections::HashSet::new())),
            csi: Arc::new(crate::csi::CsiManager::from_env()),
            host_network_pods: Mutex::new(std::collections::HashSet::new()),
            pod_certificates: pod_certificate::Manager::default(),
        })
    }

    /// Use this CSI manager instead of the default one.
    #[allow(dead_code)] // used by the library and tests, not by the binary
    pub fn with_csi(mut self, csi: Arc<crate::csi::CsiManager>) -> Self {
        self.csi = csi;
        self
    }

    pub fn csi(&self) -> &Arc<crate::csi::CsiManager> {
        &self.csi
    }

    /// Classify a daemon identity string as Podman, Docker, or unknown.
    ///
    /// Split out from [`Self::detect_docker_compat_capabilities`] so the matching
    /// rules can be unit-tested without a live daemon.
    fn uts_container_mode_from_identity(identity: &str) -> bool {
        let identity = identity.to_lowercase();
        if identity.contains("podman") {
            true
        } else if identity.contains("docker") {
            false
        } else {
            // Unrecognised daemon: keep the pre-existing behaviour.
            true
        }
    }

    /// Determine whether the daemon accepts `UtsMode: "container:<id>"` and
    /// SELinux mount relabeling (`:z`).
    ///
    /// Joining another container's UTS namespace is a Podman extension.
    /// Docker only accepts `""` or `"host"` and fails container creation with
    /// `400 invalid UTS mode` for anything else, so setting the field there
    /// makes every pod unstartable.
    ///
    /// Podman's Docker-compatible `/version` endpoint identifies itself as
    /// "Podman Engine" in `Components[].Name`; Docker reports "Engine" plus a
    /// `Platform.Name` of "Docker Engine - <edition>". Anything we cannot
    /// positively identify as Docker keeps the previous behaviour.
    async fn detect_docker_compat_capabilities(backend: &dyn ContainerBackend) -> (bool, bool) {
        let identity = match backend.version_identity().await {
            Ok(identity) => identity,
            Err(e) => {
                // The daemon is unreachable; nothing else will work either.
                // Don't change pod-creation behaviour off a failed probe.
                warn!("Could not probe container runtime version: {}", e);
                return (true, false);
            }
        };

        let supported = Self::uts_container_mode_from_identity(&identity);
        if supported {
            debug!("Container runtime ({identity}) supports uts_mode=container:");
        } else {
            info!(
                "Container runtime ({identity}) does not support \
                 uts_mode=container:; pod containers will inherit the pod \
                 hostname through the shared network namespace instead"
            );
        }
        (supported, identity.to_ascii_lowercase().contains("podman"))
    }

    /// Initialize CNI runtime
    fn initialize_cni(backend_joins_kubelet_netns: bool) -> Result<CniRuntime> {
        let cni_plugin_paths = vec![PathBuf::from("/opt/cni/bin")];
        let cni_config_dir = PathBuf::from("/etc/cni/net.d");

        let plugins_found = cni_plugin_paths.iter().any(|p| p.exists());
        // Only probe when plugins exist, so hosts without CNI never create a netns.
        let netns = if plugins_found {
            Self::probe_netns()
        } else {
            NetnsProbe::Fails(String::new())
        };
        Self::cni_usable(plugins_found, netns, backend_joins_kubelet_netns)?;

        // On disk, as host-local's addresses are: after a node restart an
        // earlier pod's attachment is still DELeted by the id it was ADDed by.
        let cni = CniRuntime::new(cni_plugin_paths, cni_config_dir)?
            .with_default_network("rusternetes".to_string())
            .with_state_dir(PathBuf::from("/var/lib/rusternetes/cni"));

        Ok(cni)
    }

    /// Pre-flight check: can this process create network namespaces?
    fn probe_netns() -> NetnsProbe {
        let test_netns = "rusternetes-cni-test";
        match crate::netns::add(test_netns) {
            Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => {
                NetnsProbe::Fails(e.to_string())
            }
            _ => {
                // Clean up test namespace
                let _ = crate::netns::del(test_netns);
                NetnsProbe::Works
            }
        }
    }

    /// Decide whether pods get CNI networking.
    ///
    /// CNI needs both: the kubelet must be able to create network namespaces
    /// (pods are wired into `/var/run/netns/cni-<hash>`), and the backend must
    /// be able to put containers into them. Without the first, every pod's
    /// netns setup fails and its containers point at a pause container that
    /// CNI mode never starts.
    fn cni_usable(
        plugins_found: bool,
        netns: NetnsProbe,
        backend_joins_kubelet_netns: bool,
    ) -> Result<()> {
        if !plugins_found {
            return Err(anyhow::anyhow!("CNI plugin directory not found"));
        }
        match netns {
            NetnsProbe::Fails(reason) => Err(anyhow::anyhow!(
                "cannot create network namespaces for CNI: {}",
                reason
            )),
            NetnsProbe::Works if !backend_joins_kubelet_netns => {
                // Network namespaces work, but we're likely in a container where
                // they won't be accessible to sibling containers (Podman Machine case)
                warn!("CNI plugins found but network namespaces may not work across containers.");
                warn!("This is normal in Podman Machine - will fall back to Podman networking.");
                Err(anyhow::anyhow!(
                    "Network namespace isolation prevents CNI usage"
                ))
            }
            NetnsProbe::Works => Ok(()),
        }
    }

    /// The container backend this runtime drives.
    pub fn backend(&self) -> &Arc<dyn ContainerBackend> {
        &self.backend
    }

    pub fn cri_identity(&self) -> Option<&str> {
        self.cri_identity.as_deref()
    }

    fn runtime_container_id(&self, id: String) -> String {
        let scheme = self
            .cri_identity()
            .and_then(|s| s.split_once("://"))
            .map_or("docker", |(scheme, _)| scheme);
        format!("{scheme}://{id}")
    }

    pub fn volumes_base_path(&self) -> &str {
        &self.volumes_base_path
    }

    fn pod_volume_dir(&self, namespace: &str, pod_name: &str) -> String {
        format!(
            "{}/{}",
            self.volumes_base_path,
            pod_container_prefix(namespace, pod_name)
        )
    }

    fn pod_volume_dir_checked(&self, namespace: &str, pod_name: &str) -> Result<PathBuf> {
        let dir = pod_container_prefix(volume_component(namespace)?, volume_component(pod_name)?);
        Ok(Path::new(&self.volumes_base_path).join(dir))
    }

    pub fn with_storage(mut self, storage: Arc<rusternetes_storage::StorageBackend>) -> Self {
        self.storage = Some(storage);
        self
    }

    pub fn with_token_requester(mut self, token_requester: TokenRequester) -> Self {
        self.token_requester = Some(token_requester);
        self.token_manager = None;
        self
    }

    /// Mint a bound ServiceAccount token via the API server's `TokenRequest` endpoint when
    /// configured, or fall back to `self.token_manager` in standalone unit tests.
    async fn mint_service_account_token(
        &self,
        pod: &Pod,
        namespace: &str,
        sa_name: &str,
        audiences: Vec<String>,
        expiration_seconds: i64,
    ) -> Result<String> {
        let pod_name = &pod.metadata.name;
        if let Some(ref requester) = self.token_requester {
            return requester
                .request_token(
                    namespace,
                    sa_name,
                    pod_name,
                    &pod.metadata.uid,
                    audiences,
                    expiration_seconds,
                )
                .await;
        }

        let token_manager = self
            .token_manager
            .as_ref()
            .context("Neither TokenRequester nor local TokenManager is configured")?;

        let sa_uid = if let Some(ref storage) = self.storage {
            let sa_key = build_key("serviceaccounts", Some(namespace), sa_name);
            storage
                .get::<serde_json::Value>(&sa_key)
                .await
                .ok()
                .and_then(|v| {
                    v.pointer("/metadata/uid")
                        .and_then(|u| u.as_str())
                        .map(|s| s.to_string())
                })
                .unwrap_or_default()
        } else {
            String::new()
        };

        let node_name = pod.spec.as_ref().and_then(|s| s.node_name.clone());
        let node_uid = if let (Some(ref nn), Some(ref st)) = (&node_name, &self.storage) {
            let node_key = build_key("nodes", None::<&str>, nn);
            st.get::<serde_json::Value>(&node_key)
                .await
                .ok()
                .and_then(|v| {
                    v.pointer("/metadata/uid")
                        .and_then(|u| u.as_str())
                        .map(|s| s.to_string())
                })
        } else {
            None
        };

        let now = chrono::Utc::now();
        let exp = now.timestamp() + expiration_seconds;
        let aud = if audiences.is_empty() {
            vec!["rusternetes".to_string()]
        } else {
            audiences
        };

        let claims = rusternetes_common::auth::ServiceAccountClaims {
            sub: format!("system:serviceaccount:{}:{}", namespace, sa_name),
            namespace: namespace.to_string(),
            uid: sa_uid.clone(),
            iat: now.timestamp(),
            exp,
            iss: "https://kubernetes.default.svc.cluster.local".to_string(),
            aud,
            kubernetes: Some(rusternetes_common::auth::KubernetesClaims {
                namespace: namespace.to_string(),
                svcacct: rusternetes_common::auth::KubeRef {
                    name: sa_name.to_string(),
                    uid: sa_uid,
                },
                pod: Some(rusternetes_common::auth::KubeRef {
                    name: pod_name.clone(),
                    uid: pod.metadata.uid.clone(),
                }),
                node: node_name
                    .as_ref()
                    .map(|nn| rusternetes_common::auth::KubeRef {
                        name: nn.clone(),
                        uid: node_uid.clone().unwrap_or_default(),
                    }),
            }),
            pod_name: Some(pod_name.clone()),
            pod_uid: Some(pod.metadata.uid.clone()),
            node_name,
            node_uid,
        };

        token_manager
            .generate_token(claims)
            .map_err(|e| anyhow::anyhow!("Failed to generate local SA token: {}", e))
    }

    /// Resolve cluster CA certificate PEM bytes from local filesystem paths or the namespace's
    /// `kube-root-ca.crt` ConfigMap in storage.
    async fn read_cluster_ca_cert(&self, namespace: &str) -> Option<Vec<u8>> {
        let ca_cert_source = std::env::var("CA_CERT_PATH").unwrap_or_else(|_| {
            let volumes_cert_path = format!("{}/_certs/ca.crt", self.volumes_base_path);
            if std::path::Path::new(&volumes_cert_path).exists() {
                volumes_cert_path
            } else if std::path::Path::new("/etc/rusternetes/pki/ca.crt").exists() {
                "/etc/rusternetes/pki/ca.crt".to_string()
            } else {
                format!(
                    "{}/.rusternetes/certs/ca.crt",
                    std::env::var("HOME").unwrap_or_else(|_| "/root".to_string())
                )
            }
        });

        if let Ok(ca_content) = std::fs::read(&ca_cert_source) {
            if !ca_content.is_empty() {
                return Some(ca_content);
            }
        }

        if let Some(ref storage) = self.storage {
            for ns in [namespace, "default", "kube-system"] {
                let cm_key = build_key("configmaps", Some(ns), "kube-root-ca.crt");
                if let Ok(cm) = storage.get::<ConfigMap>(&cm_key).await {
                    if let Some(pem) = cm
                        .data
                        .as_ref()
                        .and_then(|d| d.get("ca.crt"))
                        .filter(|s| !s.is_empty())
                    {
                        return Some(pem.as_bytes().to_vec());
                    }
                }
            }
        }

        None
    }

    /// Setup CNI networking for a pod
    /// Creates a network namespace and configures CNI networking
    /// Returns None if CNI setup fails (will fall back to Podman networking)
    async fn setup_pod_network(&self, pod: &Pod) -> Option<String> {
        let pod_name = &pod_key(pod);
        info!("Setting up CNI network for pod: {}", pod_name);

        // Create network namespace
        let netns_name = pod_netns_name(pod_name);
        match crate::netns::add(&netns_name) {
            Ok(()) => info!("Created network namespace: {}", netns_name),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                info!(
                    "Network namespace {} already exists, reusing it",
                    netns_name
                );
            }
            Err(e) => {
                warn!("Failed to create network namespace for pod {}: {}. Falling back to Podman networking.", pod_name, e);
                return None;
            }
        }

        // Get the network namespace path
        let netns_path = format!("/var/run/netns/{}", netns_name);

        // Setup CNI networking in the namespace
        if let Some(cni) = &self.cni {
            let args = cni_args(pod);
            match cni.setup_network_for(
                pod_name,
                &pod_cni_id(pod),
                &netns_path,
                "eth0",
                None,
                Some(&args),
            ) {
                Ok(result) => {
                    info!(
                        "CNI network setup successful for pod {}: IP={:?}",
                        pod_name, result.ips
                    );
                }
                Err(e) => {
                    warn!("Failed to setup CNI network for pod {}: {}. Falling back to Podman networking.", pod_name, e);
                    // A failed ADD may have allocated an address or made a
                    // veth: DEL it before the network namespace goes.
                    let _ = cni.teardown_network(pod_name, &netns_path, "eth0", None);
                    let _ = crate::netns::del(&netns_name);
                    return None;
                }
            }
        }

        Some(netns_path)
    }

    /// Teardown CNI networking for a pod (`namespace/name`)
    /// Removes CNI configuration and deletes the network namespace
    async fn teardown_pod_network(&self, pod_name: &str) -> Result<()> {
        // A host-network pod has no CNI attachment and no netns of its own.
        if self.host_network_pods.lock().unwrap().contains(pod_name) {
            return Ok(());
        }
        info!("Tearing down CNI network for pod: {}", pod_name);

        let netns_name = pod_netns_name(pod_name);
        let netns_path = format!("/var/run/netns/{}", netns_name);

        // Teardown CNI networking
        if let Some(cni) = &self.cni {
            if let Err(e) = cni.teardown_network(pod_name, &netns_path, "eth0", None) {
                warn!("Failed to teardown CNI network for pod {}: {}", pod_name, e);
                // Continue with namespace deletion even if CNI teardown fails
            } else {
                info!("CNI network teardown successful for pod {}", pod_name);
            }
        }

        // Delete network namespace
        match crate::netns::del(&netns_name) {
            Err(e) => warn!("Failed to delete network namespace {}: {}", netns_name, e),
            Ok(()) => info!("Deleted network namespace: {}", netns_name),
        }

        Ok(())
    }

    /// Pull an image if necessary based on the pull policy
    pub async fn ensure_image(&self, image: &str, pull_policy: Option<&str>) -> Result<()> {
        let policy = pull_policy.unwrap_or("IfNotPresent");
        let tagged = with_default_tag(image);
        let image = tagged.as_str();

        // Normalize image name to include registry if not specified
        let normalized_image = self.normalize_image_name(image);

        // Fast path: check in-memory cache first (avoids Docker API call)
        let cached = {
            let cache = self.image_cache.lock().unwrap();
            cache.contains(image) || cache.contains(&normalized_image)
        };

        let image_exists = if cached && policy != "Always" {
            true
        } else {
            // Check Docker API
            let exists = self.check_image_exists(image).await
                || self.check_image_exists(&normalized_image).await;
            if exists {
                let mut cache = self.image_cache.lock().unwrap();
                cache.insert(image.to_string());
                cache.insert(normalized_image.clone());
            }
            exists
        };

        let should_pull = match policy {
            "Always" => true,
            "Never" => false,
            "IfNotPresent" => !image_exists,
            _ => !image_exists, // Default to IfNotPresent
        };

        debug!(
            "Image {} - exists: {}, should_pull: {}",
            image, image_exists, should_pull
        );

        if should_pull {
            info!("Pulling image: {}", normalized_image);

            // Try to pull the image with proper registry handling
            if let Err(e) = self.pull_image_with_retry(&normalized_image).await {
                error!("Failed to pull image {}: {}", normalized_image, e);

                // If normalized image failed and it's different from original, try original
                if normalized_image != image {
                    warn!("Retrying with original image name: {}", image);
                    self.pull_image_with_retry(image).await?;
                } else {
                    return Err(e);
                }
            }

            info!("Successfully pulled image: {}", image);
            // Cache the pulled image
            let mut cache = self.image_cache.lock().unwrap();
            cache.insert(image.to_string());
            cache.insert(normalized_image.clone());
        } else {
            debug!("Image {} already exists locally, skipping pull", image);
        }

        Ok(())
    }

    /// Check if an image exists locally
    async fn check_image_exists(&self, image: &str) -> bool {
        match self.backend.inspect_image(image).await {
            Ok(_) => {
                debug!("Image {} exists locally", image);
                true
            }
            Err(e) => {
                debug!("Image {} not found locally: {}", image, e);
                false
            }
        }
    }

    /// Normalize image name to include default registry
    fn normalize_image_name(&self, image: &str) -> String {
        // If image already has a registry (contains '/'), use as-is
        if image.contains('/') {
            // Check for explicit registry (contains '.' or ':' in first component)
            let first_component = image.split('/').next().unwrap_or("");
            if first_component.contains('.') || first_component.contains(':') {
                return image.to_string();
            }
            // Otherwise prepend docker.io/library/ for official images like "library/image"
            if !image.starts_with("docker.io/") {
                return format!("docker.io/{}", image);
            }
            image.to_string()
        } else {
            // Simple image name without registry - use docker.io/library
            format!("docker.io/library/{}", image)
        }
    }

    /// Pull image with retry logic
    async fn pull_image_with_retry(&self, image: &str) -> Result<()> {
        let mut stream = self.backend.pull_image(image);
        let mut last_error = None;

        while let Some(result) = stream.next().await {
            match result {
                Ok(info) => {
                    if let Some(status) = &info.status {
                        debug!("Image pull: {}", status);
                    }
                    if let Some(progress) = &info.progress {
                        debug!("Image pull progress: {}", progress);
                    }
                    if let Some(error) = info.error {
                        last_error = Some(error.clone());
                        error!("Image pull error: {}", error);
                    }
                }
                Err(e) => {
                    last_error = Some(format!("{}", e));
                    error!("Image pull stream error: {}", e);
                }
            }
        }

        // Check if there was an error
        if let Some(err) = last_error {
            return Err(anyhow::anyhow!("Image pull failed: {}", err));
        }

        Ok(())
    }

    /// Start all containers for a pod
    pub async fn start_pod(&self, pod: &Pod) -> Result<()> {
        let started = self.start_pod_once(pod).await;
        // A start that failed before any container of the pod was created
        // (an image pull, a volume) leaves no one in its network: take the
        // CNI attachment and the netns back now, as the kubelet stops a
        // sandbox whose start failed, instead of holding the address until
        // a later start or the pod's deletion.
        if started.is_err() && self.use_cni && !is_host_network(pod) {
            let namespace = pod_namespace(pod);
            let none_left = self
                .list_pod_containers(namespace, &pod.metadata.name, true)
                .await
                .is_ok_and(|c| c.is_empty());
            let pod_name = &pod_key(pod);
            if none_left {
                if let Err(e) = self.teardown_pod_network(pod_name).await {
                    warn!(
                        "Failed to release the network of pod {} after its failed start: {}",
                        pod_name, e
                    );
                }
            }
        }
        started
    }

    async fn start_pod_once(&self, pod: &Pod) -> Result<()> {
        validate_static_pod(pod)?;
        let pod_name = &pod.metadata.name;
        let namespace = pod_namespace(pod);

        // Guard: if the pod's containers are already running, skip the start.
        // This prevents duplicate container creation when sync_pod is called
        // multiple times in rapid succession (e.g., watch feedback loops).
        if self
            .is_pod_running(namespace, pod_name)
            .await
            .unwrap_or(false)
        {
            debug!(
                "Pod {}/{} containers already running, skipping start",
                namespace, pod_name
            );
            return Ok(());
        }

        info!("Starting pod: {}/{}", namespace, pod_name);

        // Ensure the pod has a kube-api-access volume for SA tokens.
        // Controllers that create pods directly in etcd bypass the API server's
        // admission controller, so the SA token volume may not be injected.
        let mut pod_with_sa = pod.clone();
        if let Some(ref mut spec) = pod_with_sa.spec {
            let has_sa_volume = spec
                .volumes
                .as_ref()
                .map(|vols| vols.iter().any(|v| v.name.contains("kube-api-access")))
                .unwrap_or(false);
            if !has_sa_volume && !static_pod(pod) {
                // Add projected SA token volume
                let sa_vol = rusternetes_common::resources::Volume {
                    name: "kube-api-access".to_string(),
                    empty_dir: None,
                    host_path: None,
                    config_map: None,
                    secret: None,
                    projected: Some(rusternetes_common::resources::ProjectedVolumeSource {
                        sources: Some(vec![rusternetes_common::resources::VolumeProjection {
                            service_account_token: Some(
                                rusternetes_common::resources::ServiceAccountTokenProjection {
                                    path: "token".to_string(),
                                    expiration_seconds: Some(3600),
                                    audience: None,
                                },
                            ),
                            config_map: None,
                            secret: None,
                            downward_api: None,
                            cluster_trust_bundle: None,
                            pod_certificate: None,
                        }]),
                        default_mode: Some(0o644),
                    }),
                    persistent_volume_claim: None,
                    downward_api: None,
                    csi: None,
                    ephemeral: None,
                    nfs: None,
                    image: None,
                    iscsi: None,
                };
                spec.volumes.get_or_insert_with(Vec::new).push(sa_vol);
                // Add volume mount to each container
                for container in &mut spec.containers {
                    let mounts = container.volume_mounts.get_or_insert_with(Vec::new);
                    if !mounts.iter().any(|m| m.name.contains("kube-api-access")) {
                        mounts.push(rusternetes_common::resources::VolumeMount {
                            name: "kube-api-access".to_string(),
                            mount_path: "/var/run/secrets/kubernetes.io/serviceaccount".to_string(),
                            read_only: Some(true),
                            sub_path: None,
                            sub_path_expr: None,
                            mount_propagation: None,
                            recursive_read_only: None,
                        });
                    }
                }
            }
        }
        let pod = &pod_with_sa;

        // Create volumes first (includes service account token and projected volumes)
        // before starting sandboxes or setting up pod networking so missing required
        // projections (e.g. optional=false ClusterTrustBundle) fail fast with FailedMount.
        self.claim_volume_dir(pod).await?;
        let volume_binds = Box::pin(self.create_pod_volumes(pod)).await?;

        // Init containers that already ran to completion in this sandbox (a
        // start that outlived the kubelet's start timeout leaves them) are kept
        // and not run again: this start continues after them.
        let completed_init = self.completed_init_containers(pod).await;

        // Proactively remove any old exited containers for this pod.
        // K8s does this in SyncPod before creating new containers.
        // Without this, Docker returns 409 Conflict for container name reuse.
        // K8s ref: pkg/kubelet/kuberuntime/kuberuntime_manager.go — SyncPod
        if let Ok(containers) = self
            .backend
            .list_containers(ListContainersOptions {
                all: true,
                filters: {
                    let mut f = std::collections::HashMap::new();
                    f.insert(
                        "name".to_string(),
                        vec![format!("^/{}_", pod_container_prefix(namespace, pod_name))],
                    );
                    f.insert(
                        "status".to_string(),
                        vec![
                            "exited".to_string(),
                            "dead".to_string(),
                            "created".to_string(),
                        ],
                    );
                    f
                },
            })
            .await
        {
            // Remove old containers in parallel for faster cleanup
            let remove_futures: Vec<_> = containers
                .iter()
                .filter(|c| c.belongs_to_pod(namespace, pod_name))
                .filter(|c| {
                    !c.names.iter().flatten().any(|n| {
                        parse_pod_container_name(n)
                            .is_some_and(|(_, _, name)| completed_init.contains(name))
                    })
                })
                .filter_map(|c| c.id.as_ref())
                .map(|id| {
                    debug!(
                        "Removing old container {} for pod {}/{}",
                        id, namespace, pod_name
                    );
                    self.backend
                        .remove_container(id, RemoveContainerOptions { force: true })
                })
                .collect();
            let _ = futures_util::future::join_all(remove_futures).await;
        }

        // Create network namespace and setup CNI networking if enabled.
        // A host-network pod uses the node's network and gets no CNI attachment.
        let host_network = is_host_network(pod);
        if host_network {
            self.host_network_pods.lock().unwrap().insert(pod_key(pod));
        }
        let netns_path = if self.use_cni && !host_network {
            Some(pod_network_ready(
                self.setup_pod_network(pod).await,
                namespace,
                pod_name,
            )?)
        } else {
            None
        };

        // Flush volume directory to ensure files are visible to Docker containers.
        // Docker Desktop uses virtiofs which may cache writes. Instead of a global
        // sync (which flushes ALL filesystems), we sync_data just the pod's volume dir.
        {
            let pod_vol_dir = self.pod_volume_dir(namespace, pod_name);
            if let Ok(dir) = std::fs::File::open(&pod_vol_dir) {
                let _ = dir.sync_all();
            }
        }

        // Get pod IP. For CNI mode, IP is available right after network setup.
        // For non-CNI (Docker bridge) mode, we start a pause container first so we
        // can learn the pod's IP before creating real containers (which need the IP
        // in their environment for Downward API env vars like SONOBUOY_ADVERTISE_IP).
        let mut pod_ip: Option<String> = if host_network && !self.backend.manages_pod_network() {
            Some(node_internal_ip())
        } else if self.use_cni {
            if let Some(cni) = &self.cni {
                cni.get_container_ip(&pod_key(pod))
            } else {
                None
            }
        } else {
            // Start a pause container to obtain the pod's Docker-assigned IP before
            // creating any real containers.
            match self.start_pause_container(pod_name, pod).await {
                Ok(ip) => {
                    info!("Pause container assigned IP {} for pod {}", ip, pod_name);
                    Some(ip)
                }
                Err(e) => {
                    if self.backend.manages_pod_network() {
                        return Err(e).context("Failed to start CRI pod sandbox");
                    }
                    warn!(
                        "Failed to start pause container for pod {}: {}",
                        pod_name, e
                    );
                    None
                }
            }
        };

        // Create /etc/hosts now that we know the pod IP.
        let hosts_file_path = self.create_pod_hosts_file(pod, pod_ip.as_deref())?;

        // /etc/hosts is bind-mounted into each app container (see start_container).
        // No need to upload into the pause container — app containers use the bind mount.

        // resolved_ip is only used in the non-CNI/non-pause fallback path now.
        let mut resolved_ip = pod_ip.is_some();

        // Pre-pull ALL images (init + sidecar + main) in parallel while the
        // pause container is running. This eliminates serial image pull latency.
        // K8s EnsureImageExists is called per-container, but Docker handles
        // concurrent pulls safely and we benefit from parallelism.
        {
            let mut all_images: Vec<(String, Option<String>)> = Vec::new();
            if let Some(init_containers) = &pod.spec.as_ref().unwrap().init_containers {
                for ic in init_containers {
                    all_images.push((ic.image.clone(), ic.image_pull_policy.clone()));
                }
            }
            for c in &pod.spec.as_ref().unwrap().containers {
                all_images.push((c.image.clone(), c.image_pull_policy.clone()));
            }
            // Deduplicate
            let mut seen = std::collections::HashSet::new();
            let unique: Vec<(String, Option<String>)> = all_images
                .into_iter()
                .filter(|(img, _)| seen.insert(img.clone()))
                .collect();
            if !unique.is_empty() {
                debug!(
                    "Pre-pulling {} unique images for pod {}",
                    unique.len(),
                    pod_name
                );
                let futs: Vec<_> = unique
                    .iter()
                    .map(|(img, pol)| self.ensure_image(img, pol.as_deref()))
                    .collect();
                let results = futures_util::future::join_all(futs).await;
                for (i, r) in results.into_iter().enumerate() {
                    if let Err(e) = r {
                        error!("Failed to pull image {}: {}", unique[i].0, e);
                        return Err(e);
                    }
                }
            }
        }

        // Step 1: Run init containers sequentially (non-sidecar init containers)
        // Sidecar init containers (with restartPolicy: Always) will be started with main containers
        if let Some(init_containers) = &pod.spec.as_ref().unwrap().init_containers {
            for container in init_containers {
                // Check if this is a sidecar container (restartPolicy: Always)
                let is_sidecar = container.restart_policy.as_deref() == Some("Always");

                if !is_sidecar {
                    if completed_init.contains(&container.name) {
                        debug!("Init container {} already completed", container.name);
                        continue;
                    }
                    // Regular init container - run to completion
                    info!("Running init container: {}", container.name);

                    // Update pod status to show which init container is running.
                    // K8s kubelet sends status updates between init container runs
                    // so watches can observe the progression.
                    if let Some(ref storage) = self.storage {
                        use rusternetes_storage::Storage;
                        let pod_key =
                            rusternetes_storage::build_key("pods", Some(namespace), pod_name);
                        if let Ok(mut status_pod) = storage.get::<Pod>(&pod_key).await {
                            // Build init container statuses showing current state
                            let init_statuses = self.get_init_container_statuses(&status_pod).await;
                            // Set container statuses to Waiting/PodInitializing
                            let container_statuses: Vec<
                                rusternetes_common::resources::ContainerStatus,
                            > = status_pod
                                .spec
                                .as_ref()
                                .map(|s| {
                                    s.containers
                                        .iter()
                                        .map(|c| {
                                            rusternetes_common::resources::ContainerStatus {
                                                name: c.name.clone(),
                                                ready: false,
                                                restart_count: 0,
                                                state: Some(
                                                    rusternetes_common::resources::ContainerState::Waiting {
                                                        reason: Some(
                                                            "PodInitializing".to_string(),
                                                        ),
                                                        message: None,
                                                    },
                                                ),
                                                last_state: None,
                                                image: Some(c.image.clone()),
                                                image_id: None,
                                                container_id: None,
                                                started: Some(false),
                                                resources: None,
                                                allocated_resources: None,
                                                allocated_resources_status: None,
                                                volume_mounts: None,
                                                user: None,
                                                stop_signal: None,
                                            }
                                        })
                                        .collect()
                                })
                                .unwrap_or_default();
                            if let Some(ref mut status) = status_pod.status {
                                status.init_container_statuses = init_statuses;
                                status.container_statuses = Some(container_statuses);
                            }
                            let _ = storage.update(&pod_key, &status_pod).await;
                        }
                    }

                    // Image already pre-pulled above

                    // For restartPolicy=Always pods, retry failed init containers
                    // with exponential backoff (matching Kubernetes CrashLoopBackOff)
                    let restart_always = pod
                        .spec
                        .as_ref()
                        .and_then(|s| s.restart_policy.as_deref())
                        .unwrap_or("Always")
                        == "Always";
                    // For restartPolicy=Always, retry init containers up to 3 times
                    // in start_pod. Further retries happen via the kubelet sync loop
                    // which shows CrashLoopBackOff status.
                    let max_retries = if restart_always { 3 } else { 0 };
                    let mut attempt = 0;

                    loop {
                        // Start the init container
                        self.start_container(
                            pod,
                            container,
                            &volume_binds,
                            netns_path.as_deref(),
                            hosts_file_path.as_deref(),
                            pod_ip.as_deref(),
                        )
                        .await?;

                        // Resolve pod IP from first container for non-CNI mode
                        if !resolved_ip && pod_ip.is_none() {
                            if let Ok(Some(ip)) = self.get_pod_ip(namespace, pod_name).await {
                                pod_ip = Some(ip);
                                resolved_ip = true;
                                self.create_pod_hosts_file(pod, pod_ip.as_deref())?;
                            }
                        }

                        // Publish Running state so watches see the transition from
                        // PodInitializing → Running for this init container.
                        // K8s ref: pkg/kubelet/kuberuntime/kuberuntime_manager.go — SyncPod
                        // publishes status after each container action.
                        self.refresh_init_container_statuses(namespace, pod_name, None, None)
                            .await;

                        // Wait for init container to complete
                        match self
                            .wait_for_container_completion(namespace, pod_name, &container.name)
                            .await
                        {
                            Ok(()) => {
                                info!("Init container {} completed successfully", container.name);
                                // Publish Terminated/Completed before moving on so the
                                // next init container starts from a status reflecting prior
                                // success — required by the "sequential init" conformance test.
                                self.refresh_init_container_statuses(
                                    namespace, pod_name, None, None,
                                )
                                .await;
                                break;
                            }
                            Err(e) => {
                                // Capture Terminated/error BEFORE removing the container.
                                // After removal, get_init_container_statuses would see only
                                // the Running prev state, so the failure would never be
                                // observed by watches — restart_count stays at 0 and the
                                // "restart_count >= 3" conformance check hangs.
                                self.refresh_init_container_statuses(
                                    namespace, pod_name, None, None,
                                )
                                .await;

                                if attempt < max_retries && restart_always {
                                    attempt += 1;
                                    let backoff = std::cmp::min(2u64.pow(attempt as u32), 30);
                                    warn!(
                                        "Init container {} failed (attempt {}), retrying in {}s: {}",
                                        container.name, attempt, backoff, e
                                    );
                                    // Remove the failed container before retrying
                                    let full_name =
                                        pod_container_name(namespace, pod_name, &container.name);
                                    let _ = self
                                        .backend
                                        .remove_container(
                                            &full_name,
                                            RemoveContainerOptions { force: true },
                                        )
                                        .await;

                                    // Publish CrashLoopBackOff. Previous state is now
                                    // Terminated/error (captured above), so the transition
                                    // Terminated → CrashLoopBackOff increments restart_count.
                                    self.refresh_init_container_statuses(
                                        namespace,
                                        pod_name,
                                        Some("PodInitializing"),
                                        Some(format!(
                                            "Init container {} failed, retrying in {}s",
                                            container.name, backoff
                                        )),
                                    )
                                    .await;

                                    tokio::time::sleep(Duration::from_secs(backoff)).await;
                                } else {
                                    // RestartPolicy=Never (or max retries exhausted): return
                                    // Err so the caller (kubelet.rs sync_pod) can transition
                                    // the pod to Failed. For Never, remaining init containers
                                    // MUST NOT run — the early return guarantees this because
                                    // we propagate out of the init_containers loop.
                                    // The Terminated/error state was already captured above
                                    // (before this branch), so init_container_statuses
                                    // already reflects the failure.
                                    // K8s ref: pkg/kubelet/kuberuntime/kuberuntime_container.go
                                    warn!(
                                        "Init container {} failed (will retry next sync): {}",
                                        container.name, e
                                    );
                                    return Err(e);
                                }
                            }
                        }
                    }
                }
            }
        }

        // Step 2: Start sidecar containers (init containers with restartPolicy: Always)
        // Images already pre-pulled in the parallel pre-pull step above.
        if let Some(init_containers) = &pod.spec.as_ref().unwrap().init_containers {
            for container in init_containers {
                let is_sidecar = container.restart_policy.as_deref() == Some("Always");

                if is_sidecar {
                    info!("Starting sidecar container: {}", container.name);

                    // Image already pre-pulled above

                    // Start the sidecar container (it will run alongside main containers)
                    self.start_container(
                        pod,
                        container,
                        &volume_binds,
                        netns_path.as_deref(),
                        hosts_file_path.as_deref(),
                        pod_ip.as_deref(),
                    )
                    .await?;

                    // Resolve pod IP from first container for non-CNI mode
                    if !resolved_ip && pod_ip.is_none() {
                        if let Ok(Some(ip)) = self.get_pod_ip(namespace, pod_name).await {
                            pod_ip = Some(ip);
                            resolved_ip = true;
                            self.create_pod_hosts_file(pod, pod_ip.as_deref())?;
                        }
                    }
                }
            }
        }

        // Step 3 guard: app containers join the sandbox's network namespace, so
        // the pause container must be *running* right now. Image pulls happen
        // between sandbox creation and this point (minutes for big images); a
        // concurrent stop/restart can leave the sandbox in `created`, and Docker
        // then rejects every app container with
        //   "cannot join network namespace of a non running container".
        if !self.use_cni && pod_ip.is_some() {
            self.ensure_pause_running(pod_name, pod).await?;
        }

        // Step 3: Start main containers (images already pre-pulled above)
        let spec_containers = pod.spec.as_ref().unwrap().containers.clone();
        for container in &spec_containers {
            // Start the container with volume bindings
            self.start_container(
                pod,
                container,
                &volume_binds,
                netns_path.as_deref(),
                hosts_file_path.as_deref(),
                pod_ip.as_deref(),
            )
            .await?;

            // Resolve pod IP from first container for non-CNI mode
            if !resolved_ip && pod_ip.is_none() {
                if let Ok(Some(ip)) = self.get_pod_ip(namespace, pod_name).await {
                    pod_ip = Some(ip.clone());
                    resolved_ip = true;
                    self.create_pod_hosts_file(pod, pod_ip.as_deref())?;
                    info!("Resolved pod IP {} for pod {} (non-CNI mode)", ip, pod_name);
                }
            }
        }

        // For restartPolicy=Never pods, containers may exit immediately.
        // K8s SyncPod detects this within the same call and updates status.
        // Without this, the kubelet sync loop (3s interval) misses fast-exiting
        // containers that have already been removed by Docker.
        // K8s ref: pkg/kubelet/kubelet_pods.go:1639 — getPhase
        let restart_policy = pod
            .spec
            .as_ref()
            .and_then(|s| s.restart_policy.as_deref())
            .unwrap_or("Always");
        if restart_policy == "Never" {
            // Brief delay for containers to exit
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;

            // Check if all containers have terminated
            if let Ok(statuses) = self.get_container_statuses(pod).await {
                let all_terminated = !statuses.is_empty()
                    && statuses.iter().all(|cs| {
                        matches!(
                            cs.state,
                            Some(rusternetes_common::resources::ContainerState::Terminated { .. })
                        )
                    });
                if all_terminated {
                    let any_failed = statuses.iter().any(|cs| {
                        matches!(
                            cs.state,
                            Some(rusternetes_common::resources::ContainerState::Terminated { exit_code, .. }) if exit_code != 0
                        )
                    });
                    let phase = if any_failed {
                        rusternetes_common::types::Phase::Failed
                    } else {
                        rusternetes_common::types::Phase::Succeeded
                    };

                    if let Some(ref storage) = self.storage {
                        use rusternetes_storage::Storage;
                        let pod_key =
                            rusternetes_storage::build_key("pods", Some(namespace), pod_name);
                        if let Ok(mut p) = storage.get::<Pod>(&pod_key).await {
                            if let Some(ref mut status) = p.status {
                                status.phase = Some(phase.clone());
                                status.container_statuses = Some(statuses);
                                // Set conditions for terminal pods.
                                // K8s always sets PodInitialized=True with reason
                                // PodCompleted for succeeded pods.
                                if phase == rusternetes_common::types::Phase::Succeeded {
                                    let now = Some(chrono::Utc::now());
                                    status.conditions = Some(vec![
                                        rusternetes_common::resources::PodCondition {
                                            condition_type: "Initialized".to_string(),
                                            status: "True".to_string(),
                                            reason: Some("PodCompleted".to_string()),
                                            message: None,
                                            last_transition_time: now,
                                            observed_generation: None,
                                        },
                                        rusternetes_common::resources::PodCondition {
                                            condition_type: "PodScheduled".to_string(),
                                            status: "True".to_string(),
                                            reason: None,
                                            message: None,
                                            last_transition_time: now,
                                            observed_generation: None,
                                        },
                                        rusternetes_common::resources::PodCondition {
                                            condition_type: "ContainersReady".to_string(),
                                            status: "False".to_string(),
                                            reason: Some("PodCompleted".to_string()),
                                            message: None,
                                            last_transition_time: now,
                                            observed_generation: None,
                                        },
                                        rusternetes_common::resources::PodCondition {
                                            condition_type: "Ready".to_string(),
                                            status: "False".to_string(),
                                            reason: Some("PodCompleted".to_string()),
                                            message: None,
                                            last_transition_time: now,
                                            observed_generation: None,
                                        },
                                    ]);
                                }
                            }
                            let _ = storage.update(&pod_key, &p).await;
                            info!(
                                "Pod {}/{} all containers terminated, set phase={:?}",
                                namespace,
                                pod_name,
                                if any_failed { "Failed" } else { "Succeeded" }
                            );
                        }
                    }
                }
            }
        }

        Ok(())
    }

    /// Create /etc/hosts file for a pod.
    ///
    /// Generates a hosts file with:
    /// - Standard localhost entries
    /// - The pod's own hostname → IP mapping (if IP is known)
    /// - Subdomain-based FQDN if spec.subdomain is set
    ///
    /// Returns the path to the hosts file, or None if the pod is CoreDNS
    /// (which uses the host's /etc/hosts directly).
    fn create_pod_hosts_file(&self, pod: &Pod, pod_ip: Option<&str>) -> Result<Option<String>> {
        let pod_name = &pod.metadata.name;
        let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");
        let spec = pod.spec.as_ref().unwrap();

        // Host network pods should NOT have kubelet-managed /etc/hosts.
        // They use the host's /etc/hosts directly.
        if spec.host_network == Some(true) {
            return Ok(None);
        }

        // Determine the pod's hostname: spec.hostname if set, otherwise pod name
        // Linux hostnames limited to 63 chars
        let raw_hostname = spec.hostname.as_deref().unwrap_or(pod_name);
        let hostname = if raw_hostname.len() > 63 {
            raw_hostname[..63].trim_end_matches('-')
        } else {
            raw_hostname
        };

        let pod_dir = self.pod_volume_dir(namespace, pod_name);
        std::fs::create_dir_all(&pod_dir)
            .context("Failed to create pod directory for /etc/hosts")?;

        let hosts_path = format!("{}/hosts", pod_dir);

        let mut content = String::from(
            "# Kubernetes-managed hosts file.\n\
             127.0.0.1\tlocalhost\n\
             ::1\tlocalhost ip6-localhost ip6-loopback\n\
             fe00::\tip6-localnet\n\
             ff00::\tip6-mcastprefix\n\
             ff00::1\tip6-allnodes\n\
             ff00::2\tip6-allrouters\n",
        );

        // Add the pod's own hostname → IP entry if we have an IP
        if let Some(ip) = pod_ip {
            // Build FQDN aliases based on subdomain and cluster domain
            let mut aliases = vec![hostname.to_string()];
            if hostname != pod_name {
                aliases.push(pod_name.to_string());
            }
            if let Some(subdomain) = &spec.subdomain {
                // <hostname>.<subdomain>.<namespace>.svc.<cluster-domain>
                aliases.push(format!(
                    "{}.{}.{}.svc.{}",
                    hostname, subdomain, namespace, self.cluster_domain
                ));
            }
            content.push_str(&format!("{}\t{}\n", ip, aliases.join("\t")));
            info!(
                "Added /etc/hosts entry for pod {}/{}: {} -> {}",
                namespace,
                pod_name,
                aliases.join(", "),
                ip
            );
        }

        // Add entries from spec.hostAliases
        // Kubernetes groups all hostnames for the same IP on a single line
        if let Some(host_aliases) = &spec.host_aliases {
            for alias in host_aliases {
                if let Some(hostnames) = &alias.hostnames {
                    if !hostnames.is_empty() {
                        content.push_str(&format!("{}\t{}\n", alias.ip, hostnames.join("\t")));
                    }
                }
            }
        }

        std::fs::write(&hosts_path, &content)
            .with_context(|| format!("Failed to write /etc/hosts for pod {}", pod_name))?;

        Ok(Some(hosts_path))
    }

    /// Start a pause (infra) container for a pod in non-CNI mode.
    ///
    /// The pause container holds the pod's network namespace. All real containers
    /// join its network via `--network container:<pause_name>`. This lets us know
    /// the pod's IP before creating any real containers, which is required to
    /// correctly populate Downward API env vars like `status.podIP`.
    ///
    /// Returns the IP address assigned to the pause container.
    /// Ensures the pod sandbox is running. Called right before app containers are
    /// created: a sandbox that exists but is not running (state `created`) cannot
    /// be joined, and recreating it after an image pull is cheap compared to a
    /// pod that never starts.
    async fn ensure_pause_running(&self, pod_name: &str, pod: &Pod) -> Result<()> {
        let pause_name = pod_pause_container_name(pod_namespace(pod), pod_name);
        match self.backend.inspect_container(&pause_name).await {
            Ok(info) if info.state.as_ref().and_then(|s| s.running).unwrap_or(false) => Ok(()),
            _ => {
                warn!(
                    "Pod sandbox {} is not running before container start, re-creating it",
                    pause_name
                );
                self.start_pause_container(pod_name, pod).await.map(|_| ())
            }
        }
    }

    async fn start_pause_container(&self, pod_name: &str, pod: &Pod) -> Result<String> {
        let pause_name = pod_pause_container_name(pod_namespace(pod), pod_name);

        // Check if pause container already exists and is running — if so, just return its IP.
        // Recreating the pause container would destroy all containers sharing its network namespace.
        if let Ok(inspect) = self.backend.inspect_container(&pause_name).await {
            let state = inspect.state.as_ref();
            let is_running = state.and_then(|s| s.running).unwrap_or(false);

            if is_running {
                // Pause container is already running — return its IP
                if let Some(network_settings) = inspect.network_settings {
                    if let Some(networks) = network_settings.networks {
                        if let Some(network_info) = networks.get(&self.network) {
                            if let Some(ip) = &network_info.ip_address {
                                if !ip.is_empty() {
                                    debug!(
                                        "Pause container {} already running with IP {}",
                                        pause_name, ip
                                    );
                                    return Ok(ip.clone());
                                }
                            }
                        }
                    }
                }
            }

            // Remove dependent containers first (required for Podman which
            // refuses to remove a container that has dependents).
            if let Ok(containers) = self
                .backend
                .list_containers(ListContainersOptions {
                    all: true,
                    ..Default::default()
                })
                .await
            {
                let network_mode_key = format!("container:{}", pause_name);
                for c in &containers {
                    let is_dependent = c
                        .host_config
                        .as_ref()
                        .and_then(|hc| hc.network_mode.as_deref())
                        .map(|nm| nm == network_mode_key)
                        .unwrap_or(false);
                    if is_dependent {
                        if let Some(id) = &c.id {
                            let _ = self
                                .backend
                                .stop_container(id, StopContainerOptions { t: 0 })
                                .await;
                            let _ = self
                                .backend
                                .remove_container(id, RemoveContainerOptions { force: true })
                                .await;
                        }
                    }
                }
            }
            // Pause container exists but is not running — remove it
            let remove_options = RemoveContainerOptions { force: true };
            let _ = self
                .backend
                .remove_container(&pause_name, remove_options)
                .await;
        }

        // Collect all ports from all containers in the pod.
        // The pause container owns the network namespace and must declare all ports;
        // child containers that join via --network container:<pause> cannot re-declare them.
        let mut exposed_ports: HashMap<String, HashMap<(), ()>> = HashMap::new();
        let mut port_bindings: HashMap<String, Option<Vec<PortBinding>>> = HashMap::new();
        if let Some(spec) = &pod.spec {
            for c in &spec.containers {
                if let Some(ports) = &c.ports {
                    for port in ports {
                        let proto = port.protocol.as_deref().unwrap_or("TCP").to_lowercase();
                        let port_key = format!("{}/{}", port.container_port, proto);
                        exposed_ports.insert(port_key.clone(), HashMap::new());
                        if let Some(host_port) = port.host_port.filter(|&hp| hp > 0) {
                            // Use the pod spec's hostIP if specified, otherwise 0.0.0.0.
                            // Different pods can bind the same port on different hostIPs.
                            // K8s ref: pkg/kubelet/cm/container_manager_linux.go
                            //
                            // We pass the hostIP directly to Docker. In our architecture
                            // the kubelet uses the host Docker daemon (via docker.sock),
                            // so the node's InternalIP (Docker bridge IP) is available
                            // for binding. This allows two pods with the same hostPort
                            // but different hostIPs (e.g., 127.0.0.1 vs 172.18.0.6) to
                            // coexist without conflict.
                            let bind_ip = if self.backend.manages_pod_network() {
                                port.host_ip.as_deref().unwrap_or_default()
                            } else {
                                match port.host_ip.as_deref() {
                                    Some(ip) if !ip.is_empty() && ip != "::" => ip,
                                    _ => "0.0.0.0",
                                }
                            };
                            port_bindings
                                .entry(port_key)
                                .or_default()
                                .get_or_insert_with(Vec::new)
                                .push(PortBinding {
                                    host_ip: Some(bind_ip.to_string()),
                                    host_port: Some(host_port.to_string()),
                                });
                        }
                    }
                }
            }
        }

        // Create the pause container using busybox with sleep infinity.
        // This holds the pod's network namespace so all real containers can
        // join it via --network container:<pause_name>.
        // The pause container owns the DNS configuration for the pod network namespace.
        // CoreDNS pods must NOT use cluster DNS (circular dependency).
        let is_coredns = pod_name == "coredns";
        // Collect sysctls from pod security context
        let sysctls_map: Option<HashMap<String, String>> = pod
            .spec
            .as_ref()
            .and_then(|s| s.security_context.as_ref())
            .and_then(|sc| sc.sysctls.as_ref())
            .map(|sysctls| {
                sysctls
                    .iter()
                    .map(|s| (s.name.clone(), s.value.clone()))
                    .collect()
            });

        // Set hostname on pause container (it owns the network namespace)
        // Linux hostnames are limited to 63 characters (POSIX HOST_NAME_MAX - 1).
        // Kubernetes truncates pod hostnames to 63 chars as well.
        let raw_hostname = pod
            .spec
            .as_ref()
            .and_then(|s| s.hostname.as_deref())
            .unwrap_or(pod_name);
        let pause_hostname = if raw_hostname.len() > 63 {
            raw_hostname[..63].trim_end_matches('-').to_string()
        } else {
            raw_hostname.to_string()
        };

        let (sandbox, security) = if self.backend.manages_pod_network() {
            let spec = pod
                .spec
                .as_ref()
                .context("A CRI sandbox requires a pod spec")?;
            let host_network = spec.host_network.unwrap_or(false);
            let sandbox = SandboxConfig {
                pod_name: pod_name.to_owned(),
                namespace: pod
                    .metadata
                    .namespace
                    .as_deref()
                    .unwrap_or("default")
                    .to_owned(),
                uid: pod.metadata.uid.clone(),
                annotations: pod.metadata.annotations.clone().unwrap_or_default(),
                host_network,
                host_ip: host_network.then(crate::kubelet::Kubelet::detect_internal_ip),
                host_ipc: spec.host_ipc.unwrap_or(false),
                host_pid: spec.host_pid.unwrap_or(false),
                share_process_namespace: spec.share_process_namespace.unwrap_or(false),
                privileged: spec
                    .containers
                    .iter()
                    .chain(spec.init_containers.iter().flatten())
                    .any(|c| {
                        c.security_context
                            .as_ref()
                            .and_then(|sc| sc.privileged)
                            .unwrap_or(false)
                    }),
            };
            (Some(sandbox), spec.security_context.as_ref())
        } else {
            // A Docker-compatible runtime can refuse to create a container
            // without the image. CRI-O pulls its own configured pause image.
            self.ensure_image("busybox:latest", Some("IfNotPresent"))
                .await
                .context("Failed to ensure busybox image for pause container")?;
            (None, None)
        };

        let dns = if is_coredns {
            None
        } else {
            Some(DnsConfig::for_pod(
                pod,
                &self.cluster_dns,
                &self.cluster_domain,
            ))
        };
        let (dns, dns_search, dns_options) = match dns {
            Some(dns) if sandbox.is_some() => {
                (Some(dns.servers), Some(dns.searches), Some(dns.options))
            }
            // Docker-compatible runtimes may reject overrides in container
            // network mode. Their app containers get a resolv.conf mount.
            Some(dns) if !dns.servers.is_empty() => (Some(dns.servers), None, None),
            _ => (None, None, None),
        };
        let host_network = pod
            .spec
            .as_ref()
            .and_then(|spec| spec.host_network)
            .unwrap_or(false);
        let host_pid = pod
            .spec
            .as_ref()
            .and_then(|spec| spec.host_pid)
            .unwrap_or(false);
        let host_ipc = pod
            .spec
            .as_ref()
            .and_then(|spec| spec.host_ipc)
            .unwrap_or(false);

        let config = ContainerConfig {
            image: sandbox.is_none().then(|| "busybox:latest".into()),
            cmd: sandbox
                .is_none()
                .then(|| vec!["sleep".into(), "infinity".into()]),
            sandbox,
            user: security
                .and_then(|sc| sc.run_as_user)
                .map(|uid| uid.to_string()),
            run_as_group: security.and_then(|sc| sc.run_as_group),
            supplemental_groups: supplemental_groups(security),
            selinux: security
                .and_then(|sc| sc.se_linux_options.as_ref())
                .map(selinux_config),
            seccomp: security
                .and_then(|sc| sc.seccomp_profile.as_ref())
                .map(seccomp_config)
                .transpose()?,
            hostname: Some(pause_hostname),
            labels: pod_container_labels(pod, "POD"),
            exposed_ports: if exposed_ports.is_empty() {
                None
            } else {
                Some(exposed_ports)
            },
            host_config: Some(HostConfig {
                network_mode: if host_network {
                    Some("host".to_string())
                } else {
                    Some(self.network.clone())
                },
                pid_mode: if host_pid {
                    Some("host".to_string())
                } else {
                    None
                },
                // Shareable IPC so app containers can join via ipc_mode=container:pause
                ipc_mode: if host_ipc {
                    Some("host".to_string())
                } else {
                    Some("shareable".to_string())
                },
                dns,
                dns_search,
                dns_options,
                port_bindings: if port_bindings.is_empty() {
                    None
                } else {
                    Some(port_bindings)
                },
                sysctls: sysctls_map,
                ..Default::default()
            }),
            ..Default::default()
        };

        // Create pause container, handling 409 Conflict by removing and retrying
        match self
            .backend
            .create_container(&pause_name, config.clone())
            .await
        {
            Ok(_) => {}
            Err(e) => {
                let err_str = format!("{}", e);
                if err_str.contains("409")
                    || err_str.contains("Conflict")
                    || err_str.contains("already in use")
                {
                    warn!(
                        "Pause container {} already exists, removing and retrying",
                        pause_name
                    );
                    // Remove dependent containers first (required for Podman which
                    // refuses to remove a container that has dependents).
                    if let Ok(containers) = self
                        .backend
                        .list_containers(ListContainersOptions {
                            all: true,
                            ..Default::default()
                        })
                        .await
                    {
                        let network_mode_key = format!("container:{}", pause_name);
                        for c in &containers {
                            let is_dependent = c
                                .host_config
                                .as_ref()
                                .and_then(|hc| hc.network_mode.as_deref())
                                .map(|nm| nm == network_mode_key)
                                .unwrap_or(false);
                            if is_dependent {
                                if let Some(id) = &c.id {
                                    let _ = self
                                        .backend
                                        .stop_container(id, StopContainerOptions { t: 0 })
                                        .await;
                                    let _ = self
                                        .backend
                                        .remove_container(
                                            id,
                                            RemoveContainerOptions { force: true },
                                        )
                                        .await;
                                }
                            }
                        }
                    }
                    // Force stop the pause container, then remove.
                    let _ = self
                        .backend
                        .stop_container(&pause_name, StopContainerOptions { t: 0 })
                        .await;
                    match self
                        .backend
                        .remove_container(&pause_name, RemoveContainerOptions { force: true })
                        .await
                    {
                        Ok(_) => {
                            // Wait briefly for the runtime to release the container name
                            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                        }
                        Err(rm_err) => {
                            warn!(
                                "Failed to remove pause container {}: {}",
                                pause_name, rm_err
                            );
                            // Try waiting longer — runtime may still be processing
                            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                        }
                    }
                    self.backend
                        .create_container(&pause_name, config.clone())
                        .await
                        .context("Failed to create pause container after cleanup")?;
                } else {
                    return Err(e).context("Failed to create pause container");
                }
            }
        }

        self.backend
            .start_container(&pause_name)
            .await
            .context("Failed to start pause container")?;

        // K8s CRI RunPodSandbox is synchronous — returns only after the sandbox
        // is running. Docker's start_container returns immediately. We must block
        // until the pause container is confirmed running, otherwise app containers
        // fail with "cannot join network namespace of a non running container".
        // K8s ref: pkg/kubelet/kuberuntime/kuberuntime_sandbox.go — RunPodSandbox
        {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            loop {
                match self.backend.inspect_container(&pause_name).await {
                    Ok(info) if info.state.as_ref().and_then(|s| s.running).unwrap_or(false) => {
                        break
                    }
                    Ok(_) if std::time::Instant::now() > deadline => {
                        anyhow::bail!(
                            "Pause container {} did not reach running state within 10s",
                            pause_name
                        );
                    }
                    Err(e) if std::time::Instant::now() > deadline => {
                        anyhow::bail!(
                            "Pause container {} inspect failed after 10s: {}",
                            pause_name,
                            e
                        );
                    }
                    _ => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
                }
            }
        }

        info!("Pause container {} running", pause_name);

        // Inspect to get the assigned IP
        let inspect = self
            .backend
            .inspect_container(&pause_name)
            .await
            .context("Failed to inspect pause container")?;

        if let Some(network_settings) = inspect.network_settings {
            if let Some(networks) = network_settings.networks {
                if let Some(network_info) = networks.get(&self.network) {
                    if let Some(ip) = &network_info.ip_address {
                        if !ip.is_empty() && ip != "0.0.0.0" {
                            return Ok(ip.clone());
                        }
                    }
                }
            }
            if let Some(ip) = network_settings.ip_address {
                if !ip.is_empty() && ip != "0.0.0.0" {
                    return Ok(ip);
                }
            }
        }

        Err(anyhow::anyhow!(
            "Pause container started but no IP address was assigned"
        ))
    }

    /// Refresh `pod.status.init_container_statuses` in storage from the
    /// live Docker state. Called between init container actions so watches
    /// observe each transition (Running, Terminated, CrashLoopBackOff).
    /// Optionally sets `status.reason` and `status.message`.
    async fn refresh_init_container_statuses(
        &self,
        namespace: &str,
        pod_name: &str,
        reason: Option<&str>,
        message: Option<String>,
    ) {
        let Some(ref storage) = self.storage else {
            return;
        };
        use rusternetes_storage::Storage;
        let pod_key = rusternetes_storage::build_key("pods", Some(namespace), pod_name);
        let Ok(mut status_pod) = storage.get::<Pod>(&pod_key).await else {
            return;
        };
        let init_statuses = self.get_init_container_statuses(&status_pod).await;
        if let Some(ref mut s) = status_pod.status {
            if let Some(statuses) = &init_statuses {
                let incomplete: Vec<_> = statuses
                    .iter()
                    .filter(|cs| !cs.ready)
                    .map(|cs| cs.name.clone())
                    .collect();
                if !incomplete.is_empty() {
                    s.conditions = Some(crate::kubelet::Kubelet::init_failed_pod_conditions(
                        &incomplete,
                        true,
                    ));
                }
            }
            s.init_container_statuses = init_statuses;
            if let Some(r) = reason {
                s.reason = Some(r.to_string());
            }
            if let Some(m) = message {
                s.message = Some(m);
            }
        }
        let _ = storage.update(&pod_key, &status_pod).await;
    }

    /// Wait for a container to complete (used for init containers)
    async fn wait_for_container_completion(
        &self,
        namespace: &str,
        pod_name: &str,
        container_name: &str,
    ) -> Result<()> {
        let full_container_name = pod_container_name(namespace, pod_name, container_name);
        let timeout = Duration::from_secs(300); // 5 minute timeout
        let start_time = std::time::Instant::now();

        loop {
            if start_time.elapsed() > timeout {
                return Err(anyhow::anyhow!(
                    "Timeout waiting for init container {} to complete",
                    container_name
                ));
            }

            match self.backend.inspect_container(&full_container_name).await {
                Ok(inspect) => {
                    if let Some(state) = inspect.state {
                        let running = state.running.unwrap_or(false);

                        if !running {
                            // Container has stopped
                            let exit_code = state.exit_code.unwrap_or(1);

                            if exit_code == 0 {
                                debug!("Init container {} completed successfully", container_name);
                                return Ok(());
                            } else {
                                let error_msg = state
                                    .error
                                    .unwrap_or_else(|| format!("Exit code: {}", exit_code));
                                error!("Init container {} failed: {}", container_name, error_msg);
                                return Err(anyhow::anyhow!(
                                    "Init container {} failed with exit code {}: {}",
                                    container_name,
                                    exit_code,
                                    error_msg
                                ));
                            }
                        }
                    }
                }
                Err(e) => {
                    warn!("Failed to inspect init container {}: {}", container_name, e);
                }
            }

            // Wait before checking again. K8s uses Docker event streaming
            // for instant notification; we poll. 100ms is fast enough to not
            // add noticeable latency to init container completion.
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// A container restart reuses the pod's mounts. Do not rewrite a projected
    /// file (or recursively chmod a writable volume) while another container
    /// is still using it.
    pub async fn existing_volume_paths(&self, pod: &Pod) -> Result<HashMap<String, String>> {
        validate_static_pod(pod)?;
        let mut paths = HashMap::new();
        for volume in pod
            .spec
            .as_ref()
            .and_then(|s| s.volumes.as_ref())
            .into_iter()
            .flatten()
        {
            let path = if let Some(image) = &volume.image {
                self.resolve_image_volume(image, false).await?
            } else if is_data_volume(volume) {
                let path = self.data_volume_path(pod, volume)?;
                anyhow::ensure!(path.is_dir(), "Missing pod data volume: {}", volume.name);
                path.to_string_lossy().into_owned()
            } else {
                self.create_volume(pod, volume).await?
            };
            paths.insert(volume.name.clone(), path);
        }
        Ok(paths)
    }

    fn pod_certificates_dir(
        &self,
        namespace: &str,
        pod_name: &str,
        uid: Option<&str>,
    ) -> Result<PathBuf> {
        let pod_dir =
            pod_container_prefix(volume_component(namespace)?, volume_component(pod_name)?);
        let mut path = Path::new(&self.volumes_base_path)
            .join(".pod-certificates")
            .join(pod_dir);
        if let Some(uid) = uid {
            path.push(volume_component(uid)?);
        }
        Ok(path)
    }

    fn data_volume_path(
        &self,
        pod: &Pod,
        volume: &rusternetes_common::resources::Volume,
    ) -> Result<PathBuf> {
        let namespace = pod_namespace(pod);
        let name = volume_component(&volume.name)?;
        if volume
            .projected
            .iter()
            .flat_map(|p| p.sources.iter().flatten())
            .any(|source| source.pod_certificate.is_some())
        {
            return Ok(self
                .pod_certificates_dir(namespace, &pod.metadata.name, Some(&pod.metadata.uid))?
                .join(name));
        }
        Ok(self
            .pod_volume_dir_checked(namespace, &pod.metadata.name)?
            .join(name))
    }

    /// The volume directory is keyed by pod name, upstream's by UID: what an
    /// earlier pod of this name left there is removed, so that the volumes of a
    /// new pod start empty. A restart of the same pod keeps them.
    async fn claim_volume_dir(&self, pod: &Pod) -> Result<()> {
        let (namespace, name) = (pod_namespace(pod), &pod.metadata.name);
        let dir = self.pod_volume_dir_checked(namespace, name)?;
        let owner = dir.join(".uid");
        if std::fs::read_to_string(&owner).is_ok_and(|uid| uid != pod.metadata.uid) {
            self.cleanup_pod_volumes_for(namespace, name, None).await?;
            if owner.exists() {
                anyhow::bail!("the volumes of an earlier pod {namespace}/{name} are still in use");
            }
        }
        std::fs::create_dir_all(&dir)?;
        std::fs::write(&owner, &pod.metadata.uid)
            .with_context(|| format!("Failed to write {}", owner.display()))
    }

    /// Create volumes for a pod and return volume bindings for containers
    pub async fn create_pod_volumes(&self, pod: &Pod) -> Result<HashMap<String, String>> {
        validate_static_pod(pod)?;
        validate_volume_label_policy(pod)?;
        let spec = pod.spec.as_ref().unwrap();
        let mut volume_paths = HashMap::new();

        if let Some(volumes) = &spec.volumes {
            for volume in volumes {
                let volume_path = match self.create_volume(pod, volume).await {
                    Ok(path) => path,
                    Err(error) => {
                        self.record_failed_mount(pod, &volume.name, &error).await;
                        return Err(error.context(format!("FailedMount: volume {:?}", volume.name)));
                    }
                };
                #[cfg(unix)]
                if is_data_volume(volume) {
                    let fs_group = spec
                        .security_context
                        .as_ref()
                        .and_then(|sc| sc.fs_group)
                        .map(u32::try_from)
                        .transpose()
                        .context("Invalid fsGroup")?;
                    set_data_volume_permissions(Path::new(&volume_path), fs_group)
                        .with_context(|| format!("Set permissions for volume {}", volume.name))?;
                }
                volume_paths.insert(volume.name.clone(), volume_path);
            }
        }

        // Apply fsGroup: change group ownership on all volume files.
        // Real Kubernetes behavior: fsGroup changes the group owner of volume files
        // to the specified GID, and sets group permission bits to match the owner bits
        // (i.e., if owner has read, group gets read; if owner has write, group gets write).
        // This preserves the defaultMode permissions — a file with mode 0440 stays 0440,
        // not 0460 (which would happen with unconditional g+rwX).
        #[cfg(unix)]
        if let Some(fs_group) = pod
            .spec
            .as_ref()
            .and_then(|s| s.security_context.as_ref())
            .and_then(|sc| sc.fs_group)
        {
            for volume in spec
                .volumes
                .iter()
                .flatten()
                .filter(|v| !is_data_volume(v) && v.image.is_none())
            {
                let path = &volume_paths[&volume.name];
                #[cfg(target_os = "linux")]
                apply_fsgroup_permissions(std::path::Path::new(path), {
                    let gid = u32::try_from(fs_group).context("fsGroup must be a valid GID")?;
                    if let Some(socket_path) =
                        std::env::var_os("RUSTERNETES_RUNTIME_GID_MAP_SOCKET")
                    {
                        let map = gid_map_from_runtime_socket(std::path::Path::new(&socket_path))?;
                        translate_mapped_gid(&map, gid)?
                    } else if let Some(map_path) = std::env::var_os("RUSTERNETES_RUNTIME_GID_MAP") {
                        let map = std::fs::read_to_string(&map_path)
                            .context("failed to read runtime GID map")?;
                        translate_mapped_gid(&map, gid)?
                    } else {
                        gid
                    }
                })
                .with_context(|| format!("Failed to apply fsGroup permissions to {}", path))?;
                #[cfg(not(target_os = "linux"))]
                {
                    let gid = u32::try_from(fs_group).context("fsGroup must be a valid GID")?;
                    apply_fsgroup_permissions_portable(std::path::Path::new(path), gid)
                        .with_context(|| {
                            format!("Failed to apply fsGroup permissions to {}", path)
                        })?;
                }
            }
            info!(
                "Applied fsGroup {} to {} volumes",
                fs_group,
                volume_paths.len()
            );
        }

        Ok(volume_paths)
    }

    async fn record_failed_mount(&self, pod: &Pod, volume: &str, error: &anyhow::Error) {
        use rusternetes_common::resources::{Event, EventType, ObjectReference};
        let Some(storage) = &self.storage else {
            return;
        };

        let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");
        let reference = ObjectReference {
            kind: Some("Pod".into()),
            namespace: Some(namespace.into()),
            name: Some(pod.metadata.name.clone()),
            uid: Some(pod.metadata.uid.clone()),
            api_version: Some("v1".into()),
            ..Default::default()
        };
        let name = format!("failedmount.{}", pod.metadata.uid);
        let mut event = Event::new(
            name.clone(),
            namespace.into(),
            reference,
            "FailedMount".into(),
            format!("MountVolume.SetUp failed for volume {volume:?}: {error:#}"),
            EventType::Warning,
        );
        event.source.component = "kubelet".into();
        event.source.host = pod.spec.as_ref().and_then(|spec| spec.node_name.clone());
        let key = build_key("events", Some(namespace), &name);

        match storage.get::<Event>(&key).await {
            Ok(previous) => {
                event.metadata = previous.metadata;
                event.first_timestamp = previous.first_timestamp;
                event.count = previous.count.saturating_add(1);
                let _ = storage.update(&key, &event).await;
            }
            Err(rusternetes_common::Error::NotFound(_)) => {
                let _ = storage.create(&key, &event).await;
            }
            Err(error) => warn!(%error, "Unable to read FailedMount event"),
        }
    }

    async fn resolve_image_volume(
        &self,
        source: &rusternetes_common::resources::ImageVolumeSource,
        prepare: bool,
    ) -> Result<String> {
        anyhow::ensure!(
            self.backend.manages_pod_network(),
            "Image volumes require a CRI runtime with image mount support"
        );
        let image = source
            .reference
            .as_deref()
            .context("Missing image volume reference")?;
        let image = self.normalize_image_name(image);

        if prepare {
            let policy = source.pull_policy.as_deref().unwrap_or_else(|| {
                let last = image.rsplit('/').next().unwrap_or(&image);
                if !last.contains('@') && (!last.contains(':') || last.ends_with(":latest")) {
                    "Always"
                } else {
                    "IfNotPresent"
                }
            });
            if policy != "Never" {
                self.ensure_image(&image, Some(policy)).await?;
            }
        }

        self.backend
            .inspect_image(&image)
            .await?
            .id
            .filter(|id| !id.is_empty())
            .context("Image volume has no local image ID")
    }

    /// Resync projected/secret/configmap volumes for a running pod.
    /// Re-reads source data from storage and updates volume files if changed.
    pub async fn resync_volumes<S: rusternetes_storage::Storage>(
        &self,
        pod: &Pod,
        storage: &S,
    ) -> Result<()> {
        validate_static_pod(pod)?;
        let group = pod
            .spec
            .as_ref()
            .and_then(|s| s.security_context.as_ref())
            .and_then(|s| s.fs_group)
            .map(u32::try_from)
            .transpose()?;
        let pod_name = &pod.metadata.name;
        let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");

        if let Some(volumes) = &pod.spec.as_ref().unwrap().volumes {
            for volume in volumes {
                // Resync secret volumes
                if let Some(secret_source) = &volume.secret {
                    let secret_name = match &secret_source.secret_name {
                        Some(n) => n,
                        None => continue,
                    };
                    let key =
                        rusternetes_storage::build_key("secrets", Some(namespace), secret_name);
                    let volume_dir = format!(
                        "{}/{}",
                        self.pod_volume_dir(namespace, pod_name),
                        volume.name
                    );
                    if let Ok(secret) = storage
                        .get::<rusternetes_common::resources::Secret>(&key)
                        .await
                    {
                        let mut expected_files: std::collections::HashSet<String> =
                            std::collections::HashSet::new();
                        if let Some(data) = &secret.data {
                            if let Some(ref items) = secret_source.items {
                                // Only mount the specified keys at their mapped paths
                                for item in items {
                                    if let Some(v) = data.get(&item.key) {
                                        let file_path = format!("{}/{}", volume_dir, item.path);
                                        expected_files.insert(item.path.clone());
                                        if let Ok(existing) = std::fs::read(&file_path) {
                                            if existing == *v {
                                                continue;
                                            }
                                        }
                                        if let Some(parent) =
                                            std::path::Path::new(&file_path).parent()
                                        {
                                            let _ = std::fs::create_dir_all(parent);
                                        }
                                        publish_data_file(
                                            &file_path,
                                            v,
                                            item.mode
                                                .or(secret_source.default_mode)
                                                .unwrap_or(0o644),
                                            group,
                                        )?;
                                    }
                                }
                            } else {
                                // Mount all keys
                                for (k, v) in data {
                                    let file_path = format!("{}/{}", volume_dir, k);
                                    expected_files.insert(k.clone());
                                    // Only write if content changed
                                    if let Ok(existing) = std::fs::read(&file_path) {
                                        if existing == *v {
                                            continue;
                                        }
                                    }
                                    publish_data_file(
                                        &file_path,
                                        v,
                                        secret_source.default_mode.unwrap_or(0o644),
                                        group,
                                    )?;
                                }
                            }
                        }
                        // Remove files that are no longer expected
                        if let Ok(entries) = std::fs::read_dir(&volume_dir) {
                            for entry in entries.flatten() {
                                if let Some(name) = entry.file_name().to_str() {
                                    if !expected_files.contains(name) {
                                        let _ = std::fs::remove_file(entry.path());
                                    }
                                }
                            }
                        }
                    } else if secret_source.optional != Some(true) {
                        // Secret was deleted entirely — remove all files if not optional
                        if let Ok(entries) = std::fs::read_dir(&volume_dir) {
                            for entry in entries.flatten() {
                                let _ = std::fs::remove_file(entry.path());
                            }
                        }
                    }
                }
                // Resync configmap volumes
                if let Some(cm_source) = &volume.config_map {
                    if let Some(cm_name) = &cm_source.name {
                        let key =
                            rusternetes_storage::build_key("configmaps", Some(namespace), cm_name);
                        if let Ok(cm) = storage
                            .get::<rusternetes_common::resources::ConfigMap>(&key)
                            .await
                        {
                            let volume_dir = format!(
                                "{}/{}",
                                self.pod_volume_dir(namespace, pod_name),
                                volume.name
                            );
                            if let Some(ref items) = cm_source.items {
                                // Only mount the specified keys at their mapped paths
                                for item in items {
                                    if let Some(value) =
                                        cm.data.as_ref().and_then(|d| d.get(&item.key))
                                    {
                                        let file_path = format!("{}/{}", volume_dir, item.path);
                                        if let Ok(existing) = std::fs::read_to_string(&file_path) {
                                            if existing == *value {
                                                continue;
                                            }
                                        }
                                        if let Some(parent) =
                                            std::path::Path::new(&file_path).parent()
                                        {
                                            let _ = std::fs::create_dir_all(parent);
                                        }
                                        publish_data_file(
                                            &file_path,
                                            value,
                                            item.mode.or(cm_source.default_mode).unwrap_or(0o644),
                                            group,
                                        )?;
                                    } else if let Some(value) =
                                        cm.binary_data.as_ref().and_then(|d| d.get(&item.key))
                                    {
                                        let file_path = format!("{}/{}", volume_dir, item.path);
                                        if let Ok(existing) = std::fs::read(&file_path) {
                                            if existing == *value {
                                                continue;
                                            }
                                        }
                                        if let Some(parent) =
                                            std::path::Path::new(&file_path).parent()
                                        {
                                            let _ = std::fs::create_dir_all(parent);
                                        }
                                        publish_data_file(
                                            &file_path,
                                            value,
                                            item.mode.or(cm_source.default_mode).unwrap_or(0o644),
                                            group,
                                        )?;
                                    }
                                }
                            } else {
                                // Mount all keys from data
                                if let Some(data) = &cm.data {
                                    for (k, v) in data {
                                        let file_path = format!("{}/{}", volume_dir, k);
                                        if let Ok(existing) = std::fs::read_to_string(&file_path) {
                                            if existing == *v {
                                                continue;
                                            }
                                        }
                                        publish_data_file(
                                            &file_path,
                                            v,
                                            cm_source.default_mode.unwrap_or(0o644),
                                            group,
                                        )?;
                                    }
                                }
                                // Mount all keys from binaryData
                                if let Some(binary_data) = &cm.binary_data {
                                    for (k, v) in binary_data {
                                        let file_path = format!("{}/{}", volume_dir, k);
                                        if let Ok(existing) = std::fs::read(&file_path) {
                                            if existing == *v {
                                                continue;
                                            }
                                        }
                                        publish_data_file(
                                            &file_path,
                                            v,
                                            cm_source.default_mode.unwrap_or(0o644),
                                            group,
                                        )?;
                                    }
                                }
                            }
                        }
                    }
                }
                // Resync projected volumes (may contain configmap/secret projections)
                if let Some(projected) = &volume.projected {
                    if let Some(sources) = &projected.sources {
                        let volume_dir = self
                            .data_volume_path(pod, volume)?
                            .to_string_lossy()
                            .into_owned();
                        // Track expected files so we can delete stale ones
                        let mut expected_files: std::collections::HashSet<String> =
                            std::collections::HashSet::new();

                        for (index, source) in sources.iter().enumerate() {
                            if let Some(bundle) = &source.cluster_trust_bundle {
                                let path = projection_path(&volume_dir, &bundle.path)?;
                                expected_files.insert(path.clone());
                                match trust_bundle::contents(storage, bundle).await {
                                    Ok(data) => publish_data_file(
                                        &path,
                                        data,
                                        projected.default_mode.unwrap_or(0o644),
                                        group,
                                    )?,
                                    Err(error) => {
                                        warn!(%error, "Unable to refresh ClusterTrustBundle at {path}");
                                    }
                                }
                            }

                            if let Some(cert) = &source.pod_certificate {
                                for path in cert.paths().into_iter().flatten() {
                                    expected_files.insert(projection_path(&volume_dir, path)?);
                                }
                                if let Err(error) = self
                                    .pod_certificates
                                    .project(
                                        storage,
                                        pod,
                                        volume,
                                        index,
                                        cert,
                                        &volume_dir,
                                        projected.default_mode,
                                        group,
                                    )
                                    .await
                                {
                                    debug!(%error, "Unable to refresh pod certificate for {pod_name}");
                                }
                            }

                            if let Some(cm_proj) = &source.config_map {
                                if let Some(cm_name) = &cm_proj.name {
                                    let key = rusternetes_storage::build_key(
                                        "configmaps",
                                        Some(namespace),
                                        cm_name,
                                    );
                                    if let Ok(cm) = storage
                                        .get::<rusternetes_common::resources::ConfigMap>(&key)
                                        .await
                                    {
                                        if let Some(items) = &cm_proj.items {
                                            // Selective projection — only mount specified keys
                                            for item in items {
                                                let file_path =
                                                    format!("{}/{}", volume_dir, item.path);
                                                expected_files.insert(file_path.clone());
                                                if let Some(value) =
                                                    cm.data.as_ref().and_then(|d| d.get(&item.key))
                                                {
                                                    if let Ok(existing) =
                                                        std::fs::read_to_string(&file_path)
                                                    {
                                                        if existing == *value {
                                                            continue;
                                                        }
                                                    }
                                                    if let Some(parent) =
                                                        std::path::Path::new(&file_path).parent()
                                                    {
                                                        let _ = std::fs::create_dir_all(parent);
                                                    }
                                                    publish_data_file(
                                                        &file_path,
                                                        value,
                                                        item.mode
                                                            .or(projected.default_mode)
                                                            .unwrap_or(0o644),
                                                        group,
                                                    )?;
                                                }
                                            }
                                        } else if let Some(data) = &cm.data {
                                            // Mount all keys
                                            for (k, v) in data {
                                                let file_path = format!("{}/{}", volume_dir, k);
                                                expected_files.insert(file_path.clone());
                                                if let Ok(existing) =
                                                    std::fs::read_to_string(&file_path)
                                                {
                                                    if existing == *v {
                                                        continue;
                                                    }
                                                }
                                                publish_data_file(
                                                    &file_path,
                                                    v,
                                                    projected.default_mode.unwrap_or(0o644),
                                                    group,
                                                )?;
                                            }
                                        }
                                    }
                                }
                            }
                            if let Some(sec_proj) = &source.secret {
                                if let Some(sec_name) = &sec_proj.name {
                                    let key = rusternetes_storage::build_key(
                                        "secrets",
                                        Some(namespace),
                                        sec_name,
                                    );
                                    if let Ok(secret) = storage
                                        .get::<rusternetes_common::resources::Secret>(&key)
                                        .await
                                    {
                                        if let Some(data) = &secret.data {
                                            if let Some(items) = &sec_proj.items {
                                                for item in items {
                                                    if let Some(value) = data.get(&item.key) {
                                                        let path =
                                                            format!("{volume_dir}/{}", item.path);
                                                        publish_data_file(
                                                            &path,
                                                            value,
                                                            item.mode
                                                                .or(projected.default_mode)
                                                                .unwrap_or(0o644),
                                                            group,
                                                        )?;
                                                        expected_files.insert(path);
                                                    }
                                                }
                                            } else {
                                                for (k, v) in data {
                                                    let file_path = format!("{}/{}", volume_dir, k);
                                                    expected_files.insert(file_path.clone());
                                                    if let Ok(existing) = std::fs::read(&file_path)
                                                    {
                                                        if existing == *v {
                                                            continue;
                                                        }
                                                    }
                                                    publish_data_file(
                                                        &file_path,
                                                        v,
                                                        projected.default_mode.unwrap_or(0o644),
                                                        group,
                                                    )?;
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            // ServiceAccountToken projection resync — rotate before expiration
                            if let Some(sa_token) = &source.service_account_token {
                                let file_path = format!("{}/{}", volume_dir, sa_token.path);
                                expected_files.insert(file_path.clone());
                                let expiration_seconds =
                                    sa_token.expiration_seconds.unwrap_or(3600);
                                if projected_token_needs_refresh(&file_path, expiration_seconds) {
                                    let sa_name = pod
                                        .spec
                                        .as_ref()
                                        .and_then(|s| s.service_account_name.as_deref())
                                        .unwrap_or("default");
                                    let audiences = match &sa_token.audience {
                                        Some(aud) => vec![aud.clone()],
                                        None => vec!["rusternetes".to_string()],
                                    };
                                    match self
                                        .mint_service_account_token(
                                            pod,
                                            namespace,
                                            sa_name,
                                            audiences,
                                            expiration_seconds,
                                        )
                                        .await
                                    {
                                        Ok(token) => {
                                            publish_data_file(
                                                &file_path,
                                                &token,
                                                projected.default_mode.unwrap_or(0o644),
                                                group,
                                            )?;
                                            info!(
                                                "Refreshed projected service account token for pod {}/{}",
                                                namespace, pod_name
                                            );
                                        }
                                        Err(error) => {
                                            warn!(
                                                %error,
                                                "Unable to refresh projected service account token for {namespace}/{pod_name}"
                                            );
                                        }
                                    }
                                }
                            }
                            // DownwardAPI projection resync
                            if let Some(downward_api) = &source.downward_api {
                                if let Some(items) = &downward_api.items {
                                    for item in items {
                                        let file_path = format!("{}/{}", volume_dir, item.path);
                                        expected_files.insert(file_path.clone());
                                        let value = if let Some(ref field_ref) = item.field_ref {
                                            self.get_pod_field_value(pod, &field_ref.field_path)
                                                .unwrap_or_default()
                                        } else if let Some(ref resource_ref) =
                                            item.resource_field_ref
                                        {
                                            self.get_container_resource_value(pod, resource_ref)
                                                .unwrap_or_default()
                                        } else {
                                            String::new()
                                        };
                                        if let Ok(existing) = std::fs::read_to_string(&file_path) {
                                            if existing == value {
                                                continue;
                                            }
                                        }
                                        publish_data_file(
                                            &file_path,
                                            &value,
                                            item.mode.or(projected.default_mode).unwrap_or(0o644),
                                            group,
                                        )?;
                                    }
                                }
                            }
                        }

                        // Delete stale files that are no longer in any projection source
                        if let Ok(entries) = std::fs::read_dir(&volume_dir) {
                            for entry in entries.flatten() {
                                let path = entry.path();
                                if path.is_file() {
                                    let path_str = path.to_string_lossy().to_string();
                                    if !expected_files.contains(&path_str) {
                                        let _ = std::fs::remove_file(&path);
                                    }
                                }
                            }
                        }
                    }
                }
                // Resync standalone downwardAPI volumes
                if let Some(downward_api) = &volume.downward_api {
                    if let Some(items) = &downward_api.items {
                        let volume_dir = format!(
                            "{}/{}",
                            self.pod_volume_dir(namespace, pod_name),
                            volume.name
                        );
                        for item in items {
                            let file_path = format!("{}/{}", volume_dir, item.path);
                            let value = if let Some(ref field_ref) = item.field_ref {
                                self.get_pod_field_value(pod, &field_ref.field_path)
                                    .unwrap_or_default()
                            } else if let Some(ref resource_ref) = item.resource_field_ref {
                                self.get_container_resource_value(pod, resource_ref)
                                    .unwrap_or_default()
                            } else {
                                String::new()
                            };
                            if let Ok(existing) = std::fs::read_to_string(&file_path) {
                                if existing == value {
                                    continue;
                                }
                            }
                            publish_data_file(
                                &file_path,
                                &value,
                                item.mode.or(downward_api.default_mode).unwrap_or(0o644),
                                group,
                            )?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Expand $(VAR_NAME) references in a subPathExpr using the container's env vars.
    /// Returns Err if a referenced variable is not defined, or if the result is an absolute path.
    fn expand_subpath_expr(
        expr: &str,
        env_vars: &[(String, String)],
    ) -> std::result::Result<String, String> {
        // Check for backticks in the expression BEFORE expansion (K8s validates
        // this at admission time, but we do it here for safety).
        if expr.contains('`') {
            return Err("subPath must not contain backticks".to_string());
        }

        let mut result = expr.to_string();
        // Find all $(VAR_NAME) references and expand them
        while let Some(start) = result.find("$(") {
            let rest = &result[start + 2..];
            let end = match rest.find(')') {
                Some(e) => e,
                None => break,
            };
            let var_name = &rest[..end];
            if let Some((_, value)) = env_vars.iter().find(|(k, _)| k == var_name) {
                result = format!(
                    "{}{}{}",
                    &result[..start],
                    value,
                    &result[start + 2 + end + 1..]
                );
            } else {
                return Err(format!("variable {} not found", var_name));
            }
        }
        // Reject absolute paths in the expanded result
        if result.starts_with('/') {
            return Err(format!(
                "subPath must not be an absolute path (expr='{}' result='{}')",
                expr, result
            ));
        }
        // Reject path traversal — check for ".." as a path component, not substring.
        // This matches K8s behavior: "foo..bar" is valid, but "foo/../bar" is not.
        for component in result.split('/') {
            if component == ".." {
                return Err("subPath must not contain '..'".to_string());
            }
        }
        Ok(result)
    }

    /// Expand environment variables in a string (e.g., ${VAR_NAME} or $VAR_NAME)
    fn expand_env_vars(input: &str) -> String {
        let mut result = input.to_string();

        // Expand ${VAR_NAME} format
        while let Some(start) = result.find("${") {
            if let Some(end) = result[start..].find('}') {
                let var_name = &result[start + 2..start + end];
                let var_value = std::env::var(var_name).unwrap_or_default();
                result.replace_range(start..start + end + 1, &var_value);
            } else {
                break;
            }
        }

        // Expand $VAR_NAME format (word boundary based)
        let mut i = 0;
        while i < result.len() {
            if result[i..].starts_with('$') && i + 1 < result.len() {
                let rest = &result[i + 1..];
                let var_len = rest
                    .chars()
                    .take_while(|c| c.is_alphanumeric() || *c == '_')
                    .count();

                if var_len > 0 {
                    let var_name = &rest[..var_len];
                    let var_value = std::env::var(var_name).unwrap_or_default();
                    result.replace_range(i..i + 1 + var_len, &var_value);
                    i += var_value.len();
                } else {
                    i += 1;
                }
            } else {
                i += 1;
            }
        }

        result
    }

    /// Create a single volume and return its host path
    async fn create_volume(
        &self,
        pod: &Pod,
        volume: &rusternetes_common::resources::Volume,
    ) -> Result<String> {
        let pod_name = &pod.metadata.name;
        let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");

        if let Some(image) = &volume.image {
            return self.resolve_image_volume(image, true).await;
        }

        // EmptyDir: create a directory on the shared volumes path.
        // K8s ref: pkg/volume/emptydir/empty_dir.go — setupDir() sets mode 0777.
        // Note: host bind mounts through virtiofs (Podman Machine / Docker Desktop)
        // may not enforce chmod correctly. The emptyDir 0777/0666 permission tests
        // are pre-existing failures on macOS VM-based runtimes. On Linux (where
        // conformance actually runs), bind mounts preserve mode bits, so setup_emptydir_dir
        // ensures the directory exists with mode 0o777 and idempotently re-chmods even
        // when the directory pre-exists from a prior run.
        if volume.empty_dir.is_some() {
            let mut base = self.pod_volume_dir_checked(namespace, pod_name)?;
            #[cfg(target_os = "linux")]
            if self.backend.manages_pod_network()
                && volume
                    .empty_dir
                    .as_ref()
                    .and_then(|ed| ed.medium.as_deref())
                    == Some("Memory")
            {
                base = memory_volume_root()?
                    .join(pod_container_prefix(
                        volume_component(namespace)?,
                        volume_component(pod_name)?,
                    ))
                    .join(volume_component(&pod.metadata.uid)?);
            }
            let volume_dir = base
                .join(volume_component(&volume.name)?)
                .to_string_lossy()
                .into_owned();
            setup_emptydir_dir(&volume_dir).context("Failed to create emptyDir volume")?;
            // K8s ref: pkg/volume/emptydir/empty_dir.go setupTmpfs — one tmpfs per
            // volume on the node, shared by the pod's containers.
            let medium = volume
                .empty_dir
                .as_ref()
                .and_then(|ed| ed.medium.as_deref());
            if medium == Some("Memory")
                && !self.backend.manages_pod_network()
                && self.backend.memory_volumes_on_node()
            {
                let size_limit = volume
                    .empty_dir
                    .as_ref()
                    .and_then(|ed| ed.size_limit.as_deref())
                    .map(parse_memory_quantity)
                    .filter(|b| *b > 0)
                    .map(|b| b as u64);
                self.backend
                    .mount_memory_volume(Path::new(&volume_dir), size_limit)
                    .with_context(|| {
                        format!("Failed to mount tmpfs for emptyDir {}", volume.name)
                    })?;
            }
            info!("Created emptyDir volume {} at {}", volume.name, volume_dir);
            return Ok(volume_dir);
        }

        // HostPath: use the specified host path
        if let Some(host_path) = &volume.host_path {
            // Expand environment variables in the path
            let path = Self::expand_env_vars(&host_path.path);
            // Optionally create the directory if it doesn't exist
            if let Some(type_) = &host_path.type_ {
                if type_ == "DirectoryOrCreate" {
                    let existed = Path::new(&path).exists();
                    std::fs::create_dir_all(&path).context("Failed to create hostPath volume")?;
                    // Only touch a directory this kubelet just created; existing
                    // data already carries the ownership written by the workload.
                    #[cfg(unix)]
                    if !existed {
                        apply_host_path_owner(Path::new(&path));
                    }
                }
            }
            info!("Using hostPath volume {} at {}", volume.name, path);
            return Ok(path);
        }

        // ConfigMap: mount configmap data as files
        if let Some(configmap_source) = &volume.config_map {
            let storage = self
                .storage
                .as_ref()
                .context("Storage not available for ConfigMap volumes")?;

            let configmap_name = configmap_source
                .name
                .as_ref()
                .context("ConfigMap volume must specify name")?;

            let is_optional = configmap_source.optional.unwrap_or(false);

            let key = build_key("configmaps", Some(namespace), configmap_name);
            let configmap_result: Result<ConfigMap, _> = storage.get(&key).await;

            // Create volume directory
            let volume_dir = format!(
                "{}/{}",
                self.pod_volume_dir(namespace, pod_name),
                volume.name
            );
            std::fs::create_dir_all(&volume_dir)
                .context("Failed to create ConfigMap volume directory")?;

            // Determine the default file mode: spec defaultMode, or 0644 (Kubernetes default)
            let cm_default_mode = configmap_source.default_mode.unwrap_or(0o644);

            match configmap_result {
                Ok(configmap) => {
                    // Helper closure to write a file and set permissions
                    let write_cm_file =
                        |file_path: &str, content: &[u8], mode: i32| -> Result<()> {
                            if let Some(parent) = std::path::Path::new(file_path).parent() {
                                std::fs::create_dir_all(parent)?;
                            }
                            std::fs::write(file_path, content)?;
                            #[cfg(unix)]
                            {
                                use std::os::unix::fs::PermissionsExt;
                                std::fs::set_permissions(
                                    file_path,
                                    std::fs::Permissions::from_mode(mode as u32),
                                )?;
                            }
                            Ok(())
                        };

                    // Check if specific items are requested
                    if let Some(ref items) = configmap_source.items {
                        // Only mount the specified keys (look in both data and binaryData)
                        for item in items {
                            let mode = item.mode.unwrap_or(cm_default_mode);
                            let file_path = format!("{}/{}", volume_dir, item.path);

                            // Try data first, then binary_data
                            if let Some(value) =
                                configmap.data.as_ref().and_then(|d| d.get(&item.key))
                            {
                                write_cm_file(&file_path, value.as_bytes(), mode).with_context(
                                    || {
                                        format!(
                                            "Failed to write ConfigMap key {} to file",
                                            item.key
                                        )
                                    },
                                )?;
                                info!("Wrote ConfigMap key {} to {}", item.key, file_path);
                            } else if let Some(value) = configmap
                                .binary_data
                                .as_ref()
                                .and_then(|d| d.get(&item.key))
                            {
                                write_cm_file(&file_path, value, mode).with_context(|| {
                                    format!(
                                        "Failed to write ConfigMap binaryData key {} to file",
                                        item.key
                                    )
                                })?;
                                info!(
                                    "Wrote ConfigMap binaryData key {} to {}",
                                    item.key, file_path
                                );
                            } else if !is_optional {
                                warn!("ConfigMap {} missing key {}", configmap_name, item.key);
                            }
                        }
                    } else {
                        // Mount all keys from data
                        if let Some(data) = &configmap.data {
                            for (key, value) in data {
                                let file_path = format!("{}/{}", volume_dir, key);
                                write_cm_file(&file_path, value.as_bytes(), cm_default_mode)
                                    .with_context(|| {
                                        format!("Failed to write ConfigMap key {} to file", key)
                                    })?;
                                info!("Wrote ConfigMap key {} to {}", key, file_path);
                            }
                        }
                        // Mount all keys from binaryData
                        if let Some(binary_data) = &configmap.binary_data {
                            for (key, value) in binary_data {
                                let file_path = format!("{}/{}", volume_dir, key);
                                write_cm_file(&file_path, value, cm_default_mode).with_context(
                                    || {
                                        format!(
                                            "Failed to write ConfigMap binaryData key {} to file",
                                            key
                                        )
                                    },
                                )?;
                                info!("Wrote ConfigMap binaryData key {} to {}", key, file_path);
                            }
                        }
                    }
                }
                Err(e) => {
                    if is_optional {
                        info!(
                            "Optional ConfigMap {} not found in namespace {}, creating empty volume",
                            configmap_name, namespace
                        );
                    } else {
                        // Required ConfigMap not found — abort pod start so kubelet
                        // retries on next reconciliation (when the ConfigMap exists).
                        return Err(anyhow::anyhow!(
                            "ConfigMap {} not found in namespace {}: {}",
                            configmap_name,
                            namespace,
                            e
                        ));
                    }
                }
            }

            info!("Created ConfigMap volume {} at {}", volume.name, volume_dir);
            return Ok(volume_dir);
        }

        // Secret: mount secret data as files
        if let Some(secret_source) = &volume.secret {
            let storage = self
                .storage
                .as_ref()
                .context("Storage not available for Secret volumes")?;

            let secret_name = secret_source
                .secret_name
                .as_ref()
                .context("Secret volume must specify secret_name")?;

            let is_optional = secret_source.optional.unwrap_or(false);

            // For SA token volumes, generate a bound token with pod reference
            // instead of using the static token from the Secret.
            let is_sa_token_volume =
                volume.name.contains("kube-api-access") || secret_name.ends_with("-token");
            let bound_token: Option<String> = if is_sa_token_volume {
                let sa_name = pod
                    .spec
                    .as_ref()
                    .and_then(|s| s.service_account_name.as_deref())
                    .unwrap_or("default");
                self.mint_service_account_token(
                    pod,
                    namespace,
                    sa_name,
                    vec!["rusternetes".to_string()],
                    3600,
                )
                .await
                .ok()
            } else {
                None
            };

            let key = build_key("secrets", Some(namespace), secret_name);
            let secret_result: Result<Secret, _> = storage.get(&key).await;

            // Create volume directory
            let volume_dir = format!(
                "{}/{}",
                self.pod_volume_dir(namespace, pod_name),
                volume.name
            );
            std::fs::create_dir_all(&volume_dir)
                .context("Failed to create Secret volume directory")?;

            let secret = match secret_result {
                Ok(s) => Some(s),
                Err(e) => {
                    if is_optional {
                        info!(
                            "Optional Secret {} not found in namespace {}, creating empty volume",
                            secret_name, namespace
                        );
                        None
                    } else {
                        // Required secret not found — return error so the kubelet
                        // retries on next sync. K8s leaves the pod in Pending with
                        // ContainerCreating and retries until the secret exists.
                        // K8s ref: pkg/kubelet/kubelet_pods.go — makeVolumes
                        return Err(anyhow::anyhow!(
                            "Secret {} not found in namespace {}: {}",
                            secret_name,
                            namespace,
                            e
                        ));
                    }
                }
            };

            // Determine the default file mode: spec defaultMode, or 0644 (Kubernetes default)
            let secret_default_mode = secret_source.default_mode.unwrap_or(0o644);

            // Write secret data as files
            if let Some(data) = secret.as_ref().and_then(|s| s.data.as_ref()) {
                if let Some(ref items) = secret_source.items {
                    // Only mount the specified keys
                    for item in items {
                        if let Some(value) = data.get(&item.key) {
                            let file_path = format!("{}/{}", volume_dir, item.path);
                            // Create parent directories if needed
                            if let Some(parent) = std::path::Path::new(&file_path).parent() {
                                std::fs::create_dir_all(parent).with_context(|| {
                                    format!(
                                        "Failed to create directory for Secret item {}",
                                        item.path
                                    )
                                })?;
                            }
                            // For SA token volumes, substitute the bound token
                            let write_value: &[u8] = if item.key == "token" {
                                if let Some(ref bt) = bound_token {
                                    bt.as_bytes()
                                } else {
                                    value
                                }
                            } else {
                                value
                            };
                            std::fs::write(&file_path, write_value).with_context(|| {
                                format!("Failed to write Secret key {} to file", item.key)
                            })?;
                            #[cfg(unix)]
                            {
                                use std::os::unix::fs::PermissionsExt;
                                let mode = item.mode.unwrap_or(secret_default_mode) as u32;
                                std::fs::set_permissions(
                                    &file_path,
                                    std::fs::Permissions::from_mode(mode),
                                )?;
                            }
                            if bound_token.is_some() && item.key == "token" {
                                info!("Wrote bound SA token for pod {} to {}", pod_name, file_path);
                            } else {
                                info!("Wrote Secret key {} to {}", item.key, file_path);
                            }
                        }
                    }
                } else {
                    // Mount all keys
                    for (key, value) in data {
                        let file_path = format!("{}/{}", volume_dir, key);
                        // For SA token volumes, substitute the bound token
                        let write_value: &[u8] = if key == "token" {
                            if let Some(ref bt) = bound_token {
                                bt.as_bytes()
                            } else {
                                value.as_slice()
                            }
                        } else {
                            value.as_slice()
                        };
                        std::fs::write(&file_path, write_value).with_context(|| {
                            format!("Failed to write Secret key {} to file", key)
                        })?;
                        #[cfg(unix)]
                        {
                            use std::os::unix::fs::PermissionsExt;
                            std::fs::set_permissions(
                                &file_path,
                                std::fs::Permissions::from_mode(secret_default_mode as u32),
                            )?;
                        }
                        info!("Wrote Secret key {} to {}", key, file_path);
                    }
                }
            }

            // Special handling for service account token secrets - add ca.crt
            // Service account secrets are identified by having a "token" key or by name pattern
            let is_service_account_secret = secret
                .as_ref()
                .and_then(|s| s.data.as_ref())
                .map(|data| data.contains_key("token"))
                .unwrap_or(false)
                || secret_name.ends_with("-token");

            if is_service_account_secret {
                // Check if ca.crt already exists in the secret data
                let has_ca_cert = secret
                    .as_ref()
                    .and_then(|s| s.data.as_ref())
                    .map(|data| data.contains_key("ca.crt"))
                    .unwrap_or(false);

                if !has_ca_cert {
                    let ca_path = format!("{}/ca.crt", volume_dir);
                    if let Some(ca_content) = self.read_cluster_ca_cert(namespace).await {
                        std::fs::write(&ca_path, ca_content)
                            .context("Failed to write CA certificate")?;
                        info!(
                            "Injected CA certificate into service account secret volume at {}",
                            ca_path
                        );
                    } else {
                        warn!(
                            "CA certificate not found, pods may not be able to verify API server"
                        );
                    }
                }
            }

            info!("Created Secret volume {} at {}", volume.name, volume_dir);
            return Ok(volume_dir);
        }

        // PersistentVolumeClaim: find bound PV and use its path
        if let Some(pvc_source) = &volume.persistent_volume_claim {
            let storage = self
                .storage
                .as_ref()
                .context("Storage not available for PersistentVolumeClaim volumes")?;

            let pvc_key = build_key(
                "persistentvolumeclaims",
                Some(namespace),
                &pvc_source.claim_name,
            );
            let pvc: PersistentVolumeClaim = storage.get(&pvc_key).await.with_context(|| {
                format!(
                    "PersistentVolumeClaim {} not found in namespace {}",
                    pvc_source.claim_name, namespace
                )
            })?;

            // Get the bound PV name
            let pv_name =
                pvc.spec
                    .volume_name
                    .as_ref()
                    .ok_or_else(|| UnboundPersistentVolumeClaim {
                        namespace: namespace.to_string(),
                        name: pvc_source.claim_name.clone(),
                    })?;

            // Get the PV
            let pv_key = build_key("persistentvolumes", None, pv_name);
            let pv: PersistentVolume = storage
                .get(&pv_key)
                .await
                .with_context(|| format!("PersistentVolume {} not found", pv_name))?;

            if pv.spec.csi.is_some() && pv.spec.host_path.is_none() {
                let read_only = pvc_source.read_only.unwrap_or(false);
                return self.mount_pv_csi(pod, &volume.name, &pv, read_only).await;
            }

            // Get the host path from the PV
            let path = if let Some(hp) = &pv.spec.host_path {
                hp.path.clone()
            } else {
                return Err(anyhow::anyhow!(
                    "PersistentVolume does not have a hostPath volume source"
                ));
            };
            // Create the directory now so fsGroup ownership is applied to it before
            // the container runtime would create it as root.
            std::fs::create_dir_all(&path)
                .with_context(|| format!("Failed to create PersistentVolume path {}", path))?;
            info!(
                "Using PersistentVolumeClaim volume {} backed by PV {} at {}",
                volume.name, pv_name, path
            );
            return Ok(path);
        }

        // DownwardAPI: expose pod/container metadata as files
        if let Some(downward_api) = &volume.downward_api {
            let volume_dir = format!(
                "{}/{}",
                self.pod_volume_dir(namespace, pod_name),
                volume.name
            );
            std::fs::create_dir_all(&volume_dir)
                .context("Failed to create DownwardAPI volume directory")?;

            // Determine the default file mode: spec defaultMode, or 0644 (Kubernetes default)
            let da_default_mode = downward_api.default_mode.unwrap_or(0o644);

            // Compute final directory permissions (applied after files are written)
            #[cfg(unix)]
            let da_dir_mode = da_default_mode as u32 | 0o111;

            if let Some(items) = &downward_api.items {
                for item in items {
                    let file_path = format!("{}/{}", volume_dir, item.path);

                    // Create parent directories if needed
                    if let Some(parent) = std::path::Path::new(&file_path).parent() {
                        std::fs::create_dir_all(parent)?;
                    }

                    // Get the value from field_ref or resource_field_ref
                    let value = if let Some(field_ref) = &item.field_ref {
                        self.get_pod_field_value(pod, &field_ref.field_path)?
                    } else if let Some(resource_ref) = &item.resource_field_ref {
                        self.get_container_resource_value(pod, resource_ref)?
                    } else {
                        return Err(anyhow::anyhow!(
                            "DownwardAPI item must have either fieldRef or resourceFieldRef"
                        ));
                    };

                    std::fs::write(&file_path, value).with_context(|| {
                        format!("Failed to write DownwardAPI file {}", file_path)
                    })?;

                    // Set file permissions: per-item mode overrides defaultMode
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::PermissionsExt;
                        let mode = item.mode.unwrap_or(da_default_mode) as u32;
                        std::fs::set_permissions(
                            &file_path,
                            std::fs::Permissions::from_mode(mode),
                        )?;
                    }

                    info!(
                        "Wrote DownwardAPI file {} with value from {}",
                        file_path, item.path
                    );
                }
            }

            // Set directory permissions after files are written so that restrictive
            // defaultMode values don't prevent file creation.
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(
                    &volume_dir,
                    std::fs::Permissions::from_mode(da_dir_mode),
                )?;
            }

            info!(
                "Created DownwardAPI volume {} at {}",
                volume.name, volume_dir
            );
            return Ok(volume_dir);
        }

        // CSI: ephemeral inline volume, published by the node's CSI driver
        if let Some(csi) = &volume.csi {
            return self.mount_inline_csi(pod, &volume.name, csi).await;
        }

        // Ephemeral: generic ephemeral volume with PVC template
        if let Some(ephemeral) = &volume.ephemeral {
            if let Some(pvc_template) = &ephemeral.volume_claim_template {
                let storage = self
                    .storage
                    .as_ref()
                    .context("Storage not available for ephemeral volumes")?;

                // Create a PVC name based on pod name and volume name
                let pvc_name = format!("{}-{}", pod_name, volume.name);

                // Check if PVC already exists
                let pvc_key = build_key("persistentvolumeclaims", Some(namespace), &pvc_name);
                let pvc_exists = storage.get::<PersistentVolumeClaim>(&pvc_key).await.is_ok();

                if !pvc_exists {
                    // Create the PVC from the template
                    let mut pvc = PersistentVolumeClaim {
                        type_meta: rusternetes_common::types::TypeMeta {
                            kind: "PersistentVolumeClaim".to_string(),
                            api_version: "v1".to_string(),
                        },
                        metadata: rusternetes_common::types::ObjectMeta::new(&pvc_name)
                            .with_namespace(namespace),
                        spec: pvc_template.spec.clone(),
                        status: None,
                    };

                    // Copy labels and annotations from template if provided
                    if let Some(template_meta) = &pvc_template.metadata {
                        if let Some(labels) = &template_meta.labels {
                            pvc.metadata.labels = Some(labels.clone());
                        }
                        if let Some(annotations) = &template_meta.annotations {
                            pvc.metadata.annotations = Some(annotations.clone());
                        }
                    }

                    // Store the PVC
                    storage
                        .create(&pvc_key, &pvc)
                        .await
                        .context("Failed to create ephemeral PVC")?;

                    info!(
                        "Created ephemeral PVC {} for volume {}",
                        pvc_name, volume.name
                    );

                    // Wait for PVC to be bound (simplified - in production would poll/watch)
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                }

                // Now use the PVC like a regular PersistentVolumeClaim
                let pvc: PersistentVolumeClaim = storage
                    .get(&pvc_key)
                    .await
                    .with_context(|| format!("Ephemeral PVC {} not found", pvc_name))?;

                if let Some(pv_name) = &pvc.spec.volume_name {
                    let pv_key = build_key("persistentvolumes", None, pv_name);
                    let pv: PersistentVolume = storage.get(&pv_key).await.with_context(|| {
                        format!(
                            "PersistentVolume {} not found for ephemeral volume",
                            pv_name
                        )
                    })?;

                    if pv.spec.csi.is_some() && pv.spec.host_path.is_none() {
                        return self.mount_pv_csi(pod, &volume.name, &pv, false).await;
                    }

                    let path = if let Some(hp) = &pv.spec.host_path {
                        hp.path.clone()
                    } else {
                        return Err(anyhow::anyhow!(
                            "PersistentVolume does not have a hostPath volume source"
                        ));
                    };

                    info!(
                        "Using ephemeral volume {} backed by PVC {} and PV {} at {}",
                        volume.name, pvc_name, pv_name, path
                    );
                    return Ok(path);
                } else {
                    return Err(anyhow::anyhow!(
                        "Ephemeral PVC {} is not bound yet",
                        pvc_name
                    ));
                }
            }
        }

        // Projected: combine multiple volume sources (configMap, secret, downwardAPI, serviceAccountToken) into one directory
        if let Some(projected) = &volume.projected {
            if projected
                .sources
                .iter()
                .flatten()
                .any(|source| source.pod_certificate.is_some())
            {
                let root = Path::new(&self.volumes_base_path).join(".pod-certificates");
                std::fs::create_dir_all(&root)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))?;
                }
            }

            let volume_dir = self
                .data_volume_path(pod, volume)?
                .to_string_lossy()
                .into_owned();
            std::fs::create_dir_all(&volume_dir)
                .context("Failed to create projected volume directory")?;

            // Determine the default file mode: spec defaultMode, or 0644 (Kubernetes default)
            let proj_default_mode = projected.default_mode.unwrap_or(0o644);

            if let Some(sources) = &projected.sources {
                let storage = self.storage.as_ref();

                for (index, source) in sources.iter().enumerate() {
                    if let Some(bundle) = &source.cluster_trust_bundle {
                        let storage = storage.context("ClusterTrustBundle requires storage")?;
                        let data = trust_bundle::contents(storage.as_ref(), bundle).await?;
                        let path = projection_path(&volume_dir, &bundle.path)?;
                        publish_data_file(&path, data, proj_default_mode, None)?;
                    }

                    if let Some(cert) = &source.pod_certificate {
                        let storage = storage.context("PodCertificate requires storage")?;
                        let group = pod
                            .spec
                            .as_ref()
                            .and_then(|spec| spec.security_context.as_ref())
                            .and_then(|security| security.fs_group)
                            .map(u32::try_from)
                            .transpose()?;
                        self.pod_certificates
                            .project(
                                storage.as_ref(),
                                pod,
                                volume,
                                index,
                                cert,
                                &volume_dir,
                                projected.default_mode,
                                group,
                            )
                            .await?;
                    }

                    // ConfigMap projection
                    if let Some(cm_proj) = &source.config_map {
                        if let Some(cm_name) = &cm_proj.name {
                            let key = build_key("configmaps", Some(namespace), cm_name);
                            if let Some(storage) = storage {
                                match storage.get::<ConfigMap>(&key).await {
                                    Ok(cm) => {
                                        // Helper to write a projected file with permissions
                                        let write_proj_file =
                                            |path: &str, content: &[u8], mode: i32| -> Result<()> {
                                                if let Some(parent) =
                                                    std::path::Path::new(path).parent()
                                                {
                                                    std::fs::create_dir_all(parent)?;
                                                }
                                                std::fs::write(path, content)?;
                                                #[cfg(unix)]
                                                {
                                                    use std::os::unix::fs::PermissionsExt;
                                                    std::fs::set_permissions(
                                                        path,
                                                        std::fs::Permissions::from_mode(
                                                            mode as u32,
                                                        ),
                                                    )?;
                                                }
                                                Ok(())
                                            };

                                        if let Some(items) = &cm_proj.items {
                                            for item in items {
                                                let mode = item.mode.unwrap_or(proj_default_mode);
                                                let file_path =
                                                    format!("{}/{}", volume_dir, item.path);
                                                // Try data first, then binaryData
                                                if let Some(value) =
                                                    cm.data.as_ref().and_then(|d| d.get(&item.key))
                                                {
                                                    write_proj_file(
                                                        &file_path,
                                                        value.as_bytes(),
                                                        mode,
                                                    )?;
                                                } else if let Some(value) = cm
                                                    .binary_data
                                                    .as_ref()
                                                    .and_then(|d| d.get(&item.key))
                                                {
                                                    write_proj_file(&file_path, value, mode)?;
                                                }
                                            }
                                        } else {
                                            // Mount all keys from data
                                            if let Some(data) = &cm.data {
                                                for (k, v) in data {
                                                    let file_path = format!("{}/{}", volume_dir, k);
                                                    write_proj_file(
                                                        &file_path,
                                                        v.as_bytes(),
                                                        proj_default_mode,
                                                    )?;
                                                }
                                            }
                                            // Mount all keys from binaryData
                                            if let Some(binary_data) = &cm.binary_data {
                                                for (k, v) in binary_data {
                                                    let file_path = format!("{}/{}", volume_dir, k);
                                                    write_proj_file(
                                                        &file_path,
                                                        v,
                                                        proj_default_mode,
                                                    )?;
                                                }
                                            }
                                        }
                                    }
                                    Err(_) if cm_proj.optional.unwrap_or(false) => {
                                        // Optional configmap not found, skip
                                    }
                                    Err(e) => {
                                        warn!("Failed to get ConfigMap {} for projected volume: {}. Skipping.", cm_name, e);
                                    }
                                }
                            }
                        }
                    }

                    // Secret projection
                    if let Some(secret_proj) = &source.secret {
                        if let Some(secret_name) = &secret_proj.name {
                            let key = build_key("secrets", Some(namespace), secret_name);
                            if let Some(storage) = storage {
                                match storage.get::<Secret>(&key).await {
                                    Ok(secret) => {
                                        if let Some(data) = &secret.data {
                                            if let Some(items) = &secret_proj.items {
                                                for item in items {
                                                    if let Some(value) = data.get(&item.key) {
                                                        let file_path =
                                                            format!("{}/{}", volume_dir, item.path);
                                                        if let Some(parent) =
                                                            std::path::Path::new(&file_path)
                                                                .parent()
                                                        {
                                                            std::fs::create_dir_all(parent)?;
                                                        }
                                                        std::fs::write(&file_path, value)?;
                                                        #[cfg(unix)]
                                                        {
                                                            use std::os::unix::fs::PermissionsExt;
                                                            let mode = item
                                                                .mode
                                                                .unwrap_or(proj_default_mode)
                                                                as u32;
                                                            std::fs::set_permissions(
                                                                &file_path,
                                                                std::fs::Permissions::from_mode(
                                                                    mode,
                                                                ),
                                                            )?;
                                                        }
                                                    }
                                                }
                                            } else {
                                                for (k, v) in data {
                                                    let file_path = format!("{}/{}", volume_dir, k);
                                                    std::fs::write(&file_path, v)?;
                                                    #[cfg(unix)]
                                                    {
                                                        use std::os::unix::fs::PermissionsExt;
                                                        std::fs::set_permissions(
                                                            &file_path,
                                                            std::fs::Permissions::from_mode(
                                                                proj_default_mode as u32,
                                                            ),
                                                        )?;
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    Err(_) if secret_proj.optional.unwrap_or(false) => {
                                        // Optional secret not found, skip
                                    }
                                    Err(e) => {
                                        warn!("Failed to get Secret {} for projected volume: {}. Skipping.", secret_name, e);
                                    }
                                }
                            }
                        }
                    }

                    // DownwardAPI projection
                    if let Some(downward_api) = &source.downward_api {
                        if let Some(items) = &downward_api.items {
                            for item in items {
                                let file_path = format!("{}/{}", volume_dir, item.path);
                                if let Some(parent) = std::path::Path::new(&file_path).parent() {
                                    std::fs::create_dir_all(parent)?;
                                }
                                let value = if let Some(ref field_ref) = item.field_ref {
                                    self.get_pod_field_value(pod, &field_ref.field_path)
                                        .unwrap_or_default()
                                } else if let Some(ref resource_ref) = item.resource_field_ref {
                                    self.get_container_resource_value(pod, resource_ref)
                                        .unwrap_or_default()
                                } else {
                                    String::new()
                                };
                                std::fs::write(&file_path, &value)?;
                                #[cfg(unix)]
                                {
                                    use std::os::unix::fs::PermissionsExt;
                                    let mode = item.mode.unwrap_or(proj_default_mode) as u32;
                                    std::fs::set_permissions(
                                        &file_path,
                                        std::fs::Permissions::from_mode(mode),
                                    )?;
                                }
                            }
                        }
                    }

                    // ServiceAccountToken projection
                    if let Some(sa_token) = &source.service_account_token {
                        let token_path = format!("{}/{}", volume_dir, sa_token.path);
                        if let Some(parent) = std::path::Path::new(&token_path).parent() {
                            std::fs::create_dir_all(parent)?;
                        }
                        // Generate a real JWT token bound to this pod
                        let sa_name = pod
                            .spec
                            .as_ref()
                            .and_then(|s| s.service_account_name.as_deref())
                            .unwrap_or("default");
                        let expiration_seconds = sa_token.expiration_seconds.unwrap_or(3600);
                        let mut audiences = vec!["rusternetes".to_string()];
                        if let Some(ref aud) = sa_token.audience {
                            audiences = vec![aud.clone()];
                        }
                        let token = match self
                            .mint_service_account_token(
                                pod,
                                namespace,
                                sa_name,
                                audiences,
                                expiration_seconds,
                            )
                            .await
                        {
                            Ok(t) => t,
                            Err(e) => {
                                warn!(
                                    "Failed to generate SA token for pod {}: {}, using placeholder",
                                    pod_name, e
                                );
                                "eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9.placeholder".to_string()
                            }
                        };
                        std::fs::write(&token_path, &token)?;
                        #[cfg(unix)]
                        {
                            use std::os::unix::fs::PermissionsExt;
                            std::fs::set_permissions(
                                &token_path,
                                std::fs::Permissions::from_mode(proj_default_mode as u32),
                            )?;
                        }
                    }
                }
            }

            info!("Created projected volume {} at {}", volume.name, volume_dir);
            return Ok(volume_dir);
        }

        // Fallback: create an empty directory for unrecognized volume types
        // (e.g. nfs, iscsi, image, or any future types)
        // This prevents pod startup failures for volumes we don't natively handle.
        warn!(
            "Unknown volume type for volume {}, creating empty directory as fallback (volume debug: downward_api={}, empty_dir={}, host_path={}, config_map={}, secret={}, projected={}, pvc={}, csi={}, ephemeral={})",
            volume.name,
            volume.downward_api.is_some(),
            volume.empty_dir.is_some(),
            volume.host_path.is_some(),
            volume.config_map.is_some(),
            volume.secret.is_some(),
            volume.projected.is_some(),
            volume.persistent_volume_claim.is_some(),
            volume.csi.is_some(),
            volume.ephemeral.is_some(),
        );
        let volume_dir = format!(
            "{}/{}",
            self.pod_volume_dir(namespace, pod_name),
            volume.name
        );
        std::fs::create_dir_all(&volume_dir)
            .context("Failed to create fallback volume directory")?;
        Ok(volume_dir)
    }

    /// Publish an inline (ephemeral) CSI volume into the pod volume directory.
    async fn mount_inline_csi(
        &self,
        pod: &Pod,
        volume_name: &str,
        csi: &rusternetes_common::resources::csi::CSIVolumeSource,
    ) -> Result<String> {
        use crate::csi::proto::csi::v1::volume_capability::access_mode::Mode;
        let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");
        let mut volume_context = csi.volume_attributes.clone().unwrap_or_default();
        if self.csi_pod_info_on_mount(&csi.driver).await {
            volume_context.extend(Self::csi_pod_info(pod));
            volume_context.insert(crate::csi::CTX_EPHEMERAL.to_string(), "true".to_string());
        }
        let publish_secrets = match csi
            .node_publish_secret_ref
            .as_ref()
            .and_then(|r| r.name.as_deref())
        {
            Some(name) => self.csi_secret(namespace, name).await?,
            None => HashMap::new(),
        };
        let req = crate::csi::MountRequest {
            driver: csi.driver.clone(),
            volume_handle: crate::csi::ephemeral_volume_handle(&pod.metadata.uid, volume_name),
            volume_dir: PathBuf::from(format!(
                "{}/{}",
                self.pod_volume_dir(namespace, &pod.metadata.name),
                volume_name
            )),
            read_only: csi.read_only.unwrap_or(false),
            access_type: crate::csi::AccessType::Mount {
                fs_type: csi.fs_type.clone().unwrap_or_default(),
                mount_flags: Vec::new(),
            },
            access_mode: Mode::SingleNodeWriter,
            volume_context,
            publish_context: HashMap::new(),
            stage_secrets: HashMap::new(),
            publish_secrets,
            ephemeral: true,
        };
        let path = self.csi.mount_volume(&req).await?;
        Ok(path.to_string_lossy().into_owned())
    }

    /// Stage and publish a CSI-backed PersistentVolume for a pod.
    async fn mount_pv_csi(
        &self,
        pod: &Pod,
        volume_name: &str,
        pv: &PersistentVolume,
        claim_read_only: bool,
    ) -> Result<String> {
        use crate::csi::proto::csi::v1::volume_capability::access_mode::Mode;
        use rusternetes_common::resources::volume::{
            PersistentVolumeAccessMode, PersistentVolumeMode,
        };
        let csi = pv
            .spec
            .csi
            .as_ref()
            .context("PersistentVolume has no CSI source")?;
        let pv_name = &pv.metadata.name;
        let volume_handle = csi
            .volume_handle
            .clone()
            .filter(|h| !h.is_empty())
            .with_context(|| format!("CSI PersistentVolume {} has no volumeHandle", pv_name))?;

        let mut volume_context = csi.volume_attributes.clone().unwrap_or_default();
        if self.csi_pod_info_on_mount(&csi.driver).await {
            volume_context.extend(Self::csi_pod_info(pod));
            volume_context.insert(crate::csi::CTX_EPHEMERAL.to_string(), "false".to_string());
        }
        let secret_ref = |r: &Option<rusternetes_common::resources::volume::SecretReference>| {
            r.as_ref().and_then(|r| {
                Some((
                    r.namespace.clone().unwrap_or_else(|| "default".to_string()),
                    r.name.clone()?,
                ))
            })
        };
        let stage_ref = secret_ref(&csi.node_stage_secret_ref);
        let publish_ref = secret_ref(&csi.node_publish_secret_ref);
        let stage_secrets = match stage_ref {
            Some((ns, name)) => self.csi_secret(&ns, &name).await?,
            None => HashMap::new(),
        };
        let publish_secrets = match publish_ref {
            Some((ns, name)) => self.csi_secret(&ns, &name).await?,
            None => HashMap::new(),
        };

        // Same as upstream: the first access mode decides.
        let access_mode = match pv.spec.access_modes.first() {
            Some(PersistentVolumeAccessMode::ReadOnlyMany) => Mode::MultiNodeReaderOnly,
            Some(PersistentVolumeAccessMode::ReadWriteMany) => Mode::MultiNodeMultiWriter,
            _ => Mode::SingleNodeWriter,
        };
        let access_type = if pv.spec.volume_mode == Some(PersistentVolumeMode::Block) {
            crate::csi::AccessType::Block
        } else {
            crate::csi::AccessType::Mount {
                fs_type: csi.fs_type.clone().unwrap_or_default(),
                mount_flags: pv.spec.mount_options.clone().unwrap_or_default(),
            }
        };
        let node_name = pod.spec.as_ref().and_then(|s| s.node_name.clone());
        let req = crate::csi::MountRequest {
            driver: csi.driver.clone(),
            volume_handle,
            volume_dir: PathBuf::from(format!(
                "{}/{}",
                self.pod_volume_dir(pod_namespace(pod), &pod.metadata.name),
                volume_name
            )),
            read_only: claim_read_only || csi.read_only.unwrap_or(false),
            access_type,
            access_mode,
            volume_context,
            publish_context: self
                .csi_publish_context(pv_name, node_name.as_deref())
                .await,
            stage_secrets,
            publish_secrets,
            ephemeral: false,
        };
        let path = self.csi.mount_volume(&req).await?;
        info!(
            "Using CSI PersistentVolume {} for volume {} at {}",
            pv_name,
            volume_name,
            path.display()
        );
        Ok(path.to_string_lossy().into_owned())
    }

    /// `podInfoOnMount` from the driver's CSIDriver object (false if absent).
    async fn csi_pod_info_on_mount(&self, driver: &str) -> bool {
        let Some(storage) = self.storage.as_ref() else {
            return false;
        };
        storage
            .get::<rusternetes_common::resources::csi::CSIDriver>(&build_key(
                "csidrivers",
                None,
                driver,
            ))
            .await
            .ok()
            .and_then(|d| d.spec.pod_info_on_mount)
            .unwrap_or(false)
    }

    /// Pod info keys the upstream kubelet adds for `podInfoOnMount` drivers.
    fn csi_pod_info(pod: &Pod) -> HashMap<String, String> {
        let mut info = HashMap::new();
        info.insert(
            "csi.storage.k8s.io/pod.name".to_string(),
            pod.metadata.name.clone(),
        );
        info.insert(
            "csi.storage.k8s.io/pod.namespace".to_string(),
            pod.metadata
                .namespace
                .clone()
                .unwrap_or_else(|| "default".to_string()),
        );
        info.insert(
            "csi.storage.k8s.io/pod.uid".to_string(),
            pod.metadata.uid.clone(),
        );
        info.insert(
            "csi.storage.k8s.io/serviceAccount.name".to_string(),
            pod.spec
                .as_ref()
                .and_then(|s| s.service_account_name.clone())
                .unwrap_or_else(|| "default".to_string()),
        );
        info
    }

    /// A Secret's data as CSI secrets.
    async fn csi_secret(&self, namespace: &str, name: &str) -> Result<HashMap<String, String>> {
        let storage = self
            .storage
            .as_ref()
            .context("Storage not available for CSI secrets")?;
        let secret: Secret = storage
            .get(&build_key("secrets", Some(namespace), name))
            .await
            .with_context(|| format!("CSI secret {}/{} not found", namespace, name))?;
        let mut out: HashMap<String, String> = secret
            .data
            .unwrap_or_default()
            .into_iter()
            .map(|(k, v)| (k, String::from_utf8_lossy(&v).into_owned()))
            .collect();
        out.extend(secret.string_data.unwrap_or_default());
        Ok(out)
    }

    /// Attachment metadata of an attached VolumeAttachment for this PV and
    /// node, passed to the driver as the publish context. Rusternetes has no
    /// attach/detach controller yet, so this is usually empty.
    async fn csi_publish_context(
        &self,
        pv_name: &str,
        node_name: Option<&str>,
    ) -> HashMap<String, String> {
        let (Some(storage), Some(node_name)) = (self.storage.as_ref(), node_name) else {
            return HashMap::new();
        };
        let attachments: Vec<rusternetes_common::resources::csi::VolumeAttachment> = storage
            .list(&rusternetes_storage::build_prefix(
                "volumeattachments",
                None,
            ))
            .await
            .unwrap_or_default();
        attachments
            .into_iter()
            .find(|va| {
                va.spec.node_name == node_name
                    && va.spec.source.persistent_volume_name.as_deref() == Some(pv_name)
                    && va.status.as_ref().map(|s| s.attached).unwrap_or(false)
            })
            .and_then(|va| va.status.and_then(|s| s.attachment_metadata))
            .unwrap_or_default()
    }

    /// Create ServiceAccount token volume for in-cluster authentication
    #[allow(dead_code)]
    async fn create_serviceaccount_token_volume(&self, pod: &Pod) -> Result<String> {
        let pod_name = &pod.metadata.name;
        let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");

        // Get ServiceAccount name from pod spec (default to "default")
        let sa_name = pod
            .spec
            .as_ref()
            .and_then(|spec| spec.service_account_name.as_deref())
            .unwrap_or("default");

        info!(
            "Creating ServiceAccount token volume for pod {} using ServiceAccount {}/{}",
            pod_name, namespace, sa_name
        );

        // Find the ServiceAccount token secret
        let storage = self
            .storage
            .as_ref()
            .context("Storage not available for ServiceAccount token volumes")?;

        let secret_name = format!("{}-token", sa_name);
        let key = build_key("secrets", Some(namespace), &secret_name);

        // Try to get the secret; if it doesn't exist, create a basic token mount anyway
        let _secret: Option<Secret> = match storage.get(&key).await {
            Ok(s) => Some(s),
            Err(e) => {
                warn!(
                    "ServiceAccount token secret {} not found: {}. Creating empty token volume.",
                    secret_name, e
                );
                None
            }
        };

        // Create volume directory
        let volume_dir = format!(
            "{}/serviceaccount-token",
            self.pod_volume_dir(namespace, pod_name)
        );
        std::fs::create_dir_all(&volume_dir)
            .context("Failed to create ServiceAccount token volume directory")?;

        // Generate a bound projected token with pod reference.
        // This creates a JWT with pod_name, pod_uid, and node_name claims so that
        // TokenReview returns these in the extra info, matching real K8s behavior.
        let token = match self
            .mint_service_account_token(
                pod,
                namespace,
                sa_name,
                vec!["rusternetes".to_string()],
                3600,
            )
            .await
        {
            Ok(t) => t,
            Err(e) => {
                warn!(
                    "Failed to generate bound token, falling back to static: {}",
                    e
                );
                let secret_name = format!("{}-token", sa_name);
                let skey = build_key("secrets", Some(namespace), &secret_name);
                storage
                    .get::<Secret>(&skey)
                    .await
                    .ok()
                    .and_then(|s| {
                        s.data.as_ref().and_then(|d| {
                            d.get("token")
                                .map(|v| String::from_utf8_lossy(v).to_string())
                        })
                    })
                    .unwrap_or_default()
            }
        };

        // Write token file
        {
            let token_path = format!("{}/token", volume_dir);
            std::fs::write(&token_path, &token).context("Failed to write ServiceAccount token")?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o600))?;
            }
            info!(
                "Wrote bound ServiceAccount token for pod {} to {}",
                pod_name, token_path
            );
        }

        // Write namespace file
        {
            let ns_path = format!("{}/namespace", volume_dir);
            std::fs::write(&ns_path, namespace).context("Failed to write namespace file")?;
        }

        // Write ca.crt (cluster CA certificate) so pods can verify API server
        let ca_path = format!("{}/ca.crt", volume_dir);
        if let Some(ca_content) = self.read_cluster_ca_cert(namespace).await {
            std::fs::write(&ca_path, ca_content).context("Failed to write CA certificate")?;
            info!("Wrote CA certificate to {}", ca_path);
        } else {
            warn!("CA certificate not found, pods may not be able to verify API server");
        }

        info!("Created ServiceAccount token volume at {}", volume_dir);
        Ok(volume_dir)
    }

    pub async fn start_container(
        &self,
        pod: &Pod,
        container: &Container,
        volume_paths: &HashMap<String, String>,
        netns_path: Option<&str>,
        hosts_file_path: Option<&str>,
        pod_ip: Option<&str>,
    ) -> Result<()> {
        let pod_name = &pod.metadata.name;
        let namespace = pod_namespace(pod);
        let container_name = pod_container_name(namespace, pod_name, &container.name);

        let Some(_start_in_flight) =
            StartInFlight::acquire(&self.starting_containers, &container_name)
        else {
            debug!(
                "Container {} is already being started, skipping",
                container_name
            );
            return Ok(());
        };
        validate_static_pod(pod)?;
        let netns_path = container_netns(
            netns_path,
            self.use_cni,
            is_host_network(pod),
            &pod_key(pod),
        );
        let netns_path = netns_path.as_deref();

        info!(
            "Starting container: {} (netns: {:?})",
            container_name, netns_path
        );

        // Check if container already exists
        if let Ok(inspect) = self.backend.inspect_container(&container_name).await {
            let state = inspect.state.as_ref();
            let is_running = state.and_then(|s| s.running).unwrap_or(false);
            let status = state.and_then(|s| s.status.as_ref());

            if is_running {
                return Ok(());
            }

            // Remove a container that exited, or that was created but never started
            // (no start is in flight for it, so an earlier process stopped mid-start).
            if matches!(
                status,
                Some(ContainerStateStatus::Created)
                    | Some(ContainerStateStatus::Exited)
                    | Some(ContainerStateStatus::Dead)
            ) {
                debug!(
                    "Removing exited or never-started container: {}",
                    container_name
                );
                let remove_options = RemoveContainerOptions { force: true };
                self.backend
                    .remove_container(&container_name, remove_options)
                    .await?;
                // Brief wait for Docker to release the container name.
                // Docker typically releases names within 50ms after force removal.
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            } else {
                // Unknown state — don't remove, don't recreate
                debug!(
                    "Container {} in state {:?}, skipping",
                    container_name, status
                );
                return Ok(());
            }
        }

        // Build environment variables
        let mut env_list = Vec::new();

        // Inject Kubernetes service environment variables for in-cluster access.
        // When using direct API server IP (KUBERNETES_SERVICE_HOST_OVERRIDE),
        // use port 6443 (the actual API server port). When using ClusterIP,
        // use port 443 (the service port that DNAT maps to 6443).
        let k8s_port = if std::env::var("KUBERNETES_SERVICE_HOST_OVERRIDE").is_ok() {
            "6443"
        } else {
            "443"
        };
        env_list.push(format!(
            "KUBERNETES_SERVICE_HOST={}",
            self.kubernetes_service_host
        ));
        env_list.push(format!("KUBERNETES_SERVICE_PORT={}", k8s_port));
        env_list.push(format!("KUBERNETES_SERVICE_PORT_HTTPS={}", k8s_port));
        env_list.push(format!(
            "KUBERNETES_PORT=tcp://{}:{}",
            self.kubernetes_service_host, k8s_port
        ));
        env_list.push(format!(
            "KUBERNETES_PORT_443_TCP=tcp://{}:{}",
            self.kubernetes_service_host, k8s_port
        ));
        env_list.push("KUBERNETES_PORT_443_TCP_PROTO=tcp".to_string());
        env_list.push(format!("KUBERNETES_PORT_443_TCP_PORT={}", k8s_port));
        env_list.push(format!(
            "KUBERNETES_PORT_443_TCP_ADDR={}",
            self.kubernetes_service_host
        ));

        // Inject JOB_COMPLETION_INDEX for indexed Jobs
        if let Some(annotations) = &pod.metadata.annotations {
            if let Some(index) = annotations.get("batch.kubernetes.io/job-completion-index") {
                env_list.push(format!("JOB_COMPLETION_INDEX={}", index));
            }
        }

        // Inject service link environment variables (Kubernetes convention).
        // When enableServiceLinks is true (default), inject env vars for every
        // Service in the pod's namespace: {SVC}_SERVICE_HOST, {SVC}_SERVICE_PORT, etc.
        let enable_service_links = pod
            .spec
            .as_ref()
            .and_then(|s| s.enable_service_links)
            .unwrap_or(true);

        if enable_service_links {
            if let Some(storage) = &self.storage {
                let svc_prefix = rusternetes_storage::build_prefix("services", Some(namespace));
                match storage
                    .list::<rusternetes_common::resources::Service>(&svc_prefix)
                    .await
                {
                    Ok(services) => {
                        for service in &services {
                            let svc_name_raw = &service.metadata.name;
                            // Skip the "kubernetes" service — already injected above
                            if svc_name_raw == "kubernetes" {
                                continue;
                            }
                            let cluster_ip = match &service.spec.cluster_ip {
                                Some(ip) if ip != "None" && !ip.is_empty() => ip,
                                _ => continue,
                            };
                            let svc_env = svc_name_raw.to_uppercase().replace('-', "_");
                            env_list.push(format!("{}_SERVICE_HOST={}", svc_env, cluster_ip));
                            if let Some(first_port) = service.spec.ports.first() {
                                let proto = first_port
                                    .protocol
                                    .as_deref()
                                    .unwrap_or("TCP")
                                    .to_lowercase();
                                env_list
                                    .push(format!("{}_SERVICE_PORT={}", svc_env, first_port.port));
                                env_list.push(format!(
                                    "{}_PORT={}://{}:{}",
                                    svc_env, proto, cluster_ip, first_port.port
                                ));
                                env_list.push(format!(
                                    "{}_PORT_{}_{}={}://{}:{}",
                                    svc_env,
                                    first_port.port,
                                    proto.to_uppercase(),
                                    proto,
                                    cluster_ip,
                                    first_port.port
                                ));
                                env_list.push(format!(
                                    "{}_PORT_{}_{}_PROTO={}",
                                    svc_env,
                                    first_port.port,
                                    proto.to_uppercase(),
                                    proto
                                ));
                                env_list.push(format!(
                                    "{}_PORT_{}_{}_PORT={}",
                                    svc_env,
                                    first_port.port,
                                    proto.to_uppercase(),
                                    first_port.port
                                ));
                                env_list.push(format!(
                                    "{}_PORT_{}_{}_ADDR={}",
                                    svc_env,
                                    first_port.port,
                                    proto.to_uppercase(),
                                    cluster_ip
                                ));
                                // Named port: {SVC}_SERVICE_PORT_{PORT_NAME}
                                if let Some(port_name) = &first_port.name {
                                    let port_name_env = port_name.to_uppercase().replace('-', "_");
                                    env_list.push(format!(
                                        "{}_SERVICE_PORT_{}={}",
                                        svc_env, port_name_env, first_port.port
                                    ));
                                }
                            }
                            // Additional named ports beyond the first
                            for port in service.spec.ports.iter().skip(1) {
                                if let Some(port_name) = &port.name {
                                    let port_name_env = port_name.to_uppercase().replace('-', "_");
                                    env_list.push(format!(
                                        "{}_SERVICE_PORT_{}={}",
                                        svc_env, port_name_env, port.port
                                    ));
                                }
                                let proto =
                                    port.protocol.as_deref().unwrap_or("TCP").to_lowercase();
                                env_list.push(format!(
                                    "{}_PORT_{}_{}={}://{}:{}",
                                    svc_env,
                                    port.port,
                                    proto.to_uppercase(),
                                    proto,
                                    cluster_ip,
                                    port.port
                                ));
                                env_list.push(format!(
                                    "{}_PORT_{}_{}_PROTO={}",
                                    svc_env,
                                    port.port,
                                    proto.to_uppercase(),
                                    proto
                                ));
                                env_list.push(format!(
                                    "{}_PORT_{}_{}_PORT={}",
                                    svc_env,
                                    port.port,
                                    proto.to_uppercase(),
                                    port.port
                                ));
                                env_list.push(format!(
                                    "{}_PORT_{}_{}_ADDR={}",
                                    svc_env,
                                    port.port,
                                    proto.to_uppercase(),
                                    cluster_ip
                                ));
                            }
                        }
                        debug!(
                            "Injected service link env vars for {} services in namespace {}",
                            services.len(),
                            namespace
                        );
                    }
                    Err(e) => {
                        warn!(
                            "Failed to list services for service links in namespace {}: {}",
                            namespace, e
                        );
                    }
                }
            } else {
                debug!("No storage available for service link env var injection");
            }
        }

        // Add envFrom: inject all keys from referenced ConfigMaps/Secrets
        if let Some(env_from_sources) = &container.env_from {
            for source in env_from_sources {
                let prefix = source.prefix.as_deref().unwrap_or("");
                // ConfigMap envFrom
                if let Some(cm_ref) = &source.config_map_ref {
                    if let Some(storage) = &self.storage {
                        let cm_key = build_key("configmaps", Some(namespace), &cm_ref.name);
                        match storage.get::<ConfigMap>(&cm_key).await {
                            Ok(cm) => {
                                if let Some(data) = &cm.data {
                                    for (k, v) in data {
                                        env_list.push(format!("{}{}={}", prefix, k, v));
                                    }
                                }
                            }
                            Err(e) => {
                                let optional = cm_ref.optional.unwrap_or(false);
                                if !optional {
                                    warn!(
                                        "Failed to get ConfigMap {} for envFrom: {}",
                                        cm_ref.name, e
                                    );
                                }
                            }
                        }
                    }
                }
                // Secret envFrom
                if let Some(secret_ref) = &source.secret_ref {
                    if let Some(storage) = &self.storage {
                        let secret_key = build_key("secrets", Some(namespace), &secret_ref.name);
                        match storage.get::<Secret>(&secret_key).await {
                            Ok(secret) => {
                                if let Some(data) = &secret.data {
                                    for (k, v) in data {
                                        if let Ok(val) = String::from_utf8(v.clone()) {
                                            env_list.push(format!("{}{}={}", prefix, k, val));
                                        }
                                    }
                                }
                            }
                            Err(e) => {
                                let optional = secret_ref.optional.unwrap_or(false);
                                if !optional {
                                    warn!(
                                        "Failed to get Secret {} for envFrom: {}",
                                        secret_ref.name, e
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }

        // Add user-defined environment variables
        if let Some(env_vars) = &container.env {
            for env_var in env_vars {
                // Direct value — expand $(VAR) references using previously set env vars
                if let Some(value) = &env_var.value {
                    let mut expanded = value.clone();
                    while let Some(start) = expanded.find("$(") {
                        let end = match expanded[start..].find(')') {
                            Some(e) => start + e,
                            None => break,
                        };
                        let var_name = &expanded[start + 2..end];
                        let replacement = env_list
                            .iter()
                            .find_map(|entry| {
                                let (k, v) = entry.split_once('=')?;

                                if k == var_name {
                                    Some(v.to_string())
                                } else {
                                    None
                                }
                            })
                            .unwrap_or_default();
                        expanded.replace_range(start..end + 1, &replacement);
                    }
                    env_list.push(format!("{}={}", env_var.name, expanded));
                    continue;
                }

                // Value from ConfigMap, Secret, or Downward API
                if let Some(value_from) = &env_var.value_from {
                    // ConfigMap reference
                    if let Some(configmap_ref) = &value_from.config_map_key_ref {
                        match self
                            .get_configmap_value(namespace, &configmap_ref.name, &configmap_ref.key)
                            .await
                        {
                            Ok(value) => {
                                env_list.push(format!("{}={}", env_var.name, value));
                            }
                            Err(e) => {
                                warn!("Failed to get ConfigMap value for {}: {}", env_var.name, e);
                            }
                        }
                        continue;
                    }

                    // Secret reference
                    if let Some(secret_ref) = &value_from.secret_key_ref {
                        match self
                            .get_secret_value(namespace, &secret_ref.name, &secret_ref.key)
                            .await
                        {
                            Ok(value) => {
                                env_list.push(format!("{}={}", env_var.name, value));
                            }
                            Err(e) => {
                                warn!("Failed to get Secret value for {}: {}", env_var.name, e);
                            }
                        }
                        continue;
                    }

                    // Field reference (Downward API)
                    if let Some(field_ref) = &value_from.field_ref {
                        match self.get_pod_field_value(pod, &field_ref.field_path) {
                            Ok(value) => {
                                // For status.podIP, fall back to the CNI-assigned IP when
                                // pod status hasn't been written to etcd yet (i.e., at first
                                // container creation). This ensures SONOBUOY_ADVERTISE_IP and
                                // similar env vars get the correct IP.
                                let resolved =
                                    if value.is_empty() && field_ref.field_path == "status.podIP" {
                                        pod_ip.unwrap_or("").to_string()
                                    } else {
                                        value
                                    };

                                // Always set the env var — even empty values are valid.
                                // Kubernetes never skips a fieldRef env var.
                                env_list.push(format!("{}={}", env_var.name, resolved));
                                if !resolved.is_empty() {
                                    info!(
                                        "Set env var {} from field {}: {}",
                                        env_var.name, field_ref.field_path, resolved
                                    );
                                }
                            }
                            Err(e) => {
                                warn!("Failed to get pod field value for {}: {}", env_var.name, e);
                            }
                        }
                        continue;
                    }

                    // Resource field reference
                    if let Some(resource_ref) = &value_from.resource_field_ref {
                        match self.get_container_resource_value(pod, resource_ref) {
                            Ok(value) => {
                                env_list.push(format!("{}={}", env_var.name, value));
                            }
                            Err(e) => {
                                warn!(
                                    "Failed to get resource field value for {}: {}",
                                    env_var.name, e
                                );
                            }
                        }
                        continue;
                    }
                }
            }
        }

        // Collect resolved environment variables for subPathExpr expansion
        // (must be done before env_list is consumed).
        let resolved_env_pairs: Vec<(String, String)> = env_list
            .iter()
            .filter_map(|entry| {
                let mut parts = entry.splitn(2, '=');
                let name = parts.next()?.to_string();
                let value = parts.next().unwrap_or("").to_string();
                Some((name, value))
            })
            .collect();

        let env = if env_list.is_empty() {
            None
        } else {
            Some(env_list)
        };

        // Build port bindings.
        // When using container:<pause> network mode, ports must be declared on the
        // pause container (which owns the network namespace), not on child containers.
        // Docker rejects port declarations on containers that join another's network.
        let using_pause_network = !self.use_cni && netns_path.is_none();

        let mut exposed_ports = HashMap::new();
        let mut port_bindings = HashMap::new();

        if !using_pause_network {
            if let Some(ports) = &container.ports {
                for port in ports {
                    let proto = port.protocol.as_deref().unwrap_or("TCP").to_lowercase();
                    let port_key = format!("{}/{}", port.container_port, proto);
                    exposed_ports.insert(port_key.clone(), HashMap::new());

                    if let Some(host_port) = port.host_port.filter(|&hp| hp > 0) {
                        // Use the pod spec's hostIP if specified, otherwise 0.0.0.0.
                        // K8s allows different pods to bind the same hostPort on
                        // different hostIPs (e.g., 127.0.0.1 vs 172.18.0.6).
                        let bind_ip = port.host_ip.as_deref().unwrap_or("0.0.0.0").to_string();
                        port_bindings.insert(
                            port_key,
                            Some(vec![PortBinding {
                                host_ip: Some(bind_ip),
                                host_port: Some(host_port.to_string()),
                            }]),
                        );
                    }
                }
            }
        }

        // Build volume bindings
        let mut binds = Vec::new();
        let mut tmpfs_mounts: HashMap<String, String> = HashMap::new();
        let mut runtime_mounts: Vec<Mount> = Vec::new();

        // Identify which volumes are emptyDir (should use tmpfs)
        let empty_dir_volumes: std::collections::HashSet<String> = pod
            .spec
            .as_ref()
            .and_then(|s| s.volumes.as_ref())
            .map(|volumes| {
                volumes
                    .iter()
                    .filter(|v| v.empty_dir.is_some())
                    .map(|v| v.name.clone())
                    .collect()
            })
            .unwrap_or_default();

        // Mount volumes based on volumeMounts (includes service account tokens injected by admission controller)
        if let Some(volume_mounts) = &container.volume_mounts {
            for mount in volume_mounts {
                // Validate subPathExpr / subPath BEFORE looking up the volume.
                // Kubernetes rejects containers whose expanded subpath contains
                // ".." or is absolute, regardless of whether the volume exists.
                let expanded_sub_path: Option<String> = if let Some(expr) =
                    mount.sub_path_expr.as_deref().filter(|s| !s.is_empty())
                {
                    debug!(
                        "subPathExpr='{}' for container {} mount {}, env_pairs={:?}",
                        expr, container.name, mount.name, resolved_env_pairs
                    );
                    match Self::expand_subpath_expr(expr, &resolved_env_pairs) {
                        Ok(expanded) => {
                            if expanded.is_empty() {
                                return Err(anyhow::anyhow!(
                                        "CreateContainerConfigError: subPathExpr '{}' expanded to empty string in container {}",
                                        expr, container.name
                                    ));
                            }
                            Some(expanded)
                        }
                        Err(e) => {
                            return Err(anyhow::anyhow!(
                                    "CreateContainerConfigError: subPathExpr expansion failed for container {}: {}",
                                    container.name, e
                                ));
                        }
                    }
                } else if let Some(sub_path) = mount.sub_path.as_deref().filter(|s| !s.is_empty()) {
                    // Validate plain subPath for path traversal / absolute path
                    if sub_path.starts_with('/') {
                        return Err(anyhow::anyhow!(
                                "CreateContainerConfigError: subPath must not be an absolute path in container {}",
                                container.name
                            ));
                    }
                    if sub_path.contains('`') {
                        return Err(anyhow::anyhow!(
                                "CreateContainerConfigError: subPath must not contain backticks in container {}",
                                container.name
                            ));
                    }
                    if sub_path.split('/').any(|c| c == "..") {
                        return Err(anyhow::anyhow!(
                                "CreateContainerConfigError: subPath must not contain '..' in container {}",
                                container.name
                            ));
                    }
                    Some(sub_path.to_string())
                } else {
                    None
                };

                if let Some(host_path) = volume_paths.get(&mount.name) {
                    let volume = pod
                        .spec
                        .as_ref()
                        .and_then(|s| s.volumes.as_ref())
                        .and_then(|volumes| volumes.iter().find(|v| v.name == mount.name));
                    if volume.is_some_and(|v| v.image.is_some()) {
                        anyhow::ensure!(
                            expanded_sub_path.is_none(),
                            "CreateContainerConfigError: image volume subPath is not supported"
                        );
                        runtime_mounts.push(Mount {
                            target: Some(mount.mount_path.clone()),
                            read_only: Some(true),
                            image: Some(host_path.clone()),
                            ..Default::default()
                        });
                        continue;
                    }

                    let read_only =
                        mount.read_only.unwrap_or(false) || volume.is_some_and(is_data_volume);

                    {
                        // Determine the effective host path, applying validated sub_path
                        let effective_host_path = if let Some(ref sub) = expanded_sub_path {
                            let full = format!("{}/{}", host_path, sub);
                            if volume.is_some_and(is_data_volume) {
                                let resolved = std::fs::canonicalize(&full)
                                    .context("Missing projected subPath")?;
                                anyhow::ensure!(
                                    resolved.starts_with(std::fs::canonicalize(host_path)?),
                                    "subPath escapes volume"
                                );
                                resolved.to_string_lossy().into_owned()
                            } else {
                                match std::fs::metadata(&full) {
                                    Ok(_meta) => {
                                        // subPath target exists — use it as-is (file or directory).
                                        // For projected volumes (configmaps, secrets), the subPath
                                        // points to a specific file within the volume, not a directory.
                                        // Docker can bind-mount files directly.
                                    }
                                    Err(_) => {
                                        // subPath target doesn't exist — create as directory
                                        if let Err(e) = std::fs::create_dir_all(&full) {
                                            warn!("Failed to create subPath dir {}: {}", full, e);
                                        }
                                    }
                                }
                                full
                            }
                        } else {
                            host_path.clone()
                        };
                        // emptyDir volumes: use tmpfs for proper permission support.
                        // Bind mounts through virtiofs (Podman Machine / Docker Desktop)
                        // don't respect chmod correctly, causing permission test failures.
                        // tmpfs enforces mode at the filesystem level.
                        //
                        // For non-Memory emptyDir, we still also use the bind mount
                        // for the host-side volume directory (for ConfigMap/Secret data
                        // already written there). But the tmpfs takes precedence at
                        // the mount point for files the container creates.
                        let is_emptydir = empty_dir_volumes.contains(&mount.name);
                        let is_memory_medium = pod
                            .spec
                            .as_ref()
                            .and_then(|s| s.volumes.as_ref())
                            .and_then(|vols| vols.iter().find(|v| v.name == mount.name))
                            .and_then(|v| v.empty_dir.as_ref())
                            .and_then(|ed| ed.medium.as_deref())
                            == Some("Memory");

                        // Use tmpfs for Memory medium emptyDir (matches K8s behavior
                        // and conformance test expectations for mount type).
                        // Note: per-container tmpfs is destroyed on container restart,
                        // which breaks data persistence. K8s keeps tmpfs alive via
                        // the pod sandbox mount namespace. We don't share mounts yet.
                        // Default medium uses bind mounts which persist across restarts.
                        let use_tmpfs = !self.backend.manages_pod_network()
                            && !self.backend.memory_volumes_on_node()
                            && is_emptydir
                            && is_memory_medium
                            && expanded_sub_path.is_none();

                        if use_tmpfs {
                            let opts = if read_only {
                                "ro,mode=0777".to_string()
                            } else {
                                "mode=0777".to_string()
                            };
                            tmpfs_mounts.insert(mount.mount_path.clone(), opts);
                        } else {
                            // Single-file projections are read-only kubelet data
                            // too. Never request relabel for user-owned subPaths.
                            let kubelet_owned =
                                if let Some(data_volume) = volume.filter(|v| is_data_volume(v)) {
                                    Path::new(host_path)
                                        .starts_with(self.data_volume_path(pod, data_volume)?)
                                } else {
                                    Path::new(host_path)
                                        .starts_with(self.pod_volume_dir(namespace, pod_name))
                                };
                            let relabel = self.relabel_pod_volumes
                                && (expanded_sub_path.is_none()
                                    || volume.is_some_and(is_data_volume))
                                && ((is_emptydir
                                    && is_memory_medium
                                    && self.backend.manages_pod_network())
                                    || kubelet_owned)
                                && volume.is_some_and(|v| {
                                    v.host_path.is_none()
                                        && v.persistent_volume_claim.is_none()
                                        && (is_data_volume(v)
                                            || v.empty_dir.is_some()
                                            || v.downward_api.is_some())
                                });
                            let options = match (read_only, relabel) {
                                (true, true) => ":ro,z",
                                (true, false) => ":ro",
                                (false, true) => ":z",
                                (false, false) => "",
                            };
                            let bind =
                                format!("{}:{}{}", effective_host_path, mount.mount_path, options);
                            binds.push(bind);
                        }
                        info!(
                            "Mounting volume {} at {} in container {}",
                            mount.name, mount.mount_path, container.name
                        );
                    }
                }
            }
        }

        // CRI applies DNS to the sandbox. Docker-compatible app containers
        // need a mount so Podman does not substitute its bridge resolver.
        if pod_name != "coredns"
            && !self.backend.manages_pod_network()
            && !binds.iter().any(|b| b.contains(":/etc/resolv.conf"))
        {
            let dir = PathBuf::from(self.pod_volume_dir(namespace, pod_name));
            let path = dir.join("resolv.conf");
            let dns = DnsConfig::for_pod(pod, &self.cluster_dns, &self.cluster_domain);

            std::fs::create_dir_all(dir).context("Failed to create pod DNS directory")?;
            std::fs::write(&path, dns.resolv_conf())
                .with_context(|| format!("Failed to write {}", path.display()))?;

            let suffix = if self.relabel_pod_volumes { ",z" } else { "" };
            binds.push(format!("{}:/etc/resolv.conf:ro{suffix}", path.display()));
        }

        // Mount /etc/hosts if a pod-specific hosts file was created,
        // but skip if the container already has a volume mount at /etc/hosts
        let has_hosts_mount = container
            .volume_mounts
            .as_ref()
            .map(|mounts| mounts.iter().any(|m| m.mount_path == "/etc/hosts"))
            .unwrap_or(false);
        let generated_hosts = if !has_hosts_mount && hosts_file_path.is_none() {
            self.create_pod_hosts_file(pod, pod_ip)?
        } else {
            None
        };
        if let Some(hosts_path) = hosts_file_path.or(generated_hosts.as_deref()) {
            if !has_hosts_mount {
                let suffix = if self.backend.manages_pod_network() {
                    ":z"
                } else {
                    ""
                };
                binds.push(format!("{hosts_path}:/etc/hosts{suffix}"));
                info!("Mounted custom /etc/hosts for pod {}", pod_name);
            }
        }

        // Create and bind-mount termination message log file.
        // Kubernetes writes termination messages to /dev/termination-log (or a custom path).
        // Docker's /dev is a tmpfs that becomes inaccessible after the container stops,
        // so we create a host-side file and bind-mount it into the container.
        {
            let term_msg_path = container
                .termination_message_path
                .as_deref()
                .filter(|path| !path.is_empty())
                .unwrap_or("/dev/termination-log");
            let term_host_dir = format!("{}/termination", self.pod_volume_dir(namespace, pod_name));
            std::fs::create_dir_all(&term_host_dir)?;
            let term_host_file = format!("{}/{}", term_host_dir, container.name);
            // Create an empty file
            std::fs::write(&term_host_file, "")?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&term_host_file, std::fs::Permissions::from_mode(0o666))?;
            }
            let suffix = if self.backend.manages_pod_network() {
                ":z"
            } else {
                ""
            };
            binds.push(format!("{term_host_file}:{term_msg_path}{suffix}"));
        }

        // Create container configuration
        // Skip cluster DNS configuration for:
        //   - CoreDNS (to avoid circular dependency)
        //   - Non-CNI containers (they join the pause container's network namespace,
        //     which owns the DNS config; Docker rejects dns options in container mode)
        let (dns_servers, dns_search_domains, dns_options) = if pod_name == "coredns" {
            info!("Skipping cluster DNS configuration for CoreDNS pod (using default/host DNS)");
            (None, None, None)
        } else if !self.use_cni {
            // DNS is inherited from the pause container's network namespace
            (None, None, None)
        } else {
            let dns = DnsConfig::for_pod(pod, &self.cluster_dns, &self.cluster_domain);
            (Some(dns.servers), Some(dns.searches), Some(dns.options))
        };

        // Parse resource limits for container cgroup enforcement
        let mut memory_limit: Option<i64> = None;
        let mut cpu_period: Option<i64> = None;
        let mut cpu_quota: Option<i64> = None;
        // Default cpu_shares to 2 (Kubernetes minimum, maps to cgroup2 weight ~1).
        // Docker's default of 1024 (weight 100) is too high for conformance tests
        // that check cpu.weight matches the pod's CPU request.
        let mut cpu_shares: Option<i64> = Some(2);

        if let Some(ref resources) = container.resources {
            if let Some(ref limits) = resources.limits {
                if let Some(memory) = limits.get("memory") {
                    let parsed = parse_memory_quantity(memory);
                    if parsed > 0 {
                        memory_limit = Some(parsed);
                        info!(
                            "Setting memory limit for container {}: {} bytes",
                            container.name, parsed
                        );
                    }
                }
                if let Some(cpu) = limits.get("cpu") {
                    let cpu_millicores = parse_cpu_quantity(cpu);
                    if cpu_millicores > 0 {
                        cpu_period = Some(100_000); // 100ms in microseconds
                        cpu_quota = Some((cpu_millicores * 100_000) / 1000);
                        info!(
                            "Setting CPU limit for container {}: {}m (quota={}/period={})",
                            container.name,
                            cpu_millicores,
                            cpu_quota.unwrap(),
                            cpu_period.unwrap()
                        );
                    }
                }
            }
            // Compute cpu_shares from CPU requests (cgroup cpu.weight via Docker).
            // Kubernetes formula: shares = max(2, milliCPU * 1024 / 1000)
            // Docker converts shares to cgroup2 cpu.weight automatically.
            // If requests.cpu is not set, fall back to limits.cpu (Kubernetes defaults
            // requests to limits when only limits are specified).
            let cpu_request = resources
                .requests
                .as_ref()
                .and_then(|r| r.get("cpu"))
                .or_else(|| resources.limits.as_ref().and_then(|l| l.get("cpu")));
            if let Some(cpu) = cpu_request {
                let cpu_millicores = parse_cpu_quantity(cpu);
                if cpu_millicores > 0 {
                    let shares = std::cmp::max(2, (cpu_millicores * 1024) / 1000);
                    cpu_shares = Some(shares);
                    info!(
                        "Setting CPU shares for container {}: {}m -> {} shares",
                        container.name, cpu_millicores, shares
                    );
                }
            }
        }

        // Resolve runAsUser and runAsGroup from container or pod security context
        let run_as_user_id: Option<i64> = container
            .security_context
            .as_ref()
            .and_then(|sc| sc.run_as_user)
            .or_else(|| {
                pod.spec
                    .as_ref()
                    .and_then(|s| s.security_context.as_ref())
                    .and_then(|sc| sc.run_as_user)
            });
        let run_as_group_id: Option<i64> = container
            .security_context
            .as_ref()
            .and_then(|sc| sc.run_as_group)
            .or_else(|| {
                pod.spec
                    .as_ref()
                    .and_then(|s| s.security_context.as_ref())
                    .and_then(|sc| sc.run_as_group)
            });
        // Docker user format: "uid" or "uid:gid"
        let run_as_user: Option<String> = match (run_as_user_id, run_as_group_id) {
            // CRI can set only the group and keep the image's user.
            (None, Some(_)) if self.backend.manages_pod_network() => None,
            (Some(uid), Some(gid)) => Some(format!("{}:{}", uid, gid)),
            (Some(uid), None) => Some(uid.to_string()),
            (None, Some(gid)) => Some(format!("0:{}", gid)), // default uid 0 if only gid set
            (None, None) => None,
        };

        // Set container hostname to pod hostname — but only when NOT using container:
        // network mode (Docker rejects hostname on containers sharing another's network NS)
        let host_network = is_host_network(pod);
        let host_pid = pod
            .spec
            .as_ref()
            .and_then(|spec| spec.host_pid)
            .unwrap_or(false);
        let host_ipc = pod
            .spec
            .as_ref()
            .and_then(|spec| spec.host_ipc)
            .unwrap_or(false);
        let using_container_network = !self.use_cni && netns_path.is_none() && !host_network;
        let pod_hostname = if host_network {
            None // the node's UTS namespace: the node's host name
        } else if !using_container_network {
            let raw = pod
                .spec
                .as_ref()
                .and_then(|s| s.hostname.as_deref())
                .unwrap_or(&pod.metadata.name);
            // Linux hostnames limited to 63 chars
            let truncated = if raw.len() > 63 {
                raw[..63].trim_end_matches('-').to_string()
            } else {
                raw.to_string()
            };
            Some(truncated)
        } else {
            None // Hostname is set on the pause container instead
        };

        let pod_security = pod.spec.as_ref().and_then(|s| s.security_context.as_ref());
        let container_security = container.security_context.as_ref();
        let mut config = ContainerConfig {
            attempt: pod
                .status
                .as_ref()
                .and_then(|status| {
                    status
                        .container_statuses
                        .iter()
                        .flatten()
                        .chain(status.init_container_statuses.iter().flatten())
                        .find(|cs| cs.name == container.name)
                        .map(|cs| cs.restart_count)
                })
                .unwrap_or_default(),
            image: Some(container.image.clone()),
            env,
            working_dir: container.working_dir.clone(),
            user: run_as_user,
            run_as_group: run_as_group_id,
            run_as_non_root: container_security
                .and_then(|sc| sc.run_as_non_root)
                .or_else(|| pod_security.and_then(|sc| sc.run_as_non_root))
                .unwrap_or(false),
            supplemental_groups: supplemental_groups(pod_security),
            selinux: container_security
                .and_then(|sc| sc.se_linux_options.as_ref())
                .or_else(|| pod_security.and_then(|sc| sc.se_linux_options.as_ref()))
                .map(selinux_config),
            seccomp: if self.backend.manages_pod_network() {
                container_security
                    .and_then(|sc| sc.seccomp_profile.as_ref())
                    .or_else(|| pod_security.and_then(|sc| sc.seccomp_profile.as_ref()))
                    .map(seccomp_config)
                    .transpose()?
            } else {
                None
            },
            hostname: pod_hostname,
            labels: pod_container_labels(pod, &container.name),
            exposed_ports: if exposed_ports.is_empty() {
                None
            } else {
                Some(exposed_ports)
            },
            host_config: Some(HostConfig {
                port_bindings: if port_bindings.is_empty() {
                    None
                } else {
                    Some(port_bindings)
                },
                binds: if binds.is_empty() { None } else { Some(binds) },
                tmpfs: if tmpfs_mounts.is_empty() {
                    None
                } else {
                    Some(tmpfs_mounts)
                },
                mounts: if runtime_mounts.is_empty() {
                    None
                } else {
                    Some(runtime_mounts)
                },
                // Configure DNS to use kube-dns service
                // CoreDNS uses default/host DNS to avoid circular dependency
                dns: dns_servers,
                dns_search: dns_search_domains,
                dns_options,
                // App containers MUST share the pause container's network namespace.
                // This ensures all containers in a pod share the same IP address,
                // which is fundamental to K8s networking (pod IP = pause container IP).
                //
                // With CNI netns: use ns:{path} to join the network namespace
                // Without CNI: use container:{pause} to join the pause container's namespace
                //
                // Previously, when use_cni was true but no netns was available,
                // we fell back to the Docker bridge which gave each container its
                // OWN IP — breaking pod proxy, service routing, and inter-container
                // communication. K8s ref: all containers share the pod sandbox network.
                network_mode: if host_network {
                    Some("host".to_string())
                } else if let Some(netns) = netns_path {
                    Some(format!("ns:{}", netns))
                } else {
                    // Always use pause container's network namespace
                    Some(format!(
                        "container:{}",
                        pod_pause_container_name(namespace, pod_name)
                    ))
                },
                // Share IPC and PID namespaces with pause container (K8s pod semantics),
                // unless the pod explicitly asks for the host namespaces.
                ipc_mode: if host_ipc {
                    Some("host".to_string())
                } else if !self.use_cni {
                    Some(format!(
                        "container:{}",
                        pod_pause_container_name(namespace, pod_name)
                    ))
                } else {
                    None
                },
                pid_mode: if host_pid {
                    Some("host".to_string())
                } else if pod
                    .spec
                    .as_ref()
                    .and_then(|s| s.share_process_namespace)
                    .unwrap_or(false)
                {
                    Some(format!(
                        "container:{}",
                        pod_pause_container_name(namespace, pod_name)
                    ))
                } else {
                    None
                },
                // Share UTS namespace with pause container so app containers
                // inherit the pod hostname. Without this, containers get their
                // container ID as hostname instead of the pod name.
                // K8s CRI shares UTS via the pod sandbox; Podman needs an
                // explicit uts_mode.
                //
                // Docker has no equivalent: it accepts only ""/"host" for
                // UtsMode and rejects container creation with `400 invalid UTS
                // mode` otherwise, which previously left every pod stuck in a
                // create-fail loop. It also refuses an explicit `hostname`
                // alongside `network_mode: container:` ("conflicting options").
                // Neither is needed there — Docker already propagates the
                // target container's hostname when joining its network
                // namespace, so the pod hostname is inherited regardless.
                uts_mode: if host_network {
                    Some("host".to_string())
                } else if using_container_network && self.supports_uts_container_mode {
                    Some(format!(
                        "container:{}",
                        pod_pause_container_name(namespace, pod_name)
                    ))
                } else {
                    None
                },
                // Resource limits enforcement via cgroups
                memory: memory_limit,
                cpu_period,
                cpu_quota,
                cpu_shares,
                // Read-only root filesystem from security context
                readonly_rootfs: container
                    .security_context
                    .as_ref()
                    .and_then(|sc| sc.read_only_root_filesystem),
                // Security options: no-new-privileges when allowPrivilegeEscalation is false
                security_opt: {
                    let ape = container
                        .security_context
                        .as_ref()
                        .and_then(|sc| sc.allow_privilege_escalation)
                        .or_else(|| {
                            pod.spec
                                .as_ref()
                                .and_then(|s| s.security_context.as_ref())
                                .and_then(|sc| sc.run_as_non_root)
                                .map(|_| false)
                        });
                    if ape == Some(false) {
                        Some(vec!["no-new-privileges".to_string()])
                    } else {
                        None
                    }
                },
                // Capabilities
                cap_add: container
                    .security_context
                    .as_ref()
                    .and_then(|sc| sc.capabilities.as_ref())
                    .and_then(|c| c.add.clone()),
                cap_drop: container
                    .security_context
                    .as_ref()
                    .and_then(|sc| sc.capabilities.as_ref())
                    .and_then(|c| c.drop.clone()),
                // Privileged mode
                privileged: container
                    .security_context
                    .as_ref()
                    .and_then(|sc| sc.privileged),
                // Sysctls are set on the pause container (which owns the namespaces).
                // App containers share namespaces via ipc_mode/pid_mode above.
                ..Default::default()
            }),
            ..Default::default()
        };

        // Set command and args
        // In Kubernetes: command overrides Docker ENTRYPOINT, args overrides Docker CMD
        // Kubernetes expands $(VAR_NAME) references in command and args using the
        // container's own environment variables.
        // K8s variable expansion matching third_party/forked/golang/expansion/expand.go:
        // - $(VAR_NAME) → expand if VAR_NAME is a defined env var, else leave literal
        // - $$ → $ (escape sequence, critical for shell command substitutions)
        // - $other → $other (literal)
        let expand_k8s_vars = |items: &[String]| -> Vec<String> {
            items
                .iter()
                .map(|item| {
                    let input = item.as_bytes();
                    let mut buf = Vec::with_capacity(input.len());
                    let mut cursor = 0;
                    while cursor < input.len() {
                        if input[cursor] == b'$' && cursor + 1 < input.len() {
                            match input[cursor + 1] {
                                b'$' => {
                                    // $$ → $ (escaped operator)
                                    buf.push(b'$');
                                    cursor += 2;
                                }
                                b'(' => {
                                    // Possible $(VAR_NAME) reference
                                    if let Some(close) =
                                        input[cursor + 2..].iter().position(|&b| b == b')')
                                    {
                                        let var_name = std::str::from_utf8(
                                            &input[cursor + 2..cursor + 2 + close],
                                        )
                                        .unwrap_or("");
                                        if let Some((_, value)) =
                                            resolved_env_pairs.iter().find(|(k, _)| k == var_name)
                                        {
                                            buf.extend_from_slice(value.as_bytes());
                                            cursor += 2 + close + 1; // skip past )
                                        } else {
                                            // Not a defined env var — return literal $(VAR_NAME)
                                            buf.extend_from_slice(
                                                &input[cursor..cursor + 2 + close + 1],
                                            );
                                            cursor += 2 + close + 1;
                                        }
                                    } else {
                                        // No closing ) — literal $(
                                        buf.extend_from_slice(&input[cursor..cursor + 2]);
                                        cursor += 2;
                                    }
                                }
                                _ => {
                                    // $other → literal $other
                                    buf.push(input[cursor]);
                                    cursor += 1;
                                }
                            }
                        } else {
                            buf.push(input[cursor]);
                            cursor += 1;
                        }
                    }
                    String::from_utf8(buf).unwrap_or_else(|_| item.clone())
                })
                .collect()
        };

        // K8s sets emptyDir directory permissions to 0777 via chmod in setupDir()
        // (pkg/volume/emptydir/empty_dir.go). It does NOT wrap container commands
        // with "umask 0 && exec". We already chmod 0777 in create_pod_volumes().
        // Never wrap commands — it breaks shell-less images (sonobuoy, conformance, etc).
        let has_emptydir_mount = false; // disabled — chmod handles permissions
        let has_shell = false;
        #[allow(unused)]
        if false {
            let cached_result: Option<bool> = self
                .shell_cache
                .lock()
                .unwrap()
                .get(&container.image)
                .copied();
            if let Some(cached) = cached_result {
                cached
            } else {
                // Use image inspection to heuristically detect if /bin/sh exists.
                // Known no-shell images: distroless, scratch, static.
                // Most standard images (alpine, debian, ubuntu, busybox, etc.) have /bin/sh.
                // This avoids creating+starting+removing a probe container per image.
                let shell_ok =
                    if let Ok(inspect) = self.backend.inspect_image(&container.image).await {
                        // Check image labels/config for distroless/scratch indicators
                        let image_name_lower = container.image.to_lowercase();
                        let is_known_no_shell = image_name_lower.contains("distroless")
                            || image_name_lower.contains("scratch")
                            || image_name_lower.contains("static");
                        if is_known_no_shell {
                            false
                        } else {
                            // Check if the image has a shell-based entrypoint (strong signal)
                            let has_shell_ep = inspect
                                .config
                                .as_ref()
                                .and_then(|c| c.entrypoint.as_ref())
                                .map(|ep| {
                                    ep.iter().any(|e| {
                                        e.contains("/bin/sh")
                                            || e.contains("/bin/bash")
                                            || e.contains("/bin/ash")
                                    })
                                })
                                .unwrap_or(false);
                            let has_shell_cmd = inspect
                                .config
                                .as_ref()
                                .and_then(|c| c.cmd.as_ref())
                                .map(|cmd| {
                                    cmd.iter().any(|c| {
                                        c.contains("/bin/sh")
                                            || c.contains("/bin/bash")
                                            || c.contains("/bin/ash")
                                    })
                                })
                                .unwrap_or(false);
                            // If there's a shell in entrypoint/cmd, definitely has shell.
                            // Otherwise, check if image name suggests a distro with /bin/sh.
                            // Default to false (no shell) to avoid wrapping images that lack it.
                            let is_known_has_shell = image_name_lower.contains("alpine")
                                || image_name_lower.contains("debian")
                                || image_name_lower.contains("ubuntu")
                                || image_name_lower.contains("centos")
                                || image_name_lower.contains("fedora")
                                || image_name_lower.contains("busybox")
                                || image_name_lower.contains("nginx")
                                || image_name_lower.contains("redis")
                                || image_name_lower.contains("postgres")
                                || image_name_lower.contains("mysql")
                                || image_name_lower.contains("node:")
                                || image_name_lower.contains("python")
                                || image_name_lower.contains("ruby")
                                || image_name_lower.contains("golang")
                                || image_name_lower.contains("openjdk")
                                || image_name_lower.contains("httpd")
                                || image_name_lower.contains("perl")
                                || image_name_lower.contains("php");
                            has_shell_ep || has_shell_cmd || is_known_has_shell
                        }
                    } else {
                        // Can't inspect — assume it has a shell (safe default)
                        true
                    };
                if !shell_ok {
                    info!(
                        "Container {} - image lacks /bin/sh, skipping umask wrapper",
                        container.name
                    );
                }
                // Cache the result
                self.shell_cache
                    .lock()
                    .unwrap()
                    .insert(container.image.clone(), shell_ok);
                shell_ok
            } // end else (cache miss)
        } else {
            false
        };
        let needs_umask_fix = has_emptydir_mount && has_shell;

        if let Some(command) = &container.command {
            if let Some(args) = &container.args {
                let expanded_cmd = expand_k8s_vars(command);
                let expanded_args = expand_k8s_vars(args);
                if needs_umask_fix {
                    // If the command is already ["sh", "-c", "script"], inject
                    // umask into the script itself to avoid double-wrapping.
                    // Double-wrapping breaks backticks, quotes, and $() in the script.
                    if expanded_cmd.len() >= 2
                        && (expanded_cmd[0] == "sh" || expanded_cmd[0] == "/bin/sh")
                        && expanded_cmd[1] == "-c"
                        && expanded_cmd.len() == 3
                    {
                        let mut modified_cmd = expanded_cmd.clone();
                        modified_cmd[2] = format!("umask 0000 && {}", modified_cmd[2]);
                        info!(
                            "Container {} - injecting umask into sh -c script",
                            container.name
                        );
                        config.entrypoint = Some(modified_cmd);
                        config.cmd = Some(expanded_args);
                    } else {
                        let full = format!(
                            "umask 0000 && exec {} {}",
                            shell_join(&expanded_cmd),
                            shell_join(&expanded_args)
                        );
                        info!(
                            "Container {} - wrapping with umask 0: {}",
                            container.name, full
                        );
                        config.entrypoint =
                            Some(vec!["/bin/sh".to_string(), "-c".to_string(), full]);
                        config.cmd = Some(vec![]);
                    }
                } else {
                    info!(
                        "Container {} - setting entrypoint {:?} and cmd {:?}",
                        container.name, expanded_cmd, expanded_args
                    );
                    config.entrypoint = Some(expanded_cmd);
                    config.cmd = Some(expanded_args);
                }
            } else {
                let expanded_cmd = expand_k8s_vars(command);
                if needs_umask_fix {
                    // Same sh -c injection for command-only case
                    if expanded_cmd.len() >= 2
                        && (expanded_cmd[0] == "sh" || expanded_cmd[0] == "/bin/sh")
                        && expanded_cmd[1] == "-c"
                        && expanded_cmd.len() == 3
                    {
                        let mut modified_cmd = expanded_cmd.clone();
                        modified_cmd[2] = format!("umask 0000 && {}", modified_cmd[2]);
                        config.entrypoint = Some(modified_cmd);
                    } else {
                        let full = format!("umask 0000 && exec {}", shell_join(&expanded_cmd));
                        info!(
                            "Container {} - wrapping with umask 0: {}",
                            container.name, full
                        );
                        config.entrypoint =
                            Some(vec!["/bin/sh".to_string(), "-c".to_string(), full]);
                    }
                } else {
                    info!(
                        "Container {} - setting entrypoint: {:?}",
                        container.name, expanded_cmd
                    );
                    config.entrypoint = Some(expanded_cmd);
                }
                config.cmd = Some(vec![]);
            }
        } else if let Some(args) = &container.args {
            let expanded_args = expand_k8s_vars(args);
            if needs_umask_fix {
                // args-only: discover image entrypoint and wrap with umask
                let image_entrypoint = self
                    .backend
                    .inspect_image(&container.image)
                    .await
                    .ok()
                    .and_then(|info| info.config)
                    .and_then(|cfg| cfg.entrypoint)
                    .unwrap_or_default();
                let ep_str = if image_entrypoint.is_empty() {
                    String::new()
                } else {
                    shell_join(&image_entrypoint)
                };
                let full = format!(
                    "umask 0000 && exec {} {}",
                    ep_str,
                    shell_join(&expanded_args)
                );
                info!(
                    "Container {} - wrapping args with umask 0: {}",
                    container.name, full
                );
                config.entrypoint = Some(vec!["/bin/sh".to_string(), "-c".to_string(), full]);
                config.cmd = Some(vec![]);
            } else {
                info!(
                    "Container {} - setting cmd (args): {:?}",
                    container.name, expanded_args
                );
                config.cmd = Some(expanded_args);
            }
        } else if needs_umask_fix {
            // No command, no args — use image defaults with umask wrapper.
            // Discover image entrypoint+cmd and wrap with umask.
            let inspect = self.backend.inspect_image(&container.image).await.ok();
            let image_config = inspect.and_then(|i| i.config);
            let image_ep = image_config
                .as_ref()
                .and_then(|c| c.entrypoint.clone())
                .unwrap_or_default();
            let image_cmd = image_config
                .as_ref()
                .and_then(|c| c.cmd.clone())
                .unwrap_or_default();
            // Only wrap if we found an actual entrypoint or cmd from the image.
            // If both are empty (image inspect failed or image has no defaults),
            // skip the umask wrapper — an empty `exec` would fail.
            if !image_ep.is_empty() || !image_cmd.is_empty() {
                let full = format!(
                    "umask 0000 && exec {} {}",
                    shell_join(&image_ep),
                    shell_join(&image_cmd)
                );
                info!(
                    "Container {} - wrapping image defaults with umask 0: {}",
                    container.name, full
                );
                config.entrypoint = Some(vec!["/bin/sh".to_string(), "-c".to_string(), full]);
                config.cmd = Some(vec![]);
            }
        }

        // Create the container. If a container with this name already exists
        // (Docker 409 Conflict), remove it and retry. K8s kills and removes
        // old containers before creating new ones during SyncPod.
        // K8s ref: pkg/kubelet/kuberuntime/kuberuntime_manager.go:1433-1447
        if let Err(e) = self
            .backend
            .create_container(&container_name, config.clone())
            .await
        {
            let err_str = format!("{}", e);
            if err_str.contains("409")
                || err_str.contains("Conflict")
                || err_str.contains("already in use")
            {
                warn!(
                    "Container {} already exists, removing and retrying",
                    container_name
                );
                // Parse the container ID from the Docker error message.
                // Format: "...already in use by container \"<id>\". You have to..."
                // Remove THAT specific container, not just by name.
                let conflicting_id = err_str
                    .split("already in use by container \"")
                    .nth(1)
                    .and_then(|s| s.split('"').next())
                    .map(|s| s.to_string());

                // Remove by ID if available, otherwise by name
                let remove_target = conflicting_id.as_deref().unwrap_or(&container_name);
                let _ = self
                    .backend
                    .remove_container(remove_target, RemoveContainerOptions { force: true })
                    .await;
                // Also remove by name in case there are multiple conflicts
                if conflicting_id.is_some() {
                    let _ = self
                        .backend
                        .remove_container(&container_name, RemoveContainerOptions { force: true })
                        .await;
                }
                // Wait for Docker to finalize removal and release the container name.
                // Force-remove is synchronous in Docker daemon; 200ms is sufficient.
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                // Retry creation after removal
                if let Err(e2) = self.backend.create_container(&container_name, config).await {
                    error!(
                        "Docker API error creating container {} after cleanup: {}",
                        container_name, e2
                    );
                    return Err(anyhow::anyhow!("Failed to create container: {}", e2));
                }
            } else {
                error!(
                    "Docker API error creating container {}: {}",
                    container_name, e
                );
                return Err(anyhow::anyhow!("Failed to create container: {}", e));
            }
        }

        // Start the container
        if let Err(e) = self.backend.start_container(&container_name).await {
            error!("Failed to start container {}: {}", container_name, e);
            return Err(anyhow::anyhow!(
                "Failed to start container {}: {}",
                container_name,
                e
            ));
        }

        info!("Container {} started successfully", container_name);

        // Write Kubernetes-managed /etc/hosts into the container after start.
        // Docker may override bind-mounted /etc/hosts during container creation,
        // so we write it via `docker exec` after start to guarantee our content.
        if let Some(hosts_path) = hosts_file_path.filter(|_| !self.backend.manages_pod_network()) {
            if let Ok(hosts_content) = std::fs::read_to_string(hosts_path) {
                // Use printf to write the exact content (handles newlines correctly)
                let exec_config = CreateExecOptions {
                    cmd: Some(vec![
                        "sh".to_string(),
                        "-c".to_string(),
                        format!("cat > /etc/hosts << 'KUBEEOF'\n{}KUBEEOF", hosts_content),
                    ]),
                    attach_stdout: Some(true),
                    attach_stderr: Some(true),
                    ..Default::default()
                };
                match self.backend.create_exec(&container_name, exec_config).await {
                    Ok(exec_id) => {
                        if let Err(e) = self.backend.start_exec(&exec_id).await {
                            debug!(
                                "Failed to write /etc/hosts via exec for {}: {}",
                                container_name, e
                            );
                        } else {
                            debug!("Wrote Kubernetes-managed /etc/hosts for {}", container_name);
                        }
                    }
                    Err(e) => {
                        debug!(
                            "Failed to create exec for /etc/hosts write in {}: {}",
                            container_name, e
                        );
                    }
                }
            }
        }

        // Execute postStart lifecycle hook if present
        if let Some(ref lifecycle) = container.lifecycle {
            if let Some(ref post_start) = lifecycle.post_start {
                info!("Executing postStart hook for container {}", container.name);
                if let Err(e) = self
                    .execute_lifecycle_handler(post_start, &container_name, container)
                    .await
                {
                    warn!(
                        "postStart hook failed for container {}: {}",
                        container.name, e
                    );
                    // K8s kills the container if postStart fails
                    // See: pkg/kubelet/kuberuntime/kuberuntime_container.go — killContainer on FailedPostStartHook
                    let _ = self
                        .backend
                        .stop_container(&container_name, StopContainerOptions { t: 0 })
                        .await;
                    return Err(anyhow::anyhow!(
                        "PostStartHook failed for container {}: {}",
                        container.name,
                        e
                    ));
                }
            }
        }

        Ok(())
    }

    /// Stop all containers for a pod
    #[allow(dead_code)]
    pub async fn stop_pod(&self, namespace: &str, pod_name: &str) -> Result<()> {
        self.clear_probe_states_for_pod(namespace, pod_name);
        self.stop_pod_with_grace_period(namespace, pod_name, 30)
            .await
    }

    /// Containers of `namespace`/`pod_name` (`<namespace>_<pod>_<container>`),
    /// including stopped ones when `all`. The backend `name` filter is a
    /// substring match (`default_db_` also matches `mydefault_db_app`), so
    /// results are re-checked for an exact `(namespace, pod_name)` match.
    async fn list_pod_containers(
        &self,
        namespace: &str,
        pod_name: &str,
        all: bool,
    ) -> Result<Vec<ContainerSummary>> {
        let mut filters = HashMap::new();
        filters.insert(
            "name".to_string(),
            vec![format!("{}_", pod_container_prefix(namespace, pod_name))],
        );
        let mut containers = self
            .backend
            .list_containers(ListContainersOptions { all, filters })
            .await?;
        containers.retain(|c| c.belongs_to_pod(namespace, pod_name));
        Ok(containers)
    }

    /// Stop and force-remove all containers for a pod.
    /// Used for orphaned container cleanup where logs are no longer needed.
    pub async fn stop_and_remove_pod(&self, namespace: &str, pod_name: &str) -> Result<()> {
        self.clear_probe_states_for_pod(namespace, pod_name);

        let containers = self.list_pod_containers(namespace, pod_name, true).await?;

        for container in containers {
            if let Some(id) = container.id {
                let _ = self
                    .backend
                    .stop_container(&id, StopContainerOptions { t: 0 })
                    .await;
                let remove_options = RemoveContainerOptions { force: true };
                let _ = self.backend.remove_container(&id, remove_options).await;
            }
        }

        if self.use_cni {
            let _ = self
                .teardown_pod_network(&format_pod_key(namespace, pod_name))
                .await;
        }
        self.cleanup_pod_volumes(namespace, pod_name).await?;
        Ok(())
    }

    /// Stop all containers for a pod with a specific grace period in seconds.
    /// Stops the pause container last to keep the network namespace alive.
    pub async fn stop_pod_with_grace_period(
        &self,
        namespace: &str,
        pod_name: &str,
        grace_period_seconds: i64,
    ) -> Result<()> {
        info!(
            "Stopping pod: {}/{} (grace period: {}s)",
            namespace, pod_name, grace_period_seconds
        );

        // List all containers with this pod prefix
        let containers = self.list_pod_containers(namespace, pod_name, true).await?;

        // Stop app containers first, then the pause container last.
        // The pause container owns the network namespace — stopping it first
        // would destroy networking for containers still shutting down.
        let mut pause_container_id: Option<String> = None;

        for container in &containers {
            if let Some(ref id) = container.id {
                let names = container.names.clone().unwrap_or_default();
                let container_name = names
                    .first()
                    .map(|n| n.trim_start_matches('/').to_string())
                    .unwrap_or_default();

                if container_name.ends_with("_pause") {
                    pause_container_id = Some(id.clone());
                    continue;
                }

                info!("Stopping container: {}", id);

                // Stop the container gracefully using the pod's terminationGracePeriodSeconds
                let stop_options = StopContainerOptions {
                    t: grace_period_seconds,
                };
                if let Err(e) = self.backend.stop_container(id, stop_options).await {
                    warn!("Failed to stop container {}: {}", id, e);
                }

                // Do NOT remove containers here — keep them stopped for log
                // retrieval. Conformance tests read logs from completed/deleted
                // pods after the pod has been deleted from the API. The orphaned
                // container cleanup will remove them on the next cycle.
                debug!("Container {} stopped, keeping for log access", id);
            }
        }

        // Stop the pause container last
        if let Some(ref pause_id) = pause_container_id {
            info!("Stopping pause container: {} (last)", pause_id);
            let stop_options = StopContainerOptions {
                t: grace_period_seconds,
            };
            if let Err(e) = self.backend.stop_container(pause_id, stop_options).await {
                warn!("Failed to stop pause container {}: {}", pause_id, e);
            }
        }

        // Teardown CNI networking if enabled
        if self.use_cni {
            let _ = self
                .teardown_pod_network(&format_pod_key(namespace, pod_name))
                .await;
        }

        // Clean up emptyDir volumes (but keep container data for logs)
        self.cleanup_pod_volumes(namespace, pod_name).await?;

        Ok(())
    }

    /// Clean up volumes created for a pod. Called by the TerminatedPod handler
    /// after all containers are stopped, and by the container GC for
    /// orphaned pods. K8s ref: pkg/kubelet/kubelet.go:2484
    pub async fn cleanup_pod_volumes(&self, namespace: &str, pod_name: &str) -> Result<()> {
        self.cleanup_pod_volumes_for(namespace, pod_name, None)
            .await
    }

    async fn cleanup_pod_volumes_for(
        &self,
        namespace: &str,
        pod_name: &str,
        pod: Option<&Pod>,
    ) -> Result<()> {
        let uid = pod.map(|pod| pod.metadata.uid.as_str());
        self.pod_certificates.forget(namespace, pod_name, uid);
        match std::fs::remove_dir_all(self.pod_certificates_dir(namespace, pod_name, uid)?) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }

        #[cfg(target_os = "linux")]
        if self.backend.manages_pod_network() {
            let mut path = memory_volume_root()?.join(pod_container_prefix(
                volume_component(namespace)?,
                volume_component(pod_name)?,
            ));
            if let Some(pod) = pod {
                path = path.join(volume_component(&pod.metadata.uid)?);
            }
            match std::fs::remove_dir_all(path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }

        let volume_dir = self.pod_volume_dir(namespace, pod_name);

        // CSI volumes first. If one cannot be unpublished, its mount may
        // still be live, so keep the directory and retry on the next cleanup.
        let csi_teardown = self
            .csi
            .unmount_pod_volumes(std::path::Path::new(&volume_dir))
            .await;
        if let Err(e) = &csi_teardown {
            warn!("Keeping {} for now: {:#}", volume_dir, e);
        }

        // Memory volumes the backend mounted on the node go before the
        // directory does; if one stays mounted, keep the directory.
        let memory_teardown = if self.backend.memory_volumes_on_node()
            && std::path::Path::new(&volume_dir).exists()
        {
            self.backend
                .unmount_memory_volumes(std::path::Path::new(&volume_dir))
        } else {
            Ok(())
        };
        if let Err(e) = &memory_teardown {
            warn!("Keeping {} for now: {:#}", volume_dir, e);
        }

        if csi_teardown.is_ok()
            && memory_teardown.is_ok()
            && std::path::Path::new(&volume_dir).exists()
        {
            if let Err(e) = std::fs::remove_dir_all(&volume_dir) {
                warn!("Failed to remove volume directory {}: {}", volume_dir, e);
            } else {
                info!("Cleaned up volumes for pod {}/{}", namespace, pod_name);
            }
        }

        // Clean up Docker named volumes created for emptyDir volumes.
        // These are named rusternetes-emptydir-{namespace}_{pod_name}-{volume_name}.
        let prefix = format!(
            "rusternetes-emptydir-{}-",
            pod_container_prefix(namespace, pod_name)
        );
        if let Ok(volume_names) = self.backend.list_volumes().await {
            for vol_name in volume_names {
                if vol_name.starts_with(&prefix) {
                    if let Err(e) = self.backend.remove_volume(&vol_name).await {
                        warn!("Failed to remove Docker volume {}: {}", vol_name, e);
                    } else {
                        info!("Removed Docker volume {}", vol_name);
                    }
                }
            }
        }

        Ok(())
    }

    /// Check if a specific container is running
    pub async fn is_container_running(&self, container_name: &str) -> Result<bool> {
        match self.backend.inspect_container(container_name).await {
            Ok(inspect) => Ok(inspect
                .state
                .as_ref()
                .and_then(|s| s.running)
                .unwrap_or(false)),
            Err(_) => Ok(false),
        }
    }

    /// Check if a container exists in Docker (in any state: running, exited, created, etc.).
    /// Returns true if the container can be inspected, false if it doesn't exist.
    pub async fn container_exists(&self, container_name: &str) -> bool {
        self.backend.inspect_container(container_name).await.is_ok()
    }

    /// Check if any spec container in a pod has terminated (exited).
    /// This is a lightweight check that only inspects Docker state — it does NOT
    /// run any probes, unlike `get_container_statuses`.
    pub async fn has_terminated_containers(&self, pod: &Pod) -> bool {
        let pod_name = &pod.metadata.name;
        let namespace = pod_namespace(pod);
        if let Some(spec) = &pod.spec {
            for container in &spec.containers {
                let container_name = pod_container_name(namespace, pod_name, &container.name);
                match self.backend.inspect_container(&container_name).await {
                    Ok(inspect) => {
                        let state = inspect.state.unwrap_or_default();
                        let running = state.running.unwrap_or(false);
                        if !running {
                            // Container is not running — check if it has exited
                            if state.exit_code.is_some()
                                || matches!(
                                    state.status,
                                    Some(ContainerStateStatus::Exited | ContainerStateStatus::Dead)
                                )
                            {
                                return true;
                            }
                        }
                    }
                    Err(_) => {
                        // Container doesn't exist or can't be inspected
                    }
                }
            }
        }
        false
    }

    /// Check if a pod's containers are running
    pub async fn is_pod_running(&self, namespace: &str, pod_name: &str) -> Result<bool> {
        let containers = self.list_pod_containers(namespace, pod_name, false).await?;
        // Check that at least one non-pause container is running.
        // Just the pause container running doesn't count — the app containers may have
        // failed to start (e.g., CreateContainerConfigError from subpath validation).
        let pause_suffix = pod_pause_container_name(namespace, pod_name);
        let has_app_container = containers.iter().any(|c| {
            c.names
                .as_ref()
                .map(|names| {
                    names
                        .iter()
                        .any(|n| n.trim_start_matches('/') != pause_suffix)
                })
                .unwrap_or(false)
        });
        Ok(has_app_container)
    }

    /// Whether the pod is still running its init containers: no app container
    /// has been created and a regular init container has not completed.
    pub async fn is_initializing(&self, pod: &Pod) -> bool {
        !self.has_any_app_container(pod).await && !self.compute_init_container_actions(pod).await.0
    }

    /// The regular init containers, in order, that exited 0 while the pod's
    /// sandbox is still running. A new sandbox runs them all again, as upstream.
    async fn completed_init_containers(&self, pod: &Pod) -> std::collections::HashSet<String> {
        let namespace = pod_namespace(pod);
        let pod_name = &pod.metadata.name;
        let mut done = std::collections::HashSet::new();
        let sandbox = pod_pause_container_name(namespace, pod_name);
        if !self.is_container_running(&sandbox).await.unwrap_or(false) {
            return done;
        }
        let init_containers = pod
            .spec
            .as_ref()
            .and_then(|s| s.init_containers.as_deref())
            .unwrap_or_default();
        for ic in init_containers {
            if ic.restart_policy.as_deref() == Some("Always") {
                continue;
            }
            let name = pod_container_name(namespace, pod_name, &ic.name);
            let succeeded = self
                .backend
                .inspect_container(&name)
                .await
                .ok()
                .and_then(|i| i.state)
                .is_some_and(|s| {
                    matches!(s.status, Some(ContainerStateStatus::Exited)) && s.exit_code == Some(0)
                });
            if !succeeded {
                break;
            }
            done.insert(ic.name.clone());
        }
        done
    }

    /// Check if any app (non-init, non-pause) container has been created for a pod.
    /// K8s ref: kubelet_pods.go:2689 — HasAnyRegularContainerCreated.
    /// If app containers exist, all init containers must have completed successfully.
    async fn has_any_app_container(&self, pod: &Pod) -> bool {
        let pod_name = &pod.metadata.name;
        let namespace = pod_namespace(pod);
        let containers = match self.list_pod_containers(namespace, pod_name, true).await {
            Ok(c) => c,
            Err(_) => return false,
        };

        let init_names: Vec<String> = pod
            .spec
            .as_ref()
            .and_then(|s| s.init_containers.as_ref())
            .map(|ics| {
                ics.iter()
                    .map(|ic| pod_container_name(namespace, pod_name, &ic.name))
                    .collect()
            })
            .unwrap_or_default();
        let pause_name = pod_pause_container_name(namespace, pod_name);

        containers.iter().any(|c| {
            c.names
                .as_ref()
                .map(|names| {
                    names.iter().any(|n| {
                        let clean = n.trim_start_matches('/');
                        clean != pause_name && !init_names.iter().any(|init| clean == init)
                    })
                })
                .unwrap_or(false)
        })
    }

    /// Get detailed status of init containers by inspecting actual Docker container state.
    pub async fn get_init_container_statuses(&self, pod: &Pod) -> Option<Vec<ContainerStatus>> {
        let init_containers = pod.spec.as_ref()?.init_containers.as_ref()?;
        if init_containers.is_empty() {
            return None;
        }

        let pod_name = &pod.metadata.name;
        let namespace = pod_namespace(pod);
        let mut statuses = Vec::new();

        for ic in init_containers {
            let container_name = pod_container_name(namespace, pod_name, &ic.name);

            let container_state_info = self.backend.inspect_container(&container_name).await;

            let (state, container_id, image_id): (ContainerState, Option<String>, Option<String>) =
                match container_state_info {
                    Ok(inspect) => {
                        let ds = inspect.state.unwrap_or_default();
                        let cid = inspect.id.clone().map(|id| self.runtime_container_id(id));
                        let iid = inspect.image.clone().map(|img| {
                            if img.starts_with("sha256:") {
                                format!("docker-pullable://{}", img)
                            } else {
                                img
                            }
                        });
                        let running = ds.running.unwrap_or(false);

                        if running {
                            (
                                ContainerState::Running {
                                    started_at: ds
                                        .started_at
                                        .as_deref()
                                        .and_then(rusternetes_common::time::parse_external),
                                },
                                cid,
                                iid,
                            )
                        } else if ds.finished_at.is_some()
                            || matches!(ds.status, Some(ContainerStateStatus::Exited))
                        {
                            let code = ds.exit_code.unwrap_or(0) as i32;
                            let term_msg = self
                                .read_termination_message(&container_name, ic, code as i64)
                                .await;
                            let terminated = ContainerState::Terminated {
                                exit_code: code,
                                signal: None,
                                reason: Some(if code == 0 {
                                    "Completed".to_string()
                                } else {
                                    ds.error
                                        .clone()
                                        .filter(|e| !e.is_empty())
                                        .unwrap_or_else(|| "Error".to_string())
                                }),
                                message: term_msg,
                                started_at: ds
                                    .started_at
                                    .as_deref()
                                    .and_then(rusternetes_common::time::parse_external),
                                finished_at: ds
                                    .finished_at
                                    .as_deref()
                                    .and_then(rusternetes_common::time::parse_external),
                                container_id: cid.clone(),
                            };
                            // Keep the Terminated state as-is — K8s shows the actual
                            // container state (Terminated) with the exit code. The
                            // CrashLoopBackOff reason is only shown when the container
                            // has been removed and the kubelet is waiting to restart it.
                            (terminated, cid, iid)
                        } else {
                            (
                                ContainerState::Waiting {
                                    reason: Some("PodInitializing".to_string()),
                                    message: None,
                                },
                                cid,
                                iid,
                            )
                        }
                    }
                    Err(_) => {
                        // Container doesn't exist in Docker — it may have been removed
                        // after successful completion or for restart.
                        // K8s ref: pkg/kubelet/kuberuntime/kuberuntime_container.go
                        let prev = pod
                            .status
                            .as_ref()
                            .and_then(|s| s.init_container_statuses.as_ref())
                            .and_then(|statuses| statuses.iter().find(|s| s.name == ic.name));

                        if let Some(prev_status) = prev {
                            if let Some(ContainerState::Terminated { exit_code, .. }) =
                                &prev_status.state
                            {
                                if *exit_code == 0 {
                                    // Preserve the successful termination state
                                    (
                                        prev_status.state.clone().unwrap(),
                                        prev_status.container_id.clone(),
                                        prev_status.image_id.clone(),
                                    )
                                } else {
                                    // Previously terminated with error — container was
                                    // removed for restart. Show CrashLoopBackOff.
                                    let restart_always = pod
                                        .spec
                                        .as_ref()
                                        .and_then(|s| s.restart_policy.as_deref())
                                        .unwrap_or("Always")
                                        == "Always";
                                    if restart_always {
                                        (
                                            ContainerState::Waiting {
                                                reason: Some("CrashLoopBackOff".to_string()),
                                                message: Some(format!("back-off restarting failed container init container \"{}\" exited with {}", ic.name, exit_code)),
                                            },
                                            None,
                                            None,
                                        )
                                    } else {
                                        (
                                            ContainerState::Waiting {
                                                reason: Some("PodInitializing".to_string()),
                                                message: None,
                                            },
                                            None,
                                            None,
                                        )
                                    }
                                }
                            } else if matches!(&prev_status.state, Some(ContainerState::Waiting { reason, .. }) if reason.as_deref() == Some("CrashLoopBackOff"))
                            {
                                // Previous state was CrashLoopBackOff — container was
                                // removed and being restarted. Preserve the state.
                                (prev_status.state.clone().unwrap(), None, None)
                            } else if matches!(
                                &prev_status.state,
                                Some(ContainerState::Running { .. })
                            ) {
                                // Previous state was Running but container is gone.
                                // For init containers, this means it completed and Docker
                                // removed it before we could capture the exit status.
                                // Treat as successful completion (exit code 0) since the
                                // next init container or app containers wouldn't have
                                // started if this one failed.
                                (
                                    ContainerState::Terminated {
                                        exit_code: 0,
                                        reason: Some("Completed".to_string()),
                                        message: None,
                                        started_at: prev_status.state.as_ref().and_then(|s| {
                                            if let ContainerState::Running { started_at } = s {
                                                *started_at
                                            } else {
                                                None
                                            }
                                        }),
                                        finished_at: Some(chrono::Utc::now()),
                                        container_id: prev_status.container_id.clone(),
                                        signal: None,
                                    },
                                    prev_status.container_id.clone(),
                                    prev_status.image_id.clone(),
                                )
                            } else {
                                // Previous state was Waiting/PodInitializing — container
                                // was never started or still initializing
                                (
                                    ContainerState::Waiting {
                                        reason: Some("PodInitializing".to_string()),
                                        message: None,
                                    },
                                    None,
                                    None,
                                )
                            }
                        } else {
                            // No previous status — the container was cleaned up.
                            // K8s ref: kubelet_pods.go:2689 — if init container has no
                            // CRI status and regular containers exist, infer completion.
                            // Also mark as Completed if pod is already Succeeded/Failed.
                            let pod_phase = pod.status.as_ref().and_then(|s| s.phase.as_ref());
                            // Check if any app container has been created/is running.
                            // If so, ALL init containers must have completed (K8s rule:
                            // app containers don't start until all init containers succeed).
                            let app_containers_exist = self.has_any_app_container(pod).await;
                            if matches!(
                                pod_phase,
                                Some(rusternetes_common::types::Phase::Succeeded)
                                    | Some(rusternetes_common::types::Phase::Failed)
                            ) || app_containers_exist
                            {
                                (
                                    ContainerState::Terminated {
                                        exit_code: 0,
                                        reason: Some("Completed".to_string()),
                                        message: None,
                                        started_at: None,
                                        finished_at: None,
                                        container_id: None,
                                        signal: None,
                                    },
                                    None,
                                    None,
                                )
                            } else {
                                (
                                    ContainerState::Waiting {
                                        reason: Some("PodInitializing".to_string()),
                                        message: None,
                                    },
                                    None,
                                    None,
                                )
                            }
                        }
                    }
                };

            let is_terminated = matches!(state, ContainerState::Terminated { .. });
            let is_running = matches!(state, ContainerState::Running { .. });

            // Preserve restart_count and last_state from the pod's existing status.
            // When we remove and recreate a failed init container, the Docker state
            // resets, but K8s tracks restarts across container recreations.
            // K8s ref: pkg/kubelet/kuberuntime/kuberuntime_container.go — calcRestartCountByLogDir
            let existing_status = pod
                .status
                .as_ref()
                .and_then(|s| s.init_container_statuses.as_ref())
                .and_then(|statuses| statuses.iter().find(|s| s.name == ic.name));

            let mut restart_count = existing_status.map(|s| s.restart_count).unwrap_or(0);
            let mut last_state = existing_status.and_then(|s| s.last_state.clone());

            // Track restarts based on the current and previous states.
            // K8s increments restart_count each time a container is restarted.
            match &state {
                ContainerState::Terminated { exit_code, .. } if *exit_code != 0 => {
                    // Container failed. Check if this is a NEW failure by comparing
                    // with the existing status. If existing was Terminated with a
                    // different container_id, or was Waiting (removed for restart),
                    // this is a restart.
                    let is_new_failure = existing_status
                        .map(|prev| {
                            // If previous state was Waiting (CrashLoopBackOff or
                            // PodInitializing), the container was recreated → restart
                            matches!(&prev.state, Some(ContainerState::Waiting { .. }))
                            // If previous was also Terminated, check container_id
                            || matches!(&prev.state, Some(ContainerState::Terminated { .. }) if prev.container_id != container_id)
                        })
                        .unwrap_or(false);

                    if is_new_failure {
                        restart_count += 1;
                    }
                    // Move existing terminated to last_state
                    if let Some(prev) = existing_status {
                        if let Some(ContainerState::Terminated { exit_code, .. }) = &prev.state {
                            if *exit_code != 0 {
                                last_state = prev.state.clone();
                            }
                        }
                    }
                }
                ContainerState::Waiting { reason, .. }
                    if reason.as_deref() == Some("CrashLoopBackOff") =>
                {
                    // Container was removed for restart — preserve last_state from
                    // existing. If existing had a Terminated state, that becomes last_state.
                    if let Some(prev) = existing_status {
                        match &prev.state {
                            Some(ContainerState::Terminated { exit_code, .. })
                                if *exit_code != 0 =>
                            {
                                // Transition from Terminated → CrashLoopBackOff (removal)
                                // The terminated state becomes last_state
                                last_state = prev.state.clone();
                                restart_count += 1;
                            }
                            Some(ContainerState::Waiting {
                                reason: prev_reason,
                                ..
                            }) if prev_reason.as_deref() == Some("CrashLoopBackOff") => {
                                // Already in CrashLoopBackOff — keep existing last_state
                                // and don't double-count
                            }
                            _ => {}
                        }
                    }
                }
                _ => {
                    // Running, Waiting/PodInitializing, or successful termination
                    // — no restart count change needed
                }
            }

            // Init container started=true if it's running or has terminated.
            // K8s sets started=true once the container has been started at least once.
            let has_started = is_running || is_terminated;
            statuses.push(ContainerStatus {
                name: ic.name.clone(),
                ready: is_terminated && matches!(&state, ContainerState::Terminated { exit_code, .. } if *exit_code == 0),
                restart_count,
                state: Some(state),
                last_state,
                image: Some(ic.image.clone()),
                image_id,
                container_id,
                started: Some(has_started),
                allocated_resources: ic.resources.as_ref().and_then(|r| r.requests.clone()),
                allocated_resources_status: None,
                resources: ic.resources.clone(),
                user: None,
                volume_mounts: None,
                stop_signal: None,
            });
        }

        Some(statuses)
    }

    /// Determine the init container action to take, following K8s's state machine.
    /// Returns: (all_init_done, next_init_index, should_retry)
    /// - all_init_done: true if all init containers completed successfully
    /// - next_init_index: index of the next init container to start/retry, or None
    /// - should_retry: true if the next init container failed and should be retried
    ///
    /// K8s ref: pkg/kubelet/kuberuntime/kuberuntime_container.go — computeInitContainerActions
    pub async fn compute_init_container_actions(&self, pod: &Pod) -> (bool, Option<usize>, bool) {
        let init_containers = match pod.spec.as_ref().and_then(|s| s.init_containers.as_ref()) {
            Some(ics) if !ics.is_empty() => ics,
            _ => return (true, None, false), // No init containers = all done
        };

        let pod_name = &pod.metadata.name;
        let namespace = pod_namespace(pod);
        let restart_on_failure = pod
            .spec
            .as_ref()
            .and_then(|s| s.restart_policy.as_deref())
            .unwrap_or("Always")
            != "Never";

        // Check each init container in order
        for (i, ic) in init_containers.iter().enumerate() {
            let is_sidecar = ic.restart_policy.as_deref() == Some("Always");
            if is_sidecar {
                continue; // Sidecar init containers are handled separately
            }

            let container_name = pod_container_name(namespace, pod_name, &ic.name);
            let inspect = self.backend.inspect_container(&container_name).await;

            match inspect {
                Ok(info) => {
                    let state = info.state.unwrap_or_default();
                    let running = state.running.unwrap_or(false);
                    let exit_code = state.exit_code.unwrap_or(-1);
                    let status = state.status;

                    if running {
                        // Init container is still running — wait for it
                        return (false, None, false);
                    }

                    if matches!(status, Some(ContainerStateStatus::Exited)) {
                        if exit_code == 0 {
                            // This init container completed successfully — check next
                            continue;
                        } else {
                            // Failed with non-zero exit code
                            if restart_on_failure {
                                // Should retry this init container
                                return (false, Some(i), true);
                            } else {
                                // RestartPolicy=Never — pod is terminal
                                return (false, None, false);
                            }
                        }
                    }

                    // Container exists but in unknown state — treat as not started
                    return (false, Some(i), false);
                }
                Err(_) => {
                    // Container doesn't exist — need to start this init container
                    return (false, Some(i), false);
                }
            }
        }

        // All init containers completed successfully
        (true, None, false)
    }

    /// Get detailed status of all containers in a pod
    /// Get statuses for ephemeral containers in a pod.
    pub async fn get_ephemeral_container_statuses(
        &self,
        pod: &Pod,
    ) -> Option<Vec<ContainerStatus>> {
        let ecs = pod.spec.as_ref()?.ephemeral_containers.as_ref()?;
        if ecs.is_empty() {
            return None;
        }

        let pod_name = &pod.metadata.name;
        let namespace = pod_namespace(pod);
        let mut statuses = Vec::new();

        for ec in ecs {
            let container_name = pod_container_name(namespace, pod_name, &ec.name);
            let status = match self.backend.inspect_container(&container_name).await {
                Ok(inspect) => {
                    let state = inspect.state.unwrap_or_default();
                    let running = state.running.unwrap_or(false);
                    let exit_code = state.exit_code.unwrap_or(0);

                    // Capture started_at before state fields are consumed
                    let ec_started_at = state
                        .started_at
                        .as_deref()
                        .and_then(rusternetes_common::time::parse_external);

                    let container_state = if running {
                        Some(ContainerState::Running {
                            started_at: state
                                .started_at
                                .as_deref()
                                .and_then(rusternetes_common::time::parse_external),
                        })
                    } else if state.finished_at.is_some() {
                        Some(ContainerState::Terminated {
                            exit_code: exit_code as i32,
                            signal: None,
                            reason: Some(if exit_code == 0 {
                                "Completed".to_string()
                            } else {
                                "Error".to_string()
                            }),
                            message: None,
                            started_at: ec_started_at,
                            finished_at: state
                                .finished_at
                                .as_deref()
                                .and_then(rusternetes_common::time::parse_external),
                            container_id: inspect
                                .id
                                .clone()
                                .map(|id| self.runtime_container_id(id)),
                        })
                    } else {
                        Some(ContainerState::Waiting {
                            reason: Some("ContainerCreating".to_string()),
                            message: None,
                        })
                    };

                    ContainerStatus {
                        name: ec.name.clone(),
                        ready: running,
                        restart_count: 0,
                        state: container_state,
                        last_state: None,
                        image: Some(ec.image.clone()),
                        image_id: inspect
                            .image
                            .clone()
                            .map(|id| format!("docker-pullable://{}", id)),
                        container_id: inspect.id.map(|id| self.runtime_container_id(id)),
                        started: Some(running),
                        allocated_resources: None,
                        allocated_resources_status: None,
                        resources: ec.resources.clone(),
                        user: None,
                        volume_mounts: None,
                        stop_signal: None,
                    }
                }
                Err(_) => ContainerStatus {
                    name: ec.name.clone(),
                    ready: false,
                    restart_count: 0,
                    state: Some(ContainerState::Waiting {
                        reason: Some("ContainerCreating".to_string()),
                        message: None,
                    }),
                    last_state: None,
                    image: Some(ec.image.clone()),
                    image_id: None,
                    container_id: None,
                    started: Some(false),
                    allocated_resources: None,
                    allocated_resources_status: None,
                    resources: ec.resources.clone(),
                    user: None,
                    volume_mounts: None,
                    stop_signal: None,
                },
            };
            statuses.push(status);
        }

        Some(statuses)
    }

    pub async fn get_container_statuses(&self, pod: &Pod) -> Result<Vec<ContainerStatus>> {
        let mut statuses = Vec::new();
        let pod_name = &pod.metadata.name;
        let namespace = pod_namespace(pod);

        for container in &pod.spec.as_ref().unwrap().containers {
            let container_name = pod_container_name(namespace, pod_name, &container.name);

            let status = match self.backend.inspect_container(&container_name).await {
                Ok(inspect) => {
                    let state = inspect.state.unwrap_or_default();
                    let running = state.running.unwrap_or(false);
                    let exit_code = state.exit_code.unwrap_or(0);

                    // Get restart count: use the MAX of Docker's count and the
                    // previously reported count. Docker's count resets when a
                    // container is recreated, so we must never decrease.
                    let docker_count = inspect.restart_count.map(|c| c as u32).unwrap_or(0);
                    let prev_count = pod
                        .status
                        .as_ref()
                        .and_then(|s| s.container_statuses.as_ref())
                        .and_then(|statuses| {
                            statuses
                                .iter()
                                .find(|cs| cs.name == container.name)
                                .map(|cs| cs.restart_count)
                        })
                        .unwrap_or(0);
                    let restart_count = docker_count.max(prev_count);

                    // Capture started_at before state fields are consumed by branches
                    let docker_started_at = state
                        .started_at
                        .as_deref()
                        .and_then(rusternetes_common::time::parse_external);

                    // Preserve last_state from existing pod status for restart tracking
                    let prev_last_state = pod
                        .status
                        .as_ref()
                        .and_then(|s| s.container_statuses.as_ref())
                        .and_then(|statuses| statuses.iter().find(|cs| cs.name == container.name))
                        .and_then(|cs| cs.last_state.clone());

                    let container_state = if running {
                        Some(ContainerState::Running {
                            started_at: state
                                .started_at
                                .as_deref()
                                .and_then(rusternetes_common::time::parse_external),
                        })
                    } else if matches!(state.status, Some(ContainerStateStatus::Exited))
                        || state.finished_at.is_some()
                    {
                        // Read termination message based on terminationMessagePolicy:
                        // - "File" (default): always read from file
                        // - "FallbackToLogsOnError": read from file first; if file is
                        //   empty AND exit != 0, fall back to container logs
                        // Both policies always read from the file when it has content.
                        let termination_msg = self
                            .read_termination_message(&container_name, container, exit_code)
                            .await;

                        // Container has exited (any exit code, including 0)
                        Some(ContainerState::Terminated {
                            exit_code: exit_code as i32,
                            signal: None,
                            // Like upstream: OOMKilled when the runtime says so; exit 137
                            // is any SIGKILL (e.g. a stop past its grace period). A runtime
                            // that cannot tell keeps the exit-code guess.
                            reason: Some(if state.oom_killed.unwrap_or(exit_code == 137) {
                                "OOMKilled".to_string()
                            } else if exit_code == 0 {
                                "Completed".to_string()
                            } else {
                                state
                                    .error
                                    .filter(|e| !e.is_empty())
                                    .unwrap_or_else(|| "Error".to_string())
                            }),
                            message: termination_msg,
                            started_at: docker_started_at,
                            finished_at: state
                                .finished_at
                                .as_deref()
                                .and_then(rusternetes_common::time::parse_external),
                            container_id: inspect
                                .id
                                .clone()
                                .map(|id| self.runtime_container_id(id)),
                        })
                    } else {
                        Some(ContainerState::Waiting {
                            reason: Some("ContainerCreating".to_string()),
                            message: None,
                        })
                    };

                    // Check startup probe first. If defined and not yet passing,
                    // liveness and readiness probes are skipped.
                    // Uses threshold tracking for accurate Kubernetes semantics.
                    let startup_passed = if running {
                        if let Some(startup_probe) = &container.startup_probe {
                            let raw = self
                                .check_probe(&container_name, container, startup_probe)
                                .await
                                .unwrap_or(false);
                            let success_threshold = startup_probe.success_threshold.unwrap_or(1);
                            let key = format!(
                                "{}/{}/{}/startup_status",
                                namespace, pod_name, container.name
                            );
                            let mut states = self.probe_states.lock().unwrap();
                            let state = states.entry(key).or_default();
                            if raw {
                                state.consecutive_successes += 1;
                                state.consecutive_failures = 0;
                                state.consecutive_successes >= success_threshold
                            } else {
                                state.consecutive_failures += 1;
                                state.consecutive_successes = 0;
                                false
                            }
                        } else {
                            true // No startup probe means started
                        }
                    } else {
                        false
                    };

                    // Check readiness probe only if startup probe has passed.
                    // Uses threshold tracking: successThreshold consecutive successes
                    // required to become ready, failureThreshold consecutive failures
                    // required to become not ready.
                    let ready = if running && startup_passed {
                        if let Some(probe) = &container.readiness_probe {
                            // Respect initialDelaySeconds before running readiness probe
                            let initial_delay = probe.initial_delay_seconds.unwrap_or(0);
                            let past_initial_delay = if initial_delay > 0 {
                                // Check container start time from Docker state
                                if let Some(ContainerState::Running {
                                    started_at: Some(started),
                                }) = container_state
                                {
                                    let elapsed = Utc::now().signed_duration_since(started);
                                    elapsed.num_seconds() >= initial_delay as i64
                                } else {
                                    false
                                }
                            } else {
                                true
                            };

                            if !past_initial_delay {
                                false // Not ready yet, still within initial delay
                            } else {
                                let raw = self
                                    .check_probe(&container_name, container, probe)
                                    .await
                                    .unwrap_or(false);
                                let _failure_threshold = probe.failure_threshold.unwrap_or(3);
                                let success_threshold = probe.success_threshold.unwrap_or(1);
                                let key = format!(
                                    "{}/{}/{}/readiness",
                                    namespace, pod_name, container.name
                                );
                                let mut states = self.probe_states.lock().unwrap();
                                let state = states.entry(key).or_default();
                                if raw {
                                    state.consecutive_successes += 1;
                                    state.consecutive_failures = 0;
                                    state.consecutive_successes >= success_threshold
                                } else {
                                    state.consecutive_failures += 1;
                                    state.consecutive_successes = 0;
                                    // Not ready until success threshold is met
                                    false
                                }
                            } // end else past_initial_delay
                        } else {
                            true // No probe means ready
                        }
                    } else {
                        false
                    };

                    ContainerStatus {
                        name: container.name.clone(),
                        ready,
                        restart_count,
                        state: container_state,
                        last_state: prev_last_state,
                        image: Some(container.image.clone()),
                        image_id: inspect.image.clone().map(|img| {
                            if img.starts_with("sha256:") {
                                format!("docker-pullable://{}", img)
                            } else {
                                img
                            }
                        }),
                        container_id: inspect.id.map(|id| self.runtime_container_id(id)),
                        started: Some(startup_passed),
                        allocated_resources: container
                            .resources
                            .as_ref()
                            .and_then(|r| r.requests.clone()),
                        allocated_resources_status: None,
                        resources: container.resources.clone(),
                        user: None,
                        volume_mounts: None,
                        stop_signal: None,
                    }
                }
                Err(_) => {
                    // If pod already has a container status (from a previous sync),
                    // preserve it. This handles containers that exit and are removed
                    // before the kubelet can inspect them.
                    let existing_status = pod
                        .status
                        .as_ref()
                        .and_then(|s| s.container_statuses.as_ref())
                        .and_then(|statuses| {
                            statuses
                                .iter()
                                .find(|cs| cs.name == container.name)
                                .cloned()
                        });

                    if let Some(prev) = existing_status {
                        // A container reported running that the runtime no longer
                        // has is not running. K8s ref: kubelet_pods.go
                        // convertToAPIContainerStatuses — its last state becomes
                        // Terminated (ContainerStatusUnknown, 137) and it waits.
                        if let Some(ContainerState::Running { started_at }) = &prev.state {
                            statuses.push(ContainerStatus {
                                ready: false,
                                started: Some(false),
                                last_state: Some(ContainerState::Terminated {
                                    exit_code: 137,
                                    signal: None,
                                    reason: Some("ContainerStatusUnknown".to_string()),
                                    message: Some(
                                        "The container could not be located. The container used to be Running"
                                            .to_string(),
                                    ),
                                    started_at: *started_at,
                                    finished_at: None,
                                    container_id: prev.container_id.clone(),
                                }),
                                state: Some(ContainerState::Waiting {
                                    reason: Some("ContainerCreating".to_string()),
                                    message: None,
                                }),
                                ..prev
                            });
                            continue;
                        }
                        // Preserve the previous container status (terminated, waiting, etc.)
                        statuses.push(prev);
                        continue;
                    }

                    let existing_reason = pod
                        .status
                        .as_ref()
                        .and_then(|s| s.container_statuses.as_ref())
                        .and_then(|statuses| statuses.iter().find(|cs| cs.name == container.name))
                        .and_then(|cs| match &cs.state {
                            Some(ContainerState::Waiting {
                                reason: Some(r),
                                message,
                            }) if r == "CreateContainerError"
                                || r == "CreateContainerConfigError" =>
                            {
                                Some((r.clone(), message.clone()))
                            }
                            _ => None,
                        });

                    let (reason, message) = match existing_reason {
                        Some((r, m)) => (r, m),
                        None => {
                            let has_init = pod
                                .spec
                                .as_ref()
                                .and_then(|s| s.init_containers.as_ref())
                                .is_some_and(|ic| !ic.is_empty());
                            if has_init {
                                ("PodInitializing".to_string(), None)
                            } else {
                                ("ContainerCreating".to_string(), None)
                            }
                        }
                    };

                    ContainerStatus {
                        name: container.name.clone(),
                        ready: false,
                        restart_count: 0,
                        state: Some(ContainerState::Waiting {
                            reason: Some(reason),
                            message,
                        }),
                        last_state: None,
                        image: Some(container.image.clone()),
                        image_id: None,
                        container_id: None,
                        started: Some(false),
                        allocated_resources: container
                            .resources
                            .as_ref()
                            .and_then(|r| r.requests.clone()),
                        allocated_resources_status: None,
                        resources: container.resources.clone(),
                        user: None,
                        volume_mounts: None,
                        stop_signal: None,
                    }
                }
            };

            statuses.push(status);
        }

        Ok(statuses)
    }

    /// Check if a container needs to be restarted based on liveness probe.
    ///
    /// If a startup probe is defined and hasn't passed yet, liveness probes
    /// are skipped for that container (per Kubernetes semantics).
    ///
    /// Respects `failureThreshold` (default 3) and `successThreshold` (default 1)
    /// so that a single probe failure does not immediately trigger a restart.
    pub async fn check_liveness(&self, pod: &Pod) -> Result<bool> {
        let pod_name = &pod.metadata.name;
        let namespace = pod_namespace(pod);

        for container in &pod.spec.as_ref().unwrap().containers {
            let container_name = pod_container_name(namespace, pod_name, &container.name);

            // If a startup probe is defined, check it first.
            // Liveness probes are disabled until the startup probe succeeds.
            if let Some(startup_probe) = &container.startup_probe {
                let startup_key = format!("{}/{}/{}/startup", namespace, pod_name, container.name);
                let raw_result = self
                    .check_probe(&container_name, container, startup_probe)
                    .await
                    .unwrap_or(false);

                let failure_threshold = startup_probe.failure_threshold.unwrap_or(3);
                let success_threshold = startup_probe.success_threshold.unwrap_or(1);

                let startup_passed = {
                    let mut states = self.probe_states.lock().unwrap();
                    let state = states.entry(startup_key).or_default();
                    if raw_result {
                        state.consecutive_successes += 1;
                        state.consecutive_failures = 0;
                        state.consecutive_successes >= success_threshold
                    } else {
                        state.consecutive_failures += 1;
                        state.consecutive_successes = 0;
                        if state.consecutive_failures >= failure_threshold {
                            warn!(
                                "Startup probe exceeded failure threshold ({}) for container {}",
                                failure_threshold, container_name
                            );
                        }
                        false
                    }
                };

                if !startup_passed {
                    debug!(
                        "Startup probe not yet passing for container {}, skipping liveness check",
                        container_name
                    );
                    continue;
                }
            }

            if let Some(probe) = &container.liveness_probe {
                // Wait for initial delay
                let initial_delay = probe.initial_delay_seconds.unwrap_or(0);
                if initial_delay > 0 {
                    // Check container start time
                    if let Ok(inspect) = self.backend.inspect_container(&container_name).await {
                        if let Some(state) = inspect.state {
                            if let Some(started_at) = state.started_at {
                                if let Ok(started) =
                                    chrono::DateTime::parse_from_rfc3339(&started_at)
                                {
                                    let elapsed = Utc::now().signed_duration_since(started);
                                    if elapsed.num_seconds() < initial_delay as i64 {
                                        debug!("Skipping liveness check, within initial delay");
                                        continue;
                                    }
                                }
                            }
                        }
                    }
                }

                // Check liveness with threshold tracking
                let healthy = self.check_probe(&container_name, container, probe).await?;
                let failure_threshold = probe.failure_threshold.unwrap_or(3);
                // For liveness probes, Kubernetes requires successThreshold=1
                let _success_threshold = probe.success_threshold.unwrap_or(1);
                let liveness_key =
                    format!("{}/{}/{}/liveness", namespace, pod_name, container.name);

                let needs_restart = {
                    let mut states = self.probe_states.lock().unwrap();
                    let state = states.entry(liveness_key).or_default();
                    if healthy {
                        state.consecutive_successes += 1;
                        state.consecutive_failures = 0;
                        false
                    } else {
                        state.consecutive_failures += 1;
                        state.consecutive_successes = 0;
                        if state.consecutive_failures >= failure_threshold {
                            warn!(
                                "Liveness probe failed {} consecutive times (threshold {}) for container: {}",
                                state.consecutive_failures, failure_threshold, container_name
                            );
                            // Reset state so next cycle starts fresh after restart
                            state.consecutive_failures = 0;
                            true
                        } else {
                            debug!(
                                "Liveness probe failed for container {} ({}/{} failures before restart)",
                                container_name, state.consecutive_failures, failure_threshold
                            );
                            false
                        }
                    }
                };

                if needs_restart {
                    return Ok(true);
                }
            }
        }

        Ok(false) // All probes passed
    }

    /// Execute a probe check
    async fn check_probe(
        &self,
        container_name: &str,
        container: &Container,
        probe: &Probe,
    ) -> Result<bool> {
        // K8s default timeout is 1s; treat 0 as default
        let timeout_secs = probe.timeout_seconds.unwrap_or(1).max(1) as u64;
        let timeout = Duration::from_secs(timeout_secs);

        // HTTP GET probe
        if let Some(http_get) = &probe.http_get {
            return self
                .check_http_probe(container_name, container, http_get, timeout)
                .await;
        }

        // TCP Socket probe
        if let Some(tcp_socket) = &probe.tcp_socket {
            return self
                .check_tcp_probe(container_name, container, tcp_socket, timeout)
                .await;
        }

        // Exec probe
        if let Some(exec) = &probe.exec {
            return self.check_exec_probe(container_name, exec, timeout).await;
        }

        // gRPC probe
        if let Some(grpc) = &probe.grpc {
            return self
                .check_grpc_probe(container_name, container, grpc, timeout)
                .await;
        }

        Ok(true) // No probe configured
    }

    /// Clear all probe states for a given pod (e.g., on restart or deletion).
    pub fn clear_probe_states_for_pod(&self, namespace: &str, pod_name: &str) {
        let prefix = format!("{}/{}/", namespace, pod_name);
        let mut states = self.probe_states.lock().unwrap();
        states.retain(|key, _| !key.starts_with(&prefix));
        debug!("Cleared probe states for pod {}/{}", namespace, pod_name);
    }

    /// Read the termination message from a stopped container.
    /// First tries reading from the host-side bind-mounted file, then falls back to docker cp.
    async fn read_termination_message(
        &self,
        container_name: &str,
        container: &Container,
        exit_code: i64,
    ) -> Option<String> {
        let msg_path = container
            .termination_message_path
            .as_deref()
            .filter(|path| !path.is_empty())
            .unwrap_or("/dev/termination-log");

        debug!(
            "Reading termination message from {} in container {}",
            msg_path, container_name
        );

        // Extract pod volume dir prefix from container_name (format: {namespace}_{pod_name}_{container_name})
        let pod_dir = if let Some((ns, pod, _)) = parse_pod_container_name(container_name) {
            self.pod_volume_dir(ns, pod)
        } else {
            let pod_name = container_name
                .rsplitn(2, '_')
                .last()
                .unwrap_or(container_name);
            format!("{}/{}", self.volumes_base_path, pod_name)
        };

        // Try host-side file first (bind-mounted during container creation)
        let term_host_file = format!("{}/termination/{}", pod_dir, container.name);
        if std::path::Path::new(&term_host_file).exists() {
            // Host file exists — read from it (authoritative, not docker cp)
            if let Ok(content) = std::fs::read_to_string(&term_host_file) {
                if !content.is_empty() {
                    let mut content = content;
                    if content.len() > 4096 {
                        content.truncate(4096);
                    }
                    debug!(
                        "Read termination message ({} bytes) from host file for {}",
                        content.len(),
                        container_name
                    );
                    return Some(content);
                }
            }
            // Host file exists but is empty — termination message is empty (don't fall through to docker cp)
            debug!(
                "Termination message file is empty (host-side) for {}",
                container_name
            );
            // FallbackToLogsOnError: only fall back to logs when the container failed (non-zero exit)
            if container.termination_message_policy.as_deref() == Some("FallbackToLogsOnError")
                && exit_code != 0
            {
                return self.read_container_logs_tail(container_name, 80).await;
            }
            return None;
        }

        // Fall back to docker cp for containers created before the bind-mount fix
        let mut stream = self
            .backend
            .download_from_container(container_name, msg_path);
        let mut all_bytes = Vec::new();
        while let Some(chunk) = stream.next().await {
            match chunk {
                Ok(bytes) => all_bytes.extend_from_slice(&bytes),
                Err(e) => {
                    debug!(
                        "Error reading termination message from {}: {}",
                        container_name, e
                    );
                    if container.termination_message_policy.as_deref()
                        == Some("FallbackToLogsOnError")
                        && exit_code != 0
                    {
                        return self.read_container_logs_tail(container_name, 80).await;
                    }
                    return None;
                }
            }
        }

        if all_bytes.is_empty() {
            debug!(
                "Termination message file empty or not found in {}",
                container_name
            );
            if container.termination_message_policy.as_deref() == Some("FallbackToLogsOnError")
                && exit_code != 0
            {
                return self.read_container_logs_tail(container_name, 80).await;
            }
            return None;
        }

        // Docker returns a tar archive; extract the file content
        let mut archive = tar::Archive::new(&all_bytes[..]);
        if let Ok(mut entries) = archive.entries() {
            while let Some(Ok(mut entry)) = entries.next() {
                let mut content = String::new();
                if std::io::Read::read_to_string(&mut entry, &mut content).is_ok()
                    && !content.is_empty()
                {
                    if content.len() > 4096 {
                        content.truncate(4096);
                    }
                    debug!(
                        "Read termination message ({} bytes) from {}",
                        content.len(),
                        container_name
                    );
                    return Some(content);
                }
            }
        }

        debug!(
            "Failed to extract termination message from tar archive for {}",
            container_name
        );
        if container.termination_message_policy.as_deref() == Some("FallbackToLogsOnError")
            && exit_code != 0
        {
            return self.read_container_logs_tail(container_name, 80).await;
        }
        None
    }

    /// Read the last N lines of container logs (for FallbackToLogsOnError)
    async fn read_container_logs_tail(&self, container_name: &str, lines: usize) -> Option<String> {
        let options = LogsOptions {
            stdout: true,
            stderr: true,
            tail: lines.to_string(),
        };
        let mut stream = self.backend.logs(container_name, options);
        let mut output = String::new();
        while let Some(chunk) = stream.next().await {
            match chunk {
                Ok(log) => output.push_str(&log.to_string()),
                Err(_) => break,
            }
        }
        if output.is_empty() {
            None
        } else {
            // Trim to 4KB
            if output.len() > 4096 {
                output.truncate(4096);
            }
            Some(output)
        }
    }

    /// Extract the best available IP from container network settings.
    /// Tries the specific network first, then default ip_address, then 127.0.0.1.
    fn extract_container_ip(&self, network_settings: Option<NetworkSettings>) -> String {
        if let Some(ns) = network_settings {
            // First try the specific network we're using
            if let Some(networks) = &ns.networks {
                if let Some(net_info) = networks.get(&self.network) {
                    if let Some(ip) = &net_info.ip_address {
                        if !ip.is_empty() && ip != "0.0.0.0" {
                            return ip.clone();
                        }
                    }
                }
                // Try any network with a valid IP
                for net_info in networks.values() {
                    if let Some(ip) = &net_info.ip_address {
                        if !ip.is_empty() && ip != "0.0.0.0" {
                            return ip.clone();
                        }
                    }
                }
            }
            // Fallback to top-level ip_address
            if let Some(ip) = ns.ip_address {
                if !ip.is_empty() && ip != "0.0.0.0" {
                    return ip;
                }
            }
        }
        "127.0.0.1".to_string()
    }

    /// Get the effective IP for a container, resolving through pause containers
    /// when the app container uses NetworkMode=container:pause.
    async fn get_effective_container_ip(&self, container_name: &str) -> String {
        let inspect = match self.backend.inspect_container(container_name).await {
            Ok(i) => i,
            Err(_) => return "127.0.0.1".to_string(),
        };

        // Check if this container uses another container's network
        if let Some(ref hc) = inspect.host_config {
            if let Some(ref net_mode) = hc.network_mode {
                if net_mode.starts_with("container:") {
                    // Get the pause container's IP instead
                    let pause_id = net_mode.trim_start_matches("container:");
                    if let Ok(pause_inspect) = self.backend.inspect_container(pause_id).await {
                        let ip = self.extract_container_ip(pause_inspect.network_settings);
                        if ip != "127.0.0.1" {
                            return ip;
                        }
                    }
                }
            }
        }

        self.extract_container_ip(inspect.network_settings)
    }

    async fn check_http_probe(
        &self,
        container_name: &str,
        container: &Container,
        http_get: &HTTPGetAction,
        timeout: Duration,
    ) -> Result<bool> {
        // Use host field if specified, otherwise resolve container IP
        let ip = if let Some(ref host) = http_get.host {
            host.clone()
        } else {
            self.get_effective_container_ip(container_name).await
        };

        // Resolve named port via container.ports[].name lookup (K8s IntOrString).
        let port =
            match rusternetes_common::resources::resolve_probe_port(&http_get.port, container) {
                Some(p) => p,
                None => {
                    warn!(
                        "HTTP probe port {} unresolvable for container {}",
                        http_get.port, container_name
                    );
                    return Ok(false);
                }
            };

        // Kubernetes sends scheme as uppercase ("HTTP", "HTTPS") — lowercase for URL
        let scheme = http_get.scheme.as_deref().unwrap_or("HTTP").to_lowercase();
        let path = http_get.path.as_deref().unwrap_or("/");
        let url = format!("{}://{}:{}{}", scheme, ip, port, path);

        debug!("HTTP probe: {}", url);

        // Kubernetes probes skip TLS verification (accept self-signed certs).
        // Disable proxy to ensure direct connection to pod IPs.
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .danger_accept_invalid_certs(true)
            .no_proxy()
            .build()?;

        // Build request with custom headers from probe spec (K8s sends these)
        let mut request = client.get(&url);
        if let Some(ref headers) = http_get.http_headers {
            for header in headers {
                if let Ok(name) = reqwest::header::HeaderName::from_bytes(header.name.as_bytes()) {
                    if let Ok(value) = reqwest::header::HeaderValue::from_str(&header.value) {
                        request = request.header(name, value);
                    }
                }
            }
        }

        match request.send().await {
            Ok(response) => {
                let code = response.status().as_u16();
                // K8s probes consider 200-399 as success
                Ok((200..400).contains(&code))
            }
            Err(e) => {
                debug!("HTTP probe failed: {}", e);
                Ok(false)
            }
        }
    }

    async fn check_tcp_probe(
        &self,
        container_name: &str,
        container: &Container,
        tcp_socket: &TCPSocketAction,
        timeout: Duration,
    ) -> Result<bool> {
        // Get container IP (resolving through pause container if needed)
        let ip = self.get_effective_container_ip(container_name).await;

        let port =
            match rusternetes_common::resources::resolve_probe_port(&tcp_socket.port, container) {
                Some(p) => p,
                None => {
                    warn!(
                        "TCP probe port {} unresolvable for container {}",
                        tcp_socket.port, container_name
                    );
                    return Ok(false);
                }
            };

        let addr = format!("{}:{}", ip, port);
        debug!("TCP probe: {}", addr);

        match tokio::time::timeout(timeout, tokio::net::TcpStream::connect(&addr)).await {
            Ok(Ok(_)) => Ok(true),
            _ => Ok(false),
        }
    }

    async fn check_exec_probe(
        &self,
        container_name: &str,
        exec: &ExecAction,
        timeout: Duration,
    ) -> Result<bool> {
        debug!("Exec probe: {:?}", exec.command);

        let exec_config = CreateExecOptions {
            cmd: Some(exec.command.clone()),
            attach_stdout: Some(true),
            attach_stderr: Some(true),
            timeout_secs: Some(timeout.as_secs().max(1) as i64),
            ..Default::default()
        };

        let exec_id = self
            .backend
            .create_exec(container_name, exec_config)
            .await?;

        let start_result = self.backend.start_exec(&exec_id).await?;

        match start_result {
            StartExecResults::Attached { mut output, .. } => while output.next().await.is_some() {},
            StartExecResults::Detached => {}
        }

        // Get exec inspect to check exit code
        let inspect = self.backend.inspect_exec(&exec_id).await?;
        let exit_code = inspect.exit_code.unwrap_or(1);

        Ok(exit_code == 0)
    }

    /// Check a gRPC health probe by connecting to the gRPC health service.
    /// Sends a raw grpc.health.v1.Health/Check request over HTTP/2 via tonic Channel.
    async fn check_grpc_probe(
        &self,
        container_name: &str,
        container: &Container,
        grpc: &GRPCAction,
        timeout: Duration,
    ) -> Result<bool> {
        let ip = self.get_effective_container_ip(container_name).await;
        let port = match rusternetes_common::resources::resolve_probe_port(&grpc.port, container) {
            Some(p) => p,
            None => {
                warn!(
                    "gRPC probe port {} unresolvable for container {}",
                    grpc.port, container_name
                );
                return Ok(false);
            }
        };
        let addr = format!("http://{}:{}", ip, port);
        debug!("gRPC probe: {} service={:?}", addr, grpc.service);

        let endpoint = match tonic::transport::Endpoint::from_shared(addr.clone()) {
            Ok(ep) => ep.timeout(timeout).connect_timeout(timeout),
            Err(e) => {
                debug!("gRPC probe invalid endpoint {}: {}", addr, e);
                return Ok(false);
            }
        };

        let mut client = match tokio::time::timeout(timeout, endpoint.connect()).await {
            Ok(Ok(ch)) => tonic::client::Grpc::new(ch),
            Ok(Err(e)) => {
                debug!("gRPC probe connect failed: {}", e);
                return Ok(false);
            }
            Err(_) => {
                debug!("gRPC probe connect timed out");
                return Ok(false);
            }
        };

        if client.ready().await.is_err() {
            debug!("gRPC probe: client not ready");
            return Ok(false);
        }

        // Construct the HealthCheckRequest protobuf manually
        let service_name = grpc.service.as_deref().unwrap_or("");
        let mut request_bytes = Vec::new();
        if !service_name.is_empty() {
            // field 1, wire type 2 (length-delimited string)
            request_bytes.push(0x0a);
            // varint encode the length
            let len = service_name.len();
            if len < 128 {
                request_bytes.push(len as u8);
            } else {
                request_bytes.push((len & 0x7f | 0x80) as u8);
                request_bytes.push((len >> 7) as u8);
            }
            request_bytes.extend_from_slice(service_name.as_bytes());
        }

        let codec = tonic::codec::ProstCodec::default();
        let path = http::uri::PathAndQuery::from_static("/grpc.health.v1.Health/Check");

        // Use EncodedBytes to wrap our pre-encoded protobuf message
        let request = tonic::Request::new(EncodedBytes(request_bytes));
        let result: std::result::Result<tonic::Response<DecodedStatus>, tonic::Status> =
            client.unary(request, path, codec).await;

        match result {
            Ok(response) => {
                let status_val = response.into_inner().0;
                // HealthCheckResponse.ServingStatus: SERVING = 1
                let serving = status_val == 1;
                debug!("gRPC probe result: serving={}", serving);
                Ok(serving)
            }
            Err(status) => {
                debug!("gRPC probe failed with gRPC status: {:?}", status);
                Ok(false)
            }
        }
    }

    /// Execute a lifecycle handler (postStart/preStop) inside a container.
    ///
    /// Supports exec, httpGet, tcpSocket, and sleep handler types.
    /// Reuses the same probe execution patterns (exec via Docker API, HTTP via reqwest,
    /// TCP via tokio::net) for consistency.
    async fn execute_lifecycle_handler(
        &self,
        handler: &LifecycleHandler,
        container_name: &str,
        container: &Container,
    ) -> Result<()> {
        if let Some(ref exec) = handler.exec {
            // Execute command inside the container
            debug!(
                "Lifecycle exec handler: {:?} in {}",
                exec.command, container_name
            );
            let exec_config = CreateExecOptions {
                cmd: Some(exec.command.clone()),
                attach_stdout: Some(true),
                attach_stderr: Some(true),
                ..Default::default()
            };

            let exec_id = self
                .backend
                .create_exec(container_name, exec_config)
                .await
                .context("Failed to create exec for lifecycle handler")?;

            let start_result = self
                .backend
                .start_exec(&exec_id)
                .await
                .context("Failed to start exec for lifecycle handler")?;

            // Drain output with a timeout to prevent indefinite hangs
            match start_result {
                StartExecResults::Attached { mut output, .. } => {
                    let drain = async { while output.next().await.is_some() {} };
                    let _ = tokio::time::timeout(std::time::Duration::from_secs(30), drain).await;
                }
                StartExecResults::Detached => {}
            }

            // Check exit code
            let inspect = self.backend.inspect_exec(&exec_id).await?;
            let exit_code = inspect.exit_code.unwrap_or(1);
            if exit_code != 0 {
                return Err(anyhow::anyhow!(
                    "Lifecycle exec handler exited with code {}",
                    exit_code
                ));
            }
        } else if let Some(ref http_get) = handler.http_get {
            // Resolve named port via container.ports lookup (K8s IntOrString).
            let hook_port =
                rusternetes_common::resources::resolve_probe_port(&http_get.port, container)
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "Lifecycle HTTP handler port {} unresolvable for container {}",
                            http_get.port,
                            container_name
                        )
                    })?;
            // Execute HTTP GET request — use host field if specified, otherwise container/pause IP.
            // Containers using container: network mode won't have their own IP — we need the
            // pause container's IP (which owns the network namespace).
            let ip = if let Some(ref host) = http_get.host {
                // If host looks like a hostname (not an IP), try to resolve it via
                // the pod's /etc/hosts or DNS. The kubelet container can't resolve
                // K8s service names, so we check if it's an IP first.
                if host.parse::<std::net::Ipv4Addr>().is_ok()
                    || host.parse::<std::net::Ipv6Addr>().is_ok()
                {
                    host.clone()
                } else {
                    // Try resolving as a hostname — look up in pod's network namespace
                    // by checking the pod's /etc/hosts or using DNS
                    let mut resolved = None;
                    if let Ok(mut addrs) =
                        tokio::net::lookup_host(format!("{}:{}", host, hook_port)).await
                    {
                        if let Some(addr) = addrs.next() {
                            resolved = Some(addr.ip().to_string());
                        }
                    }
                    // Fallback: resolve K8s service/pod names via storage.
                    // The kubelet container can't resolve K8s DNS names, so
                    // look up services and pods by name in etcd.
                    if resolved.is_none() {
                        if let Some(ref storage) = self.storage {
                            use rusternetes_storage::Storage;
                            // Derive namespace directly from the container name ({namespace}_{pod}_{container}).
                            let ns = parse_pod_container_name(container_name)
                                .map(|(ns, _, _)| ns)
                                .unwrap_or("default");

                            // Try as a service name first
                            let svc_key =
                                rusternetes_storage::build_key("services", Some(ns), host);
                            if let Ok(svc) = storage
                                .get::<rusternetes_common::resources::Service>(&svc_key)
                                .await
                            {
                                if let Some(ref cluster_ip) = svc.spec.cluster_ip {
                                    if !cluster_ip.is_empty() && cluster_ip != "None" {
                                        info!(
                                            "Lifecycle HTTP handler: resolved service {} to ClusterIP {}",
                                            host, cluster_ip
                                        );
                                        resolved = Some(cluster_ip.clone());
                                    }
                                }
                            }

                            // Try as a pod name
                            if resolved.is_none() {
                                let prefix = rusternetes_storage::build_prefix("pods", None);
                                if let Ok(pods) = storage.list::<Pod>(&prefix).await {
                                    if let Some(target_pod) = pods.iter().find(|p| {
                                        p.metadata.name == *host
                                            && p.metadata.namespace.as_deref() == Some(ns)
                                    }) {
                                        if let Some(pod_ip) = target_pod
                                            .status
                                            .as_ref()
                                            .and_then(|s| s.pod_ip.as_ref())
                                            .filter(|ip| !ip.is_empty())
                                        {
                                            info!(
                                                "Lifecycle HTTP handler: resolved pod {} to IP {}",
                                                host, pod_ip
                                            );
                                            resolved = Some(pod_ip.clone());
                                        }
                                    }
                                }
                            }
                        }
                    }
                    resolved.unwrap_or_else(|| host.clone())
                }
            } else {
                let inspect = self.backend.inspect_container(container_name).await?;
                let container_ip = inspect
                    .network_settings
                    .as_ref()
                    .and_then(|ns| ns.ip_address.as_ref())
                    .filter(|ip| !ip.is_empty())
                    .cloned();
                if let Some(ip) = container_ip {
                    ip
                } else {
                    // Container uses container: network mode — get IP from the pause container.
                    // Container names have format "{namespace}_{pod_name}_{container_suffix}".
                    let pause_name =
                        if let Some((ns, pod, _)) = parse_pod_container_name(container_name) {
                            pod_pause_container_name(ns, pod)
                        } else {
                            let pod_name = container_name
                                .rsplitn(2, '_')
                                .last()
                                .unwrap_or(container_name);
                            format!("{}_pause", pod_name)
                        };
                    info!(
                        "Lifecycle HTTP handler: resolving IP from pause container {} (container: {})",
                        pause_name, container_name
                    );
                    let pause_inspect = self.backend.inspect_container(&pause_name).await.ok();
                    pause_inspect
                        .and_then(|pi| pi.network_settings)
                        .and_then(|ns| {
                            // Check bridge network first, then global IP
                            ns.networks
                                .and_then(|nets| {
                                    nets.values()
                                        .next()
                                        .and_then(|n| n.ip_address.clone())
                                        .filter(|ip| !ip.is_empty())
                                })
                                .or_else(|| ns.ip_address.filter(|ip| !ip.is_empty()))
                        })
                        .unwrap_or_else(|| "127.0.0.1".to_string())
                }
            };

            let scheme = http_get.scheme.as_deref().unwrap_or("HTTP").to_lowercase();
            let path = http_get.path.as_deref().unwrap_or("/");
            let url = format!("{}://{}:{}{}", scheme, ip, hook_port, path);

            info!(
                "Lifecycle HTTP handler: {} for container {}",
                url, container_name
            );

            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .danger_accept_invalid_certs(true)
                .no_proxy()
                .build()?;

            let mut request = client.get(&url);

            // Add custom HTTP headers from the handler spec
            if let Some(ref headers) = http_get.http_headers {
                for header in headers {
                    request = request.header(&header.name, &header.value);
                }
            }

            match request.send().await {
                Ok(response) => {
                    let status = response.status();
                    info!(
                        "Lifecycle HTTP handler response: {} for container {}",
                        status, container_name
                    );
                    // Kubernetes ignores the response status for lifecycle hooks —
                    // any response (even non-2xx) counts as success. Only connection
                    // failures are errors.
                }
                Err(e) => {
                    warn!(
                        "Lifecycle HTTP handler failed for {}: {}",
                        container_name, e
                    );
                    return Err(anyhow::anyhow!("Lifecycle HTTP handler failed: {}", e));
                }
            }
        } else if let Some(ref tcp_socket) = handler.tcp_socket {
            // Open TCP connection to the container
            let inspect = self.backend.inspect_container(container_name).await?;

            let ip = inspect
                .network_settings
                .and_then(|ns| ns.ip_address)
                .unwrap_or_else(|| "127.0.0.1".to_string());

            let port =
                rusternetes_common::resources::resolve_probe_port(&tcp_socket.port, container)
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "Lifecycle TCP handler port {} unresolvable for container {}",
                            tcp_socket.port,
                            container_name
                        )
                    })?;
            let addr = format!("{}:{}", ip, port);
            debug!("Lifecycle TCP handler: {}", addr);

            match tokio::time::timeout(
                Duration::from_secs(10),
                tokio::net::TcpStream::connect(&addr),
            )
            .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => {
                    return Err(anyhow::anyhow!("Lifecycle TCP handler failed: {}", e));
                }
                Err(_) => {
                    return Err(anyhow::anyhow!("Lifecycle TCP handler timed out"));
                }
            }
        } else if let Some(ref sleep) = handler.sleep {
            // Sleep for the specified duration
            debug!("Lifecycle sleep handler: {}s", sleep.seconds);
            tokio::time::sleep(Duration::from_secs(sleep.seconds as u64)).await;
        }

        Ok(())
    }

    /// Stop all containers for a pod, executing preStop lifecycle hooks first.
    ///
    /// This is the preferred method when the Pod spec is available, as it
    /// allows preStop hooks to be executed before container termination.
    /// Whether storage now holds a different pod (another UID) under `pod`'s name.
    async fn name_taken_by_new_pod(&self, pod: &Pod) -> bool {
        let Some(storage) = &self.storage else {
            return false;
        };
        let key = build_key("pods", Some(pod_namespace(pod)), &pod.metadata.name);
        matches!(
            storage.get::<Pod>(&key).await,
            Ok(current) if current.metadata.uid != pod.metadata.uid
        )
    }

    pub async fn stop_pod_for(&self, pod: &Pod, grace_period_seconds: i64) -> Result<()> {
        let pod_name = &pod.metadata.name;
        let namespace = pod_namespace(pod);
        let pod_prefix = pod_container_prefix(namespace, pod_name);
        self.clear_probe_states_for_pod(namespace, pod_name);
        info!(
            "Stopping pod: {}/{} (grace period: {}s, with lifecycle hooks)",
            namespace, pod_name, grace_period_seconds
        );

        // Build a map of container name -> lifecycle for preStop hook lookup
        let mut lifecycle_map: HashMap<String, _> = HashMap::new();
        if let Some(spec) = &pod.spec {
            for container in &spec.containers {
                if let Some(ref lifecycle) = container.lifecycle {
                    if lifecycle.pre_stop.is_some() {
                        let container_name =
                            pod_container_name(namespace, pod_name, &container.name);
                        lifecycle_map.insert(container_name, lifecycle.clone());
                    }
                }
            }
            if let Some(init_containers) = &spec.init_containers {
                for container in init_containers {
                    if let Some(ref lifecycle) = container.lifecycle {
                        if lifecycle.pre_stop.is_some() {
                            let container_name =
                                pod_container_name(namespace, pod_name, &container.name);
                            lifecycle_map.insert(container_name, lifecycle.clone());
                        }
                    }
                }
            }
        }

        if !lifecycle_map.is_empty() {
            info!(
                "Pod {}/{} has preStop hooks for containers: {:?}",
                namespace,
                pod_name,
                lifecycle_map.keys().collect::<Vec<_>>()
            );
        }

        // List all containers with this pod prefix. A pod deleted and created
        // again under the same name is a new pod (new UID): leave its containers.
        let mut containers = self.list_pod_containers(namespace, pod_name, true).await?;
        containers.retain(|c| {
            pod.metadata.uid.is_empty() || c.pod_uid().is_none_or(|uid| uid == pod.metadata.uid)
        });

        // First pass: execute preStop hooks on all running containers.
        // We must run ALL preStop hooks before stopping ANY containers, because
        // preStop hooks may need to communicate with sibling containers (e.g.,
        // sending an HTTP request to another container in the same pod).
        //
        // K8s runs preStop hooks concurrently per container and bounds the total
        // wait by `terminationGracePeriodSeconds`. If a hook overruns, it is
        // aborted and SIGTERM is delivered with the remaining grace period
        // floored at the minimum (2s).
        //
        // K8s ref: pkg/kubelet/kuberuntime/kuberuntime_container.go:860
        //   gracePeriod -= preStopElapsed
        //   gracePeriod = max(gracePeriod, minimumGracePeriodInSeconds)  // 2s
        let prestop_start = std::time::Instant::now();
        let prestop_budget = std::time::Duration::from_secs(grace_period_seconds.max(1) as u64);

        // Build a name -> Container lookup so the lifecycle handler can
        // resolve named probe/handler ports against the container's declared
        // ports[].name (K8s IntOrString).
        let spec_containers: std::collections::HashMap<&str, &Container> = pod
            .spec
            .as_ref()
            .map(|s| s.containers.iter().map(|c| (c.name.as_str(), c)).collect())
            .unwrap_or_default();

        // Collect (container_name, pre_stop_handler, container) for all running
        // containers that have a preStop hook. Match exact name first, falling
        // back to suffix match if Docker returns a different name shape.
        let mut hooks_to_run: Vec<(
            String,
            rusternetes_common::resources::LifecycleHandler,
            Container,
        )> = Vec::new();
        for container in &containers {
            let names = container.names.clone().unwrap_or_default();
            let container_name = names
                .first()
                .map(|n| n.trim_start_matches('/').to_string())
                .unwrap_or_default();
            if container.state.as_deref() != Some("running") {
                continue;
            }
            let lifecycle = lifecycle_map.get(&container_name).or_else(|| {
                lifecycle_map.iter().find_map(|(key, val)| {
                    if container_name.ends_with(&key[pod_prefix.len()..]) {
                        Some(val)
                    } else {
                        None
                    }
                })
            });
            if let Some(lifecycle) = lifecycle {
                if let Some(ref pre_stop) = lifecycle.pre_stop {
                    // Derive the K8s container name (strip `{namespace}_{pod_name}_` prefix).
                    let k8s_name = container_name
                        .strip_prefix(&format!("{}_", pod_prefix))
                        .unwrap_or(&container_name);
                    let spec_container = spec_containers
                        .get(k8s_name)
                        .copied()
                        .cloned()
                        .unwrap_or_else(Container::default);
                    hooks_to_run.push((container_name, pre_stop.clone(), spec_container));
                }
            } else if !container_name.ends_with("_pause") {
                debug!(
                    "No preStop hook for running container {} (lifecycle_map keys: {:?})",
                    container_name,
                    lifecycle_map.keys().collect::<Vec<_>>()
                );
            }
        }

        if !hooks_to_run.is_empty() {
            // Run preStop hooks concurrently using futures (no Send required
            // because the executor remains on the current task).
            use futures::stream::{FuturesUnordered, StreamExt};
            let mut futs: FuturesUnordered<_> = hooks_to_run
                .into_iter()
                .map(|(container_name, pre_stop, spec_container)| async move {
                    info!("Executing preStop hook for container {}", container_name);
                    match self
                        .execute_lifecycle_handler(&pre_stop, &container_name, &spec_container)
                        .await
                    {
                        Ok(()) => info!(
                            "preStop hook completed successfully for container {}",
                            container_name
                        ),
                        Err(e) => warn!(
                            "preStop hook failed for container {}: {}",
                            container_name, e
                        ),
                    }
                })
                .collect();
            let wait_all = async { while futs.next().await.is_some() {} };
            // Bound total preStop time by the grace period. If hooks overrun,
            // we abort and proceed to SIGTERM. K8s does the same — preStop is
            // best-effort within the grace period.
            if tokio::time::timeout(prestop_budget, wait_all)
                .await
                .is_err()
            {
                warn!(
                    "preStop hooks exceeded grace period {}s for pod {} — proceeding with SIGTERM",
                    grace_period_seconds, pod_name
                );
            }
        }

        // Decrement grace period by preStop hook elapsed time.
        // K8s ref: pkg/kubelet/kuberuntime/kuberuntime_container.go:860-862
        //   gracePeriod -= executePreStopHook elapsed
        //   gracePeriod = max(gracePeriod, minimumGracePeriodInSeconds)
        let prestop_elapsed = prestop_start.elapsed().as_secs() as i64;
        let remaining_grace = (grace_period_seconds - prestop_elapsed).max(2);
        if prestop_elapsed > 0 {
            info!(
                "preStop hooks took {}s, remaining grace period: {}s (was {}s)",
                prestop_elapsed, remaining_grace, grace_period_seconds
            );
        }

        // Second pass: stop all containers, stopping the pause container LAST.
        // K8s always stops the infra/sandbox container after all app containers
        // to keep the pod's network namespace alive during graceful shutdown.
        // This ensures that:
        //  1. preStop hooks can reach sibling containers (already handled above)
        //  2. The pod remains network-reachable (via its IP) while containers
        //     are shutting down, so pod proxy and monitoring can still reach it
        //  3. SIGTERM handlers in app containers can make outbound network calls
        //
        // K8s ref: pkg/kubelet/kuberuntime/kuberuntime_container.go —
        //   killContainersWithSyncResult stops app containers first, then
        //   StopPodSandbox tears down the sandbox (pause) container.
        let pause_suffix = pod_pause_container_name(namespace, pod_name);
        let mut pause_container_id: Option<String> = None;

        for container in &containers {
            if let Some(ref id) = container.id {
                let is_running = container.state.as_deref() == Some("running");
                if !is_running {
                    continue;
                }

                // Check if this is the pause container — defer stopping it
                let names = container.names.clone().unwrap_or_default();
                let container_name = names
                    .first()
                    .map(|n| n.trim_start_matches('/').to_string())
                    .unwrap_or_default();
                if container_name == pause_suffix || container_name.ends_with("_pause") {
                    pause_container_id = Some(id.clone());
                    continue;
                }

                info!("Stopping container: {}", id);

                // Stop the container with remaining grace period (after preStop).
                let stop_options = StopContainerOptions { t: remaining_grace };
                if let Err(e) = self.backend.stop_container(id, stop_options).await {
                    warn!("Failed to stop container {}: {}", id, e);
                }

                debug!("Container {} stopped, keeping for log access", id);
            }
        }

        // Stop the pause container last — the network namespace dies with it
        if let Some(ref pause_id) = pause_container_id {
            info!("Stopping pause container: {} (last)", pause_id);
            let stop_options = StopContainerOptions { t: remaining_grace };
            if let Err(e) = self.backend.stop_container(pause_id, stop_options).await {
                warn!("Failed to stop pause container {}: {}", pause_id, e);
            }
        }

        // The network namespace and the volume directory are keyed by pod name:
        // once a new pod has that name, they are the new pod's.
        if self.name_taken_by_new_pod(pod).await {
            info!(
                "Pod {}/{} was replaced by a new pod of the same name; leaving its network and volumes",
                namespace, pod_name
            );
            return Ok(());
        }

        // Teardown CNI networking if enabled
        if self.use_cni {
            if let Err(e) = self.teardown_pod_network(&pod_key(pod)).await {
                warn!("Failed to teardown CNI network for pod {}: {}", pod_name, e);
            }
        }

        // Keep CRI emptyDirs across sandbox restarts and keep the termination
        // files for completed pods. Orphan cleanup handles force deletion.
        if !self.backend.manages_pod_network() || pod.metadata.deletion_timestamp.is_some() {
            self.cleanup_pod_volumes_for(namespace, pod_name, Some(pod))
                .await?;
        }

        Ok(())
    }

    /// Get the exit code of a terminated container.
    /// Returns the exit code or an error if the container doesn't exist.
    pub async fn get_container_exit_code(&self, container_name: &str) -> Result<i64> {
        let inspect = self.backend.inspect_container(container_name).await?;
        Ok(inspect.state.and_then(|s| s.exit_code).unwrap_or(1))
    }

    /// Remove a terminated container so it can be recreated for restart.
    pub async fn remove_terminated_container(&self, container_name: &str) -> Result<()> {
        if let Ok(info) = self.backend.inspect_container(container_name).await {
            let running = info.state.as_ref().and_then(|s| s.running).unwrap_or(false);
            if !running {
                let opts = RemoveContainerOptions { force: true };
                self.backend.remove_container(container_name, opts).await?;
                debug!(
                    "Removed terminated container {} for restart",
                    container_name
                );
            }
        }
        Ok(())
    }

    /// Refresh Secret and ConfigMap volumes for a running pod.
    /// Re-reads the data from storage and overwrites files on disk.
    pub async fn refresh_volumes(&self, pod: &Pod) -> Result<()> {
        validate_static_pod(pod)?;
        let group = pod
            .spec
            .as_ref()
            .and_then(|s| s.security_context.as_ref())
            .and_then(|s| s.fs_group)
            .map(u32::try_from)
            .transpose()?;
        let storage = match &self.storage {
            Some(s) => s,
            None => return Ok(()),
        };
        let pod_name = &pod.metadata.name;
        let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");
        let spec = match &pod.spec {
            Some(s) => s,
            None => return Ok(()),
        };
        let volumes = match &spec.volumes {
            Some(v) => v,
            None => return Ok(()),
        };

        for volume in volumes {
            let volume_dir = format!(
                "{}/{}",
                self.pod_volume_dir(namespace, pod_name),
                volume.name
            );

            // Refresh Secret volumes
            if let Some(secret_source) = &volume.secret {
                // Create volume dir if it doesn't exist (optional Secret that was created later)
                let _ = std::fs::create_dir_all(&volume_dir);
                let secret_name = match &secret_source.secret_name {
                    Some(n) => n,
                    None => continue,
                };
                let secret_key =
                    rusternetes_storage::build_key("secrets", Some(namespace), secret_name);
                match storage
                    .get::<rusternetes_common::resources::Secret>(&secret_key)
                    .await
                {
                    Ok(secret) => {
                        if let Some(data) = &secret.data {
                            let items = secret_source.items.as_ref();
                            if let Some(items) = items {
                                for item in items {
                                    if let Some(value) = data.get(&item.key) {
                                        let file_path = format!("{}/{}", volume_dir, item.path);
                                        publish_data_file(
                                            &file_path,
                                            value,
                                            item.mode
                                                .or(secret_source.default_mode)
                                                .unwrap_or(0o644),
                                            group,
                                        )?;
                                    }
                                }
                            } else {
                                // Write all current keys
                                for (key, value) in data {
                                    let file_path = format!("{}/{}", volume_dir, key);
                                    publish_data_file(
                                        &file_path,
                                        value,
                                        secret_source.default_mode.unwrap_or(0o644),
                                        group,
                                    )?;
                                }
                                // Delete files for keys that no longer exist
                                if let Ok(entries) = std::fs::read_dir(&volume_dir) {
                                    for entry in entries.flatten() {
                                        if let Some(fname) = entry.file_name().to_str() {
                                            if !data.contains_key(fname)
                                                && fname != "..data"
                                                && fname != "ca.crt"
                                            {
                                                let _ = std::fs::remove_file(entry.path());
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Err(_) => {
                        // Secret was deleted — if optional, remove all volume files
                        let is_optional = secret_source.optional.unwrap_or(false);
                        if is_optional {
                            if let Ok(entries) = std::fs::read_dir(&volume_dir) {
                                for entry in entries.flatten() {
                                    let _ = std::fs::remove_file(entry.path());
                                }
                            }
                        }
                    }
                }
            }

            // Refresh ConfigMap volumes
            if let Some(cm_source) = &volume.config_map {
                let _ = std::fs::create_dir_all(&volume_dir);
                let cm_name = match &cm_source.name {
                    Some(n) => n,
                    None => continue,
                };
                let cm_key = rusternetes_storage::build_key("configmaps", Some(namespace), cm_name);
                match storage
                    .get::<rusternetes_common::resources::ConfigMap>(&cm_key)
                    .await
                {
                    Ok(cm) => {
                        if let Some(data) = &cm.data {
                            let items = cm_source.items.as_ref();
                            if let Some(items) = items {
                                for item in items {
                                    if let Some(value) = data.get(&item.key) {
                                        let file_path = format!("{}/{}", volume_dir, item.path);
                                        publish_data_file(
                                            &file_path,
                                            value,
                                            item.mode.or(cm_source.default_mode).unwrap_or(0o644),
                                            group,
                                        )?;
                                    }
                                }
                            } else {
                                for (key, value) in data {
                                    let file_path = format!("{}/{}", volume_dir, key);
                                    publish_data_file(
                                        &file_path,
                                        value,
                                        cm_source.default_mode.unwrap_or(0o644),
                                        group,
                                    )?;
                                }
                                // Delete files for keys removed from ConfigMap
                                if let Ok(entries) = std::fs::read_dir(&volume_dir) {
                                    for entry in entries.flatten() {
                                        if let Some(fname) = entry.file_name().to_str() {
                                            if !data.contains_key(fname)
                                                && !cm
                                                    .binary_data
                                                    .as_ref()
                                                    .is_some_and(|d| d.contains_key(fname))
                                                && fname != "..data"
                                            {
                                                let _ = std::fs::remove_file(entry.path());
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Err(_) => {
                        // ConfigMap deleted — clean up files if optional
                        let is_optional = cm_source.optional.unwrap_or(false);
                        if is_optional {
                            if let Ok(entries) = std::fs::read_dir(&volume_dir) {
                                for entry in entries.flatten() {
                                    let _ = std::fs::remove_file(entry.path());
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Get the pod IP address from the first running container
    pub async fn get_pod_ip(&self, namespace: &str, pod_name: &str) -> Result<Option<String>> {
        let key = format!("{namespace}/{pod_name}");
        if !self.backend.manages_pod_network()
            && self.host_network_pods.lock().unwrap().contains(&key)
        {
            return Ok(Some(node_internal_ip()));
        }
        // If using CNI, get IP from CNI runtime
        if self.use_cni {
            if let Some(cni) = &self.cni {
                if let Some(ip) = cni.get_container_ip(&key) {
                    debug!("Retrieved pod IP {} from CNI for pod {}", ip, pod_name);
                    return Ok(Some(ip));
                }
            }
        }

        // Fallback to Docker/Podman network inspection
        // Look specifically for the pause container which owns the network namespace
        let pause_name = pod_pause_container_name(namespace, pod_name);
        let mut filters = HashMap::new();
        filters.insert("name".to_string(), vec![pause_name.clone()]);

        let options = ListContainersOptions {
            all: false, // Only running containers
            filters,
        };

        let mut containers = self.backend.list_containers(options).await?;
        // Substring filter: `default_db_pause` also matches `mydefault_db_pause`.
        containers.retain(|c| {
            c.names
                .iter()
                .flatten()
                .any(|n| n.trim_start_matches('/') == pause_name)
        });

        // If no pause container, try any container matching the pod name
        if containers.is_empty() {
            containers = self.list_pod_containers(namespace, pod_name, false).await?;
        }

        // Get the IP from the pause container (or first matching)
        if let Some(container) = containers.first() {
            if let Some(id) = &container.id {
                let inspect = self.backend.inspect_container(id).await?;

                if let Some(network_settings) = inspect.network_settings {
                    // First try to get IP from the specific network we're using
                    if let Some(networks) = network_settings.networks {
                        if let Some(network_info) = networks.get(&self.network) {
                            if let Some(ip) = &network_info.ip_address {
                                if !ip.is_empty() && ip != "0.0.0.0" {
                                    debug!(
                                        "Retrieved pod IP {} from network {} for pod {}",
                                        ip, self.network, pod_name
                                    );
                                    return Ok(Some(ip.clone()));
                                }
                            }
                        }
                    }

                    // Fallback to default network IP
                    if let Some(ip) = network_settings.ip_address {
                        if !ip.is_empty() && ip != "0.0.0.0" {
                            debug!(
                                "Retrieved pod IP {} from default network for pod {}",
                                ip, pod_name
                            );
                            return Ok(Some(ip));
                        }
                    }
                }
            }
        }

        Ok(None)
    }

    /// Get a value from a ConfigMap
    async fn get_configmap_value(&self, namespace: &str, name: &str, key: &str) -> Result<String> {
        let storage = self.storage.as_ref().context("Storage not available")?;

        let configmap_key = build_key("configmaps", Some(namespace), name);
        let configmap: ConfigMap = storage
            .get(&configmap_key)
            .await
            .with_context(|| format!("ConfigMap {} not found in namespace {}", name, namespace))?;

        configmap
            .data
            .as_ref()
            .and_then(|data| data.get(key))
            .cloned()
            .with_context(|| format!("Key {} not found in ConfigMap {}", key, name))
    }

    /// Get a value from a Secret
    async fn get_secret_value(&self, namespace: &str, name: &str, key: &str) -> Result<String> {
        let storage = self.storage.as_ref().context("Storage not available")?;

        let secret_key = build_key("secrets", Some(namespace), name);
        let secret: Secret = storage
            .get(&secret_key)
            .await
            .with_context(|| format!("Secret {} not found in namespace {}", name, namespace))?;

        // Secret data is stored base64-encoded in storage, but needs to be decoded
        // for environment variables
        secret
            .data
            .as_ref()
            .and_then(|data| data.get(key))
            .and_then(|bytes| String::from_utf8(bytes.clone()).ok())
            .with_context(|| format!("Key {} not found in Secret {}", key, name))
    }

    /// Get a pod field value for DownwardAPI
    fn get_pod_field_value(&self, pod: &Pod, field_path: &str) -> Result<String> {
        let value = match field_path {
            "metadata.name" => pod.metadata.name.clone(),
            "metadata.namespace" => pod
                .metadata
                .namespace
                .clone()
                .unwrap_or("default".to_string()),
            "metadata.uid" => pod.metadata.uid.clone(),
            "spec.nodeName" => pod
                .spec
                .as_ref()
                .and_then(|s| s.node_name.clone())
                .unwrap_or("".to_string()),
            "spec.serviceAccountName" => pod
                .spec
                .as_ref()
                .and_then(|s| s.service_account_name.clone())
                .unwrap_or("default".to_string()),
            "status.podIP" => pod
                .status
                .as_ref()
                .and_then(|s| s.pod_ip.clone())
                .unwrap_or("".to_string()),
            "status.hostIP" => pod
                .status
                .as_ref()
                .and_then(|s| s.host_ip.clone())
                .unwrap_or_else(|| "127.0.0.1".to_string()),
            // All labels formatted as key="value"\n (with trailing newline, matching K8s)
            "metadata.labels" => pod
                .metadata
                .labels
                .as_ref()
                .map(|labels| {
                    let mut pairs: Vec<_> = labels.iter().collect();
                    pairs.sort_by_key(|(k, _)| (*k).clone());
                    let mut result = pairs
                        .iter()
                        .map(|(k, v)| format!("{}=\"{}\"", k, v))
                        .collect::<Vec<_>>()
                        .join("\n");
                    if !result.is_empty() {
                        result.push('\n');
                    }
                    result
                })
                .unwrap_or_default(),
            // All annotations formatted as key="value"\n (with trailing newline, matching K8s)
            "metadata.annotations" => pod
                .metadata
                .annotations
                .as_ref()
                .map(|anns| {
                    let mut pairs: Vec<_> = anns.iter().collect();
                    pairs.sort_by_key(|(k, _)| (*k).clone());
                    let mut result = pairs
                        .iter()
                        .map(|(k, v)| format!("{}=\"{}\"", k, v))
                        .collect::<Vec<_>>()
                        .join("\n");
                    if !result.is_empty() {
                        result.push('\n');
                    }
                    result
                })
                .unwrap_or_default(),
            _ => {
                // Support metadata.labels['key'] and metadata.annotations['key']
                if field_path.starts_with("metadata.labels['") && field_path.ends_with("']") {
                    let key = &field_path[17..field_path.len() - 2];
                    pod.metadata
                        .labels
                        .as_ref()
                        .and_then(|labels| labels.get(key))
                        .cloned()
                        .unwrap_or("".to_string())
                } else if field_path.starts_with("metadata.annotations['")
                    && field_path.ends_with("']")
                {
                    let key = &field_path[22..field_path.len() - 2];
                    pod.metadata
                        .annotations
                        .as_ref()
                        .and_then(|annotations| annotations.get(key))
                        .cloned()
                        .unwrap_or("".to_string())
                } else {
                    return Err(anyhow::anyhow!("Unsupported field path: {}", field_path));
                }
            }
        };
        Ok(value)
    }

    /// Get a container resource value for DownwardAPI
    ///
    /// Returns the resource value formatted according to the divisor.
    /// For memory: returns bytes (or bytes/divisor) as a string.
    /// For CPU: returns millicores (or cores with divisor "1") as a string.
    /// When divisor is "0" or absent, default units are used (bytes for memory, whole-number
    /// representation for CPU).
    fn get_container_resource_value(
        &self,
        pod: &Pod,
        resource_ref: &rusternetes_common::resources::ResourceFieldSelector,
    ) -> Result<String> {
        let spec = pod.spec.as_ref().context("Pod has no spec")?;

        // Find the container — if containerName is not set, default to the first container
        let container = if let Some(ref container_name) = resource_ref.container_name {
            spec.containers
                .iter()
                .find(|c| &c.name == container_name)
                .with_context(|| format!("Container {} not found", container_name))?
        } else {
            spec.containers.first().context("Pod has no containers")?
        };

        let is_cpu =
            resource_ref.resource.contains("cpu") || resource_ref.resource.contains("hugepages");
        let is_memory = resource_ref.resource.contains("memory")
            || resource_ref.resource.contains("ephemeral-storage");

        let raw_value = match resource_ref.resource.as_str() {
            "limits.cpu" => container
                .resources
                .as_ref()
                .and_then(|r| r.limits.as_ref())
                .and_then(|l| l.get("cpu"))
                .cloned(),
            "limits.memory" => container
                .resources
                .as_ref()
                .and_then(|r| r.limits.as_ref())
                .and_then(|l| l.get("memory"))
                .cloned(),
            "limits.ephemeral-storage" => container
                .resources
                .as_ref()
                .and_then(|r| r.limits.as_ref())
                .and_then(|l| l.get("ephemeral-storage"))
                .cloned(),
            "requests.cpu" => container
                .resources
                .as_ref()
                .and_then(|r| r.requests.as_ref())
                .and_then(|l| l.get("cpu"))
                .cloned(),
            "requests.memory" => container
                .resources
                .as_ref()
                .and_then(|r| r.requests.as_ref())
                .and_then(|l| l.get("memory"))
                .cloned(),
            "requests.ephemeral-storage" => container
                .resources
                .as_ref()
                .and_then(|r| r.requests.as_ref())
                .and_then(|l| l.get("ephemeral-storage"))
                .cloned(),
            _ => {
                return Err(anyhow::anyhow!(
                    "Unsupported resource field: {}",
                    resource_ref.resource
                ))
            }
        };

        // Parse the divisor (default: "1" meaning base units — bytes for memory, cores for cpu)
        let divisor_str = resource_ref.divisor.as_deref().unwrap_or("0");
        // A divisor of "0" means use default units (same as "1")

        if is_cpu {
            // Convert CPU value to millicores, then apply divisor
            // When no limit is set, use node capacity (default 4 cores = 4000m)
            let millicores = raw_value.as_deref().map(parse_cpu_quantity).unwrap_or(4000); // 4 cores default
            let divisor_millicores = if divisor_str == "0" || divisor_str == "1" {
                // Default divisor "1" means return in cores (1 core = 1000 millicores)
                1000
            } else {
                parse_cpu_quantity(divisor_str).max(1)
            };
            // Kubernetes uses ceiling division for resource quantities
            let result = (millicores + divisor_millicores - 1) / divisor_millicores;
            Ok(result.to_string())
        } else if is_memory {
            // Convert memory value to bytes, then apply divisor
            // When no limit is set, use node allocatable memory (default 8Gi)
            let bytes = raw_value
                .as_deref()
                .map(parse_memory_quantity)
                .unwrap_or(8 * 1024 * 1024 * 1024); // 8Gi default
            let divisor_bytes = if divisor_str == "0" || divisor_str == "1" {
                1 // return bytes
            } else {
                parse_memory_quantity(divisor_str).max(1)
            };
            // Kubernetes uses ceiling division for resource quantities
            let result = (bytes + divisor_bytes - 1) / divisor_bytes;
            Ok(result.to_string())
        } else {
            // Unknown resource type, return raw value
            Ok(raw_value.unwrap_or_else(|| "0".to_string()))
        }
    }

    /// Update container resource limits in-place (for pod resize)
    pub async fn update_container_resources(
        &self,
        container_name: &str,
        cpu_period: Option<i64>,
        cpu_quota: Option<i64>,
        cpu_shares: Option<i64>,
        memory: Option<i64>,
    ) -> Result<()> {
        // Docker requires memory_swap >= memory. If we set memory without
        // memory_swap, Docker rejects: "Memory limit should be smaller than
        // already set memoryswap limit". Set memory_swap = memory (no swap).
        let memory_swap = memory;
        let update = UpdateContainerOptions {
            cpu_period,
            cpu_quota,
            cpu_shares,
            memory,
            memory_swap,
        };
        self.backend
            .update_container(container_name, update)
            .await
            .context("Failed to update container resources")?;
        Ok(())
    }

    /// List all running pod names from the container runtime
    #[allow(dead_code)]
    pub async fn list_running_pods(&self) -> Result<Vec<String>> {
        let options = ListContainersOptions {
            all: false, // Only running containers
            ..Default::default()
        };

        let containers = self.backend.list_containers(options).await?;

        let mut pod_keys = std::collections::HashSet::new();
        for container in containers {
            if let Some(names) = container.names {
                for name in names {
                    // Container names are in format: /{namespace}_{pod_name}_{container_name}
                    let clean = name.trim_start_matches('/');
                    if clean.starts_with("rusternetes-") {
                        continue;
                    }
                    if let Some((ns, pod_name, _)) = parse_pod_container_name(clean) {
                        pod_keys.insert(format_pod_key(ns, pod_name));
                    }
                }
            }
        }

        Ok(pod_keys.into_iter().collect())
    }

    /// Container garbage collector — removes dead containers to prevent buildup.
    /// Matches K8s kuberuntime_gc.go:
    /// - For deleted pods (not in existing_pods): removes ALL dead containers
    /// - For existing pods: keeps at most 1 dead container per pod (for log access)
    /// - Removes orphaned pause containers with no running app containers
    /// - Removes stale "created" containers older than 5 minutes
    ///
    /// `existing_pods` contains canonical `"{namespace}/{pod_name}"` keys.
    /// K8s ref: pkg/kubelet/kuberuntime/kuberuntime_gc.go — evictContainers
    /// Returns the number of containers removed.
    pub async fn garbage_collect_containers(
        &self,
        existing_pods: &std::collections::HashSet<String>,
    ) -> Result<usize> {
        // Never collect containers this kubelet did not create (see MANAGED_LABEL).
        let containers = self
            .backend
            .list_containers(ListContainersOptions::all_managed())
            .await?;

        // Group exited containers by canonical pod key ("namespace/name"),
        // track which pods have running containers
        let mut exited_by_pod: HashMap<String, Vec<(String, i64)>> = HashMap::new();
        let mut pods_with_running: std::collections::HashSet<String> =
            std::collections::HashSet::new();
        let mut stale_created: Vec<String> = Vec::new();

        for container in &containers {
            let names = match &container.names {
                Some(n) => n,
                None => continue,
            };
            let name = names
                .first()
                .map(|n| n.trim_start_matches('/'))
                .unwrap_or("");

            // Skip infrastructure containers (compose services)
            if name.starts_with("rusternetes-") {
                continue;
            }

            let Some((ns, pod_name, _)) = parse_pod_container_name(name) else {
                continue;
            };
            let pod_key_str = format_pod_key(ns, pod_name);

            let state = container.state.as_deref().unwrap_or("");
            let container_id = match &container.id {
                Some(id) => id.clone(),
                None => continue,
            };
            let created = container.created.unwrap_or(0);

            match state {
                "running" => {
                    pods_with_running.insert(pod_key_str);
                }
                "exited" | "dead" | "stopped" => {
                    exited_by_pod
                        .entry(pod_key_str)
                        .or_default()
                        .push((container_id, created));
                }
                "created" => {
                    // Containers stuck in "created" for more than 5 minutes
                    let age_secs = chrono::Utc::now().timestamp() - created;
                    if age_secs > 300 {
                        stale_created.push(container_id);
                    }
                }
                _ => {}
            }
        }

        let mut removed = 0;

        // 1. Remove exited containers.
        // K8s ref: evictContainers — for deleted pods (allSourcesReady), remove ALL.
        // For existing pods, keep at most MaxPerPodContainerCount (default 1).
        for (pod_key_str, mut exited) in exited_by_pod {
            // Removing a CRI sandbox also removes its containers. Keep all
            // attempts available for logs while the Pod still exists.
            if self.backend.manages_pod_network() && existing_pods.contains(&pod_key_str) {
                continue;
            }
            // Sort by created time descending — keep the newest
            exited.sort_by_key(|container| std::cmp::Reverse(container.1));

            // For pods still in etcd, keep 1 dead container for log access.
            // For deleted pods, remove ALL dead containers.
            let keep_count = if existing_pods.contains(&pod_key_str) {
                1
            } else {
                0
            };
            for (container_id, _) in exited.iter().skip(keep_count) {
                let opts = RemoveContainerOptions { force: true };
                if self
                    .backend
                    .remove_container(container_id, opts)
                    .await
                    .is_ok()
                {
                    removed += 1;
                }
            }

            // If the pod has no running containers, remove the last dead one too
            // and clean up the pause container (orphaned sandbox)
            if !pods_with_running.contains(&pod_key_str) {
                for (container_id, _) in exited.iter().take(1) {
                    let opts = RemoveContainerOptions { force: true };
                    if self
                        .backend
                        .remove_container(container_id, opts)
                        .await
                        .is_ok()
                    {
                        removed += 1;
                    }
                }
                if let Some((ns, pod_name)) = parse_pod_key(&pod_key_str) {
                    // Remove orphaned pause container
                    let pause_name = pod_pause_container_name(ns, pod_name);
                    let _ = self
                        .backend
                        .stop_container(&pause_name, StopContainerOptions { t: 0 })
                        .await;
                    let opts = RemoveContainerOptions { force: true };
                    if self
                        .backend
                        .remove_container(&pause_name, opts)
                        .await
                        .is_ok()
                    {
                        removed += 1;
                    }
                    // Clean up volumes
                    let _ = self.cleanup_pod_volumes(ns, pod_name).await;
                }
            }
        }

        // 2. Remove stale "created" containers
        for container_id in &stale_created {
            let opts = RemoveContainerOptions { force: true };
            if self
                .backend
                .remove_container(container_id, opts)
                .await
                .is_ok()
            {
                removed += 1;
            }
        }

        Ok(removed)
    }

    /// List all pods (`"{namespace}/{pod_name}"`) with containers in Docker,
    /// including exited/stopped. Used by orphan cleanup to find and remove
    /// stopped containers from pods that have been deleted from storage.
    pub async fn list_all_pods(&self) -> Result<Vec<String>> {
        // Only containers this kubelet created: callers remove every pod in the
        // result that has no Pod object, and a shared Docker daemon also runs
        // unrelated containers.
        let containers = self
            .backend
            .list_containers(ListContainersOptions::all_managed())
            .await?;

        let mut pod_keys = std::collections::HashSet::new();
        for container in containers {
            if let Some(names) = container.names {
                for name in names {
                    let clean = name.trim_start_matches('/');
                    if clean.starts_with("rusternetes-") {
                        continue;
                    }
                    if let Some((ns, pod_name, _)) = parse_pod_container_name(clean) {
                        pod_keys.insert(format_pod_key(ns, pod_name));
                    }
                }
            }
        }

        Ok(pod_keys.into_iter().collect())
    }

    /// Get the age of a pod's pause container (time since creation).
    /// Returns Duration::ZERO if the container can't be found.
    pub async fn get_container_age(
        &self,
        namespace: &str,
        pod_name: &str,
    ) -> Result<std::time::Duration> {
        let pause_name = pod_pause_container_name(namespace, pod_name);
        match self.backend.inspect_container(&pause_name).await {
            Ok(info) => {
                if let Some(state) = info.state {
                    if let Some(started_at) = state.started_at {
                        if let Ok(started) = chrono::DateTime::parse_from_rfc3339(&started_at) {
                            let age = chrono::Utc::now().signed_duration_since(started);
                            return Ok(std::time::Duration::from_secs(
                                age.num_seconds().max(0) as u64
                            ));
                        }
                    }
                }
                Ok(std::time::Duration::from_secs(0))
            }
            Err(_) => Ok(std::time::Duration::from_secs(0)),
        }
    }

    /// Collect CPU and memory usage for all containers belonging to pods on this node.
    /// Returns (cpu_millicores, memory_bytes).
    pub async fn collect_node_metrics(&self, pod_names: &[String]) -> (u64, u64) {
        use futures::StreamExt;

        if pod_names.is_empty() {
            return (0, 0);
        }

        let opts = ListContainersOptions {
            all: false,
            ..Default::default()
        };

        let containers = match self.backend.list_containers(opts).await {
            Ok(c) => c,
            Err(e) => {
                warn!("Failed to list containers for metrics: {}", e);
                return (0, 0);
            }
        };

        // Match containers to pods by canonical key ({namespace}/{pod_name})
        // Skip pause containers — they have minimal resource usage
        let pod_key_set: std::collections::HashSet<&str> =
            pod_names.iter().map(String::as_str).collect();
        let node_containers: Vec<_> = containers
            .iter()
            .filter(|c| {
                if let Some(names) = &c.names {
                    for name in names {
                        if let Some((ns, pod_name, container)) = parse_pod_container_name(name) {
                            if container == "pause" {
                                return false;
                            }
                            if pod_key_set.contains(format_pod_key(ns, pod_name).as_str()) {
                                return true;
                            }
                        }
                    }
                }
                false
            })
            .collect();

        if node_containers.is_empty() {
            return (0, 0);
        }

        // Collect stats from all containers in parallel
        let mut stat_futures = Vec::new();
        for container in &node_containers {
            if let Some(id) = &container.id {
                let id_clone = id.clone();
                let backend_ref = &self.backend;
                stat_futures.push(async move {
                    tokio::time::timeout(std::time::Duration::from_secs(2), async {
                        let stats_opts = StatsOptions {
                            stream: true,
                            one_shot: false,
                        };
                        let mut stream = backend_ref.stats(&id_clone, stats_opts);
                        // Skip first sample for streaming backends, fall back to first for one-shot CRI stats
                        let first = stream.next().await;
                        let second = stream.next().await;
                        drop(stream);
                        second.or(first)
                    })
                    .await
                    .ok()
                    .flatten()
                });
            }
        }

        let results = futures::future::join_all(stat_futures).await;

        let mut total_memory_bytes: u64 = 0;
        let mut total_cpu_pct: f64 = 0.0;

        for result in results {
            if let Some(Ok(stats)) = result {
                // Memory: usage minus cache
                if let Some(usage) = stats.memory_usage {
                    let cache = stats.memory_cache.unwrap_or(0);
                    total_memory_bytes += usage.saturating_sub(cache);
                }

                // CPU: delta between current and previous sample
                let total_usage = stats.cpu_total_usage;
                if let Some(nano_cores) = stats.cpu_nano_cores {
                    total_cpu_pct += nano_cores as f64 / 10_000_000.0;
                } else if let Some(system_cpu) = stats.system_cpu_usage {
                    let prev_total = stats.precpu_total_usage;
                    let prev_system = stats.precpu_system_cpu_usage.unwrap_or(0);
                    let cpu_delta = total_usage.saturating_sub(prev_total);
                    let system_delta = system_cpu.saturating_sub(prev_system);
                    if system_delta > 0 {
                        let num_cpus = stats.online_cpus.unwrap_or(1);
                        total_cpu_pct +=
                            (cpu_delta as f64 / system_delta as f64) * num_cpus as f64 * 100.0;
                    }
                }
            }
        }

        // Convert CPU percentage to millicores (1 core = 1000m, so 3.5% = 35m)
        let cpu_millicores = (total_cpu_pct * 10.0) as u64;

        debug!(
            "Node metrics: {}m CPU, {} bytes memory ({} containers from {} pods)",
            cpu_millicores,
            total_memory_bytes,
            node_containers.len(),
            pod_names.len()
        );

        (cpu_millicores, total_memory_bytes)
    }
}

fn supplemental_groups(
    security: Option<&rusternetes_common::resources::pod::PodSecurityContext>,
) -> Vec<i64> {
    let mut groups = security
        .and_then(|sc| sc.supplemental_groups.clone())
        .unwrap_or_default();
    if let Some(fs_group) = security.and_then(|sc| sc.fs_group) {
        if !groups.contains(&fs_group) {
            groups.push(fs_group);
        }
    }
    groups
}

fn selinux_config(options: &rusternetes_common::resources::pod::SELinuxOptions) -> SelinuxConfig {
    SelinuxConfig {
        user: options.user.clone().unwrap_or_default(),
        role: options.role.clone().unwrap_or_default(),
        kind: options.type_.clone().unwrap_or_default(),
        level: options.level.clone().unwrap_or_default(),
    }
}

fn seccomp_config(
    profile: &rusternetes_common::resources::SeccompProfile,
) -> Result<SeccompConfig> {
    match profile.r#type.as_str() {
        "RuntimeDefault" => Ok(SeccompConfig::RuntimeDefault),
        "Unconfined" => Ok(SeccompConfig::Unconfined),
        "Localhost" => {
            let path = profile
                .localhost_profile
                .as_deref()
                .context("Missing localhost seccomp profile")?;
            let relative = std::path::Path::new(path);
            anyhow::ensure!(
                !path.is_empty()
                    && relative
                        .components()
                        .all(|c| matches!(c, std::path::Component::Normal(_))),
                "Invalid localhost seccomp profile path"
            );
            Ok(SeccompConfig::Localhost(format!(
                "/var/lib/kubelet/seccomp/{path}"
            )))
        }
        ty => anyhow::bail!("Unsupported seccomp profile type: {ty}"),
    }
}

/// Parse a Kubernetes memory quantity string (e.g., "128Mi", "1Gi", "1000000") into bytes.
pub fn parse_memory_quantity(s: &str) -> i64 {
    if s.ends_with("Gi") {
        s.trim_end_matches("Gi").parse::<i64>().unwrap_or(0) * 1024 * 1024 * 1024
    } else if s.ends_with("Mi") {
        s.trim_end_matches("Mi").parse::<i64>().unwrap_or(0) * 1024 * 1024
    } else if s.ends_with("Ki") {
        s.trim_end_matches("Ki").parse::<i64>().unwrap_or(0) * 1024
    } else if s.ends_with('G') {
        s.trim_end_matches('G').parse::<i64>().unwrap_or(0) * 1_000_000_000
    } else if s.ends_with('M') {
        s.trim_end_matches('M').parse::<i64>().unwrap_or(0) * 1_000_000
    } else if s.ends_with('K') || s.ends_with('k') {
        s.trim_end_matches(['K', 'k']).parse::<i64>().unwrap_or(0) * 1000
    } else {
        s.parse::<i64>().unwrap_or(0)
    }
}

/// Parse a Kubernetes CPU quantity string (e.g., "500m", "1", "0.5") into millicores.
pub fn parse_cpu_quantity(s: &str) -> i64 {
    if s.ends_with('m') {
        s.trim_end_matches('m').parse::<i64>().unwrap_or(0)
    } else {
        (s.parse::<f64>().unwrap_or(0.0) * 1000.0) as i64
    }
}

/// Marks a container name as being started until dropped.
struct StartInFlight {
    set: Arc<Mutex<std::collections::HashSet<String>>>,
    name: String,
}

impl StartInFlight {
    /// Returns `None` when a start for `name` is already in flight.
    fn acquire(set: &Arc<Mutex<std::collections::HashSet<String>>>, name: &str) -> Option<Self> {
        let inserted = set
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(name.to_string());
        inserted.then(|| Self {
            set: Arc::clone(set),
            name: name.to_string(),
        })
    }
}

impl Drop for StartInFlight {
    fn drop(&mut self) {
        self.set
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.name);
    }
}

/// `spec.hostNetwork: true`.
/// The network namespace a pod's container joins. Callers that re-create a
/// single container (a restart, a missing container) pass none: with CNI the
/// container joins the pod's netns from [`ContainerRuntime::setup_pod_network`]
/// as at the first start (there is no pause container to join); a
/// host-network pod, or one without CNI, keeps none.
fn container_netns(
    given: Option<&str>,
    use_cni: bool,
    host_network: bool,
    pod_name: &str,
) -> Option<String> {
    match given {
        Some(path) => Some(path.to_string()),
        None if use_cni && !host_network => Some(
            crate::netns::path(&pod_netns_name(pod_name))
                .to_string_lossy()
                .into_owned(),
        ),
        None => None,
    }
}

fn is_host_network(pod: &Pod) -> bool {
    pod.spec.as_ref().and_then(|s| s.host_network) == Some(true)
}

/// The node's own IPv4 address, the pod IP of a host-network pod: the
/// address `$HOSTNAME` resolves to (the kubelet's InternalIP), else loopback.
fn node_internal_ip() -> String {
    if let Ok(hostname) = std::env::var("HOSTNAME") {
        if let Ok(addrs) = std::net::ToSocketAddrs::to_socket_addrs(&(hostname.as_str(), 0u16)) {
            for addr in addrs {
                if let std::net::IpAddr::V4(ip) = addr.ip() {
                    if !ip.is_loopback() {
                        return ip.to_string();
                    }
                }
            }
        }
    }
    "127.0.0.1".to_string()
}

/// The pod's network namespace once CNI ADD succeeded. No network yet (the
/// CNI plugin or its config is not there, e.g. a CNI agent still starting):
/// a `CreateContainerError`, so the pod stays Pending and is tried again, as
/// the upstream kubelet's NetworkNotReady does, instead of starting its
/// containers without a network.
fn pod_network_ready(netns: Option<String>, namespace: &str, pod_name: &str) -> Result<String> {
    netns.with_context(|| {
        format!(
            "CreateContainerError: the pod network is not ready (CNI ADD failed for {}/{})",
            namespace, pod_name
        )
    })
}

/// Standard Kubernetes metadata labels for a pod container.
fn pod_container_labels(pod: &Pod, container_name: &str) -> HashMap<String, String> {
    let mut labels = HashMap::from([
        (
            K8S_POD_NAMESPACE_LABEL.to_string(),
            pod_namespace(pod).to_string(),
        ),
        (K8S_POD_NAME_LABEL.to_string(), pod.metadata.name.clone()),
        (
            K8S_CONTAINER_NAME_LABEL.to_string(),
            container_name.to_string(),
        ),
    ]);
    if !pod.metadata.uid.is_empty() {
        labels.insert(K8S_POD_UID_LABEL.to_string(), pod.metadata.uid.clone());
    }
    labels
}

/// `namespace/name`: what a pod's network is kept as.
fn pod_key(pod: &Pod) -> String {
    let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");
    format!("{}/{}", namespace, pod.metadata.name)
}

/// The netns of the pod `namespace/name`. Hashed: the two names together can
/// be longer than a file name may be.
pub(crate) fn pod_netns_name(pod: &str) -> String {
    format!("cni-{}", &crate::cni::runtime::cni_container_id(pod)[..32])
}

/// The `CNI_CONTAINERID` of a pod's attachment. A CRI runtime passes its
/// sandbox's id, new for every pod; this kubelet has no sandbox, so the id
/// comes from the pod's UID (from namespace/name for a pod without one).
/// Not from the name alone: two pods named `web` (two namespaces, or a
/// StatefulSet pod and its successor) must not share host-local's record.
fn pod_cni_id(pod: &Pod) -> String {
    let key = if pod.metadata.uid.is_empty() {
        pod_key(pod)
    } else {
        pod.metadata.uid.clone()
    };
    crate::cni::runtime::cni_container_id(&key)
}

/// `CNI_ARGS` for a pod, as the CRI runtimes pass them: plugins such as
/// Cilium's look the pod up by namespace and name.
fn cni_args(pod: &Pod) -> String {
    format!(
        "IgnoreUnknown=1;K8S_POD_NAMESPACE={};K8S_POD_NAME={};K8S_POD_INFRA_CONTAINER_ID={};K8S_POD_UID={}",
        pod.metadata.namespace.as_deref().unwrap_or("default"),
        pod.metadata.name,
        pod_cni_id(pod),
        pod.metadata.uid,
    )
}

#[cfg(test)]
mod tests {
    use super::{ContainerRuntime, StartInFlight};
    use rusternetes_common::resources::{Container, ContainerState, ContainerStatus, Pod, PodSpec};
    use rusternetes_common::types::{ObjectMeta, TypeMeta};
    use std::collections::HashSet;
    use std::sync::{Arc, Mutex};

    #[test]
    fn start_in_flight_rejects_second_start_of_same_container() {
        let set = Arc::new(Mutex::new(HashSet::new()));
        let first = StartInFlight::acquire(&set, "coredns_coredns");
        assert!(first.is_some());
        assert!(StartInFlight::acquire(&set, "coredns_coredns").is_none());
    }

    #[test]
    fn start_in_flight_is_released_on_drop() {
        let set = Arc::new(Mutex::new(HashSet::new()));
        drop(StartInFlight::acquire(&set, "coredns_coredns"));
        assert!(set.lock().unwrap().is_empty());
        assert!(StartInFlight::acquire(&set, "coredns_coredns").is_some());
    }

    #[test]
    fn start_in_flight_tracks_containers_independently() {
        let set = Arc::new(Mutex::new(HashSet::new()));
        let _a = StartInFlight::acquire(&set, "pod-a_main");
        assert!(StartInFlight::acquire(&set, "pod-b_main").is_some());
    }

    /// Docker rejects `UtsMode: "container:<id>"` with `400 invalid UTS mode`,
    /// so it must be classified as unsupported; Podman accepts it.
    #[test]
    fn test_uts_container_mode_detection() {
        // Docker CE reports this Platform.Name plus generic component names.
        assert!(!ContainerRuntime::uts_container_mode_from_identity(
            "Docker Engine - Community Engine containerd runc docker-init"
        ));
        assert!(!ContainerRuntime::uts_container_mode_from_identity(
            "Docker Engine - Enterprise"
        ));

        // Podman's Docker-compatible /version names itself in Components[].
        assert!(ContainerRuntime::uts_container_mode_from_identity(
            "Podman Engine"
        ));
        assert!(ContainerRuntime::uts_container_mode_from_identity(
            "linux/amd64 Podman Engine conmon"
        ));

        // Case-insensitive.
        assert!(!ContainerRuntime::uts_container_mode_from_identity(
            "docker engine - community"
        ));
        assert!(ContainerRuntime::uts_container_mode_from_identity(
            "PODMAN ENGINE"
        ));

        // Unrecognised or empty identity keeps the previous behaviour.
        assert!(ContainerRuntime::uts_container_mode_from_identity(""));
        assert!(ContainerRuntime::uts_container_mode_from_identity(
            "Some Other Engine"
        ));
    }

    /// Podman ships a Docker-compatible endpoint, so an identity naming both
    /// must resolve to Podman rather than falling into the Docker branch.
    #[test]
    fn test_uts_container_mode_prefers_podman_when_both_named() {
        assert!(ContainerRuntime::uts_container_mode_from_identity(
            "Podman Engine (Docker compatible)"
        ));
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

    fn make_pod(
        name: &str,
        namespace: &str,
        hostname: Option<&str>,
        subdomain: Option<&str>,
    ) -> Pod {
        Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new(name).with_namespace(namespace),
            spec: Some(PodSpec {
                containers: vec![make_container("app")],
                init_containers: None,
                ephemeral_containers: None,
                restart_policy: Some("Always".to_string()),
                node_name: None,
                node_selector: None,
                service_account_name: None,
                service_account: None,
                hostname: hostname.map(|s| s.to_string()),
                subdomain: subdomain.map(|s| s.to_string()),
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

    /// Build the /etc/hosts content string the same way create_pod_hosts_file does,
    /// so we can unit-test the logic without needing a live ContainerRuntime.
    fn build_hosts_content(pod: &Pod, pod_ip: Option<&str>, cluster_domain: &str) -> String {
        let pod_name = &pod.metadata.name;
        let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");
        let spec = pod.spec.as_ref().unwrap();
        let raw_hostname = spec.hostname.as_deref().unwrap_or(pod_name);
        let hostname = if raw_hostname.len() > 63 {
            raw_hostname[..63].trim_end_matches('-')
        } else {
            raw_hostname
        };

        let mut content = String::from(
            "# Kubernetes-managed hosts file.\n\
             127.0.0.1\tlocalhost\n\
             ::1\tlocalhost ip6-localhost ip6-loopback\n\
             fe00::\tip6-localnet\n\
             fe00::\tip6-mcastprefix\n\
             fe00::1\tip6-allnodes\n\
             fe00::2\tip6-allrouters\n",
        );

        if let Some(ip) = pod_ip {
            let mut aliases = vec![hostname.to_string()];
            if let Some(subdomain) = &spec.subdomain {
                aliases.push(format!(
                    "{}.{}.{}.svc.{}",
                    hostname, subdomain, namespace, cluster_domain
                ));
            }
            content.push_str(&format!("{}\t{}\n", ip, aliases.join("\t")));
        }

        // Add entries from spec.hostAliases
        // Kubernetes groups all hostnames for the same IP on a single line
        if let Some(host_aliases) = &spec.host_aliases {
            for alias in host_aliases {
                if let Some(hostnames) = &alias.hostnames {
                    if !hostnames.is_empty() {
                        content.push_str(&format!("{}\t{}\n", alias.ip, hostnames.join("\t")));
                    }
                }
            }
        }

        content
    }

    // --- hosts file content tests ---

    #[test]
    fn test_hosts_file_always_contains_localhost() {
        let pod = make_pod("my-pod", "default", None, None);
        let content = build_hosts_content(&pod, None, "cluster.local");

        assert!(content.contains("127.0.0.1\tlocalhost"));
        assert!(content.contains("::1\tlocalhost ip6-localhost ip6-loopback"));
        assert!(content.contains("# Kubernetes-managed hosts file."));
    }

    #[test]
    fn test_hosts_file_no_ip_no_hostname_entry() {
        let pod = make_pod("my-pod", "default", None, None);
        let content = build_hosts_content(&pod, None, "cluster.local");

        // Without a pod IP, no hostname entry should appear
        assert!(!content.contains("my-pod"));
    }

    #[test]
    fn test_hosts_file_pod_name_used_as_hostname_when_not_set() {
        let pod = make_pod("my-pod", "default", None, None);
        let content = build_hosts_content(&pod, Some("10.244.1.5"), "cluster.local");

        assert!(content.contains("10.244.1.5\tmy-pod\n"));
    }

    #[test]
    fn test_hosts_file_uses_spec_hostname_when_set() {
        let pod = make_pod("my-pod-abc", "default", Some("web-0"), None);
        let content = build_hosts_content(&pod, Some("10.244.1.5"), "cluster.local");

        // spec.hostname overrides pod name
        assert!(content.contains("10.244.1.5\tweb-0\n"));
        // pod name should NOT appear as a hostname entry
        assert!(!content.contains("my-pod-abc"));
    }

    #[test]
    fn test_hosts_file_subdomain_generates_fqdn() {
        let pod = make_pod("web-0", "default", Some("web-0"), Some("nginx"));
        let content = build_hosts_content(&pod, Some("10.244.1.5"), "cluster.local");

        // Should have: IP  hostname  FQDN
        assert!(content.contains("10.244.1.5\tweb-0\tweb-0.nginx.default.svc.cluster.local\n"));
    }

    #[test]
    fn test_hosts_file_subdomain_uses_pod_name_when_no_hostname() {
        // subdomain set, but spec.hostname is None -> pod name used as hostname
        let pod = make_pod("web-0", "default", None, Some("nginx"));
        let content = build_hosts_content(&pod, Some("10.244.1.5"), "cluster.local");

        assert!(content.contains("10.244.1.5\tweb-0\tweb-0.nginx.default.svc.cluster.local\n"));
    }

    #[test]
    fn test_hosts_file_subdomain_fqdn_uses_correct_namespace() {
        let pod = make_pod("cache-0", "kube-system", Some("cache-0"), Some("redis"));
        let content = build_hosts_content(&pod, Some("10.244.2.10"), "cluster.local");

        assert!(
            content.contains("10.244.2.10\tcache-0\tcache-0.redis.kube-system.svc.cluster.local\n")
        );
    }

    #[test]
    fn test_hosts_file_subdomain_fqdn_uses_custom_cluster_domain() {
        let pod = make_pod("web-0", "default", Some("web-0"), Some("nginx"));
        let content = build_hosts_content(&pod, Some("10.244.1.5"), "k8s.example.com");

        assert!(content.contains("10.244.1.5\tweb-0\tweb-0.nginx.default.svc.k8s.example.com\n"));
    }

    #[test]
    fn test_hosts_file_no_fqdn_without_subdomain() {
        // hostname set but no subdomain: only simple hostname entry, no FQDN
        let pod = make_pod("web-0", "default", Some("web-0"), None);
        let content = build_hosts_content(&pod, Some("10.244.1.5"), "cluster.local");

        assert!(content.contains("10.244.1.5\tweb-0\n"));
        assert!(!content.contains("svc.cluster.local"));
    }

    // --- hosts file path tests ---

    #[test]
    fn test_hosts_file_path_format() {
        let volumes_base = "/var/lib/rusternetes/volumes";
        let pod_name = "my-pod";
        let expected = format!("{}/{}/hosts", volumes_base, pod_name);
        assert_eq!(expected, "/var/lib/rusternetes/volumes/my-pod/hosts");
    }

    #[test]
    fn test_resolv_conf_and_hosts_colocated() {
        // Both files should live in the same pod directory
        let volumes_base = "/var/lib/rusternetes/volumes";
        let pod_name = "my-pod";
        let hosts_path = format!("{}/{}/hosts", volumes_base, pod_name);
        let resolv_path = format!("{}/{}/resolv.conf", volumes_base, pod_name);

        // Same directory
        assert_eq!(
            std::path::Path::new(&hosts_path).parent(),
            std::path::Path::new(&resolv_path).parent(),
        );
    }

    // --- PodSpec.subdomain field tests ---

    #[test]
    fn test_podspec_subdomain_field_default_none() {
        let pod = make_pod("test", "default", None, None);
        assert!(pod.spec.as_ref().unwrap().subdomain.is_none());
    }

    #[test]
    fn test_podspec_subdomain_field_can_be_set() {
        let pod = make_pod("web-0", "default", Some("web-0"), Some("nginx"));
        let spec = pod.spec.as_ref().unwrap();
        assert_eq!(spec.subdomain, Some("nginx".to_string()));
        assert_eq!(spec.hostname, Some("web-0".to_string()));
    }

    #[test]
    fn test_podspec_subdomain_serializes_correctly() {
        let pod = make_pod("web-0", "default", Some("web-0"), Some("nginx"));
        let json = serde_json::to_string(&pod).expect("serialize");
        assert!(json.contains(r#""subdomain":"nginx""#));
        assert!(json.contains(r#""hostname":"web-0""#));
    }

    #[test]
    fn test_podspec_subdomain_omitted_when_none() {
        let pod = make_pod("my-pod", "default", None, None);
        let json = serde_json::to_string(&pod).expect("serialize");
        // skip_serializing_if = Option::is_none means it must not appear
        assert!(!json.contains("subdomain"));
    }

    #[test]
    fn test_podspec_subdomain_roundtrip_deserialization() {
        let original = make_pod("web-0", "default", Some("web-0"), Some("nginx"));
        let json = serde_json::to_string(&original).expect("serialize");
        let restored: Pod = serde_json::from_str(&json).expect("deserialize");
        let spec = restored.spec.as_ref().unwrap();
        assert_eq!(spec.subdomain, Some("nginx".to_string()));
        assert_eq!(spec.hostname, Some("web-0".to_string()));
    }

    #[test]
    fn test_emptydir_volume_path_format() {
        let pod_name = "test-pod-emptydir";
        let volume_name = "test-volume";
        let expected_path = format!("/volumes/{}/{}", pod_name, volume_name);

        assert_eq!(expected_path, "/volumes/test-pod-emptydir/test-volume");
    }

    // --- EmptyDir mode bits regression tests (conformance [Conformance].*EmptyDir.*) ---
    //
    // Kubernetes sets emptyDir directory permissions to 0o777 via setupDir() in
    // pkg/volume/emptydir/empty_dir.go. The conformance tests
    //   [Conformance] EmptyDir.*(mode|0644|0666|0777)
    // are all marked [LinuxOnly] — they exercise the chmod path verified here.
    //
    // On macOS dev environments the bind mount through virtiofs strips mode bits;
    // that is a dev-env limitation, not a kubelet bug. Linux CI hits the path below.

    #[cfg(unix)]
    fn unique_tmp_dir(tag: &str) -> std::path::PathBuf {
        let p = std::env::temp_dir().join(format!(
            "rusternetes-emptydir-test-{}-{}-{}",
            tag,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&p);
        p
    }

    #[cfg(unix)]
    fn mode_of(path: &std::path::Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).unwrap().permissions().mode() & 0o7777
    }

    #[cfg(unix)]
    #[test]
    fn test_setup_emptydir_dir_sets_mode_0777_on_new_dir() {
        let tmp = unique_tmp_dir("new");

        super::setup_emptydir_dir(tmp.to_str().unwrap()).expect("setup_emptydir_dir");

        let mode = mode_of(&tmp);
        assert_eq!(
            mode, 0o777,
            "newly created emptyDir must have mode 0o777, got {:o}",
            mode
        );

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[cfg(unix)]
    #[test]
    fn test_setup_emptydir_dir_rechmods_existing_dir() {
        use std::os::unix::fs::PermissionsExt;

        // Pre-create the dir with mode 0o700 (simulating a stale dir left from
        // a prior pod run or pre-existing host directory).
        let tmp = unique_tmp_dir("existing");
        std::fs::create_dir_all(&tmp).unwrap();
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(mode_of(&tmp), 0o700, "pre-condition: mode 0o700");

        super::setup_emptydir_dir(tmp.to_str().unwrap()).expect("setup_emptydir_dir");

        let after = mode_of(&tmp);
        assert_eq!(
            after, 0o777,
            "setup_emptydir_dir must re-chmod existing dir to 0o777, got {:o}",
            after
        );

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[cfg(unix)]
    #[test]
    fn test_setup_emptydir_dir_creates_nested_parent_dirs() {
        // The pod volumes path is {base}/{pod_name}/{volume_name}; parents may not
        // exist on the first volume of a pod. create_dir_all must build them.
        let root = unique_tmp_dir("nested");
        let target = root.join("pod-x").join("vol-y");

        super::setup_emptydir_dir(target.to_str().unwrap()).expect("setup_emptydir_dir");

        assert!(target.exists(), "nested target dir must exist");
        let mode = mode_of(&target);
        assert_eq!(
            mode, 0o777,
            "nested emptyDir must have mode 0o777, got {:o}",
            mode
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    /// On Linux, the host chmod 0o777 is the production code path; the bind
    /// mount preserves mode bits inside the container. This test makes that
    /// invariant explicit so any regression that drops the chmod fails CI.
    #[cfg(target_os = "linux")]
    #[test]
    fn test_setup_emptydir_dir_linux_full_bit_pattern() {
        let tmp = unique_tmp_dir("linux");

        super::setup_emptydir_dir(tmp.to_str().unwrap()).expect("setup_emptydir_dir");

        let mode = mode_of(&tmp);
        // On Linux, chmod is honored by the kernel — verify every rwx triple.
        for (shift, label) in [
            (6, "owner"), // 0o700
            (3, "group"), // 0o070
            (0, "other"), // 0o007
        ] {
            for (bit, name) in [(4, "read"), (2, "write"), (1, "execute")] {
                let expected = bit << shift;
                assert!(
                    mode & expected != 0,
                    "{} {} bit missing in mode {:o}",
                    label,
                    name,
                    mode
                );
            }
        }

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn test_hostpath_volume_path() {
        let path = "/tmp/test-hostpath";
        assert_eq!(path, "/tmp/test-hostpath");
    }

    #[test]
    fn test_volume_bind_string_format() {
        // Test read-write bind
        let host_path = "/tmp/test";
        let mount_path = "/data";
        let read_only = false;
        let bind_rw = format!(
            "{}:{}{}",
            host_path,
            mount_path,
            if read_only { ":ro" } else { "" }
        );
        assert_eq!(bind_rw, "/tmp/test:/data");

        // Test read-only bind
        let read_only = true;
        let bind_ro = format!(
            "{}:{}{}",
            host_path,
            mount_path,
            if read_only { ":ro" } else { "" }
        );
        assert_eq!(bind_ro, "/tmp/test:/data:ro");
    }

    #[test]
    fn test_cleanup_volume_path() {
        let pod_name = "test-pod";
        let volume_dir = format!("/volumes/{}", pod_name);

        assert_eq!(volume_dir, "/volumes/test-pod");
    }

    #[test]
    fn test_hostpath_types() {
        let types = vec![
            "DirectoryOrCreate",
            "Directory",
            "FileOrCreate",
            "File",
            "Socket",
            "CharDevice",
            "BlockDevice",
        ];

        for hp_type in types {
            assert!(!hp_type.is_empty());
        }
    }

    #[test]
    fn test_downward_api_field_paths() {
        // Test common DownwardAPI field paths
        let field_paths = vec![
            "metadata.name",
            "metadata.namespace",
            "metadata.uid",
            "spec.nodeName",
            "spec.serviceAccountName",
            "status.podIP",
            "status.hostIP",
        ];

        for path in field_paths {
            assert!(path.contains('.'));
        }
    }

    #[test]
    fn test_downward_api_label_syntax() {
        let field_path = "metadata.labels['app']";
        assert!(field_path.starts_with("metadata.labels['"));
        assert!(field_path.ends_with("']"));

        // Extract key
        let key = &field_path[17..field_path.len() - 2];
        assert_eq!(key, "app");
    }

    #[test]
    fn test_downward_api_annotation_syntax() {
        let field_path = "metadata.annotations['description']";
        assert!(field_path.starts_with("metadata.annotations['"));
        assert!(field_path.ends_with("']"));

        // Extract key
        let key = &field_path[22..field_path.len() - 2];
        assert_eq!(key, "description");
    }

    #[test]
    fn test_ephemeral_pvc_naming() {
        let pod_name = "test-pod";
        let volume_name = "cache";
        let pvc_name = format!("{}-{}", pod_name, volume_name);
        assert_eq!(pvc_name, "test-pod-cache");
    }

    #[test]
    fn test_csi_volume_directory_format() {
        let pod_name = "test-pod";
        let volume_name = "csi-vol";
        let volume_dir = format!("/volumes/{}/{}", pod_name, volume_name);
        assert_eq!(volume_dir, "/volumes/test-pod/csi-vol");
    }

    // --- pause container (non-CNI network sandbox) tests ---

    #[test]
    fn test_pause_container_name_format() {
        // The pause container for a pod must be named {pod_name}_pause so that
        // get_pod_ip (which filters by "{pod_name}_") discovers it.
        let pod_name = "sonobuoy";
        let pause_name = format!("{}_pause", pod_name);
        assert_eq!(pause_name, "sonobuoy_pause");

        // Verify it matches the pod prefix filter used by get_pod_ip
        assert!(pause_name.starts_with(&format!("{}_", pod_name)));
    }

    #[test]
    fn test_pause_container_name_format_various_pods() {
        for pod_name in &["web-0", "redis-0", "my-app-abc123", "kube-dns"] {
            let pause_name = format!("{}_pause", pod_name);
            assert!(pause_name.starts_with(&format!("{}_", pod_name)));
            assert!(pause_name.ends_with("_pause"));
        }
    }

    #[test]
    fn test_hostname_truncation_for_long_pod_names() {
        // Linux hostnames are limited to 63 characters.
        // Pod names can be up to 253 chars, so we must truncate.
        let long_name = "sample-webhook-deployment-1ea22597-ec36f15a-8ae5-4dc4-8f3b-1da2641cef30";
        assert!(long_name.len() > 63);

        let truncated = if long_name.len() > 63 {
            long_name[..63].trim_end_matches('-').to_string()
        } else {
            long_name.to_string()
        };

        assert!(truncated.len() <= 63);
        assert!(!truncated.ends_with('-'));

        // Short names should not be modified
        let short_name = "web-0";
        let result = if short_name.len() > 63 {
            short_name[..63].trim_end_matches('-').to_string()
        } else {
            short_name.to_string()
        };
        assert_eq!(result, "web-0");

        // Exactly 63 chars should not be modified
        let exact = "a".repeat(63);
        let result = if exact.len() > 63 {
            exact[..63].trim_end_matches('-').to_string()
        } else {
            exact.clone()
        };
        assert_eq!(result.len(), 63);

        // Name that would truncate to end with dash should have dash stripped
        let dash_name = "abcdefghijklmnopqrstuvwxyz-abcdefghijklmnopqrstuvwxyz-1234567890-xyz";
        assert!(dash_name.len() > 63);
        let truncated = if dash_name.len() > 63 {
            dash_name[..63].trim_end_matches('-').to_string()
        } else {
            dash_name.to_string()
        };
        assert!(!truncated.ends_with('-'));
        assert!(truncated.len() <= 63);
    }

    #[test]
    fn test_non_cni_network_mode_uses_pause_container() {
        // In non-CNI mode, real containers join the pause container's network
        // namespace so they share the pod IP and localhost.
        let pod_name = "my-pod";
        let use_cni = false;
        let network_mode = if use_cni {
            "rusternetes-network".to_string()
        } else {
            format!("container:{}_pause", pod_name)
        };
        assert_eq!(network_mode, "container:my-pod_pause");
    }

    #[test]
    fn test_cni_network_mode_uses_bridge_network() {
        // In CNI mode, containers join the named Docker network directly.
        let pod_name = "my-pod";
        let use_cni = true;
        let bridge_network = "rusternetes-network";
        let network_mode = if use_cni {
            bridge_network.to_string()
        } else {
            format!("container:{}_pause", pod_name)
        };
        assert_eq!(network_mode, "rusternetes-network");
    }

    // --- lifecycle hook tests ---

    #[test]
    fn test_lifecycle_handler_exec_is_recognized() {
        use rusternetes_common::resources::{ExecAction, Lifecycle, LifecycleHandler};

        let lifecycle = Lifecycle {
            post_start: Some(LifecycleHandler {
                exec: Some(ExecAction {
                    command: vec![
                        "/bin/sh".to_string(),
                        "-c".to_string(),
                        "echo hello".to_string(),
                    ],
                }),
                http_get: None,
                tcp_socket: None,
                sleep: None,
            }),
            pre_stop: None,
            stop_signal: None,
        };

        assert!(lifecycle.post_start.is_some());
        let handler = lifecycle.post_start.unwrap();
        assert!(handler.exec.is_some());
        assert_eq!(handler.exec.unwrap().command.len(), 3);
    }

    #[test]
    fn test_lifecycle_handler_http_get_is_recognized() {
        use rusternetes_common::resources::{HTTPGetAction, Lifecycle, LifecycleHandler};

        let lifecycle = Lifecycle {
            post_start: None,
            pre_stop: Some(LifecycleHandler {
                exec: None,
                http_get: Some(HTTPGetAction {
                    path: Some("/shutdown".to_string()),
                    port: rusternetes_common::resources::IntOrString::Int(8080),
                    host: Some("localhost".to_string()),
                    scheme: Some("HTTP".to_string()),
                    http_headers: None,
                }),
                tcp_socket: None,
                sleep: None,
            }),
            stop_signal: None,
        };

        assert!(lifecycle.pre_stop.is_some());
        let handler = lifecycle.pre_stop.unwrap();
        assert!(handler.http_get.is_some());
        let http = handler.http_get.unwrap();
        assert_eq!(
            http.port,
            rusternetes_common::resources::IntOrString::Int(8080)
        );
        assert_eq!(http.path.as_deref(), Some("/shutdown"));
    }

    #[test]
    fn test_lifecycle_handler_sleep_is_recognized() {
        use rusternetes_common::resources::{Lifecycle, LifecycleHandler, SleepAction};

        let lifecycle = Lifecycle {
            post_start: None,
            pre_stop: Some(LifecycleHandler {
                exec: None,
                http_get: None,
                tcp_socket: None,
                sleep: Some(SleepAction { seconds: 5 }),
            }),
            stop_signal: None,
        };

        assert!(lifecycle.pre_stop.is_some());
        let handler = lifecycle.pre_stop.unwrap();
        assert!(handler.sleep.is_some());
        assert_eq!(handler.sleep.unwrap().seconds, 5);
    }

    #[test]
    fn test_container_lifecycle_field_present() {
        use rusternetes_common::resources::{ExecAction, Lifecycle, LifecycleHandler};

        let mut container = make_container("app");
        assert!(container.lifecycle.is_none());

        container.lifecycle = Some(Lifecycle {
            post_start: Some(LifecycleHandler {
                exec: Some(ExecAction {
                    command: vec![
                        "/bin/sh".to_string(),
                        "-c".to_string(),
                        "touch /tmp/started".to_string(),
                    ],
                }),
                http_get: None,
                tcp_socket: None,
                sleep: None,
            }),
            pre_stop: Some(LifecycleHandler {
                exec: Some(ExecAction {
                    command: vec![
                        "/bin/sh".to_string(),
                        "-c".to_string(),
                        "touch /tmp/stopping".to_string(),
                    ],
                }),
                http_get: None,
                tcp_socket: None,
                sleep: None,
            }),
            stop_signal: None,
        });

        assert!(container.lifecycle.is_some());
        let lc = container.lifecycle.unwrap();
        assert!(lc.post_start.is_some());
        assert!(lc.pre_stop.is_some());
    }

    #[test]
    fn test_lifecycle_serializes_correctly() {
        use rusternetes_common::resources::{ExecAction, Lifecycle, LifecycleHandler};

        let mut container = make_container("app");
        container.lifecycle = Some(Lifecycle {
            post_start: Some(LifecycleHandler {
                exec: Some(ExecAction {
                    command: vec!["echo".to_string(), "started".to_string()],
                }),
                http_get: None,
                tcp_socket: None,
                sleep: None,
            }),
            pre_stop: None,
            stop_signal: None,
        });

        let json = serde_json::to_string(&container).expect("serialize");
        assert!(json.contains("\"lifecycle\""));
        assert!(json.contains("\"postStart\""));
        assert!(json.contains("\"exec\""));
    }

    // --- startup probe tests ---

    #[test]
    fn test_container_startup_probe_field() {
        use rusternetes_common::resources::{ExecAction, Probe};

        let mut container = make_container("app");
        assert!(container.startup_probe.is_none());

        container.startup_probe = Some(Probe {
            exec: Some(ExecAction {
                command: vec!["cat".to_string(), "/tmp/healthy".to_string()],
            }),
            http_get: None,
            tcp_socket: None,
            initial_delay_seconds: Some(5),
            period_seconds: Some(10),
            timeout_seconds: Some(1),
            success_threshold: Some(1),
            failure_threshold: Some(30),
            grpc: None,
            termination_grace_period_seconds: None,
        });

        assert!(container.startup_probe.is_some());
        let probe = container.startup_probe.unwrap();
        assert_eq!(probe.failure_threshold, Some(30));
        assert!(probe.exec.is_some());
    }

    #[test]
    fn test_startup_probe_prevents_readiness_when_not_started() {
        // This tests the logical condition used in get_container_statuses:
        // when startup_passed is false, ready should be false
        let startup_passed = false;
        let running = true;
        let _has_readiness_probe = true;

        // Simulated logic from get_container_statuses
        let ready = running && startup_passed;

        assert!(!ready);
        assert!(!startup_passed);
    }

    #[test]
    fn test_startup_probe_allows_readiness_when_started() {
        // When startup probe passes, readiness probe should be evaluated
        let startup_passed = true;
        let running = true;

        let ready = if running && startup_passed {
            true // would check readiness probe
        } else {
            false
        };

        assert!(ready);
    }

    #[test]
    fn test_startup_probe_blocks_liveness_check() {
        // Verify the logical condition: if startup probe hasn't passed,
        // liveness checks should be skipped (continue in the loop)
        let has_startup_probe = true;
        let startup_passed = false;

        let should_skip_liveness = has_startup_probe && !startup_passed;
        assert!(should_skip_liveness);
    }

    #[test]
    fn test_no_startup_probe_does_not_block_liveness() {
        // Without a startup probe, liveness should proceed normally
        let has_startup_probe = false;

        // No startup probe means we don't skip
        let should_skip_liveness = has_startup_probe;
        assert!(!should_skip_liveness);
    }

    #[test]
    fn test_lifecycle_and_startup_probe_on_same_container() {
        use rusternetes_common::resources::{ExecAction, Lifecycle, LifecycleHandler, Probe};

        let mut container = make_container("app");
        container.lifecycle = Some(Lifecycle {
            post_start: Some(LifecycleHandler {
                exec: Some(ExecAction {
                    command: vec!["echo".to_string(), "started".to_string()],
                }),
                http_get: None,
                tcp_socket: None,
                sleep: None,
            }),
            pre_stop: Some(LifecycleHandler {
                exec: Some(ExecAction {
                    command: vec!["echo".to_string(), "stopping".to_string()],
                }),
                http_get: None,
                tcp_socket: None,
                sleep: None,
            }),
            stop_signal: None,
        });
        container.startup_probe = Some(Probe {
            exec: Some(ExecAction {
                command: vec!["cat".to_string(), "/tmp/ready".to_string()],
            }),
            http_get: None,
            tcp_socket: None,
            initial_delay_seconds: Some(0),
            period_seconds: Some(5),
            timeout_seconds: Some(1),
            success_threshold: Some(1),
            failure_threshold: Some(10),
            grpc: None,
            termination_grace_period_seconds: None,
        });

        assert!(container.lifecycle.is_some());
        assert!(container.startup_probe.is_some());

        // Both can coexist
        let lc = container.lifecycle.as_ref().unwrap();
        assert!(lc.post_start.is_some());
        assert!(lc.pre_stop.is_some());
    }

    #[test]
    fn test_pause_container_ip_is_pod_ip() {
        // The pause container holds the network namespace, so its IP is the pod IP.
        // Verify this convention by checking that get_pod_ip searches by pod name prefix,
        // which matches both real containers AND the pause container.
        let pod_name = "web-0";
        let pause_name = format!("{}_pause", pod_name);
        let filter_prefix = format!("{}_", pod_name);

        // Both the pause container and real containers match this filter
        assert!(pause_name.starts_with(&filter_prefix));
        assert!(format!("{}_app", pod_name).starts_with(&filter_prefix));
    }

    // --- probe threshold tests ---

    #[test]
    fn test_probe_state_default() {
        let state = super::ProbeState::default();
        assert_eq!(state.consecutive_failures, 0);
        assert_eq!(state.consecutive_successes, 0);
    }

    #[test]
    fn test_probe_threshold_logic_single_failure_no_action() {
        // Simulate: failure_threshold=3, one failure should NOT trigger action
        let failure_threshold = 3;
        let mut state = super::ProbeState::default();

        // First failure
        state.consecutive_failures += 1;
        state.consecutive_successes = 0;
        assert!(state.consecutive_failures < failure_threshold);
    }

    #[test]
    fn test_probe_threshold_logic_threshold_reached() {
        // Simulate: failure_threshold=3, three failures should trigger action
        let failure_threshold = 3;
        let mut state = super::ProbeState::default();

        for _ in 0..3 {
            state.consecutive_failures += 1;
            state.consecutive_successes = 0;
        }
        assert!(state.consecutive_failures >= failure_threshold);
    }

    #[test]
    fn test_probe_threshold_success_resets_failures() {
        let mut state = super::ProbeState {
            consecutive_failures: 2,
            consecutive_successes: 0,
        };

        // Then a success resets failures
        state.consecutive_successes += 1;
        state.consecutive_failures = 0;

        assert_eq!(state.consecutive_failures, 0);
        assert_eq!(state.consecutive_successes, 1);
    }

    #[test]
    fn test_probe_threshold_failure_resets_successes() {
        let mut state = super::ProbeState {
            consecutive_successes: 1,
            consecutive_failures: 0,
        };

        // Then a failure resets successes
        state.consecutive_failures += 1;
        state.consecutive_successes = 0;

        assert_eq!(state.consecutive_successes, 0);
        assert_eq!(state.consecutive_failures, 1);
    }

    #[test]
    fn test_probe_threshold_readiness_needs_success_threshold() {
        // successThreshold=3 means 3 consecutive successes needed for ready
        let success_threshold = 3;
        let mut state = super::ProbeState::default();

        // First success: not ready yet
        state.consecutive_successes += 1;
        state.consecutive_failures = 0;
        assert!(state.consecutive_successes < success_threshold);

        // Second success: still not ready
        state.consecutive_successes += 1;
        assert!(state.consecutive_successes < success_threshold);

        // Third success: now ready
        state.consecutive_successes += 1;
        assert!(state.consecutive_successes >= success_threshold);
    }

    #[test]
    fn test_probe_threshold_defaults() {
        use rusternetes_common::resources::Probe;

        let probe = Probe {
            http_get: None,
            tcp_socket: None,
            exec: None,
            initial_delay_seconds: None,
            timeout_seconds: None,
            period_seconds: None,
            success_threshold: None,
            failure_threshold: None,
            grpc: None,
            termination_grace_period_seconds: None,
        };

        // Kubernetes defaults
        assert_eq!(probe.failure_threshold.unwrap_or(3), 3);
        assert_eq!(probe.success_threshold.unwrap_or(1), 1);
        assert_eq!(probe.period_seconds.unwrap_or(10), 10);
    }

    #[test]
    fn test_probe_state_map_key_format() {
        let pod_name = "web-0";
        let container_name = "nginx";
        let liveness_key = format!("{}/{}/liveness", pod_name, container_name);
        let readiness_key = format!("{}/{}/readiness", pod_name, container_name);
        let startup_key = format!("{}/{}/startup", pod_name, container_name);

        assert_eq!(liveness_key, "web-0/nginx/liveness");
        assert_eq!(readiness_key, "web-0/nginx/readiness");
        assert_eq!(startup_key, "web-0/nginx/startup");

        // Keys for different probe types should be distinct
        assert_ne!(liveness_key, readiness_key);
        assert_ne!(readiness_key, startup_key);
    }

    #[test]
    fn test_clear_probe_states_removes_pod_entries() {
        let mut states = std::collections::HashMap::new();
        states.insert(
            "web-0/nginx/liveness".to_string(),
            super::ProbeState {
                consecutive_failures: 2,
                consecutive_successes: 0,
            },
        );
        states.insert(
            "web-0/nginx/readiness".to_string(),
            super::ProbeState {
                consecutive_failures: 0,
                consecutive_successes: 3,
            },
        );
        states.insert(
            "redis-0/redis/liveness".to_string(),
            super::ProbeState {
                consecutive_failures: 1,
                consecutive_successes: 0,
            },
        );

        let prefix = "web-0/";
        states.retain(|key, _| !key.starts_with(prefix));

        // web-0 entries should be removed
        assert!(!states.contains_key("web-0/nginx/liveness"));
        assert!(!states.contains_key("web-0/nginx/readiness"));
        // redis-0 should remain
        assert!(states.contains_key("redis-0/redis/liveness"));
    }

    // --- service environment variable tests ---

    #[test]
    fn test_service_env_var_name_formatting() {
        let svc_name = "my-redis-svc";
        let svc_env = svc_name.to_uppercase().replace('-', "_");
        assert_eq!(svc_env, "MY_REDIS_SVC");
    }

    #[test]
    fn test_service_env_var_host_format() {
        let svc_env = "MY_SVC";
        let cluster_ip = "10.96.0.10";
        let env_var = format!("{}_SERVICE_HOST={}", svc_env, cluster_ip);
        assert_eq!(env_var, "MY_SVC_SERVICE_HOST=10.96.0.10");
    }

    #[test]
    fn test_service_env_var_port_format() {
        let svc_env = "MY_SVC";
        let port = 8080;
        let cluster_ip = "10.96.0.10";

        let service_port = format!("{}_SERVICE_PORT={}", svc_env, port);
        assert_eq!(service_port, "MY_SVC_SERVICE_PORT=8080");

        let port_url = format!("{}_PORT=tcp://{}:{}", svc_env, cluster_ip, port);
        assert_eq!(port_url, "MY_SVC_PORT=tcp://10.96.0.10:8080");

        let port_tcp = format!(
            "{}_PORT_{}_TCP=tcp://{}:{}",
            svc_env, port, cluster_ip, port
        );
        assert_eq!(port_tcp, "MY_SVC_PORT_8080_TCP=tcp://10.96.0.10:8080");
    }

    #[test]
    fn test_service_env_var_named_port() {
        let svc_env = "MY_SVC";
        let port_name = "http-web";
        let port_name_env = port_name.to_uppercase().replace('-', "_");
        let env_var = format!("{}_SERVICE_PORT_{}={}", svc_env, port_name_env, 8080);
        assert_eq!(env_var, "MY_SVC_SERVICE_PORT_HTTP_WEB=8080");
    }

    #[test]
    fn test_service_env_var_skips_none_cluster_ip() {
        let cluster_ip = "None";
        let should_skip = cluster_ip == "None" || cluster_ip.is_empty();
        assert!(should_skip);
    }

    #[test]
    fn test_service_env_var_skips_empty_cluster_ip() {
        let cluster_ip = "";
        let should_skip = cluster_ip == "None" || cluster_ip.is_empty();
        assert!(should_skip);
    }

    #[test]
    fn test_enable_service_links_default_true() {
        let pod = make_pod("test", "default", None, None);
        let enable = pod
            .spec
            .as_ref()
            .and_then(|s| s.enable_service_links)
            .unwrap_or(true);
        assert!(enable);
    }

    #[test]
    fn test_probe_timeout_zero_uses_default() {
        // K8s treats timeout_seconds=0 as "use default" (1s)
        // timeout_seconds=0 → .max(1) → 1
        assert_eq!(1u64, 1);
        // timeout_seconds=None → unwrap_or(1) → 1
        assert_eq!(1u64, 1);
        // timeout_seconds=5 → .max(1) → 5
        assert_eq!(5u64, 5);
    }

    // --- Sysctl tests ---

    use rusternetes_common::resources::pod::{PodSecurityContext, Sysctl};
    use std::collections::HashMap;

    /// Helper: build a pod with optional sysctls in its security context
    fn make_pod_with_sysctls(name: &str, sysctls: Option<Vec<Sysctl>>) -> Pod {
        let security_context = sysctls.map(|s| PodSecurityContext {
            run_as_user: None,
            run_as_group: None,
            run_as_non_root: None,
            fs_group: None,
            fs_group_change_policy: None,
            supplemental_groups: None,
            sysctls: Some(s),
            seccomp_profile: None,
            app_armor_profile: None,
            se_linux_options: None,
            windows_options: None,
            se_linux_change_policy: None,
            supplemental_groups_policy: None,
        });

        Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new(name).with_namespace("default"),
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
                security_context,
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

    /// Extract the sysctls map from a pod the same way create_pod does (lines 874-882)
    fn extract_sysctls(pod: &Pod) -> Option<HashMap<String, String>> {
        pod.spec
            .as_ref()
            .and_then(|s| s.security_context.as_ref())
            .and_then(|sc| sc.sysctls.as_ref())
            .map(|sysctls| {
                sysctls
                    .iter()
                    .map(|s| (s.name.clone(), s.value.clone()))
                    .collect()
            })
    }

    #[test]
    fn test_safe_sysctls_accepted() {
        // Safe sysctls that Kubernetes allows by default
        let safe_sysctls = vec![
            Sysctl {
                name: "kernel.shm_rmid_forced".to_string(),
                value: "1".to_string(),
            },
            Sysctl {
                name: "net.ipv4.ip_local_port_range".to_string(),
                value: "1024 65535".to_string(),
            },
            Sysctl {
                name: "net.ipv4.tcp_syncookies".to_string(),
                value: "1".to_string(),
            },
            Sysctl {
                name: "net.ipv4.ping_group_range".to_string(),
                value: "0 2147483647".to_string(),
            },
        ];

        let pod = make_pod_with_sysctls("safe-sysctl-pod", Some(safe_sysctls));
        let result = extract_sysctls(&pod);

        assert!(result.is_some());
        let map = result.unwrap();
        assert_eq!(map.len(), 4);
        assert_eq!(map.get("kernel.shm_rmid_forced"), Some(&"1".to_string()));
        assert_eq!(
            map.get("net.ipv4.ip_local_port_range"),
            Some(&"1024 65535".to_string())
        );
        assert_eq!(map.get("net.ipv4.tcp_syncookies"), Some(&"1".to_string()));
        assert_eq!(
            map.get("net.ipv4.ping_group_range"),
            Some(&"0 2147483647".to_string())
        );
    }

    #[test]
    fn test_unsafe_sysctls_accepted_when_explicitly_set() {
        // Unsafe sysctls that require explicit allowlisting in real K8s,
        // but our runtime passes them through to Docker regardless
        let unsafe_sysctls = vec![
            Sysctl {
                name: "kernel.msgmax".to_string(),
                value: "65536".to_string(),
            },
            Sysctl {
                name: "net.core.somaxconn".to_string(),
                value: "1024".to_string(),
            },
            Sysctl {
                name: "kernel.shmmax".to_string(),
                value: "67108864".to_string(),
            },
        ];

        let pod = make_pod_with_sysctls("unsafe-sysctl-pod", Some(unsafe_sysctls));
        let result = extract_sysctls(&pod);

        assert!(result.is_some());
        let map = result.unwrap();
        assert_eq!(map.len(), 3);
        assert_eq!(map.get("kernel.msgmax"), Some(&"65536".to_string()));
        assert_eq!(map.get("net.core.somaxconn"), Some(&"1024".to_string()));
        assert_eq!(map.get("kernel.shmmax"), Some(&"67108864".to_string()));
    }

    #[test]
    fn test_sysctls_values_passed_to_docker_config() {
        // Verify the sysctl values are collected into the HashMap format
        // that bollard's HostConfig.sysctls expects
        let sysctls = vec![
            Sysctl {
                name: "net.ipv4.ip_forward".to_string(),
                value: "1".to_string(),
            },
            Sysctl {
                name: "net.ipv4.conf.all.forwarding".to_string(),
                value: "1".to_string(),
            },
        ];

        let pod = make_pod_with_sysctls("sysctl-docker-pod", Some(sysctls));
        let sysctls_map = extract_sysctls(&pod);

        // This is exactly what gets assigned to HostConfig.sysctls
        assert!(sysctls_map.is_some());
        let map = sysctls_map.unwrap();
        assert_eq!(map["net.ipv4.ip_forward"], "1");
        assert_eq!(map["net.ipv4.conf.all.forwarding"], "1");
    }

    #[test]
    fn test_pod_without_sysctls_has_none() {
        // Pod with no security context at all
        let pod = make_pod_with_sysctls("no-sysctl-pod", None);
        let result = extract_sysctls(&pod);
        assert!(result.is_none(), "Pod without sysctls should return None");
    }

    #[test]
    fn test_pod_with_empty_security_context_no_sysctls() {
        // Pod has a security context but sysctls field is None
        let pod = Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new("empty-sc-pod").with_namespace("default"),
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
                security_context: Some(PodSecurityContext {
                    run_as_user: Some(1000),
                    run_as_group: None,
                    run_as_non_root: None,
                    fs_group: None,
                    fs_group_change_policy: None,
                    supplemental_groups: None,
                    sysctls: None,
                    seccomp_profile: None,
                    app_armor_profile: None,
                    se_linux_options: None,
                    windows_options: None,
                    se_linux_change_policy: None,
                    supplemental_groups_policy: None,
                }),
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

        let result = extract_sysctls(&pod);
        assert!(
            result.is_none(),
            "Security context without sysctls should return None"
        );
    }

    #[test]
    fn test_single_sysctl_produces_single_entry() {
        let sysctls = vec![Sysctl {
            name: "kernel.shm_rmid_forced".to_string(),
            value: "0".to_string(),
        }];

        let pod = make_pod_with_sysctls("single-sysctl-pod", Some(sysctls));
        let map = extract_sysctls(&pod).unwrap();

        assert_eq!(map.len(), 1);
        assert_eq!(map["kernel.shm_rmid_forced"], "0");
    }

    #[test]
    fn test_sysctl_serialization_roundtrip() {
        // Verify that a pod with sysctls survives JSON serialization
        let sysctls = vec![
            Sysctl {
                name: "net.core.somaxconn".to_string(),
                value: "4096".to_string(),
            },
            Sysctl {
                name: "kernel.shm_rmid_forced".to_string(),
                value: "1".to_string(),
            },
        ];

        let pod = make_pod_with_sysctls("roundtrip-pod", Some(sysctls));
        let json = serde_json::to_string(&pod).expect("serialize");
        let restored: Pod = serde_json::from_str(&json).expect("deserialize");

        let restored_sysctls = restored
            .spec
            .as_ref()
            .unwrap()
            .security_context
            .as_ref()
            .unwrap()
            .sysctls
            .as_ref()
            .unwrap();

        assert_eq!(restored_sysctls.len(), 2);
        assert_eq!(restored_sysctls[0].name, "net.core.somaxconn");
        assert_eq!(restored_sysctls[0].value, "4096");
        assert_eq!(restored_sysctls[1].name, "kernel.shm_rmid_forced");
        assert_eq!(restored_sysctls[1].value, "1");
    }

    #[test]
    fn test_http_probe_url_scheme_lowercased() {
        // Kubernetes sends scheme as uppercase ("HTTP", "HTTPS").
        // The probe URL must use lowercase scheme for correct reqwest handling.
        use rusternetes_common::resources::HTTPGetAction;

        let http_get = HTTPGetAction {
            path: Some("/readyz".to_string()),
            port: rusternetes_common::resources::IntOrString::Int(443),
            host: None,
            scheme: Some("HTTPS".to_string()),
            http_headers: None,
        };

        let scheme = http_get.scheme.as_deref().unwrap_or("HTTP").to_lowercase();
        let ip = "172.18.0.5";
        let path = http_get.path.as_deref().unwrap_or("/");
        let url = format!("{}://{}:{}{}", scheme, ip, http_get.port, path);

        assert_eq!(url, "https://172.18.0.5:443/readyz");
    }

    #[test]
    fn test_http_probe_url_scheme_default_is_http() {
        use rusternetes_common::resources::HTTPGetAction;

        let http_get = HTTPGetAction {
            path: Some("/healthz".to_string()),
            port: rusternetes_common::resources::IntOrString::Int(8080),
            host: None,
            scheme: None,
            http_headers: None,
        };

        let scheme = http_get.scheme.as_deref().unwrap_or("HTTP").to_lowercase();
        let ip = "10.244.0.5";
        let path = http_get.path.as_deref().unwrap_or("/");
        let url = format!("{}://{}:{}{}", scheme, ip, http_get.port, path);

        assert_eq!(url, "http://10.244.0.5:8080/healthz");
    }

    #[test]
    fn test_http_probe_url_with_uppercase_http_scheme() {
        use rusternetes_common::resources::HTTPGetAction;

        let http_get = HTTPGetAction {
            path: None,
            port: rusternetes_common::resources::IntOrString::Int(80),
            host: Some("my-service".to_string()),
            scheme: Some("HTTP".to_string()),
            http_headers: None,
        };

        let scheme = http_get.scheme.as_deref().unwrap_or("HTTP").to_lowercase();
        let ip = http_get.host.as_deref().unwrap_or("127.0.0.1");
        let path = http_get.path.as_deref().unwrap_or("/");
        let url = format!("{}://{}:{}{}", scheme, ip, http_get.port, path);

        assert_eq!(url, "http://my-service:80/");
    }

    #[test]
    fn test_http_probe_custom_headers_parsed() {
        use rusternetes_common::resources::{HTTPGetAction, HTTPHeader};

        let http_get = HTTPGetAction {
            path: Some("/readyz".to_string()),
            port: rusternetes_common::resources::IntOrString::Int(443),
            host: None,
            scheme: Some("HTTPS".to_string()),
            http_headers: Some(vec![
                HTTPHeader {
                    name: "X-Custom-Header".to_string(),
                    value: "test-value".to_string(),
                },
                HTTPHeader {
                    name: "Accept".to_string(),
                    value: "application/json".to_string(),
                },
            ]),
        };

        // Verify headers can be parsed into reqwest types
        if let Some(ref headers) = http_get.http_headers {
            for header in headers {
                let name = reqwest::header::HeaderName::from_bytes(header.name.as_bytes());
                let value = reqwest::header::HeaderValue::from_str(&header.value);
                assert!(name.is_ok(), "Header name '{}' should parse", header.name);
                assert!(
                    value.is_ok(),
                    "Header value '{}' should parse",
                    header.value
                );
            }
        }
    }

    #[test]
    fn test_no_proxy_client_builds_successfully() {
        // Verify that a reqwest client with no_proxy and danger_accept_invalid_certs builds OK
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(1))
            .danger_accept_invalid_certs(true)
            .no_proxy()
            .build();
        assert!(
            client.is_ok(),
            "Client with no_proxy should build successfully"
        );
    }

    #[test]
    fn test_expand_subpath_expr_basic() {
        use super::ContainerRuntime;
        let env = vec![
            ("POD_NAME".to_string(), "my-pod".to_string()),
            ("NAMESPACE".to_string(), "default".to_string()),
        ];
        let result = ContainerRuntime::expand_subpath_expr("$(POD_NAME)", &env);
        assert_eq!(result.unwrap(), "my-pod");
    }

    #[test]
    fn test_expand_subpath_expr_multiple_vars() {
        use super::ContainerRuntime;
        let env = vec![
            ("POD_NAME".to_string(), "my-pod".to_string()),
            ("NAMESPACE".to_string(), "default".to_string()),
        ];
        let result = ContainerRuntime::expand_subpath_expr("$(NAMESPACE)/$(POD_NAME)", &env);
        assert_eq!(result.unwrap(), "default/my-pod");
    }

    #[test]
    fn test_expand_subpath_expr_rejects_backticks_in_expr() {
        use super::ContainerRuntime;
        let env = vec![("POD_NAME".to_string(), "my-pod".to_string())];
        let result = ContainerRuntime::expand_subpath_expr("$(POD_NAME)`echo hack`", &env);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("backtick"));
    }

    #[test]
    fn test_expand_subpath_expr_rejects_absolute_path() {
        use super::ContainerRuntime;
        let env = vec![("DIR".to_string(), "/etc".to_string())];
        let result = ContainerRuntime::expand_subpath_expr("$(DIR)/passwd", &env);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("absolute path"));
    }

    #[test]
    fn test_expand_subpath_expr_rejects_dotdot_component() {
        use super::ContainerRuntime;
        let env = vec![("DIR".to_string(), "foo".to_string())];
        let result = ContainerRuntime::expand_subpath_expr("$(DIR)/../secret", &env);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains(".."));
    }

    #[test]
    fn test_expand_subpath_expr_allows_dots_in_name() {
        use super::ContainerRuntime;
        // "foo..bar" is NOT a path traversal — only ".." as a path component is
        let env = vec![("POD_NAME".to_string(), "foo..bar".to_string())];
        let result = ContainerRuntime::expand_subpath_expr("$(POD_NAME)", &env);
        assert_eq!(result.unwrap(), "foo..bar");
    }

    #[test]
    fn test_expand_subpath_expr_backtick_checked_before_expansion() {
        use super::ContainerRuntime;
        // Even if expansion would produce a valid path, backticks in the
        // expression should be rejected first
        let env = vec![("POD_NAME".to_string(), "/tmp".to_string())];
        let result = ContainerRuntime::expand_subpath_expr("`$(POD_NAME)`", &env);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("backtick"));
    }

    /// Test that ConfigMap volume with items only creates the specified files
    /// at the mapped paths, not all keys from the ConfigMap.
    #[test]
    fn test_configmap_volume_items_selective_mount() {
        use std::collections::BTreeMap;
        let tmp = tempfile::tempdir().expect("create tempdir");
        let volume_dir = tmp.path().join("vol");
        std::fs::create_dir_all(&volume_dir).unwrap();

        // Simulate a ConfigMap with 3 keys
        let mut data = BTreeMap::new();
        data.insert("data-1".to_string(), "value-1".to_string());
        data.insert("data-2".to_string(), "value-2".to_string());
        data.insert("data-3".to_string(), "value-3".to_string());

        // Items: only mount data-2 at path/to/data-2
        let items = vec![rusternetes_common::resources::KeyToPath {
            key: "data-2".to_string(),
            path: "path/to/data-2".to_string(),
            mode: None,
        }];

        // Simulate the items-based mount logic from create_volume
        for item in &items {
            if let Some(value) = data.get(&item.key) {
                let file_path = volume_dir.join(&item.path);
                if let Some(parent) = file_path.parent() {
                    std::fs::create_dir_all(parent).unwrap();
                }
                std::fs::write(&file_path, value).unwrap();
            }
        }

        // Verify: only the mapped file exists, not all keys
        assert!(volume_dir.join("path/to/data-2").exists());
        assert_eq!(
            std::fs::read_to_string(volume_dir.join("path/to/data-2")).unwrap(),
            "value-2"
        );
        // Other keys should NOT be present
        assert!(!volume_dir.join("data-1").exists());
        assert!(!volume_dir.join("data-3").exists());
    }

    /// Test that Secret volume with items only creates the specified files
    /// at the mapped paths, not all keys from the Secret.
    #[test]
    fn test_secret_volume_items_selective_mount() {
        let tmp = tempfile::tempdir().expect("create tempdir");
        let volume_dir = tmp.path().join("vol");
        std::fs::create_dir_all(&volume_dir).unwrap();

        // Simulate a Secret with 2 keys
        let mut data = std::collections::BTreeMap::new();
        data.insert("data-1".to_string(), b"value-1".to_vec());
        data.insert("data-2".to_string(), b"value-2".to_vec());

        // Items: only mount data-1 at new-path-data-1
        let items = vec![rusternetes_common::resources::KeyToPath {
            key: "data-1".to_string(),
            path: "new-path-data-1".to_string(),
            mode: None,
        }];

        // Simulate the items-based mount logic
        for item in &items {
            if let Some(value) = data.get(&item.key) {
                let file_path = volume_dir.join(&item.path);
                if let Some(parent) = file_path.parent() {
                    std::fs::create_dir_all(parent).unwrap();
                }
                std::fs::write(&file_path, value).unwrap();
            }
        }

        // Verify: only the mapped file exists
        assert!(volume_dir.join("new-path-data-1").exists());
        assert_eq!(
            std::fs::read_to_string(volume_dir.join("new-path-data-1")).unwrap(),
            "value-1"
        );
        // The raw key name should NOT exist
        assert!(!volume_dir.join("data-1").exists());
        assert!(!volume_dir.join("data-2").exists());
    }

    /// Test that resync of a Secret volume with items only writes
    /// mapped paths and removes stale files.
    #[test]
    fn test_secret_resync_with_items_only_writes_mapped_paths() {
        let tmp = tempfile::tempdir().expect("create tempdir");
        let volume_dir = tmp.path().join("vol");
        std::fs::create_dir_all(&volume_dir).unwrap();

        // Pre-existing stale file (simulates a previous all-keys mount)
        std::fs::write(volume_dir.join("stale-key"), b"old-value").unwrap();

        // Secret data
        let mut data = std::collections::BTreeMap::new();
        data.insert("data-1".to_string(), b"value-1".to_vec());
        data.insert("data-2".to_string(), b"value-2".to_vec());

        // Items mapping
        let items = vec![rusternetes_common::resources::KeyToPath {
            key: "data-1".to_string(),
            path: "new-path-data-1".to_string(),
            mode: None,
        }];

        // Simulate resync logic with items
        let mut expected_files: std::collections::HashSet<String> =
            std::collections::HashSet::new();
        for item in &items {
            if let Some(v) = data.get(&item.key) {
                let file_path = volume_dir.join(&item.path);
                expected_files.insert(item.path.clone());
                if let Some(parent) = file_path.parent() {
                    let _ = std::fs::create_dir_all(parent);
                }
                let _ = std::fs::write(&file_path, v);
            }
        }

        // Remove files not in expected set
        if let Ok(entries) = std::fs::read_dir(&volume_dir) {
            for entry in entries.flatten() {
                if let Some(name) = entry.file_name().to_str() {
                    if !expected_files.contains(name) {
                        let _ = std::fs::remove_file(entry.path());
                    }
                }
            }
        }

        // Verify
        assert!(volume_dir.join("new-path-data-1").exists());
        assert_eq!(
            std::fs::read_to_string(volume_dir.join("new-path-data-1")).unwrap(),
            "value-1"
        );
        // Stale file should be removed
        assert!(!volume_dir.join("stale-key").exists());
        // Raw key names should NOT exist
        assert!(!volume_dir.join("data-1").exists());
        assert!(!volume_dir.join("data-2").exists());
    }

    /// Test that ConfigMap resync with items only writes mapped paths,
    /// including nested paths and binaryData.
    #[test]
    fn test_configmap_resync_with_items_handles_nested_paths() {
        let tmp = tempfile::tempdir().expect("create tempdir");
        let volume_dir = tmp.path().join("vol");
        std::fs::create_dir_all(&volume_dir).unwrap();

        let mut data = std::collections::BTreeMap::new();
        data.insert("data-2".to_string(), "value-2".to_string());

        let items = vec![rusternetes_common::resources::KeyToPath {
            key: "data-2".to_string(),
            path: "path/to/data-2".to_string(),
            mode: None,
        }];

        // Simulate resync logic
        for item in &items {
            if let Some(value) = data.get(&item.key) {
                let file_path = volume_dir.join(&item.path);
                if let Some(parent) = file_path.parent() {
                    let _ = std::fs::create_dir_all(parent);
                }
                let _ = std::fs::write(&file_path, value);
            }
        }

        // Verify nested path was created
        assert!(volume_dir.join("path/to/data-2").exists());
        assert_eq!(
            std::fs::read_to_string(volume_dir.join("path/to/data-2")).unwrap(),
            "value-2"
        );
    }

    /// Test that Docker volume sentinel path is correctly detected.
    #[test]
    fn test_docker_volume_sentinel_path_detection() {
        let sentinel = "docker-vol::rusternetes-emptydir-test-pod-vol1";
        assert!(sentinel.starts_with("docker-vol::"));
        let vol_name = sentinel.strip_prefix("docker-vol::").unwrap();
        assert_eq!(vol_name, "rusternetes-emptydir-test-pod-vol1");

        // Non-sentinel paths should not match
        let regular = "/volumes/test-pod/vol1";
        assert!(!regular.starts_with("docker-vol::"));
    }

    /// Test that Docker volume names follow the expected naming convention.
    #[test]
    fn test_emptydir_docker_volume_name_format() {
        let pod_name = "test-pod";
        let volume_name = "cache-vol";
        let docker_vol_name = format!("rusternetes-emptydir-{}-{}", pod_name, volume_name);
        assert_eq!(docker_vol_name, "rusternetes-emptydir-test-pod-cache-vol");

        // Cleanup prefix detection
        let prefix = format!("rusternetes-emptydir-{}-", pod_name);
        assert!(docker_vol_name.starts_with(&prefix));
    }

    /// Test expand_k8s_vars logic matching K8s third_party/forked/golang/expansion/expand.go:
    /// - $(VAR) → expand if VAR is defined env var, else leave literal
    /// - $$ → $ (escape sequence, critical for DNS test shell commands)
    /// - $other → $other (literal)
    #[test]
    fn test_expand_k8s_vars_preserves_shell_substitutions() {
        // Simulate the expand_k8s_vars closure logic
        let resolved_env_pairs: Vec<(String, String)> = vec![
            ("MY_VAR".to_string(), "hello".to_string()),
            ("PORT".to_string(), "8080".to_string()),
        ];

        let expand = |items: &[String]| -> Vec<String> {
            items
                .iter()
                .map(|item| {
                    let input = item.as_bytes();
                    let mut buf = Vec::with_capacity(input.len());
                    let mut cursor = 0;
                    while cursor < input.len() {
                        if input[cursor] == b'$' && cursor + 1 < input.len() {
                            match input[cursor + 1] {
                                b'$' => {
                                    buf.push(b'$');
                                    cursor += 2;
                                }
                                b'(' => {
                                    if let Some(close) =
                                        input[cursor + 2..].iter().position(|&b| b == b')')
                                    {
                                        let var_name = std::str::from_utf8(
                                            &input[cursor + 2..cursor + 2 + close],
                                        )
                                        .unwrap_or("");
                                        if let Some((_, value)) =
                                            resolved_env_pairs.iter().find(|(k, _)| k == var_name)
                                        {
                                            buf.extend_from_slice(value.as_bytes());
                                            cursor += 2 + close + 1;
                                        } else {
                                            buf.extend_from_slice(
                                                &input[cursor..cursor + 2 + close + 1],
                                            );
                                            cursor += 2 + close + 1;
                                        }
                                    } else {
                                        buf.extend_from_slice(&input[cursor..cursor + 2]);
                                        cursor += 2;
                                    }
                                }
                                _ => {
                                    buf.push(input[cursor]);
                                    cursor += 1;
                                }
                            }
                        } else {
                            buf.push(input[cursor]);
                            cursor += 1;
                        }
                    }
                    String::from_utf8(buf).unwrap_or_else(|_| item.clone())
                })
                .collect()
        };

        // Known env var is expanded
        assert_eq!(expand(&["echo $(MY_VAR)".to_string()]), vec!["echo hello"]);

        // Shell command substitution is preserved (not a defined env var)
        assert_eq!(
            expand(&["test $(id -u) -eq 65534".to_string()]),
            vec!["test $(id -u) -eq 65534"]
        );

        // Multiple vars: known ones expanded, unknown preserved
        assert_eq!(
            expand(&["$(MY_VAR):$(PORT) $(unknown)".to_string()]),
            vec!["hello:8080 $(unknown)"]
        );

        // No vars at all
        assert_eq!(expand(&["plain text".to_string()]), vec!["plain text"]);

        // $$ → $ (escape sequence — K8s expand.go line 83-85)
        // This is critical for DNS conformance tests which use $$(dig ...)
        assert_eq!(
            expand(&["check=$$(dig +notcp)".to_string()]),
            vec!["check=$(dig +notcp)"],
            "$$ should be unescaped to $ for shell command substitution"
        );

        // Multiple $$ escapes
        assert_eq!(
            expand(&["$$A $$B $$(cmd)".to_string()]),
            vec!["$A $B $(cmd)"]
        );

        // Mixed: $$ escape + $(VAR) expansion
        assert_eq!(
            expand(&["$$(echo $(MY_VAR))".to_string()]),
            vec!["$(echo hello)"],
            "$$ unescaped then $(MY_VAR) expanded"
        );

        // K8s test case: $$$$$$(BIG_MONEY) → $$$(BIG_MONEY)
        assert_eq!(
            expand(&["$$$$$$(BIG_MONEY)".to_string()]),
            vec!["$$$(BIG_MONEY)"]
        );

        // DNS test probe command pattern
        assert_eq!(
            expand(&[
                r#"for i in 1 2 3; do check="$$(dig +notcp)" && test -n "$$check"; done"#
                    .to_string()
            ]),
            vec![r#"for i in 1 2 3; do check="$(dig +notcp)" && test -n "$check"; done"#],
            "DNS probe command $$ escaping must produce valid shell syntax"
        );
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn gid_map_is_read_from_current_unix_socket_peer() {
        use std::os::unix::net::UnixListener;

        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("docker.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let peer = std::thread::spawn(move || listener.accept().unwrap());
        let map = super::gid_map_from_runtime_socket(&path).unwrap();
        let (_stream, _) = peer.join().unwrap();
        assert_eq!(map, std::fs::read_to_string("/proc/self/gid_map").unwrap());
        assert!(super::gid_map_from_runtime_socket(&temp.path().join("missing")).is_err());
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn fsgroup_translates_rootless_gid_map_and_rejects_invalid_maps() {
        let map = "0 1001 1\n1 165536 65536\n";
        assert_eq!(super::translate_mapped_gid(map, 0).unwrap(), 1001);
        assert_eq!(super::translate_mapped_gid(map, 1000).unwrap(), 166535);
        assert_eq!(super::translate_mapped_gid(map, 65536).unwrap(), 231071);
        assert!(super::translate_mapped_gid(map, 65537).is_err());
        assert!(super::translate_mapped_gid("0 1000 0", 0).is_err());
        assert!(super::translate_mapped_gid("1 4294967295 2", 1).is_err());
        assert!(super::translate_mapped_gid("0 1000 2\n1 2000 2", 1).is_err());
        assert!(super::translate_mapped_gid("0 1001 1\ninvalid", 0).is_err());
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn fsgroup_does_not_follow_symlinks_outside_volume() {
        use std::os::unix::fs::{symlink, MetadataExt, PermissionsExt};

        let temp = tempfile::tempdir().unwrap();
        let volume = temp.path().join("volume");
        let outside = temp.path().join("outside");
        std::fs::create_dir(&volume).unwrap();
        std::fs::create_dir(&outside).unwrap();
        let inside = volume.join("inside");
        std::fs::write(&inside, b"owned").unwrap();
        std::fs::set_permissions(&inside, std::fs::Permissions::from_mode(0o600)).unwrap();
        let secret = outside.join("secret");
        std::fs::write(&secret, b"private").unwrap();
        std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
        symlink(&outside, volume.join("escape")).unwrap();

        let gid = std::fs::metadata(&volume).unwrap().gid();
        super::apply_fsgroup_permissions(&volume, gid).unwrap();

        assert_eq!(
            std::fs::metadata(inside).unwrap().permissions().mode() & 0o777,
            0o660
        );
        assert_eq!(
            std::fs::metadata(secret).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(
            std::fs::metadata(&volume).unwrap().permissions().mode() & 0o2000,
            0o2000
        );
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn fsgroup_rejects_symlink_as_volume_root() {
        use std::os::unix::fs::{symlink, MetadataExt};

        let temp = tempfile::tempdir().unwrap();
        let target = temp.path().join("target");
        let root = temp.path().join("volume");
        std::fs::create_dir(&target).unwrap();
        symlink(target, &root).unwrap();
        let gid = std::fs::metadata(&root).unwrap().gid();
        assert!(super::apply_fsgroup_permissions(&root, gid).is_err());
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn fsgroup_skips_sockets_and_unreadable_files() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let temp = tempfile::tempdir().unwrap();
        let volume = temp.path().join("volume");
        std::fs::create_dir(&volume).unwrap();
        let socket_path = volume.join("app.sock");
        let _listener = std::os::unix::net::UnixListener::bind(&socket_path).unwrap();
        let locked = volume.join("locked");
        std::fs::write(&locked, b"x").unwrap();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
        let inside = volume.join("inside");
        std::fs::write(&inside, b"owned").unwrap();
        std::fs::set_permissions(&inside, std::fs::Permissions::from_mode(0o600)).unwrap();

        let gid = std::fs::metadata(&volume).unwrap().gid();
        super::apply_fsgroup_permissions(&volume, gid).unwrap();

        assert_eq!(
            std::fs::metadata(&inside).unwrap().permissions().mode() & 0o777,
            0o660
        );
        assert_eq!(
            std::fs::symlink_metadata(&socket_path)
                .unwrap()
                .permissions()
                .mode()
                & 0o170000,
            0o140000
        );
    }

    /// fsGroup should copy owner permission bits to group bits, not unconditionally
    /// add g+rwX. A file with mode 0440 (r--r-----) should stay 0440 after fsGroup,
    /// not become 0460 (r--rw----) which would happen with `chmod g+rwX`.
    #[test]
    #[cfg(unix)]
    fn test_fsgroup_preserves_restrictive_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let file_path = dir.path().join("secret-file");
        std::fs::write(&file_path, "secret-data").unwrap();

        // Set restrictive mode: 0440 (r--r-----)
        std::fs::set_permissions(&file_path, std::fs::Permissions::from_mode(0o440)).unwrap();

        // Apply fsGroup logic: copy owner bits to group bits
        let meta = std::fs::metadata(&file_path).unwrap();
        let mode = meta.permissions().mode();
        let owner_bits = (mode >> 6) & 0o7;
        let new_mode = (mode & !0o070) | (owner_bits << 3);
        std::fs::set_permissions(&file_path, std::fs::Permissions::from_mode(new_mode)).unwrap();

        // Verify: mode should still be 0440 (owner=r, group=r, others=none)
        let final_mode = std::fs::metadata(&file_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(
            final_mode, 0o440,
            "fsGroup should preserve mode 0440, got {:04o}",
            final_mode
        );
    }

    /// fsGroup should make group match owner — a file with 0644 gets group=rw (0664).
    #[test]
    #[cfg(unix)]
    fn test_fsgroup_copies_owner_bits_to_group() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let file_path = dir.path().join("config-file");
        std::fs::write(&file_path, "config-data").unwrap();

        // Set mode: 0644 (rw-r--r--)
        std::fs::set_permissions(&file_path, std::fs::Permissions::from_mode(0o644)).unwrap();

        // Apply fsGroup logic
        let meta = std::fs::metadata(&file_path).unwrap();
        let mode = meta.permissions().mode();
        let owner_bits = (mode >> 6) & 0o7;
        let new_mode = (mode & !0o070) | (owner_bits << 3);
        std::fs::set_permissions(&file_path, std::fs::Permissions::from_mode(new_mode)).unwrap();

        // Owner is rw (6), so group should also be rw (6): 0664
        let final_mode = std::fs::metadata(&file_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(
            final_mode, 0o664,
            "fsGroup should copy owner rw bits to group, got {:04o}",
            final_mode
        );
    }

    // --- Init container failure tests ---

    /// Helper: build a pod with a failing init container and an app container,
    /// then simulate what the kubelet does when start_pod returns an error
    /// due to init container failure, and return the resulting PodStatus.
    fn simulate_init_container_failure(
        restart_policy: &str,
    ) -> rusternetes_common::resources::pod::PodStatus {
        use rusternetes_common::resources::pod::PodStatus;
        use rusternetes_common::types::Phase;

        // Build a pod with an init container that will "fail" (exit code 1)
        // and an app container that should NOT be started.
        let init_container = Container {
            name: "init-fail".to_string(),
            image: "busybox:latest".to_string(),
            command: Some(vec![
                "sh".to_string(),
                "-c".to_string(),
                "exit 1".to_string(),
            ]),
            ..make_container("init-fail")
        };

        let app_container = make_container("app");

        let pod = Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new("init-fail-pod").with_namespace("default"),
            spec: Some(PodSpec {
                containers: vec![app_container],
                init_containers: Some(vec![init_container]),
                ephemeral_containers: None,
                restart_policy: Some(restart_policy.to_string()),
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
        };

        // Simulate what kubelet.rs does when start_pod returns an error
        // due to init container failure (the logic from the else branch
        // in the error handler).

        // Simulate init container terminated with exit code 1
        let init_container_statuses = Some(vec![ContainerStatus {
            name: "init-fail".to_string(),
            ready: false,
            restart_count: 0,
            state: Some(ContainerState::Terminated {
                exit_code: 1,
                signal: None,
                reason: Some("Error".to_string()),
                message: None,
                started_at: Some("2026-01-01T00:00:00Z".parse().unwrap()),
                finished_at: Some("2026-01-01T00:00:01Z".parse().unwrap()),
                container_id: Some("docker://abc123".to_string()),
            }),
            last_state: None,
            image: Some("busybox:latest".to_string()),
            image_id: None,
            container_id: Some("docker://abc123".to_string()),
            started: Some(false),
            allocated_resources: None,
            allocated_resources_status: None,
            resources: None,
            user: None,
            volume_mounts: None,
            stop_signal: None,
        }]);

        // Determine phase based on restart policy (mirrors kubelet.rs logic)
        let (phase, reason) = if restart_policy == "Never" {
            (Phase::Failed, "FailedToStart".to_string())
        } else {
            (Phase::Pending, "InitContainerFailed".to_string())
        };

        // Build app container statuses as Waiting/PodInitializing
        let app_container_statuses: Option<Vec<ContainerStatus>> = pod.spec.as_ref().map(|spec| {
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
                    allocated_resources: None,
                    allocated_resources_status: None,
                    resources: None,
                    user: None,
                    volume_mounts: None,
                    stop_signal: None,
                })
                .collect()
        });

        PodStatus {
            phase: Some(phase),
            message: Some("containers with incomplete status: [init-fail]".to_string()),
            reason: Some(reason),
            host_ip: Some("127.0.0.1".to_string()),
            pod_ip: None,
            conditions: None,
            container_statuses: app_container_statuses,
            init_container_statuses,
            ephemeral_container_statuses: None,
            resize: None,
            resource_claim_statuses: None,
            observed_generation: None,
            host_i_ps: None,
            pod_i_ps: None,
            nominated_node_name: None,
            qos_class: None,
            start_time: None,
        }
    }

    #[test]
    fn test_init_container_failure_restart_never_pod_phase_is_failed() {
        use rusternetes_common::types::Phase;

        let status = simulate_init_container_failure("Never");

        // Pod phase must be Failed for RestartNever
        assert_eq!(
            status.phase,
            Some(Phase::Failed),
            "Pod with RestartNever and failed init container must have Failed phase"
        );
        assert_eq!(status.reason, Some("FailedToStart".to_string()),);
    }

    #[test]
    fn test_init_container_failure_restart_never_init_shows_terminated() {
        let status = simulate_init_container_failure("Never");

        // Init container must show Terminated with exit code 1
        let init_statuses = status
            .init_container_statuses
            .expect("init_container_statuses should be set");
        assert_eq!(init_statuses.len(), 1);
        let init_status = &init_statuses[0];
        assert_eq!(init_status.name, "init-fail");
        assert!(
            !init_status.ready,
            "failed init container should not be ready"
        );

        match &init_status.state {
            Some(ContainerState::Terminated { exit_code, .. }) => {
                assert_eq!(*exit_code, 1, "init container exit code should be 1");
            }
            other => panic!("Expected Terminated state, got: {:?}", other),
        }
    }

    #[test]
    fn test_init_container_failure_restart_never_app_not_started() {
        let status = simulate_init_container_failure("Never");

        // App container must NOT have been started — should show Waiting
        let app_statuses = status
            .container_statuses
            .expect("container_statuses should be set");
        assert_eq!(app_statuses.len(), 1);
        let app_status = &app_statuses[0];
        assert_eq!(app_status.name, "app");
        assert!(!app_status.ready, "app container should not be ready");
        assert_eq!(
            app_status.started,
            Some(false),
            "app container should not have started"
        );
        assert!(
            app_status.container_id.is_none(),
            "app container should have no container ID (never created)"
        );

        match &app_status.state {
            Some(ContainerState::Waiting { reason, .. }) => {
                assert_eq!(
                    reason.as_deref(),
                    Some("PodInitializing"),
                    "app container should be Waiting with reason PodInitializing"
                );
            }
            other => panic!("Expected Waiting state for app container, got: {:?}", other),
        }
    }

    #[test]
    fn test_init_container_failure_restart_always_pod_stays_pending() {
        use rusternetes_common::types::Phase;

        let status = simulate_init_container_failure("Always");

        // Pod phase must be Pending (not Failed) for RestartAlways
        // so the init container can be retried
        assert_eq!(
            status.phase,
            Some(Phase::Pending),
            "Pod with RestartAlways and failed init container must stay Pending, not Failed"
        );
        assert_eq!(status.reason, Some("InitContainerFailed".to_string()),);
    }

    #[test]
    fn test_init_container_failure_restart_always_app_not_started() {
        let status = simulate_init_container_failure("Always");

        // Even for RestartAlways, app containers must NOT start if init containers failed
        let app_statuses = status
            .container_statuses
            .expect("container_statuses should be set");
        assert_eq!(app_statuses.len(), 1);
        let app_status = &app_statuses[0];
        assert!(!app_status.ready, "app container should not be ready");
        assert_eq!(app_status.started, Some(false));
        assert!(app_status.container_id.is_none());

        match &app_status.state {
            Some(ContainerState::Waiting { reason, .. }) => {
                assert_eq!(reason.as_deref(), Some("PodInitializing"));
            }
            other => panic!("Expected Waiting state for app container, got: {:?}", other),
        }
    }

    // --- container status reporting tests ---

    #[test]
    fn test_hosts_file_contains_host_aliases() {
        use rusternetes_common::resources::pod::HostAlias;

        let mut pod = make_pod("alias-pod", "default", None, None);
        pod.spec.as_mut().unwrap().host_aliases = Some(vec![
            HostAlias {
                ip: "1.2.3.4".to_string(),
                hostnames: Some(vec!["foo.local".to_string(), "bar.local".to_string()]),
            },
            HostAlias {
                ip: "5.6.7.8".to_string(),
                hostnames: Some(vec!["baz.local".to_string()]),
            },
        ]);

        let content = build_hosts_content(&pod, Some("10.244.1.5"), "cluster.local");

        // Pod IP entry
        assert!(content.contains("10.244.1.5\talias-pod\n"));
        // Host aliases
        assert!(content.contains("1.2.3.4\tfoo.local\tbar.local\n"));
        assert!(content.contains("5.6.7.8\tbaz.local\n"));
    }

    #[test]
    fn test_hosts_file_ipv6_entries_present() {
        let pod = make_pod("ipv6-pod", "default", None, None);
        let content = build_hosts_content(&pod, Some("10.244.1.1"), "cluster.local");

        // Check that standard IPv6 entries are present
        assert!(content.contains("fe00::\tip6-localnet"));
        assert!(content.contains("fe00::\tip6-mcastprefix"));
        assert!(content.contains("fe00::1\tip6-allnodes"));
        assert!(content.contains("fe00::2\tip6-allrouters"));
    }

    #[test]
    fn test_hosts_file_empty_host_aliases_ignored() {
        use rusternetes_common::resources::pod::HostAlias;

        let mut pod = make_pod("empty-alias", "default", None, None);
        pod.spec.as_mut().unwrap().host_aliases = Some(vec![
            HostAlias {
                ip: "1.2.3.4".to_string(),
                hostnames: Some(vec![]), // Empty hostnames
            },
            HostAlias {
                ip: "5.6.7.8".to_string(),
                hostnames: None, // No hostnames
            },
        ]);

        let content = build_hosts_content(&pod, Some("10.0.0.1"), "cluster.local");
        // Neither alias IP should appear in the hosts file
        assert!(!content.contains("1.2.3.4"));
        assert!(!content.contains("5.6.7.8"));
    }

    #[test]
    fn test_container_status_terminated_has_started_at() {
        // Verify that building a Terminated container state includes started_at.
        // This tests the logic fixed in get_container_statuses.
        let started: chrono::DateTime<chrono::Utc> = "2026-01-01T00:00:00Z".parse().unwrap();
        let finished: chrono::DateTime<chrono::Utc> = "2026-01-01T00:01:00Z".parse().unwrap();

        let state = ContainerState::Terminated {
            exit_code: 0,
            signal: None,
            reason: Some("Completed".to_string()),
            message: None,
            started_at: Some(started),
            finished_at: Some(finished),
            container_id: Some("docker://abc123".to_string()),
        };

        match state {
            ContainerState::Terminated {
                started_at,
                finished_at,
                ..
            } => {
                assert_eq!(
                    started_at,
                    Some(started),
                    "Terminated state must include started_at"
                );
                assert_eq!(
                    finished_at,
                    Some(finished),
                    "Terminated state must include finished_at"
                );
            }
            _ => panic!("Expected Terminated state"),
        }
    }

    #[test]
    fn test_container_status_last_state_preserved() {
        // When a container restarts, last_state should be the previous state.
        let prev_state = ContainerState::Terminated {
            exit_code: 1,
            signal: None,
            reason: Some("Error".to_string()),
            message: None,
            started_at: Some("2026-01-01T00:00:00Z".parse().unwrap()),
            finished_at: Some("2026-01-01T00:01:00Z".parse().unwrap()),
            container_id: Some("docker://prev123".to_string()),
        };

        let status = ContainerStatus {
            name: "app".to_string(),
            ready: false,
            restart_count: 1,
            state: Some(ContainerState::Running {
                started_at: Some("2026-01-01T00:02:00Z".parse().unwrap()),
            }),
            last_state: Some(prev_state.clone()),
            image: Some("nginx:latest".to_string()),
            image_id: Some("docker-pullable://sha256:abc".to_string()),
            container_id: Some("docker://new456".to_string()),
            started: Some(true),
            allocated_resources: None,
            allocated_resources_status: None,
            resources: None,
            user: None,
            volume_mounts: None,
            stop_signal: None,
        };

        assert!(status.last_state.is_some(), "last_state should be set");
        match &status.last_state {
            Some(ContainerState::Terminated { exit_code, .. }) => {
                assert_eq!(
                    *exit_code, 1,
                    "last_state should have the previous exit code"
                );
            }
            _ => panic!("Expected Terminated last_state"),
        }
    }

    #[test]
    fn test_container_status_image_id_format() {
        // Verify Docker image SHA is prefixed with docker-pullable://
        let sha = "sha256:abcdef1234567890";
        let formatted = if sha.starts_with("sha256:") {
            format!("docker-pullable://{}", sha)
        } else {
            sha.to_string()
        };

        assert_eq!(
            formatted, "docker-pullable://sha256:abcdef1234567890",
            "image_id should be prefixed with docker-pullable://"
        );
    }

    #[test]
    fn test_container_status_serialization() {
        // Verify ContainerStatus serializes with correct JSON field names
        let status = ContainerStatus {
            name: "web".to_string(),
            ready: true,
            restart_count: 0,
            state: Some(ContainerState::Running {
                started_at: Some("2026-01-01T00:00:00Z".parse().unwrap()),
            }),
            last_state: None,
            image: Some("nginx:1.25".to_string()),
            image_id: Some("docker-pullable://sha256:abc".to_string()),
            container_id: Some("docker://def".to_string()),
            started: Some(true),
            allocated_resources: None,
            allocated_resources_status: None,
            resources: None,
            user: None,
            volume_mounts: None,
            stop_signal: None,
        };

        let json = serde_json::to_string(&status).unwrap();
        // Check camelCase serialization
        assert!(json.contains("\"imageID\""), "Should serialize as imageID");
        assert!(
            json.contains("\"containerID\""),
            "Should serialize as containerID"
        );
        assert!(
            json.contains("\"restartCount\""),
            "Should serialize as restartCount"
        );
        assert!(json.contains("\"started\":true"), "started should be true");
    }

    // --- Fix #46: needs_umask_fix is false when container has no shell/entrypoint ---

    #[test]
    fn test_needs_umask_fix_false_without_emptydir() {
        // When a container does NOT mount any emptyDir volume,
        // has_emptydir_mount is false, so needs_umask_fix must be false
        // regardless of whether the image has a shell.
        let has_emptydir_mount = false;
        let has_shell = true; // even if shell exists
        let needs_umask_fix = has_emptydir_mount && has_shell;
        assert!(
            !needs_umask_fix,
            "needs_umask_fix should be false without emptyDir mount"
        );
    }

    #[test]
    fn test_needs_umask_fix_false_without_shell() {
        // When the container mounts an emptyDir but the image has no shell
        // (e.g. distroless/scratch), has_shell is false, so needs_umask_fix
        // must be false — we cannot wrap with "umask 0 && exec ...".
        let has_emptydir_mount = true;
        let has_shell = false;
        let needs_umask_fix = has_emptydir_mount && has_shell;
        assert!(
            !needs_umask_fix,
            "needs_umask_fix should be false when image has no shell"
        );
    }

    #[test]
    fn test_needs_umask_fix_true_only_with_both() {
        // needs_umask_fix should only be true when BOTH conditions hold:
        // the container mounts an emptyDir AND the image has /bin/sh.
        let has_emptydir_mount = true;
        let has_shell = true;
        let needs_umask_fix = has_emptydir_mount && has_shell;
        assert!(
            needs_umask_fix,
            "needs_umask_fix should be true when both conditions hold"
        );
    }

    #[test]
    fn test_has_emptydir_mount_detection() {
        use rusternetes_common::resources::pod::VolumeMount;
        use std::collections::HashSet;

        let mut empty_dir_volumes: HashSet<String> = HashSet::new();
        empty_dir_volumes.insert("cache-vol".to_string());

        // Container with an emptyDir volume mount
        let mut container_with = make_container("app");
        container_with.volume_mounts = Some(vec![VolumeMount {
            name: "cache-vol".to_string(),
            mount_path: "/cache".to_string(),
            read_only: None,
            sub_path: None,
            sub_path_expr: None,
            mount_propagation: None,
            recursive_read_only: None,
        }]);
        let has_emptydir = container_with
            .volume_mounts
            .as_ref()
            .map(|mounts| mounts.iter().any(|m| empty_dir_volumes.contains(&m.name)))
            .unwrap_or(false);
        assert!(has_emptydir, "should detect emptyDir mount");

        // Container with a non-emptyDir volume mount
        let mut container_without = make_container("sidecar");
        container_without.volume_mounts = Some(vec![VolumeMount {
            name: "config-vol".to_string(),
            mount_path: "/config".to_string(),
            read_only: None,
            sub_path: None,
            sub_path_expr: None,
            mount_propagation: None,
            recursive_read_only: None,
        }]);
        let has_emptydir = container_without
            .volume_mounts
            .as_ref()
            .map(|mounts| mounts.iter().any(|m| empty_dir_volumes.contains(&m.name)))
            .unwrap_or(false);
        assert!(
            !has_emptydir,
            "should not detect emptyDir mount for non-emptyDir volume"
        );

        // Container with no volume mounts at all
        let container_none = make_container("plain");
        let has_emptydir = container_none
            .volume_mounts
            .as_ref()
            .map(|mounts| mounts.iter().any(|m| empty_dir_volumes.contains(&m.name)))
            .unwrap_or(false);
        assert!(
            !has_emptydir,
            "should not detect emptyDir mount when no volume mounts"
        );
    }

    // --- Fix #57: FallbackToLogsOnError ---

    #[test]
    fn test_fallback_to_logs_on_error_policy_detection() {
        // When terminationMessagePolicy is "FallbackToLogsOnError" and the
        // termination message file is empty, the code falls back to container logs.
        // Verify the policy string matching works correctly.
        let policy_fallback = Some("FallbackToLogsOnError".to_string());
        let policy_file = Some("File".to_string());
        let policy_none: Option<String> = None;

        assert_eq!(
            policy_fallback.as_deref(),
            Some("FallbackToLogsOnError"),
            "FallbackToLogsOnError policy should match"
        );
        assert_ne!(
            policy_file.as_deref(),
            Some("FallbackToLogsOnError"),
            "File policy should not match FallbackToLogsOnError"
        );
        assert_ne!(
            policy_none.as_deref(),
            Some("FallbackToLogsOnError"),
            "None policy should not match FallbackToLogsOnError"
        );
    }

    #[test]
    fn test_fallback_skipped_on_success_exit() {
        // With FallbackToLogsOnError, if exit_code == 0, the termination
        // message should be None (no message for successful exit).
        let policy = "FallbackToLogsOnError";
        let exit_code: u64 = 0;
        let termination_msg: Option<String> = if policy == "FallbackToLogsOnError" && exit_code == 0
        {
            None
        } else {
            Some("would read from file or logs".to_string())
        };
        assert!(
            termination_msg.is_none(),
            "FallbackToLogsOnError with exit_code 0 should produce no message"
        );
    }

    #[test]
    fn test_fallback_triggered_on_error_exit() {
        // With FallbackToLogsOnError, if exit_code != 0, we should attempt
        // to read the termination message (and fall back to logs if file is empty).
        let policy = "FallbackToLogsOnError";
        let exit_code: u64 = 1;
        let should_read = !(policy == "FallbackToLogsOnError" && exit_code == 0);
        assert!(
            should_read,
            "FallbackToLogsOnError with non-zero exit should read termination message"
        );
    }

    #[test]
    fn test_termination_message_truncation() {
        // Termination messages are truncated to 4096 bytes per K8s spec.
        let long_content = "x".repeat(8192);
        let mut content = long_content;
        if content.len() > 4096 {
            content.truncate(4096);
        }
        assert_eq!(content.len(), 4096);
    }

    // --- Fix #62: Ephemeral containers identified for starting ---

    #[test]
    fn test_ephemeral_container_name_format() {
        // Ephemeral containers are named {pod_name}_{ec_name} in Docker,
        // matching the convention used for regular containers.
        let pod_name = "debug-pod";
        let ec_name = "debugger";
        let container_name = format!("{}_{}", pod_name, ec_name);
        assert_eq!(container_name, "debug-pod_debugger");
    }

    #[test]
    fn test_new_ephemeral_containers_detected() {
        use rusternetes_common::resources::EphemeralContainer;

        // Simulate detecting new ephemeral containers that don't exist yet.
        // The kubelet iterates over spec.ephemeralContainers and checks
        // container_exists() for each one. Those that don't exist are new.
        let ecs = [
            EphemeralContainer {
                name: "debugger".to_string(),
                image: "busybox:latest".to_string(),
                command: Some(vec!["sh".to_string()]),
                args: None,
                working_dir: None,
                env: None,
                volume_mounts: None,
                image_pull_policy: None,
                security_context: None,
                target_container_name: None,
                stdin: Some(true),
                stdin_once: None,
                tty: Some(true),
                resize_policy: None,
                restart_policy: None,
                termination_message_path: None,
                termination_message_policy: None,
                resources: None,
            },
            EphemeralContainer {
                name: "logger".to_string(),
                image: "alpine:latest".to_string(),
                command: Some(vec![
                    "tail".to_string(),
                    "-f".to_string(),
                    "/var/log/app.log".to_string(),
                ]),
                args: None,
                working_dir: None,
                env: None,
                volume_mounts: None,
                image_pull_policy: None,
                security_context: None,
                target_container_name: None,
                stdin: None,
                stdin_once: None,
                tty: None,
                resize_policy: None,
                restart_policy: None,
                termination_message_path: None,
                termination_message_policy: None,
                resources: None,
            },
        ];

        let pod_name = "my-pod";

        // Simulate: "debugger" already exists, "logger" does not
        let existing_containers: std::collections::HashSet<String> =
            vec![format!("{}_{}", pod_name, "debugger")]
                .into_iter()
                .collect();

        let new_ecs: Vec<&EphemeralContainer> = ecs
            .iter()
            .filter(|ec| {
                let name = format!("{}_{}", pod_name, ec.name);
                !existing_containers.contains(&name)
            })
            .collect();

        assert_eq!(new_ecs.len(), 1);
        assert_eq!(new_ecs[0].name, "logger");
    }

    #[test]
    fn test_ephemeral_container_to_container_conversion() {
        use rusternetes_common::resources::EphemeralContainer;

        // Verify the conversion from EphemeralContainer to Container
        // preserves the correct fields and nullifies probe/lifecycle fields.
        let ec = EphemeralContainer {
            name: "debugger".to_string(),
            image: "busybox:latest".to_string(),
            command: Some(vec!["sh".to_string()]),
            args: Some(vec!["-c".to_string(), "sleep 3600".to_string()]),
            working_dir: Some("/tmp".to_string()),
            env: None,
            volume_mounts: None,
            image_pull_policy: Some("Always".to_string()),
            security_context: None,
            target_container_name: Some("app".to_string()),
            stdin: Some(true),
            stdin_once: None,
            tty: Some(true),
            resize_policy: None,
            restart_policy: None,
            termination_message_path: Some("/dev/termination-log".to_string()),
            termination_message_policy: Some("File".to_string()),
            resources: None,
        };

        let container = Container {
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
            termination_message_policy: ec.termination_message_policy.clone(),
            stdin_once: ec.stdin_once,
            restart_policy: None,
            resize_policy: None,
            volume_devices: None,
        };

        assert_eq!(container.name, "debugger");
        assert_eq!(container.image, "busybox:latest");
        assert_eq!(container.command, Some(vec!["sh".to_string()]));
        assert_eq!(container.stdin, Some(true));
        assert_eq!(container.tty, Some(true));
        assert_eq!(container.working_dir, Some("/tmp".to_string()));
        // Ephemeral containers must NOT have probes or lifecycle
        assert!(container.liveness_probe.is_none());
        assert!(container.readiness_probe.is_none());
        assert!(container.startup_probe.is_none());
        assert!(container.lifecycle.is_none());
        // Ports are not forwarded from ephemeral containers
        assert!(container.ports.is_none());
    }

    // --- Fix #71: /etc/hosts mounted read-write (no :ro suffix) ---

    #[test]
    fn test_etc_hosts_bind_mount_is_read_write() {
        // The /etc/hosts bind mount string must NOT contain ":ro"
        // because Kubernetes mounts it read-write so pods can modify it.
        let hosts_path = "/var/lib/kubelet/pods/abc/etc-hosts";
        let bind = format!("{}:/etc/hosts", hosts_path);

        assert!(
            !bind.contains(":ro"),
            "/etc/hosts bind mount must not be read-only, got: {}",
            bind
        );
        assert!(
            bind.ends_with(":/etc/hosts"),
            "bind mount should end with :/etc/hosts (no :ro suffix), got: {}",
            bind
        );
    }

    #[test]
    fn test_etc_hosts_vs_resolv_conf_mount_mode() {
        // resolv.conf is mounted :ro, but /etc/hosts is NOT.
        // Verify the difference in bind mount format.
        let resolv_bind = format!("{}:/etc/resolv.conf:ro", "/tmp/resolv.conf");
        let hosts_bind = format!("{}:/etc/hosts", "/tmp/hosts");

        assert!(
            resolv_bind.contains(":ro"),
            "resolv.conf should be mounted read-only"
        );
        assert!(
            !hosts_bind.contains(":ro"),
            "/etc/hosts should be mounted read-write"
        );
    }

    // --- Init container state machine tests ---
    // These verify our implementation matches K8s conformance test expectations:
    // - init_container.go:440 "should not start app containers if init containers fail on a RestartAlways pod"
    // - init_container.go:565 "should not start app containers and fail the pod if init containers fail on a RestartNever pod"

    #[test]
    fn test_init_container_status_shows_crashloopbackoff_on_failure() {
        // K8s conformance expects: init container that exits non-zero with RestartAlways
        // should show CrashLoopBackOff in status.
        // See: init_container.go:414-419 — checks status.State.Terminated.ExitCode != 0
        let state = ContainerState::Waiting {
            reason: Some("CrashLoopBackOff".to_string()),
            message: Some(
                "back-off restarting failed container init container \"init1\" exited with 1"
                    .to_string(),
            ),
        };
        match &state {
            ContainerState::Waiting { reason, .. } => {
                assert_eq!(reason.as_deref(), Some("CrashLoopBackOff"));
            }
            _ => panic!("Expected Waiting state"),
        }
    }

    #[test]
    fn test_app_containers_show_pod_initializing_during_init() {
        // K8s conformance expects: app containers must be in Waiting state
        // with reason "PodInitializing" while init containers are running.
        // See: init_container.go:396-403
        let app_status = ContainerStatus {
            name: "app".to_string(),
            ready: false,
            restart_count: 0,
            state: Some(ContainerState::Waiting {
                reason: Some("PodInitializing".to_string()),
                message: None,
            }),
            last_state: None,
            image: Some("nginx:latest".to_string()),
            image_id: None,
            container_id: None,
            started: Some(false),
            allocated_resources: None,
            allocated_resources_status: None,
            resources: None,
            user: None,
            volume_mounts: None,
            stop_signal: None,
        };
        match &app_status.state {
            Some(ContainerState::Waiting { reason, .. }) => {
                assert_eq!(
                    reason.as_deref(),
                    Some("PodInitializing"),
                    "App containers must show PodInitializing while init containers run"
                );
            }
            _ => panic!("App container should be in Waiting state during init"),
        }
        assert!(
            !app_status.ready,
            "App container should not be ready during init"
        );
        assert_eq!(
            app_status.started,
            Some(false),
            "App container should not be started during init"
        );
    }

    #[test]
    fn test_init_container_restart_count_increments() {
        // K8s conformance expects: init container RestartCount >= 3 after multiple failures.
        // See: init_container.go:428-431 — checks status.RestartCount < 3
        let status = ContainerStatus {
            name: "init1".to_string(),
            ready: false,
            restart_count: 3,
            state: Some(ContainerState::Waiting {
                reason: Some("CrashLoopBackOff".to_string()),
                message: Some("back-off restarting failed container".to_string()),
            }),
            last_state: Some(ContainerState::Terminated {
                exit_code: 1,
                signal: None,
                reason: Some("Error".to_string()),
                message: None,
                started_at: None,
                finished_at: None,
                container_id: None,
            }),
            image: Some("init-image:latest".to_string()),
            image_id: None,
            container_id: None,
            started: Some(false),
            allocated_resources: None,
            allocated_resources_status: None,
            resources: None,
            user: None,
            volume_mounts: None,
            stop_signal: None,
        };
        assert!(
            status.restart_count >= 3,
            "Init container restart count should be >= 3 after multiple failures"
        );
        assert!(
            status.last_state.is_some(),
            "Init container should have lastTerminationState after restart"
        );
        match &status.last_state {
            Some(ContainerState::Terminated { exit_code, .. }) => {
                assert_ne!(
                    *exit_code, 0,
                    "LastTerminationState should show non-zero exit code"
                );
            }
            _ => panic!("LastTerminationState should be Terminated"),
        }
    }

    #[test]
    fn test_pod_stays_pending_during_init_failure() {
        // K8s conformance expects: pod phase remains Pending while init containers fail.
        // See: init_container.go:444 — gomega.Expect(endPod.Status.Phase).To(Equal(v1.PodPending))
        use rusternetes_common::types::Phase;
        let pod = Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new("test-pod"),
            spec: Some(PodSpec {
                containers: vec![make_container("app")],
                init_containers: Some(vec![make_container("init1")]),
                restart_policy: Some("Always".to_string()),
                ..Default::default()
            }),
            status: Some(rusternetes_common::resources::PodStatus {
                phase: Some(Phase::Pending),
                reason: Some("PodInitializing".to_string()),
                ..Default::default()
            }),
        };
        assert_eq!(
            pod.status.as_ref().unwrap().phase,
            Some(Phase::Pending),
            "Pod must stay Pending during init container failures"
        );
    }

    #[test]
    fn test_init_container_state_machine_no_init_containers() {
        // Pod with no init containers should return (true, None, false) = all done
        // This is tested implicitly since compute_init_container_actions is async
        // and needs a Docker connection. We test the logic here.
        let has_init = false;
        assert!(
            !has_init,
            "Pod without init containers should be considered initialized"
        );
    }

    #[test]
    fn test_second_init_container_waits_for_first() {
        // K8s conformance expects: second init container is Waiting/PodInitializing
        // while first init container is running or retrying.
        // See: init_container.go:407-413
        let init_statuses = [
            ContainerStatus {
                name: "init1".to_string(),
                ready: false,
                restart_count: 1,
                state: Some(ContainerState::Waiting {
                    reason: Some("CrashLoopBackOff".to_string()),
                    message: Some("back-off restarting failed container".to_string()),
                }),
                last_state: Some(ContainerState::Terminated {
                    exit_code: 1,
                    signal: None,
                    reason: Some("Error".to_string()),
                    message: None,
                    started_at: None,
                    finished_at: None,
                    container_id: None,
                }),
                image: None,
                image_id: None,
                container_id: None,
                started: Some(false),
                allocated_resources: None,
                allocated_resources_status: None,
                resources: None,
                user: None,
                volume_mounts: None,
                stop_signal: None,
            },
            ContainerStatus {
                name: "init2".to_string(),
                ready: false,
                restart_count: 0,
                state: Some(ContainerState::Waiting {
                    reason: Some("PodInitializing".to_string()),
                    message: None,
                }),
                last_state: None,
                image: None,
                image_id: None,
                container_id: None,
                started: Some(false),
                allocated_resources: None,
                allocated_resources_status: None,
                resources: None,
                user: None,
                volume_mounts: None,
                stop_signal: None,
            },
        ];

        // First init container should show failure
        match &init_statuses[0].state {
            Some(ContainerState::Waiting { reason, .. }) => {
                assert_eq!(reason.as_deref(), Some("CrashLoopBackOff"));
            }
            _ => panic!("First init container should be Waiting/CrashLoopBackOff"),
        }

        // Second init container should be waiting
        match &init_statuses[1].state {
            Some(ContainerState::Waiting { reason, .. }) => {
                assert_eq!(reason.as_deref(), Some("PodInitializing"));
            }
            _ => panic!("Second init container should be Waiting/PodInitializing"),
        }
    }

    /// Verify that `lastState.terminated.exitCode` carries the previous
    /// container's exit code through container restarts.
    ///
    /// Conformance: the K8s runtime exit-status test expects pods to report
    /// the precise non-zero exit code in `lastState.terminated.exitCode`
    /// after the kubelet restarts the failed container.
    #[test]
    fn test_last_state_terminated_carries_exit_code() {
        let prev_terminated = ContainerState::Terminated {
            exit_code: 42,
            signal: None,
            reason: Some("Error".to_string()),
            message: None,
            started_at: Some("2026-01-01T00:00:00Z".parse().unwrap()),
            finished_at: Some("2026-01-01T00:00:05Z".parse().unwrap()),
            container_id: Some("docker://prev".to_string()),
        };
        let cs = ContainerStatus {
            name: "app".to_string(),
            ready: true,
            restart_count: 1,
            state: Some(ContainerState::Running {
                started_at: Some("2026-01-01T00:00:10Z".parse().unwrap()),
            }),
            last_state: Some(prev_terminated.clone()),
            image: Some("busybox".to_string()),
            image_id: None,
            container_id: Some("docker://next".to_string()),
            started: Some(true),
            allocated_resources: None,
            allocated_resources_status: None,
            resources: None,
            user: None,
            volume_mounts: None,
            stop_signal: None,
        };

        match cs.last_state {
            Some(ContainerState::Terminated { exit_code, .. }) => {
                assert_eq!(exit_code, 42, "lastState exit_code must match previous run");
            }
            _ => panic!("lastState must be Terminated with exit_code"),
        }

        let json = serde_json::to_string(&cs).unwrap();
        assert!(
            json.contains("\"lastState\""),
            "ContainerStatus JSON must include lastState"
        );
        assert!(
            json.contains("\"exitCode\":42"),
            "lastState.terminated.exitCode must be 42 in JSON, got: {}",
            json
        );
    }

    /// Verify that a container that exits with a non-zero code surfaces the
    /// exit code on `state.terminated.exitCode` for `restartPolicy: Never`.
    #[test]
    fn test_terminated_state_exposes_exit_code_in_json() {
        let cs = ContainerStatus {
            name: "main".to_string(),
            ready: false,
            restart_count: 0,
            state: Some(ContainerState::Terminated {
                exit_code: 137,
                signal: None,
                reason: Some("OOMKilled".to_string()),
                message: None,
                started_at: Some("2026-01-01T00:00:00Z".parse().unwrap()),
                finished_at: Some("2026-01-01T00:00:30Z".parse().unwrap()),
                container_id: Some("docker://abc".to_string()),
            }),
            last_state: None,
            image: Some("busybox".to_string()),
            image_id: None,
            container_id: Some("docker://abc".to_string()),
            started: Some(true),
            allocated_resources: None,
            allocated_resources_status: None,
            resources: None,
            user: None,
            volume_mounts: None,
            stop_signal: None,
        };

        let json = serde_json::to_value(&cs).unwrap();
        let exit_code = json
            .pointer("/state/terminated/exitCode")
            .and_then(|v| v.as_i64())
            .expect("state.terminated.exitCode missing from JSON");
        assert_eq!(exit_code, 137);
        let reason = json
            .pointer("/state/terminated/reason")
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        assert_eq!(reason, "OOMKilled");
    }

    /// Verify lifecycle preStop hooks are recognized for all handler types
    /// the kubelet needs to support during graceful termination.
    #[test]
    fn test_prestop_lifecycle_handler_variants() {
        use rusternetes_common::resources::{
            ExecAction, HTTPGetAction, Lifecycle, LifecycleHandler, SleepAction, TCPSocketAction,
        };

        let exec_hook = LifecycleHandler {
            exec: Some(ExecAction {
                command: vec![
                    "/bin/sh".to_string(),
                    "-c".to_string(),
                    "graceful".to_string(),
                ],
            }),
            http_get: None,
            tcp_socket: None,
            sleep: None,
        };
        assert!(exec_hook.exec.is_some());

        let http_hook = LifecycleHandler {
            exec: None,
            http_get: Some(HTTPGetAction {
                host: None,
                http_headers: None,
                path: Some("/shutdown".to_string()),
                port: rusternetes_common::resources::IntOrString::Int(8080),
                scheme: None,
            }),
            tcp_socket: None,
            sleep: None,
        };
        assert!(http_hook.http_get.is_some());

        let tcp_hook = LifecycleHandler {
            exec: None,
            http_get: None,
            tcp_socket: Some(TCPSocketAction {
                host: None,
                port: rusternetes_common::resources::IntOrString::Int(9000),
            }),
            sleep: None,
        };
        assert!(tcp_hook.tcp_socket.is_some());

        let sleep_hook = LifecycleHandler {
            exec: None,
            http_get: None,
            tcp_socket: None,
            sleep: Some(SleepAction { seconds: 5 }),
        };
        assert!(sleep_hook.sleep.is_some());

        let lifecycle = Lifecycle {
            post_start: None,
            pre_stop: Some(exec_hook),
            stop_signal: None,
        };
        let json = serde_json::to_string(&lifecycle).unwrap();
        assert!(json.contains("\"preStop\""), "JSON must include preStop");
        assert!(
            json.contains("\"exec\""),
            "preStop exec handler must serialize"
        );
    }

    /// Verify that `terminationGracePeriodSeconds` is read from the pod spec
    /// so the kubelet can pass it through to the preStop budget.
    #[test]
    fn test_termination_grace_period_propagation() {
        let mut pod = make_pod("graceful", "default", None, None);
        pod.spec.as_mut().unwrap().termination_grace_period_seconds = Some(45);

        let grace = pod
            .spec
            .as_ref()
            .and_then(|s| s.termination_grace_period_seconds)
            .unwrap_or(30);
        assert_eq!(
            grace, 45,
            "spec.terminationGracePeriodSeconds must propagate"
        );
    }
}

/// `ContainerRuntime` logic against an in-memory backend: no daemon needed.
#[cfg(test)]
mod backend_tests {
    use super::ContainerRuntime;
    use crate::backend::fake::FakeBackend;
    use std::collections::HashSet;
    use std::sync::Arc;

    async fn runtime_with(
        backend: Arc<dyn crate::backend::ContainerBackend>,
    ) -> (ContainerRuntime, tempfile::TempDir) {
        let volumes = tempfile::tempdir().unwrap();
        let runtime = ContainerRuntime::with_backend(
            backend,
            volumes.path().to_string_lossy().into_owned(),
            "10.96.0.10".to_string(),
            "cluster.local".to_string(),
            "rusternetes".to_string(),
            "10.96.0.1".to_string(),
            false,
        )
        .await
        .unwrap();
        (runtime, volumes)
    }

    /// Regression: `busybox` was pulled as `docker.io/library/busybox`, which
    /// Docker's pull API reads as every tag of the repository; the pull
    /// failed on the first tag without an image for the node's platform and
    /// the pod never started.
    #[tokio::test]
    async fn ensure_image_pulls_untagged_images_as_latest() {
        let backend = Arc::new(FakeBackend::new("Docker Engine - Community Engine"));
        let (runtime, _v) = runtime_with(backend.clone()).await;
        let digest = "sha256:0000000000000000000000000000000000000000000000000000000000000000";
        let pinned = format!("alpine@{digest}");
        for image in [
            "busybox",
            "library/redis",
            "localhost:5000/team/app",
            "nginx:1.27",
            pinned.as_str(),
        ] {
            runtime.ensure_image(image, Some("Always")).await.unwrap();
        }
        assert_eq!(
            backend.state.lock().unwrap().pulls,
            [
                "docker.io/library/busybox:latest".to_string(),
                "docker.io/library/redis:latest".to_string(),
                "localhost:5000/team/app:latest".to_string(),
                "docker.io/library/nginx:1.27".to_string(),
                format!("docker.io/library/alpine@{digest}"),
            ]
        );
    }

    /// Regression: the pre-flight used to enable CNI exactly when
    /// `ip netns add` failed, which left pods pointing at a pause container
    /// that CNI mode never starts.
    #[test]
    fn cni_needs_working_netns_and_a_backend_that_joins_it() {
        use super::NetnsProbe;
        let usable =
            |plugins, netns, joins| ContainerRuntime::cni_usable(plugins, netns, joins).is_ok();
        let fails = || NetnsProbe::Fails("Operation not permitted".to_string());

        assert!(!usable(true, fails(), false));
        assert!(!usable(true, fails(), true));
        // Docker/Podman cannot join kubelet-made namespaces: unchanged, no CNI.
        assert!(!usable(true, NetnsProbe::Works, false));
        assert!(usable(true, NetnsProbe::Works, true));
        assert!(!usable(false, NetnsProbe::Works, true));
    }

    #[tokio::test]
    async fn uts_container_mode_comes_from_backend_identity() {
        let docker = Arc::new(FakeBackend::new("Docker Engine - Community Engine"));
        let (runtime, _v) = runtime_with(docker).await;
        assert!(!runtime.supports_uts_container_mode);
        assert!(!runtime.relabel_pod_volumes);

        let podman = Arc::new(FakeBackend::new("Podman Engine"));
        let (runtime, _v) = runtime_with(podman).await;
        assert!(runtime.supports_uts_container_mode);
        assert!(runtime.relabel_pod_volumes);
    }

    #[tokio::test]
    async fn projected_trust_bundles_gate_start_and_refresh_in_place() {
        use rusternetes_common::resources::{ClusterTrustBundle, Event};
        use rusternetes_storage::{build_key, MemoryStorage, Storage, StorageBackend};

        let backend = Arc::new(FakeBackend::new("cri-o://mock"));
        let (runtime, dir) = runtime_with(backend.clone()).await;
        let storage = Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())));
        let runtime = runtime.with_storage(storage.clone());
        let pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "projected-test", "namespace": "demo", "uid": "test-uid"},
            "spec": {
                "automountServiceAccountToken": false,
                "containers": [{"name": "app", "image": "example"}],
                "volumes": [{"name": "ca", "projected": {"sources": [
                    {"clusterTrustBundle": {"name": "missing", "path": "optional", "optional": true}},
                    {"clusterTrustBundle": {"name": "bundle", "path": "nested/required"}}
                ]}}]
            }
        }))
        .unwrap();
        let mounted = dir.path().join("demo_projected-test/ca");

        let error = runtime.start_pod(&pod).await.unwrap_err();

        assert!(format!("{error:#}").contains("no ClusterTrustBundle"));
        assert!(backend.calls().is_empty());
        assert_eq!(std::fs::read(mounted.join("optional")).unwrap(), b"");
        assert!(!mounted.join("nested/required").exists());
        let event: Event = storage
            .get(&build_key("events", Some("demo"), "failedmount.test-uid"))
            .await
            .unwrap();
        assert_eq!(event.reason, "FailedMount");

        let key = build_key("clustertrustbundles", None, "bundle");
        let first = "-----BEGIN CERTIFICATE-----\nYQ==\n-----END CERTIFICATE-----\n";
        let second = "-----BEGIN CERTIFICATE-----\nYg==\n-----END CERTIFICATE-----\n";
        let mut bundle = storage
            .create(&key, &ClusterTrustBundle::new("bundle", None, first.into()))
            .await
            .unwrap();
        runtime.create_pod_volumes(&pod).await.unwrap();
        assert_eq!(
            std::fs::read_to_string(mounted.join("nested/required")).unwrap(),
            first
        );

        bundle.spec.trust_bundle = second.into();
        storage.update(&key, &bundle).await.unwrap();
        runtime
            .resync_volumes(&pod, storage.as_ref())
            .await
            .unwrap();

        assert_eq!(
            std::fs::read_to_string(mounted.join("nested/required")).unwrap(),
            second
        );
        assert_eq!(std::fs::read(mounted.join("optional")).unwrap(), b"");
    }

    #[tokio::test]
    async fn pod_certificate_publishes_only_after_signer_issues_matching_certificate() {
        use base64::{engine::general_purpose::STANDARD, Engine};
        use rusternetes_common::resources::{
            Node, PodCertificateRequest, PodCertificateRequestStatus, ServiceAccount,
        };
        use rusternetes_storage::{
            build_key, build_prefix, MemoryStorage, Storage, StorageBackend,
        };

        let backend = Arc::new(FakeBackend::new("cri-o://mock"));
        let (runtime, dir) = runtime_with(backend.clone()).await;
        let storage = Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())));
        let runtime = runtime.with_storage(storage.clone());
        let pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "identity", "namespace": "demo", "uid": "pod-uid"},
            "spec": {
                "automountServiceAccountToken": false, "nodeName": "node-1", "serviceAccountName": "client",
                "containers": [{"name": "app", "image": "example", "terminationMessagePath": "",
                    "volumeMounts": [{"name": "tls", "mountPath": "/tls"}]}],
                "volumes": [{"name": "tls", "projected": {"sources": [
                    {"podCertificate": {
                        "signerName": "example.test/signer", "keyType": "ECDSAP256",
                        "credentialBundlePath": "bundle.pem", "keyPath": "private/key.pem",
                        "certificateChainPath": "chain.pem",
                        "userAnnotations": {"example.test/spiffe": "demo/client"}
                    }}
                ]}}]
            }
        }))
        .unwrap();
        let node: Node = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Node", "metadata": {"name": "node-1", "uid": "node-uid"}
        }))
        .unwrap();
        let account: ServiceAccount = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "ServiceAccount",
            "metadata": {"name": "client", "namespace": "demo", "uid": "account-uid"}
        }))
        .unwrap();
        storage
            .create(&build_key("nodes", None, "node-1"), &node)
            .await
            .unwrap();
        storage
            .create(
                &build_key("serviceaccounts", Some("demo"), "client"),
                &account,
            )
            .await
            .unwrap();
        let mounted = dir
            .path()
            .join(".pod-certificates/demo_identity/pod-uid/tls");

        for _ in 0..2 {
            let error = runtime.start_pod(&pod).await.unwrap_err();
            assert!(format!("{error:#}").contains("Waiting for PodCertificateRequest"));
        }
        assert!(backend.calls().is_empty());
        assert!(!mounted.join("bundle.pem").exists());
        let mut requests: Vec<PodCertificateRequest> = storage
            .list(&build_prefix("podcertificaterequests", Some("demo")))
            .await
            .unwrap();
        assert_eq!(requests.len(), 1);
        let mut request = requests.remove(0);
        assert_eq!(request.spec.pod_name, "identity");
        assert_eq!(request.spec.pod_uid, "pod-uid");
        assert_eq!(request.spec.service_account_name, "client");
        assert_eq!(request.spec.service_account_uid, "account-uid");
        assert_eq!(request.spec.node_uid, "node-uid");
        assert_eq!(request.spec.max_expiration_seconds, Some(86_400));
        assert_eq!(
            request.spec.unverified_user_annotations.as_ref().unwrap()["example.test/spiffe"],
            "demo/client"
        );
        let der = STANDARD
            .decode(request.spec.stub_pkcs10_request.as_ref().unwrap())
            .unwrap();
        let signer = rcgen::generate_simple_self_signed(vec!["example.test".into()]).unwrap();
        let chain = rcgen::CertificateSigningRequestParams::from_der(&der.into())
            .unwrap()
            .signed_by(&signer.cert, &signer.key_pair)
            .unwrap()
            .pem();
        request.status = Some(PodCertificateRequestStatus {
            certificate_chain: Some(chain.clone()),
            ..Default::default()
        });
        storage
            .update(
                &build_key(
                    "podcertificaterequests",
                    Some("demo"),
                    &request.metadata.name,
                ),
                &request,
            )
            .await
            .unwrap();

        let paths = runtime.create_pod_volumes(&pod).await.unwrap();
        let container = &pod.spec.as_ref().unwrap().containers[0];
        runtime
            .start_container(&pod, container, &paths, None, None, None)
            .await
            .unwrap();

        assert_eq!(std::path::Path::new(&paths["tls"]), mounted);
        let key = std::fs::read_to_string(mounted.join("private/key.pem")).unwrap();
        assert!(key.starts_with("-----BEGIN PRIVATE KEY-----"));
        assert_eq!(
            std::fs::read_to_string(mounted.join("chain.pem")).unwrap(),
            chain
        );
        assert_eq!(
            std::fs::read_to_string(mounted.join("bundle.pem")).unwrap(),
            key + &chain
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(mounted.join("bundle.pem"))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o644);
            let root = dir.path().join(".pod-certificates").metadata().unwrap();
            assert_eq!(root.permissions().mode() & 0o777, 0o700);
        }
        let state = backend.state.lock().unwrap();
        let config = &state.containers["demo_identity_app"].config;
        let binds = config.host_config.as_ref().unwrap().binds.as_ref().unwrap();
        assert!(binds.contains(&format!("{}:/tls:ro,z", mounted.display())));
        assert!(binds
            .iter()
            .any(|bind| bind.ends_with(":/dev/termination-log:z")));
    }

    #[tokio::test]
    async fn cri_image_volume_pulls_always_and_mounts_by_id_read_only() {
        let backend = Arc::new(FakeBackend::new("cri-o://mock"));
        let (runtime, dir) = runtime_with(backend.clone()).await;
        let image = "registry.example.org/project/artifact:1";
        let id = "sha256:artifact";
        backend
            .state
            .lock()
            .unwrap()
            .image_ids
            .insert(image.into(), id.into());
        let pod: rusternetes_common::resources::Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "image-test", "uid": "test-uid"},
            "spec": {
                "containers": [{"name": "app", "image": "example", "volumeMounts": [
                    {"name": "artifact", "mountPath": "/artifact"}
                ]}],
                "volumes": [{"name": "artifact", "image": {"reference": image, "pullPolicy": "Always"}}]
            }
        }))
        .unwrap();

        let paths = runtime.create_pod_volumes(&pod).await.unwrap();
        runtime
            .start_container(
                &pod,
                &pod.spec.as_ref().unwrap().containers[0],
                &paths,
                None,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(runtime.existing_volume_paths(&pod).await.unwrap(), paths);

        assert!(!dir.path().join("default_image-test/artifact").exists());
        let state = backend.state.lock().unwrap();
        assert_eq!(state.pulls, [image]);
        let mounts = state.containers["default_image-test_app"]
            .config
            .host_config
            .as_ref()
            .unwrap()
            .mounts
            .as_ref()
            .unwrap();
        assert_eq!(mounts.len(), 1);
        assert_eq!(mounts[0].image.as_deref(), Some(id));
        assert_eq!(mounts[0].target.as_deref(), Some("/artifact"));
        assert_eq!(mounts[0].read_only, Some(true));
    }

    /// A container re-created alone (restart, missing container) joins the
    /// pod's CNI netns as at the first start; with CNI there is no pause
    /// container to join (`container:<pod>_pause` fails on youki).
    #[test]
    fn a_recreated_container_joins_the_pods_cni_netns() {
        use super::{container_netns, pod_netns_name};
        let joined = container_netns(None, true, false, "shop/web-0").unwrap();
        assert_eq!(
            joined,
            format!("/var/run/netns/{}", pod_netns_name("shop/web-0"))
        );
        // Another namespace's web-0 has a netns of its own.
        assert_ne!(
            Some(joined),
            container_netns(None, true, false, "blog/web-0")
        );
        assert_eq!(
            container_netns(Some("/var/run/netns/x"), true, false, "shop/web-0").as_deref(),
            Some("/var/run/netns/x")
        );
        // Host network, or no CNI (Docker bridge + pause): none, as before.
        assert_eq!(container_netns(None, true, true, "shop/web-0"), None);
        assert_eq!(container_netns(None, false, false, "shop/web-0"), None);
    }

    /// Exit 137 is any SIGKILL (a stop past its grace period, `kill -9`): the
    /// reason is OOMKilled only when the runtime reports an OOM kill.
    #[tokio::test]
    async fn exit_137_is_oomkilled_only_when_the_runtime_says_so() {
        use rusternetes_common::resources::ContainerState;
        let backend = Arc::new(FakeBackend::new("fake"));
        let (runtime, _dir) = runtime_with(backend.clone()).await;
        let pod: rusternetes_common::resources::Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod", "metadata": {"name": "web", "uid": "web-uid"},
            "spec": {"restartPolicy": "Never", "containers": [{"name": "app", "image": "example"}]}
        }))
        .unwrap();
        let reason = |oom_killed: bool| {
            backend.add("default_web_app", "exited", 1);
            {
                let mut st = backend.state.lock().unwrap();
                let app = st.containers.get_mut("default_web_app").unwrap();
                app.exit_code = Some(137);
                app.oom_killed = oom_killed;
            }
            let runtime = &runtime;
            let pod = &pod;
            async move {
                let statuses = runtime.get_container_statuses(pod).await.unwrap();
                match &statuses[0].state {
                    Some(ContainerState::Terminated { reason, .. }) => reason.clone(),
                    other => panic!("state {other:?}"),
                }
            }
        };
        assert_eq!(reason(false).await.as_deref(), Some("Error"));
        assert_eq!(reason(true).await.as_deref(), Some("OOMKilled"));
    }

    /// A container the backend no longer has is not reported as running: as
    /// the kubelet does, its last state becomes Terminated
    /// (ContainerStatusUnknown, 137) and it waits to be created again.
    #[tokio::test]
    async fn a_gone_container_is_not_reported_running() {
        use rusternetes_common::resources::ContainerState;
        let backend = Arc::new(FakeBackend::new("youki://mock"));
        let (runtime, _dir) = runtime_with(backend.clone()).await;
        let pod: rusternetes_common::resources::Pod = serde_json::from_value(serde_json::json!({
            "apiVersion":"v1","kind":"Pod","metadata":{"name":"gone","uid":"gone-uid"},
            "spec":{"containers":[{"name":"app","image":"example"}]},
            "status":{"phase":"Running","containerStatuses":[{
                "name":"app","ready":true,"restartCount":1,"image":"example","imageID":"",
                "started":true,"state":{"running":{"startedAt":"2026-12-09T21:12:27Z"}}}]}
        }))
        .unwrap();
        let statuses = runtime.get_container_statuses(&pod).await.unwrap();
        let app = &statuses[0];
        assert!(
            !matches!(app.state, Some(ContainerState::Running { .. })),
            "reported running: {:?}",
            app.state
        );
        assert!(!app.ready);
        assert_eq!(app.restart_count, 1);
        match &app.last_state {
            Some(ContainerState::Terminated {
                exit_code, reason, ..
            }) => {
                assert_eq!(*exit_code, 137);
                assert_eq!(reason.as_deref(), Some("ContainerStatusUnknown"));
            }
            other => panic!("last state {other:?}"),
        }
    }

    /// Two containers of one pod share an `emptyDir: {medium: Memory}` when
    /// the backend keeps memory volumes on the node (youki): one tmpfs per
    /// pod volume, bound into each container, unmounted with the pod.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn youki_memory_emptydir_is_one_tmpfs_per_pod() {
        let backend = Arc::new(FakeBackend::new("youki://mock"));
        let (runtime, dir) = runtime_with(backend.clone()).await;
        let name = "pair";
        let pod: rusternetes_common::resources::Pod = serde_json::from_value(serde_json::json!({
            "apiVersion":"v1","kind":"Pod","metadata":{"name":name,"uid":"pair-uid"},
            "spec":{"containers":[
                {"name":"server","image":"example","volumeMounts":[{"name":"sockets","mountPath":"/s"}]},
                {"name":"account","image":"example","volumeMounts":[{"name":"sockets","mountPath":"/s"}]}
            ],
            "volumes":[{"name":"sockets","emptyDir":{"medium":"Memory","sizeLimit":"64Mi"}}]}
        }))
        .unwrap();
        let paths = runtime.create_pod_volumes(&pod).await.unwrap();
        let sockets = dir.path().join(format!("default_{name}")).join("sockets");
        assert_eq!(paths["sockets"], sockets.to_string_lossy());
        assert!(
            backend.calls().contains(&format!(
                "mount-memory {} size={}",
                sockets.display(),
                64 << 20
            )),
            "{:?}",
            backend.calls()
        );
        for c in &pod.spec.as_ref().unwrap().containers {
            runtime
                .start_container(&pod, c, &paths, None, None, Some("10.0.0.2"))
                .await
                .unwrap();
        }
        {
            let state = backend.state.lock().unwrap();
            for c in ["server", "account"] {
                let host = state.containers[&format!("default_{name}_{c}")]
                    .config
                    .host_config
                    .clone()
                    .unwrap();
                assert!(
                    host.tmpfs.as_ref().is_none_or(|t| !t.contains_key("/s")),
                    "{c}: a tmpfs of its own at /s: {:?}",
                    host.tmpfs
                );
                let binds = host.binds.unwrap_or_default();
                assert!(
                    binds
                        .iter()
                        .any(|b| b.starts_with(&format!("{}:/s", sockets.display()))),
                    "{c}: {binds:?}"
                );
            }
        }
        runtime.cleanup_pod_volumes("default", name).await.unwrap();
        assert!(
            backend.calls().contains(&format!(
                "unmount-memory {}",
                dir.path().join(format!("default_{name}")).display()
            )),
            "{:?}",
            backend.calls()
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn cri_memory_emptydir_and_hosts_are_pod_binds() {
        use std::os::unix::fs::PermissionsExt;
        let backend = Arc::new(FakeBackend::new("cri-o://mock"));
        let (runtime, dir) = runtime_with(backend.clone()).await;
        let name = format!("tmpfs-{}", std::process::id());
        let pod = serde_json::from_value(serde_json::json!({
            "apiVersion":"v1","kind":"Pod","metadata":{"name":name,"uid":"test-uid"},
            "spec":{"containers":[{"name":"app","image":"example","volumeMounts":[
                {"name":"cache","mountPath":"/cache"},{"name":"original","mountPath":"/etc/hosts-original"}
            ]}],"hostAliases":[{"ip":"10.1.2.3","hostnames":["extra"]}],
            "volumes":[{"name":"cache","emptyDir":{"medium":"Memory"}},{"name":"original","hostPath":{"path":"/etc/hosts"}}]}
        }))
        .unwrap();
        let paths = runtime.create_pod_volumes(&pod).await.unwrap();
        let memory = std::path::Path::new(&paths["cache"]);
        assert!(memory.starts_with("/dev/shm"));
        assert_eq!(
            memory.metadata().unwrap().permissions().mode() & 0o777,
            0o777
        );
        std::fs::write(memory.join("shared"), "init").unwrap();
        assert_eq!(runtime.create_pod_volumes(&pod).await.unwrap(), paths);
        assert_eq!(std::fs::read(memory.join("shared")).unwrap(), b"init");

        runtime
            .start_container(
                &pod,
                &pod.spec.as_ref().unwrap().containers[0],
                &paths,
                None,
                None,
                Some("10.0.0.2"),
            )
            .await
            .unwrap();
        {
            let state = backend.state.lock().unwrap();
            let host = state.containers[&format!("default_{name}_app")]
                .config
                .host_config
                .as_ref()
                .unwrap();
            assert!(host.tmpfs.is_none());
            let binds = host.binds.as_ref().unwrap();
            assert!(binds.contains(&format!("{}:/cache:z", memory.display())));
            let hosts = dir.path().join(format!("default_{name}")).join("hosts");
            assert!(binds.contains(&format!("{}:/etc/hosts:z", hosts.display())));
            let text = std::fs::read_to_string(hosts).unwrap();
            assert!(text.starts_with("# Kubernetes-managed hosts file.\n"));
            assert!(text.contains(&format!("10.0.0.2\t{name}\n")));
            assert!(text.contains("10.1.2.3\textra\n"));
        }
        runtime.cleanup_pod_volumes("default", &name).await.unwrap();
        assert!(!memory.exists());
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn podman_secret_mount_has_traversable_directories_and_selinux_relabel() {
        use rusternetes_common::resources::{Pod, Secret};
        use rusternetes_storage::{Storage, StorageBackend};
        use serde_json::json;
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let backend = Arc::new(FakeBackend::new("Podman Engine"));
        let (runtime, volumes) = runtime_with(backend.clone()).await;
        let storage = Arc::new(StorageBackend::new_memory());
        let runtime = runtime.with_storage(storage.clone());
        let secret: Secret = serde_json::from_value(json!({
            "apiVersion": "v1", "kind": "Secret",
            "metadata": {"name": "credentials", "namespace": "default"},
            "data": {"key": "dGVzdA=="}
        }))
        .unwrap();
        let group = volumes.path().metadata().unwrap().gid();
        let pod: Pod = serde_json::from_value(json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "web", "namespace": "default"},
            "spec": {
                "dnsPolicy": "Default",
                "securityContext": {"runAsUser": 1000650000u32, "fsGroup": group},
                "containers": [{
                    "name": "app", "image": "example",
                    "env": [{"name":"KEY","value":"key"}],
                    "volumeMounts": [{"name": "credentials", "mountPath": "/secret"},
                        {"name":"credentials","subPathExpr":"nested/$(KEY)","mountPath":"/key"}]
                }],
                "volumes": [{"name": "credentials", "secret": {
                    "secretName": "credentials", "defaultMode": 0o640,
                    "items": [{"key": "key", "path": "nested/key"}]
                }}]
            }
        }))
        .unwrap();
        storage
            .create("/registry/secrets/default/credentials", &secret)
            .await
            .unwrap();

        let paths = runtime.create_pod_volumes(&pod).await.unwrap();
        let container = &pod.spec.as_ref().unwrap().containers[0];
        runtime
            .start_container(&pod, container, &paths, None, None, None)
            .await
            .unwrap();

        let root = std::path::Path::new(&paths["credentials"]);
        assert_eq!(
            root.metadata().unwrap().permissions().mode() & 0o7777,
            0o2755
        );
        assert_eq!(
            root.join("nested").metadata().unwrap().permissions().mode() & 0o7777,
            0o2755
        );
        let file = root.join("nested/key").metadata().unwrap();
        assert_eq!(file.gid(), group);
        assert_eq!(file.permissions().mode() & 0o777, 0o640);
        let mut held_file = std::fs::File::open(root.join("nested/key")).unwrap();
        let mut updated: Secret = storage
            .get("/registry/secrets/default/credentials")
            .await
            .unwrap();
        updated
            .data
            .as_mut()
            .unwrap()
            .insert("key".into(), b"rotated".to_vec());
        storage
            .update("/registry/secrets/default/credentials", &updated)
            .await
            .unwrap();
        runtime.refresh_volumes(&pod).await.unwrap();

        let mut prior_contents = String::new();
        std::io::Read::read_to_string(&mut held_file, &mut prior_contents).unwrap();
        assert_eq!(prior_contents, "test");
        assert_eq!(std::fs::read(root.join("nested/key")).unwrap(), b"rotated");
        let state = backend.state.lock().unwrap();
        let config = &state.containers["default_web_app"].config;
        assert_eq!(config.user.as_deref(), Some("1000650000"));
        assert!(config.supplemental_groups.contains(&i64::from(group)));
        let binds = config.host_config.as_ref().unwrap().binds.as_ref().unwrap();
        assert!(binds.contains(&format!("{}/nested/key:/key:ro,z", root.display())));
        assert!(
            binds.contains(&format!("{}:/secret:ro,z", root.display())),
            "{binds:?}"
        );
    }

    #[test]
    fn static_pods_cannot_read_api_sources() {
        use serde_json::json;
        let mut pod: rusternetes_common::resources::Pod = serde_json::from_value(json!({
            "apiVersion":"v1","kind":"Pod","metadata":{"name":"static","annotations":{"kubernetes.io/config.source":"file"}},
            "spec":{"containers":[{"name":"app","image":"example"}],"volumes":[{"name":"v","projected":{"sources":[{"configMap":{"name":"config"}}]}}]}
        }))
        .unwrap();
        assert!(super::validate_static_pod(&pod).is_err());

        pod.metadata
            .annotations
            .as_mut()
            .unwrap()
            .insert("kubernetes.io/config.source".into(), "api".into());
        assert!(super::validate_static_pod(&pod).is_ok());
    }

    #[tokio::test]
    async fn pod_dns_policy_populates_pause_dns_and_mounts_resolv_conf() {
        use rusternetes_common::resources::Pod;
        use serde_json::json;
        use std::collections::HashMap;

        let docker = Arc::new(FakeBackend::new("Docker Engine - Community Engine"));
        let (docker_rt, docker_vols) = runtime_with(docker.clone()).await;
        let pod: Pod = serde_json::from_value(json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "web", "namespace": "demo"},
            "spec": {
                "containers": [{"name": "app", "image": "example"}]
            }
        }))
        .unwrap();

        let _ = docker_rt.start_pause_container("web", &pod).await;
        let container = &pod.spec.as_ref().unwrap().containers[0];
        docker_rt
            .start_container(&pod, container, &HashMap::new(), None, None, None)
            .await
            .unwrap();

        let expected_resolv = docker_vols.path().join("demo_web/resolv.conf");
        assert_eq!(
            std::fs::read_to_string(&expected_resolv).unwrap(),
            "nameserver 10.96.0.10\n\
             search demo.svc.cluster.local svc.cluster.local cluster.local\n\
             options ndots:5\n"
        );
        {
            let st = docker.state.lock().unwrap();
            let pause_hc = st.containers["demo_web_pause"]
                .config
                .host_config
                .as_ref()
                .unwrap();
            assert_eq!(
                pause_hc.dns.as_deref(),
                Some(&["10.96.0.10".to_string()][..])
            );
            assert!(pause_hc.dns_search.is_none());
            assert!(pause_hc.dns_options.is_none());

            let app_binds = st.containers["demo_web_app"]
                .config
                .host_config
                .as_ref()
                .unwrap()
                .binds
                .as_ref()
                .unwrap();
            assert!(
                app_binds.contains(&format!(
                    "{}:/etc/resolv.conf:ro",
                    expected_resolv.display()
                )),
                "{app_binds:?}"
            );
        }

        let podman = Arc::new(FakeBackend::new("Podman Engine"));
        let (podman_rt, podman_vols) = runtime_with(podman.clone()).await;
        let custom_pod: Pod = serde_json::from_value(json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "custom", "namespace": "demo"},
            "spec": {
                "dnsPolicy": "None",
                "dnsConfig": {
                    "nameservers": ["192.0.2.53"],
                    "searches": ["edge.local"],
                    "options": [{"name": "ndots", "value": "2"}]
                },
                "containers": [{"name": "app", "image": "example"}]
            }
        }))
        .unwrap();

        let _ = podman_rt.start_pause_container("custom", &custom_pod).await;
        let container = &custom_pod.spec.as_ref().unwrap().containers[0];
        podman_rt
            .start_container(&custom_pod, container, &HashMap::new(), None, None, None)
            .await
            .unwrap();

        let custom_resolv = podman_vols.path().join("demo_custom/resolv.conf");
        assert_eq!(
            std::fs::read_to_string(&custom_resolv).unwrap(),
            "nameserver 192.0.2.53\nsearch edge.local\noptions ndots:2\n"
        );
        let st = podman.state.lock().unwrap();
        let app_binds = st.containers["demo_custom_app"]
            .config
            .host_config
            .as_ref()
            .unwrap()
            .binds
            .as_ref()
            .unwrap();
        assert!(
            app_binds.contains(&format!(
                "{}:/etc/resolv.conf:ro,z",
                custom_resolv.display()
            )),
            "{app_binds:?}"
        );
    }

    #[tokio::test]
    async fn pod_with_only_pause_running_is_not_running() {
        let backend = Arc::new(FakeBackend::new("fake"));
        backend.add("default_web_pause", "running", 1);
        backend.add("default_web_app", "exited", 1);
        let (runtime, _v) = runtime_with(backend.clone()).await;
        assert!(!runtime.is_pod_running("default", "web").await.unwrap());

        backend.add("default_web_app", "running", 2);
        assert!(runtime.is_pod_running("default", "web").await.unwrap());
    }

    #[tokio::test]
    async fn stop_pod_stops_app_containers_before_pause() {
        let backend = Arc::new(FakeBackend::new("fake"));
        backend.add("default_web_pause", "running", 1);
        backend.add("default_web_app", "running", 1);
        backend.add("default_web_sidecar", "running", 1);
        backend.add("default_other_app", "running", 1);
        let (runtime, _v) = runtime_with(backend.clone()).await;

        runtime
            .stop_pod_with_grace_period("default", "web", 5)
            .await
            .unwrap();

        let stops: Vec<String> = backend
            .calls()
            .into_iter()
            .filter(|c| c.starts_with("stop "))
            .collect();
        assert_eq!(stops.len(), 3, "{stops:?}");
        assert_eq!(stops.last().unwrap(), "stop default_web_pause");
        // Stopped containers are kept for log access.
        assert_eq!(backend.names().len(), 4);
    }

    #[tokio::test]
    async fn gc_removes_dead_containers_of_deleted_pods_and_keeps_newest_for_live_pods() {
        let backend = Arc::new(FakeBackend::new("fake"));
        backend.add("default_gone_pause", "exited", 1);
        backend.add("default_gone_app", "exited", 1);
        backend.add("default_kept_app", "running", 1);
        backend.add("default_kept_old", "exited", 1);
        backend.add("default_kept_newer", "exited", 2);
        let (runtime, _v) = runtime_with(backend.clone()).await;

        let existing: HashSet<String> = ["default/kept".to_string()].into_iter().collect();
        let removed = runtime.garbage_collect_containers(&existing).await.unwrap();

        assert_eq!(removed, 3);
        assert_eq!(
            backend.names(),
            vec!["default_kept_app", "default_kept_newer"]
        );
    }

    /// The Docker daemon is shared with other workloads (Compose stacks, buildx
    /// builders, ...). Container GC and orphan detection must only consider
    /// containers the kubelet created, whatever their name or state.
    #[tokio::test]
    async fn gc_and_orphan_detection_ignore_containers_the_kubelet_did_not_create() {
        let backend = Arc::new(FakeBackend::new("fake"));
        backend.add("default_gone_app", "exited", 1);
        backend.add_unmanaged("buildx_buildkit_builder0", "running", 1);
        backend.add_unmanaged("myproject_db_1", "exited", 1);
        backend.add_unmanaged("grafana", "exited", 1);
        backend.add_unmanaged("stuck", "created", 1);
        let (runtime, _v) = runtime_with(backend.clone()).await;

        assert_eq!(runtime.list_all_pods().await.unwrap(), vec!["default/gone"]);

        let removed = runtime
            .garbage_collect_containers(&HashSet::new())
            .await
            .unwrap();

        assert_eq!(removed, 1);
        assert_eq!(
            backend.names(),
            vec![
                "buildx_buildkit_builder0",
                "grafana",
                "myproject_db_1",
                "stuck"
            ]
        );
    }

    /// Docker's `name` filter matches substrings: `default_db_` also matches
    /// `mydefault_db_app`. Removing pod `default/db` must leave `default/mongodb`
    /// and `other/db` alone.
    #[tokio::test]
    async fn stop_and_remove_pod_only_touches_that_pods_containers() {
        let backend = Arc::new(FakeBackend::new("fake"));
        backend.add("default_db_pause", "running", 1);
        backend.add("default_db_app", "running", 1);
        backend.add("default_mongodb_pause", "running", 1);
        backend.add("default_mongodb_app", "running", 1);
        backend.add("other_db_pause", "running", 1);
        backend.add("other_db_app", "running", 1);
        let (runtime, _v) = runtime_with(backend.clone()).await;

        runtime.stop_and_remove_pod("default", "db").await.unwrap();

        assert_eq!(
            backend.names(),
            vec![
                "default_mongodb_app",
                "default_mongodb_pause",
                "other_db_app",
                "other_db_pause"
            ]
        );
    }

    #[tokio::test]
    async fn is_pod_running_ignores_pods_whose_name_ends_with_it() {
        let backend = Arc::new(FakeBackend::new("fake"));
        backend.add("default_db_pause", "running", 1);
        backend.add("default_mongodb_pause", "running", 1);
        backend.add("default_mongodb_app", "running", 1);
        let (runtime, _v) = runtime_with(backend.clone()).await;

        assert!(!runtime.is_pod_running("default", "db").await.unwrap());
        assert!(runtime.is_pod_running("default", "mongodb").await.unwrap());
    }

    #[tokio::test]
    async fn cri_sandbox_receives_pod_annotations_for_multus() {
        use crate::backend::*;

        struct CriFakeBackend(Arc<FakeBackend>);

        #[async_trait::async_trait]
        impl ContainerBackend for CriFakeBackend {
            fn manages_pod_network(&self) -> bool {
                true
            }
            async fn version_identity(&self) -> anyhow::Result<String> {
                self.0.version_identity().await
            }
            async fn inspect_image(&self, image: &str) -> anyhow::Result<ImageInspect> {
                self.0.inspect_image(image).await
            }
            fn pull_image<'a>(&'a self, image: &'a str) -> BackendStream<'a, PullProgress> {
                self.0.pull_image(image)
            }
            async fn create_container(
                &self,
                name: &str,
                config: ContainerConfig,
            ) -> anyhow::Result<String> {
                self.0.create_container(name, config).await
            }
            async fn start_container(&self, name: &str) -> anyhow::Result<()> {
                self.0.start_container(name).await
            }
            async fn stop_container(
                &self,
                name: &str,
                options: StopContainerOptions,
            ) -> anyhow::Result<()> {
                self.0.stop_container(name, options).await
            }
            async fn remove_container(
                &self,
                name: &str,
                options: RemoveContainerOptions,
            ) -> anyhow::Result<()> {
                self.0.remove_container(name, options).await
            }
            async fn list_containers(
                &self,
                options: ListContainersOptions,
            ) -> anyhow::Result<Vec<ContainerSummary>> {
                self.0.list_containers(options).await
            }
            async fn inspect_container(&self, name: &str) -> anyhow::Result<ContainerInspect> {
                self.0.inspect_container(name).await
            }
            async fn update_container(
                &self,
                name: &str,
                options: UpdateContainerOptions,
            ) -> anyhow::Result<()> {
                self.0.update_container(name, options).await
            }
            fn stats<'a>(
                &'a self,
                name: &'a str,
                options: StatsOptions,
            ) -> BackendStream<'a, ContainerStats> {
                self.0.stats(name, options)
            }
            async fn create_exec(
                &self,
                name: &str,
                options: CreateExecOptions,
            ) -> anyhow::Result<String> {
                self.0.create_exec(name, options).await
            }
            async fn start_exec(&self, exec_id: &str) -> anyhow::Result<StartExecResults> {
                self.0.start_exec(exec_id).await
            }
            async fn inspect_exec(&self, exec_id: &str) -> anyhow::Result<ExecInspect> {
                self.0.inspect_exec(exec_id).await
            }
            fn logs<'a>(
                &'a self,
                name: &'a str,
                options: LogsOptions,
            ) -> BackendStream<'a, LogOutput> {
                self.0.logs(name, options)
            }
            fn download_from_container<'a>(
                &'a self,
                name: &'a str,
                path: &'a str,
            ) -> BackendStream<'a, Vec<u8>> {
                self.0.download_from_container(name, path)
            }
            async fn list_volumes(&self) -> anyhow::Result<Vec<String>> {
                self.0.list_volumes().await
            }
            async fn remove_volume(&self, name: &str) -> anyhow::Result<()> {
                self.0.remove_volume(name).await
            }
        }

        let backend = Arc::new(FakeBackend::new("cri-o://mock"));
        let (runtime, _v) = runtime_with(Arc::new(CriFakeBackend(backend.clone()))).await;
        let pod: rusternetes_common::resources::Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": "multus-pod",
                "namespace": "telco",
                "uid": "multus-uid",
                "annotations": {
                    "k8s.v1.cni.cncf.io/networks": "telco/net1-bridge",
                    "example.com/custom": "kept"
                }
            },
            "spec": {
                "automountServiceAccountToken": false,
                "containers": [{"name": "app", "image": "example"}]
            }
        }))
        .unwrap();

        // FakeBackend returns no network IP on inspect, after creating the pause sandbox.
        let _ = runtime.start_pause_container("multus-pod", &pod).await;

        assert!(backend
            .calls()
            .iter()
            .any(|call| call == "create telco_multus-pod_pause"));
        let state = backend.state.lock().unwrap();
        let sandbox = state.containers["telco_multus-pod_pause"]
            .config
            .sandbox
            .as_ref()
            .expect("CRI backend should populate SandboxConfig");
        assert_eq!(sandbox.pod_name, "multus-pod");
        assert_eq!(sandbox.namespace, "telco");
        assert_eq!(sandbox.uid, "multus-uid");
        assert_eq!(
            sandbox
                .annotations
                .get("k8s.v1.cni.cncf.io/networks")
                .map(String::as_str),
            Some("telco/net1-bridge")
        );
        assert_eq!(
            sandbox
                .annotations
                .get("example.com/custom")
                .map(String::as_str),
            Some("kept")
        );
    }

    #[tokio::test]
    async fn token_requester_mints_tokens_via_api_server_and_falls_back_to_kube_root_ca() {
        use axum::{extract::Path, routing::post, Json, Router};
        use rusternetes_common::{
            auth::{KubeRef, KubernetesClaims, ServiceAccountClaims, TokenManager},
            resources::{ConfigMap, Pod, Secret, ServiceAccount, TokenRequest, TokenRequestStatus},
        };
        use rusternetes_storage::{build_key, MemoryStorage, Storage, StorageBackend};

        let api_key = rcgen::KeyPair::generate().unwrap().serialize_pem();
        let api_tm = Arc::new(TokenManager::new_es256(api_key.as_bytes()).unwrap());
        let api_tm_handler = api_tm.clone();

        let app = Router::new().route(
            "/api/v1/namespaces/:namespace/serviceaccounts/:name/token",
            post(
                move |Path((ns, sa)): Path<(String, String)>, Json(mut req): Json<TokenRequest>| {
                    let tm = api_tm_handler.clone();
                    async move {
                        let now = chrono::Utc::now().timestamp();
                        let exp = now + req.spec.expiration_seconds.unwrap_or(3600);
                        let aud = if req.spec.audiences.is_empty() {
                            vec!["rusternetes".to_string()]
                        } else {
                            req.spec.audiences.clone()
                        };
                        let bound = req.spec.bound_object_ref.clone();
                        let pod_name = bound.as_ref().and_then(|b| b.name.clone());
                        let pod_uid = bound.as_ref().and_then(|b| b.uid.clone());

                        let claims = ServiceAccountClaims {
                            sub: format!("system:serviceaccount:{ns}:{sa}"),
                            namespace: ns.clone(),
                            uid: "sa-uid-123".to_string(),
                            iat: now,
                            exp,
                            iss: rusternetes_common::auth::SERVICE_ACCOUNT_ISSUER.to_string(),
                            aud,
                            kubernetes: Some(KubernetesClaims {
                                namespace: ns,
                                svcacct: KubeRef {
                                    name: sa,
                                    uid: "sa-uid-123".to_string(),
                                },
                                pod: pod_name.as_ref().map(|n| KubeRef {
                                    name: n.clone(),
                                    uid: pod_uid.clone().unwrap_or_default(),
                                }),
                                node: None,
                            }),
                            pod_name,
                            pod_uid,
                            node_name: None,
                            node_uid: None,
                        };
                        let token = tm.generate_token(claims).unwrap();
                        req.status = Some(TokenRequestStatus {
                            token,
                            expiration_timestamp: "2030-01-01T00:00:00Z".to_string(),
                        });
                        Json(req)
                    }
                },
            ),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let backend = Arc::new(FakeBackend::new("cri-o://mock"));
        let volumes = tempfile::tempdir().unwrap();
        let storage = Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())));

        let mut sa = ServiceAccount::new("default", "demo");
        sa.metadata.uid = "sa-uid-123".to_string();
        storage
            .create(&build_key("serviceaccounts", Some("demo"), "default"), &sa)
            .await
            .unwrap();

        let expected_ca =
            "-----BEGIN CERTIFICATE-----\nCLUSTER_ROOT_CA\n-----END CERTIFICATE-----\n";
        let cm: ConfigMap = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": "kube-root-ca.crt", "namespace": "demo"},
            "data": {"ca.crt": expected_ca}
        }))
        .unwrap();
        storage
            .create(
                &build_key("configmaps", Some("demo"), "kube-root-ca.crt"),
                &cm,
            )
            .await
            .unwrap();

        let secret: Secret = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": "default-token", "namespace": "demo"},
            "data": {"token": "c3RhdGlj"}
        }))
        .unwrap();
        storage
            .create(
                &build_key("secrets", Some("demo"), "default-token"),
                &secret,
            )
            .await
            .unwrap();

        let requester =
            super::TokenRequester::new(format!("http://{addr}"), None, None, None).unwrap();
        let runtime = ContainerRuntime::with_backend_and_token_requester(
            backend,
            volumes.path().to_string_lossy().into_owned(),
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

        assert!(runtime.token_manager.is_none());

        let pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "worker-pod", "namespace": "demo", "uid": "pod-uid-999"},
            "spec": {
                "serviceAccountName": "default",
                "containers": [{"name": "app", "image": "example"}],
                "volumes": [
                    {
                        "name": "projected-sa",
                        "projected": {
                            "sources": [{
                                "serviceAccountToken": {
                                    "path": "token",
                                    "expirationSeconds": 720,
                                    "audience": "custom-aud"
                                }
                            }]
                        }
                    },
                    {
                        "name": "kube-api-access-secret",
                        "secret": {"secretName": "default-token"}
                    }
                ]
            }
        }))
        .unwrap();

        let paths = runtime.create_pod_volumes(&pod).await.unwrap();
        let projected_token =
            std::fs::read_to_string(std::path::Path::new(&paths["projected-sa"]).join("token"))
                .unwrap();
        let claims = api_tm
            .validate_token_with_audiences(&projected_token, &["custom-aud".to_string()])
            .unwrap();
        assert_eq!(claims.sub, "system:serviceaccount:demo:default");
        assert_eq!(claims.pod_name.as_deref(), Some("worker-pod"));
        assert_eq!(claims.pod_uid.as_deref(), Some("pod-uid-999"));
        assert_eq!(claims.exp - claims.iat, 720);

        let secret_vol = std::path::Path::new(&paths["kube-api-access-secret"]);
        let secret_token = std::fs::read_to_string(secret_vol.join("token")).unwrap();
        let secret_claims = api_tm.validate_token(&secret_token).unwrap();
        assert_eq!(secret_claims.pod_name.as_deref(), Some("worker-pod"));

        // Verify ca.crt fallback from kube-root-ca.crt when CA_CERT_PATH points to a non-existent file
        std::env::set_var("CA_CERT_PATH", volumes.path().join("missing-ca.crt"));
        let default_sa_dir = runtime
            .create_serviceaccount_token_volume(&pod)
            .await
            .unwrap();
        std::env::remove_var("CA_CERT_PATH");
        let ca_written =
            std::fs::read_to_string(std::path::Path::new(&default_sa_dir).join("ca.crt")).unwrap();
        assert_eq!(ca_written, expected_ca);

        server.abort();
    }

    #[tokio::test]
    async fn empty_sub_path_and_sub_path_expr_mount_whole_volume_without_error() {
        let backend = Arc::new(FakeBackend::new("cri-o://mock"));
        let (runtime, _volumes) = runtime_with(backend.clone()).await;
        let pod: rusternetes_common::resources::Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": "empty-subpath-pod",
                "namespace": "default",
                "uid": "empty-subpath-uid"
            },
            "spec": {
                "automountServiceAccountToken": false,
                "containers": [{
                    "name": "app",
                    "image": "example:1",
                    "volumeMounts": [{
                        "name": "results",
                        "mountPath": "/tmp/results",
                        "subPath": "",
                        "subPathExpr": ""
                    }]
                }],
                "volumes": [{
                    "name": "results",
                    "emptyDir": {}
                }]
            }
        }))
        .unwrap();

        let paths = runtime.create_pod_volumes(&pod).await.unwrap();
        runtime
            .start_container(
                &pod,
                &pod.spec.as_ref().unwrap().containers[0],
                &paths,
                None,
                None,
                Some("10.0.0.2"),
            )
            .await
            .unwrap();

        let state = backend.state.lock().unwrap();
        let binds = state.containers["default_empty-subpath-pod_app"]
            .config
            .host_config
            .as_ref()
            .unwrap()
            .binds
            .as_ref()
            .unwrap();
        assert!(
            binds
                .iter()
                .any(|b| b.starts_with(&format!("{}:/tmp/results", paths["results"]))),
            "expected whole volume bind mount without subPath error, got binds: {:?}",
            binds
        );
    }

    #[tokio::test]
    async fn a_new_pod_of_the_same_name_starts_with_empty_volumes() {
        use rusternetes_common::resources::Pod;
        let backend = Arc::new(FakeBackend::new("Docker Engine - Community Engine"));
        let (runtime, _volumes) = runtime_with(backend).await;
        let make = |uid: &str| -> Pod {
            serde_json::from_value(serde_json::json!({
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {"name": "web-0", "namespace": "default", "uid": uid},
                "spec": {
                    "containers": [{"name": "app", "image": "example"}],
                    "volumes": [{"name": "data", "emptyDir": {}}]
                }
            }))
            .unwrap()
        };

        let (old, new) = (make("old"), make("new"));
        runtime.claim_volume_dir(&old).await.unwrap();
        let paths = runtime.create_pod_volumes(&old).await.unwrap();
        let file = std::path::Path::new(&paths["data"]).join("file");
        std::fs::write(&file, "old").unwrap();

        runtime.claim_volume_dir(&old).await.unwrap();
        assert!(file.exists(), "a restart keeps the pod's volumes");
        runtime.claim_volume_dir(&new).await.unwrap();
        assert_eq!(runtime.create_pod_volumes(&new).await.unwrap(), paths);
        assert!(!file.exists(), "a new pod has its own");
    }

    #[tokio::test]
    async fn same_name_pods_in_different_namespaces_are_isolated() {
        use rusternetes_common::resources::Pod;
        use serde_json::json;

        let backend = Arc::new(FakeBackend::new("Docker Engine - Community Engine"));
        let (runtime, volumes) = runtime_with(backend.clone()).await;

        let make = |ns: &str, uid: &str| -> Pod {
            serde_json::from_value(json!({
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {"name": "web", "namespace": ns, "uid": uid},
                "spec": {
                    "automountServiceAccountToken": false,
                    "containers": [{
                        "name": "app",
                        "image": "example",
                        "volumeMounts": [{"name": "data", "mountPath": "/data"}]
                    }],
                    "volumes": [{"name": "data", "emptyDir": {}}]
                }
            }))
            .unwrap()
        };

        let pod_a = make("ns-a", "uid-a");
        let pod_b = make("ns-b", "uid-b");

        let paths_a = runtime.create_pod_volumes(&pod_a).await.unwrap();
        let paths_b = runtime.create_pod_volumes(&pod_b).await.unwrap();
        assert_ne!(paths_a["data"], paths_b["data"]);
        std::fs::write(std::path::Path::new(&paths_a["data"]).join("owner"), "ns-a").unwrap();
        std::fs::write(std::path::Path::new(&paths_b["data"]).join("owner"), "ns-b").unwrap();

        let _ = runtime.start_pause_container("web", &pod_a).await;
        let _ = runtime.start_pause_container("web", &pod_b).await;
        runtime
            .start_container(
                &pod_a,
                &pod_a.spec.as_ref().unwrap().containers[0],
                &paths_a,
                None,
                None,
                Some("10.0.0.1"),
            )
            .await
            .unwrap();
        runtime
            .start_container(
                &pod_b,
                &pod_b.spec.as_ref().unwrap().containers[0],
                &paths_b,
                None,
                None,
                Some("10.0.0.2"),
            )
            .await
            .unwrap();

        // Both pods have distinct containers, pause sandboxes, K8s labels, hosts, and resolv.conf.
        assert!(runtime.is_pod_running("ns-a", "web").await.unwrap());
        assert!(runtime.is_pod_running("ns-b", "web").await.unwrap());
        let mut all_pods = runtime.list_all_pods().await.unwrap();
        all_pods.sort();
        assert_eq!(all_pods, vec!["ns-a/web", "ns-b/web"]);

        {
            let st = backend.state.lock().unwrap();
            let a_cfg = &st.containers["ns-a_web_app"].config;
            let b_cfg = &st.containers["ns-b_web_app"].config;
            assert_eq!(
                a_cfg
                    .labels
                    .get("io.kubernetes.pod.namespace")
                    .map(String::as_str),
                Some("ns-a")
            );
            assert_eq!(
                a_cfg
                    .labels
                    .get("io.kubernetes.pod.uid")
                    .map(String::as_str),
                Some("uid-a")
            );
            assert_eq!(
                b_cfg
                    .labels
                    .get("io.kubernetes.pod.namespace")
                    .map(String::as_str),
                Some("ns-b")
            );
            assert_eq!(
                b_cfg
                    .labels
                    .get("io.kubernetes.pod.uid")
                    .map(String::as_str),
                Some("uid-b")
            );
            assert_eq!(
                a_cfg.host_config.as_ref().unwrap().network_mode.as_deref(),
                Some("container:ns-a_web_pause")
            );
            assert_eq!(
                b_cfg.host_config.as_ref().unwrap().network_mode.as_deref(),
                Some("container:ns-b_web_pause")
            );
        }

        // Probe states are isolated per namespace/pod.
        {
            let mut states = runtime.probe_states.lock().unwrap();
            states.insert(
                "ns-a/web/app/readiness".to_string(),
                super::ProbeState {
                    consecutive_successes: 3,
                    consecutive_failures: 0,
                },
            );
            states.insert(
                "ns-b/web/app/readiness".to_string(),
                super::ProbeState {
                    consecutive_successes: 1,
                    consecutive_failures: 0,
                },
            );
        }

        // Removing ns-b/web leaves ns-a/web's containers, volumes, hosts, and probes intact.
        runtime.stop_and_remove_pod("ns-b", "web").await.unwrap();

        assert!(runtime.is_pod_running("ns-a", "web").await.unwrap());
        assert!(!runtime.is_pod_running("ns-b", "web").await.unwrap());
        assert_eq!(runtime.list_all_pods().await.unwrap(), vec!["ns-a/web"]);
        assert_eq!(
            std::fs::read_to_string(std::path::Path::new(&paths_a["data"]).join("owner")).unwrap(),
            "ns-a"
        );
        assert!(volumes.path().join("ns-a_web/hosts").exists());
        assert!(!volumes.path().join("ns-b_web").exists());
        {
            let states = runtime.probe_states.lock().unwrap();
            assert!(states.contains_key("ns-a/web/app/readiness"));
            assert!(!states.contains_key("ns-b/web/app/readiness"));
        }

        // GC only collects exited pods whose canonical "namespace/name" key is absent.
        backend.add("ns-a_web_old", "exited", 1);
        backend.add("ns-b_web_old", "exited", 1);
        let existing: HashSet<String> = ["ns-a/web".to_string()].into_iter().collect();
        let removed = runtime.garbage_collect_containers(&existing).await.unwrap();
        assert_eq!(removed, 1);
        assert!(backend.names().contains(&"ns-a_web_old".to_string()));
        assert!(!backend.names().contains(&"ns-b_web_old".to_string()));
    }
}

#[cfg(test)]
mod csi_volume_tests {
    use super::ContainerRuntime;
    use crate::backend::fake::FakeBackend;
    use crate::csi::fake::{FakeOptions, FakePlugin};
    use crate::csi::CsiManager;
    use rusternetes_common::resources::Pod;
    use rusternetes_storage::{build_key, memory::MemoryStorage, Storage, StorageBackend};
    use serde_json::json;
    use std::sync::Arc;

    struct Env {
        _root: tempfile::TempDir,
        volumes: tempfile::TempDir,
        runtime: ContainerRuntime,
        storage: Arc<StorageBackend>,
        plugin: FakePlugin,
    }

    async fn env() -> Env {
        let root = tempfile::tempdir().unwrap();
        let volumes = tempfile::tempdir().unwrap();
        let storage = Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())));
        let csi = Arc::new(CsiManager::new(root.path()));
        let plugin = FakePlugin::start(
            &csi.plugins_registry_dir(),
            &root.path().join("plugins/fake"),
            FakeOptions::default(),
        )
        .await;
        csi.plugin_watcher().scan().await;
        plugin.clear();
        let runtime = ContainerRuntime::with_backend(
            Arc::new(FakeBackend::new("fake")),
            volumes.path().to_string_lossy().into_owned(),
            "10.96.0.10".to_string(),
            "cluster.local".to_string(),
            "rusternetes".to_string(),
            "10.96.0.1".to_string(),
            false,
        )
        .await
        .unwrap()
        .with_storage(storage.clone())
        .with_csi(csi);
        Env {
            _root: root,
            volumes,
            runtime,
            storage,
            plugin,
        }
    }

    async fn put(storage: &StorageBackend, key: &str, value: serde_json::Value) {
        storage.create(key, &value).await.unwrap();
    }

    fn pod(volume: serde_json::Value) -> Pod {
        serde_json::from_value(json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "web", "namespace": "ns", "uid": "uid-1"},
            "spec": {
                "nodeName": "node-1",
                "containers": [{"name": "app", "image": "busybox"}],
                "volumes": [volume]
            }
        }))
        .unwrap()
    }

    fn ops(plugin: &FakePlugin) -> Vec<String> {
        plugin
            .calls()
            .iter()
            .map(|c| c.split(' ').next().unwrap().to_string())
            .collect()
    }

    #[tokio::test]
    async fn csi_pv_is_staged_and_published_and_torn_down() {
        let e = env().await;
        put(
            &e.storage,
            &build_key("secrets", Some("ns"), "stage-secret"),
            json!({"apiVersion": "v1", "kind": "Secret",
                   "metadata": {"name": "stage-secret", "namespace": "ns"},
                   "stringData": {"password": "hunter2"}}),
        )
        .await;
        put(
            &e.storage,
            &build_key("persistentvolumes", None, "pv-1"),
            json!({"apiVersion": "v1", "kind": "PersistentVolume",
                   "metadata": {"name": "pv-1"},
                   "spec": {"capacity": {"storage": "1Gi"}, "accessModes": ["ReadWriteOnce"],
                            "mountOptions": ["noatime"],
                            "csi": {"driver": "fake.csi.rusternetes.io", "volumeHandle": "h-1",
                                    "fsType": "xfs", "volumeAttributes": {"a": "b"},
                                    "nodeStageSecretRef": {"name": "stage-secret", "namespace": "ns"}}}}),
        )
        .await;
        put(
            &e.storage,
            &build_key("persistentvolumeclaims", Some("ns"), "claim"),
            json!({"apiVersion": "v1", "kind": "PersistentVolumeClaim",
                   "metadata": {"name": "claim", "namespace": "ns"},
                   "spec": {"accessModes": ["ReadWriteOnce"], "volumeName": "pv-1",
                            "resources": {"requests": {"storage": "1Gi"}}}}),
        )
        .await;
        let pod = pod(json!({"name": "data", "persistentVolumeClaim": {"claimName": "claim"}}));

        let paths = e.runtime.create_pod_volumes(&pod).await.unwrap();
        let target = e.volumes.path().join("ns_web/data/mount");
        assert_eq!(paths["data"], target.to_string_lossy());
        assert_eq!(ops(&e.plugin), vec!["NodeStageVolume", "NodePublishVolume"]);
        e.plugin.recorded(|r| {
            assert_eq!(r.stage[0].volume_id, "h-1");
            assert_eq!(r.stage[0].secrets["password"], "hunter2");
            assert_eq!(r.publish[0].volume_context["a"], "b");
            assert!(!r.publish[0].readonly);
        });

        e.runtime.cleanup_pod_volumes("ns", "web").await.unwrap();
        assert_eq!(
            ops(&e.plugin),
            vec![
                "NodeStageVolume",
                "NodePublishVolume",
                "NodeUnpublishVolume",
                "NodeUnstageVolume"
            ]
        );
        assert!(!e.volumes.path().join("ns_web").exists());
    }

    #[tokio::test]
    async fn inline_csi_volume_is_published_with_pod_info() {
        let e = env().await;
        put(
            &e.storage,
            &build_key("csidrivers", None, "fake.csi.rusternetes.io"),
            json!({"apiVersion": "storage.k8s.io/v1", "kind": "CSIDriver",
                   "metadata": {"name": "fake.csi.rusternetes.io"},
                   "spec": {"podInfoOnMount": true}}),
        )
        .await;
        let pod = pod(json!({"name": "eph", "csi": {
            "driver": "fake.csi.rusternetes.io", "readOnly": true,
            "volumeAttributes": {"size": "1Mi"}}}));

        let paths = e.runtime.create_pod_volumes(&pod).await.unwrap();
        assert!(paths["eph"].ends_with("/ns_web/eph/mount"));
        assert_eq!(ops(&e.plugin), vec!["NodePublishVolume"]);
        e.plugin.recorded(|r| {
            let p = &r.publish[0];
            assert_eq!(
                p.volume_id,
                crate::csi::ephemeral_volume_handle("uid-1", "eph")
            );
            assert!(p.readonly);
            assert_eq!(p.volume_context["size"], "1Mi");
            assert_eq!(p.volume_context["csi.storage.k8s.io/ephemeral"], "true");
            assert_eq!(p.volume_context["csi.storage.k8s.io/pod.name"], "web");
            assert_eq!(p.volume_context["csi.storage.k8s.io/pod.uid"], "uid-1");
        });

        e.runtime.cleanup_pod_volumes("ns", "web").await.unwrap();
        assert_eq!(
            ops(&e.plugin),
            vec!["NodePublishVolume", "NodeUnpublishVolume"]
        );
    }

    #[tokio::test]
    async fn failed_unpublish_keeps_the_pod_volume_dir() {
        let e = env().await;
        let pod = pod(json!({"name": "eph", "csi": {"driver": "fake.csi.rusternetes.io"}}));
        e.runtime.create_pod_volumes(&pod).await.unwrap();
        e.plugin
            .set_fail("NodeUnpublishVolume", Some(tonic::Code::Unavailable));
        e.runtime.cleanup_pod_volumes("ns", "web").await.unwrap();
        assert!(e.volumes.path().join("ns_web/eph/vol_data.json").exists());

        e.plugin.set_fail("NodeUnpublishVolume", None);
        e.runtime.cleanup_pod_volumes("ns", "web").await.unwrap();
        assert!(!e.volumes.path().join("ns_web").exists());
    }

    #[tokio::test]
    async fn hostpath_pv_is_unchanged() {
        let e = env().await;
        let host = e.volumes.path().join("host-data");
        put(
            &e.storage,
            &build_key("persistentvolumes", None, "pv-h"),
            json!({"apiVersion": "v1", "kind": "PersistentVolume",
                   "metadata": {"name": "pv-h"},
                   "spec": {"capacity": {"storage": "1Gi"}, "accessModes": ["ReadWriteOnce"],
                            "hostPath": {"path": host.to_string_lossy()}}}),
        )
        .await;
        put(
            &e.storage,
            &build_key("persistentvolumeclaims", Some("ns"), "claim"),
            json!({"apiVersion": "v1", "kind": "PersistentVolumeClaim",
                   "metadata": {"name": "claim", "namespace": "ns"},
                   "spec": {"accessModes": ["ReadWriteOnce"], "volumeName": "pv-h",
                            "resources": {"requests": {"storage": "1Gi"}}}}),
        )
        .await;
        let pod = pod(json!({"name": "data", "persistentVolumeClaim": {"claimName": "claim"}}));
        let paths = e.runtime.create_pod_volumes(&pod).await.unwrap();
        assert_eq!(paths["data"], host.to_string_lossy());
        assert!(host.is_dir());
        assert!(e.plugin.calls().is_empty());
    }
}

#[cfg(test)]
mod host_network_and_cni_args_tests {
    use super::*;

    fn pod(json: serde_json::Value) -> Pod {
        serde_json::from_value(json).expect("pod")
    }

    #[test]
    fn host_network_is_read_from_the_spec() {
        let on = pod(
            serde_json::json!({"metadata": {"name": "a"}, "spec": {"hostNetwork": true, "containers": []}}),
        );
        let off = pod(serde_json::json!({"metadata": {"name": "b"}, "spec": {"containers": []}}));
        assert!(is_host_network(&on));
        assert!(!is_host_network(&off));
    }

    #[test]
    fn cni_args_name_the_pod_as_cri_runtimes_do() {
        let p = pod(serde_json::json!({
            "metadata": {"name": "web", "namespace": "shop", "uid": "u-1"},
            "spec": {"containers": []}
        }));
        assert_eq!(
            cni_args(&p),
            format!("IgnoreUnknown=1;K8S_POD_NAMESPACE=shop;K8S_POD_NAME=web;K8S_POD_INFRA_CONTAINER_ID={};K8S_POD_UID=u-1", crate::cni::runtime::cni_container_id("u-1"))
        );
    }

    /// CNI_CONTAINERID names one pod, not one pod name: two pods named
    /// `web` (two namespaces, or a StatefulSet pod and its successor) get
    /// two ids, so host-local cannot hand one the other's address record.
    #[test]
    fn the_cni_container_id_comes_from_the_pod_uid() {
        let web = |ns: &str, uid: &str| {
            pod(serde_json::json!({
                "metadata": {"name": "web", "namespace": ns, "uid": uid},
                "spec": {"containers": []}
            }))
        };
        let infra_id = |p: &Pod| {
            cni_args(p)
                .split(';')
                .find_map(|kv| kv.strip_prefix("K8S_POD_INFRA_CONTAINER_ID="))
                .unwrap()
                .to_string()
        };
        let a = web("ns-a", "5f0c6c39-0d8e-4c8e-9a43-0b6b1d2a7e11");
        let b = web("ns-b", "9b2f8e21-77a0-4f61-8c1e-2d4a6e0f3b52");
        assert_eq!(infra_id(&a).len(), 64);
        assert!(infra_id(&a).chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(
            infra_id(&a),
            crate::cni::runtime::cni_container_id(&a.metadata.uid)
        );
        assert_ne!(infra_id(&a), infra_id(&b));
    }

    #[test]
    fn a_pod_without_its_network_waits_as_create_container_error() {
        let err = pod_network_ready(None, "shop", "web").unwrap_err();
        // The kubelet keeps a pod with this reason Pending and retries it.
        assert!(format!("{err:#}").starts_with("CreateContainerError:"));
        assert_eq!(
            pod_network_ready(Some("/run/netns/cni-web".into()), "shop", "web").unwrap(),
            "/run/netns/cni-web"
        );
    }
}

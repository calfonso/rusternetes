//! CRI v1 backend for CRI-O. The daemon owns sandboxes, names and CNI.

use super::{cri_proto as p, types::*, ContainerBackend};
use anyhow::{anyhow, bail, ensure, Context, Result};
use async_trait::async_trait;
use futures::{stream, StreamExt};
use hyper_util::rt::TokioIo;
use prost::Message;
use std::{
    collections::{HashMap, VecDeque},
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::UnixStream,
    sync::Mutex,
};
use tonic::{
    client::Grpc,
    codec::ProstCodec,
    transport::{Channel, Endpoint},
    Request,
};

pub const DEFAULT_CRI_ENDPOINT: &str = "/run/crio/crio.sock";
const NAME_LABEL: &str = "io.rustershift.container.name";
const PRIVILEGED_LABEL: &str = "io.rustershift.sandbox.privileged";
const HOST_IP_LABEL: &str = "io.rustershift.sandbox.host-ip";
const LOG_ROOT: &str = "/var/log/pods";
const MAX_EXEC_ENTRIES: usize = 1024;

/// CRI has a single RunPodSandbox call, so creating a pause container also
/// starts it. All later calls resolve names from daemon labels, even on restart.
pub struct CriBackend {
    channel: Channel,
    network: String,
    execs: Mutex<HashMap<String, Exec>>,
    next_exec: AtomicU64,
}

enum Target {
    Sandbox(p::PodSandbox),
    Container(p::Container),
}

enum ExecState {
    Pending(p::ExecSyncRequest, CreateExecOptions),
    Running,
    Finished(i32),
}

struct Exec {
    touched: Instant,
    state: ExecState,
}

impl CriBackend {
    pub async fn connect(endpoint: &str) -> Result<Self> {
        Self::connect_on_network(endpoint, "cni".into()).await
    }

    pub async fn connect_on_network(endpoint: &str, network: String) -> Result<Self> {
        let path = PathBuf::from(endpoint.strip_prefix("unix://").unwrap_or(endpoint));
        ensure!(
            path.is_absolute(),
            "CRI endpoint must be an absolute Unix socket path"
        );

        let channel = Endpoint::from_static("http://localhost")
            .connect_timeout(Duration::from_secs(5))
            .connect_with_connector(tower::service_fn(move |_| {
                let path = path.clone();
                async move { UnixStream::connect(path).await.map(TokioIo::new) }
            }))
            .await
            .with_context(|| format!("Connect to CRI at {endpoint}"))?;

        Ok(Self {
            channel,
            network,
            execs: Mutex::new(HashMap::new()),
            next_exec: AtomicU64::new(0),
        })
    }

    async fn rpc<I, O>(&self, method: &'static str, input: I) -> Result<O>
    where
        I: Message + Default + 'static,
        O: Message + Default + 'static,
    {
        let timeout = match method {
            "PullImage" => Duration::from_secs(600),
            _ => Duration::from_secs(120),
        };
        self.rpc_with_timeout(method, input, timeout).await
    }

    async fn rpc_with_timeout<I, O>(
        &self,
        method: &'static str,
        input: I,
        timeout: Duration,
    ) -> Result<O>
    where
        I: Message + Default + 'static,
        O: Message + Default + 'static,
    {
        let service = match method {
            "ImageStatus" | "PullImage" => "ImageService",
            _ => "RuntimeService",
        };
        let path = format!("/runtime.v1.{service}/{method}").parse()?;
        let mut client = Grpc::new(self.channel.clone());
        let mut request = Request::new(input);
        request.set_timeout(timeout);
        let result = tokio::time::timeout(timeout, async {
            client.ready().await.map_err(|error| {
                tonic::Status::unavailable(format!("CRI channel not ready: {error}"))
            })?;
            client.unary(request, path, ProstCodec::default()).await
        })
        .await
        .with_context(|| format!("CRI {method} timed out"))?;

        let result = result.map_err(|status| {
            if status.code() == tonic::Code::AlreadyExists {
                anyhow!("CRI {method} Conflict: {status}")
            } else {
                anyhow::Error::from(status).context(format!("CRI {method}"))
            }
        })?;
        Ok(result.into_inner())
    }

    async fn sandboxes(&self, filter: Option<p::PodSandboxFilter>) -> Result<Vec<p::PodSandbox>> {
        let response: p::ListPodSandboxResponse = self
            .rpc("ListPodSandbox", p::ListPodSandboxRequest { filter })
            .await?;
        Ok(response.items)
    }

    async fn containers(&self, filter: Option<p::ContainerFilter>) -> Result<Vec<p::Container>> {
        let response: p::ListContainersResponse = self
            .rpc("ListContainers", p::ListContainersRequest { filter })
            .await?;
        Ok(response.containers)
    }

    /// Resolve an API-authorized pod's workload without trusting a name match
    /// alone. The daemon's sandbox metadata must identify the same pod UID.
    pub async fn pod_container_id(
        &self,
        namespace: &str,
        pod: &str,
        uid: &str,
        container: &str,
    ) -> Result<String> {
        let name =
            rusternetes_common::resources::pod::pod_container_name(namespace, pod, container);
        let pause_name =
            rusternetes_common::resources::pod::pod_pause_container_name(namespace, pod);
        let (sandboxes, containers) = tokio::try_join!(
            self.sandboxes(Some(p::PodSandboxFilter {
                label_selector: name_labels(&pause_name),
                ..Default::default()
            })),
            self.containers(Some(p::ContainerFilter {
                label_selector: name_labels(&name),
                ..Default::default()
            })),
        )?;
        containers
            .into_iter()
            .filter(|c| {
                c.labels.get(NAME_LABEL) == Some(&name)
                    && sandboxes.iter().any(|s| {
                        s.id == c.pod_sandbox_id
                            && s.metadata.as_ref().is_some_and(|m| {
                                m.name == pod && m.namespace == namespace && m.uid == uid
                            })
                    })
            })
            .max_by_key(|c| c.created_at)
            .map(|c| c.id)
            .context("No matching CRI container for this pod")
    }

    pub fn timestamped_logs<'a>(
        &'a self,
        name: &'a str,
        options: LogsOptions,
    ) -> BackendStream<'a, LogOutput> {
        self.log_stream(name, options, true)
    }

    fn log_stream<'a>(
        &'a self,
        name: &'a str,
        options: LogsOptions,
        timestamps: bool,
    ) -> BackendStream<'a, LogOutput> {
        async_stream::try_stream! {
            let id = self.container_id(name).await?;
            let status = self.container_status(id).await?;
            let path = nonempty(status.log_path).context("CRI returned no log path")?;
            let file = tokio::fs::File::open(&path).await.with_context(|| format!("Open CRI log {path}"))?;
            let mut lines = BufReader::new(file).split(b'\n');
            let tail = match options.tail.as_str() {
                "" | "all" => None,
                count => Some(count.parse::<usize>().context("Invalid CRI log tail count")?),
            };
            let mut trailing = VecDeque::new();
            let mut pending = [Vec::new(), Vec::new()];
            loop {
                let segment = lines.next_segment().await?;
                let record = match segment {
                    Some(line) => log_record(&line, &options, timestamps, &mut pending),
                    None if !pending[0].is_empty() => Some(LogOutput::StdOut { message: std::mem::take(&mut pending[0]) }),
                    None if !pending[1].is_empty() => Some(LogOutput::StdErr { message: std::mem::take(&mut pending[1]) }),
                    None => break,
                };
                if let Some(record) = record {
                    if let Some(count) = tail {
                        if count > 0 {
                            if trailing.len() == count {
                                trailing.pop_front();
                            }
                            trailing.push_back(record);
                        }
                    } else {
                        yield record;
                    }
                }
            }
            for record in trailing {
                yield record;
            }
        }
        .boxed()
    }

    async fn find_sandbox(&self, key: &str) -> Result<Option<p::PodSandbox>> {
        let (id, label_selector) = selector(key);
        Ok(self
            .sandboxes(Some(p::PodSandboxFilter { id, label_selector }))
            .await?
            .into_iter()
            .filter(|s| matches_target(&s.id, &s.labels, key))
            .max_by_key(|s| s.created_at))
    }

    async fn resolve(&self, key: &str) -> Result<Option<Target>> {
        let key = key.trim_start_matches('/');
        let (id, label_selector) = selector(key);

        // Names ending in _pause are usually sandboxes. Other names and IDs
        // usually refer to containers. Try the common case first.
        if key.ends_with("_pause") {
            if let Some(s) = self.find_sandbox(key).await? {
                return Ok(Some(Target::Sandbox(s)));
            }
        }
        if let Some(c) = self
            .containers(Some(p::ContainerFilter { id, label_selector }))
            .await?
            .into_iter()
            .filter(|c| matches_target(&c.id, &c.labels, key))
            .max_by_key(|c| c.created_at)
        {
            return Ok(Some(Target::Container(c)));
        }
        if !key.ends_with("_pause") {
            return Ok(self.find_sandbox(key).await?.map(Target::Sandbox));
        }
        Ok(None)
    }

    async fn target(&self, key: &str) -> Result<Target> {
        self.resolve(key)
            .await?
            .with_context(|| format!("No such container: {key}"))
    }

    async fn container_id(&self, key: &str) -> Result<String> {
        match self.target(key).await? {
            Target::Container(c) => Ok(c.id),
            Target::Sandbox(_) => bail!("{key} is a pod sandbox, not a workload container"),
        }
    }

    async fn sandbox_status(&self, id: String) -> Result<p::PodSandboxStatus> {
        let response: p::PodSandboxStatusResponse = self
            .rpc("PodSandboxStatus", p::SandboxId { pod_sandbox_id: id })
            .await?;
        response
            .status
            .context("CRI returned no pod sandbox status")
    }

    async fn container_status(&self, id: String) -> Result<p::ContainerStatus> {
        let response: p::ContainerStatusResponse = self
            .rpc("ContainerStatus", p::ContainerId { container_id: id })
            .await?;
        response.status.context("CRI returned no container status")
    }

    async fn create_sandbox(&self, name: &str, cfg: ContainerConfig) -> Result<String> {
        let sandbox = cfg.sandbox.unwrap_or_else(|| {
            let trimmed = name.trim_end_matches("_pause");
            let (namespace, pod_name) = trimmed.split_once('_').unwrap_or(("default", trimmed));
            SandboxConfig {
                pod_name: pod_name.into(),
                namespace: namespace.into(),
                uid: name.into(),
                ..Default::default()
            }
        });
        let host = cfg.host_config.unwrap_or_default();
        let metadata = p::PodSandboxMetadata {
            name: sandbox.pod_name,
            namespace: sandbox.namespace,
            uid: sandbox.uid,
            attempt: 0,
        };
        let mut labels = cfg.labels;
        labels.extend(name_labels(name));
        labels.insert(PRIVILEGED_LABEL.into(), sandbox.privileged.to_string());
        if let Some(ip) = sandbox.host_ip {
            labels.insert(HOST_IP_LABEL.into(), ip);
        }
        let config = p::PodSandboxConfig {
            log_directory: log_directory(&metadata)?,
            metadata: Some(metadata),
            hostname: cfg.hostname.unwrap_or_default(),
            dns_config: dns_config(&host),
            port_mappings: port_mappings(&host)?,
            labels,
            annotations: sandbox.annotations,
            linux: Some(p::LinuxPodSandboxConfig {
                security_context: Some(p::LinuxSandboxSecurityContext {
                    namespace_options: Some(p::NamespaceOption {
                        network: namespace_mode(sandbox.host_network, p::NamespaceMode::Pod),
                        pid: namespace_mode(
                            sandbox.host_pid,
                            if sandbox.share_process_namespace {
                                p::NamespaceMode::Pod
                            } else {
                                p::NamespaceMode::Container
                            },
                        ),
                        ipc: namespace_mode(sandbox.host_ipc, p::NamespaceMode::Pod),
                    }),
                    selinux_options: cfg.selinux.map(selinux),
                    run_as_user: parse_user(cfg.user.as_deref())?.0,
                    run_as_group: cfg.run_as_group.map(int64),
                    supplemental_groups: cfg.supplemental_groups,
                    privileged: sandbox.privileged,
                    seccomp: cfg.seccomp.map(seccomp),
                }),
                sysctls: host.sysctls.unwrap_or_default(),
            }),
        };
        let response: p::SandboxId = self
            .rpc(
                "RunPodSandbox",
                p::RunPodSandboxRequest {
                    config: Some(config),
                },
            )
            .await?;
        ensure!(
            !response.pod_sandbox_id.is_empty(),
            "CRI returned an empty sandbox ID"
        );
        Ok(response.pod_sandbox_id)
    }

    async fn create_workload(&self, name: &str, cfg: ContainerConfig) -> Result<String> {
        let (pod_prefix, container_name) = if let Some((ns, pod, container)) =
            rusternetes_common::resources::pod::parse_pod_container_name(name)
        {
            (
                rusternetes_common::resources::pod::pod_container_prefix(ns, pod),
                container,
            )
        } else {
            let (pod, container) = name
                .rsplit_once('_')
                .with_context(|| format!("Missing pod prefix in container name {name}"))?;
            (pod.to_string(), container)
        };
        let host = cfg.host_config.clone().unwrap_or_default();
        let pause_name = format!("{pod_prefix}_pause");
        let sandbox_key = host
            .network_mode
            .as_deref()
            .and_then(|mode| mode.strip_prefix("container:"))
            .unwrap_or(&pause_name);
        let sandbox = self
            .find_sandbox(sandbox_key)
            .await?
            .with_context(|| format!("No such pod sandbox: {sandbox_key}"))?;
        let status = self.sandbox_status(sandbox.id.clone()).await?;
        ensure!(
            status.state == p::PodSandboxState::Ready as i32,
            "Sandbox {sandbox_key} is not ready"
        );
        let namespace_options = status
            .linux
            .and_then(|l| l.namespaces)
            .and_then(|n| n.options)
            .unwrap_or_else(|| p::NamespaceOption {
                pid: if host
                    .pid_mode
                    .as_deref()
                    .is_some_and(|mode| mode.starts_with("container:"))
                {
                    p::NamespaceMode::Pod as i32
                } else {
                    p::NamespaceMode::Container as i32
                },
                ..Default::default()
            });
        let metadata = sandbox
            .metadata
            .context("CRI returned no pod sandbox metadata")?;
        let image = cfg.image.context("CRI container requires an image")?;
        let (run_as_user, user_group) = parse_user(cfg.user.as_deref())?;
        let resolved_image = if cfg.run_as_non_root {
            if let Some(user) = &run_as_user {
                ensure!(user.value > 0, "runAsNonRoot requires a non-zero user");
                None
            } else {
                let inspected = self.inspect_image(&image).await?;
                let uid = inspected
                    .config
                    .and_then(|c| c.user)
                    .and_then(|user| user.parse::<u32>().ok());
                ensure!(
                    uid.is_some_and(|uid| uid > 0),
                    "runAsNonRoot requires a verifiable non-root image UID"
                );
                // Use the exact image we checked, not a mutable image tag.
                Some(
                    inspected
                        .id
                        .and_then(nonempty)
                        .context("CRI did not report the verified image ID")?,
                )
            }
        } else {
            None
        };

        let config = p::ContainerConfig {
            metadata: Some(p::ContainerMetadata {
                name: container_name.into(),
                attempt: cfg.attempt,
            }),
            image: Some(p::ImageSpec {
                image: resolved_image.unwrap_or_else(|| image.clone()),
                user_specified_image: image,
            }),
            command: cfg.entrypoint.unwrap_or_default(),
            args: cfg.cmd.unwrap_or_default(),
            working_dir: cfg.working_dir.unwrap_or_default(),
            envs: cfg
                .env
                .unwrap_or_default()
                .into_iter()
                .filter_map(|entry| {
                    entry.split_once('=').map(|(key, value)| p::KeyValue {
                        key: key.into(),
                        value: value.into(),
                    })
                })
                .collect(),
            mounts: mounts(&host)?,
            labels: {
                let mut labels = cfg.labels;
                labels.extend(name_labels(name));
                labels
            },
            log_path: format!("{}-{}.log", path_component(container_name)?, cfg.attempt),
            linux: Some(p::LinuxContainerConfig {
                resources: Some(p::LinuxContainerResources {
                    cpu_period: host.cpu_period.unwrap_or_default(),
                    cpu_quota: host.cpu_quota.unwrap_or_default(),
                    cpu_shares: host.cpu_shares.unwrap_or_default(),
                    memory_limit_in_bytes: host.memory.unwrap_or_default(),
                    ..Default::default()
                }),
                security_context: Some(p::LinuxContainerSecurityContext {
                    capabilities: Some(p::Capability {
                        add_capabilities: host.cap_add.unwrap_or_default(),
                        drop_capabilities: host.cap_drop.unwrap_or_default(),
                    }),
                    privileged: host.privileged.unwrap_or(false),
                    namespace_options: Some(namespace_options),
                    selinux_options: cfg.selinux.map(selinux),
                    run_as_user,
                    run_as_group: cfg.run_as_group.map(int64).or(user_group),
                    readonly_rootfs: host.readonly_rootfs.unwrap_or(false),
                    supplemental_groups: cfg.supplemental_groups,
                    no_new_privs: host
                        .security_opt
                        .as_ref()
                        .is_some_and(|opts| opts.iter().any(|opt| opt == "no-new-privileges")),
                    seccomp: cfg.seccomp.map(seccomp),
                }),
            }),
        };
        // CRI-O needs this metadata even though the sandbox already exists.
        // The daemon retains it across kubelet crashes.
        let sandbox_config = p::PodSandboxConfig {
            log_directory: log_directory(&metadata)?,
            metadata: Some(metadata),
            annotations: sandbox.annotations,
            linux: Some(p::LinuxPodSandboxConfig {
                security_context: Some(p::LinuxSandboxSecurityContext {
                    privileged: sandbox
                        .labels
                        .get(PRIVILEGED_LABEL)
                        .is_some_and(|v| v == "true"),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let response: p::ContainerId = self
            .rpc(
                "CreateContainer",
                p::CreateContainerRequest {
                    pod_sandbox_id: sandbox.id,
                    config: Some(config),
                    sandbox_config: Some(sandbox_config),
                },
            )
            .await?;
        ensure!(
            !response.container_id.is_empty(),
            "CRI returned an empty container ID"
        );
        Ok(response.container_id)
    }
}

#[async_trait]
impl ContainerBackend for CriBackend {
    fn manages_pod_network(&self) -> bool {
        true
    }

    async fn version_identity(&self) -> Result<String> {
        let response: p::VersionResponse = self
            .rpc(
                "Version",
                p::VersionRequest {
                    version: "0.1.0".into(),
                },
            )
            .await?;
        ensure!(
            response.runtime_api_version == "v1",
            "Expected CRI v1, got {}",
            response.runtime_api_version
        );
        Ok(format!(
            "{}://{}",
            response.runtime_name, response.runtime_version
        ))
    }

    async fn inspect_image(&self, image: &str) -> Result<ImageInspect> {
        let response: p::ImageStatusResponse = self
            .rpc(
                "ImageStatus",
                p::ImageStatusRequest {
                    image: image_spec(image),
                },
            )
            .await?;
        let image = response
            .image
            .with_context(|| format!("No such image: {image}"))?;
        Ok(ImageInspect {
            id: Some(image.id),
            config: Some(ImageConfig {
                user: image
                    .uid
                    .map(|uid| uid.value.to_string())
                    .or_else(|| nonempty(image.username)),
                ..Default::default()
            }),
        })
    }

    fn pull_image<'a>(&'a self, image: &'a str) -> BackendStream<'a, PullProgress> {
        stream::once(async move {
            let response: p::PullImageResponse = self
                .rpc(
                    "PullImage",
                    p::PullImageRequest {
                        image: image_spec(image),
                    },
                )
                .await?;
            Ok(PullProgress {
                status: Some(format!("Pulled {}", response.image_ref)),
                ..Default::default()
            })
        })
        .boxed()
    }

    async fn create_container(&self, name: &str, cfg: ContainerConfig) -> Result<String> {
        ensure!(
            self.resolve(name).await?.is_none(),
            "Container name Conflict: {name} already in use"
        );
        if cfg.sandbox.is_some()
            || (name.ends_with("_pause")
                && cfg
                    .host_config
                    .as_ref()
                    .and_then(|h| h.network_mode.as_deref())
                    .is_none_or(|net| !net.starts_with("container:")))
        {
            self.create_sandbox(name, cfg).await
        } else {
            self.create_workload(name, cfg).await
        }
    }

    async fn start_container(&self, name: &str) -> Result<()> {
        match self.target(name).await? {
            Target::Sandbox(s) => {
                // RunPodSandbox already started it.
                ensure!(
                    s.state == p::PodSandboxState::Ready as i32,
                    "Sandbox {name} is not ready"
                );
            }
            Target::Container(c) => {
                let _: p::Empty = self
                    .rpc("StartContainer", p::ContainerId { container_id: c.id })
                    .await?;
            }
        }
        Ok(())
    }

    async fn stop_container(&self, name: &str, options: StopContainerOptions) -> Result<()> {
        match self.resolve(name).await? {
            Some(Target::Sandbox(s)) => {
                let _: p::Empty = self
                    .rpc(
                        "StopPodSandbox",
                        p::SandboxId {
                            pod_sandbox_id: s.id,
                        },
                    )
                    .await?;
            }
            Some(Target::Container(c)) => {
                let _: p::Empty = self
                    .rpc(
                        "StopContainer",
                        p::StopContainerRequest {
                            container_id: c.id,
                            timeout: options.t.max(0),
                        },
                    )
                    .await?;
            }
            None => {}
        }
        Ok(())
    }

    async fn remove_container(&self, name: &str, options: RemoveContainerOptions) -> Result<()> {
        match self.resolve(name).await? {
            Some(Target::Sandbox(s)) => {
                let id = p::SandboxId {
                    pod_sandbox_id: s.id,
                };
                let _: p::Empty = self.rpc("StopPodSandbox", id.clone()).await?;
                let _: p::Empty = self.rpc("RemovePodSandbox", id).await?;
            }
            Some(Target::Container(c)) => {
                ensure!(
                    options.force || c.state != p::ContainerState::Running as i32,
                    "Cannot remove running container {name}"
                );
                let _: p::Empty = self
                    .rpc("RemoveContainer", p::ContainerId { container_id: c.id })
                    .await?;
            }
            None => {}
        }
        Ok(())
    }

    async fn list_containers(
        &self,
        options: ListContainersOptions,
    ) -> Result<Vec<ContainerSummary>> {
        let (sandboxes, containers) =
            tokio::try_join!(self.sandboxes(None), self.containers(None))?;
        let names: HashMap<_, _> = sandboxes
            .iter()
            .filter_map(|s| Some((s.id.as_str(), s.labels.get(NAME_LABEL)?.as_str())))
            .collect();
        let sandboxes = sandboxes.iter().filter_map(|s| {
            Some(ContainerSummary {
                id: Some(s.id.clone()),
                names: docker_name(s.labels.get(NAME_LABEL)?),
                created: Some(s.created_at / 1_000_000_000),
                state: Some(state_string(sandbox_state(s.state)).into()),
                labels: Some(s.labels.clone()),
                ..Default::default()
            })
        });
        let workloads = containers.into_iter().filter_map(|c| {
            Some(ContainerSummary {
                id: Some(c.id),
                names: docker_name(c.labels.get(NAME_LABEL)?),
                image: c.image.map(|i| i.image),
                created: Some(c.created_at / 1_000_000_000),
                state: Some(state_string(container_state(c.state)).into()),
                host_config: dependency(
                    names
                        .get(c.pod_sandbox_id.as_str())
                        .copied()
                        .unwrap_or(&c.pod_sandbox_id),
                ),
                labels: Some(c.labels),
            })
        });
        let patterns = options
            .filters
            .get("name")
            .into_iter()
            .flatten()
            .map(|name| regex::Regex::new(name))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let states = options.filters.get("status");
        Ok(sandboxes
            .chain(workloads)
            .filter(|c| {
                let state = c.state.as_deref().unwrap_or_default();
                (options.all || state == "running")
                    && states.is_none_or(|states| states.iter().any(|s| s == state))
                    && (patterns.is_empty()
                        || c.names
                            .iter()
                            .flatten()
                            .any(|name| patterns.iter().any(|re| re.is_match(name))))
            })
            .collect())
    }

    async fn inspect_container(&self, name: &str) -> Result<ContainerInspect> {
        match self.target(name).await? {
            Target::Sandbox(s) => {
                let status = self.sandbox_status(s.id).await?;
                let state = sandbox_state(status.state);
                let ip = status
                    .network
                    .and_then(|network| nonempty(network.ip))
                    .or_else(|| s.labels.get(HOST_IP_LABEL).cloned());
                Ok(ContainerInspect {
                    id: Some(status.id),
                    name: s.labels.get(NAME_LABEL).map(|s| format!("/{s}")),
                    state: Some(ContainerStateInfo {
                        status: Some(state),
                        running: Some(state == ContainerStateStatus::Running),
                        started_at: timestamp(status.created_at),
                        ..Default::default()
                    }),
                    network_settings: Some(NetworkSettings {
                        ip_address: ip.clone(),
                        networks: Some(HashMap::from([(
                            self.network.clone(),
                            EndpointSettings { ip_address: ip },
                        )])),
                    }),
                    ..Default::default()
                })
            }
            Target::Container(c) => {
                let status = self.container_status(c.id).await?;
                let state = container_state(status.state);
                Ok(ContainerInspect {
                    id: Some(status.id),
                    name: c.labels.get(NAME_LABEL).map(|s| format!("/{s}")),
                    image: nonempty(status.image_id).or_else(|| nonempty(status.image_ref)),
                    restart_count: status.metadata.map(|m| i64::from(m.attempt)),
                    host_config: dependency(&c.pod_sandbox_id),
                    state: Some(ContainerStateInfo {
                        status: Some(state),
                        running: Some(state == ContainerStateStatus::Running),
                        oom_killed: Some(status.reason == "OOMKilled"),
                        exit_code: (state == ContainerStateStatus::Exited)
                            .then_some(i64::from(status.exit_code)),
                        error: nonempty(status.message),
                        started_at: timestamp(status.started_at),
                        finished_at: timestamp(status.finished_at),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
            }
        }
    }

    async fn update_container(&self, name: &str, options: UpdateContainerOptions) -> Result<()> {
        let _: p::Empty = self
            .rpc(
                "UpdateContainerResources",
                p::UpdateContainerResourcesRequest {
                    container_id: self.container_id(name).await?,
                    linux: Some(p::LinuxContainerResources {
                        cpu_period: options.cpu_period.unwrap_or_default(),
                        cpu_quota: options.cpu_quota.unwrap_or_default(),
                        cpu_shares: options.cpu_shares.unwrap_or_default(),
                        memory_limit_in_bytes: options.memory.unwrap_or_default(),
                        memory_swap_limit_in_bytes: options.memory_swap.unwrap_or_default(),
                    }),
                },
            )
            .await?;
        Ok(())
    }

    fn stats<'a>(
        &'a self,
        name: &'a str,
        _options: StatsOptions,
    ) -> BackendStream<'a, ContainerStats> {
        stream::once(async move {
            let id = self.container_id(name).await?;
            let response: p::ContainerStatsResponse = self
                .rpc("ContainerStats", p::ContainerId { container_id: id })
                .await?;
            let p::ContainerStats { cpu, memory } =
                response.stats.context("CRI returned no container stats")?;
            let cpu = cpu.unwrap_or_default();
            let memory = memory.unwrap_or_default();
            // The caller subtracts cache, so provide CRI's working set directly.
            let memory_usage = memory
                .working_set_bytes
                .or(memory.usage_bytes)
                .map(|v| v.value);
            // CRI reports nanocores directly. One billion nanocores = one core.
            let cpu_nano_cores = cpu.usage_nano_cores.map(|v| v.value);
            Ok(ContainerStats {
                memory_usage,
                cpu_total_usage: cpu.usage_core_nano_seconds.map_or(0, |v| v.value),
                cpu_nano_cores,
                ..Default::default()
            })
        })
        .boxed()
    }

    async fn create_exec(&self, name: &str, options: CreateExecOptions) -> Result<String> {
        ensure!(
            !options.tty.unwrap_or(false) && !options.attach_stdin.unwrap_or(false),
            "CRI ExecSync does not support a TTY or stdin"
        );
        let req = p::ExecSyncRequest {
            container_id: self.container_id(name).await?,
            cmd: options
                .cmd
                .clone()
                .filter(|cmd| !cmd.is_empty())
                .context("Exec requires a command")?,
            timeout: options.timeout_secs.unwrap_or(30).clamp(1, 120),
        };
        let id = self.next_exec.fetch_add(1, Ordering::Relaxed).to_string();
        let mut execs = self.execs.lock().await;
        execs.retain(|_, e| e.touched.elapsed() < Duration::from_secs(300));
        if execs.len() >= MAX_EXEC_ENTRIES {
            let oldest_finished = execs
                .iter()
                .filter(|(_, e)| matches!(e.state, ExecState::Finished(_)))
                .min_by_key(|(_, e)| e.touched)
                .map(|(id, _)| id.clone())
                .context("Too many concurrent CRI exec requests")?;
            execs.remove(&oldest_finished);
        }
        execs.insert(
            id.clone(),
            Exec {
                touched: Instant::now(),
                state: ExecState::Pending(req, options),
            },
        );
        Ok(id)
    }

    async fn start_exec(&self, exec_id: &str) -> Result<StartExecResults> {
        let (req, options) = {
            let mut execs = self.execs.lock().await;
            let exec = execs
                .get_mut(exec_id)
                .context("No such CRI exec instance")?;
            ensure!(
                matches!(exec.state, ExecState::Pending(..)),
                "CRI exec instance already started"
            );
            exec.touched = Instant::now();
            let ExecState::Pending(req, options) =
                std::mem::replace(&mut exec.state, ExecState::Running)
            else {
                unreachable!();
            };
            (req, options)
        };
        let timeout = Duration::from_secs(req.timeout as u64 + 2);
        let result = self
            .rpc_with_timeout::<_, p::ExecSyncResponse>("ExecSync", req, timeout)
            .await;
        let mut execs = self.execs.lock().await;
        let response = match result {
            Ok(response) => {
                execs.insert(
                    exec_id.into(),
                    Exec {
                        touched: Instant::now(),
                        state: ExecState::Finished(response.exit_code),
                    },
                );
                response
            }
            Err(error) => {
                execs.remove(exec_id);
                return Err(error);
            }
        };
        let output = [
            options
                .attach_stdout
                .unwrap_or(false)
                .then_some(LogOutput::StdOut {
                    message: response.stdout,
                }),
            options
                .attach_stderr
                .unwrap_or(false)
                .then_some(LogOutput::StdErr {
                    message: response.stderr,
                }),
        ];
        Ok(StartExecResults::Attached {
            output: stream::iter(output.into_iter().flatten().map(Ok)).boxed(),
            input: None,
        })
    }

    async fn inspect_exec(&self, exec_id: &str) -> Result<ExecInspect> {
        let execs = self.execs.lock().await;
        let exec = execs.get(exec_id).context("No such CRI exec instance")?;
        Ok(ExecInspect {
            running: Some(matches!(exec.state, ExecState::Running)),
            exit_code: match exec.state {
                ExecState::Finished(code) => Some(i64::from(code)),
                _ => None,
            },
        })
    }

    fn logs<'a>(&'a self, name: &'a str, options: LogsOptions) -> BackendStream<'a, LogOutput> {
        self.log_stream(name, options, false)
    }

    fn download_from_container<'a>(
        &'a self,
        _name: &'a str,
        _path: &'a str,
    ) -> BackendStream<'a, Vec<u8>> {
        stream::once(async { bail!("CRI v1 does not support downloading a container archive") })
            .boxed()
    }

    async fn list_volumes(&self) -> Result<Vec<String>> {
        Ok(Vec::new()) // CRI does not manage Docker-style named volumes.
    }

    async fn remove_volume(&self, _name: &str) -> Result<()> {
        bail!("CRI v1 does not manage named volumes")
    }
}

fn selector(key: &str) -> (String, HashMap<String, String>) {
    if key.contains('_') {
        (String::new(), name_labels(key))
    } else {
        (key.into(), HashMap::new())
    }
}

fn matches_target(id: &str, labels: &HashMap<String, String>, key: &str) -> bool {
    labels
        .get(NAME_LABEL)
        .is_some_and(|name| name == key || id == key)
}

fn name_labels(name: &str) -> HashMap<String, String> {
    HashMap::from([(NAME_LABEL.into(), name.into())])
}

fn docker_name(name: &str) -> Option<Vec<String>> {
    Some(vec![format!("/{name}")])
}

fn dependency(sandbox: &str) -> Option<InspectHostConfig> {
    Some(InspectHostConfig {
        network_mode: Some(format!("container:{sandbox}")),
    })
}

fn image_spec(image: &str) -> Option<p::ImageSpec> {
    Some(p::ImageSpec {
        image: image.into(),
        ..Default::default()
    })
}

fn nonempty(s: String) -> Option<String> {
    (!s.is_empty()).then_some(s)
}

fn timestamp(nanos: i64) -> Option<String> {
    (nanos > 0).then(|| chrono::DateTime::from_timestamp_nanos(nanos).to_rfc3339())
}

fn sandbox_state(state: i32) -> ContainerStateStatus {
    if state == p::PodSandboxState::Ready as i32 {
        ContainerStateStatus::Running
    } else {
        ContainerStateStatus::Exited
    }
}

fn container_state(state: i32) -> ContainerStateStatus {
    match p::ContainerState::try_from(state) {
        Ok(p::ContainerState::Created) => ContainerStateStatus::Created,
        Ok(p::ContainerState::Running) => ContainerStateStatus::Running,
        Ok(p::ContainerState::Exited) => ContainerStateStatus::Exited,
        _ => ContainerStateStatus::Dead,
    }
}

fn state_string(state: ContainerStateStatus) -> &'static str {
    match state {
        ContainerStateStatus::Created => "created",
        ContainerStateStatus::Running => "running",
        ContainerStateStatus::Exited => "exited",
        _ => "dead",
    }
}

fn path_component(value: &str) -> Result<&str> {
    ensure!(
        !value.is_empty()
            && value != "."
            && value != ".."
            && !value.contains('/')
            && !value.contains('\0'),
        "Invalid CRI log path component: {value:?}"
    );
    Ok(value)
}

fn log_directory(meta: &p::PodSandboxMetadata) -> Result<String> {
    Ok(format!(
        "{LOG_ROOT}/{}_{}_{}",
        path_component(&meta.namespace)?,
        path_component(&meta.name)?,
        path_component(&meta.uid)?
    ))
}

fn namespace_mode(host: bool, default: p::NamespaceMode) -> i32 {
    (if host {
        p::NamespaceMode::Node
    } else {
        default
    }) as i32
}

fn int64(value: i64) -> p::Int64Value {
    p::Int64Value { value }
}

fn parse_user(user: Option<&str>) -> Result<(Option<p::Int64Value>, Option<p::Int64Value>)> {
    let Some(user) = user else {
        return Ok((None, None));
    };
    let (uid, gid) = user
        .split_once(':')
        .map_or((user, None), |(u, g)| (u, Some(g)));
    let uid = uid.parse::<u32>().context("Invalid numeric CRI user ID")?;
    let gid = gid
        .map(|gid| gid.parse::<u32>().context("Invalid numeric CRI group ID"))
        .transpose()?;
    Ok((
        Some(int64(i64::from(uid))),
        gid.map(|gid| int64(i64::from(gid))),
    ))
}

fn selinux(config: SelinuxConfig) -> p::SelinuxOption {
    p::SelinuxOption {
        user: config.user,
        role: config.role,
        r#type: config.kind,
        level: config.level,
    }
}

fn seccomp(config: SeccompConfig) -> p::SecurityProfile {
    let (kind, localhost_ref) = match config {
        SeccompConfig::RuntimeDefault => (p::ProfileType::RuntimeDefault, String::new()),
        SeccompConfig::Unconfined => (p::ProfileType::Unconfined, String::new()),
        SeccompConfig::Localhost(path) => (p::ProfileType::Localhost, path),
    };
    p::SecurityProfile {
        profile_type: kind as i32,
        localhost_ref,
    }
}

fn dns_config(host: &HostConfig) -> Option<p::DnsConfig> {
    if host.dns.is_none() && host.dns_search.is_none() && host.dns_options.is_none() {
        return None;
    }
    Some(p::DnsConfig {
        servers: host.dns.clone().unwrap_or_default(),
        searches: host.dns_search.clone().unwrap_or_default(),
        options: host.dns_options.clone().unwrap_or_default(),
    })
}

fn port_mappings(host: &HostConfig) -> Result<Vec<p::PortMapping>> {
    let mut ports = Vec::new();
    for (key, bindings) in host.port_bindings.iter().flatten() {
        let (port, protocol) = key.split_once('/').context("Missing CRI port protocol")?;
        let protocol = match protocol {
            "tcp" => p::Protocol::Tcp,
            "udp" => p::Protocol::Udp,
            "sctp" => p::Protocol::Sctp,
            other => bail!("Unsupported CRI port protocol: {other}"),
        };
        let container_port = port.parse::<u16>().context("Invalid CRI container port")?;
        for binding in bindings.iter().flatten() {
            let host_port = binding
                .host_port
                .as_deref()
                .unwrap_or("0")
                .parse::<u16>()
                .context("Invalid CRI host port")?;
            if host_port != 0 {
                ports.push(p::PortMapping {
                    protocol: protocol as i32,
                    container_port: i32::from(container_port),
                    host_port: i32::from(host_port),
                    host_ip: binding.host_ip.clone().unwrap_or_default(),
                });
            }
        }
    }
    Ok(ports)
}

fn mounts(host: &HostConfig) -> Result<Vec<p::Mount>> {
    ensure!(
        host.tmpfs.as_ref().is_none_or(HashMap::is_empty),
        "CRI v1 does not support per-container tmpfs mounts"
    );
    let mut mounts = Vec::new();
    for bind in host.binds.iter().flatten() {
        let mut fields = bind.splitn(3, ':');
        let host_path = fields.next().unwrap_or_default();
        let container_path = fields.next().context("Missing CRI mount destination")?;
        let mut mount = bind_mount(host_path, container_path)?;
        for option in fields.next().unwrap_or_default().split(',') {
            match option {
                "" | "rw" | "private" | "rprivate" => {}
                "ro" => mount.readonly = true,
                "z" | "Z" => mount.selinux_relabel = true,
                "slave" | "rslave" => {
                    mount.propagation = p::MountPropagation::HostToContainer as i32
                }
                "shared" | "rshared" => {
                    mount.propagation = p::MountPropagation::Bidirectional as i32
                }
                other => bail!("Unsupported CRI bind mount option: {other}"),
            }
        }
        mounts.push(mount);
    }
    for config in host.mounts.iter().flatten() {
        if let Some(image) = &config.image {
            let target = config.target.as_deref().unwrap_or_default();
            ensure!(
                std::path::Path::new(target).is_absolute() && !image.is_empty(),
                "Invalid CRI image mount"
            );
            mounts.push(p::Mount {
                container_path: target.into(),
                readonly: true,
                image: image_spec(image),
                ..Default::default()
            });
            continue;
        }

        let mut mount = bind_mount(
            config.source.as_deref().unwrap_or_default(),
            config.target.as_deref().unwrap_or_default(),
        )?;
        mount.readonly = config.read_only.unwrap_or(false);
        mounts.push(mount);
    }
    Ok(mounts)
}

fn bind_mount(host_path: &str, container_path: &str) -> Result<p::Mount> {
    use std::path::Path;
    ensure!(
        Path::new(container_path).is_absolute() && !host_path.is_empty(),
        "Invalid CRI bind mount"
    );
    let host_path = if Path::new(host_path).is_absolute() {
        host_path.into()
    } else {
        std::env::current_dir()?
            .join(host_path)
            .to_string_lossy()
            .into_owned()
    };
    Ok(p::Mount {
        container_path: container_path.into(),
        host_path,
        ..Default::default()
    })
}

fn log_record(
    line: &[u8],
    options: &LogsOptions,
    timestamps: bool,
    pending: &mut [Vec<u8>; 2],
) -> Option<LogOutput> {
    let mut parts = line.splitn(4, |b| *b == b' ');
    let timestamp = parts.next()?;
    let index = match parts.next()? {
        b"stdout" if options.stdout => 0,
        b"stderr" if options.stderr => 1,
        _ => return None,
    };
    let flag = parts.next()?.split(|b| *b == b':').next()?;
    let content = parts.next()?;
    if !matches!(flag, b"F" | b"P") {
        return None;
    }

    let buffer = &mut pending[index];
    if timestamps && buffer.is_empty() {
        buffer.extend_from_slice(timestamp);
        buffer.push(b' ');
    }
    buffer.extend_from_slice(content);
    if flag == b"P" {
        return None;
    }
    buffer.push(b'\n');
    let message = std::mem::take(buffer);
    Some(if index == 0 {
        LogOutput::StdOut { message }
    } else {
        LogOutput::StdErr { message }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pod_sandbox_config_encodes_annotations_at_cri_tag_7() {
        let mut annotations = HashMap::new();
        annotations.insert(
            "k8s.v1.cni.cncf.io/networks".into(),
            "telco/net1-bridge".into(),
        );
        let cfg = p::PodSandboxConfig {
            annotations: annotations.clone(),
            ..Default::default()
        };

        let bytes = cfg.encode_to_vec();
        let decoded = p::PodSandboxConfig::decode(bytes.as_slice()).unwrap();

        // Protobuf wire key for field 7, length-delimited (wire type 2) is (7 << 3) | 2 = 0x3a.
        assert_eq!(bytes.first().copied(), Some((7 << 3) | 2));
        assert_eq!(decoded.annotations, annotations);
    }

    #[test]
    fn pod_sandbox_network_status_decodes_primary_and_additional_ips() {
        let network = p::PodSandboxNetworkStatus {
            ip: "10.85.0.12".into(),
            additional_ips: vec![
                p::PodIp {
                    ip: "10.10.0.20".into(),
                },
                p::PodIp {
                    ip: "fd00::12".into(),
                },
            ],
        };

        let bytes = network.encode_to_vec();
        let decoded = p::PodSandboxNetworkStatus::decode(bytes.as_slice()).unwrap();

        assert_eq!(decoded.ip, "10.85.0.12");
        assert_eq!(
            decoded
                .additional_ips
                .iter()
                .map(|entry| entry.ip.as_str())
                .collect::<Vec<_>>(),
            vec!["10.10.0.20", "fd00::12"]
        );
    }

    #[test]
    fn pod_sandbox_and_status_round_trip_annotations() {
        let annotations = HashMap::from([(
            "k8s.v1.cni.cncf.io/networks".into(),
            "default/bridge-conf".into(),
        )]);
        let sandbox = p::PodSandbox {
            id: "sb-1".into(),
            annotations: annotations.clone(),
            ..Default::default()
        };
        let status = p::PodSandboxStatus {
            id: "sb-1".into(),
            annotations: annotations.clone(),
            ..Default::default()
        };

        let decoded_sandbox = p::PodSandbox::decode(sandbox.encode_to_vec().as_slice()).unwrap();
        let decoded_status =
            p::PodSandboxStatus::decode(status.encode_to_vec().as_slice()).unwrap();

        assert_eq!(decoded_sandbox.annotations, annotations);
        assert_eq!(decoded_status.annotations, annotations);
    }
}

#[cfg(test)]
mod host_port_tests {
    use super::*;

    #[test]
    fn port_mappings_keep_host_addresses_and_protocols_distinct() {
        let binding = |ip: &str| PortBinding {
            host_ip: Some(ip.into()),
            host_port: Some("54323".into()),
        };
        let host = HostConfig {
            port_bindings: Some(HashMap::from([
                (
                    "80/tcp".into(),
                    Some(vec![binding("127.0.0.1"), binding("192.0.2.1")]),
                ),
                ("80/udp".into(), Some(vec![binding("192.0.2.1")])),
            ])),
            ..Default::default()
        };

        let ports = port_mappings(&host).unwrap();
        assert_eq!(ports.len(), 3);
        for (ip, protocol) in [
            ("127.0.0.1", p::Protocol::Tcp),
            ("192.0.2.1", p::Protocol::Tcp),
            ("192.0.2.1", p::Protocol::Udp),
        ] {
            assert!(ports.iter().any(|p| p.host_ip == ip
                && p.protocol == protocol as i32
                && p.container_port == 80
                && p.host_port == 54323));
        }
    }
}

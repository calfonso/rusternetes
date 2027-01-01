//! The container backend the kubelet drives.
//!
//! [`ContainerRuntime`](crate::runtime::ContainerRuntime) holds pod logic
//! (volumes, probes, init containers, networking decisions) and talks to the
//! machine only through [`ContainerBackend`]. Docker and Podman via bollard
//! are one implementation, [`DockerBackend`].

mod cri;
mod cri_proto;
#[cfg(test)]
mod cri_test;
mod docker;
#[cfg(test)]
pub(crate) mod fake;
mod types;
#[cfg(feature = "youki")]
pub mod youki;

pub use cri::{CriBackend, DEFAULT_CRI_ENDPOINT};
pub use docker::DockerBackend;
pub use types::*;

use anyhow::Result;
use async_trait::async_trait;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Default, clap::ValueEnum, PartialEq, Eq)]
pub enum RuntimeKind {
    #[default]
    Podman,
    Docker,
    Crio,
    #[cfg(feature = "youki")]
    Youki,
}

#[derive(Clone, Debug, clap::Args)]
pub struct RuntimeOptions {
    /// Container runtime (Podman and Docker use the Docker-compatible socket).
    #[arg(long, env = "CONTAINER_RUNTIME", value_enum, default_value = "podman")]
    pub container_runtime: RuntimeKind,

    /// Unix socket for CRI-O; accepts an absolute path or unix:///path.
    #[arg(long, default_value = DEFAULT_CRI_ENDPOINT, value_name = "UNIX_SOCKET")]
    pub cri_endpoint: String,
}

impl Default for RuntimeOptions {
    fn default() -> Self {
        Self {
            container_runtime: RuntimeKind::default(),
            cri_endpoint: DEFAULT_CRI_ENDPOINT.into(),
        }
    }
}

impl RuntimeOptions {
    pub async fn connect(&self, network: &str) -> Result<Arc<dyn ContainerBackend>> {
        match self.container_runtime {
            RuntimeKind::Crio => Ok(Arc::new(
                CriBackend::connect_on_network(&self.cri_endpoint, network.to_owned()).await?,
            )),
            #[cfg(feature = "youki")]
            RuntimeKind::Youki => {
                tracing::info!("Using the youki container backend (no container daemon)");
                Ok(Arc::new(youki::YoukiBackend::new(
                    youki::YoukiConfig::from_env(),
                )?))
            }
            RuntimeKind::Podman | RuntimeKind::Docker => {
                #[cfg(feature = "youki")]
                if self.container_runtime == RuntimeKind::Podman
                    && std::env::var("KUBELET_CONTAINER_BACKEND").as_deref() == Ok("youki")
                {
                    tracing::info!("Using the youki container backend (no container daemon)");
                    return Ok(Arc::new(youki::YoukiBackend::new(
                        youki::YoukiConfig::from_env(),
                    )?));
                }
                Ok(Arc::new(DockerBackend::connect_with_local_defaults()?))
            }
        }
    }
}

/// Container operations the kubelet needs from a runtime.
///
/// Containers are addressed by name or ID. Errors keep the backend's own
/// message, since the kubelet matches on a few of them (e.g. name conflicts).
#[async_trait]
pub trait ContainerBackend: Send + Sync {
    /// The backend creates pod sandboxes and sets up their networking itself.
    fn manages_pod_network(&self) -> bool {
        false
    }

    /// Whether containers can join network namespaces the kubelet creates
    /// (`network_mode: "ns:<path>"`). CNI networking is only used when true.
    fn joins_kubelet_netns(&self) -> bool {
        false
    }

    /// Whether a pod's memory-backed emptyDir volumes live on the node: one
    /// tmpfs per volume ([`mount_memory_volume`](Self::mount_memory_volume)),
    /// bound into each container, so the pod's containers share it. Otherwise
    /// each container gets its own tmpfs at the mount path.
    fn memory_volumes_on_node(&self) -> bool {
        false
    }

    /// Make `dir` a tmpfs for an emptyDir with medium Memory (idempotent),
    /// at most `size_limit` bytes when given.
    fn mount_memory_volume(&self, _dir: &std::path::Path, _size_limit: Option<u64>) -> Result<()> {
        anyhow::bail!("memory volumes on the node are not supported by this backend")
    }

    /// Unmount every memory volume below `pod_dir`, before it is removed.
    fn unmount_memory_volumes(&self, _pod_dir: &std::path::Path) -> Result<()> {
        Ok(())
    }

    /// A human-readable identity of the runtime, e.g. `"Podman Engine"`.
    async fn version_identity(&self) -> Result<String>;

    /// The Node's `containerRuntimeVersion`: `<runtime>://<version>`.
    async fn runtime_version(&self) -> Result<String> {
        self.version_identity().await
    }

    async fn inspect_image(&self, image: &str) -> Result<ImageInspect>;

    /// Pull an image, yielding progress messages.
    fn pull_image<'a>(&'a self, image: &'a str) -> BackendStream<'a, PullProgress>;

    /// Create a container named `name`; returns its ID.
    async fn create_container(&self, name: &str, config: ContainerConfig) -> Result<String>;

    async fn start_container(&self, name: &str) -> Result<()>;

    async fn stop_container(&self, name: &str, options: StopContainerOptions) -> Result<()>;

    async fn remove_container(&self, name: &str, options: RemoveContainerOptions) -> Result<()>;

    async fn list_containers(
        &self,
        options: ListContainersOptions,
    ) -> Result<Vec<ContainerSummary>>;

    async fn inspect_container(&self, name: &str) -> Result<ContainerInspect>;

    async fn update_container(&self, name: &str, options: UpdateContainerOptions) -> Result<()>;

    fn stats<'a>(
        &'a self,
        name: &'a str,
        options: StatsOptions,
    ) -> BackendStream<'a, ContainerStats>;

    /// Create an exec instance in a running container; returns its ID.
    async fn create_exec(&self, name: &str, options: CreateExecOptions) -> Result<String>;

    async fn start_exec(&self, exec_id: &str) -> Result<StartExecResults>;

    async fn inspect_exec(&self, exec_id: &str) -> Result<ExecInspect>;

    fn logs<'a>(&'a self, name: &'a str, options: LogsOptions) -> BackendStream<'a, LogOutput>;

    /// Copy `path` out of a container as a tar archive.
    fn download_from_container<'a>(
        &'a self,
        name: &'a str,
        path: &'a str,
    ) -> BackendStream<'a, Vec<u8>>;

    /// Names of the backend's named volumes.
    async fn list_volumes(&self) -> Result<Vec<String>>;

    async fn remove_volume(&self, name: &str) -> Result<()>;
}

//! Wire subset of Kubernetes CRI `runtime.v1`. Fields not used by this client
//! are omitted. Tags match https://github.com/kubernetes/cri-api/blob/v0.34.0/pkg/apis/runtime/v1/api.proto.

use std::collections::HashMap;

type Labels = HashMap<String, String>;

// Keep the type, wire kind and upstream tag together when reading the schema.
macro_rules! message {
    ($name:ident { $($(#[$wire:meta])* $field:ident: $ty:ty),* $(,)? }) => {
        #[derive(Clone, PartialEq, ::prost::Message)]
        pub(super) struct $name {
            $($(#[$wire])* pub(super) $field: $ty),*
        }
    };
}

message!(VersionRequest {
    #[prost(string, tag = "1")]
    version: String,
});
message!(VersionResponse {
    #[prost(string, tag = "2")]
    runtime_name: String,
    #[prost(string, tag = "3")]
    runtime_version: String,
    #[prost(string, tag = "4")]
    runtime_api_version: String,
});
message!(Empty {});

message!(PodSandboxMetadata {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(string, tag = "2")]
    uid: String,
    #[prost(string, tag = "3")]
    namespace: String,
    #[prost(uint32, tag = "4")]
    attempt: u32,
});
message!(PodSandboxConfig {
    #[prost(message, optional, tag = "1")] metadata: Option<PodSandboxMetadata>,
    #[prost(string, tag = "2")] hostname: String,
    #[prost(string, tag = "3")] log_directory: String,
    #[prost(message, optional, tag = "4")] dns_config: Option<DnsConfig>,
    #[prost(message, repeated, tag = "5")] port_mappings: Vec<PortMapping>,
    #[prost(map = "string, string", tag = "6")] labels: Labels,
    #[prost(map = "string, string", tag = "7")] annotations: Labels,
    #[prost(message, optional, tag = "8")] linux: Option<LinuxPodSandboxConfig>,
});
message!(DnsConfig {
    #[prost(string, repeated, tag = "1")] servers: Vec<String>,
    #[prost(string, repeated, tag = "2")] searches: Vec<String>,
    #[prost(string, repeated, tag = "3")] options: Vec<String>,
});
message!(PortMapping {
    #[prost(enumeration = "Protocol", tag = "1")]
    protocol: i32,
    #[prost(int32, tag = "2")]
    container_port: i32,
    #[prost(int32, tag = "3")]
    host_port: i32,
    #[prost(string, tag = "4")]
    host_ip: String,
});
#[derive(Clone, Copy, PartialEq, Eq, Debug, ::prost::Enumeration)]
pub(super) enum Protocol {
    Tcp = 0,
    Udp = 1,
    Sctp = 2,
}

message!(LinuxPodSandboxConfig {
    #[prost(message, optional, tag = "2")] security_context: Option<LinuxSandboxSecurityContext>,
    #[prost(map = "string, string", tag = "3")] sysctls: Labels,
});
message!(LinuxSandboxSecurityContext {
    #[prost(message, optional, tag = "1")] namespace_options: Option<NamespaceOption>,
    #[prost(message, optional, tag = "2")] selinux_options: Option<SelinuxOption>,
    #[prost(message, optional, tag = "3")] run_as_user: Option<Int64Value>,
    #[prost(int64, repeated, tag = "5")] supplemental_groups: Vec<i64>,
    #[prost(bool, tag = "6")] privileged: bool,
    #[prost(message, optional, tag = "8")] run_as_group: Option<Int64Value>,
    #[prost(message, optional, tag = "9")] seccomp: Option<SecurityProfile>,
});
message!(NamespaceOption {
    #[prost(enumeration = "NamespaceMode", tag = "1")]
    network: i32,
    #[prost(enumeration = "NamespaceMode", tag = "2")]
    pid: i32,
    #[prost(enumeration = "NamespaceMode", tag = "3")]
    ipc: i32,
});
#[derive(Clone, Copy, PartialEq, Eq, Debug, ::prost::Enumeration)]
pub(super) enum NamespaceMode {
    Pod = 0,
    Container = 1,
    Node = 2,
}

message!(SelinuxOption {
    #[prost(string, tag = "1")]
    user: String,
    #[prost(string, tag = "2")]
    role: String,
    #[prost(string, tag = "3")]
    r#type: String,
    #[prost(string, tag = "4")]
    level: String,
});
message!(SecurityProfile {
    #[prost(enumeration = "ProfileType", tag = "1")]
    profile_type: i32,
    #[prost(string, tag = "2")]
    localhost_ref: String,
});
#[derive(Clone, Copy, PartialEq, Eq, Debug, ::prost::Enumeration)]
pub(super) enum ProfileType {
    RuntimeDefault = 0,
    Unconfined = 1,
    Localhost = 2,
}

message!(Int64Value {
    #[prost(int64, tag = "1")]
    value: i64,
});
message!(UInt64Value {
    #[prost(uint64, tag = "1")]
    value: u64,
});

message!(RunPodSandboxRequest {
    #[prost(message, optional, tag = "1")] config: Option<PodSandboxConfig>,
});
// StopPodSandboxRequest, RemovePodSandboxRequest and PodSandboxStatusRequest
// share the ID at tag 1 (status defaults verbose to false).
message!(SandboxId {
    #[prost(string, tag = "1")]
    pod_sandbox_id: String,
});
message!(PodSandboxStatusResponse {
    #[prost(message, optional, tag = "1")] status: Option<PodSandboxStatus>,
});
message!(PodSandboxStatus {
    #[prost(string, tag = "1")] id: String,
    #[prost(enumeration = "PodSandboxState", tag = "3")] state: i32,
    #[prost(int64, tag = "4")] created_at: i64,
    #[prost(message, optional, tag = "5")] network: Option<PodSandboxNetworkStatus>,
    #[prost(message, optional, tag = "6")] linux: Option<LinuxPodSandboxStatus>,
    #[prost(map = "string, string", tag = "8")] annotations: Labels,
});
message!(LinuxPodSandboxStatus {
    #[prost(message, optional, tag = "1")] namespaces: Option<Namespace>,
});
message!(Namespace {
    #[prost(message, optional, tag = "2")] options: Option<NamespaceOption>,
});
message!(PodIp {
    #[prost(string, tag = "1")]
    ip: String,
});
message!(PodSandboxNetworkStatus {
    #[prost(string, tag = "1")]
    ip: String,
    #[prost(message, repeated, tag = "2")]
    additional_ips: Vec<PodIp>,
});
#[derive(Clone, Copy, PartialEq, Eq, Debug, ::prost::Enumeration)]
pub(super) enum PodSandboxState {
    Ready = 0,
    NotReady = 1,
}

message!(ListPodSandboxRequest {
    #[prost(message, optional, tag = "1")] filter: Option<PodSandboxFilter>,
});
message!(PodSandboxFilter {
    #[prost(string, tag = "1")]
    id: String,
    #[prost(map = "string, string", tag = "3")]
    label_selector: Labels,
});
message!(ListPodSandboxResponse {
    #[prost(message, repeated, tag = "1")] items: Vec<PodSandbox>,
});
message!(PodSandbox {
    #[prost(string, tag = "1")] id: String,
    #[prost(message, optional, tag = "2")] metadata: Option<PodSandboxMetadata>,
    #[prost(enumeration = "PodSandboxState", tag = "3")] state: i32,
    #[prost(int64, tag = "4")] created_at: i64,
    #[prost(map = "string, string", tag = "5")] labels: Labels,
    #[prost(map = "string, string", tag = "6")] annotations: Labels,
});

message!(ImageSpec {
    #[prost(string, tag = "1")]
    image: String,
    #[prost(string, tag = "18")]
    user_specified_image: String,
});
message!(ImageStatusRequest {
    #[prost(message, optional, tag = "1")] image: Option<ImageSpec>,
});
message!(ImageStatusResponse {
    #[prost(message, optional, tag = "1")] image: Option<Image>,
});
message!(Image {
    #[prost(string, tag = "1")] id: String,
    #[prost(message, optional, tag = "5")] uid: Option<Int64Value>,
    #[prost(string, tag = "6")] username: String,
});
message!(PullImageRequest {
    #[prost(message, optional, tag = "1")] image: Option<ImageSpec>,
});
message!(PullImageResponse {
    #[prost(string, tag = "1")]
    image_ref: String,
});

message!(ContainerMetadata {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(uint32, tag = "2")]
    attempt: u32,
});
message!(ContainerConfig {
    #[prost(message, optional, tag = "1")] metadata: Option<ContainerMetadata>,
    #[prost(message, optional, tag = "2")] image: Option<ImageSpec>,
    #[prost(string, repeated, tag = "3")] command: Vec<String>,
    #[prost(string, repeated, tag = "4")] args: Vec<String>,
    #[prost(string, tag = "5")] working_dir: String,
    #[prost(message, repeated, tag = "6")] envs: Vec<KeyValue>,
    #[prost(message, repeated, tag = "7")] mounts: Vec<Mount>,
    #[prost(map = "string, string", tag = "9")] labels: Labels,
    #[prost(string, tag = "11")] log_path: String,
    #[prost(message, optional, tag = "15")] linux: Option<LinuxContainerConfig>,
});
message!(KeyValue {
    #[prost(string, tag = "1")]
    key: String,
    #[prost(string, tag = "2")]
    value: String,
});
message!(Mount {
    #[prost(string, tag = "1")]
    container_path: String,
    #[prost(string, tag = "2")]
    host_path: String,
    #[prost(bool, tag = "3")]
    readonly: bool,
    #[prost(bool, tag = "4")]
    selinux_relabel: bool,
    #[prost(enumeration = "MountPropagation", tag = "5")]
    propagation: i32,
    #[prost(message, optional, tag = "9")]
    image: Option<ImageSpec>,
});
#[derive(Clone, Copy, PartialEq, Eq, Debug, ::prost::Enumeration)]
pub(super) enum MountPropagation {
    Private = 0,
    HostToContainer = 1,
    Bidirectional = 2,
}

message!(LinuxContainerConfig {
    #[prost(message, optional, tag = "1")] resources: Option<LinuxContainerResources>,
    #[prost(message, optional, tag = "2")] security_context: Option<LinuxContainerSecurityContext>,
});
message!(LinuxContainerResources {
    #[prost(int64, tag = "1")]
    cpu_period: i64,
    #[prost(int64, tag = "2")]
    cpu_quota: i64,
    #[prost(int64, tag = "3")]
    cpu_shares: i64,
    #[prost(int64, tag = "4")]
    memory_limit_in_bytes: i64,
    #[prost(int64, tag = "10")]
    memory_swap_limit_in_bytes: i64,
});
message!(LinuxContainerSecurityContext {
    #[prost(message, optional, tag = "1")] capabilities: Option<Capability>,
    #[prost(bool, tag = "2")] privileged: bool,
    #[prost(message, optional, tag = "3")] namespace_options: Option<NamespaceOption>,
    #[prost(message, optional, tag = "4")] selinux_options: Option<SelinuxOption>,
    #[prost(message, optional, tag = "5")] run_as_user: Option<Int64Value>,
    #[prost(bool, tag = "7")] readonly_rootfs: bool,
    #[prost(int64, repeated, tag = "8")] supplemental_groups: Vec<i64>,
    #[prost(bool, tag = "11")] no_new_privs: bool,
    #[prost(message, optional, tag = "12")] run_as_group: Option<Int64Value>,
    #[prost(message, optional, tag = "15")] seccomp: Option<SecurityProfile>,
});
message!(Capability {
    #[prost(string, repeated, tag = "1")] add_capabilities: Vec<String>,
    #[prost(string, repeated, tag = "2")] drop_capabilities: Vec<String>,
});

message!(CreateContainerRequest {
    #[prost(string, tag = "1")] pod_sandbox_id: String,
    #[prost(message, optional, tag = "2")] config: Option<ContainerConfig>,
    #[prost(message, optional, tag = "3")] sandbox_config: Option<PodSandboxConfig>,
});
// CreateContainerResponse and several runtime requests share this ID field.
message!(ContainerId {
    #[prost(string, tag = "1")]
    container_id: String,
});
message!(StopContainerRequest {
    #[prost(string, tag = "1")]
    container_id: String,
    #[prost(int64, tag = "2")]
    timeout: i64,
});
message!(ListContainersRequest {
    #[prost(message, optional, tag = "1")] filter: Option<ContainerFilter>,
});
message!(ContainerFilter {
    #[prost(string, tag = "1")]
    id: String,
    #[prost(map = "string, string", tag = "4")]
    label_selector: Labels,
});
message!(ListContainersResponse {
    #[prost(message, repeated, tag = "1")] containers: Vec<Container>,
});
message!(Container {
    #[prost(string, tag = "1")] id: String,
    #[prost(string, tag = "2")] pod_sandbox_id: String,
    #[prost(message, optional, tag = "4")] image: Option<ImageSpec>,
    #[prost(enumeration = "ContainerState", tag = "6")] state: i32,
    #[prost(int64, tag = "7")] created_at: i64,
    #[prost(map = "string, string", tag = "8")] labels: Labels,
});
#[derive(Clone, Copy, PartialEq, Eq, Debug, ::prost::Enumeration)]
pub(super) enum ContainerState {
    Created = 0,
    Running = 1,
    Exited = 2,
    Unknown = 3,
}

message!(ContainerStatusResponse {
    #[prost(message, optional, tag = "1")] status: Option<ContainerStatus>,
});
message!(ContainerStatus {
    #[prost(string, tag = "1")] id: String,
    #[prost(message, optional, tag = "2")] metadata: Option<ContainerMetadata>,
    #[prost(enumeration = "ContainerState", tag = "3")] state: i32,
    #[prost(int64, tag = "5")] started_at: i64,
    #[prost(int64, tag = "6")] finished_at: i64,
    #[prost(int32, tag = "7")] exit_code: i32,
    #[prost(string, tag = "9")] image_ref: String,
    #[prost(string, tag = "10")] reason: String,
    #[prost(string, tag = "11")] message: String,
    #[prost(string, tag = "15")] log_path: String,
    #[prost(string, tag = "17")] image_id: String,
});
message!(UpdateContainerResourcesRequest {
    #[prost(string, tag = "1")] container_id: String,
    #[prost(message, optional, tag = "2")] linux: Option<LinuxContainerResources>,
});
message!(ExecSyncRequest {
    #[prost(string, tag = "1")] container_id: String,
    #[prost(string, repeated, tag = "2")] cmd: Vec<String>,
    #[prost(int64, tag = "3")] timeout: i64,
});
message!(ExecSyncResponse {
    #[prost(bytes = "vec", tag = "1")] stdout: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")] stderr: Vec<u8>,
    #[prost(int32, tag = "3")] exit_code: i32,
});
message!(ContainerStatsResponse {
    #[prost(message, optional, tag = "1")] stats: Option<ContainerStats>,
});
message!(ContainerStats {
    #[prost(message, optional, tag = "2")] cpu: Option<CpuUsage>,
    #[prost(message, optional, tag = "3")] memory: Option<MemoryUsage>,
});
message!(CpuUsage {
    #[prost(message, optional, tag = "2")] usage_core_nano_seconds: Option<UInt64Value>,
    #[prost(message, optional, tag = "3")] usage_nano_cores: Option<UInt64Value>,
});
message!(MemoryUsage {
    #[prost(message, optional, tag = "2")] working_set_bytes: Option<UInt64Value>,
    #[prost(message, optional, tag = "4")] usage_bytes: Option<UInt64Value>,
});

//! Kubernetes compatibility version reported by Rusternetes components.

pub const MAJOR: &str = env!("RUSTERNETES_KUBERNETES_MAJOR");
pub const MINOR: &str = env!("RUSTERNETES_KUBERNETES_MINOR");
pub const GIT_VERSION: &str = concat!("v", env!("RUSTERNETES_KUBERNETES_VERSION"));
pub const NODE_VERSION: &str = concat!("v", env!("RUSTERNETES_KUBERNETES_VERSION"), "-rusternetes");

//! Startup manifest auto-applier supporting raw YAML/JSON and pure-Rust Kustomize.

pub mod applier;
pub mod kustomize;

pub use applier::{
    apply_loaded_manifests, dependency_tier, run_manifest_applier, sort_manifests, wait_for_readyz,
    ApplySummary, ManifestApplierConfig,
};
pub use kustomize::{load_manifest_file, load_manifests_from_dirs, LoadedManifest};

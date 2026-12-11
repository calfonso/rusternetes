//! Local API server discovery and idempotent manifest application.

use crate::manifests::kustomize::LoadedManifest;
use anyhow::{anyhow, bail, Context, Result};
use reqwest::{header, Client, StatusCode, Url};
use serde::Deserialize;
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};

/// Configuration for connecting the manifest auto-applier to the local API server.
#[derive(Debug, Clone)]
pub struct ManifestApplierConfig {
    pub manifests_dirs: Vec<PathBuf>,
    pub bind_address: String,
    pub tls: bool,
    pub client_ca_file: Option<PathBuf>,
    pub client_cert_file: Option<PathBuf>,
    pub client_key_file: Option<PathBuf>,
    pub ready_timeout: Duration,
}

impl ManifestApplierConfig {
    /// Resolve the loopback base URL for the local API server.
    pub fn local_base_url(&self) -> Result<Url> {
        let scheme = if self.tls { "https" } else { "http" };
        let host_port = match self.bind_address.parse::<SocketAddr>() {
            Ok(SocketAddr::V4(v4)) => {
                let ip = if v4.ip().is_unspecified() {
                    "127.0.0.1".to_string()
                } else {
                    v4.ip().to_string()
                };
                format!("{ip}:{}", v4.port())
            }
            Ok(SocketAddr::V6(v6)) => {
                let ip = if v6.ip().is_unspecified() {
                    "::1".to_string()
                } else {
                    v6.ip().to_string()
                };
                format!("[{ip}]:{}", v6.port())
            }
            Err(_) => self.bind_address.clone(),
        };

        Url::parse(&format!("{scheme}://{host_port}"))
            .with_context(|| format!("invalid local API server address '{}'", self.bind_address))
    }

    fn build_client(&self) -> Result<Client> {
        let mut builder = Client::builder()
            .use_rustls_tls()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10));

        if self.tls {
            if let Some(ref ca_path) = self.client_ca_file {
                builder = builder.tls_built_in_root_certs(false);
                let ca_bytes = std::fs::read(ca_path).with_context(|| {
                    format!("failed to read client CA file {}", ca_path.display())
                })?;
                let certs = reqwest::Certificate::from_pem_bundle(&ca_bytes)
                    .with_context(|| format!("failed to parse CA bundle {}", ca_path.display()))?;
                for cert in certs {
                    builder = builder.add_root_certificate(cert);
                }

                let (cert_path, key_path) = match (&self.client_cert_file, &self.client_key_file) {
                    (Some(c), Some(k)) => (Some(c.clone()), Some(k.clone())),
                    _ => discover_sibling_client_identity(ca_path),
                };

                if let (Some(cert_path), Some(key_path)) = (cert_path, key_path) {
                    let mut pem = std::fs::read(&cert_path).with_context(|| {
                        format!("failed to read client cert {}", cert_path.display())
                    })?;
                    pem.push(b'\n');
                    pem.extend(std::fs::read(&key_path).with_context(|| {
                        format!("failed to read client key {}", key_path.display())
                    })?);
                    let identity = reqwest::Identity::from_pem(&pem).with_context(|| {
                        format!(
                            "failed to load mTLS client identity from {}",
                            cert_path.display()
                        )
                    })?;
                    builder = builder.identity(identity);
                }
            } else {
                // Local self-signed TLS without a CA bundle.
                builder = builder.danger_accept_invalid_certs(true);
            }
        }

        builder
            .build()
            .context("failed to build local API HTTP client")
    }
}

fn discover_sibling_client_identity(ca_path: &Path) -> (Option<PathBuf>, Option<PathBuf>) {
    let Some(dir) = ca_path.parent() else {
        return (None, None);
    };
    let cert = dir.join("client.crt");
    let key = dir.join("client.key");
    if cert.is_file() && key.is_file() {
        (Some(cert), Some(key))
    } else {
        (None, None)
    }
}

/// Summary returned by an apply pass.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ApplySummary {
    pub created: usize,
    pub updated: usize,
    pub failed: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ApplyOutcome {
    Created,
    Updated,
}

#[derive(Debug, Clone, Deserialize)]
struct ApiResourceList {
    #[serde(default)]
    resources: Vec<ApiResourceEntry>,
}

#[derive(Debug, Clone, Deserialize)]
struct ApiResourceEntry {
    name: String,
    namespaced: bool,
    kind: String,
}

#[derive(Debug, Clone)]
struct ResourceMeta {
    plural: String,
    namespaced: bool,
    api_prefix: String,
}

#[derive(Default)]
struct DiscoveryCache {
    groups: HashMap<String, Vec<ApiResourceEntry>>,
}

impl DiscoveryCache {
    fn clear(&mut self) {
        self.groups.clear();
    }

    async fn resolve(
        &mut self,
        client: &Client,
        base_url: &Url,
        api_version: &str,
        kind: &str,
    ) -> Result<Option<ResourceMeta>> {
        let api_prefix = api_prefix_for_version(api_version);

        if !self.groups.contains_key(api_version) {
            let url = base_url.join(&api_prefix)?;
            let resp = client.get(url).send().await?;
            if resp.status() == StatusCode::NOT_FOUND {
                return Ok(None);
            }
            if !resp.status().is_success() {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                bail!("discovery GET {api_prefix} failed ({status}): {body}");
            }
            let list: ApiResourceList = resp
                .json()
                .await
                .with_context(|| format!("invalid discovery response from {api_prefix}"))?;
            self.groups.insert(api_version.to_string(), list.resources);
        }

        let found = self.groups.get(api_version).and_then(|entries| {
            entries
                .iter()
                .find(|entry| entry.kind == kind && !entry.name.contains('/'))
                .map(|entry| ResourceMeta {
                    plural: entry.name.clone(),
                    namespaced: entry.namespaced,
                    api_prefix,
                })
        });

        Ok(found)
    }
}

fn api_prefix_for_version(api_version: &str) -> String {
    if api_version.contains('/') {
        format!("/apis/{api_version}")
    } else {
        format!("/api/{api_version}")
    }
}

/// Static Kubernetes dependency tier (used both offline and as a base for
/// discovery-aware ordering).
pub fn dependency_tier(kind: &str, discovered_namespaced: Option<bool>) -> u8 {
    match kind {
        "Namespace"
        | "CustomResourceDefinition"
        | "StorageClass"
        | "PriorityClass"
        | "IngressClass"
        | "RuntimeClass" => 0,
        "ServiceAccount"
        | "Role"
        | "ClusterRole"
        | "RoleBinding"
        | "ClusterRoleBinding"
        | "Secret"
        | "ConfigMap"
        | "PersistentVolume"
        | "PersistentVolumeClaim"
        | "ResourceQuota"
        | "LimitRange"
        | "PodDisruptionBudget" => 1,
        "Service" | "Endpoints" | "EndpointSlice" => 2,
        "Deployment"
        | "StatefulSet"
        | "DaemonSet"
        | "ReplicaSet"
        | "ReplicationController"
        | "Job"
        | "CronJob"
        | "Pod"
        | "HorizontalPodAutoscaler" => 3,
        "Ingress" | "NetworkPolicy" => 4,
        _ => match discovered_namespaced {
            // Cluster-scoped extension resources (e.g. namespace/security wrappers)
            // are foundations and must be created before namespaced resources.
            Some(false) => 0,
            // Namespaced extension resources (e.g. ingress routers) apply after workloads.
            Some(true) => 4,
            // Not yet discovered (e.g. custom resources whose CRD is in the same batch).
            None => 5,
        },
    }
}

/// Sort manifests into Kubernetes dependency order while preserving relative
/// discovery order within each tier.
pub fn sort_manifests(manifests: &mut [LoadedManifest]) {
    manifests.sort_by_key(|m| {
        let kind = m
            .object
            .get("kind")
            .and_then(Value::as_str)
            .unwrap_or_default();
        dependency_tier(kind, None)
    });
}

/// Wait for the local API server `/readyz` endpoint to return 200 OK.
pub async fn wait_for_readyz(client: &Client, base_url: &Url, timeout: Duration) -> Result<()> {
    let url = base_url.join("/readyz")?;
    let deadline = Instant::now() + timeout;
    let mut backoff = Duration::from_millis(150);

    loop {
        match client.get(url.clone()).send().await {
            Ok(resp) if resp.status().is_success() => {
                debug!("Local API server ready at {}", url);
                return Ok(());
            }
            Ok(resp) => {
                debug!(
                    "Waiting for local API server /readyz: HTTP {}",
                    resp.status()
                );
            }
            Err(err) => {
                debug!("Waiting for local API server /readyz: {}", err);
            }
        }

        if Instant::now() >= deadline {
            bail!(
                "timed out waiting for local API server readiness at {}",
                url
            );
        }

        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(1));
    }
}

/// Background startup task: waits for local `/readyz`, scans configured
/// manifest directories, and applies all objects idempotently.
pub async fn run_manifest_applier(config: ManifestApplierConfig) -> Result<ApplySummary> {
    let existing_dirs: Vec<PathBuf> = config
        .manifests_dirs
        .iter()
        .filter(|d| d.exists())
        .cloned()
        .collect();

    if existing_dirs.is_empty() {
        debug!(
            "No manifest directories found among {:?}; skipping auto-apply",
            config.manifests_dirs
        );
        return Ok(ApplySummary::default());
    }

    let base_url = config.local_base_url()?;
    let client = config.build_client()?;

    wait_for_readyz(&client, &base_url, config.ready_timeout).await?;

    let manifests = crate::manifests::kustomize::load_manifests_from_dirs(&existing_dirs)?;
    if manifests.is_empty() {
        info!(
            "No manifests found in {:?}; auto-apply complete",
            existing_dirs
        );
        return Ok(ApplySummary::default());
    }

    info!(
        "Auto-applying {} manifest(s) from {:?}",
        manifests.len(),
        existing_dirs
    );

    let summary = apply_loaded_manifests(&client, &base_url, manifests).await?;
    info!(
        "Manifest auto-apply finished: {} created, {} updated, {} failed",
        summary.created, summary.updated, summary.failed
    );

    Ok(summary)
}

/// Apply an already-loaded set of manifests against the API server at `base_url`.
pub async fn apply_loaded_manifests(
    client: &Client,
    base_url: &Url,
    mut manifests: Vec<LoadedManifest>,
) -> Result<ApplySummary> {
    let mut discovery = DiscoveryCache::default();

    // Pre-resolve scopes for already-registered API groups so cluster-scoped
    // extension resources sort into Tier 0 before namespaced resources.
    let mut tiers = Vec::with_capacity(manifests.len());
    for manifest in &manifests {
        let api_version = manifest
            .object
            .get("apiVersion")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let kind = manifest
            .object
            .get("kind")
            .and_then(Value::as_str)
            .unwrap_or_default();

        let namespaced = if !api_version.is_empty() && !kind.is_empty() {
            discovery
                .resolve(client, base_url, api_version, kind)
                .await
                .ok()
                .flatten()
                .map(|meta| meta.namespaced)
        } else {
            None
        };

        tiers.push(dependency_tier(kind, namespaced));
    }

    let mut indexed: Vec<(u8, usize, LoadedManifest)> = manifests
        .drain(..)
        .enumerate()
        .map(|(idx, m)| (tiers[idx], idx, m))
        .collect();
    indexed.sort_by_key(|(tier, idx, _)| (*tier, *idx));

    let mut summary = ApplySummary::default();

    for (_, _, manifest) in indexed {
        match apply_single_with_retry(client, base_url, &mut discovery, &manifest).await {
            Ok(ApplyOutcome::Created) => summary.created += 1,
            Ok(ApplyOutcome::Updated) => summary.updated += 1,
            Err(err) => {
                summary.failed += 1;
                warn!(
                    "Failed to apply manifest from {}: {:#}",
                    manifest.source.display(),
                    err
                );
            }
        }
    }

    Ok(summary)
}

async fn apply_single_with_retry(
    client: &Client,
    base_url: &Url,
    discovery: &mut DiscoveryCache,
    manifest: &LoadedManifest,
) -> Result<ApplyOutcome> {
    let max_attempts = 6;
    let mut backoff = Duration::from_millis(200);

    for attempt in 1..=max_attempts {
        match apply_single_once(client, base_url, discovery, manifest).await {
            Ok(outcome) => return Ok(outcome),
            Err(ApplyError::Transient(err)) if attempt < max_attempts => {
                debug!(
                    "Transient error applying {} (attempt {}/{}): {:#}; retrying in {:?}",
                    manifest.source.display(),
                    attempt,
                    max_attempts,
                    err,
                    backoff
                );
                // Clear discovery on transient errors in case a CRD just registered.
                discovery.clear();
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(2));
            }
            Err(ApplyError::Transient(err)) | Err(ApplyError::Permanent(err)) => {
                return Err(err);
            }
        }
    }

    unreachable!("retry loop always returns on final attempt")
}

enum ApplyError {
    Transient(anyhow::Error),
    Permanent(anyhow::Error),
}

async fn apply_single_once(
    client: &Client,
    base_url: &Url,
    discovery: &mut DiscoveryCache,
    manifest: &LoadedManifest,
) -> std::result::Result<ApplyOutcome, ApplyError> {
    let api_version = manifest
        .object
        .get("apiVersion")
        .and_then(Value::as_str)
        .ok_or_else(|| ApplyError::Permanent(anyhow!("manifest missing apiVersion")))?;
    let kind = manifest
        .object
        .get("kind")
        .and_then(Value::as_str)
        .ok_or_else(|| ApplyError::Permanent(anyhow!("manifest missing kind")))?;
    let name = manifest
        .object
        .pointer("/metadata/name")
        .and_then(Value::as_str)
        .ok_or_else(|| ApplyError::Permanent(anyhow!("{kind} manifest missing metadata.name")))?;

    let meta = match discovery
        .resolve(client, base_url, api_version, kind)
        .await
        .map_err(ApplyError::Transient)?
    {
        Some(meta) => meta,
        None => {
            return Err(ApplyError::Transient(anyhow!(
                "API resource {api_version} {kind} not found in discovery"
            )));
        }
    };

    let mut payload = manifest.object.clone();
    let namespace = normalize_namespace(
        &mut payload,
        meta.namespaced,
        manifest.kustomize_namespace.as_deref(),
    );

    let collection_path = if let Some(ref ns) = namespace {
        format!("{}/namespaces/{ns}/{}", meta.api_prefix, meta.plural)
    } else {
        format!("{}/{}", meta.api_prefix, meta.plural)
    };
    let item_path = format!("{collection_path}/{name}");

    let collection_url = base_url
        .join(&collection_path)
        .map_err(|e| ApplyError::Permanent(e.into()))?;
    let item_url = base_url
        .join(&item_path)
        .map_err(|e| ApplyError::Permanent(e.into()))?;

    let post_resp = client
        .post(collection_url)
        .json(&payload)
        .send()
        .await
        .map_err(|e| ApplyError::Transient(e.into()))?;

    if post_resp.status().is_success() {
        info!(
            "Applied manifest (created): {kind} {}",
            display_target(namespace.as_deref(), name)
        );
        if kind == "CustomResourceDefinition" {
            discovery.clear();
        }
        return Ok(ApplyOutcome::Created);
    }

    let post_status = post_resp.status();
    if post_status != StatusCode::CONFLICT {
        let body = post_resp.text().await.unwrap_or_default();
        let err = anyhow!(
            "POST {collection_path} for {kind} {} failed ({post_status}): {body}",
            display_target(namespace.as_deref(), name)
        );
        return if is_retryable_status(post_status) {
            Err(ApplyError::Transient(err))
        } else {
            Err(ApplyError::Permanent(err))
        };
    }

    // Object already exists (409 Conflict) — apply idempotent JSON Merge Patch
    // so server-assigned fields (UID, resourceVersion, ClusterIP, bound PVC
    // volumeName, status) are preserved across reboots.
    let patch_body = prepare_merge_patch(&payload);
    let patch_resp = client
        .patch(item_url.clone())
        .header(header::CONTENT_TYPE, "application/merge-patch+json")
        .json(&patch_body)
        .send()
        .await
        .map_err(|e| ApplyError::Transient(e.into()))?;

    if patch_resp.status().is_success() {
        info!(
            "Applied manifest (updated): {kind} {}",
            display_target(namespace.as_deref(), name)
        );
        if kind == "CustomResourceDefinition" {
            discovery.clear();
        }
        return Ok(ApplyOutcome::Updated);
    }

    let patch_status = patch_resp.status();
    if matches!(
        patch_status,
        StatusCode::METHOD_NOT_ALLOWED | StatusCode::UNSUPPORTED_MEDIA_TYPE
    ) {
        return put_preserving_immutable(
            client,
            &item_url,
            &item_path,
            kind,
            namespace.as_deref(),
            name,
            &payload,
            discovery,
        )
        .await;
    }

    let body = patch_resp.text().await.unwrap_or_default();
    let err = anyhow!(
        "PATCH {item_path} for {kind} {} failed ({patch_status}): {body}",
        display_target(namespace.as_deref(), name)
    );
    if is_retryable_status(patch_status) || patch_status == StatusCode::CONFLICT {
        Err(ApplyError::Transient(err))
    } else {
        Err(ApplyError::Permanent(err))
    }
}

#[allow(clippy::too_many_arguments)]
async fn put_preserving_immutable(
    client: &Client,
    item_url: &Url,
    item_path: &str,
    kind: &str,
    namespace: Option<&str>,
    name: &str,
    desired: &Value,
    discovery: &mut DiscoveryCache,
) -> std::result::Result<ApplyOutcome, ApplyError> {
    let get_resp = client
        .get(item_url.clone())
        .send()
        .await
        .map_err(|e| ApplyError::Transient(e.into()))?;

    if !get_resp.status().is_success() {
        let status = get_resp.status();
        let body = get_resp.text().await.unwrap_or_default();
        return Err(ApplyError::Transient(anyhow!(
            "GET {item_path} before PUT failed ({status}): {body}"
        )));
    }

    let existing: Value = get_resp
        .json()
        .await
        .map_err(|e| ApplyError::Transient(e.into()))?;
    let merged = merge_immutable_fields(&existing, desired);

    let put_resp = client
        .put(item_url.clone())
        .json(&merged)
        .send()
        .await
        .map_err(|e| ApplyError::Transient(e.into()))?;

    if put_resp.status().is_success() {
        info!(
            "Applied manifest (replaced): {kind} {}",
            display_target(namespace, name)
        );
        if kind == "CustomResourceDefinition" {
            discovery.clear();
        }
        return Ok(ApplyOutcome::Updated);
    }

    let status = put_resp.status();
    let body = put_resp.text().await.unwrap_or_default();
    let err = anyhow!(
        "PUT {item_path} for {kind} {} failed ({status}): {body}",
        display_target(namespace, name)
    );
    if is_retryable_status(status) || status == StatusCode::CONFLICT {
        Err(ApplyError::Transient(err))
    } else {
        Err(ApplyError::Permanent(err))
    }
}

fn normalize_namespace(
    payload: &mut Value,
    namespaced: bool,
    kustomize_namespace: Option<&str>,
) -> Option<String> {
    let meta = payload
        .as_object_mut()?
        .entry("metadata".to_string())
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()?;

    if namespaced {
        let ns = meta
            .get("namespace")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| kustomize_namespace.map(str::to_owned))
            .unwrap_or_else(|| "default".to_string());
        meta.insert("namespace".to_string(), Value::String(ns.clone()));
        Some(ns)
    } else {
        meta.remove("namespace");
        None
    }
}

/// Remove null/empty server-managed fields so RFC 7386 JSON Merge Patch never
/// deletes existing UIDs, resourceVersions, ClusterIPs, or status.
fn prepare_merge_patch(desired: &Value) -> Value {
    let mut patch = desired.clone();
    if let Some(root) = patch.as_object_mut() {
        if root.get("status").map(Value::is_null).unwrap_or(false) {
            root.remove("status");
        }
        if let Some(meta) = root.get_mut("metadata").and_then(Value::as_object_mut) {
            for field in ["uid", "resourceVersion", "creationTimestamp", "generation"] {
                let should_remove = match meta.get(field) {
                    Some(Value::Null) => true,
                    Some(Value::String(s)) if s.is_empty() => true,
                    _ => false,
                };
                if should_remove {
                    meta.remove(field);
                }
            }
        }
        if let Some(spec) = root.get_mut("spec").and_then(Value::as_object_mut) {
            for field in ["clusterIP", "clusterIPs", "volumeName"] {
                let should_remove = match spec.get(field) {
                    Some(Value::Null) => true,
                    Some(Value::String(s)) if s.is_empty() => true,
                    Some(Value::Array(a)) if a.is_empty() => true,
                    _ => false,
                };
                if should_remove {
                    spec.remove(field);
                }
            }
        }
    }
    patch
}

/// Preserve server-assigned immutable fields from `existing` when falling back to PUT.
fn merge_immutable_fields(existing: &Value, desired: &Value) -> Value {
    let mut merged = desired.clone();

    if let (Some(existing_meta), Some(merged_meta)) = (
        existing.get("metadata").and_then(Value::as_object),
        merged
            .as_object_mut()
            .and_then(|r| r.get_mut("metadata"))
            .and_then(Value::as_object_mut),
    ) {
        for field in ["uid", "resourceVersion", "creationTimestamp"] {
            if let Some(val) = existing_meta.get(field) {
                merged_meta.insert(field.to_string(), val.clone());
            }
        }
    }

    if let Some(status) = existing.get("status") {
        if let Some(root) = merged.as_object_mut() {
            if root.get("status").map(Value::is_null).unwrap_or(true) {
                root.insert("status".to_string(), status.clone());
            }
        }
    }

    if let (Some(existing_spec), Some(merged_spec)) = (
        existing.get("spec").and_then(Value::as_object),
        merged
            .as_object_mut()
            .and_then(|r| r.get_mut("spec"))
            .and_then(Value::as_object_mut),
    ) {
        for field in ["clusterIP", "clusterIPs", "volumeName"] {
            let missing_or_empty = match merged_spec.get(field) {
                None | Some(Value::Null) => true,
                Some(Value::String(s)) => s.is_empty(),
                Some(Value::Array(a)) => a.is_empty(),
                _ => false,
            };
            if missing_or_empty {
                if let Some(val) = existing_spec.get(field) {
                    merged_spec.insert(field.to_string(), val.clone());
                }
            }
        }
    }

    merged
}

fn is_retryable_status(status: StatusCode) -> bool {
    status.is_server_error()
        || status == StatusCode::TOO_MANY_REQUESTS
        || status == StatusCode::NOT_FOUND
        || status == StatusCode::REQUEST_TIMEOUT
}

fn display_target(namespace: Option<&str>, name: &str) -> String {
    match namespace {
        Some(ns) => format!("{ns}/{name}"),
        None => name.to_string(),
    }
}

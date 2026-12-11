//! Raw YAML/JSON manifest loading and pure-Rust Kustomize rendering.

use anyhow::{bail, Context, Result};
use base64::Engine;
use serde::Deserialize;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

const KUSTOMIZATION_FILENAMES: &[&str] =
    &["kustomization.yaml", "kustomization.yml", "Kustomization"];

/// Standard Kubernetes cluster-scoped kinds that should never receive a
/// kustomization `namespace:` override during offline rendering.
/// Additional cluster-scoped extension/CRD resources are also normalized
/// dynamically via API discovery at apply time.
const STANDARD_CLUSTER_SCOPED_KINDS: &[&str] = &[
    "Namespace",
    "Node",
    "PersistentVolume",
    "ClusterRole",
    "ClusterRoleBinding",
    "StorageClass",
    "PriorityClass",
    "CustomResourceDefinition",
    "IngressClass",
    "RuntimeClass",
    "MutatingWebhookConfiguration",
    "ValidatingWebhookConfiguration",
    "ValidatingAdmissionPolicy",
    "ValidatingAdmissionPolicyBinding",
    "MutatingAdmissionPolicy",
    "MutatingAdmissionPolicyBinding",
    "ClusterTrustBundle",
    "CSIDriver",
    "CSINode",
    "VolumeAttachment",
];

/// Kinds excluded from `namePrefix` / `nameSuffix` per Kustomize rules.
const NO_NAME_AFFIX_KINDS: &[&str] = &["Namespace", "CustomResourceDefinition"];

/// A single Kubernetes object loaded from disk along with its source path.
#[derive(Debug, Clone)]
pub struct LoadedManifest {
    pub source: PathBuf,
    pub object: Value,
    /// Optional namespace override requested by an enclosing Kustomization,
    /// retained so apply-time discovery can enforce it only for namespaced kinds.
    pub kustomize_namespace: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct KustomizationFile {
    #[serde(default)]
    resources: Vec<String>,
    #[serde(default)]
    bases: Vec<String>,
    #[serde(default)]
    namespace: Option<String>,
    #[serde(default)]
    name_prefix: Option<String>,
    #[serde(default)]
    name_suffix: Option<String>,
    #[serde(default)]
    common_labels: BTreeMap<String, String>,
    #[serde(default)]
    labels: Vec<KustomizeLabel>,
    #[serde(default)]
    common_annotations: BTreeMap<String, String>,
    #[serde(default)]
    config_map_generator: Vec<ConfigMapGeneratorArgs>,
    #[serde(default)]
    secret_generator: Vec<SecretGeneratorArgs>,
    #[serde(default)]
    generator_options: Option<GeneratorOptions>,
    #[serde(default)]
    images: Vec<ImageOverride>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct KustomizeLabel {
    #[serde(default)]
    pairs: BTreeMap<String, String>,
    #[serde(default)]
    include_selectors: bool,
    #[serde(default)]
    include_templates: bool,
}

#[derive(Debug, Default, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GeneratorOptions {
    #[serde(default)]
    disable_name_suffix_hash: bool,
    #[serde(default)]
    labels: BTreeMap<String, String>,
    #[serde(default)]
    annotations: BTreeMap<String, String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConfigMapGeneratorArgs {
    name: String,
    #[serde(default)]
    namespace: Option<String>,
    #[serde(default)]
    literals: Vec<String>,
    #[serde(default)]
    files: Vec<String>,
    #[serde(default)]
    envs: Vec<String>,
    #[serde(default)]
    options: Option<GeneratorOptions>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SecretGeneratorArgs {
    name: String,
    #[serde(default)]
    namespace: Option<String>,
    #[serde(default, rename = "type")]
    secret_type: Option<String>,
    #[serde(default)]
    literals: Vec<String>,
    #[serde(default)]
    files: Vec<String>,
    #[serde(default)]
    envs: Vec<String>,
    #[serde(default)]
    options: Option<GeneratorOptions>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ImageOverride {
    name: String,
    #[serde(default)]
    new_name: Option<String>,
    #[serde(default)]
    new_tag: Option<String>,
    #[serde(default)]
    digest: Option<String>,
}

/// Load all Kubernetes manifests from the given list of directories.
///
/// Missing directories are skipped silently. When a directory contains a
/// Kustomization file (`kustomization.yaml`, `kustomization.yml`, or
/// `Kustomization`), it is rendered via the pure-Rust Kustomize engine and raw
/// scanning does not descend into its children so files listed in `resources:`
/// are never applied twice.
pub fn load_manifests_from_dirs(dirs: &[PathBuf]) -> Result<Vec<LoadedManifest>> {
    let mut all = Vec::new();
    let mut visited_kustomizations = HashSet::new();

    for dir in dirs {
        if !dir.exists() {
            continue;
        }

        if dir.is_file() {
            let docs = load_manifest_file(dir)?;
            all.extend(docs);
            continue;
        }

        scan_directory(dir, &mut visited_kustomizations, &mut all)?;
    }

    Ok(all)
}

fn scan_directory(
    dir: &Path,
    active_kustomizations: &mut HashSet<PathBuf>,
    out: &mut Vec<LoadedManifest>,
) -> Result<()> {
    if let Some(kustomization_path) = find_kustomization_file(dir) {
        let rendered = render_kustomization(dir, &kustomization_path, active_kustomizations)?;
        out.extend(rendered);
        return Ok(());
    }

    let mut entries: Vec<PathBuf> = fs::read_dir(dir)
        .with_context(|| format!("failed to read manifests directory {}", dir.display()))?
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|path| {
            path.file_name()
                .and_then(|n| n.to_str())
                .map(|n| !n.starts_with('.'))
                .unwrap_or(false)
        })
        .collect();
    entries.sort();

    for path in entries {
        if path.is_dir() {
            scan_directory(&path, active_kustomizations, out)?;
        } else if is_manifest_file(&path) {
            let docs = load_manifest_file(&path)?;
            out.extend(docs);
        }
    }

    Ok(())
}

fn find_kustomization_file(dir: &Path) -> Option<PathBuf> {
    for candidate in KUSTOMIZATION_FILENAMES {
        let path = dir.join(candidate);
        if path.is_file() {
            return Some(path);
        }
    }
    None
}

fn is_manifest_file(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .map(|ext| matches!(ext.to_ascii_lowercase().as_str(), "yaml" | "yml" | "json"))
        .unwrap_or(false)
}

/// Parse a single YAML (multi-doc `---`) or JSON manifest file into Kubernetes objects.
pub fn load_manifest_file(path: &Path) -> Result<Vec<LoadedManifest>> {
    let raw = fs::read_to_string(path)
        .with_context(|| format!("failed to read manifest file {}", path.display()))?;

    let is_json = path
        .extension()
        .and_then(|ext| ext.to_str())
        .map(|ext| ext.eq_ignore_ascii_case("json"))
        .unwrap_or(false);

    let mut parsed_values = Vec::new();
    if is_json {
        if !raw.trim().is_empty() {
            let val: Value = serde_json::from_str(&raw)
                .with_context(|| format!("invalid JSON manifest {}", path.display()))?;
            parsed_values.push(val);
        }
    } else {
        for document in serde_yaml::Deserializer::from_str(&raw) {
            let val = Value::deserialize(document)
                .with_context(|| format!("invalid YAML manifest {}", path.display()))?;
            if !val.is_null() {
                parsed_values.push(val);
            }
        }
    }

    let mut manifests = Vec::new();
    for val in parsed_values {
        unpack_value(path, val, &mut manifests);
    }

    Ok(manifests)
}

fn unpack_value(source: &Path, val: Value, out: &mut Vec<LoadedManifest>) {
    let is_list = val
        .get("kind")
        .and_then(Value::as_str)
        .map(|k| k == "List" || k.ends_with("List"))
        .unwrap_or(false);

    if is_list {
        if let Some(items) = val.get("items").and_then(Value::as_array) {
            for item in items {
                if item.is_object() {
                    out.push(LoadedManifest {
                        source: source.to_path_buf(),
                        object: item.clone(),
                        kustomize_namespace: None,
                    });
                }
            }
            return;
        }
    }

    if val.is_object() {
        out.push(LoadedManifest {
            source: source.to_path_buf(),
            object: val,
            kustomize_namespace: None,
        });
    }
}

fn render_kustomization(
    dir: &Path,
    kustomization_path: &Path,
    active_kustomizations: &mut HashSet<PathBuf>,
) -> Result<Vec<LoadedManifest>> {
    let canonical = fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    if !active_kustomizations.insert(canonical.clone()) {
        bail!(
            "cyclic kustomization reference detected at {}",
            dir.display()
        );
    }

    let result = render_kustomization_inner(dir, kustomization_path, active_kustomizations);
    active_kustomizations.remove(&canonical);
    result
}

fn render_kustomization_inner(
    dir: &Path,
    kustomization_path: &Path,
    active_kustomizations: &mut HashSet<PathBuf>,
) -> Result<Vec<LoadedManifest>> {
    let raw = fs::read_to_string(kustomization_path)
        .with_context(|| format!("failed to read {}", kustomization_path.display()))?;
    let kustomization: KustomizationFile = serde_yaml::from_str(&raw)
        .with_context(|| format!("failed to parse {}", kustomization_path.display()))?;

    let mut manifests = Vec::new();

    // 1. Load resources & legacy bases.
    for entry in kustomization.bases.iter().chain(&kustomization.resources) {
        let target = dir.join(entry);
        if target.is_dir() {
            if let Some(sub_k) = find_kustomization_file(&target) {
                let sub = render_kustomization(&target, &sub_k, active_kustomizations)?;
                manifests.extend(sub);
            } else {
                scan_directory(&target, active_kustomizations, &mut manifests)?;
            }
        } else if target.is_file() {
            let docs = load_manifest_file(&target)?;
            manifests.extend(docs);
        } else {
            bail!(
                "kustomization {} references missing resource '{}'",
                kustomization_path.display(),
                entry
            );
        }
    }

    // 2. Run configMapGenerator & secretGenerator and track name rewrites for hash suffixes.
    let mut cm_renames: HashMap<String, String> = HashMap::new();
    let mut secret_renames: HashMap<String, String> = HashMap::new();
    let default_opts = kustomization.generator_options.clone().unwrap_or_default();

    for gen in &kustomization.config_map_generator {
        let (cm, final_name) =
            build_configmap(dir, gen, &default_opts, kustomization.namespace.as_deref())?;
        if final_name != gen.name {
            cm_renames.insert(gen.name.clone(), final_name);
        }
        manifests.push(LoadedManifest {
            source: kustomization_path.to_path_buf(),
            object: cm,
            kustomize_namespace: gen
                .namespace
                .clone()
                .or_else(|| kustomization.namespace.clone()),
        });
    }

    for gen in &kustomization.secret_generator {
        let (secret, final_name) =
            build_secret(dir, gen, &default_opts, kustomization.namespace.as_deref())?;
        if final_name != gen.name {
            secret_renames.insert(gen.name.clone(), final_name);
        }
        manifests.push(LoadedManifest {
            source: kustomization_path.to_path_buf(),
            object: secret,
            kustomize_namespace: gen
                .namespace
                .clone()
                .or_else(|| kustomization.namespace.clone()),
        });
    }

    // 3. Apply namePrefix / nameSuffix and propagate generated ConfigMap/Secret name rewrites.
    let prefix = kustomization.name_prefix.as_deref().unwrap_or("");
    let suffix = kustomization.name_suffix.as_deref().unwrap_or("");
    if !prefix.is_empty() || !suffix.is_empty() {
        for manifest in &mut manifests {
            let kind = object_kind(&manifest.object).unwrap_or_default();
            if NO_NAME_AFFIX_KINDS.contains(&kind.as_str()) {
                continue;
            }

            if let Some(name) = manifest
                .object
                .pointer_mut("/metadata/name")
                .and_then(|v| v.as_str().map(str::to_owned))
            {
                let updated = format!("{prefix}{name}{suffix}");
                if let Some(meta) = manifest
                    .object
                    .get_mut("metadata")
                    .and_then(Value::as_object_mut)
                {
                    meta.insert("name".to_string(), Value::String(updated));
                }
            }
        }

        // Update rename targets with prefix/suffix if generators were also prefixed/suffixed.
        for gen in &kustomization.config_map_generator {
            let suffixed = cm_renames
                .get(&gen.name)
                .cloned()
                .unwrap_or_else(|| gen.name.clone());
            let final_target = format!("{prefix}{suffixed}{suffix}");
            if final_target != gen.name {
                cm_renames.insert(gen.name.clone(), final_target);
            }
        }
        for gen in &kustomization.secret_generator {
            let suffixed = secret_renames
                .get(&gen.name)
                .cloned()
                .unwrap_or_else(|| gen.name.clone());
            let final_target = format!("{prefix}{suffixed}{suffix}");
            if final_target != gen.name {
                secret_renames.insert(gen.name.clone(), final_target);
            }
        }
    }

    if !cm_renames.is_empty() || !secret_renames.is_empty() {
        for manifest in &mut manifests {
            rewrite_generator_refs(&mut manifest.object, &cm_renames, &secret_renames);
        }
    }

    // 4. Apply namespace override.
    if let Some(ref ns) = kustomization.namespace {
        for manifest in &mut manifests {
            let kind = object_kind(&manifest.object).unwrap_or_default();
            if !STANDARD_CLUSTER_SCOPED_KINDS.contains(&kind.as_str()) {
                set_metadata_namespace(&mut manifest.object, ns);
                manifest.kustomize_namespace = Some(ns.clone());
            }

            // Update ServiceAccount subjects in RoleBinding / ClusterRoleBinding.
            if matches!(kind.as_str(), "RoleBinding" | "ClusterRoleBinding") {
                if let Some(subjects) = manifest
                    .object
                    .get_mut("subjects")
                    .and_then(Value::as_array_mut)
                {
                    for subject in subjects {
                        let is_sa = subject
                            .get("kind")
                            .and_then(Value::as_str)
                            .map(|k| k == "ServiceAccount")
                            .unwrap_or(false);
                        if is_sa {
                            if let Some(obj) = subject.as_object_mut() {
                                obj.insert("namespace".to_string(), Value::String(ns.clone()));
                            }
                        }
                    }
                }
            }
        }
    }

    // 5. Apply commonLabels and labels[].
    if !kustomization.common_labels.is_empty() {
        for manifest in &mut manifests {
            apply_labels(
                &mut manifest.object,
                &kustomization.common_labels,
                true,
                true,
            );
        }
    }

    for label_spec in &kustomization.labels {
        if !label_spec.pairs.is_empty() {
            let include_templates = label_spec.include_templates || label_spec.include_selectors;
            for manifest in &mut manifests {
                apply_labels(
                    &mut manifest.object,
                    &label_spec.pairs,
                    label_spec.include_selectors,
                    include_templates,
                );
            }
        }
    }

    // 6. Apply commonAnnotations.
    if !kustomization.common_annotations.is_empty() {
        for manifest in &mut manifests {
            apply_annotations(&mut manifest.object, &kustomization.common_annotations);
        }
    }

    // 7. Apply image overrides.
    if !kustomization.images.is_empty() {
        for manifest in &mut manifests {
            apply_image_overrides(&mut manifest.object, &kustomization.images);
        }
    }

    Ok(manifests)
}

struct GeneratorEntries {
    text: BTreeMap<String, String>,
    binary: BTreeMap<String, Vec<u8>>,
}

fn build_configmap(
    dir: &Path,
    gen: &ConfigMapGeneratorArgs,
    defaults: &GeneratorOptions,
    kustomize_ns: Option<&str>,
) -> Result<(Value, String)> {
    let opts = merge_generator_options(defaults, gen.options.as_ref());
    let entries = collect_generator_entries(dir, &gen.literals, &gen.files, &gen.envs)?;

    let final_name = if opts.disable_name_suffix_hash {
        gen.name.clone()
    } else {
        let hash = compute_generator_hash("ConfigMap", &gen.name, None, &entries);
        format!("{}-{hash}", gen.name)
    };

    let mut metadata = Map::new();
    metadata.insert("name".to_string(), Value::String(final_name.clone()));
    if let Some(ns) = gen.namespace.as_deref().or(kustomize_ns) {
        metadata.insert("namespace".to_string(), Value::String(ns.to_string()));
    }
    if !opts.labels.is_empty() {
        metadata.insert("labels".to_string(), string_map_to_value(&opts.labels));
    }
    if !opts.annotations.is_empty() {
        metadata.insert(
            "annotations".to_string(),
            string_map_to_value(&opts.annotations),
        );
    }

    let mut obj = Map::new();
    obj.insert("apiVersion".to_string(), Value::String("v1".to_string()));
    obj.insert("kind".to_string(), Value::String("ConfigMap".to_string()));
    obj.insert("metadata".to_string(), Value::Object(metadata));
    if !entries.text.is_empty() {
        obj.insert("data".to_string(), string_map_to_value(&entries.text));
    }
    if !entries.binary.is_empty() {
        let encoded: BTreeMap<String, String> = entries
            .binary
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    base64::engine::general_purpose::STANDARD.encode(v),
                )
            })
            .collect();
        obj.insert("binaryData".to_string(), string_map_to_value(&encoded));
    }

    Ok((Value::Object(obj), final_name))
}

fn build_secret(
    dir: &Path,
    gen: &SecretGeneratorArgs,
    defaults: &GeneratorOptions,
    kustomize_ns: Option<&str>,
) -> Result<(Value, String)> {
    let opts = merge_generator_options(defaults, gen.options.as_ref());
    let entries = collect_generator_entries(dir, &gen.literals, &gen.files, &gen.envs)?;

    let secret_type = gen.secret_type.as_deref().unwrap_or("Opaque");
    let final_name = if opts.disable_name_suffix_hash {
        gen.name.clone()
    } else {
        let hash = compute_generator_hash("Secret", &gen.name, Some(secret_type), &entries);
        format!("{}-{hash}", gen.name)
    };

    let mut encoded = BTreeMap::new();
    for (k, v) in &entries.text {
        encoded.insert(
            k.clone(),
            base64::engine::general_purpose::STANDARD.encode(v.as_bytes()),
        );
    }
    for (k, v) in &entries.binary {
        encoded.insert(
            k.clone(),
            base64::engine::general_purpose::STANDARD.encode(v),
        );
    }

    let mut metadata = Map::new();
    metadata.insert("name".to_string(), Value::String(final_name.clone()));
    if let Some(ns) = gen.namespace.as_deref().or(kustomize_ns) {
        metadata.insert("namespace".to_string(), Value::String(ns.to_string()));
    }
    if !opts.labels.is_empty() {
        metadata.insert("labels".to_string(), string_map_to_value(&opts.labels));
    }
    if !opts.annotations.is_empty() {
        metadata.insert(
            "annotations".to_string(),
            string_map_to_value(&opts.annotations),
        );
    }

    let mut obj = Map::new();
    obj.insert("apiVersion".to_string(), Value::String("v1".to_string()));
    obj.insert("kind".to_string(), Value::String("Secret".to_string()));
    obj.insert("type".to_string(), Value::String(secret_type.to_string()));
    obj.insert("metadata".to_string(), Value::Object(metadata));
    if !encoded.is_empty() {
        obj.insert("data".to_string(), string_map_to_value(&encoded));
    }

    Ok((Value::Object(obj), final_name))
}

fn merge_generator_options(
    defaults: &GeneratorOptions,
    specific: Option<&GeneratorOptions>,
) -> GeneratorOptions {
    let mut merged = defaults.clone();
    if let Some(spec) = specific {
        if spec.disable_name_suffix_hash {
            merged.disable_name_suffix_hash = true;
        }
        merged.labels.extend(spec.labels.clone());
        merged.annotations.extend(spec.annotations.clone());
    }
    merged
}

fn collect_generator_entries(
    dir: &Path,
    literals: &[String],
    files: &[String],
    envs: &[String],
) -> Result<GeneratorEntries> {
    let mut text = BTreeMap::new();
    let mut binary = BTreeMap::new();

    for env_file in envs {
        let path = dir.join(env_file);
        let content = fs::read_to_string(&path)
            .with_context(|| format!("failed to read env file {}", path.display()))?;
        for line in content.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            if let Some((k, v)) = trimmed.split_once('=') {
                text.insert(k.trim().to_string(), v.trim().to_string());
            }
        }
    }

    for file_spec in files {
        let (key, rel_path) = match file_spec.split_once('=') {
            Some((k, p)) => (k.to_string(), PathBuf::from(p)),
            None => {
                let p = PathBuf::from(file_spec);
                let k = p
                    .file_name()
                    .and_then(|n| n.to_str())
                    .context("generator file entry missing filename")?
                    .to_string();
                (k, p)
            }
        };

        let full_path = dir.join(&rel_path);
        let bytes = fs::read(&full_path)
            .with_context(|| format!("failed to read generator file {}", full_path.display()))?;
        match String::from_utf8(bytes) {
            Ok(s) => {
                text.insert(key, s);
            }
            Err(e) => {
                binary.insert(key, e.into_bytes());
            }
        }
    }

    for literal in literals {
        let (k, v) = literal.split_once('=').with_context(|| {
            format!("invalid generator literal '{literal}', expected KEY=VALUE")
        })?;
        text.insert(k.to_string(), v.to_string());
    }

    Ok(GeneratorEntries { text, binary })
}

fn compute_generator_hash(
    kind: &str,
    name: &str,
    secret_type: Option<&str>,
    entries: &GeneratorEntries,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(kind.as_bytes());
    hasher.update(b"\0");
    hasher.update(name.as_bytes());
    hasher.update(b"\0");
    if let Some(st) = secret_type {
        hasher.update(st.as_bytes());
        hasher.update(b"\0");
    }

    for (k, v) in &entries.text {
        hasher.update(k.as_bytes());
        hasher.update(b"=");
        hasher.update(v.as_bytes());
        hasher.update(b"\0");
    }
    for (k, v) in &entries.binary {
        hasher.update(k.as_bytes());
        hasher.update(b"=");
        hasher.update(v);
        hasher.update(b"\0");
    }

    let digest = hasher.finalize();
    // 10 lowercase hex chars (K8s DNS-1123 safe and deterministic).
    digest.iter().take(5).map(|b| format!("{b:02x}")).collect()
}

fn string_map_to_value(map: &BTreeMap<String, String>) -> Value {
    let mut out = Map::new();
    for (k, v) in map {
        out.insert(k.clone(), Value::String(v.clone()));
    }
    Value::Object(out)
}

fn object_kind(obj: &Value) -> Option<String> {
    obj.get("kind").and_then(Value::as_str).map(str::to_owned)
}

fn set_metadata_namespace(obj: &mut Value, namespace: &str) {
    if let Some(root) = obj.as_object_mut() {
        let meta = root
            .entry("metadata".to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if let Some(meta_obj) = meta.as_object_mut() {
            meta_obj.insert(
                "namespace".to_string(),
                Value::String(namespace.to_string()),
            );
        }
    }
}

fn merge_string_map(target: &mut Map<String, Value>, key: &str, pairs: &BTreeMap<String, String>) {
    let entry = target
        .entry(key.to_string())
        .or_insert_with(|| Value::Object(Map::new()));
    if let Some(map) = entry.as_object_mut() {
        for (k, v) in pairs {
            map.insert(k.clone(), Value::String(v.clone()));
        }
    }
}

fn apply_labels(
    obj: &mut Value,
    pairs: &BTreeMap<String, String>,
    include_selectors: bool,
    include_templates: bool,
) {
    let kind = object_kind(obj).unwrap_or_default();

    if let Some(meta) = obj.get_mut("metadata").and_then(Value::as_object_mut) {
        merge_string_map(meta, "labels", pairs);
    }

    if include_templates {
        if let Some(tpl_meta) = obj
            .pointer_mut("/spec/template/metadata")
            .and_then(Value::as_object_mut)
        {
            merge_string_map(tpl_meta, "labels", pairs);
        }
        if let Some(job_tpl_meta) = obj
            .pointer_mut("/spec/jobTemplate/spec/template/metadata")
            .and_then(Value::as_object_mut)
        {
            merge_string_map(job_tpl_meta, "labels", pairs);
        }
    }

    if include_selectors {
        if matches!(
            kind.as_str(),
            "Deployment" | "StatefulSet" | "DaemonSet" | "ReplicaSet"
        ) {
            if let Some(selector) = obj
                .pointer_mut("/spec/selector")
                .and_then(Value::as_object_mut)
            {
                merge_string_map(selector, "matchLabels", pairs);
            }
        } else if kind == "Service" {
            if let Some(spec) = obj.get_mut("spec").and_then(Value::as_object_mut) {
                if spec.get("selector").is_some() {
                    merge_string_map(spec, "selector", pairs);
                }
            }
        }
    }
}

fn apply_annotations(obj: &mut Value, annotations: &BTreeMap<String, String>) {
    if let Some(meta) = obj.get_mut("metadata").and_then(Value::as_object_mut) {
        merge_string_map(meta, "annotations", annotations);
    }

    if let Some(tpl_meta) = obj
        .pointer_mut("/spec/template/metadata")
        .and_then(Value::as_object_mut)
    {
        merge_string_map(tpl_meta, "annotations", annotations);
    }
    if let Some(job_tpl_meta) = obj
        .pointer_mut("/spec/jobTemplate/spec/template/metadata")
        .and_then(Value::as_object_mut)
    {
        merge_string_map(job_tpl_meta, "annotations", annotations);
    }
}

fn pod_spec_mut(obj: &mut Value) -> Option<&mut Value> {
    let kind = object_kind(obj)?;
    match kind.as_str() {
        "Pod" => obj.get_mut("spec"),
        "Deployment"
        | "StatefulSet"
        | "DaemonSet"
        | "ReplicaSet"
        | "ReplicationController"
        | "Job" => obj.pointer_mut("/spec/template/spec"),
        "CronJob" => obj.pointer_mut("/spec/jobTemplate/spec/template/spec"),
        _ => None,
    }
}

fn rewrite_generator_refs(
    obj: &mut Value,
    cm_renames: &HashMap<String, String>,
    secret_renames: &HashMap<String, String>,
) {
    let Some(pod_spec) = pod_spec_mut(obj) else {
        return;
    };

    for container_list in ["containers", "initContainers", "ephemeralContainers"] {
        if let Some(containers) = pod_spec
            .get_mut(container_list)
            .and_then(Value::as_array_mut)
        {
            for container in containers {
                if let Some(env_from) = container.get_mut("envFrom").and_then(Value::as_array_mut) {
                    for src in env_from {
                        rewrite_name_field(src, "/configMapRef/name", cm_renames);
                        rewrite_name_field(src, "/secretRef/name", secret_renames);
                    }
                }
                if let Some(envs) = container.get_mut("env").and_then(Value::as_array_mut) {
                    for env in envs {
                        rewrite_name_field(env, "/valueFrom/configMapKeyRef/name", cm_renames);
                        rewrite_name_field(env, "/valueFrom/secretKeyRef/name", secret_renames);
                    }
                }
            }
        }
    }

    if let Some(volumes) = pod_spec.get_mut("volumes").and_then(Value::as_array_mut) {
        for vol in volumes {
            rewrite_name_field(vol, "/configMap/name", cm_renames);
            rewrite_name_field(vol, "/secret/secretName", secret_renames);
            if let Some(sources) = vol
                .pointer_mut("/projected/sources")
                .and_then(Value::as_array_mut)
            {
                for src in sources {
                    rewrite_name_field(src, "/configMap/name", cm_renames);
                    rewrite_name_field(src, "/secret/name", secret_renames);
                }
            }
        }
    }
}

fn rewrite_name_field(root: &mut Value, pointer: &str, renames: &HashMap<String, String>) {
    if let Some(slot) = root.pointer_mut(pointer) {
        if let Some(current) = slot.as_str() {
            if let Some(replacement) = renames.get(current) {
                *slot = Value::String(replacement.clone());
            }
        }
    }
}

fn apply_image_overrides(obj: &mut Value, overrides: &[ImageOverride]) {
    let Some(pod_spec) = pod_spec_mut(obj) else {
        return;
    };

    for container_list in ["containers", "initContainers", "ephemeralContainers"] {
        if let Some(containers) = pod_spec
            .get_mut(container_list)
            .and_then(Value::as_array_mut)
        {
            for container in containers {
                if let Some(img_val) = container.get_mut("image") {
                    if let Some(current) = img_val.as_str() {
                        if let Some(replaced) = rewrite_image_ref(current, overrides) {
                            *img_val = Value::String(replaced);
                        }
                    }
                }
            }
        }
    }
}

fn split_image_ref(image: &str) -> (&str, Option<&str>, Option<&str>) {
    let (without_digest, digest) = match image.split_once('@') {
        Some((head, d)) => (head, Some(d)),
        None => (image, None),
    };

    // Only treat ':' as a tag separator if it appears after the last '/'.
    let last_slash = without_digest.rfind('/');
    let last_colon = without_digest.rfind(':');
    match (last_colon, last_slash) {
        (Some(c), Some(s)) if c > s => {
            (&without_digest[..c], Some(&without_digest[c + 1..]), digest)
        }
        (Some(c), None) => (&without_digest[..c], Some(&without_digest[c + 1..]), digest),
        _ => (without_digest, None, digest),
    }
}

fn rewrite_image_ref(current: &str, overrides: &[ImageOverride]) -> Option<String> {
    let (repo, existing_tag, existing_digest) = split_image_ref(current);
    let rule = overrides.iter().find(|o| o.name == repo)?;

    let name = rule.new_name.as_deref().unwrap_or(repo);

    if let Some(ref digest) = rule.digest {
        if let Some(ref tag) = rule.new_tag {
            return Some(format!("{name}:{tag}@{digest}"));
        }
        return Some(format!("{name}@{digest}"));
    }

    if let Some(ref tag) = rule.new_tag {
        return Some(format!("{name}:{tag}"));
    }

    match (existing_tag, existing_digest) {
        (Some(t), Some(d)) => Some(format!("{name}:{t}@{d}")),
        (Some(t), None) => Some(format!("{name}:{t}")),
        (None, Some(d)) => Some(format!("{name}@{d}")),
        (None, None) => Some(name.to_string()),
    }
}

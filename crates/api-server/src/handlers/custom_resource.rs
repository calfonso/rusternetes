//! Custom Resource (CR) API handlers for dynamically created CRDs
//!
//! This module handles CRUD operations for custom resources defined by CRDs.

#![allow(dead_code)]

use crate::{middleware::AuthContext, state::ApiServerState};
use axum::{
    body::Bytes,
    extract::{Path, State},
    http::StatusCode,
    Extension, Json,
};
use rusternetes_common::{
    admission::Operation,
    authz::{Decision, RequestAttributes},
    resources::{CustomResource, CustomResourceDefinition},
    schema_validation::SchemaValidator,
    List, Result,
};
use rusternetes_storage::{build_key, build_prefix, Storage};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, info, warn};

/// Create a new custom resource instance
pub async fn create_custom_resource(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace)): Path<(String, String, String, Option<String>)>,
    axum::extract::Query(params): axum::extract::Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<(StatusCode, Json<CustomResource>)> {
    // Parse the body manually so we can do strict field validation against the raw bytes
    let mut cr: CustomResource = serde_json::from_slice(&body).map_err(|e| {
        rusternetes_common::Error::InvalidResource(format!("failed to decode: {}", e))
    })?;

    let cr_name = cr.metadata.name.clone();
    info!(
        "Creating custom resource {}/{}/{}: {}",
        group, version, plural, cr_name
    );

    // Look up the CRD first — we need it to check preserve-unknown-fields
    // before strict validation. CRDs with preserve-unknown-fields allow
    // arbitrary top-level fields even with fieldValidation=Strict.
    let crd_name_for_lookup = format!("{}.{}", plural, group);
    let crd_for_validation = get_crd_for_resource(&state, &crd_name_for_lookup).await?;
    let crd_preserves = crd_for_validation.spec.preserve_unknown_fields == Some(true);
    let schema_preserves = crd_for_validation
        .spec
        .versions
        .iter()
        .find(|v| v.name == version)
        .and_then(|v| v.schema.as_ref())
        .map(|s| s.open_apiv3_schema.x_kubernetes_preserve_unknown_fields == Some(true))
        .unwrap_or(false);

    // Strict field validation for CRDs:
    // K8s ref: staging/src/k8s.io/apiextensions-apiserver/pkg/apiserver/customresource_handler.go
    if params.get("fieldValidation").map(|v| v.as_str()) == Some("Strict") {
        // Check unknown top-level fields — but SKIP if CRD preserves unknown fields
        if !cr.extra.is_empty() && !crd_preserves && !schema_preserves {
            let unknown: Vec<&String> = cr.extra.keys().collect();
            return Err(rusternetes_common::Error::InvalidResource(format!(
                "strict decoding error: unknown field \"{}\"",
                unknown[0]
            )));
        }
        // Check unknown metadata fields — K8s validates ObjectMeta strictly,
        // BOTH at root AND in embedded objects (x-kubernetes-embedded-resource).
        // K8s ref: apiextensions-apiserver/pkg/apiserver/schema/objectmeta/validation.go
        if let Ok(body_json) = serde_json::from_slice::<serde_json::Value>(&body) {
            const KNOWN_META: &[&str] = &[
                "name",
                "generateName",
                "namespace",
                "selfLink",
                "uid",
                "resourceVersion",
                "generation",
                "creationTimestamp",
                "deletionTimestamp",
                "deletionGracePeriodSeconds",
                "labels",
                "annotations",
                "ownerReferences",
                "finalizers",
                "managedFields",
                "clusterName",
            ];

            // Recursively find all "metadata" objects in the body and validate them
            fn check_metadata_fields(
                value: &serde_json::Value,
                path: &str,
                known: &[&str],
            ) -> Option<String> {
                if let Some(obj) = value.as_object() {
                    // Check if this object has a "metadata" field
                    if let Some(meta) = obj.get("metadata").and_then(|m| m.as_object()) {
                        let meta_path = if path.is_empty() {
                            ".metadata".to_string()
                        } else {
                            format!("{}.metadata", path)
                        };
                        for key in meta.keys() {
                            if !known.contains(&key.as_str()) {
                                return Some(format!(
                                    "{}.{}: field not declared in schema",
                                    meta_path, key
                                ));
                            }
                        }
                    }
                    // Recurse into all nested objects
                    for (key, val) in obj {
                        if key == "metadata" {
                            continue; // Already checked above
                        }
                        let child_path = if path.is_empty() {
                            format!(".{}", key)
                        } else {
                            format!("{}.{}", path, key)
                        };
                        if let Some(err) = check_metadata_fields(val, &child_path, known) {
                            return Some(err);
                        }
                    }
                } else if let Some(arr) = value.as_array() {
                    for item in arr {
                        if let Some(err) = check_metadata_fields(item, path, known) {
                            return Some(err);
                        }
                    }
                }
                None
            }

            if let Some(err_msg) = check_metadata_fields(&body_json, "", KNOWN_META) {
                return Err(rusternetes_common::Error::InvalidResource(err_msg));
            }
        }
    }
    crate::handlers::validation::validate_strict_fields(&params, &body, &cr)?;

    // Use the CRD we already looked up for preserve-unknown-fields check
    let crd = crd_for_validation;

    // Strict schema validation for nested unknown fields.
    // When fieldValidation=Strict, validate nested fields against the CRD schema
    // and reject unknown fields with K8s-format errors.
    // K8s ref: apiextensions-apiserver/pkg/apiserver/schema/pruning — PruneWithOptions
    if params.get("fieldValidation").map(|v| v.as_str()) == Some("Strict")
        && !crd_preserves
        && !schema_preserves
    {
        if let Some(crd_version) = crd.spec.versions.iter().find(|v| v.name == version) {
            if let Some(ref validation) = crd_version.schema {
                if let Some(ref properties) = validation.open_apiv3_schema.properties {
                    if let Some(spec_schema) = properties.get("spec") {
                        if let Some(ref spec) = cr.spec {
                            SchemaValidator::validate_strict(spec_schema, spec, "spec")?;
                        }
                    }
                }
            }
        }
    }

    // Apply schema defaults before validation
    apply_schema_defaults(&crd, &version, &mut cr);

    // Validate the resource against CRD schema
    validate_custom_resource(&crd, &version, &cr)?;

    // Check authorization
    let attrs = if let Some(ref ns) = namespace {
        RequestAttributes::new(auth_ctx.user.clone(), "create", &plural)
            .with_api_group(&group)
            .with_namespace(ns)
    } else {
        RequestAttributes::new(auth_ctx.user.clone(), "create", &plural).with_api_group(&group)
    };

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    // Ensure metadata fields
    cr.metadata.ensure_uid();
    cr.metadata.ensure_creation_timestamp();

    // Set API version and kind
    let kind = crd.spec.names.kind.clone();
    cr.api_version = format!("{}/{}", group, version);
    cr.kind = kind.clone();

    // Run admission webhooks (mutating + validating) for custom resources
    // K8s runs webhooks for ALL resource types including CRDs
    let cr_is_dry_run = crate::handlers::dryrun::is_dry_run(&params);
    {
        let gvk = rusternetes_common::admission::GroupVersionKind {
            group: group.clone(),
            version: version.clone(),
            kind: kind.clone(),
        };
        let gvr = rusternetes_common::admission::GroupVersionResource {
            group: group.clone(),
            version: version.clone(),
            resource: plural.clone(),
        };
        let user_info = rusternetes_common::admission::UserInfo {
            username: auth_ctx.user.username.clone(),
            uid: auth_ctx.user.uid.clone(),
            groups: auth_ctx.user.groups.clone(),
        };
        let cr_val = serde_json::to_value(&cr).ok();
        // Run mutating webhooks
        let (mutation_response, mutated_obj) = state
            .webhook_manager
            .run_mutating_webhooks_with_dryrun(
                &rusternetes_common::admission::Operation::Create,
                &gvk,
                &gvr,
                namespace.as_deref(),
                &cr_name,
                cr_val.clone(),
                None,
                &user_info,
                cr_is_dry_run,
            )
            .await?;
        // K8s mutating webhooks CAN deny — enforce the denial.
        if let rusternetes_common::admission::AdmissionResponse::Deny(reason) = &mutation_response {
            return Err(rusternetes_common::Error::Forbidden(format!(
                "admission webhook denied the request: {}",
                reason
            )));
        }
        if let Some(mutated) = mutated_obj {
            if let Ok(m) = serde_json::from_value::<CustomResource>(mutated) {
                cr = m;
            }
        }
        // Run validating webhooks
        if let rusternetes_common::admission::AdmissionResponse::Deny(reason) = state
            .webhook_manager
            .run_validating_webhooks_with_dryrun(
                &rusternetes_common::admission::Operation::Create,
                &gvk,
                &gvr,
                namespace.as_deref(),
                &cr_name,
                serde_json::to_value(&cr).ok(),
                None,
                &user_info,
                cr_is_dry_run,
            )
            .await?
        {
            return Err(rusternetes_common::Error::Forbidden(format!(
                "admission webhook denied the request: {}",
                reason
            )));
        }
    }

    check_policies(
        &state,
        &auth_ctx.user,
        Operation::Create,
        (&crd, &version, &plural),
        namespace.as_deref(),
        Some(&cr),
        None,
    )
    .await?;

    // K8s structural pruning: remove unknown fields from the CR based on
    // the CRD schema, unless x-kubernetes-preserve-unknown-fields is set.
    // This happens AFTER webhook mutation so webhook-added fields not in
    // the schema are pruned. K8s ref: apiextensions-apiserver/pkg/apiserver/schema/pruning
    prune_custom_resource(&crd, &version, &mut cr);

    let storage_version = crd
        .spec
        .versions
        .iter()
        .find(|v| v.storage)
        .map(|v| v.name.as_str())
        .unwrap_or(version.as_str());

    let mut stored_cr = crate::conversion::convert_custom_resources_with_storage(
        &crd,
        vec![cr.clone()],
        storage_version,
        &state.storage,
    )
    .await?
    .remove(0);

    if storage_version != version {
        apply_schema_defaults(&crd, storage_version, &mut stored_cr);
        prune_custom_resource(&crd, storage_version, &mut stored_cr);
    }

    // Check for dry-run
    if cr_is_dry_run {
        let mut response_cr = crate::conversion::convert_custom_resources_with_storage(
            &crd,
            vec![stored_cr],
            &version,
            &state.storage,
        )
        .await?
        .remove(0);
        apply_schema_defaults(&crd, &version, &mut response_cr);
        return Ok((StatusCode::OK, Json(response_cr)));
    }

    // Build storage key
    let resource_type = format!("{}_{}", group.replace('.', "_"), plural);
    let key = if let Some(ref ns) = namespace {
        build_key(&resource_type, Some(ns), &cr_name)
    } else {
        build_key(&resource_type, None, &cr_name)
    };

    let created = state.storage.create(&key, &stored_cr).await?;

    let mut response_cr = crate::conversion::convert_custom_resources_with_storage(
        &crd,
        vec![created],
        &version,
        &state.storage,
    )
    .await?
    .remove(0);
    apply_schema_defaults(&crd, &version, &mut response_cr);

    Ok((StatusCode::CREATED, Json(response_cr)))
}

/// Get a specific custom resource instance
pub async fn get_custom_resource(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace, name)): Path<(
        String,
        String,
        String,
        Option<String>,
        String,
    )>,
) -> Result<Json<CustomResource>> {
    info!(
        "Getting custom resource {}/{}/{}: {}",
        group, version, plural, name
    );

    // Find the CRD for this resource type
    let crd_name = format!("{}.{}", plural, group);
    let crd = get_crd_for_resource(&state, &crd_name).await?;

    // Check authorization
    let attrs = if let Some(ref ns) = namespace {
        RequestAttributes::new(auth_ctx.user.clone(), "get", &plural)
            .with_api_group(&group)
            .with_namespace(ns)
            .with_name(&name)
    } else {
        RequestAttributes::new(auth_ctx.user, "get", &plural)
            .with_api_group(&group)
            .with_name(&name)
    };

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    // Build storage key
    let resource_type = format!("{}_{}", group.replace('.', "_"), plural);
    let key = if let Some(ref ns) = namespace {
        build_key(&resource_type, Some(ns), &name)
    } else {
        build_key(&resource_type, None, &name)
    };

    let cr: CustomResource = state.storage.get(&key).await?;
    let mut cr = crate::conversion::convert_custom_resources_with_storage(
        &crd,
        vec![cr],
        &version,
        &state.storage,
    )
    .await?
    .remove(0);

    // Apply schema defaults on read (K8s "defaulting on read")
    apply_schema_defaults(&crd, &version, &mut cr);

    Ok(Json(cr))
}

/// List custom resource instances
pub async fn list_custom_resources(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace)): Path<(String, String, String, Option<String>)>,
    axum::extract::Query(params): axum::extract::Query<HashMap<String, String>>,
) -> Result<Json<List<CustomResource>>> {
    debug!("Listing custom resources {}/{}/{}", group, version, plural);

    // Find the CRD for this resource type
    let crd_name = format!("{}.{}", plural, group);
    let crd = get_crd_for_resource(&state, &crd_name).await?;

    // Check authorization
    let attrs = if let Some(ref ns) = namespace {
        RequestAttributes::new(auth_ctx.user.clone(), "list", &plural)
            .with_api_group(&group)
            .with_namespace(ns)
    } else {
        RequestAttributes::new(auth_ctx.user, "list", &plural).with_api_group(&group)
    };

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    // Build storage prefix
    let resource_type = format!("{}_{}", group.replace('.', "_"), plural);
    let prefix = if let Some(ref ns) = namespace {
        build_prefix(&resource_type, Some(ns))
    } else {
        build_prefix(&resource_type, None)
    };

    let crs: Vec<CustomResource> = state.storage.list(&prefix).await?;
    let mut crs = crate::conversion::convert_custom_resources_with_storage(
        &crd,
        crs,
        &version,
        &state.storage,
    )
    .await?;

    // Apply schema defaults on read (K8s "defaulting on read")
    for cr in &mut crs {
        apply_schema_defaults(&crd, &version, cr);
    }
    // labelSelector / fieldSelector (metadata.name, metadata.namespace, …),
    // as for the built-in kinds: an informer on one object (e.g. a node's own
    // CiliumNode, `fieldSelector=metadata.name=<node>`) must see only it.
    crate::handlers::filtering::apply_selectors(&mut crs, &params)?;

    // A custom resource list is `<Kind>List` in the CRD's group/version, as the
    // upstream apiextensions-apiserver serves it; typed clients (client-go
    // generated clientsets) refuse a bare `v1 List`.
    let list = List::new(
        format!("{}List", crd.spec.names.kind),
        format!("{}/{}", group, version),
        crs,
    );
    Ok(Json(list))
}

fn cr_matches_selectors(
    cr: &CustomResource,
    label_selector: Option<&rusternetes_common::label_selector::LabelSelector>,
    field_selector: Option<&rusternetes_common::field_selector::FieldSelector>,
) -> bool {
    if label_selector.is_none() && field_selector.is_none() {
        return true;
    }
    let Ok(val) = serde_json::to_value(cr) else {
        return false;
    };
    if let Some(ls) = label_selector {
        if !ls.is_empty() && !ls.matches_resource(&val) {
            return false;
        }
    }
    if let Some(fs) = field_selector {
        if !fs.is_empty() && !fs.matches(&val) {
            return false;
        }
    }
    true
}

/// Watch custom resource instances with version conversion and full field/label selector support.
pub async fn watch_custom_resources(
    state: Arc<ApiServerState>,
    auth_ctx: AuthContext,
    group: String,
    version: String,
    plural: String,
    namespace: Option<String>,
    params: crate::handlers::watch::WatchParams,
) -> Result<axum::response::Response> {
    use axum::{body::Body, http::header, response::Response};
    use futures::StreamExt;
    use rusternetes_common::{
        field_selector::FieldSelector, label_selector::LabelSelector, types::ObjectMeta,
    };
    use rusternetes_storage::WatchEvent;
    use std::time::Duration;
    use tokio_stream::wrappers::ReceiverStream;

    let crd_name = format!("{}.{}", plural, group);
    let crd = get_crd_for_resource(&state, &crd_name).await?;

    let attrs = if let Some(ref ns) = namespace {
        RequestAttributes::new(auth_ctx.user.clone(), "watch", &plural)
            .with_api_group(&group)
            .with_namespace(ns)
    } else {
        RequestAttributes::new(auth_ctx.user, "watch", &plural).with_api_group(&group)
    };
    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    if let Some(response) = state
        .watch_cache
        .retry_after_for_future_revision(params.resource_version.as_deref())
        .await?
    {
        return Ok(response);
    }

    let label_selector = match params.label_selector.as_deref().filter(|s| !s.is_empty()) {
        Some(s) => Some(LabelSelector::parse(s).map_err(|e| {
            rusternetes_common::Error::InvalidResource(format!("Invalid label selector: {}", e))
        })?),
        None => None,
    };
    let field_selector = match params.field_selector.as_deref().filter(|s| !s.is_empty()) {
        Some(s) => Some(FieldSelector::parse(s).map_err(|e| {
            rusternetes_common::Error::InvalidResource(format!("Invalid field selector: {}", e))
        })?),
        None => None,
    };

    let allow_bookmarks = params.allow_watch_bookmarks.unwrap_or(false);
    let send_initial_events = params.send_initial_events.unwrap_or(false);
    let timeout_duration = Duration::from_secs(params.timeout_seconds.unwrap_or(600).min(600));
    let requested_rv = params.resource_version.clone();
    let bookmark_kind = crd.spec.names.kind.clone();
    let bookmark_api_version = format!("{}/{}", group, version);

    let resource_type = format!("{}_{}", group.replace('.', "_"), plural);
    let prefix = build_prefix(&resource_type, namespace.as_deref());

    let current_rev = state.storage.current_revision().await.unwrap_or(1);
    let replay_revision = requested_rv
        .as_deref()
        .filter(|rv| !rv.is_empty() && *rv != "0" && *rv != "1")
        .and_then(|rv| rv.parse::<i64>().ok())
        .filter(|&rv| rv > 0 && rv <= current_rev + 1000);

    let watch_stream = if let Some(since_rev) = replay_revision {
        match state
            .storage
            .watch_from_revision(&prefix, since_rev + 1)
            .await
        {
            Ok(stream) => stream,
            Err(_) => {
                let Some((history, rx)) =
                    state.watch_cache.subscribe_from(&prefix, since_rev).await
                else {
                    return Ok(crate::watch_cache::WatchCache::retry_response(since_rev));
                };
                crate::watch_cache::broadcast_to_stream_with_history(history, rx)
            }
        }
    } else {
        let rx = state.watch_cache.subscribe(&prefix).await;
        crate::watch_cache::broadcast_to_stream(rx)
    };

    let existing_raw: Vec<CustomResource> = state.storage.list(&prefix).await?;
    let mut existing_converted = crate::conversion::convert_custom_resources_with_storage(
        &crd,
        existing_raw,
        &version,
        &state.storage,
    )
    .await?;
    for cr in &mut existing_converted {
        apply_schema_defaults(&crd, &version, cr);
    }

    let current_rev = state.storage.current_revision().await.unwrap_or(1);
    let current_rev_str = current_rev.to_string();
    let (tx, rx) = tokio::sync::mpsc::channel::<std::result::Result<String, std::io::Error>>(256);

    let should_send_initial = send_initial_events
        || requested_rv.as_deref() == Some("0")
        || requested_rv.as_deref() == Some("1")
        || requested_rv.is_none();

    let mut initial_latest_rv: Option<String> = None;
    let mut matching_objects: HashMap<String, CustomResource> = HashMap::new();

    for cr in existing_converted {
        if let Some(rv) = cr.metadata.resource_version.as_ref() {
            initial_latest_rv = Some(rv.clone());
        }
        let item_key = if let Some(ref ns) = cr.metadata.namespace {
            build_key(&resource_type, Some(ns), &cr.metadata.name)
        } else {
            build_key(&resource_type, None, &cr.metadata.name)
        };
        if cr_matches_selectors(&cr, label_selector.as_ref(), field_selector.as_ref()) {
            if should_send_initial {
                let ev = serde_json::json!({
                    "type": "ADDED",
                    "object": &cr,
                });
                if let Ok(json) = serde_json::to_string(&ev) {
                    let _ = tx.try_send(Ok(format!("{}\n", json)));
                }
            }
            matching_objects.insert(item_key, cr);
        }
    }

    if send_initial_events {
        let rv = initial_latest_rv
            .clone()
            .unwrap_or_else(|| current_rev_str.clone());
        let ev = serde_json::json!({
            "type": "BOOKMARK",
            "object": {
                "apiVersion": &bookmark_api_version,
                "kind": &bookmark_kind,
                "metadata": {
                    "resourceVersion": rv,
                    "annotations": { "k8s.io/initial-events-end": "true" }
                }
            }
        });
        if let Ok(json) = serde_json::to_string(&ev) {
            let _ = tx.try_send(Ok(format!("{}\n", json)));
        }
    } else if (!should_send_initial || matching_objects.is_empty()) && allow_bookmarks {
        let rv = initial_latest_rv
            .clone()
            .or_else(|| requested_rv.clone())
            .unwrap_or_else(|| current_rev_str.clone());
        let ev = serde_json::json!({
            "type": "BOOKMARK",
            "object": {
                "apiVersion": &bookmark_api_version,
                "kind": &bookmark_kind,
                "metadata": ObjectMeta {
                    resource_version: Some(rv),
                    ..Default::default()
                }
            }
        });
        if let Ok(json) = serde_json::to_string(&ev) {
            let _ = tx.try_send(Ok(format!("{}\n", json)));
        }
    }

    tokio::spawn(async move {
        let mut latest_rv: String = initial_latest_rv
            .or_else(|| {
                requested_rv
                    .as_deref()
                    .and_then(|rv| rv.parse::<i64>().ok())
                    .map(|rv| rv.max(current_rev).to_string())
            })
            .unwrap_or_else(|| current_rev.to_string());

        let mut bookmark_interval = tokio::time::interval(Duration::from_secs(1));
        let mut watch_stream: std::pin::Pin<
            Box<dyn futures::Stream<Item = rusternetes_common::Result<WatchEvent>> + Send>,
        > = Box::pin(watch_stream);

        let watch_future = async {
            loop {
                tokio::select! {
                    _ = tx.closed() => {
                        break;
                    }
                    event_opt = watch_stream.next() => {
                        match event_opt {
                            Some(Ok(WatchEvent::Added(key, value))) => {
                                let Ok(raw_cr) = serde_json::from_str::<CustomResource>(&value) else {
                                    continue;
                                };
                                if let Some(rv) = raw_cr.metadata.resource_version.as_ref() {
                                    latest_rv = rv.clone();
                                }
                                let Ok( fresh_crd ) = get_crd_for_resource(&state, &crd_name).await else {
                                    continue;
                                };
                                let Ok(mut converted) = crate::conversion::convert_custom_resources_with_storage(
                                    &fresh_crd,
                                    vec![raw_cr],
                                    &version,
                                    &state.storage,
                                ).await else {
                                    continue;
                                };
                                let mut cr = converted.remove(0);
                                apply_schema_defaults(&fresh_crd, &version, &mut cr);

                                if cr_matches_selectors(&cr, label_selector.as_ref(), field_selector.as_ref())
                                    && !matching_objects.contains_key(&key)
                                {
                                    matching_objects.insert(key, cr.clone());
                                    let ev = serde_json::json!({ "type": "ADDED", "object": cr });
                                    if let Ok(json) = serde_json::to_string(&ev) {
                                        if tx.send(Ok(format!("{}\n", json))).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                            Some(Ok(WatchEvent::Modified(key, value))) => {
                                let Ok(raw_cr) = serde_json::from_str::<CustomResource>(&value) else {
                                    continue;
                                };
                                if let Some(rv) = raw_cr.metadata.resource_version.as_ref() {
                                    latest_rv = rv.clone();
                                }
                                let Ok(fresh_crd) = get_crd_for_resource(&state, &crd_name).await else {
                                    continue;
                                };
                                let Ok(mut converted) = crate::conversion::convert_custom_resources_with_storage(
                                    &fresh_crd,
                                    vec![raw_cr],
                                    &version,
                                    &state.storage,
                                ).await else {
                                    continue;
                                };
                                let mut cr = converted.remove(0);
                                apply_schema_defaults(&fresh_crd, &version, &mut cr);

                                let now_matches = cr_matches_selectors(
                                    &cr,
                                    label_selector.as_ref(),
                                    field_selector.as_ref(),
                                );
                                let was_matching = matching_objects.contains_key(&key);

                                let outgoing = match (was_matching, now_matches) {
                                    (false, true) => {
                                        matching_objects.insert(key, cr.clone());
                                        Some(("ADDED", cr))
                                    }
                                    (true, true) => {
                                        matching_objects.insert(key, cr.clone());
                                        Some(("MODIFIED", cr))
                                    }
                                    (true, false) => {
                                        let mut prev = matching_objects.remove(&key).unwrap_or(cr.clone());
                                        prev.metadata.resource_version = cr.metadata.resource_version;
                                        Some(("DELETED", prev))
                                    }
                                    (false, false) => None,
                                };

                                if let Some((ev_type, obj)) = outgoing {
                                    let ev = serde_json::json!({ "type": ev_type, "object": obj });
                                    if let Ok(json) = serde_json::to_string(&ev) {
                                        if tx.send(Ok(format!("{}\n", json))).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                            Some(Ok(WatchEvent::Deleted(key, prev_value))) => {
                                let removed = matching_objects.remove(&key);
                                if let Ok(raw_cr) = serde_json::from_str::<CustomResource>(&prev_value) {
                                    if let Some(rv) = raw_cr.metadata.resource_version.as_ref() {
                                        latest_rv = rv.clone();
                                    }
                                    let converted_cr = if let Ok(fresh_crd) = get_crd_for_resource(&state, &crd_name).await {
                                        crate::conversion::convert_custom_resources_with_storage(
                                            &fresh_crd,
                                            vec![raw_cr.clone()],
                                            &version,
                                            &state.storage,
                                        )
                                        .await
                                        .ok()
                                        .and_then(|mut v| v.pop())
                                        .map(|mut cr| {
                                            apply_schema_defaults(&fresh_crd, &version, &mut cr);
                                            cr
                                        })
                                    } else {
                                        None
                                    };
                                    let was_matching = removed.is_some();
                                    let cr = converted_cr.or(removed).unwrap_or(raw_cr);
                                    let should_emit = was_matching
                                        || cr_matches_selectors(
                                            &cr,
                                            label_selector.as_ref(),
                                            field_selector.as_ref(),
                                        );
                                    if should_emit {
                                        let ev = serde_json::json!({ "type": "DELETED", "object": cr });
                                        if let Ok(json) = serde_json::to_string(&ev) {
                                            if tx.send(Ok(format!("{}\n", json))).await.is_err() {
                                                break;
                                            }
                                        }
                                    }
                                } else if let Some(prev) = removed {
                                    let ev = serde_json::json!({ "type": "DELETED", "object": prev });
                                    if let Ok(json) = serde_json::to_string(&ev) {
                                        if tx.send(Ok(format!("{}\n", json))).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                            Some(Err(_)) => continue,
                            None => {
                                tokio::time::sleep(Duration::from_millis(100)).await;
                                let new_rx = state.watch_cache.subscribe(&prefix).await;
                                watch_stream = Box::pin(crate::watch_cache::broadcast_to_stream(new_rx));
                            }
                        }
                    }
                    _ = bookmark_interval.tick() => {
                        if allow_bookmarks || send_initial_events {
                            let ev = serde_json::json!({
                                "type": "BOOKMARK",
                                "object": {
                                    "apiVersion": &bookmark_api_version,
                                    "kind": &bookmark_kind,
                                    "metadata": { "resourceVersion": &latest_rv }
                                }
                            });
                            if let Ok(json) = serde_json::to_string(&ev) {
                                let _ = tx.try_send(Ok(format!("{}\n", json)));
                            }
                        }
                    }
                }
            }
        };

        if tokio::time::timeout(timeout_duration, watch_future)
            .await
            .is_err()
            && (allow_bookmarks || send_initial_events)
        {
            let ev = serde_json::json!({
                "type": "BOOKMARK",
                "object": {
                    "apiVersion": &bookmark_api_version,
                    "kind": &bookmark_kind,
                    "metadata": { "resourceVersion": &latest_rv }
                }
            });
            if let Ok(json) = serde_json::to_string(&ev) {
                let _ = tx.try_send(Ok(format!("{}\n", json)));
            }
        }
    });

    let stream = ReceiverStream::new(rx);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-cache, private")
        .header(header::TRANSFER_ENCODING, "chunked")
        .body(Body::from_stream(stream))
        .map_err(|e| {
            rusternetes_common::Error::Internal(format!("Failed to build response: {}", e))
        })
}

/// Update a custom resource instance
pub async fn update_custom_resource(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace, name)): Path<(
        String,
        String,
        String,
        Option<String>,
        String,
    )>,
    axum::extract::Query(params): axum::extract::Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Json<CustomResource>> {
    // Parse the body manually so we can do strict field validation against the raw bytes
    let mut cr: CustomResource = serde_json::from_slice(&body).map_err(|e| {
        rusternetes_common::Error::InvalidResource(format!("failed to decode: {}", e))
    })?;

    info!(
        "Updating custom resource {}/{}/{}: {}",
        group, version, plural, name
    );

    // Strict field validation: reject unknown top-level fields for CRDs
    let is_strict = params.get("fieldValidation").map(|v| v.as_str()) == Some("Strict");
    if is_strict && !cr.extra.is_empty() {
        let unknown: Vec<&String> = cr.extra.keys().collect();
        return Err(rusternetes_common::Error::InvalidResource(format!(
            "strict decoding error: unknown field \"{}\"",
            unknown[0]
        )));
    }
    crate::handlers::validation::validate_strict_fields(&params, &body, &cr)?;

    // Find the CRD for this resource type
    let crd_name = format!("{}.{}", plural, group);
    let crd = get_crd_for_resource(&state, &crd_name).await?;

    // Strict schema validation for nested unknown fields
    if is_strict {
        let crd_preserves = crd.spec.preserve_unknown_fields == Some(true);
        let schema_preserves = crd
            .spec
            .versions
            .iter()
            .find(|v| v.name == version)
            .and_then(|v| v.schema.as_ref())
            .map(|s| s.open_apiv3_schema.x_kubernetes_preserve_unknown_fields == Some(true))
            .unwrap_or(false);
        if !crd_preserves && !schema_preserves {
            if let Some(crd_version) = crd.spec.versions.iter().find(|v| v.name == version) {
                if let Some(ref validation) = crd_version.schema {
                    if let Some(ref properties) = validation.open_apiv3_schema.properties {
                        if let Some(spec_schema) = properties.get("spec") {
                            if let Some(ref spec) = cr.spec {
                                SchemaValidator::validate_strict(spec_schema, spec, "spec")?;
                            }
                        }
                    }
                }
            }
        }
    }

    // Apply schema defaults before validation
    apply_schema_defaults(&crd, &version, &mut cr);

    // Validate the resource against CRD schema
    validate_custom_resource(&crd, &version, &cr)?;

    // Check authorization
    let attrs = if let Some(ref ns) = namespace {
        RequestAttributes::new(auth_ctx.user.clone(), "update", &plural)
            .with_api_group(&group)
            .with_namespace(ns)
            .with_name(&name)
    } else {
        RequestAttributes::new(auth_ctx.user, "update", &plural)
            .with_api_group(&group)
            .with_name(&name)
    };

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    // Ensure name matches
    cr.metadata.name = name.clone();
    cr.api_version = format!("{}/{}", group, version);
    cr.kind = crd.spec.names.kind.clone();

    let cr_is_dry_run = crate::handlers::dryrun::is_dry_run(&params);

    let resource_type = format!("{}_{}", group.replace('.', "_"), plural);
    let key = build_key(&resource_type, namespace.as_deref(), &name);
    let old = crate::conversion::convert_custom_resources_with_storage(
        &crd,
        vec![state.storage.get(&key).await?],
        &version,
        &state.storage,
    )
    .await?
    .remove(0);

    // Run validating webhooks for UPDATE operations.
    // K8s runs webhooks on all mutating operations (CREATE, UPDATE, DELETE),
    // and webhooks fire even for dry-run requests so deny decisions are honored.
    {
        use rusternetes_common::admission::{
            AdmissionResponse, GroupVersionKind, GroupVersionResource,
        };
        let gvk = GroupVersionKind {
            group: group.clone(),
            version: version.clone(),
            kind: cr.kind.clone(),
        };
        let gvr = GroupVersionResource {
            group: group.clone(),
            version: version.clone(),
            resource: plural.clone(),
        };
        let user_info = (&attrs.user).into();
        let cr_value = serde_json::to_value(&cr).ok();
        if let AdmissionResponse::Deny(reason) = state
            .webhook_manager
            .run_validating_webhooks_with_dryrun(
                &Operation::Update,
                &gvk,
                &gvr,
                namespace.as_deref(),
                &name,
                cr_value,
                serde_json::to_value(&old).ok(),
                &user_info,
                cr_is_dry_run,
            )
            .await?
        {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    check_policies(
        &state,
        &attrs.user,
        Operation::Update,
        (&crd, &version, &plural),
        namespace.as_deref(),
        Some(&cr),
        Some(&old),
    )
    .await?;

    prune_custom_resource(&crd, &version, &mut cr);

    let storage_version = crd
        .spec
        .versions
        .iter()
        .find(|v| v.storage)
        .map(|v| v.name.as_str())
        .unwrap_or(version.as_str());

    let mut stored_cr = crate::conversion::convert_custom_resources_with_storage(
        &crd,
        vec![cr],
        storage_version,
        &state.storage,
    )
    .await?
    .remove(0);

    if storage_version != version {
        apply_schema_defaults(&crd, storage_version, &mut stored_cr);
        prune_custom_resource(&crd, storage_version, &mut stored_cr);
    }

    // Skip persistence for dry-run after webhooks have run.
    if cr_is_dry_run {
        let mut response_cr = crate::conversion::convert_custom_resources_with_storage(
            &crd,
            vec![stored_cr],
            &version,
            &state.storage,
        )
        .await?
        .remove(0);
        apply_schema_defaults(&crd, &version, &mut response_cr);
        return Ok(Json(response_cr));
    }

    let updated = state.storage.update(&key, &stored_cr).await?;
    let mut response_cr = crate::conversion::convert_custom_resources_with_storage(
        &crd,
        vec![updated],
        &version,
        &state.storage,
    )
    .await?
    .remove(0);
    apply_schema_defaults(&crd, &version, &mut response_cr);

    Ok(Json(response_cr))
}

/// Patch a custom resource instance (JSON Patch, JSON Merge Patch, or Strategic Merge Patch)
pub async fn patch_custom_resource(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace, name)): Path<(
        String,
        String,
        String,
        Option<String>,
        String,
    )>,
    req: axum::extract::Request,
) -> Result<Json<CustomResource>> {
    use axum::body::to_bytes;

    info!(
        "Patching custom resource {}/{}/{}: {}",
        group, version, plural, name
    );

    // Find the CRD for this resource type
    let crd_name = format!("{}.{}", plural, group);
    let crd = get_crd_for_resource(&state, &crd_name).await?;

    // Check authorization
    let attrs = if let Some(ref ns) = namespace {
        RequestAttributes::new(auth_ctx.user.clone(), "patch", &plural)
            .with_api_group(&group)
            .with_namespace(ns)
            .with_name(&name)
    } else {
        RequestAttributes::new(auth_ctx.user, "patch", &plural)
            .with_api_group(&group)
            .with_name(&name)
    };

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    // Get the current resource
    let resource_type = format!("{}_{}", group.replace('.', "_"), plural);
    let key = if let Some(ref ns) = namespace {
        build_key(&resource_type, Some(ns), &name)
    } else {
        build_key(&resource_type, None, &name)
    };

    // Get current resource (may not exist for server-side apply)
    let current_result: rusternetes_common::Result<CustomResource> = state.storage.get(&key).await;

    // Split request into parts to avoid borrow/move conflict
    let (parts, body) = req.into_parts();

    // Get Content-Type header to determine patch type
    // Check X-Original-Content-Type first (set by middleware when normalizing)
    let content_type = parts
        .headers
        .get("x-original-content-type")
        .or_else(|| parts.headers.get(axum::http::header::CONTENT_TYPE))
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json-patch+json");

    // Read the patch body
    let body_bytes = to_bytes(body, usize::MAX).await.map_err(|e| {
        rusternetes_common::Error::InvalidResource(format!("Failed to read patch body: {}", e))
    })?;

    // Parse body as JSON or YAML depending on content type
    let patch_value: serde_json::Value = if content_type.contains("yaml") {
        // YAML body (server-side apply uses application/apply-patch+yaml)
        // Check for duplicate keys in strict mode (K8s uses Go yaml.v2 which
        // reports "key already set in map")
        let is_strict = parts
            .uri
            .query()
            .and_then(|q| {
                url::form_urlencoded::parse(q.as_bytes())
                    .find(|(k, _)| k == "fieldValidation")
                    .map(|(_, v)| v.to_string())
            })
            .as_deref()
            == Some("Strict");
        if is_strict {
            if let Ok(yaml_str) = std::str::from_utf8(&body_bytes) {
                // Simple duplicate key detection: parse YAML lines looking for
                // repeated keys at the same indentation level
                let mut seen_keys: std::collections::HashMap<(usize, String), usize> =
                    std::collections::HashMap::new();
                for (line_num, line) in yaml_str.lines().enumerate() {
                    let trimmed = line.trim_start();
                    if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with('-') {
                        continue;
                    }
                    let indent = line.len() - trimmed.len();
                    if let Some(colon_pos) = trimmed.find(':') {
                        let key = trimmed[..colon_pos].trim().trim_matches('"');
                        if !key.is_empty() && !key.contains(' ') {
                            let map_key = (indent, key.to_string());
                            if let Some(_prev_line) = seen_keys.get(&map_key) {
                                return Err(rusternetes_common::Error::InvalidResource(format!(
                                    "line {}: key {:?} already set in map",
                                    line_num + 1,
                                    key
                                )));
                            }
                            // Clear keys at deeper indentation when we encounter a new key
                            seen_keys.retain(|(ind, _), _| *ind <= indent);
                            seen_keys.insert(map_key, line_num + 1);
                        }
                    }
                }
            }
        }
        serde_yaml::from_slice(&body_bytes).map_err(|e| {
            rusternetes_common::Error::InvalidResource(format!("Invalid patch YAML: {}", e))
        })?
    } else {
        serde_json::from_slice(&body_bytes).map_err(|e| {
            rusternetes_common::Error::InvalidResource(format!("Invalid patch JSON: {}", e))
        })?
    };

    // For server-side apply (application/apply-patch+yaml), create if not found
    let is_apply = content_type.contains("apply-patch");

    let patched_json = if let Ok(current) = &current_result {
        // Resource exists — convert to request version first, then apply patch
        let current_in_version = crate::conversion::convert_custom_resources_with_storage(
            &crd,
            vec![current.clone()],
            &version,
            &state.storage,
        )
        .await?
        .remove(0);
        let current_json = serde_json::to_value(&current_in_version).map_err(|e| {
            rusternetes_common::Error::Internal(format!(
                "Failed to serialize current resource: {}",
                e
            ))
        })?;
        let patch_type = crate::patch::PatchType::from_content_type(content_type).map_err(|e| {
            rusternetes_common::Error::InvalidResource(format!(
                "Unsupported patch content type: {}",
                e
            ))
        })?;
        crate::patch::apply_patch(&current_json, &patch_value, patch_type).map_err(|e| {
            rusternetes_common::Error::InvalidResource(format!("Failed to apply patch: {}", e))
        })?
    } else if is_apply {
        // Resource doesn't exist + server-side apply = create from patch body
        patch_value.clone()
    } else {
        // Resource doesn't exist + regular patch = error
        return Err(current_result.unwrap_err());
    };

    // Deserialize the patched JSON back to CustomResource
    let mut patched: CustomResource = serde_json::from_value(patched_json).map_err(|e| {
        rusternetes_common::Error::InvalidResource(format!(
            "Failed to deserialize patched resource: {}",
            e
        ))
    })?;

    // Strict field validation for patched CRDs: reject unknown top-level fields
    // when the CRD does NOT have preserveUnknownFields.
    // K8s prunes unknown fields and returns them as errors with fieldValidation=Strict.
    let is_strict = parts
        .uri
        .query()
        .and_then(|q| {
            url::form_urlencoded::parse(q.as_bytes())
                .find(|(k, _)| k == "fieldValidation")
                .map(|(_, v)| v.to_string())
        })
        .as_deref()
        == Some("Strict");
    if is_strict && !patched.extra.is_empty() {
        let crd_preserves = crd.spec.preserve_unknown_fields == Some(true);
        if !crd_preserves {
            let unknown: Vec<&String> = patched.extra.keys().collect();
            return Err(rusternetes_common::Error::InvalidResource(format!(
                ".{}: field not declared in schema",
                unknown[0]
            )));
        }
    }
    // Also validate embedded metadata fields in the patched result
    if is_strict {
        let patched_value = serde_json::to_value(&patched).unwrap_or_default();
        const KNOWN_META: &[&str] = &[
            "name",
            "generateName",
            "namespace",
            "selfLink",
            "uid",
            "resourceVersion",
            "generation",
            "creationTimestamp",
            "deletionTimestamp",
            "deletionGracePeriodSeconds",
            "labels",
            "annotations",
            "ownerReferences",
            "finalizers",
            "managedFields",
            "clusterName",
        ];
        fn check_embedded_meta(
            value: &serde_json::Value,
            path: &str,
            known: &[&str],
        ) -> Option<String> {
            if let Some(obj) = value.as_object() {
                if let Some(meta) = obj.get("metadata").and_then(|m| m.as_object()) {
                    let mp = if path.is_empty() {
                        ".metadata".to_string()
                    } else {
                        format!("{}.metadata", path)
                    };
                    for key in meta.keys() {
                        if !known.contains(&key.as_str()) {
                            return Some(format!("{}.{}: field not declared in schema", mp, key));
                        }
                    }
                }
                for (key, val) in obj {
                    if key == "metadata" {
                        continue;
                    }
                    let cp = if path.is_empty() {
                        format!(".{}", key)
                    } else {
                        format!("{}.{}", path, key)
                    };
                    if let Some(err) = check_embedded_meta(val, &cp, known) {
                        return Some(err);
                    }
                }
            } else if let Some(arr) = value.as_array() {
                for item in arr {
                    if let Some(err) = check_embedded_meta(item, path, known) {
                        return Some(err);
                    }
                }
            }
            None
        }
        if let Some(err_msg) = check_embedded_meta(&patched_value, "", KNOWN_META) {
            return Err(rusternetes_common::Error::InvalidResource(err_msg));
        }
    }

    // Strict schema validation for nested unknown fields in patched resource
    if is_strict {
        let crd_preserves = crd.spec.preserve_unknown_fields == Some(true);
        let schema_preserves = crd
            .spec
            .versions
            .iter()
            .find(|v| v.name == version)
            .and_then(|v| v.schema.as_ref())
            .map(|s| s.open_apiv3_schema.x_kubernetes_preserve_unknown_fields == Some(true))
            .unwrap_or(false);
        if !crd_preserves && !schema_preserves {
            if let Some(crd_version) = crd.spec.versions.iter().find(|v| v.name == version) {
                if let Some(ref validation) = crd_version.schema {
                    if let Some(ref properties) = validation.open_apiv3_schema.properties {
                        if let Some(spec_schema) = properties.get("spec") {
                            if let Some(ref spec) = patched.spec {
                                SchemaValidator::validate_strict(spec_schema, spec, "spec")?;
                            }
                        }
                    }
                }
            }
        }
    }

    // Validate the patched resource against CRD schema
    validate_custom_resource(&crd, &version, &patched)?;

    // Ensure name matches
    patched.metadata.name = name.clone();
    patched.api_version = format!("{}/{}", group, version);
    patched.kind = crd.spec.names.kind.clone();
    let old = match current_result.as_ref() {
        Ok(current) => Some(
            crate::conversion::convert_custom_resources_with_storage(
                &crd,
                vec![current.clone()],
                &version,
                &state.storage,
            )
            .await?
            .remove(0),
        ),
        Err(_) => None,
    };
    check_policies(
        &state,
        &attrs.user,
        if old.is_some() {
            Operation::Update
        } else {
            Operation::Create
        },
        (&crd, &version, &plural),
        namespace.as_deref(),
        Some(&patched),
        old.as_ref(),
    )
    .await?;

    prune_custom_resource(&crd, &version, &mut patched);

    let storage_version = crd
        .spec
        .versions
        .iter()
        .find(|v| v.storage)
        .map(|v| v.name.as_str())
        .unwrap_or(version.as_str());

    let mut stored_patched = crate::conversion::convert_custom_resources_with_storage(
        &crd,
        vec![patched],
        storage_version,
        &state.storage,
    )
    .await?
    .remove(0);

    if storage_version != version {
        apply_schema_defaults(&crd, storage_version, &mut stored_patched);
        prune_custom_resource(&crd, storage_version, &mut stored_patched);
    }

    // Update or create the resource in storage
    let updated = if current_result.is_ok() {
        state.storage.update(&key, &stored_patched).await?
    } else {
        // Server-side apply creates new resource
        stored_patched.metadata.ensure_uid();
        stored_patched.metadata.ensure_creation_timestamp();
        state.storage.create(&key, &stored_patched).await?
    };

    let mut response_cr = crate::conversion::convert_custom_resources_with_storage(
        &crd,
        vec![updated],
        &version,
        &state.storage,
    )
    .await?
    .remove(0);
    apply_schema_defaults(&crd, &version, &mut response_cr);

    Ok(Json(response_cr))
}

/// Patch the status subresource of a custom resource
pub async fn patch_custom_resource_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace, name)): Path<(
        String,
        String,
        String,
        Option<String>,
        String,
    )>,
    req: axum::extract::Request,
) -> Result<Json<CustomResource>> {
    use axum::body::to_bytes;

    info!(
        "Patching custom resource status {}/{}/{}: {}",
        group, version, plural, name
    );

    // Find the CRD for this resource type
    let crd_name = format!("{}.{}", plural, group);
    let crd = get_crd_for_resource(&state, &crd_name).await?;

    // Check if status subresource is enabled
    let version_spec = crd
        .spec
        .versions
        .iter()
        .find(|v| v.name == version)
        .ok_or_else(|| {
            rusternetes_common::Error::InvalidResource(format!(
                "Version {} not found in CRD",
                version
            ))
        })?;

    if version_spec.subresources.is_none()
        || version_spec.subresources.as_ref().unwrap().status.is_none()
    {
        return Err(rusternetes_common::Error::InvalidResource(
            "Status subresource not enabled for this CRD".to_string(),
        ));
    }

    // Check authorization
    let attrs = if let Some(ref ns) = namespace {
        RequestAttributes::new(auth_ctx.user.clone(), "patch", &plural)
            .with_api_group(&group)
            .with_namespace(ns)
            .with_name(&name)
            .with_subresource("status")
    } else {
        RequestAttributes::new(auth_ctx.user, "patch", &plural)
            .with_api_group(&group)
            .with_name(&name)
            .with_subresource("status")
    };

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    // Get the current resource
    let resource_type = format!("{}_{}", group.replace('.', "_"), plural);
    let key = if let Some(ref ns) = namespace {
        build_key(&resource_type, Some(ns), &name)
    } else {
        build_key(&resource_type, None, &name)
    };

    let mut current: CustomResource = state.storage.get(&key).await?;

    // Split request into parts to avoid borrow/move conflict
    let (parts, body) = req.into_parts();

    // Get Content-Type header to determine patch type
    // Check X-Original-Content-Type first (set by middleware when normalizing)
    let content_type = parts
        .headers
        .get("x-original-content-type")
        .or_else(|| parts.headers.get(axum::http::header::CONTENT_TYPE))
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json-patch+json");

    // Read the patch body
    let body_bytes = to_bytes(body, usize::MAX).await.map_err(|e| {
        rusternetes_common::Error::InvalidResource(format!("Failed to read patch body: {}", e))
    })?;
    let patch_value: serde_json::Value = serde_json::from_slice(&body_bytes).map_err(|e| {
        rusternetes_common::Error::InvalidResource(format!("Invalid patch JSON: {}", e))
    })?;

    let patch_type = crate::patch::PatchType::from_content_type(content_type).map_err(|e| {
        rusternetes_common::Error::InvalidResource(format!("Unsupported patch content type: {}", e))
    })?;

    let patched_status = status_after_patch(&current, &patch_value, patch_type)?;

    // Update only the status field
    let old = current.clone();
    current.status = patched_status;
    check_policies(
        &state,
        &attrs.user,
        Operation::Update,
        (&crd, &version, &format!("{plural}/status")),
        namespace.as_deref(),
        Some(&current),
        Some(&old),
    )
    .await?;

    // Save the updated resource
    let updated = state.storage.update(&key, &current).await?;

    Ok(Json(updated))
}

/// Apply a patch addressed to the whole resource and return the resulting
/// status. Changes to any other field are discarded.
fn status_after_patch(
    current: &CustomResource,
    patch: &serde_json::Value,
    patch_type: crate::patch::PatchType,
) -> Result<Option<serde_json::Value>> {
    let document = serde_json::to_value(current).map_err(|e| {
        rusternetes_common::Error::Internal(format!("Failed to serialize resource: {}", e))
    })?;
    let patched = crate::patch::apply_patch(&document, patch, patch_type).map_err(|e| {
        rusternetes_common::Error::InvalidResource(format!("Failed to apply status patch: {}", e))
    })?;
    Ok(patched.get("status").cloned())
}

/// The status carried by a whole resource sent to the status subresource.
fn status_from_object(object: &serde_json::Value) -> Option<serde_json::Value> {
    object.get("status").cloned()
}

/// Delete a custom resource instance
pub async fn delete_custom_resource(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace, name)): Path<(
        String,
        String,
        String,
        Option<String>,
        String,
    )>,
    axum::extract::Query(params): axum::extract::Query<HashMap<String, String>>,
) -> Result<Json<CustomResource>> {
    info!(
        "Deleting custom resource {}/{}/{}: {}",
        group, version, plural, name
    );

    // Find the CRD for this resource type
    let crd_name = format!("{}.{}", plural, group);
    let crd = get_crd_for_resource(&state, &crd_name).await?;

    // Check authorization
    let user_for_webhook = auth_ctx.user.clone();
    let attrs = if let Some(ref ns) = namespace {
        RequestAttributes::new(auth_ctx.user.clone(), "delete", &plural)
            .with_api_group(&group)
            .with_namespace(ns)
            .with_name(&name)
    } else {
        RequestAttributes::new(auth_ctx.user, "delete", &plural)
            .with_api_group(&group)
            .with_name(&name)
    };

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    // Build storage key
    let resource_type = format!("{}_{}", group.replace('.', "_"), plural);
    let key = if let Some(ref ns) = namespace {
        build_key(&resource_type, Some(ns), &name)
    } else {
        build_key(&resource_type, None, &name)
    };

    // Get the resource to check if it exists
    let cr: CustomResource = state.storage.get(&key).await?;

    // Run validating webhooks for DELETE operations.
    // K8s runs validating admission (including webhooks) before deletion.
    // Mutating webhooks are NOT called on DELETE in K8s — only validating.
    {
        let kind = crd.spec.names.kind.clone();
        let gvk = rusternetes_common::admission::GroupVersionKind {
            group: group.clone(),
            version: version.clone(),
            kind: kind.clone(),
        };
        let gvr = rusternetes_common::admission::GroupVersionResource {
            group: group.clone(),
            version: version.clone(),
            resource: plural.clone(),
        };
        let user_info = rusternetes_common::admission::UserInfo {
            username: user_for_webhook.username.clone(),
            uid: user_for_webhook.uid.clone(),
            groups: user_for_webhook.groups.clone(),
        };
        let cr_value = serde_json::to_value(&cr).ok();
        // K8s DELETE AdmissionReview: object is nil, oldObject has the resource being deleted.
        // The webhook inspects oldObject to decide whether to allow deletion.
        let is_dry_run = crate::handlers::dryrun::is_dry_run(&params);
        if let rusternetes_common::admission::AdmissionResponse::Deny(reason) = state
            .webhook_manager
            .run_validating_webhooks_with_dryrun(
                &rusternetes_common::admission::Operation::Delete,
                &gvk,
                &gvr,
                namespace.as_deref(),
                &name,
                None,
                cr_value,
                &user_info,
                is_dry_run,
            )
            .await?
        {
            return Err(rusternetes_common::Error::Forbidden(format!(
                "admission webhook denied the request: {}",
                reason
            )));
        }
    }

    check_policies(
        &state,
        &attrs.user,
        Operation::Delete,
        (&crd, &version, &plural),
        namespace.as_deref(),
        None,
        Some(&cr),
    )
    .await?;

    // Check for dry-run
    if crate::handlers::dryrun::is_dry_run(&params) {
        info!(
            "Dry-run: CustomResource {}/{}/{} validated successfully (not deleted)",
            group, plural, name
        );
        return Ok(Json(cr));
    }

    let has_finalizers =
        crate::handlers::finalizers::handle_delete_with_finalizers(&*state.storage, &key, &cr)
            .await?;

    if has_finalizers {
        // Resource has finalizers, re-read to get updated version with deletionTimestamp
        let updated: CustomResource = state.storage.get(&key).await?;
        Ok(Json(updated))
    } else {
        Ok(Json(cr))
    }
}

/// The ValidatingAdmissionPolicies for a write of a custom resource by `user`.
async fn check_policies(
    state: &ApiServerState,
    user: &rusternetes_common::auth::UserInfo,
    operation: Operation,
    (crd, version, resource): (&CustomResourceDefinition, &str, &str),
    namespace: Option<&str>,
    object: Option<&CustomResource>,
    old_object: Option<&CustomResource>,
) -> Result<()> {
    let kind = rusternetes_common::admission::GroupVersionKind {
        group: crd.spec.group.clone(),
        version: version.to_string(),
        kind: crd.spec.names.kind.clone(),
    };
    let object = object.and_then(|o| serde_json::to_value(o).ok());
    let old_object = old_object.and_then(|o| serde_json::to_value(o).ok());
    state
        .webhook_manager
        .run_validating_admission_policies_ext(
            &operation,
            &kind,
            object.as_ref(),
            old_object.as_ref(),
            Some(resource),
            namespace,
            &user.into(),
        )
        .await
}

/// Helper to get CRD from storage
async fn get_crd_for_resource(
    state: &ApiServerState,
    crd_name: &str,
) -> Result<CustomResourceDefinition> {
    let key = build_key("customresourcedefinitions", None, crd_name);
    state.storage.get(&key).await
}

/// Apply schema defaults from the CRD to a custom resource's spec.
/// Walks the CRD's JSONSchemaProps and for each property with a `default`
/// value, sets it on the CR if the field is missing.
fn apply_schema_defaults(crd: &CustomResourceDefinition, version: &str, cr: &mut CustomResource) {
    // Find the version in the CRD
    let crd_version = match crd.spec.versions.iter().find(|v| v.name == version) {
        Some(v) => v,
        None => return,
    };

    // Apply defaults from schema if present
    if let Some(ref validation) = crd_version.schema {
        // The CRD schema's top-level properties typically include "spec", "status", etc.
        // We need to find the "spec" property schema and apply defaults to cr.spec.
        if let Some(ref properties) = validation.open_apiv3_schema.properties {
            if let Some(spec_schema) = properties.get("spec") {
                let spec = cr.spec.get_or_insert_with(|| serde_json::json!({}));
                SchemaValidator::apply_defaults(spec_schema, spec);
            }
        }
        // Also apply defaults at the top level for the whole object
        // (handles cases where the schema defines defaults for top-level fields like "a")
        let mut cr_value = serde_json::to_value(&*cr).unwrap_or_default();
        SchemaValidator::apply_defaults(&validation.open_apiv3_schema, &mut cr_value);
        // Update spec from applied defaults
        if let Some(spec_val) = cr_value.get("spec") {
            cr.spec = Some(spec_val.clone());
        }
        // Update extra fields from applied defaults (top-level fields beyond
        // apiVersion/kind/metadata/spec/status)
        if let Some(obj) = cr_value.as_object() {
            for (k, v) in obj {
                if k != "apiVersion"
                    && k != "kind"
                    && k != "metadata"
                    && k != "spec"
                    && k != "status"
                {
                    cr.extra.insert(k.clone(), v.clone());
                }
            }
        }
    }
}

/// Test-only re-export of `prune_custom_resource` so admission webhook tests
/// can verify the pruning path applied after mutating webhooks.
#[cfg(test)]
pub(crate) fn test_prune_custom_resource(
    crd: &CustomResourceDefinition,
    version: &str,
    cr: &mut CustomResource,
) {
    prune_custom_resource(crd, version, cr)
}

/// Prune unknown fields from a CR based on the CRD schema.
/// K8s removes fields not in the schema unless x-kubernetes-preserve-unknown-fields is set.
/// This runs AFTER webhook mutation so webhook-added fields not in the schema are removed.
/// K8s ref: staging/src/k8s.io/apiextensions-apiserver/pkg/apiserver/schema/pruning
fn prune_custom_resource(crd: &CustomResourceDefinition, version: &str, cr: &mut CustomResource) {
    let crd_version = match crd.spec.versions.iter().find(|v| v.name == version) {
        Some(v) => v,
        None => return,
    };

    // Check if the CRD preserves unknown fields globally
    if crd.spec.preserve_unknown_fields == Some(true) {
        return;
    }

    let schema = match &crd_version.schema {
        Some(s) => &s.open_apiv3_schema,
        None => return,
    };

    // Check if root schema preserves unknown fields
    if schema.x_kubernetes_preserve_unknown_fields == Some(true) {
        return;
    }

    // Get the schema properties for the "data" field (or whatever top-level fields exist)
    // K8s prunes against spec/status/metadata + any additional properties
    let schema_properties: std::collections::HashSet<String> = schema
        .properties
        .as_ref()
        .map(|props| props.keys().cloned().collect())
        .unwrap_or_default();

    // Prune extra fields on the CR that aren't in the schema
    // K8s preserves: apiVersion, kind, metadata (always)
    // Everything else is checked against schema properties
    let known_top_level: std::collections::HashSet<&str> =
        ["apiVersion", "kind", "metadata"].iter().copied().collect();

    let cr_keys: Vec<String> = cr.extra.keys().cloned().collect();
    for key in cr_keys {
        if !known_top_level.contains(key.as_str()) && !schema_properties.contains(&key) {
            tracing::debug!("Pruning unknown field '{}' from CR", key);
            cr.extra.remove(&key);
        }
    }

    // Also prune within known fields like "data", "spec", "status"
    // by checking their nested schema properties.
    if let Some(schema_props) = &schema.properties {
        for (field_name, field_schema) in schema_props {
            // Check if this field preserves unknown fields
            if field_schema.x_kubernetes_preserve_unknown_fields == Some(true) {
                continue;
            }
            // The CustomResource type lifts "spec" and "status" out of the flat
            // map and stores them on their own fields. Walk those as well so
            // webhook-injected unknown fields under spec/status get pruned.
            if field_name == "spec" {
                if let Some(spec_val) = cr.spec.as_mut() {
                    prune_value_against_schema(spec_val, field_schema, "spec");
                }
                continue;
            }
            if field_name == "status" {
                if let Some(status_val) = cr.status.as_mut() {
                    prune_value_against_schema(status_val, field_schema, "status");
                }
                continue;
            }
            if let Some(field_props) = &field_schema.properties {
                let allowed_keys: std::collections::HashSet<String> =
                    field_props.keys().cloned().collect();

                // Prune from cr.extra if this field is there
                if let Some(field_val) = cr.extra.get_mut(field_name) {
                    if let Some(obj) = field_val.as_object_mut() {
                        let obj_keys: Vec<String> = obj.keys().cloned().collect();
                        for k in obj_keys {
                            if !allowed_keys.contains(&k) {
                                tracing::debug!(
                                    "Pruning unknown field '{}.{}' from CR",
                                    field_name,
                                    k
                                );
                                obj.remove(&k);
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Recursively prune unknown fields from a JSON value against a JSONSchema.
/// Fields not declared as a property are removed unless the schema (or the
/// enclosing object) carries x-kubernetes-preserve-unknown-fields.
///
/// K8s ref: staging/src/k8s.io/apiextensions-apiserver/pkg/apiserver/schema/pruning/prune.go
fn prune_value_against_schema(
    value: &mut serde_json::Value,
    schema: &rusternetes_common::resources::JSONSchemaProps,
    path: &str,
) {
    if schema.x_kubernetes_preserve_unknown_fields == Some(true) {
        return;
    }
    match value {
        serde_json::Value::Object(obj) => {
            let Some(props) = schema.properties.as_ref() else {
                return;
            };
            obj.retain(|k, _| {
                let keep = props.contains_key(k);
                if !keep {
                    tracing::debug!("Pruning unknown field '{}.{}'", path, k);
                }
                keep
            });
            for (k, child_schema) in props {
                if let Some(child_val) = obj.get_mut(k) {
                    prune_value_against_schema(child_val, child_schema, &format!("{}.{}", path, k));
                }
            }
        }
        serde_json::Value::Array(arr) => {
            use rusternetes_common::resources::JSONSchemaPropsOrArray;
            if let Some(JSONSchemaPropsOrArray::Schema(item_schema)) = schema.items.as_deref() {
                for (i, item) in arr.iter_mut().enumerate() {
                    prune_value_against_schema(item, item_schema, &format!("{}[{}]", path, i));
                }
            }
        }
        _ => {}
    }
}

/// Validate a custom resource against its CRD schema
fn validate_custom_resource(
    crd: &CustomResourceDefinition,
    version: &str,
    cr: &CustomResource,
) -> Result<()> {
    // Find the version in the CRD
    let crd_version = crd
        .spec
        .versions
        .iter()
        .find(|v| v.name == version)
        .ok_or_else(|| {
            rusternetes_common::Error::InvalidResource(format!(
                "Version {} not found in CRD",
                version
            ))
        })?;

    // Check if version is served
    if !crd_version.served {
        warn!("Version {} is not served", version);
        return Err(rusternetes_common::Error::InvalidResource(format!(
            "Version {} is not served",
            version
        )));
    }

    // Validate against schema if present.
    // K8s skips structural pruning/validation when CRD has preserveUnknownFields: true
    // (line 1432 in customresource_handler.go). Only metadata coercion runs.
    // Also skip if the schema root has x-kubernetes-preserve-unknown-fields: true.
    let crd_preserves = crd.spec.preserve_unknown_fields == Some(true);
    if let Some(ref validation) = crd_version.schema {
        let schema_preserves = validation
            .open_apiv3_schema
            .x_kubernetes_preserve_unknown_fields
            == Some(true);

        if !crd_preserves && !schema_preserves {
            // Validate ALL top-level properties against the schema, not just spec.
            // K8s validates the entire CR object. Some CRDs define enum fields
            // at the top level (e.g., cronies), not under spec.
            if let Some(ref properties) = validation.open_apiv3_schema.properties {
                // Validate spec if present
                if let Some(ref spec) = cr.spec {
                    if let Some(spec_schema) = properties.get("spec") {
                        SchemaValidator::validate_no_unknown_check(spec_schema, spec, "spec")?;
                    }
                }
                // Validate status if present
                if let Some(ref status) = cr.status {
                    if let Some(status_schema) = properties.get("status") {
                        SchemaValidator::validate_no_unknown_check(
                            status_schema,
                            status,
                            "status",
                        )?;
                    }
                }
                // Validate extra top-level fields (e.g., cronies, hostPort)
                for (key, value) in &cr.extra {
                    if key == "metadata" || key == "apiVersion" || key == "kind" {
                        continue;
                    }
                    if let Some(field_schema) = properties.get(key) {
                        SchemaValidator::validate_no_unknown_check(field_schema, value, key)?;
                    }
                }
            }
        }
        // When preserveUnknownFields is true, skip structural validation.
        // K8s only runs metadata coercion (CoerceWithOptions) in this case.
    }

    Ok(())
}

/// Get the status subresource of a custom resource
pub async fn get_custom_resource_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace, name)): Path<(
        String,
        String,
        String,
        Option<String>,
        String,
    )>,
) -> Result<Json<serde_json::Value>> {
    info!(
        "Getting custom resource status {}/{}/{}: {}",
        group, version, plural, name
    );

    // Get the full resource first
    let cr: CustomResource = get_custom_resource(
        State(state.clone()),
        Extension(auth_ctx),
        Path((group, version, plural, namespace, name)),
    )
    .await?
    .0;

    // Extract and return just the status field
    let status = cr.status.unwrap_or(serde_json::Value::Null);
    Ok(Json(status))
}

/// Update the status subresource of a custom resource
pub async fn update_custom_resource_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace, name)): Path<(
        String,
        String,
        String,
        Option<String>,
        String,
    )>,
    Json(object): Json<serde_json::Value>,
) -> Result<Json<CustomResource>> {
    info!(
        "Updating custom resource status {}/{}/{}: {}",
        group, version, plural, name
    );

    // Find the CRD for this resource type
    let crd_name = format!("{}.{}", plural, group);
    let crd = get_crd_for_resource(&state, &crd_name).await?;

    // Check if status subresource is enabled
    let version_spec = crd
        .spec
        .versions
        .iter()
        .find(|v| v.name == version)
        .ok_or_else(|| {
            rusternetes_common::Error::InvalidResource(format!(
                "Version {} not found in CRD",
                version
            ))
        })?;

    if version_spec.subresources.is_none()
        || version_spec.subresources.as_ref().unwrap().status.is_none()
    {
        return Err(rusternetes_common::Error::InvalidResource(
            "Status subresource not enabled for this CRD".to_string(),
        ));
    }

    // Check authorization
    let attrs = if let Some(ref ns) = namespace {
        RequestAttributes::new(auth_ctx.user.clone(), "update", &plural)
            .with_api_group(&group)
            .with_namespace(ns)
            .with_name(&name)
            .with_subresource("status")
    } else {
        RequestAttributes::new(auth_ctx.user, "update", &plural)
            .with_api_group(&group)
            .with_name(&name)
            .with_subresource("status")
    };

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    // Get the existing resource
    let resource_type = format!("{}_{}", group.replace('.', "_"), plural);
    let key = if let Some(ref ns) = namespace {
        build_key(&resource_type, Some(ns), &name)
    } else {
        build_key(&resource_type, None, &name)
    };

    let mut cr: CustomResource = state.storage.get(&key).await?;

    // Update only the status field (optimistic concurrency control)
    let old = cr.clone();
    cr.status = status_from_object(&object);
    check_policies(
        &state,
        &attrs.user,
        Operation::Update,
        (&crd, &version, &format!("{plural}/status")),
        namespace.as_deref(),
        Some(&cr),
        Some(&old),
    )
    .await?;

    // Save the updated resource
    let updated = state.storage.update(&key, &cr).await?;

    Ok(Json(updated))
}

/// Get the scale subresource of a custom resource
pub async fn get_custom_resource_scale(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace, name)): Path<(
        String,
        String,
        String,
        Option<String>,
        String,
    )>,
) -> Result<Json<Scale>> {
    info!(
        "Getting custom resource scale {}/{}/{}: {}",
        group, version, plural, name
    );

    // Find the CRD for this resource type
    let crd_name = format!("{}.{}", plural, group);
    let crd = get_crd_for_resource(&state, &crd_name).await?;

    // Check if scale subresource is enabled and get the configuration
    let version_spec = crd
        .spec
        .versions
        .iter()
        .find(|v| v.name == version)
        .ok_or_else(|| {
            rusternetes_common::Error::InvalidResource(format!(
                "Version {} not found in CRD",
                version
            ))
        })?;

    let scale_config = version_spec
        .subresources
        .as_ref()
        .and_then(|s| s.scale.as_ref())
        .ok_or_else(|| {
            rusternetes_common::Error::InvalidResource(
                "Scale subresource not enabled for this CRD".to_string(),
            )
        })?;

    // Check authorization
    let attrs = if let Some(ref ns) = namespace {
        RequestAttributes::new(auth_ctx.user.clone(), "get", &plural)
            .with_api_group(&group)
            .with_namespace(ns)
            .with_name(&name)
            .with_subresource("scale")
    } else {
        RequestAttributes::new(auth_ctx.user, "get", &plural)
            .with_api_group(&group)
            .with_name(&name)
            .with_subresource("scale")
    };

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    // Get the existing resource
    let resource_type = format!("{}_{}", group.replace('.', "_"), plural);
    let key = if let Some(ref ns) = namespace {
        build_key(&resource_type, Some(ns), &name)
    } else {
        build_key(&resource_type, None, &name)
    };

    let cr: CustomResource = state.storage.get(&key).await?;

    // Extract scale information using JSONPath
    let spec_replicas = extract_scale_path(&cr, &scale_config.spec_replicas_path)
        .and_then(|v| v.as_i64())
        .and_then(|v| i32::try_from(v).ok())
        .ok_or_else(|| {
            rusternetes_common::Error::InvalidResource(format!(
                "Missing or invalid replicas at {}",
                scale_config.spec_replicas_path
            ))
        })?;

    let status_replicas = extract_scale_path(&cr, &scale_config.status_replicas_path)
        .and_then(|v| v.as_i64())
        .and_then(|v| i32::try_from(v).ok())
        .unwrap_or(0);

    let label_selector = scale_config
        .label_selector_path
        .as_deref()
        .and_then(|path| extract_scale_path(&cr, path))
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned);

    let scale = Scale {
        api_version: "autoscaling/v1".to_string(),
        kind: "Scale".to_string(),
        metadata: cr.metadata.clone(),
        spec: ScaleSpec {
            replicas: spec_replicas,
        },
        status: Some(ScaleStatus {
            replicas: status_replicas,
            selector: label_selector,
        }),
    };

    Ok(Json(scale))
}

/// Update the scale subresource of a custom resource
pub async fn update_custom_resource_scale(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace, name)): Path<(
        String,
        String,
        String,
        Option<String>,
        String,
    )>,
    Json(scale): Json<Scale>,
) -> Result<Json<Scale>> {
    info!(
        "Updating custom resource scale {}/{}/{}: {}",
        group, version, plural, name
    );

    // Find the CRD for this resource type
    let crd_name = format!("{}.{}", plural, group);
    let crd = get_crd_for_resource(&state, &crd_name).await?;

    // Check if scale subresource is enabled and get the configuration
    let version_spec = crd
        .spec
        .versions
        .iter()
        .find(|v| v.name == version)
        .ok_or_else(|| {
            rusternetes_common::Error::InvalidResource(format!(
                "Version {} not found in CRD",
                version
            ))
        })?;

    let scale_config = version_spec
        .subresources
        .as_ref()
        .and_then(|s| s.scale.as_ref())
        .ok_or_else(|| {
            rusternetes_common::Error::InvalidResource(
                "Scale subresource not enabled for this CRD".to_string(),
            )
        })?;

    // Check authorization
    let attrs = if let Some(ref ns) = namespace {
        RequestAttributes::new(auth_ctx.user.clone(), "update", &plural)
            .with_api_group(&group)
            .with_namespace(ns)
            .with_name(&name)
            .with_subresource("scale")
    } else {
        RequestAttributes::new(auth_ctx.user.clone(), "update", &plural)
            .with_api_group(&group)
            .with_name(&name)
            .with_subresource("scale")
    };

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    // Get the existing resource
    let resource_type = format!("{}_{}", group.replace('.', "_"), plural);
    let key = if let Some(ref ns) = namespace {
        build_key(&resource_type, Some(ns), &name)
    } else {
        build_key(&resource_type, None, &name)
    };

    let mut cr: CustomResource = state.storage.get(&key).await?;

    // Update the replica count in the spec using JSONPath
    let path = scale_config
        .spec_replicas_path
        .strip_prefix(".spec.")
        .ok_or_else(|| {
            rusternetes_common::Error::InvalidResource(
                "Scale replicas path must start with .spec.".into(),
            )
        })?;
    let spec = cr.spec.get_or_insert_with(|| serde_json::json!({}));
    set_json_path(spec, path, scale.spec.replicas)?;

    // Save the updated resource
    let _updated = state.storage.update(&key, &cr).await?;

    // Return the updated scale representation
    get_custom_resource_scale(
        State(state),
        Extension(auth_ctx),
        Path((group, version, plural, namespace, name)),
    )
    .await
}

/// Scale paths are rooted at the resource, not at the spec or status object.
fn extract_scale_path<'a>(cr: &'a CustomResource, path: &str) -> Option<&'a serde_json::Value> {
    let (root, path) = path.strip_prefix('.')?.split_once('.')?;
    let mut current = match root {
        "spec" => cr.spec.as_ref()?,
        "status" => cr.status.as_ref()?,
        _ => return None,
    };

    for part in path.split('.') {
        current = current.get(part)?;
    }

    Some(current)
}

/// Helper to set a value in a JSON object using a simple JSONPath
fn set_json_path(json: &mut serde_json::Value, path: &str, value: i32) -> Result<()> {
    if path.split('.').any(str::is_empty) {
        return Err(rusternetes_common::Error::InvalidResource(format!(
            "Invalid scale path .spec.{path}"
        )));
    }

    let mut parts = path.split('.').peekable();
    let mut current = json;
    while let Some(part) = parts.next() {
        let object = current.as_object_mut().ok_or_else(|| {
            rusternetes_common::Error::InvalidResource(format!(
                "Cannot traverse a non-object at scale path .spec.{path}"
            ))
        })?;

        if parts.peek().is_none() {
            object.insert(part.to_owned(), serde_json::Value::Number(value.into()));
            break;
        }

        current = object
            .entry(part.to_owned())
            .or_insert_with(|| serde_json::json!({}));
    }

    Ok(())
}

/// Scale represents the scale subresource of a custom resource
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Scale {
    pub api_version: String,
    pub kind: String,
    pub metadata: rusternetes_common::types::ObjectMeta,
    pub spec: ScaleSpec,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<ScaleStatus>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScaleSpec {
    pub replicas: i32,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScaleStatus {
    pub replicas: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub selector: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusternetes_common::resources::{
        CustomResourceDefinitionNames, CustomResourceDefinitionSpec,
        CustomResourceDefinitionVersion, ResourceScope,
    };
    use rusternetes_common::types::ObjectMeta;
    use serde_json::json;

    fn create_test_crd() -> CustomResourceDefinition {
        CustomResourceDefinition {
            api_version: "apiextensions.k8s.io/v1".to_string(),
            kind: "CustomResourceDefinition".to_string(),
            metadata: ObjectMeta::new("crontabs.stable.example.com"),
            spec: CustomResourceDefinitionSpec {
                group: "stable.example.com".to_string(),
                names: CustomResourceDefinitionNames {
                    plural: "crontabs".to_string(),
                    singular: Some("crontab".to_string()),
                    kind: "CronTab".to_string(),
                    short_names: Some(vec!["ct".to_string()]),
                    categories: None,
                    list_kind: Some("CronTabList".to_string()),
                },
                scope: ResourceScope::Namespaced,
                versions: vec![CustomResourceDefinitionVersion {
                    name: "v1".to_string(),
                    served: true,
                    storage: true,
                    deprecated: None,
                    deprecation_warning: None,
                    schema: None,
                    subresources: None,
                    additional_printer_columns: None,
                }],
                conversion: None,
                preserve_unknown_fields: None,
            },
            status: None,
        }
    }

    fn create_test_custom_resource() -> CustomResource {
        CustomResource {
            api_version: "stable.example.com/v1".to_string(),
            kind: "CronTab".to_string(),
            metadata: {
                let mut meta = ObjectMeta::new("my-crontab");
                meta.namespace = Some("default".to_string());
                meta
            },
            spec: Some(json!({
                "cronSpec": "* * * * */5",
                "image": "my-cron-image"
            })),
            status: None,
            extra: Default::default(),
        }
    }

    #[test]
    fn test_validate_custom_resource_success() {
        let crd = create_test_crd();
        let cr = create_test_custom_resource();

        assert!(validate_custom_resource(&crd, "v1", &cr).is_ok());
    }

    #[test]
    fn test_validate_custom_resource_invalid_version() {
        let crd = create_test_crd();
        let cr = create_test_custom_resource();

        let result = validate_custom_resource(&crd, "v2", &cr);
        assert!(result.is_err());
    }

    #[test]
    fn test_validate_custom_resource_not_served() {
        let mut crd = create_test_crd();
        crd.spec.versions[0].served = false;
        let cr = create_test_custom_resource();

        let result = validate_custom_resource(&crd, "v1", &cr);
        assert!(result.is_err());
    }

    #[test]
    fn test_validate_custom_resource_includes_base_field_path() {
        use rusternetes_common::resources::crd::JSONSchemaProps;
        use rusternetes_common::resources::CustomResourceValidation;

        let required_obj = |field: &str| {
            let mut props = std::collections::HashMap::new();
            props.insert(
                field.to_string(),
                JSONSchemaProps {
                    type_: Some("string".to_string()),
                    ..Default::default()
                },
            );
            JSONSchemaProps {
                type_: Some("object".to_string()),
                required: Some(vec![field.to_string()]),
                properties: Some(props),
                ..Default::default()
            }
        };

        let mut top_properties = std::collections::HashMap::new();
        top_properties.insert("spec".to_string(), required_obj("cronSpec"));
        top_properties.insert("status".to_string(), required_obj("phase"));
        top_properties.insert("cronies".to_string(), required_obj("schedule"));

        let mut crd = create_test_crd();
        crd.spec.versions[0].schema = Some(CustomResourceValidation {
            open_apiv3_schema: JSONSchemaProps {
                type_: Some("object".to_string()),
                properties: Some(top_properties),
                ..Default::default()
            },
        });

        let mut spec_missing = create_test_custom_resource();
        spec_missing.spec = Some(json!({}));
        let err = validate_custom_resource(&crd, "v1", &spec_missing).unwrap_err();
        assert!(err.to_string().contains("spec.cronSpec: Required value"));

        let mut status_missing = create_test_custom_resource();
        status_missing.status = Some(json!({}));
        let err = validate_custom_resource(&crd, "v1", &status_missing).unwrap_err();
        assert!(err.to_string().contains("status.phase: Required value"));

        let mut extra_missing = create_test_custom_resource();
        extra_missing.extra.insert("cronies".to_string(), json!({}));
        let err = validate_custom_resource(&crd, "v1", &extra_missing).unwrap_err();
        assert!(err.to_string().contains("cronies.schedule: Required value"));
    }

    /// Helper: create a CRD with a schema that has default values
    fn create_crd_with_defaults() -> CustomResourceDefinition {
        use rusternetes_common::resources::crd::JSONSchemaProps;
        use rusternetes_common::resources::CustomResourceValidation;

        let mut spec_properties = std::collections::HashMap::new();
        spec_properties.insert(
            "cronSpec".to_string(),
            JSONSchemaProps {
                type_: Some("string".to_string()),
                ..Default::default()
            },
        );
        spec_properties.insert(
            "image".to_string(),
            JSONSchemaProps {
                type_: Some("string".to_string()),
                default: Some(json!("default-image:latest")),
                ..Default::default()
            },
        );
        spec_properties.insert(
            "replicas".to_string(),
            JSONSchemaProps {
                type_: Some("integer".to_string()),
                default: Some(json!(1)),
                ..Default::default()
            },
        );
        // Nested object with defaults
        let mut nested_props = std::collections::HashMap::new();
        nested_props.insert(
            "enabled".to_string(),
            JSONSchemaProps {
                type_: Some("boolean".to_string()),
                default: Some(json!(true)),
                ..Default::default()
            },
        );
        spec_properties.insert(
            "logging".to_string(),
            JSONSchemaProps {
                type_: Some("object".to_string()),
                properties: Some(nested_props),
                ..Default::default()
            },
        );

        let spec_schema = JSONSchemaProps {
            type_: Some("object".to_string()),
            properties: Some(spec_properties),
            ..Default::default()
        };

        let mut top_properties = std::collections::HashMap::new();
        top_properties.insert("spec".to_string(), spec_schema);

        let top_schema = JSONSchemaProps {
            type_: Some("object".to_string()),
            properties: Some(top_properties),
            ..Default::default()
        };

        let mut crd = create_test_crd();
        crd.spec.versions[0].schema = Some(CustomResourceValidation {
            open_apiv3_schema: top_schema,
        });
        crd
    }

    #[test]
    fn test_schema_defaults_applied_to_missing_fields() {
        let crd = create_crd_with_defaults();
        // CR with only cronSpec set — image and replicas should get defaults
        let mut cr = CustomResource {
            api_version: "stable.example.com/v1".to_string(),
            kind: "CronTab".to_string(),
            metadata: ObjectMeta::new("my-crontab"),
            spec: Some(json!({
                "cronSpec": "* * * * */5"
            })),
            status: None,
            extra: Default::default(),
        };

        apply_schema_defaults(&crd, "v1", &mut cr);

        let spec = cr.spec.unwrap();
        assert_eq!(spec["cronSpec"], json!("* * * * */5"));
        assert_eq!(
            spec["image"],
            json!("default-image:latest"),
            "Default for 'image' should be applied"
        );
        assert_eq!(
            spec["replicas"],
            json!(1),
            "Default for 'replicas' should be applied"
        );
    }

    #[test]
    fn test_schema_defaults_do_not_overwrite_existing() {
        let crd = create_crd_with_defaults();
        let mut cr = CustomResource {
            api_version: "stable.example.com/v1".to_string(),
            kind: "CronTab".to_string(),
            metadata: ObjectMeta::new("my-crontab"),
            spec: Some(json!({
                "cronSpec": "0 0 * * *",
                "image": "my-custom-image:v2",
                "replicas": 3
            })),
            status: None,
            extra: Default::default(),
        };

        apply_schema_defaults(&crd, "v1", &mut cr);

        let spec = cr.spec.unwrap();
        assert_eq!(
            spec["image"],
            json!("my-custom-image:v2"),
            "Existing value should not be overwritten"
        );
        assert_eq!(
            spec["replicas"],
            json!(3),
            "Existing value should not be overwritten"
        );
    }

    #[test]
    fn test_schema_defaults_nested_objects() {
        let crd = create_crd_with_defaults();
        // CR has a logging object but without 'enabled' — default should be applied
        let mut cr = CustomResource {
            api_version: "stable.example.com/v1".to_string(),
            kind: "CronTab".to_string(),
            metadata: ObjectMeta::new("my-crontab"),
            spec: Some(json!({
                "cronSpec": "* * * * */5",
                "logging": {}
            })),
            status: None,
            extra: Default::default(),
        };

        apply_schema_defaults(&crd, "v1", &mut cr);

        let spec = cr.spec.unwrap();
        assert_eq!(
            spec["logging"]["enabled"],
            json!(true),
            "Nested default for 'logging.enabled' should be applied"
        );
    }

    #[test]
    fn test_strict_field_validation_rejects_unknown_cr_fields() {
        // Simulate strict field validation on a CR body with an unknown top-level field
        let cr = CustomResource {
            api_version: "stable.example.com/v1".to_string(),
            kind: "CronTab".to_string(),
            metadata: ObjectMeta::new("my-crontab"),
            spec: Some(json!({"cronSpec": "* * * * */5"})),
            status: None,
            extra: Default::default(),
        };

        // Body includes an unknown field "unknownTopLevel"
        let body = br#"{"apiVersion":"stable.example.com/v1","kind":"CronTab","metadata":{"name":"my-crontab"},"spec":{"cronSpec":"* * * * */5"},"unknownTopLevel":"bad"}"#;

        let mut params = HashMap::new();
        params.insert("fieldValidation".to_string(), "Strict".to_string());

        let result = crate::handlers::validation::validate_strict_fields(&params, body, &cr);
        assert!(
            result.is_err(),
            "Strict validation should reject unknown fields"
        );
        let err_msg = format!("{}", result.unwrap_err());
        assert!(
            err_msg.contains("strict decoding error"),
            "Error should mention strict decoding: {}",
            err_msg
        );
        assert!(
            err_msg.contains("unknownTopLevel"),
            "Error should mention the unknown field name: {}",
            err_msg
        );
    }

    #[test]
    fn test_strict_field_validation_allows_valid_cr() {
        let cr = CustomResource {
            api_version: "stable.example.com/v1".to_string(),
            kind: "CronTab".to_string(),
            metadata: ObjectMeta::new("my-crontab"),
            spec: Some(json!({"cronSpec": "* * * * */5"})),
            status: None,
            extra: Default::default(),
        };

        let body = br#"{"apiVersion":"stable.example.com/v1","kind":"CronTab","metadata":{"name":"my-crontab"},"spec":{"cronSpec":"* * * * */5"}}"#;

        let mut params = HashMap::new();
        params.insert("fieldValidation".to_string(), "Strict".to_string());

        let result = crate::handlers::validation::validate_strict_fields(&params, body, &cr);
        assert!(
            result.is_ok(),
            "Strict validation should pass for valid CR: {:?}",
            result
        );
    }
}

#[cfg(test)]
mod status_subresource_tests {
    use super::*;
    use crate::patch::PatchType;
    use rusternetes_common::types::ObjectMeta;
    use serde_json::json;

    fn resource(status: Option<serde_json::Value>) -> CustomResource {
        CustomResource {
            api_version: "k8s.redwall.dev/v1alpha1".to_string(),
            kind: "SandboxDaemon".to_string(),
            metadata: ObjectMeta::new("daemon"),
            spec: Some(json!({"arch": "amd64"})),
            status,
            extra: Default::default(),
        }
    }

    #[test]
    fn merge_patch_sets_status_fields() {
        let patch = json!({"status": {"phase": "Ready", "activeSessions": 0}});
        let status =
            status_after_patch(&resource(None), &patch, PatchType::JsonMergePatch).unwrap();
        assert_eq!(status, Some(json!({"phase": "Ready", "activeSessions": 0})));
    }

    #[test]
    fn merge_patch_keeps_existing_status_fields() {
        let current = resource(Some(json!({"phase": "Ready", "activeSessions": 2})));
        let patch = json!({"status": {"activeSessions": 3}});
        let status = status_after_patch(&current, &patch, PatchType::JsonMergePatch).unwrap();
        assert_eq!(status, Some(json!({"phase": "Ready", "activeSessions": 3})));
    }

    #[test]
    fn json_patch_paths_are_relative_to_the_resource() {
        let current = resource(Some(json!({"phase": "Pending"})));
        let patch = json!([{"op": "replace", "path": "/status/phase", "value": "Ready"}]);
        let status = status_after_patch(&current, &patch, PatchType::JsonPatch).unwrap();
        assert_eq!(status, Some(json!({"phase": "Ready"})));
    }

    #[test]
    fn patch_does_not_change_spec() {
        let patch = json!({"spec": {"arch": "arm64"}, "status": {"phase": "Ready"}});
        let current = resource(None);
        let status = status_after_patch(&current, &patch, PatchType::JsonMergePatch).unwrap();
        assert_eq!(status, Some(json!({"phase": "Ready"})));
        assert_eq!(current.spec, Some(json!({"arch": "amd64"})));
    }

    #[test]
    fn put_takes_status_from_the_resource_body() {
        let object = json!({"metadata": {"name": "daemon"}, "status": {"phase": "Ready"}});
        assert_eq!(status_from_object(&object), Some(json!({"phase": "Ready"})));
        assert_eq!(status_from_object(&json!({"metadata": {}})), None);
    }
}

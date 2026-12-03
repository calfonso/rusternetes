use crate::{middleware::AuthContext, state::ApiServerState};
use axum::{
    extract::{Path, Query, State},
    http::{StatusCode, Uri},
    response::IntoResponse,
    Extension, Json,
};
use rusternetes_common::{
    authz::{Decision, RequestAttributes},
    resources::DeviceTaintRule,
    List, Result,
};
use rusternetes_storage::{build_key, build_prefix, Storage};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, info};

fn dra_api_version(uri: &Uri) -> &'static str {
    if uri.path().starts_with("/apis/resource.k8s.io/v1alpha3/") {
        "resource.k8s.io/v1alpha3"
    } else {
        "resource.k8s.io/v1"
    }
}

pub async fn create_devicetaintrule(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    uri: Uri,
    Query(params): Query<HashMap<String, String>>,
    Json(mut rule): Json<DeviceTaintRule>,
) -> Result<(StatusCode, Json<DeviceTaintRule>)> {
    let api_version = dra_api_version(&uri);
    let rule_name = rule
        .metadata
        .as_ref()
        .and_then(|m| m.name.as_deref())
        .unwrap_or("")
        .to_string();
    info!("Creating DeviceTaintRule ({}): {}", api_version, rule_name);

    let attrs = RequestAttributes::new(auth_ctx.user, "create", "devicetaintrules")
        .with_api_group("resource.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    rule.kind = "DeviceTaintRule".to_string();
    rule.api_version = api_version.to_string();

    let metadata = rule.metadata.get_or_insert_with(Default::default);
    if metadata.uid.is_none() {
        metadata.uid = Some(uuid::Uuid::new_v4().to_string());
    }
    if metadata.creation_timestamp.is_none() {
        metadata.creation_timestamp = Some(chrono::Utc::now());
    }

    let name = metadata.name.as_ref().ok_or_else(|| {
        rusternetes_common::Error::InvalidResource("metadata.name is required".to_string())
    })?;

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok((StatusCode::CREATED, Json(rule)));
    }

    let key = build_key("devicetaintrules", None, name);
    let mut created: DeviceTaintRule = state.storage.create(&key, &rule).await?;
    created.api_version = api_version.to_string();
    created.kind = "DeviceTaintRule".to_string();

    Ok((StatusCode::CREATED, Json(created)))
}

pub async fn get_devicetaintrule(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    uri: Uri,
    Path(name): Path<String>,
) -> Result<Json<DeviceTaintRule>> {
    let api_version = dra_api_version(&uri);
    debug!("Getting DeviceTaintRule ({}): {}", api_version, name);

    let attrs = RequestAttributes::new(auth_ctx.user, "get", "devicetaintrules")
        .with_api_group("resource.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("devicetaintrules", None, &name);
    let mut rule: DeviceTaintRule = state.storage.get(&key).await?;
    rule.kind = "DeviceTaintRule".to_string();
    rule.api_version = api_version.to_string();

    Ok(Json(rule))
}

pub async fn list_devicetaintrules(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    uri: Uri,
    Query(params): Query<HashMap<String, String>>,
) -> Result<axum::response::Response> {
    if crate::handlers::watch::is_watch_request(&params) {
        let watch_params = crate::handlers::watch::watch_params_from_query(&params);
        return crate::handlers::watch::watch_cluster_scoped_json(
            state,
            auth_ctx,
            "devicetaintrules",
            "resource.k8s.io",
            watch_params,
        )
        .await;
    }

    let api_version = dra_api_version(&uri);
    debug!("Listing DeviceTaintRules ({})", api_version);

    let attrs = RequestAttributes::new(auth_ctx.user, "list", "devicetaintrules")
        .with_api_group("resource.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let prefix = build_prefix("devicetaintrules", None);
    let mut items: Vec<DeviceTaintRule> = state.storage.list(&prefix).await?;
    for item in &mut items {
        item.kind = "DeviceTaintRule".to_string();
        item.api_version = api_version.to_string();
    }

    crate::handlers::filtering::apply_selectors(&mut items, &params)?;

    let list = List::new("DeviceTaintRuleList", api_version, items);
    Ok(Json(list).into_response())
}

pub async fn update_devicetaintrule(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    uri: Uri,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    Json(mut rule): Json<DeviceTaintRule>,
) -> Result<Json<DeviceTaintRule>> {
    let api_version = dra_api_version(&uri);
    info!("Updating DeviceTaintRule ({}): {}", api_version, name);

    let attrs = RequestAttributes::new(auth_ctx.user, "update", "devicetaintrules")
        .with_api_group("resource.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    rule.kind = "DeviceTaintRule".to_string();
    rule.api_version = api_version.to_string();
    let metadata = rule.metadata.get_or_insert_with(Default::default);
    metadata.name = Some(name.clone());

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok(Json(rule));
    }

    let key = build_key("devicetaintrules", None, &name);
    let mut updated: DeviceTaintRule = match state.storage.update(&key, &rule).await {
        Ok(u) => u,
        Err(rusternetes_common::Error::NotFound(_)) => state.storage.create(&key, &rule).await?,
        Err(e) => return Err(e),
    };
    updated.kind = "DeviceTaintRule".to_string();
    updated.api_version = api_version.to_string();

    Ok(Json(updated))
}

pub async fn update_devicetaintrule_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    uri: Uri,
    Path(name): Path<String>,
    Json(rule): Json<DeviceTaintRule>,
) -> Result<Json<DeviceTaintRule>> {
    let api_version = dra_api_version(&uri);
    info!(
        "Updating DeviceTaintRule status ({}): {}",
        api_version, name
    );

    let attrs = RequestAttributes::new(auth_ctx.user, "update", "devicetaintrules/status")
        .with_api_group("resource.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("devicetaintrules", None, &name);
    let mut existing: DeviceTaintRule = state.storage.get(&key).await?;
    existing.kind = "DeviceTaintRule".to_string();
    existing.api_version = api_version.to_string();
    existing.status = rule.status;

    let updated: DeviceTaintRule = state.storage.update(&key, &existing).await?;
    Ok(Json(updated))
}

pub async fn delete_devicetaintrule(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Json<DeviceTaintRule>> {
    info!("Deleting DeviceTaintRule: {}", name);

    let attrs = RequestAttributes::new(auth_ctx.user, "delete", "devicetaintrules")
        .with_api_group("resource.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("devicetaintrules", None, &name);
    let resource: DeviceTaintRule = state.storage.get(&key).await?;

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok(Json(resource));
    }

    state.storage.delete(&key).await?;
    Ok(Json(resource))
}

crate::patch_handler_cluster!(
    patch_devicetaintrule,
    DeviceTaintRule,
    "devicetaintrules",
    "resource.k8s.io"
);

pub async fn deletecollection_devicetaintrules(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<StatusCode> {
    let attrs = RequestAttributes::new(auth_ctx.user, "deletecollection", "devicetaintrules")
        .with_api_group("resource.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok(StatusCode::OK);
    }

    let prefix = build_prefix("devicetaintrules", None);
    let mut items: Vec<DeviceTaintRule> = state.storage.list(&prefix).await?;
    crate::handlers::filtering::apply_selectors(&mut items, &params)?;

    for item in items {
        if let Some(name) = item.metadata.as_ref().and_then(|m| m.name.as_deref()) {
            let key = build_key("devicetaintrules", None, name);
            state.storage.delete(&key).await?;
        }
    }

    Ok(StatusCode::OK)
}

use crate::{middleware::AuthContext, state::ApiServerState};
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
    Extension, Json,
};
use rusternetes_common::{
    authz::{Decision, RequestAttributes},
    resources::StorageVersionMigration,
    List, Result,
};
use rusternetes_storage::{build_key, build_prefix, Storage};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, info};

pub async fn create_storage_version_migration(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    Json(mut svm): Json<StorageVersionMigration>,
) -> Result<(StatusCode, Json<StorageVersionMigration>)> {
    info!("Creating StorageVersionMigration: {}", svm.metadata.name);

    let attrs = RequestAttributes::new(auth_ctx.user, "create", "storageversionmigrations")
        .with_api_group("storagemigration.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    svm.api_version = "storagemigration.k8s.io/v1".to_string();
    svm.kind = "StorageVersionMigration".to_string();
    svm.metadata.ensure_uid();
    svm.metadata.ensure_creation_timestamp();

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok((StatusCode::CREATED, Json(svm)));
    }

    let key = build_key("storageversionmigrations", None, &svm.metadata.name);
    let created = state.storage.create(&key, &svm).await?;

    Ok((StatusCode::CREATED, Json(created)))
}

pub async fn get_storage_version_migration(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
) -> Result<Json<StorageVersionMigration>> {
    debug!("Getting StorageVersionMigration: {}", name);

    let attrs = RequestAttributes::new(auth_ctx.user, "get", "storageversionmigrations")
        .with_api_group("storagemigration.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("storageversionmigrations", None, &name);
    let svm = state.storage.get(&key).await?;

    Ok(Json(svm))
}

pub async fn update_storage_version_migration(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    Json(mut svm): Json<StorageVersionMigration>,
) -> Result<Json<StorageVersionMigration>> {
    info!("Updating StorageVersionMigration: {}", name);

    let attrs = RequestAttributes::new(auth_ctx.user, "update", "storageversionmigrations")
        .with_api_group("storagemigration.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    svm.metadata.name = name.clone();
    svm.api_version = "storagemigration.k8s.io/v1".to_string();
    svm.kind = "StorageVersionMigration".to_string();

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok(Json(svm));
    }

    let key = build_key("storageversionmigrations", None, &name);
    if let Ok(existing) = state.storage.get::<StorageVersionMigration>(&key).await {
        crate::handlers::lifecycle::check_resource_version(
            existing.metadata.resource_version.as_deref(),
            svm.metadata.resource_version.as_deref(),
            &name,
        )?;
        if svm.status.is_none() {
            svm.status = existing.status;
        }
    }

    let result = match state.storage.update(&key, &svm).await {
        Ok(updated) => updated,
        Err(rusternetes_common::Error::NotFound(_)) => state.storage.create(&key, &svm).await?,
        Err(e) => return Err(e),
    };

    Ok(Json(result))
}

pub async fn delete_storage_version_migration(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Json<StorageVersionMigration>> {
    info!("Deleting StorageVersionMigration: {}", name);

    let attrs = RequestAttributes::new(auth_ctx.user, "delete", "storageversionmigrations")
        .with_api_group("storagemigration.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("storageversionmigrations", None, &name);
    let resource: StorageVersionMigration = state.storage.get(&key).await?;

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok(Json(resource));
    }

    let deleted_immediately = !crate::handlers::finalizers::handle_delete_with_finalizers(
        &state.storage,
        &key,
        &resource,
    )
    .await?;

    if deleted_immediately {
        Ok(Json(resource))
    } else {
        let updated: StorageVersionMigration = state.storage.get(&key).await?;
        Ok(Json(updated))
    }
}

pub async fn list_storage_version_migrations(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<axum::response::Response> {
    if crate::handlers::watch::is_watch_request(&params) {
        let watch_params = crate::handlers::watch::watch_params_from_query(&params);
        return crate::handlers::watch::watch_cluster_scoped::<StorageVersionMigration>(
            state,
            auth_ctx,
            "storageversionmigrations",
            "storagemigration.k8s.io",
            watch_params,
        )
        .await;
    }

    debug!("Listing StorageVersionMigrations");

    let attrs = RequestAttributes::new(auth_ctx.user, "list", "storageversionmigrations")
        .with_api_group("storagemigration.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    // Capture the resume point before listing so an intervening write
    // cannot be missed by a follow-up watch.
    let resource_version = state.storage.current_revision().await?.to_string();
    let prefix = build_prefix("storageversionmigrations", None);
    let mut items = state
        .storage
        .list::<StorageVersionMigration>(&prefix)
        .await?;

    crate::handlers::filtering::apply_selectors(&mut items, &params)?;

    let list = List::new(
        "StorageVersionMigrationList",
        "storagemigration.k8s.io/v1",
        items,
    )
    .with_resource_version(resource_version);
    Ok(Json(list).into_response())
}

pub async fn get_storage_version_migration_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
) -> Result<Json<StorageVersionMigration>> {
    debug!("Getting StorageVersionMigration status: {}", name);

    let attrs = RequestAttributes::new(auth_ctx.user, "get", "storageversionmigrations/status")
        .with_api_group("storagemigration.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("storageversionmigrations", None, &name);
    let svm = state.storage.get(&key).await?;

    Ok(Json(svm))
}

pub async fn update_storage_version_migration_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Json(updated): Json<StorageVersionMigration>,
) -> Result<Json<StorageVersionMigration>> {
    info!("Updating StorageVersionMigration status: {}", name);

    let attrs = RequestAttributes::new(auth_ctx.user, "update", "storageversionmigrations/status")
        .with_api_group("storagemigration.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("storageversionmigrations", None, &name);
    let mut existing: StorageVersionMigration = state.storage.get(&key).await?;
    existing.status = updated.status;

    let result = state.storage.update(&key, &existing).await?;
    Ok(Json(result))
}

crate::patch_handler_cluster!(
    patch_storage_version_migration,
    StorageVersionMigration,
    "storageversionmigrations",
    "storagemigration.k8s.io"
);

pub async fn deletecollection_storageversionmigrations(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<StatusCode> {
    let attrs = RequestAttributes::new(
        auth_ctx.user,
        "deletecollection",
        "storageversionmigrations",
    )
    .with_api_group("storagemigration.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok(StatusCode::OK);
    }

    let prefix = build_prefix("storageversionmigrations", None);
    let mut items = state
        .storage
        .list::<StorageVersionMigration>(&prefix)
        .await?;
    crate::handlers::filtering::apply_selectors(&mut items, &params)?;

    for item in items {
        let key = build_key("storageversionmigrations", None, &item.metadata.name);
        crate::handlers::finalizers::handle_delete_with_finalizers(&state.storage, &key, &item)
            .await?;
    }

    Ok(StatusCode::OK)
}

use crate::{middleware::AuthContext, state::ApiServerState};
use axum::{
    extract::{Path, Query, State},
    http::{StatusCode, Uri},
    response::IntoResponse,
    Extension, Json,
};
use rusternetes_common::{
    authz::{Decision, RequestAttributes},
    resources::{CertificateSigningRequest, ClusterTrustBundle, PodCertificateRequest},
    List, Result,
};
use rusternetes_storage::{build_key, build_prefix, Storage};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, info};

pub async fn create_certificate_signing_request(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    Json(mut csr): Json<CertificateSigningRequest>,
) -> Result<(StatusCode, Json<CertificateSigningRequest>)> {
    info!("Creating CertificateSigningRequest: {}", csr.metadata.name);

    let attrs = RequestAttributes::new(auth_ctx.user, "create", "certificatesigningrequests")
        .with_api_group("certificates.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    // Enrich metadata with system fields
    csr.metadata.ensure_uid();
    csr.metadata.ensure_creation_timestamp();

    // Check for dry-run
    let is_dry_run = crate::handlers::dryrun::is_dry_run(&params);
    if is_dry_run {
        info!("Dry-run: CertificateSigningRequest validated successfully (not created)");
        return Ok((StatusCode::CREATED, Json(csr)));
    }

    let key = build_key("certificatesigningrequests", None, &csr.metadata.name);
    let created = state.storage.create(&key, &csr).await?;

    Ok((StatusCode::CREATED, Json(created)))
}

pub async fn get_certificate_signing_request(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
) -> Result<Json<CertificateSigningRequest>> {
    debug!("Getting CertificateSigningRequest: {}", name);

    let attrs = RequestAttributes::new(auth_ctx.user, "get", "certificatesigningrequests")
        .with_api_group("certificates.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("certificatesigningrequests", None, &name);
    let csr = state.storage.get(&key).await?;

    Ok(Json(csr))
}

pub async fn update_certificate_signing_request(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    Json(mut csr): Json<CertificateSigningRequest>,
) -> Result<Json<CertificateSigningRequest>> {
    info!("Updating CertificateSigningRequest: {}", name);

    let attrs = RequestAttributes::new(auth_ctx.user, "update", "certificatesigningrequests")
        .with_api_group("certificates.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    csr.metadata.name = name.clone();
    csr.kind = "CertificateSigningRequest".to_string();
    csr.api_version = "certificates.k8s.io/v1".to_string();

    // Check for dry-run
    let is_dry_run = crate::handlers::dryrun::is_dry_run(&params);
    if is_dry_run {
        info!("Dry-run: CertificateSigningRequest validated successfully (not updated)");
        return Ok(Json(csr));
    }

    let key = build_key("certificatesigningrequests", None, &name);

    // Check resourceVersion for optimistic concurrency
    if let Ok(existing) = state.storage.get::<CertificateSigningRequest>(&key).await {
        crate::handlers::lifecycle::check_resource_version(
            existing.metadata.resource_version.as_deref(),
            csr.metadata.resource_version.as_deref(),
            &name,
        )?;
        // Preserve status if not provided
        if csr.status.is_none() {
            csr.status = existing.status;
        }
    }

    let result = match state.storage.update(&key, &csr).await {
        Ok(updated) => updated,
        Err(rusternetes_common::Error::NotFound(_)) => state.storage.create(&key, &csr).await?,
        Err(e) => return Err(e),
    };

    Ok(Json(result))
}

pub async fn delete_certificate_signing_request(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Json<CertificateSigningRequest>> {
    info!("Deleting CertificateSigningRequest: {}", name);

    let attrs = RequestAttributes::new(auth_ctx.user, "delete", "certificatesigningrequests")
        .with_api_group("certificates.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("certificatesigningrequests", None, &name);

    // Get the resource for finalizer handling
    let resource: CertificateSigningRequest = state.storage.get(&key).await?;

    // Check for dry-run
    let is_dry_run = crate::handlers::dryrun::is_dry_run(&params);
    if is_dry_run {
        info!("Dry-run: CertificateSigningRequest validated successfully (not deleted)");
        return Ok(Json(resource));
    }

    // Handle deletion with finalizers
    let deleted_immediately = !crate::handlers::finalizers::handle_delete_with_finalizers(
        &state.storage,
        &key,
        &resource,
    )
    .await?;

    if deleted_immediately {
        Ok(Json(resource))
    } else {
        // Resource has finalizers, re-read to get updated version with deletionTimestamp
        let updated: CertificateSigningRequest = state.storage.get(&key).await?;
        Ok(Json(updated))
    }
}

pub async fn list_certificate_signing_requests(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<axum::response::Response> {
    if crate::handlers::watch::is_watch_request(&params) {
        let watch_params = crate::handlers::watch::watch_params_from_query(&params);
        return crate::handlers::watch::watch_cluster_scoped::<CertificateSigningRequest>(
            state,
            auth_ctx,
            "certificatesigningrequests",
            "certificates.k8s.io",
            watch_params,
        )
        .await;
    }

    debug!("Listing CertificateSigningRequests");

    let attrs = RequestAttributes::new(auth_ctx.user, "list", "certificatesigningrequests")
        .with_api_group("certificates.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let prefix = build_prefix("certificatesigningrequests", None);
    let mut items = state
        .storage
        .list::<CertificateSigningRequest>(&prefix)
        .await?;

    // Apply field and label selector filtering
    crate::handlers::filtering::apply_selectors(&mut items, &params)?;

    let list = List::new(
        "CertificateSigningRequestList",
        "certificates.k8s.io/v1",
        items,
    );
    Ok(Json(list).into_response())
}

// Status subresource handlers
pub async fn get_certificate_signing_request_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
) -> Result<Json<CertificateSigningRequest>> {
    debug!("Getting CertificateSigningRequest status: {}", name);

    let attrs = RequestAttributes::new(auth_ctx.user, "get", "certificatesigningrequests/status")
        .with_api_group("certificates.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("certificatesigningrequests", None, &name);
    let csr = state.storage.get(&key).await?;

    Ok(Json(csr))
}

pub async fn update_certificate_signing_request_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Json(updated_csr): Json<CertificateSigningRequest>,
) -> Result<Json<CertificateSigningRequest>> {
    info!("Updating CertificateSigningRequest status: {}", name);

    let attrs =
        RequestAttributes::new(auth_ctx.user, "update", "certificatesigningrequests/status")
            .with_api_group("certificates.k8s.io")
            .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("certificatesigningrequests", None, &name);

    // Get existing CSR
    let mut existing_csr: CertificateSigningRequest = state.storage.get(&key).await?;

    // Update status and metadata (K8s allows metadata changes via status subresource)
    existing_csr.status = updated_csr.status;
    // Merge annotations from the patch into existing (don't replace entirely)
    if let Some(new_annotations) = updated_csr.metadata.annotations {
        let annotations = existing_csr
            .metadata
            .annotations
            .get_or_insert_with(Default::default);
        for (k, v) in new_annotations {
            annotations.insert(k, v);
        }
    }
    // Merge labels from the patch into existing
    if let Some(new_labels) = updated_csr.metadata.labels {
        let labels = existing_csr
            .metadata
            .labels
            .get_or_insert_with(Default::default);
        for (k, v) in new_labels {
            labels.insert(k, v);
        }
    }

    let result = state.storage.update(&key, &existing_csr).await?;

    Ok(Json(result))
}

// Approval subresource - simplified as update status
pub async fn approve_certificate_signing_request(
    state: State<Arc<ApiServerState>>,
    auth_ctx: Extension<AuthContext>,
    name: Path<String>,
    csr: Json<CertificateSigningRequest>,
) -> Result<Json<CertificateSigningRequest>> {
    update_certificate_signing_request_status(state, auth_ctx, name, csr).await
}

crate::patch_handler_cluster!(
    patch_certificate_signing_request,
    CertificateSigningRequest,
    "certificatesigningrequests",
    "certificates.k8s.io"
);

pub async fn deletecollection_certificatesigningrequests(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<StatusCode> {
    info!(
        "DeleteCollection certificatesigningrequests with params: {:?}",
        params
    );

    // Check authorization
    let attrs = RequestAttributes::new(
        auth_ctx.user,
        "deletecollection",
        "certificatesigningrequests",
    )
    .with_api_group("certificates.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    // Handle dry-run
    let is_dry_run = crate::handlers::dryrun::is_dry_run(&params);
    if is_dry_run {
        info!("Dry-run: CertificateSigningRequest collection would be deleted (not deleted)");
        return Ok(StatusCode::OK);
    }

    // Get all certificatesigningrequests
    let prefix = build_prefix("certificatesigningrequests", None);
    let mut items = state
        .storage
        .list::<CertificateSigningRequest>(&prefix)
        .await?;

    // Apply field and label selector filtering
    crate::handlers::filtering::apply_selectors(&mut items, &params)?;

    // Delete each matching resource
    let mut deleted_count = 0;
    for item in items {
        let key = build_key("certificatesigningrequests", None, &item.metadata.name);

        // Handle deletion with finalizers
        let deleted_immediately = !crate::handlers::finalizers::handle_delete_with_finalizers(
            &state.storage,
            &key,
            &item,
        )
        .await?;

        if deleted_immediately {
            deleted_count += 1;
        }
    }

    info!(
        "DeleteCollection completed: {} certificatesigningrequests deleted",
        deleted_count
    );
    Ok(StatusCode::OK)
}

fn certificates_api_version(uri: &Uri) -> &'static str {
    let path = uri.path();
    if path.starts_with("/apis/certificates.k8s.io/v1beta1/") {
        "certificates.k8s.io/v1beta1"
    } else if path.starts_with("/apis/certificates.k8s.io/v1alpha1/") {
        "certificates.k8s.io/v1alpha1"
    } else {
        "certificates.k8s.io/v1"
    }
}

// ===== ClusterTrustBundle Handlers (cluster-scoped) =====

pub async fn create_cluster_trust_bundle(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    uri: Uri,
    Query(params): Query<HashMap<String, String>>,
    Json(mut ctb): Json<ClusterTrustBundle>,
) -> Result<(StatusCode, Json<ClusterTrustBundle>)> {
    let api_version = certificates_api_version(&uri);
    info!("Creating ClusterTrustBundle: {}", ctb.metadata.name);

    let attrs = RequestAttributes::new(auth_ctx.user, "create", "clustertrustbundles")
        .with_api_group("certificates.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    ctb.api_version = api_version.to_string();
    ctb.kind = "ClusterTrustBundle".to_string();
    ctb.metadata.ensure_uid();
    ctb.metadata.ensure_creation_timestamp();

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok((StatusCode::CREATED, Json(ctb)));
    }

    let key = build_key("clustertrustbundles", None, &ctb.metadata.name);
    let mut created: ClusterTrustBundle = state.storage.create(&key, &ctb).await?;
    created.api_version = api_version.to_string();
    created.kind = "ClusterTrustBundle".to_string();

    Ok((StatusCode::CREATED, Json(created)))
}

pub async fn get_cluster_trust_bundle(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    uri: Uri,
    Path(name): Path<String>,
) -> Result<Json<ClusterTrustBundle>> {
    let api_version = certificates_api_version(&uri);
    debug!("Getting ClusterTrustBundle: {}", name);

    let attrs = RequestAttributes::new(auth_ctx.user, "get", "clustertrustbundles")
        .with_api_group("certificates.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("clustertrustbundles", None, &name);
    let mut ctb: ClusterTrustBundle = state.storage.get(&key).await?;
    ctb.api_version = api_version.to_string();
    ctb.kind = "ClusterTrustBundle".to_string();

    Ok(Json(ctb))
}

pub async fn update_cluster_trust_bundle(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    uri: Uri,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    Json(mut ctb): Json<ClusterTrustBundle>,
) -> Result<Json<ClusterTrustBundle>> {
    let api_version = certificates_api_version(&uri);
    info!("Updating ClusterTrustBundle: {}", name);

    let attrs = RequestAttributes::new(auth_ctx.user, "update", "clustertrustbundles")
        .with_api_group("certificates.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    ctb.metadata.name = name.clone();
    ctb.api_version = api_version.to_string();
    ctb.kind = "ClusterTrustBundle".to_string();

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok(Json(ctb));
    }

    let key = build_key("clustertrustbundles", None, &name);
    if let Ok(existing) = state.storage.get::<ClusterTrustBundle>(&key).await {
        crate::handlers::lifecycle::check_resource_version(
            existing.metadata.resource_version.as_deref(),
            ctb.metadata.resource_version.as_deref(),
            &name,
        )?;
    }

    let mut result: ClusterTrustBundle = match state.storage.update(&key, &ctb).await {
        Ok(updated) => updated,
        Err(rusternetes_common::Error::NotFound(_)) => state.storage.create(&key, &ctb).await?,
        Err(e) => return Err(e),
    };
    result.api_version = api_version.to_string();
    result.kind = "ClusterTrustBundle".to_string();

    Ok(Json(result))
}

pub async fn delete_cluster_trust_bundle(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    uri: Uri,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Json<ClusterTrustBundle>> {
    let api_version = certificates_api_version(&uri);
    info!("Deleting ClusterTrustBundle: {}", name);

    let attrs = RequestAttributes::new(auth_ctx.user, "delete", "clustertrustbundles")
        .with_api_group("certificates.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("clustertrustbundles", None, &name);
    let mut resource: ClusterTrustBundle = state.storage.get(&key).await?;
    resource.api_version = api_version.to_string();
    resource.kind = "ClusterTrustBundle".to_string();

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
        let mut updated: ClusterTrustBundle = state.storage.get(&key).await?;
        updated.api_version = api_version.to_string();
        updated.kind = "ClusterTrustBundle".to_string();
        Ok(Json(updated))
    }
}

pub async fn list_cluster_trust_bundles(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    uri: Uri,
    Query(params): Query<HashMap<String, String>>,
) -> Result<axum::response::Response> {
    if crate::handlers::watch::is_watch_request(&params) {
        let watch_params = crate::handlers::watch::watch_params_from_query(&params);
        return crate::handlers::watch::watch_cluster_scoped::<ClusterTrustBundle>(
            state,
            auth_ctx,
            "clustertrustbundles",
            "certificates.k8s.io",
            watch_params,
        )
        .await;
    }

    let api_version = certificates_api_version(&uri);
    debug!("Listing ClusterTrustBundles ({})", api_version);

    let attrs = RequestAttributes::new(auth_ctx.user, "list", "clustertrustbundles")
        .with_api_group("certificates.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    // Capture the resume point before listing so an intervening write
    // cannot be missed by a follow-up watch.
    let resource_version = state.storage.current_revision().await?.to_string();
    let prefix = build_prefix("clustertrustbundles", None);
    let mut items = state.storage.list::<ClusterTrustBundle>(&prefix).await?;
    for item in &mut items {
        item.api_version = api_version.to_string();
        item.kind = "ClusterTrustBundle".to_string();
    }

    crate::handlers::filtering::apply_selectors(&mut items, &params)?;

    let list = List::new("ClusterTrustBundleList", api_version, items)
        .with_resource_version(resource_version);
    Ok(Json(list).into_response())
}

crate::patch_handler_cluster!(
    patch_cluster_trust_bundle,
    ClusterTrustBundle,
    "clustertrustbundles",
    "certificates.k8s.io"
);

pub async fn deletecollection_clustertrustbundles(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<StatusCode> {
    let attrs = RequestAttributes::new(auth_ctx.user, "deletecollection", "clustertrustbundles")
        .with_api_group("certificates.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok(StatusCode::OK);
    }

    let prefix = build_prefix("clustertrustbundles", None);
    let mut items = state.storage.list::<ClusterTrustBundle>(&prefix).await?;
    crate::handlers::filtering::apply_selectors(&mut items, &params)?;

    for item in items {
        let key = build_key("clustertrustbundles", None, &item.metadata.name);
        crate::handlers::finalizers::handle_delete_with_finalizers(&state.storage, &key, &item)
            .await?;
    }

    Ok(StatusCode::OK)
}

// ===== PodCertificateRequest Handlers (namespace-scoped) =====

pub async fn create_pod_certificate_request(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    uri: Uri,
    Path(namespace): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    Json(mut pcr): Json<PodCertificateRequest>,
) -> Result<(StatusCode, Json<PodCertificateRequest>)> {
    let api_version = certificates_api_version(&uri);
    info!(
        "Creating PodCertificateRequest: {}/{}",
        namespace, pcr.metadata.name
    );

    let attrs = RequestAttributes::new(auth_ctx.user, "create", "podcertificaterequests")
        .with_api_group("certificates.k8s.io")
        .with_namespace(&namespace);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    pcr.api_version = api_version.to_string();
    pcr.kind = "PodCertificateRequest".to_string();
    pcr.metadata.namespace = Some(namespace.clone());
    pcr.metadata.ensure_uid();
    pcr.metadata.ensure_creation_timestamp();

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok((StatusCode::CREATED, Json(pcr)));
    }

    let key = build_key(
        "podcertificaterequests",
        Some(&namespace),
        &pcr.metadata.name,
    );
    let mut created: PodCertificateRequest = state.storage.create(&key, &pcr).await?;
    created.api_version = api_version.to_string();
    created.kind = "PodCertificateRequest".to_string();

    Ok((StatusCode::CREATED, Json(created)))
}

pub async fn get_pod_certificate_request(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    uri: Uri,
    Path((namespace, name)): Path<(String, String)>,
) -> Result<Json<PodCertificateRequest>> {
    let api_version = certificates_api_version(&uri);
    debug!("Getting PodCertificateRequest: {}/{}", namespace, name);

    let attrs = RequestAttributes::new(auth_ctx.user, "get", "podcertificaterequests")
        .with_api_group("certificates.k8s.io")
        .with_namespace(&namespace)
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("podcertificaterequests", Some(&namespace), &name);
    let mut pcr: PodCertificateRequest = state.storage.get(&key).await?;
    pcr.api_version = api_version.to_string();
    pcr.kind = "PodCertificateRequest".to_string();

    Ok(Json(pcr))
}

pub async fn update_pod_certificate_request(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    uri: Uri,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    Json(mut pcr): Json<PodCertificateRequest>,
) -> Result<Json<PodCertificateRequest>> {
    let api_version = certificates_api_version(&uri);
    info!("Updating PodCertificateRequest: {}/{}", namespace, name);

    let attrs = RequestAttributes::new(auth_ctx.user, "update", "podcertificaterequests")
        .with_api_group("certificates.k8s.io")
        .with_namespace(&namespace)
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    pcr.metadata.name = name.clone();
    pcr.metadata.namespace = Some(namespace.clone());
    pcr.api_version = api_version.to_string();
    pcr.kind = "PodCertificateRequest".to_string();

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok(Json(pcr));
    }

    let key = build_key("podcertificaterequests", Some(&namespace), &name);
    if let Ok(existing) = state.storage.get::<PodCertificateRequest>(&key).await {
        crate::handlers::lifecycle::check_resource_version(
            existing.metadata.resource_version.as_deref(),
            pcr.metadata.resource_version.as_deref(),
            &name,
        )?;
        if pcr.status.is_none() {
            pcr.status = existing.status;
        }
    }

    let mut result: PodCertificateRequest = match state.storage.update(&key, &pcr).await {
        Ok(updated) => updated,
        Err(rusternetes_common::Error::NotFound(_)) => state.storage.create(&key, &pcr).await?,
        Err(e) => return Err(e),
    };
    result.api_version = api_version.to_string();
    result.kind = "PodCertificateRequest".to_string();

    Ok(Json(result))
}

pub async fn delete_pod_certificate_request(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    uri: Uri,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Json<PodCertificateRequest>> {
    let api_version = certificates_api_version(&uri);
    info!("Deleting PodCertificateRequest: {}/{}", namespace, name);

    let attrs = RequestAttributes::new(auth_ctx.user, "delete", "podcertificaterequests")
        .with_api_group("certificates.k8s.io")
        .with_namespace(&namespace)
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("podcertificaterequests", Some(&namespace), &name);
    let mut resource: PodCertificateRequest = state.storage.get(&key).await?;
    resource.api_version = api_version.to_string();
    resource.kind = "PodCertificateRequest".to_string();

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
        let mut updated: PodCertificateRequest = state.storage.get(&key).await?;
        updated.api_version = api_version.to_string();
        updated.kind = "PodCertificateRequest".to_string();
        Ok(Json(updated))
    }
}

pub async fn list_pod_certificate_requests(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    uri: Uri,
    Path(namespace): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<axum::response::Response> {
    if crate::handlers::watch::is_watch_request(&params) {
        let watch_params = crate::handlers::watch::watch_params_from_query(&params);
        return crate::handlers::watch::watch_namespaced::<PodCertificateRequest>(
            state,
            auth_ctx,
            namespace,
            "podcertificaterequests",
            "certificates.k8s.io",
            watch_params,
        )
        .await;
    }

    let api_version = certificates_api_version(&uri);
    debug!("Listing PodCertificateRequests in {}", namespace);

    let attrs = RequestAttributes::new(auth_ctx.user, "list", "podcertificaterequests")
        .with_api_group("certificates.k8s.io")
        .with_namespace(&namespace);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    // Capture the resume point before listing so an intervening write
    // cannot be missed by a follow-up watch.
    let resource_version = state.storage.current_revision().await?.to_string();
    let prefix = build_prefix("podcertificaterequests", Some(&namespace));
    let mut items = state.storage.list::<PodCertificateRequest>(&prefix).await?;
    for item in &mut items {
        item.api_version = api_version.to_string();
        item.kind = "PodCertificateRequest".to_string();
    }

    crate::handlers::filtering::apply_selectors(&mut items, &params)?;

    let list = List::new("PodCertificateRequestList", api_version, items)
        .with_resource_version(resource_version);
    Ok(Json(list).into_response())
}

pub async fn list_all_pod_certificate_requests(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    uri: Uri,
    Query(params): Query<HashMap<String, String>>,
) -> Result<axum::response::Response> {
    if crate::handlers::watch::is_watch_request(&params) {
        let watch_params = crate::handlers::watch::watch_params_from_query(&params);
        return crate::handlers::watch::watch_cluster_scoped::<PodCertificateRequest>(
            state,
            auth_ctx,
            "podcertificaterequests",
            "certificates.k8s.io",
            watch_params,
        )
        .await;
    }

    let api_version = certificates_api_version(&uri);
    debug!("Listing PodCertificateRequests across all namespaces");

    let attrs = RequestAttributes::new(auth_ctx.user, "list", "podcertificaterequests")
        .with_api_group("certificates.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    // Capture the resume point before listing so an intervening write
    // cannot be missed by a follow-up watch.
    let resource_version = state.storage.current_revision().await?.to_string();
    let prefix = build_prefix("podcertificaterequests", None);
    let mut items = state.storage.list::<PodCertificateRequest>(&prefix).await?;
    for item in &mut items {
        item.api_version = api_version.to_string();
        item.kind = "PodCertificateRequest".to_string();
    }

    crate::handlers::filtering::apply_selectors(&mut items, &params)?;

    let list = List::new("PodCertificateRequestList", api_version, items)
        .with_resource_version(resource_version);
    Ok(Json(list).into_response())
}

pub async fn get_pod_certificate_request_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    uri: Uri,
    Path((namespace, name)): Path<(String, String)>,
) -> Result<Json<PodCertificateRequest>> {
    let api_version = certificates_api_version(&uri);
    let attrs = RequestAttributes::new(auth_ctx.user, "get", "podcertificaterequests/status")
        .with_api_group("certificates.k8s.io")
        .with_namespace(&namespace)
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("podcertificaterequests", Some(&namespace), &name);
    let mut pcr: PodCertificateRequest = state.storage.get(&key).await?;
    pcr.api_version = api_version.to_string();
    pcr.kind = "PodCertificateRequest".to_string();

    Ok(Json(pcr))
}

pub async fn update_pod_certificate_request_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    uri: Uri,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    Json(updated_pcr): Json<PodCertificateRequest>,
) -> Result<Json<PodCertificateRequest>> {
    let api_version = certificates_api_version(&uri);
    info!(
        "Updating PodCertificateRequest status: {}/{}",
        namespace, name
    );

    let attrs = RequestAttributes::new(auth_ctx.user, "update", "podcertificaterequests/status")
        .with_api_group("certificates.k8s.io")
        .with_namespace(&namespace)
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("podcertificaterequests", Some(&namespace), &name);
    let mut existing: PodCertificateRequest = state.storage.get(&key).await?;
    existing.api_version = api_version.to_string();
    existing.kind = "PodCertificateRequest".to_string();
    existing.status = updated_pcr.status;

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok(Json(existing));
    }

    let mut result: PodCertificateRequest = state.storage.update(&key, &existing).await?;
    result.api_version = api_version.to_string();
    result.kind = "PodCertificateRequest".to_string();

    Ok(Json(result))
}

crate::patch_handler_namespaced!(
    patch_pod_certificate_request,
    PodCertificateRequest,
    "podcertificaterequests",
    "certificates.k8s.io"
);

pub async fn deletecollection_podcertificaterequests(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<StatusCode> {
    let attrs = RequestAttributes::new(auth_ctx.user, "deletecollection", "podcertificaterequests")
        .with_api_group("certificates.k8s.io")
        .with_namespace(&namespace);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok(StatusCode::OK);
    }

    let prefix = build_prefix("podcertificaterequests", Some(&namespace));
    let mut items = state.storage.list::<PodCertificateRequest>(&prefix).await?;
    crate::handlers::filtering::apply_selectors(&mut items, &params)?;

    for item in items {
        let key = build_key(
            "podcertificaterequests",
            Some(&namespace),
            &item.metadata.name,
        );
        crate::handlers::finalizers::handle_delete_with_finalizers(&state.storage, &key, &item)
            .await?;
    }

    Ok(StatusCode::OK)
}

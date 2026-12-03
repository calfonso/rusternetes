use crate::{middleware::AuthContext, state::ApiServerState};
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
    Extension, Json,
};
use rusternetes_common::{
    authz::{Decision, RequestAttributes},
    resources::{MutatingAdmissionPolicy, MutatingAdmissionPolicyBinding},
    List, Result,
};
use rusternetes_storage::{build_key, build_prefix, Storage};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, info};

// ===== MutatingAdmissionPolicy Handlers =====

pub async fn create_mutating_admission_policy(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    Json(mut policy): Json<MutatingAdmissionPolicy>,
) -> Result<(StatusCode, Json<MutatingAdmissionPolicy>)> {
    info!("Creating MutatingAdmissionPolicy: {}", policy.metadata.name);

    let attrs = RequestAttributes::new(auth_ctx.user, "create", "mutatingadmissionpolicies")
        .with_api_group("admissionregistration.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    policy.api_version = "admissionregistration.k8s.io/v1".to_string();
    policy.kind = "MutatingAdmissionPolicy".to_string();
    policy.metadata.ensure_uid();
    policy.metadata.ensure_creation_timestamp();

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok((StatusCode::CREATED, Json(policy)));
    }

    let key = build_key("mutatingadmissionpolicies", None, &policy.metadata.name);
    let created = state.storage.create(&key, &policy).await?;

    Ok((StatusCode::CREATED, Json(created)))
}

pub async fn get_mutating_admission_policy(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
) -> Result<Json<MutatingAdmissionPolicy>> {
    debug!("Getting MutatingAdmissionPolicy: {}", name);

    let attrs = RequestAttributes::new(auth_ctx.user, "get", "mutatingadmissionpolicies")
        .with_api_group("admissionregistration.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("mutatingadmissionpolicies", None, &name);
    let policy = state.storage.get(&key).await?;

    Ok(Json(policy))
}

pub async fn update_mutating_admission_policy(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    Json(mut policy): Json<MutatingAdmissionPolicy>,
) -> Result<Json<MutatingAdmissionPolicy>> {
    info!("Updating MutatingAdmissionPolicy: {}", name);

    let attrs = RequestAttributes::new(auth_ctx.user, "update", "mutatingadmissionpolicies")
        .with_api_group("admissionregistration.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    policy.metadata.name = name.clone();
    policy.api_version = "admissionregistration.k8s.io/v1".to_string();
    policy.kind = "MutatingAdmissionPolicy".to_string();

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok(Json(policy));
    }

    let key = build_key("mutatingadmissionpolicies", None, &name);
    let result = match state.storage.update(&key, &policy).await {
        Ok(updated) => updated,
        Err(rusternetes_common::Error::NotFound(_)) => state.storage.create(&key, &policy).await?,
        Err(e) => return Err(e),
    };

    Ok(Json(result))
}

pub async fn delete_mutating_admission_policy(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Json<MutatingAdmissionPolicy>> {
    info!("Deleting MutatingAdmissionPolicy: {}", name);

    let attrs = RequestAttributes::new(auth_ctx.user, "delete", "mutatingadmissionpolicies")
        .with_api_group("admissionregistration.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("mutatingadmissionpolicies", None, &name);
    let resource: MutatingAdmissionPolicy = state.storage.get(&key).await?;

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
        let updated: MutatingAdmissionPolicy = state.storage.get(&key).await?;
        Ok(Json(updated))
    }
}

pub async fn list_mutating_admission_policies(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<axum::response::Response> {
    if crate::handlers::watch::is_watch_request(&params) {
        let watch_params = crate::handlers::watch::watch_params_from_query(&params);
        return crate::handlers::watch::watch_cluster_scoped::<MutatingAdmissionPolicy>(
            state,
            auth_ctx,
            "mutatingadmissionpolicies",
            "admissionregistration.k8s.io",
            watch_params,
        )
        .await;
    }

    debug!("Listing MutatingAdmissionPolicies");

    let attrs = RequestAttributes::new(auth_ctx.user, "list", "mutatingadmissionpolicies")
        .with_api_group("admissionregistration.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let resource_version = state.storage.current_revision().await?.to_string();
    let prefix = build_prefix("mutatingadmissionpolicies", None);
    let mut policies = state
        .storage
        .list::<MutatingAdmissionPolicy>(&prefix)
        .await?;

    crate::handlers::filtering::apply_selectors(&mut policies, &params)?;

    let list = List::new(
        "MutatingAdmissionPolicyList",
        "admissionregistration.k8s.io/v1",
        policies,
    )
    .with_resource_version(resource_version);
    Ok(Json(list).into_response())
}

crate::patch_handler_cluster!(
    patch_mutating_admission_policy,
    MutatingAdmissionPolicy,
    "mutatingadmissionpolicies",
    "admissionregistration.k8s.io"
);

pub async fn deletecollection_mutatingadmissionpolicies(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<StatusCode> {
    let attrs = RequestAttributes::new(
        auth_ctx.user,
        "deletecollection",
        "mutatingadmissionpolicies",
    )
    .with_api_group("admissionregistration.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok(StatusCode::OK);
    }

    let prefix = build_prefix("mutatingadmissionpolicies", None);
    let mut items = state
        .storage
        .list::<MutatingAdmissionPolicy>(&prefix)
        .await?;
    crate::handlers::filtering::apply_selectors(&mut items, &params)?;

    for item in items {
        let key = build_key("mutatingadmissionpolicies", None, &item.metadata.name);
        crate::handlers::finalizers::handle_delete_with_finalizers(&state.storage, &key, &item)
            .await?;
    }

    Ok(StatusCode::OK)
}

// ===== MutatingAdmissionPolicyBinding Handlers =====

pub async fn create_mutating_admission_policy_binding(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    Json(mut binding): Json<MutatingAdmissionPolicyBinding>,
) -> Result<(StatusCode, Json<MutatingAdmissionPolicyBinding>)> {
    info!(
        "Creating MutatingAdmissionPolicyBinding: {}",
        binding.metadata.name
    );

    let attrs = RequestAttributes::new(auth_ctx.user, "create", "mutatingadmissionpolicybindings")
        .with_api_group("admissionregistration.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    binding.api_version = "admissionregistration.k8s.io/v1".to_string();
    binding.kind = "MutatingAdmissionPolicyBinding".to_string();
    binding.metadata.ensure_uid();
    binding.metadata.ensure_creation_timestamp();

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok((StatusCode::CREATED, Json(binding)));
    }

    let key = build_key(
        "mutatingadmissionpolicybindings",
        None,
        &binding.metadata.name,
    );
    let created = state.storage.create(&key, &binding).await?;

    Ok((StatusCode::CREATED, Json(created)))
}

pub async fn get_mutating_admission_policy_binding(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
) -> Result<Json<MutatingAdmissionPolicyBinding>> {
    debug!("Getting MutatingAdmissionPolicyBinding: {}", name);

    let attrs = RequestAttributes::new(auth_ctx.user, "get", "mutatingadmissionpolicybindings")
        .with_api_group("admissionregistration.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("mutatingadmissionpolicybindings", None, &name);
    let binding = state.storage.get(&key).await?;

    Ok(Json(binding))
}

pub async fn update_mutating_admission_policy_binding(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    Json(mut binding): Json<MutatingAdmissionPolicyBinding>,
) -> Result<Json<MutatingAdmissionPolicyBinding>> {
    info!("Updating MutatingAdmissionPolicyBinding: {}", name);

    let attrs = RequestAttributes::new(auth_ctx.user, "update", "mutatingadmissionpolicybindings")
        .with_api_group("admissionregistration.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    binding.metadata.name = name.clone();
    binding.api_version = "admissionregistration.k8s.io/v1".to_string();
    binding.kind = "MutatingAdmissionPolicyBinding".to_string();

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok(Json(binding));
    }

    let key = build_key("mutatingadmissionpolicybindings", None, &name);
    let result = match state.storage.update(&key, &binding).await {
        Ok(updated) => updated,
        Err(rusternetes_common::Error::NotFound(_)) => state.storage.create(&key, &binding).await?,
        Err(e) => return Err(e),
    };

    Ok(Json(result))
}

pub async fn delete_mutating_admission_policy_binding(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Json<MutatingAdmissionPolicyBinding>> {
    info!("Deleting MutatingAdmissionPolicyBinding: {}", name);

    let attrs = RequestAttributes::new(auth_ctx.user, "delete", "mutatingadmissionpolicybindings")
        .with_api_group("admissionregistration.k8s.io")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let key = build_key("mutatingadmissionpolicybindings", None, &name);
    let resource: MutatingAdmissionPolicyBinding = state.storage.get(&key).await?;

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
        let updated: MutatingAdmissionPolicyBinding = state.storage.get(&key).await?;
        Ok(Json(updated))
    }
}

pub async fn list_mutating_admission_policy_bindings(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<axum::response::Response> {
    if crate::handlers::watch::is_watch_request(&params) {
        let watch_params = crate::handlers::watch::watch_params_from_query(&params);
        return crate::handlers::watch::watch_cluster_scoped::<MutatingAdmissionPolicyBinding>(
            state,
            auth_ctx,
            "mutatingadmissionpolicybindings",
            "admissionregistration.k8s.io",
            watch_params,
        )
        .await;
    }

    debug!("Listing MutatingAdmissionPolicyBindings");

    let attrs = RequestAttributes::new(auth_ctx.user, "list", "mutatingadmissionpolicybindings")
        .with_api_group("admissionregistration.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    let resource_version = state.storage.current_revision().await?.to_string();
    let prefix = build_prefix("mutatingadmissionpolicybindings", None);
    let mut bindings = state
        .storage
        .list::<MutatingAdmissionPolicyBinding>(&prefix)
        .await?;

    crate::handlers::filtering::apply_selectors(&mut bindings, &params)?;

    let list = List::new(
        "MutatingAdmissionPolicyBindingList",
        "admissionregistration.k8s.io/v1",
        bindings,
    )
    .with_resource_version(resource_version);
    Ok(Json(list).into_response())
}

crate::patch_handler_cluster!(
    patch_mutating_admission_policy_binding,
    MutatingAdmissionPolicyBinding,
    "mutatingadmissionpolicybindings",
    "admissionregistration.k8s.io"
);

pub async fn deletecollection_mutatingadmissionpolicybindings(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<StatusCode> {
    let attrs = RequestAttributes::new(
        auth_ctx.user,
        "deletecollection",
        "mutatingadmissionpolicybindings",
    )
    .with_api_group("admissionregistration.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(rusternetes_common::Error::Forbidden(reason)),
    }

    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok(StatusCode::OK);
    }

    let prefix = build_prefix("mutatingadmissionpolicybindings", None);
    let mut items = state
        .storage
        .list::<MutatingAdmissionPolicyBinding>(&prefix)
        .await?;
    crate::handlers::filtering::apply_selectors(&mut items, &params)?;

    for item in items {
        let key = build_key("mutatingadmissionpolicybindings", None, &item.metadata.name);
        crate::handlers::finalizers::handle_delete_with_finalizers(&state.storage, &key, &item)
            .await?;
    }

    Ok(StatusCode::OK)
}

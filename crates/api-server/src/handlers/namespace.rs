use crate::{handlers::watch, middleware::AuthContext, state::ApiServerState};
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Extension, Json,
};
use rusternetes_common::{
    auth::ServiceAccountClaims,
    authz::{Decision, RequestAttributes},
    resources::{namespace::NamespaceSpec, Namespace, Secret, ServiceAccount},
    List, Result,
};
use rusternetes_storage::{build_key, build_prefix, Storage};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, info, warn};

// Removed - using HashMap<String, String> for query params

pub async fn create(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    Json(namespace): Json<Namespace>,
) -> Result<(StatusCode, Json<Namespace>)> {
    info!("Creating namespace: {}", namespace.metadata.name);

    // Check if this is a dry-run request
    let is_dry_run = crate::handlers::dryrun::is_dry_run(&params);

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "create", "namespaces").with_api_group("");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    let created = create_namespace(&state, namespace, is_dry_run).await?;
    Ok((StatusCode::CREATED, Json(created)))
}

/// Create a namespace after the caller has authorized the request.
pub async fn create_namespace(
    state: &Arc<ApiServerState>,
    mut namespace: Namespace,
    is_dry_run: bool,
) -> Result<Namespace> {
    // Enrich metadata with system fields
    namespace.metadata.ensure_uid();
    namespace.metadata.ensure_creation_timestamp();

    // Ensure namespace has Active status (always set phase even if status exists but phase is None)
    match &mut namespace.status {
        None => {
            namespace.status = Some(rusternetes_common::resources::NamespaceStatus {
                phase: Some(rusternetes_common::types::Phase::Active),
                conditions: None,
            });
        }
        Some(status) if status.phase.is_none() => {
            status.phase = Some(rusternetes_common::types::Phase::Active);
        }
        _ => {}
    }

    default_finalizer(&mut namespace);

    // Ensure kind/apiVersion
    namespace.type_meta.kind = "Namespace".to_string();
    namespace.type_meta.api_version = "v1".to_string();

    let key = build_key("namespaces", None, &namespace.metadata.name);

    // If dry-run, skip storage operation but return the validated resource
    if is_dry_run {
        info!(
            "Dry-run: Namespace {} validated successfully (not created)",
            namespace.metadata.name
        );
        return Ok(namespace);
    }

    let created = state.storage.create(&key, &namespace).await?;

    // Automatically create default ServiceAccount in the new namespace
    let ns_name = created.metadata.name.clone();
    info!("Creating default ServiceAccount for namespace: {}", ns_name);

    match create_default_service_account(state, &ns_name).await {
        Ok(_) => {
            info!(
                "Successfully created default ServiceAccount for namespace: {}",
                ns_name
            );
        }
        Err(e) => {
            tracing::warn!(
                "Failed to create default ServiceAccount for namespace {}: {}",
                ns_name,
                e
            );
            // Don't fail namespace creation if default SA creation fails
        }
    }

    // Publish kube-root-ca.crt ConfigMap from the API server's configured root CA.
    if let Err(e) = crate::bootstrap::publish_root_ca(
        state.storage.as_ref(),
        &ns_name,
        state.ca_cert_pem.as_deref(),
    )
    .await
    {
        warn!(
            "Failed to publish kube-root-ca.crt in namespace {}: {}",
            ns_name, e
        );
    }

    // Create extension-apiserver-authentication ConfigMap in kube-system.
    // K8s creates this via the ClusterAuthenticationTrust controller.
    // Extension API servers (like sample-apiserver) read this on startup
    // to configure authentication delegation. Without it they crash.
    if ns_name == "kube-system" {
        let ca_cert_for_auth = std::fs::read_to_string("/etc/kubernetes/pki/ca.crt")
            .or_else(|_| std::fs::read_to_string("/etc/kubernetes/pki/api-server.crt"))
            .or_else(|_| std::fs::read_to_string("/root/.rusternetes/certs/ca.crt"))
            .unwrap_or_default();

        let auth_cm = rusternetes_common::resources::ConfigMap {
            type_meta: rusternetes_common::types::TypeMeta {
                kind: "ConfigMap".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: rusternetes_common::types::ObjectMeta::new(
                "extension-apiserver-authentication",
            )
            .with_namespace("kube-system".to_string()),
            data: Some(std::collections::HashMap::from([
                ("client-ca-file".to_string(), ca_cert_for_auth.clone()),
                ("requestheader-client-ca-file".to_string(), ca_cert_for_auth),
                (
                    "requestheader-username-headers".to_string(),
                    "[\"x-remote-user\"]".to_string(),
                ),
                (
                    "requestheader-group-headers".to_string(),
                    "[\"x-remote-group\"]".to_string(),
                ),
                (
                    "requestheader-extra-headers-prefix".to_string(),
                    "[\"x-remote-extra-\"]".to_string(),
                ),
                ("requestheader-allowed-names".to_string(), "[]".to_string()),
            ])),
            binary_data: None,
            immutable: None,
        };
        let auth_cm_key = build_key(
            "configmaps",
            Some("kube-system"),
            "extension-apiserver-authentication",
        );
        match state.storage.create(&auth_cm_key, &auth_cm).await {
            Ok(_) => info!("Created extension-apiserver-authentication ConfigMap in kube-system"),
            Err(e) => debug!(
                "extension-apiserver-authentication already exists or error: {}",
                e
            ),
        }

        // Create the Role that allows extension API servers to read this ConfigMap
        let reader_role = serde_json::json!({
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "Role",
            "metadata": {
                "name": "extension-apiserver-authentication-reader",
                "namespace": "kube-system"
            },
            "rules": [{
                "apiGroups": [""],
                "resources": ["configmaps"],
                "resourceNames": ["extension-apiserver-authentication"],
                "verbs": ["get", "list", "watch"]
            }]
        });
        let role_key = build_key(
            "roles",
            Some("kube-system"),
            "extension-apiserver-authentication-reader",
        );
        match state.storage.create(&role_key, &reader_role).await {
            Ok(_) => info!("Created extension-apiserver-authentication-reader Role"),
            Err(e) => debug!(
                "extension-apiserver-authentication-reader already exists or error: {}",
                e
            ),
        }
    }

    Ok(created)
}

pub async fn get(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
) -> Result<Json<Namespace>> {
    debug!("Getting namespace: {}", name);

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "get", "namespaces")
        .with_api_group("")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    let key = build_key("namespaces", None, &name);
    let mut namespace: Namespace = state.storage.get(&key).await?;

    // Ensure status is present (old namespaces may not have it)
    if namespace.status.is_none() {
        namespace.status = Some(rusternetes_common::resources::NamespaceStatus {
            phase: Some(rusternetes_common::types::Phase::Active),
            conditions: None,
        });
    }
    namespace.type_meta.kind = "Namespace".to_string();
    namespace.type_meta.api_version = "v1".to_string();

    Ok(Json(namespace))
}

pub async fn update(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    Json(mut namespace): Json<Namespace>,
) -> Result<Json<Namespace>> {
    info!("Updating namespace: {}", name);

    // Check if this is a dry-run request
    let is_dry_run = crate::handlers::dryrun::is_dry_run(&params);

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "update", "namespaces")
        .with_api_group("")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    namespace.metadata.name = name.clone();

    let key = build_key("namespaces", None, &name);
    let current: Namespace = state.storage.get(&key).await?;
    namespace.spec = current.spec;
    namespace.status = current.status;
    namespace.metadata.uid = current.metadata.uid;
    namespace.metadata.deletion_timestamp = current.metadata.deletion_timestamp;

    // If dry-run, skip storage operation but return the validated resource
    if is_dry_run {
        info!(
            "Dry-run: Namespace {} validated successfully (not updated)",
            name
        );
        return Ok(Json(namespace));
    }

    let result = state.storage.update(&key, &namespace).await?;

    Ok(Json(result))
}

pub(crate) fn default_finalizer(namespace: &mut Namespace) {
    let spec = namespace
        .spec
        .get_or_insert(NamespaceSpec { finalizers: None });
    let finalizers = spec.finalizers.get_or_insert_with(Vec::new);
    if !finalizers.iter().any(|f| f == "kubernetes") {
        finalizers.push("kubernetes".into());
    }
}

pub async fn finalize(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    Json(request): Json<Namespace>,
) -> Result<Json<Namespace>> {
    let attrs = RequestAttributes::new(auth_ctx.user, "update", "namespaces")
        .with_api_group("")
        .with_name(&name)
        .with_subresource("finalize");
    if let Decision::Deny(reason) = state.authorizer.authorize(&attrs).await? {
        return Err(rusternetes_common::Error::Forbidden(reason));
    }

    let key = build_key("namespaces", None, &name);
    let mut namespace: Namespace = state.storage.get(&key).await?;
    crate::handlers::lifecycle::check_resource_version(
        namespace.metadata.resource_version.as_deref(),
        request.metadata.resource_version.as_deref(),
        &name,
    )?;
    namespace.spec = request.spec;
    if crate::handlers::dryrun::is_dry_run(&params) {
        return Ok(Json(namespace));
    }

    Ok(Json(state.storage.update(&key, &namespace).await?))
}

pub async fn delete_ns(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: axum::body::Bytes,
) -> Result<Json<Namespace>> {
    info!("Deleting namespace: {}", name);

    // Check if this is a dry-run request
    let is_dry_run = crate::handlers::dryrun::is_dry_run(&params);

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "delete", "namespaces")
        .with_api_group("")
        .with_name(&name);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    let options = crate::router::delete_options(&body)?;
    let is_dry_run = is_dry_run
        || options
            .dry_run
            .as_ref()
            .is_some_and(|v| v.iter().any(|s| s == "All"));
    Ok(Json(
        mark_namespace_for_deletion(&state, &name, is_dry_run, Some(&options)).await?,
    ))
}

/// Mark the namespace for deletion after the caller has authorized the request.
pub async fn delete_namespace(
    state: &ApiServerState,
    name: &str,
    is_dry_run: bool,
) -> Result<Namespace> {
    mark_namespace_for_deletion(state, name, is_dry_run, None).await
}

async fn mark_namespace_for_deletion(
    state: &ApiServerState,
    name: &str,
    is_dry_run: bool,
    options: Option<&rusternetes_common::deletion::DeleteOptions>,
) -> Result<Namespace> {
    let key = build_key("namespaces", None, name);

    // Get the namespace to check for finalizers
    let mut namespace: Namespace = state.storage.get(&key).await?;
    if let Some(options) = options {
        crate::router::check_delete_preconditions(&namespace.metadata, options)?;
    }

    // If dry-run, skip delete operation
    if is_dry_run || namespace.metadata.deletion_timestamp.is_some() {
        return Ok(namespace);
    }

    // Set namespace phase to Terminating and add deletionTimestamp
    // (Kubernetes sets Terminating phase before cascade-deleting resources)
    if let Some(ref mut status) = namespace.status {
        status.phase = Some(rusternetes_common::types::Phase::Terminating);
    } else {
        namespace.status = Some(rusternetes_common::resources::NamespaceStatus {
            phase: Some(rusternetes_common::types::Phase::Terminating),
            conditions: None,
        });
    }
    namespace.metadata.deletion_timestamp = Some(chrono::Utc::now());

    info!("Namespace {} marked for deletion (Terminating)", name);
    // Return the namespace in Terminating state
    state.storage.update(&key, &namespace).await
}

/// Cascade delete all resources in a namespace
/// This ensures proper cleanup when a namespace is deleted
#[allow(dead_code)]
async fn cascade_delete_namespace_resources(
    storage: &rusternetes_storage::StorageBackend,
    namespace: &str,
) -> Result<()> {
    use serde_json::Value;
    use tracing::warn;

    // List of resource types that are namespace-scoped and should be deleted
    // Order matters: delete child resources before parent resources
    // Delete controllers FIRST so they don't recreate pods during cleanup.
    // Then delete pods last.
    let resource_types = vec![
        // 1. Delete controllers first (they recreate pods if deleted after pods)
        "cronjobs",
        "jobs",
        "deployments",
        "statefulsets",
        "daemonsets",
        "replicasets",
        "replicationcontrollers",
        // 2. Delete pods (now safe since controllers are gone)
        "pods",
        // 3. Delete supporting resources
        "services",
        "endpoints",
        "endpointslices",
        "configmaps",
        "secrets",
        "serviceaccounts",
        "persistentvolumeclaims",
        "ingresses",
        "networkpolicies",
        "poddisruptionbudgets",
        "resourcequotas",
        "limitranges",
        "horizontalpodautoscalers",
        "controllerrevisions",
        "podtemplates",
        "resourceclaims",
        "volumesnapshots",
        "leases",
        "rolebindings",
        "roles",
        "events",
    ];

    let mut total_deleted = 0;
    for resource_type in resource_types {
        let prefix = build_prefix(resource_type, Some(namespace));

        // List all resources with this prefix, then delete each one
        match storage.list::<Value>(&prefix).await {
            Ok(resources) => {
                let count = resources.len();
                for resource in resources {
                    // Extract the resource name from the metadata
                    if let Some(metadata) = resource.get("metadata") {
                        if let Some(name) = metadata.get("name").and_then(|n| n.as_str()) {
                            let key = build_key(resource_type, Some(namespace), name);
                            match storage.delete(&key).await {
                                Ok(_) => {
                                    total_deleted += 1;
                                }
                                Err(e) => {
                                    warn!(
                                        "Failed to delete {} {}/{}: {}",
                                        resource_type, namespace, name, e
                                    );
                                }
                            }
                        }
                    }
                }
                if count > 0 {
                    info!(
                        "Deleted {} {} resources in namespace {}",
                        count, resource_type, namespace
                    );
                }
            }
            Err(e) => {
                // Log warning but continue - resource type might not exist or have no resources
                warn!(
                    "Failed to list {} in namespace {}: {}",
                    resource_type, namespace, e
                );
            }
        }
    }

    info!(
        "Cascade deletion completed for namespace {}: {} resources deleted",
        namespace, total_deleted
    );
    Ok(())
}

pub async fn list(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Response> {
    // Check if this is a watch request
    if params
        .get("watch")
        .and_then(|v| v.parse::<bool>().ok())
        .unwrap_or(false)
    {
        debug!("Watching namespaces");
        // Parse WatchParams from the query parameters
        let watch_params = watch::WatchParams {
            resource_version: crate::handlers::watch::normalize_resource_version(
                params.get("resourceVersion").cloned(),
            ),
            timeout_seconds: params
                .get("timeoutSeconds")
                .and_then(|v| v.parse::<u64>().ok()),
            label_selector: params.get("labelSelector").cloned(),
            field_selector: params.get("fieldSelector").cloned(),
            watch: Some(true),
            allow_watch_bookmarks: params
                .get("allowWatchBookmarks")
                .and_then(|v| v.parse::<bool>().ok()),

            send_initial_events: params
                .get("sendInitialEvents")
                .and_then(|v| v.parse::<bool>().ok()),
        };
        return watch::watch_cluster_scoped::<Namespace>(
            state,
            auth_ctx,
            "namespaces",
            "",
            watch_params,
        )
        .await;
    }

    debug!("Listing namespaces");

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "list", "namespaces").with_api_group("");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("namespaces", None);
    let mut namespaces = state.storage.list::<Namespace>(&prefix).await?;

    // Apply field and label selector filtering
    crate::handlers::filtering::apply_selectors(&mut namespaces, &params)?;

    let list = List::new("NamespaceList", "v1", namespaces);
    Ok(Json(list).into_response())
}

/// Helper function to create the default ServiceAccount in a namespace
/// This replicates what Kubernetes does automatically when a namespace is created
async fn create_default_service_account(
    state: &Arc<ApiServerState>,
    namespace: &str,
) -> Result<()> {
    let sa_name = "default";

    // Create default ServiceAccount
    let mut service_account = ServiceAccount::new(sa_name, namespace);
    service_account.metadata.ensure_uid();
    service_account.metadata.ensure_creation_timestamp();

    let sa_key = build_key("serviceaccounts", Some(namespace), sa_name);
    let created_sa = state.storage.create(&sa_key, &service_account).await?;

    // Generate ServiceAccount token and store it in a Secret
    let sa_uid = created_sa.metadata.uid.clone();

    // Generate JWT token (valid for 10 years - Kubernetes default for static tokens)
    let claims = ServiceAccountClaims::new(
        sa_name.to_string(),
        namespace.to_string(),
        sa_uid.clone(),
        87600, // 10 years in hours
    );

    let token = state.token_manager.generate_token(claims)?;

    // Create Secret to store the token
    let secret_name = format!("{}-token", sa_name);
    let mut string_data = HashMap::new();
    string_data.insert("token".to_string(), token);
    string_data.insert("namespace".to_string(), namespace.to_string());

    let mut secret =
        Secret::new(&secret_name, namespace).with_type("kubernetes.io/service-account-token");

    // Add labels and annotations
    secret.metadata.labels = Some({
        let mut labels = HashMap::new();
        labels.insert(
            "kubernetes.io/service-account.name".to_string(),
            sa_name.to_string(),
        );
        labels
    });
    secret.metadata.annotations = Some({
        let mut annotations = HashMap::new();
        annotations.insert("kubernetes.io/service-account.uid".to_string(), sa_uid);
        annotations
    });
    secret.string_data = Some(string_data);

    // Normalize: convert stringData to base64-encoded data before storing
    secret.normalize();

    // Store the secret
    let secret_key = build_key("secrets", Some(namespace), &secret_name);
    state.storage.create(&secret_key, &secret).await?;

    info!(
        "Created default ServiceAccount and token secret in namespace: {}",
        namespace
    );
    Ok(())
}

// Use the macro to create a PATCH handler for cluster-scoped namespace
crate::patch_handler_cluster!(patch, Namespace, "namespaces", "");

pub async fn deletecollection_namespaces(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<StatusCode> {
    info!("DeleteCollection namespaces with params: {:?}", params);

    // Check authorization
    let attrs =
        RequestAttributes::new(auth_ctx.user, "deletecollection", "namespaces").with_api_group("");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(rusternetes_common::Error::Forbidden(reason));
        }
    }

    // Handle dry-run
    let is_dry_run = crate::handlers::dryrun::is_dry_run(&params);
    if is_dry_run {
        info!("Dry-run: Namespace collection would be deleted (not deleted)");
        return Ok(StatusCode::OK);
    }

    // Get all namespaces
    let prefix = build_prefix("namespaces", None);
    let mut items = state.storage.list::<Namespace>(&prefix).await?;

    // Apply field and label selector filtering
    crate::handlers::filtering::apply_selectors(&mut items, &params)?;

    // Delete each matching resource
    for item in items {
        match delete_namespace(&state, &item.metadata.name, false).await {
            Ok(_) | Err(rusternetes_common::Error::NotFound(_)) => {}
            Err(e) => return Err(e),
        }
    }

    Ok(StatusCode::OK)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusternetes_common::{
        auth::{TokenManager, UserInfo},
        authz::AlwaysAllowAuthorizer,
        observability::MetricsRegistry,
        resources::ConfigMap,
    };
    use rusternetes_storage::StorageBackend;

    #[tokio::test]
    async fn create_namespace_publishes_configured_client_ca_without_default_ca_path() {
        let path = std::env::temp_dir().join(format!("rusternetes-ns-ca-{}", uuid::Uuid::new_v4()));
        let expected_ca =
            "-----BEGIN CERTIFICATE-----\nconfigured-namespace-ca\n-----END CERTIFICATE-----\n";
        std::fs::write(&path, expected_ca).unwrap();

        let ca_pem = crate::bootstrap::root_ca_pem(path.to_str(), None).unwrap();
        std::fs::remove_file(&path).unwrap();

        let storage = Arc::new(StorageBackend::new_memory());
        let state = Arc::new(
            ApiServerState::new(
                storage.clone(),
                Arc::new(TokenManager::new(b"test-secret")),
                Arc::new(AlwaysAllowAuthorizer),
                Arc::new(MetricsRegistry::new()),
                true,
            )
            .with_ca_cert(ca_pem),
        );
        let auth_ctx = AuthContext {
            user: UserInfo {
                username: "system:admin".to_string(),
                uid: "admin".to_string(),
                groups: vec!["system:masters".to_string()],
                extra: HashMap::new(),
            },
        };

        let (status, _) = create(
            State(state),
            Extension(auth_ctx),
            Query(HashMap::new()),
            Json(Namespace::new("custom-ns")),
        )
        .await
        .unwrap();

        assert_eq!(status, StatusCode::CREATED);

        let cm: ConfigMap = storage
            .get("/registry/configmaps/custom-ns/kube-root-ca.crt")
            .await
            .unwrap();
        assert_eq!(
            cm.data
                .as_ref()
                .and_then(|d| d.get("ca.crt"))
                .map(String::as_str),
            Some(expected_ca)
        );
        assert!(!cm.metadata.uid.is_empty());
    }
}

use axum::{
    body::Body,
    extract::State,
    http::{Method, Request, StatusCode},
    routing::get,
    Json, Router,
};
use futures::future::BoxFuture;
use rusternetes_api_server::{
    admission::ServiceAccountTokenAdmission, extensions::ApiExtensions,
    handlers::discovery::APIResource, router::build_router, state::ApiServerState,
};
use rusternetes_common::{
    admission::PodAdmissionPlugin, auth::TokenManager, authz::AlwaysAllowAuthorizer,
    observability::MetricsRegistry, resources::Pod, Error,
};
use rusternetes_storage::{memory::MemoryStorage, Storage, StorageBackend};
use serde_json::{json, Value};
use std::sync::Arc;
use tower::ServiceExt;

struct DenyAnnotated;

impl PodAdmissionPlugin<StorageBackend> for DenyAnnotated {
    fn admit_pod<'a>(
        &'a self,
        _: &'a StorageBackend,
        pod: &'a mut Pod,
    ) -> BoxFuture<'a, rusternetes_common::Result<()>> {
        Box::pin(async move {
            if pod
                .metadata
                .annotations
                .as_ref()
                .is_some_and(|a| a.contains_key("demo.example.io/deny"))
            {
                return Err(Error::Forbidden("denied by demo plugin".into()));
            }

            Ok(())
        })
    }
}

fn setup(skip_auth: bool) -> (Router, Arc<StorageBackend>) {
    let storage = Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())));
    let widget: APIResource = serde_json::from_value(json!({
        "name":"widgets", "singularName":"widget", "namespaced":true, "kind":"Widget", "verbs":["list"]
    })).unwrap();
    let mut extensions = ApiExtensions::default();
    let mut status_resource = widget.clone();
    status_resource.name = "widgets/status".into();
    extensions.register_version(
        "demo.example.io",
        "v1",
        vec![widget.clone(), status_resource],
    );
    extensions.register_version("demo.example.io", "v1beta1", vec![widget]);
    extensions.routes = Router::new()
        .route(
            "/apis/demo.example.io/v1/widgets",
            get(|State(state): State<Arc<ApiServerState>>| async move {
                Json(json!({"skipAuth": state.skip_auth}))
            }),
        )
        .route(
            "/apis/demo.example.io/v1/namespaces/:namespace/widgets/:name/status",
            get(rusternetes_api_server::handlers::status::get_status),
        );
    extensions.admission_plugins.push(Arc::new(DenyAnnotated));

    let state = ApiServerState::new(
        storage.clone(),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        skip_auth,
    )
    .with_extensions(extensions);

    (build_router(Arc::new(state), None), storage)
}

async fn request(
    router: &Router,
    path: &str,
    accept: &str,
    pod: Option<Value>,
) -> (StatusCode, Value) {
    let req = Request::builder()
        .uri(path)
        .header("accept", accept)
        .header("content-type", "application/json")
        .method(if pod.is_some() {
            Method::POST
        } else {
            Method::GET
        })
        .body(pod.map_or_else(Body::empty, |p| Body::from(p.to_string())))
        .unwrap();
    let response = router.clone().oneshot(req).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();

    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn extension_serves_routes_and_both_discovery_formats() {
    let (router, _) = setup(true);
    let json = "application/json";
    let (_, groups) = request(&router, "/apis", json, None).await;
    assert!(groups["groups"]
        .as_array()
        .unwrap()
        .iter()
        .any(|g| g["name"] == "demo.example.io"));
    let (_, group) = request(&router, "/apis/demo.example.io", json, None).await;
    assert_eq!(
        group["preferredVersion"]["groupVersion"],
        "demo.example.io/v1"
    );
    assert_eq!(
        group["versions"][1]["groupVersion"],
        "demo.example.io/v1beta1"
    );
    let (_, version) = request(&router, "/apis/demo.example.io/v1", json, None).await;
    assert_eq!(version["resources"][0]["name"], "widgets");

    let (_, aggregated) = request(
        &router,
        "/apis",
        "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList",
        None,
    )
    .await;
    let group = aggregated["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["metadata"]["name"] == "demo.example.io")
        .unwrap();
    let widget = &group["versions"][0]["resources"][0];
    assert_eq!(widget["resource"], "widgets");
    assert_eq!(widget["responseKind"]["kind"], "Widget");
    assert_eq!(widget["scope"], "Namespaced");
    assert_eq!(widget["subresources"][0]["subresource"], "status");
    assert_eq!(group["versions"][1]["version"], "v1beta1");

    let path = "/apis/demo.example.io/v1/widgets";
    assert_eq!(
        request(&router, path, json, None).await,
        (StatusCode::OK, json!({"skipAuth":true}))
    );
    let (secured, _) = setup(false);
    let invalid_token = Request::builder()
        .uri(path)
        .header("authorization", "Bearer not-a-token")
        .body(Body::empty())
        .unwrap();
    let response = secured.oneshot(invalid_token).await.unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn shared_status_handler_uses_registered_type() {
    let (router, storage) = setup(true);
    let widget = json!({"metadata":{"name":"one","namespace":"default"},"status":{"ready":true}});
    storage
        .create("/registry/widgets/default/one", &widget)
        .await
        .unwrap();

    let (status, body) = request(
        &router,
        "/apis/demo.example.io/v1/namespaces/default/widgets/one/status",
        "application/json",
        None,
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["apiVersion"], "demo.example.io/v1");
    assert_eq!(body["kind"], "Widget");
    assert_eq!(body["status"]["ready"], true);
}

#[tokio::test]
async fn extension_can_reject_pod_before_storage() {
    let (router, storage) = setup(true);
    let mut pod = json!({"apiVersion":"v1","kind":"Pod","metadata":{"name":"probe","annotations":{"demo.example.io/deny":"true"}},
        "spec":{"containers":[{"name":"app","image":"example/app"}]}});
    let path = "/api/v1/namespaces/default/pods";
    let (status, body) = request(&router, path, "application/json", Some(pod.clone())).await;

    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(body["message"]
        .as_str()
        .unwrap()
        .contains("denied by demo plugin"));
    assert!(storage
        .list::<Pod>("/registry/pods/default/")
        .await
        .unwrap()
        .is_empty());

    pod["metadata"]["annotations"] = json!({});
    assert_eq!(
        request(&router, path, "application/json", Some(pod))
            .await
            .0,
        StatusCode::CREATED
    );
}

#[tokio::test]
async fn service_account_token_admission_injects_projected_credentials() {
    let storage = MemoryStorage::new();
    let mut pod: Pod = serde_json::from_value(json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": "worker-0", "namespace": "apps"},
        "spec": {"containers": [{"name": "app", "image": "example/app"}]}
    }))
    .unwrap();

    ServiceAccountTokenAdmission
        .admit_pod(&storage, &mut pod)
        .await
        .unwrap();

    let spec = pod.spec.unwrap();
    assert_eq!(spec.service_account_name.as_deref(), Some("default"));
    assert!(spec
        .volumes
        .unwrap_or_default()
        .iter()
        .any(|v| v.name == "kube-api-access" && v.projected.is_some()));
    assert!(spec.containers[0]
        .volume_mounts
        .as_ref()
        .unwrap()
        .iter()
        .any(|m| m.mount_path == "/var/run/secrets/kubernetes.io/serviceaccount"));
}

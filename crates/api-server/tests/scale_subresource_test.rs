//! The /scale subresource changes the parent's spec.replicas: it must bump
//! metadata.generation like any spec change, and honor a resourceVersion
//! precondition like any update.

use axum::{body::Body, http::Request};
use rusternetes_api_server::{router::build_router, state::ApiServerState};
use rusternetes_common::auth::TokenManager;
use rusternetes_common::authz::AlwaysAllowAuthorizer;
use rusternetes_common::observability::MetricsRegistry;
use rusternetes_storage::{build_key, memory::MemoryStorage, Storage, StorageBackend};
use serde_json::{json, Value};
use std::sync::Arc;
use tower::ServiceExt;

const SCALE: &str = "/apis/apps/v1/namespaces/default/deployments/web/scale";

async fn setup() -> (Arc<MemoryStorage>, Arc<ApiServerState>) {
    let mem = Arc::new(MemoryStorage::new());
    let deployment = json!({
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        // MemoryStorage keeps the resourceVersion it is given and does not bump it.
        "metadata": {"name": "web", "namespace": "default", "generation": 1, "resourceVersion": "5"},
        "spec": {
            "replicas": 2,
            "selector": {"matchLabels": {"app": "web"}},
            "template": {
                "metadata": {"labels": {"app": "web"}},
                "spec": {"containers": [{"name": "app", "image": "nginx"}]}
            }
        }
    });
    mem.create(&deployment_key(), &deployment).await.unwrap();
    let state = Arc::new(ApiServerState::new(
        Arc::new(StorageBackend::Memory(mem.clone())),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    ));
    (mem, state)
}

fn deployment_key() -> String {
    build_key("deployments", Some("default"), "web")
}

async fn send(state: &Arc<ApiServerState>, method: &str, body: Value) -> (u16, Value) {
    let content_type = if method == "PATCH" {
        "application/merge-patch+json"
    } else {
        "application/json"
    };
    let request = Request::builder()
        .method(method)
        .uri(SCALE)
        .header("content-type", content_type)
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();
    let response = build_router(state.clone(), None)
        .oneshot(request)
        .await
        .unwrap();
    let status = response.status().as_u16();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn stored(mem: &MemoryStorage) -> (i64, i64, String) {
    let d: Value = mem.get(&deployment_key()).await.unwrap();
    (
        d["spec"]["replicas"].as_i64().unwrap(),
        d["metadata"]["generation"].as_i64().unwrap(),
        d["metadata"]["resourceVersion"]
            .as_str()
            .unwrap()
            .to_string(),
    )
}

fn scale(replicas: i32, resource_version: Option<&str>) -> Value {
    let mut metadata = json!({"name": "web", "namespace": "default"});
    if let Some(rv) = resource_version {
        metadata["resourceVersion"] = json!(rv);
    }
    json!({
        "apiVersion": "autoscaling/v1",
        "kind": "Scale",
        "metadata": metadata,
        "spec": {"replicas": replicas},
        "status": {"replicas": 2}
    })
}

#[tokio::test]
async fn scaling_bumps_generation_only_when_replicas_change() {
    let (mem, state) = setup().await;

    let (status, _) = send(&state, "PATCH", json!({"spec": {"replicas": 3}})).await;
    assert_eq!(status, 200);
    let (replicas, generation, _) = stored(&mem).await;
    assert_eq!((replicas, generation), (3, 2));

    let (status, _) = send(&state, "PATCH", json!({"spec": {"replicas": 3}})).await;
    assert_eq!(status, 200);
    assert_eq!(stored(&mem).await.1, 2, "same replicas: no spec change");

    let (status, _) = send(&state, "PUT", scale(4, None)).await;
    assert_eq!(status, 200);
    let (replicas, generation, _) = stored(&mem).await;
    assert_eq!((replicas, generation), (4, 3));
}

#[tokio::test]
async fn scale_put_honors_the_resource_version_precondition() {
    let (mem, state) = setup().await;
    let (_, _, current) = stored(&mem).await;

    let (status, body) = send(&state, "PUT", scale(5, Some("1"))).await;
    assert_eq!(status, 409, "{body}");
    assert_eq!(stored(&mem).await.0, 2, "a rejected scale changes nothing");

    let (status, _) = send(&state, "PUT", scale(5, Some(&current))).await;
    assert_eq!(status, 200);
    assert_eq!(stored(&mem).await.0, 5);
}

#[tokio::test]
async fn scale_patch_honors_the_resource_version_precondition() {
    let (mem, state) = setup().await;

    let stale = json!({"metadata": {"resourceVersion": "1"}, "spec": {"replicas": 5}});
    let (status, body) = send(&state, "PATCH", stale).await;
    assert_eq!(status, 409, "{body}");
    assert_eq!(stored(&mem).await.0, 2);

    let (_, _, current) = stored(&mem).await;
    let fresh = json!({"metadata": {"resourceVersion": current}, "spec": {"replicas": 5}});
    let (status, _) = send(&state, "PATCH", fresh).await;
    assert_eq!(status, 200);
    assert_eq!(stored(&mem).await.0, 5);
}

#[tokio::test]
async fn scale_put_needs_only_the_name_and_spec() {
    // Like upstream: kind and apiVersion come from the URL, namespace from the
    // path, and status is ignored on update.
    let (mem, state) = setup().await;

    let minimal = json!({"metadata": {"name": "web"}, "spec": {"replicas": 3}});
    let (status, body) = send(&state, "PUT", minimal).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["kind"], "Scale");
    assert_eq!(body["spec"]["replicas"], 3);
    assert_eq!(stored(&mem).await.0, 3);
}

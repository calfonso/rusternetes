use axum::{
    body::{to_bytes, Body},
    http::{Method, Request, StatusCode},
    Router,
};
use rusternetes_api_server::{router::build_router, state::ApiServerState};
use rusternetes_common::{
    auth::TokenManager, authz::AlwaysAllowAuthorizer, observability::MetricsRegistry,
};
use rusternetes_storage::{memory::MemoryStorage, StorageBackend};
use serde_json::{json, Value};
use std::sync::Arc;
use tower::ServiceExt;

const BASE_PATH: &str = "/apis/storagemigration.k8s.io/v1/storageversionmigrations";

fn setup() -> Router {
    let storage = Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())));
    let state = ApiServerState::new(
        storage,
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    );

    build_router(Arc::new(state), None)
}

async fn send(
    router: &Router,
    method: Method,
    path: &str,
    accept: &str,
    content_type: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header("accept", accept)
        .header("content-type", content_type)
        .body(body.map_or_else(Body::empty, |v| Body::from(v.to_string())))
        .unwrap();

    let resp = router.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 2 * 1024 * 1024).await.unwrap();

    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into()))
    };

    (status, json)
}

async fn get_json(router: &Router, path: &str) -> (StatusCode, Value) {
    send(
        router,
        Method::GET,
        path,
        "application/json",
        "application/json",
        None,
    )
    .await
}

async fn post_json(router: &Router, path: &str, body: Value) -> (StatusCode, Value) {
    send(
        router,
        Method::POST,
        path,
        "application/json",
        "application/json",
        Some(body),
    )
    .await
}

async fn put_json(router: &Router, path: &str, body: Value) -> (StatusCode, Value) {
    send(
        router,
        Method::PUT,
        path,
        "application/json",
        "application/json",
        Some(body),
    )
    .await
}

async fn patch_with_ct(
    router: &Router,
    path: &str,
    content_type: &str,
    body: Value,
) -> (StatusCode, Value) {
    send(
        router,
        Method::PATCH,
        path,
        "application/json",
        content_type,
        Some(body),
    )
    .await
}

async fn delete_json(router: &Router, path: &str) -> (StatusCode, Value) {
    send(
        router,
        Method::DELETE,
        path,
        "application/json",
        "application/json",
        None,
    )
    .await
}

#[tokio::test]
async fn test_discovery_advertises_storagemigration_v1() {
    let router = setup();

    let (status, api_groups) = get_json(&router, "/apis").await;
    assert_eq!(status, StatusCode::OK);

    let group = api_groups["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["name"] == "storagemigration.k8s.io")
        .expect("storagemigration.k8s.io must be advertised in /apis");
    assert_eq!(
        group["preferredVersion"]["groupVersion"],
        "storagemigration.k8s.io/v1"
    );

    let (status, single_group) = get_json(&router, "/apis/storagemigration.k8s.io").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(single_group["name"], "storagemigration.k8s.io");
    assert_eq!(
        single_group["preferredVersion"]["groupVersion"],
        "storagemigration.k8s.io/v1"
    );

    let (status, resources) = get_json(&router, "/apis/storagemigration.k8s.io/v1").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(resources["groupVersion"], "storagemigration.k8s.io/v1");

    let names: Vec<&str> = resources["resources"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| r["name"].as_str())
        .collect();
    assert!(names.contains(&"storageversionmigrations"));
    assert!(names.contains(&"storageversionmigrations/status"));

    let (status, agg) = send(
        &router,
        Method::GET,
        "/apis",
        "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList",
        "application/json",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(agg["items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|item| item["metadata"]["name"] == "storagemigration.k8s.io"));
}

#[tokio::test]
async fn test_empty_list_populates_resource_version() {
    let router = setup();

    let (status, list) = get_json(&router, BASE_PATH).await;

    assert_eq!(status, StatusCode::OK, "resp: {list}");
    assert_eq!(list["apiVersion"], "storagemigration.k8s.io/v1");
    assert_eq!(list["kind"], "StorageVersionMigrationList");
    assert_eq!(list["items"].as_array().map(Vec::len), Some(0));

    let rv = list["metadata"]["resourceVersion"]
        .as_str()
        .unwrap_or_default();
    assert!(
        !rv.is_empty(),
        "empty list must populate metadata.resourceVersion, got: {list}"
    );
}

#[tokio::test]
async fn test_storage_version_migration_crud_status_patch_and_deletecollection() {
    let router = setup();
    let name = "migrate-secrets";
    let item_url = format!("{BASE_PATH}/{name}");
    let status_url = format!("{item_url}/status");

    let initial = json!({
        "apiVersion": "storagemigration.k8s.io/v1",
        "kind": "StorageVersionMigration",
        "metadata": {
            "name": name,
            "labels": {
                "e2e-test.kubernetes.io": "storage-version-migration"
            }
        },
        "spec": {
            "resource": {
                "group": "",
                "version": "v1",
                "resource": "secrets"
            }
        }
    });

    // Dry-run create does not persist.
    let (status, dry_created) =
        post_json(&router, &format!("{BASE_PATH}?dryRun=All"), initial.clone()).await;
    assert_eq!(status, StatusCode::CREATED, "resp: {dry_created}");
    assert_eq!(get_json(&router, &item_url).await.0, StatusCode::NOT_FOUND);

    // Create and get.
    let (status, created) = post_json(&router, BASE_PATH, initial.clone()).await;
    assert_eq!(status, StatusCode::CREATED, "resp: {created}");
    assert_eq!(created["apiVersion"], "storagemigration.k8s.io/v1");
    assert_eq!(created["kind"], "StorageVersionMigration");
    assert_eq!(created["spec"]["resource"]["resource"], "secrets");

    let (status, got) = get_json(&router, &item_url).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(got["metadata"]["name"], name);

    // Update succeeds and stale resourceVersion conflicts.
    let mut to_update = got.clone();
    to_update["metadata"]["resourceVersion"] = json!("2");
    to_update["metadata"]["labels"]["test.storagemigration.example.com"] = json!("test");
    let (status, updated) = put_json(&router, &item_url, to_update).await;
    assert_eq!(status, StatusCode::OK, "resp: {updated}");
    assert_eq!(
        updated["metadata"]["labels"]["test.storagemigration.example.com"],
        "test"
    );

    let mut stale = got;
    stale["metadata"]["resourceVersion"] = json!("1");
    let (status, _) = put_json(&router, &item_url, stale).await;
    assert_eq!(status, StatusCode::CONFLICT);

    // PUT /status with arbitrary condition type ("TestCondition") and GET /status.
    let mut status_body = updated.clone();
    status_body["status"] = json!({
        "resourceVersion": "99",
        "conditions": [{
            "type": "TestCondition",
            "status": "True",
            "reason": "TestReason",
            "message": "TestMessage",
            "lastTransitionTime": "2026-01-01T00:00:00Z"
        }]
    });
    let (status, status_updated) = put_json(&router, &status_url, status_body).await;
    assert_eq!(status, StatusCode::OK, "resp: {status_updated}");
    assert_eq!(status_updated["status"]["resourceVersion"], "99");
    assert_eq!(
        status_updated["status"]["conditions"][0]["type"],
        "TestCondition"
    );

    let (status, got_status) = get_json(&router, &status_url).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        got_status["status"]["conditions"][0]["type"],
        "TestCondition"
    );

    // PATCH main resource (strategic-merge-patch) preserves existing labels and status.
    let (status, patched) = patch_with_ct(
        &router,
        &item_url,
        "application/strategic-merge-patch+json",
        json!({
            "apiVersion": "storagemigration.k8s.io/v1",
            "kind": "StorageVersionMigration",
            "metadata": {
                "name": name,
                "labels": { "patched": "true" }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "resp: {patched}");
    assert_eq!(
        patched["metadata"]["labels"]["e2e-test.kubernetes.io"],
        "storage-version-migration"
    );
    assert_eq!(patched["metadata"]["labels"]["patched"], "true");
    assert_eq!(patched["status"]["resourceVersion"], "99");

    // PATCH /status (strategic-merge-patch).
    let (status, patched_status) = patch_with_ct(
        &router,
        &status_url,
        "application/strategic-merge-patch+json",
        json!({
            "apiVersion": "storagemigration.k8s.io/v1",
            "kind": "StorageVersionMigration",
            "metadata": { "name": name },
            "status": {
                "conditions": [{
                    "type": "Succeeded",
                    "status": "True",
                    "reason": "MigrationSucceeded",
                    "message": "PatchedMessage",
                    "lastTransitionTime": "2026-01-01T00:00:00Z"
                }]
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "resp: {patched_status}");
    assert_eq!(
        patched_status["status"]["conditions"][0]["type"],
        "Succeeded"
    );
    assert_eq!(
        patched_status["status"]["conditions"][0]["message"],
        "PatchedMessage"
    );

    // LIST with labelSelector returns the matching item and populates resourceVersion.
    let selector = "labelSelector=e2e-test.kubernetes.io%3Dstorage-version-migration";
    let (status, list) = get_json(&router, &format!("{BASE_PATH}?{selector}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list["items"].as_array().unwrap().len(), 1);
    assert!(!list["metadata"]["resourceVersion"]
        .as_str()
        .unwrap_or_default()
        .is_empty());

    // DELETE single object.
    assert_eq!(delete_json(&router, &item_url).await.0, StatusCode::OK);
    assert_eq!(get_json(&router, &item_url).await.0, StatusCode::NOT_FOUND);

    // Re-create and verify DELETECOLLECTION with labelSelector.
    assert_eq!(
        post_json(&router, BASE_PATH, initial).await.0,
        StatusCode::CREATED
    );
    assert_eq!(
        delete_json(&router, &format!("{BASE_PATH}?{selector}"))
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(get_json(&router, &item_url).await.0, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn test_watch_storage_version_migrations_endpoints() {
    let router = setup();

    let (status, _) = get_json(&router, &format!("{BASE_PATH}?watch=true&timeoutSeconds=1")).await;
    assert_eq!(status, StatusCode::OK);

    let (status, _) = get_json(
        &router,
        "/apis/storagemigration.k8s.io/v1/watch/storageversionmigrations?timeoutSeconds=1",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn concurrent_migration_status_patches_retry_on_sqlite() {
    use rusternetes_storage::{build_key, RhinoStorage, Storage};

    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(StorageBackend::Sqlite(
        RhinoStorage::new(dir.path().join("migration.db").to_str().unwrap())
            .await
            .unwrap(),
    ));
    let name = "migration";
    let key = build_key("storageversionmigrations", None, name);
    let object = json!({
        "apiVersion": "storagemigration.k8s.io/v1",
        "kind": "StorageVersionMigration",
        "metadata": {"name": name, "uid": "migration-uid"},
        "spec": {"resource": {"group": "", "resource": "configmaps"}},
        "status": {"resourceVersion": "123", "conditions": []},
    });
    storage.create(&key, &object).await.unwrap();

    let app = build_router(
        Arc::new(ApiServerState::new(
            storage.clone(),
            Arc::new(TokenManager::new(b"test-secret")),
            Arc::new(AlwaysAllowAuthorizer),
            Arc::new(MetricsRegistry::new()),
            true,
        )),
        None,
    );

    let status_path = format!("{BASE_PATH}/{name}/status");
    let statuses = ["First", "Second", "Third", "Fourth"];
    let results = futures::future::join_all(statuses.map(|cond_type| {
        patch_with_ct(
            &app,
            &status_path,
            "application/json-patch+json",
            json!([{
                "op": "add",
                "path": "/status/conditions/-",
                "value": {
                    "type": cond_type,
                    "status": "True",
                    "lastTransitionTime": "2026-01-01T00:00:00Z",
                    "reason": "Test",
                    "message": "Concurrent JSON patch",
                },
            }]),
        )
    }))
    .await;

    for (status, body) in results {
        assert_eq!(status, StatusCode::OK, "{body}");
    }

    let saved: Value = storage.get(&key).await.unwrap();
    let conditions = saved["status"]["conditions"].as_array().unwrap();
    assert_eq!(conditions.len(), statuses.len());
    for cond_type in statuses {
        assert!(conditions
            .iter()
            .any(|condition| condition["type"] == cond_type));
    }
}

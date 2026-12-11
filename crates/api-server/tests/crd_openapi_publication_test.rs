use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
    Router,
};
use rusternetes_api_server::{router::build_router, state::ApiServerState};
use rusternetes_common::{
    auth::TokenManager, authz::AlwaysAllowAuthorizer, kubernetes_version,
    observability::MetricsRegistry,
};
use rusternetes_storage::{build_key, memory::MemoryStorage, Storage, StorageBackend};
use serde_json::{json, Value};
use std::sync::Arc;
use tower::ServiceExt;

const CRDS: &str = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";

fn router_with_storage() -> (Arc<MemoryStorage>, Router) {
    let storage = Arc::new(MemoryStorage::new());
    let app = build_router(
        Arc::new(ApiServerState::new(
            Arc::new(StorageBackend::Memory(storage.clone())),
            Arc::new(TokenManager::new(b"test-secret")),
            Arc::new(AlwaysAllowAuthorizer),
            Arc::new(MetricsRegistry::new()),
            true,
        )),
        None,
    );

    (storage, app)
}

async fn send(app: &Router, method: &str, uri: &str, body: Value) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(if body.is_null() {
            String::new()
        } else {
            body.to_string()
        }))
        .unwrap();

    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();

    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

fn widget_crd() -> Value {
    json!({
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "CustomResourceDefinition",
        "metadata": { "name": "widgets.mygroup.example.com" },
        "spec": {
            "group": "mygroup.example.com",
            "scope": "Namespaced",
            "names": {
                "plural": "widgets",
                "singular": "widget",
                "kind": "Widget"
            },
            "versions": [{
                "name": "v1",
                "served": true,
                "storage": true,
                "schema": {
                    "openAPIV3Schema": {
                        "type": "object",
                        "properties": {
                            "spec": {
                                "type": "object",
                                "properties": {
                                    "color": { "type": "string" }
                                }
                            }
                        }
                    }
                }
            }]
        }
    })
}

#[tokio::test]
async fn version_and_openapi_report_workspace_version() {
    let (_, app) = router_with_storage();

    let (status, version) = send(&app, "GET", "/version", Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(version["major"], kubernetes_version::MAJOR);
    assert_eq!(version["minor"], kubernetes_version::MINOR);
    assert_eq!(version["gitVersion"], kubernetes_version::GIT_VERSION);

    for path in ["/openapi/v2", "/openapi/v3/api/v1"] {
        let (status, spec) = send(&app, "GET", path, Value::Null).await;
        assert_eq!(status, StatusCode::OK, "{path}: {spec}");
        assert_eq!(
            spec["info"]["version"],
            kubernetes_version::GIT_VERSION,
            "{path}"
        );
    }
}

#[tokio::test]
async fn crd_openapi_metadata_ref_exposes_standard_fields() {
    let (_, app) = router_with_storage();

    let (status, crd) = send(&app, "POST", CRDS, widget_crd()).await;
    assert_eq!(status, StatusCode::CREATED, "{crd}");

    let (status, index) = send(&app, "GET", "/openapi/v3", Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        index["paths"]["apis/mygroup.example.com/v1"]["serverRelativeURL"],
        "/openapi/v3/apis/mygroup.example.com/v1"
    );

    for (url, schemas) in [
        ("/openapi/v2", "/definitions"),
        (
            "/openapi/v3/apis/mygroup.example.com/v1",
            "/components/schemas",
        ),
    ] {
        let (status, doc) = send(&app, "GET", url, Value::Null).await;
        assert_eq!(status, StatusCode::OK);

        if url == "/openapi/v2" {
            assert_eq!(doc["info"]["version"], kubernetes_version::GIT_VERSION);
        }

        let metadata = &doc.pointer(schemas).unwrap()["com.example.mygroup.v1.Widget"]
            ["properties"]["metadata"];
        let reference = metadata["$ref"].as_str().unwrap();
        assert_eq!(
            reference,
            format!("#{schemas}/io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta")
        );
        assert!(metadata["description"]
            .as_str()
            .unwrap()
            .starts_with("Standard object's metadata"));

        let object_meta = doc.pointer(&reference[1..]).unwrap();
        if schemas == "/components/schemas" {
            assert!(object_meta["description"]
                .as_str()
                .unwrap()
                .starts_with("Standard object's metadata"));
        }

        for (name, field_type) in [
            ("creationTimestamp", "string"),
            ("name", "string"),
            ("namespace", "string"),
            ("generateName", "string"),
            ("uid", "string"),
            ("resourceVersion", "string"),
            ("generation", "integer"),
            ("deletionTimestamp", "string"),
            ("deletionGracePeriodSeconds", "integer"),
            ("labels", "object"),
            ("annotations", "object"),
            ("ownerReferences", "array"),
            ("finalizers", "array"),
            ("managedFields", "array"),
        ] {
            let field = &object_meta["properties"][name];
            assert_eq!(field["type"], field_type, "{url}: {name}");
            assert!(
                !field["description"].as_str().unwrap().is_empty(),
                "{url}: {name}"
            );
        }

        let owner_ref = object_meta["properties"]["ownerReferences"]["items"]["$ref"]
            .as_str()
            .unwrap();
        assert!(doc.pointer(&owner_ref[1..]).is_some(), "{url}: {owner_ref}");
    }
}

#[tokio::test]
async fn crd_openapi_handles_deep_group_name_and_null_schema() {
    let (storage, app) = router_with_storage();
    let group = "g1.g2.g3.g4.g5.g6.g7.g8.g9.g10.example.com";
    let crd_name = format!("items.{group}");
    let key = build_key("customresourcedefinitions", None, &crd_name);

    let crd = json!({
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "CustomResourceDefinition",
        "metadata": { "name": crd_name },
        "spec": {
            "group": group,
            "scope": "Namespaced",
            "names": {
                "plural": "items",
                "kind": "DeepItem"
            },
            "versions": [{
                "name": "v1",
                "served": true,
                "storage": true,
                "schema": { "openAPIV3Schema": null }
            }]
        }
    });
    storage.create(&key, &crd).await.unwrap();

    let expected_key = "com.example.g10.g9.g8.g7.g6.g5.g4.g3.g2.g1.v1.DeepItem";
    let v3_url = format!("/openapi/v3/apis/{group}/v1");

    for (url, schemas) in [
        ("/openapi/v2", "/definitions"),
        (v3_url.as_str(), "/components/schemas"),
    ] {
        let (status, doc) = send(&app, "GET", url, Value::Null).await;
        assert_eq!(status, StatusCode::OK, "{url}");

        let def = &doc.pointer(schemas).unwrap()[expected_key];
        assert_eq!(def["type"], "object", "{url}: {def}");
        assert_eq!(
            def["properties"]["metadata"]["$ref"],
            format!("#{schemas}/io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta"),
            "{url}"
        );
    }
}

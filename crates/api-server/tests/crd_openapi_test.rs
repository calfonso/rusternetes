use axum::{
    body::{to_bytes, Body, Bytes},
    http::{Request, StatusCode},
    Router,
};
use futures::{Stream, StreamExt};
use rusternetes_api_server::{router::build_router, state::ApiServerState};
use rusternetes_common::{
    auth::TokenManager, authz::AlwaysAllowAuthorizer, observability::MetricsRegistry,
};
use rusternetes_storage::{memory::MemoryStorage, StorageBackend};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use tower::ServiceExt;

const CRDS: &str = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";

fn router() -> Router {
    build_router(
        Arc::new(ApiServerState::new(
            Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new()))),
            Arc::new(TokenManager::new(b"test-secret")),
            Arc::new(AlwaysAllowAuthorizer),
            Arc::new(MetricsRegistry::new()),
            true,
        )),
        None,
    )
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

async fn expect_watch_event(
    watch: &mut (impl Stream<Item = Result<Bytes, axum::Error>> + Unpin),
    event_type: &str,
    resource_name: &str,
) {
    let data = tokio::time::timeout(Duration::from_secs(1), watch.next())
        .await
        .expect("watch should receive the event")
        .unwrap()
        .unwrap();

    let event: Value = serde_json::from_slice(&data).unwrap();
    assert_eq!(event["type"], event_type);
    assert_eq!(event["object"]["metadata"]["name"], resource_name);
}

// The field_validation.go noxu schema, in the JSON shape produced by
// the API server's protobuf decoder for client-go's v1 CRD requests.
fn noxu() -> Value {
    let mut root = json!({
        "type": "object",
        "properties": {"spec": {
            "type": "object",
            "properties": {
                "foo": {"type": "string"},
                "cronSpec": {
                    "type": "string",
                    "pattern": r"^(\d+|\*)(/\d+)?(\s+(\d+|\*)(/\d+)?){4}$"
                },
                "ports": {
                    "type": "array",
                    "x-kubernetes-list-map-keys": ["containerPort", "protocol"],
                    "x-kubernetes-list-type": "map",
                    "items": {"schema": {
                        "type": "object",
                        "required": ["containerPort", "protocol"],
                        "properties": {
                            "containerPort": {"type": "integer", "format": "int32"},
                            "hostIP": {"type": "string"},
                            "hostPort": {"type": "integer", "format": "int32"},
                            "name": {"type": "string"},
                            "protocol": {"type": "string"}
                        }
                    }}
                }
            }
        }}
    });

    for pointer in ["", "/properties/spec", "/properties/spec/properties/foo"] {
        let fields = root.pointer_mut(pointer).unwrap().as_object_mut().unwrap();
        for key in ["id", "$schema", "description", "format", "pattern", "title"] {
            fields.entry(key).or_insert(json!(""));
        }
        for key in [
            "exclusiveMaximum",
            "exclusiveMinimum",
            "uniqueItems",
            "nullable",
            "x-kubernetes-embedded-resource",
            "x-kubernetes-int-or-string",
        ] {
            fields.insert(key.to_string(), json!(false));
        }
    }

    json!({
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "CustomResourceDefinition",
        "metadata": {"name": "noxus.mygroup.example.com", "uid": ""},
        "status": {"acceptedNames": {}},
        "spec": {
            "group": "mygroup.example.com",
            "scope": "Cluster",
            "names": {"plural": "noxus", "singular": "noxu", "kind": "WishIHadChosenNoxu"},
            "versions": [
                {"name": "v1beta1", "served": true, "storage": false,
                    "subresources": {"status": {}}, "schema": {"openAPIV3Schema": root}},
                {"name": "v1", "served": true, "storage": true,
                    "subresources": {"status": {}}, "schema": {"openAPIV3Schema": root}}
            ]
        }
    })
}

#[tokio::test]
async fn noxu_is_discoverable_and_published_immediately_after_strict_create() {
    let app = router();
    let uri = format!("{CRDS}?fieldValidation=Strict");

    let (status, crd) = send(&app, "POST", &uri, noxu()).await;
    assert_eq!(status, StatusCode::CREATED, "{crd}");
    assert_ne!(crd["metadata"]["uid"], "");
    for condition in ["Established", "NamesAccepted"] {
        assert!(crd["status"]["conditions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["type"] == condition && c["status"] == "True"));
    }

    let gv = "/apis/mygroup.example.com/v1";
    let (status, discovery) = send(&app, "GET", gv, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{discovery}");
    for resource in ["noxus", "noxus/status"] {
        assert!(discovery["resources"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["name"] == resource));
    }

    let (_, index) = send(&app, "GET", "/openapi/v3", Value::Null).await;
    let v3 = index["paths"][&gv[1..]]["serverRelativeURL"]
        .as_str()
        .unwrap();
    for (url, is_v3) in [(v3, true), ("/openapi/v2", false)] {
        let (status, doc) = send(&app, "GET", url, Value::Null).await;
        assert_eq!(status, StatusCode::OK, "{url}");
        let key = "com.example.mygroup.v1.WishIHadChosenNoxu";
        let schema = if is_v3 {
            &doc["components"]["schemas"][key]
        } else {
            &doc["definitions"][key]
        };
        assert_eq!(
            schema["properties"]["spec"]["properties"]["ports"]["items"]["properties"]
                ["containerPort"]["format"],
            "int32",
            "{url}: {schema}"
        );
    }

    let resources = format!("{gv}/noxus");
    let watch_uri = format!("{resources}?watch=true&timeoutSeconds=2");
    let request = Request::get(watch_uri).body(Body::empty()).unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut watch = response.into_body().into_data_stream();

    let resource = json!({
        "apiVersion": "mygroup.example.com/v1", "kind": "WishIHadChosenNoxu",
        "metadata": {"name": "mytest", "uid": ""},
        "spec": {"foo": "foo1", "cronSpec": "* * * * */5",
            "ports": [{"containerPort": 8080, "protocol": "TCP"}]}
    });
    let (status, created) = send(
        &app,
        "POST",
        &format!("{resources}?fieldValidation=Strict"),
        resource,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");

    let item = format!("{resources}/mytest");
    let (status, mut fetched) = send(&app, "GET", &item, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(fetched["spec"]["foo"], "foo1");
    assert_eq!(fetched["spec"]["ports"][0]["containerPort"], 8080);

    expect_watch_event(&mut watch, "ADDED", "mytest").await;

    fetched["spec"]["foo"] = json!("foo2");
    let (status, updated) = send(&app, "PUT", &item, fetched).await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["spec"]["foo"], "foo2");
    expect_watch_event(&mut watch, "MODIFIED", "mytest").await;

    let (status, response) = send(&app, "DELETE", &item, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{response}");
    expect_watch_event(&mut watch, "DELETED", "mytest").await;
}

#[tokio::test]
async fn strict_create_still_rejects_unknown_and_duplicate_schema_fields() {
    let app = router();
    let uri = format!("{CRDS}?fieldValidation=Strict");
    let mut crd = noxu();
    let schema = &mut crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"];
    schema["properties"]["spec"]["properties"]["typo"] = json!({"misspelled": null});

    let (status, error) = send(&app, "POST", &uri, crd).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    assert!(error["message"]
        .as_str()
        .unwrap()
        .contains("properties.typo.misspelled"));

    let request = Request::post(uri.as_str())
        .header("content-type", "application/json")
        .body(Body::from(noxu().to_string().replace(
            r#""containerPort":{"format":"int32""#,
            r#""containerPort":{"format":"wrong","format":"int32""#,
        )))
        .unwrap();
    let response = app.oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let error: Value = serde_json::from_slice(&body).unwrap();
    assert!(error["message"]
        .as_str()
        .unwrap()
        .contains("duplicate field"));
}

#[tokio::test]
async fn crontab_served_versions_disappear_from_openapi_after_update() {
    let app = router();
    let group = "stable.example.com";
    let name = "crontabs.stable.example.com";
    let mut crd = noxu();
    crd["metadata"]["name"] = json!(name);
    crd["spec"]["group"] = json!(group);
    crd["spec"]["scope"] = json!("Namespaced");
    crd["spec"]["names"] = json!({"plural": "crontabs", "singular": "crontab", "kind": "CronTab"});
    let version = &mut crd["spec"]["versions"][1];
    version["subresources"]["scale"] = json!({
        "specReplicasPath": ".spec.replicas",
        "statusReplicasPath": ".status.replicas"
    });
    version["schema"]["openAPIV3Schema"] = json!({
        "description": "CronTab runs a cron job",
        "type": "object",
        "properties": {
            "spec": {"type": "object", "properties": {
                "cronSpec": {"type": "string"},
                "image": {"type": "string"},
                "replicas": {"type": "integer"}
            }},
            "status": {"type": "object", "properties": {
                "replicas": {"type": "integer"}
            }}
        }
    });

    let (status, mut crd) = send(&app, "POST", CRDS, crd).await;
    assert_eq!(status, StatusCode::CREATED, "{crd}");
    let (_, discovery) = send(&app, "GET", "/apis/stable.example.com/v1", Value::Null).await;
    assert!(discovery["resources"]
        .as_array()
        .unwrap()
        .iter()
        .any(|r| r["name"] == "crontabs/scale"));

    let resources = "/apis/stable.example.com/v1/namespaces/default/crontabs";
    let (status, created) = send(
        &app,
        "POST",
        resources,
        json!({
            "apiVersion": "stable.example.com/v1",
            "kind": "CronTab",
            "metadata": {"name": "demo"},
            "spec": {"replicas": 3}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");

    let scale_path = format!("{resources}/demo/scale");
    let (status, mut scale) = send(&app, "GET", &scale_path, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{scale}");
    assert_eq!(scale["spec"]["replicas"], 3);

    scale["spec"]["replicas"] = json!(5);
    let (status, updated) = send(&app, "PUT", &scale_path, scale).await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["spec"]["replicas"], 5);

    let (_, resource) = send(&app, "GET", &format!("{resources}/demo"), Value::Null).await;
    assert_eq!(resource["spec"], json!({"replicas": 5}));

    let old_definition = "com.example.stable.v1beta1.CronTab";
    let (_, v2) = send(&app, "GET", "/openapi/v2", Value::Null).await;
    assert!(v2["definitions"][old_definition].is_object());

    crd["spec"]["versions"][0]["served"] = json!(false);
    let (status, updated) = send(&app, "PUT", &format!("{CRDS}/{name}"), crd).await;
    assert_eq!(status, StatusCode::OK, "{updated}");

    let (_, index) = send(&app, "GET", "/openapi/v3", Value::Null).await;
    assert!(!index["paths"]["apis/stable.example.com/v1"].is_null());
    assert!(index["paths"]["apis/stable.example.com/v1beta1"].is_null());
    let (_, v2) = send(&app, "GET", "/openapi/v2", Value::Null).await;
    assert!(v2["definitions"][old_definition].is_null());
    assert_eq!(
        v2["definitions"]["com.example.stable.v1.CronTab"]["description"],
        "CronTab runs a cron job"
    );
}

#[tokio::test]
async fn strict_crd_schema_reaches_the_validating_webhook() {
    let app = router();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let webhook = Router::new().route(
        "/",
        axum::routing::post(|axum::Json(review): axum::Json<Value>| async move {
            assert_eq!(
                review["request"]["object"]["metadata"]["labels"]["unwanted"],
                "true"
            );
            axum::Json(json!({
                "apiVersion": "admission.k8s.io/v1",
                "kind": "AdmissionReview",
                "response": {
                    "uid": review["request"]["uid"],
                    "allowed": false,
                    "status": {"message": "the crd contains unwanted label"}
                }
            }))
        }),
    );
    let task = tokio::spawn(async move { axum::serve(listener, webhook).await.unwrap() });
    let config = json!({
        "apiVersion": "admissionregistration.k8s.io/v1",
        "kind": "ValidatingWebhookConfiguration",
        "metadata": {"name": "deny-unwanted-label"},
        "webhooks": [{
            "name": "crd-validation.example.com",
            "clientConfig": {"url": url},
            "admissionReviewVersions": ["v1"],
            "sideEffects": "None",
            "rules": [{
                "operations": ["CREATE"],
                "apiGroups": ["apiextensions.k8s.io"],
                "apiVersions": ["v1"],
                "resources": ["customresourcedefinitions"]
            }]
        }]
    });
    let (status, response) = send(
        &app,
        "POST",
        "/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations",
        config,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{response}");
    let mut crd = noxu();
    crd["metadata"]["labels"] = json!({"unwanted": "true"});

    let (status, response) =
        send(&app, "POST", &format!("{CRDS}?fieldValidation=Strict"), crd).await;
    task.abort();

    assert_eq!(status, StatusCode::FORBIDDEN, "{response}");
    assert!(response["message"]
        .as_str()
        .unwrap()
        .contains("the crd contains unwanted label"));
    let (_, discovery) = send(&app, "GET", "/apis/mygroup.example.com/v1", Value::Null).await;
    assert_eq!(discovery["resources"], json!([]));
}

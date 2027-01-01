//! kubectl asks for a Table on every get. The node list and a get by name
//! return the resource's own columns; without the Table Accept header they
//! return the object.

use axum::{body::Body, http::Request};
use rusternetes_api_server::{router::build_router, state::ApiServerState};
use rusternetes_common::auth::TokenManager;
use rusternetes_common::authz::AlwaysAllowAuthorizer;
use rusternetes_common::observability::MetricsRegistry;
use rusternetes_storage::{build_key, memory::MemoryStorage, Storage, StorageBackend};
use serde_json::{json, Value};
use std::sync::Arc;
use tower::ServiceExt;

const KUBECTL_ACCEPT: &str =
    "application/json;as=Table;v=v1;g=meta.k8s.io,application/json;as=Table;v=v1beta1;g=meta.k8s.io,application/json";

async fn setup() -> Arc<ApiServerState> {
    let mem = Arc::new(MemoryStorage::new());
    let objects = [
        (
            build_key("nodes", None, "node-1"),
            json!({
                "apiVersion": "v1", "kind": "Node",
                "metadata": {"name": "node-1", "resourceVersion": "7"},
                "status": {
                    "conditions": [{"type": "Ready", "status": "True"}],
                    "nodeInfo": {"kubeletVersion": "v1.37.2"}
                }
            }),
        ),
        (
            build_key("pods", Some("default"), "web"),
            json!({
                "apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": "web", "namespace": "default", "resourceVersion": "8"},
                "spec": {"containers": [{"name": "app", "image": "nginx"}]},
                "status": {"phase": "Running"}
            }),
        ),
        (
            build_key("services", Some("default"), "web"),
            json!({
                "apiVersion": "v1", "kind": "Service",
                "metadata": {"name": "web", "namespace": "default", "resourceVersion": "9"},
                "spec": {"type": "ClusterIP", "clusterIP": "10.96.0.20",
                    "ports": [{"port": 80, "protocol": "TCP"}]}
            }),
        ),
        (
            build_key("deployments", Some("default"), "web"),
            json!({
                "apiVersion": "apps/v1", "kind": "Deployment",
                "metadata": {"name": "web", "namespace": "default", "resourceVersion": "10"},
                "spec": {
                    "replicas": 1,
                    "selector": {"matchLabels": {"app": "web"}},
                    "template": {
                        "metadata": {"labels": {"app": "web"}},
                        "spec": {"containers": [{"name": "app", "image": "nginx"}]}
                    }
                }
            }),
        ),
    ];
    for (key, object) in objects {
        mem.create(&key, &object).await.unwrap();
    }
    Arc::new(ApiServerState::new(
        Arc::new(StorageBackend::Memory(mem)),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    ))
}

async fn get(state: &Arc<ApiServerState>, uri: &str, accept: &str) -> Value {
    let request = Request::builder()
        .uri(uri)
        .header("accept", accept)
        .body(Body::empty())
        .unwrap();
    let response = build_router(state.clone(), None)
        .oneshot(request)
        .await
        .unwrap();
    assert_eq!(response.status(), 200, "GET {uri}");
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

fn columns(table: &Value) -> Vec<&str> {
    table["columnDefinitions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["priority"] == 0)
        .map(|c| c["name"].as_str().unwrap())
        .collect()
}

#[tokio::test]
async fn node_list_is_a_table_with_node_columns() {
    let state = setup().await;
    let table = get(&state, "/api/v1/nodes", KUBECTL_ACCEPT).await;
    assert_eq!(table["kind"], "Table");
    assert_eq!(
        columns(&table),
        ["NAME", "STATUS", "ROLES", "AGE", "VERSION"]
    );
    let cells = &table["rows"][0]["cells"];
    assert_eq!(
        (&cells[0], &cells[1], &cells[4]),
        (&json!("node-1"), &json!("Ready"), &json!("v1.37.2"))
    );
}

#[tokio::test]
async fn get_by_name_is_a_one_row_table() {
    let state = setup().await;
    let cases = [
        ("/api/v1/nodes/node-1", "STATUS", "7"),
        ("/api/v1/namespaces/default/pods/web", "READY", "8"),
        ("/api/v1/namespaces/default/services/web", "TYPE", "9"),
        (
            "/apis/apps/v1/namespaces/default/deployments/web",
            "READY",
            "10",
        ),
    ];
    for (uri, second_column, resource_version) in cases {
        let table = get(&state, uri, KUBECTL_ACCEPT).await;
        assert_eq!(table["kind"], "Table", "{uri}");
        assert_eq!(columns(&table)[1], second_column, "{uri}");
        assert_eq!(table["rows"].as_array().unwrap().len(), 1, "{uri}");
        assert_eq!(
            table["metadata"]["resourceVersion"], resource_version,
            "{uri}"
        );
    }
}

#[tokio::test]
async fn get_by_name_without_table_accept_returns_the_object() {
    let state = setup().await;
    let pod = get(
        &state,
        "/api/v1/namespaces/default/pods/web",
        "application/json",
    )
    .await;
    assert_eq!(pod["kind"], "Pod");
    let node = get(&state, "/api/v1/nodes/node-1", "application/json").await;
    assert_eq!(node["kind"], "Node");
}

#[tokio::test]
async fn a_custom_resource_has_the_columns_of_its_crd() {
    let state = setup().await;
    let crd = json!({
        "apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
        "metadata": {"name": "widgets.example.com"},
        "spec": {
            "group": "example.com", "scope": "Namespaced",
            "names": {"plural": "widgets", "singular": "widget", "kind": "Widget", "listKind": "WidgetList"},
            "versions": [{
                "name": "v1", "served": true, "storage": true,
                "schema": {"openAPIV3Schema": {"type": "object", "x-kubernetes-preserve-unknown-fields": true}},
                "additionalPrinterColumns": [
                    {"name": "Size", "type": "integer", "jsonPath": ".spec.size"},
                    {"name": "Ready", "type": "string",
                        "jsonPath": ".status.conditions[?(@.type==\"Ready\")].status"},
                    {"name": "Color", "type": "string", "jsonPath": ".spec.color", "priority": 1}
                ]
            }]
        }
    });
    let widgets = [json!({"size": 3, "color": "red"}), json!({"color": "blue"})];
    state
        .storage
        .create(
            &build_key("customresourcedefinitions", None, "widgets.example.com"),
            &crd,
        )
        .await
        .unwrap();
    for (name, spec) in ["a", "b"].iter().zip(widgets) {
        let widget = json!({
            "apiVersion": "example.com/v1", "kind": "Widget",
            "metadata": {"name": name, "namespace": "default"},
            "spec": spec,
            "status": {"conditions": [{"type": "Ready", "status": "True"}]}
        });
        state
            .storage
            .create(
                &build_key("example_com_widgets", Some("default"), name),
                &widget,
            )
            .await
            .unwrap();
    }

    let uri = "/apis/example.com/v1/namespaces/default/widgets";
    let table = get(&state, uri, KUBECTL_ACCEPT).await;
    assert_eq!(table["kind"], "Table");
    assert_eq!(columns(&table), ["Name", "Size", "Ready"]);
    assert_eq!(table["columnDefinitions"][3]["priority"], 1);
    let rows = table["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    let row = |name: &str| rows.iter().find(|row| row["cells"][0] == name).unwrap();
    assert_eq!(row("a")["cells"], json!(["a", 3, "True", "red"]));
    assert_eq!(row("b")["cells"], json!(["b", null, "True", "blue"]));
    assert_eq!(row("a")["object"]["metadata"]["name"], "a");

    let table = get(&state, &format!("{uri}/a"), KUBECTL_ACCEPT).await;
    assert_eq!(table["rows"][0]["cells"], json!(["a", 3, "True", "red"]));
    let object = get(&state, &format!("{uri}/a"), "application/json").await;
    assert_eq!(object["kind"], "Widget");
}

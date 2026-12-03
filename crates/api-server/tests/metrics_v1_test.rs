use axum::{
    body::Body,
    http::{Method, Request, StatusCode},
    Router,
};
use chrono::Utc;
use rusternetes_api_server::{router::build_router, state::ApiServerState};
use rusternetes_common::{
    auth::TokenManager,
    authz::AlwaysAllowAuthorizer,
    observability::MetricsRegistry,
    resources::{
        Container, Namespace, Node, NodeMetrics, NodeMetricsMetadata, NodeSpec, Pod, PodSpec,
    },
    types::{ObjectMeta, TypeMeta},
};
use rusternetes_storage::{build_key, memory::MemoryStorage, Storage, StorageBackend};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;
use tower::ServiceExt;

fn setup() -> (Router, Arc<StorageBackend>) {
    let storage = Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())));
    let state = ApiServerState::new(
        storage.clone(),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    );

    (build_router(Arc::new(state), None), storage)
}

async fn get_with_accept(router: &Router, path: &str, accept: &str) -> (StatusCode, Value) {
    let req = Request::builder()
        .method(Method::GET)
        .uri(path)
        .header("accept", accept)
        .body(Body::empty())
        .unwrap();

    let resp = router.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 2 * 1024 * 1024)
        .await
        .unwrap();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into()))
    };

    (status, json)
}

async fn get_json(router: &Router, path: &str) -> (StatusCode, Value) {
    get_with_accept(router, path, "application/json").await
}

#[tokio::test]
async fn test_metrics_v1_discovery_endpoints() {
    let (router, _) = setup();

    // Legacy /apis discovery advertises v1 as preferred alongside v1beta1
    let (status, apis) = get_json(&router, "/apis").await;
    assert_eq!(status, StatusCode::OK);

    let metrics_group = apis["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["name"] == "metrics.k8s.io")
        .expect("metrics.k8s.io must be present in /apis");
    assert_eq!(
        metrics_group["preferredVersion"]["groupVersion"],
        "metrics.k8s.io/v1"
    );
    assert_eq!(metrics_group["preferredVersion"]["version"], "v1");

    let metrics_versions: Vec<&str> = metrics_group["versions"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["version"].as_str())
        .collect();
    assert_eq!(metrics_versions, vec!["v1", "v1beta1"]);

    // Group endpoint /apis/metrics.k8s.io (with and without trailing slash)
    for path in ["/apis/metrics.k8s.io", "/apis/metrics.k8s.io/"] {
        let (status, group) = get_json(&router, path).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            group["preferredVersion"]["groupVersion"],
            "metrics.k8s.io/v1"
        );
        let group_versions: Vec<&str> = group["versions"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v["version"].as_str())
            .collect();
        assert_eq!(
            group_versions,
            vec!["v1", "v1beta1"],
            "unexpected versions for {path}: {group}"
        );
    }

    // Version discovery endpoints /apis/metrics.k8s.io/v1 and /v1beta1
    for gv in ["metrics.k8s.io/v1", "metrics.k8s.io/v1beta1"] {
        let (status, list) = get_json(&router, &format!("/apis/{gv}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(list["groupVersion"], gv);

        let resources = list["resources"].as_array().unwrap();
        let nodes = resources
            .iter()
            .find(|r| r["name"] == "nodes")
            .expect("nodes resource must be listed");
        assert_eq!(nodes["kind"], "NodeMetrics");
        assert_eq!(nodes["namespaced"], false);

        let pods = resources
            .iter()
            .find(|r| r["name"] == "pods")
            .expect("pods resource must be listed");
        assert_eq!(pods["kind"], "PodMetrics");
        assert_eq!(pods["namespaced"], true);
    }

    // Aggregated discovery v2 lists v1 first (preferred) and v1beta1 second
    let (status, agg) = get_with_accept(
        &router,
        "/apis",
        "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList",
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let agg_metrics = agg["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["metadata"]["name"] == "metrics.k8s.io")
        .expect("metrics.k8s.io must be present in aggregated discovery");
    let agg_versions = agg_metrics["versions"].as_array().unwrap();
    assert_eq!(agg_versions.len(), 2);
    assert_eq!(agg_versions[0]["version"], "v1");
    assert_eq!(agg_versions[1]["version"], "v1beta1");
    assert_eq!(
        agg_versions[0]["resources"][0]["responseKind"]["version"],
        "v1"
    );
    assert_eq!(
        agg_versions[1]["resources"][0]["responseKind"]["version"],
        "v1beta1"
    );
}

#[tokio::test]
async fn test_metrics_v1_and_v1beta1_node_and_pod_endpoints() {
    let (router, storage) = setup();

    let ns = Namespace::new("default");
    storage
        .create(&build_key("namespaces", None, "default"), &ns)
        .await
        .unwrap();

    let node = Node {
        type_meta: TypeMeta {
            kind: "Node".to_string(),
            api_version: "v1".to_string(),
        },
        metadata: ObjectMeta::new("edge-node-1"),
        spec: Some(NodeSpec {
            pod_cidr: None,
            pod_cidrs: None,
            provider_id: None,
            taints: None,
            unschedulable: None,
        }),
        status: None,
    };
    storage
        .create(&build_key("nodes", None, "edge-node-1"), &node)
        .await
        .unwrap();

    let pod = Pod::new(
        "web-pod",
        PodSpec {
            containers: vec![Container {
                name: "web".to_string(),
                image: "nginx:latest".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        },
    );
    storage
        .create(&build_key("pods", Some("default"), "web-pod"), &pod)
        .await
        .unwrap();

    // Fallback node metrics (no kubelet-published entry in storage yet)
    let (status, node_list_v1) = get_json(&router, "/apis/metrics.k8s.io/v1/nodes").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(node_list_v1["kind"], "NodeMetricsList");
    assert_eq!(node_list_v1["apiVersion"], "metrics.k8s.io/v1");
    assert_eq!(node_list_v1["items"][0]["apiVersion"], "metrics.k8s.io/v1");
    assert_eq!(node_list_v1["items"][0]["metadata"]["name"], "edge-node-1");

    let (status, node_v1) = get_json(&router, "/apis/metrics.k8s.io/v1/nodes/edge-node-1").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(node_v1["kind"], "NodeMetrics");
    assert_eq!(node_v1["apiVersion"], "metrics.k8s.io/v1");

    let (status, node_v1beta1) =
        get_json(&router, "/apis/metrics.k8s.io/v1beta1/nodes/edge-node-1").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(node_v1beta1["apiVersion"], "metrics.k8s.io/v1beta1");

    // Stored kubelet node metrics written with v1beta1 are served with requested apiVersion
    let mut usage = BTreeMap::new();
    usage.insert("cpu".to_string(), "250m".to_string());
    usage.insert("memory".to_string(), "512Mi".to_string());
    let stored_metrics = NodeMetrics {
        api_version: "metrics.k8s.io/v1beta1".to_string(),
        kind: "NodeMetrics".to_string(),
        metadata: NodeMetricsMetadata {
            name: "edge-node-1".to_string(),
            creation_timestamp: Some(Utc::now()),
        },
        timestamp: Utc::now(),
        window: "30s".to_string(),
        usage,
    };
    storage
        .create(
            "/registry/metrics.k8s.io/nodes/edge-node-1",
            &stored_metrics,
        )
        .await
        .unwrap();

    let (status, stored_node_v1) =
        get_json(&router, "/apis/metrics.k8s.io/v1/nodes/edge-node-1").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(stored_node_v1["apiVersion"], "metrics.k8s.io/v1");
    assert_eq!(stored_node_v1["usage"]["cpu"], "250m");
    assert_eq!(stored_node_v1["usage"]["memory"], "512Mi");

    let (status, stored_list_v1) = get_json(&router, "/apis/metrics.k8s.io/v1/nodes").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(stored_list_v1["apiVersion"], "metrics.k8s.io/v1");
    assert_eq!(
        stored_list_v1["items"][0]["apiVersion"],
        "metrics.k8s.io/v1"
    );
    assert_eq!(stored_list_v1["items"][0]["usage"]["cpu"], "250m");

    let (status, stored_list_v1beta1) =
        get_json(&router, "/apis/metrics.k8s.io/v1beta1/nodes").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(stored_list_v1beta1["apiVersion"], "metrics.k8s.io/v1beta1");
    assert_eq!(
        stored_list_v1beta1["items"][0]["apiVersion"],
        "metrics.k8s.io/v1beta1"
    );

    // Pod metrics (single, namespaced list, cluster-wide list) for v1 and v1beta1
    for gv in ["metrics.k8s.io/v1", "metrics.k8s.io/v1beta1"] {
        let (status, pod_metrics) = get_json(
            &router,
            &format!("/apis/{gv}/namespaces/default/pods/web-pod"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(pod_metrics["kind"], "PodMetrics");
        assert_eq!(pod_metrics["apiVersion"], gv);
        assert_eq!(pod_metrics["metadata"]["name"], "web-pod");
        assert_eq!(pod_metrics["containers"][0]["name"], "web");

        let (status, ns_pods) =
            get_json(&router, &format!("/apis/{gv}/namespaces/default/pods")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ns_pods["kind"], "PodMetricsList");
        assert_eq!(ns_pods["apiVersion"], gv);
        assert_eq!(ns_pods["items"][0]["apiVersion"], gv);

        let (status, all_pods) = get_json(&router, &format!("/apis/{gv}/pods")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(all_pods["kind"], "PodMetricsList");
        assert_eq!(all_pods["apiVersion"], gv);
        assert_eq!(all_pods["items"][0]["apiVersion"], gv);
    }
}

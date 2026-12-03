use crate::client::{ApiClient, GetError};
use crate::types::TopCommands;
use anyhow::Result;
use serde::Deserialize;

pub const METRICS_V1_GROUP_VERSION: &str = "metrics.k8s.io/v1";
pub const METRICS_V1BETA1_GROUP_VERSION: &str = "metrics.k8s.io/v1beta1";

/// Build `(v1_path, v1beta1_path)` for node metrics endpoints (KEP-5207 GA in 1.37).
pub fn node_metrics_paths(name: Option<&str>) -> (String, String) {
    if let Some(n) = name {
        (
            format!("/apis/{}/nodes/{}", METRICS_V1_GROUP_VERSION, n),
            format!("/apis/{}/nodes/{}", METRICS_V1BETA1_GROUP_VERSION, n),
        )
    } else {
        (
            format!("/apis/{}/nodes", METRICS_V1_GROUP_VERSION),
            format!("/apis/{}/nodes", METRICS_V1BETA1_GROUP_VERSION),
        )
    }
}

/// Build `(v1_path, v1beta1_path)` for pod metrics endpoints (KEP-5207 GA in 1.37).
pub fn pod_metrics_paths(namespace: Option<&str>, name: Option<&str>) -> (String, String) {
    if let Some(n) = name {
        let ns = namespace.unwrap_or("default");
        (
            format!(
                "/apis/{}/namespaces/{}/pods/{}",
                METRICS_V1_GROUP_VERSION, ns, n
            ),
            format!(
                "/apis/{}/namespaces/{}/pods/{}",
                METRICS_V1BETA1_GROUP_VERSION, ns, n
            ),
        )
    } else if let Some(ns) = namespace {
        (
            format!("/apis/{}/namespaces/{}/pods", METRICS_V1_GROUP_VERSION, ns),
            format!(
                "/apis/{}/namespaces/{}/pods",
                METRICS_V1BETA1_GROUP_VERSION, ns
            ),
        )
    } else {
        (
            format!("/apis/{}/pods", METRICS_V1_GROUP_VERSION),
            format!("/apis/{}/pods", METRICS_V1BETA1_GROUP_VERSION),
        )
    }
}

/// Query `metrics.k8s.io/v1` first and fall back to `metrics.k8s.io/v1beta1` on `404 NotFound`.
pub async fn fetch_metrics_with_fallback(
    client: &ApiClient,
    v1_path: &str,
    v1beta1_path: &str,
) -> Result<serde_json::Value, GetError> {
    match client.get::<serde_json::Value>(v1_path).await {
        Ok(response) => Ok(response),
        Err(GetError::NotFound) => client.get::<serde_json::Value>(v1beta1_path).await,
        Err(err) => Err(err),
    }
}

#[derive(Deserialize)]
struct NodeMetrics {
    metadata: MetricsMetadata,
    usage: ResourceUsage,
}

#[derive(Deserialize)]
struct PodMetrics {
    metadata: MetricsMetadata,
    containers: Vec<ContainerMetrics>,
}

#[derive(Deserialize)]
struct MetricsMetadata {
    name: String,
}

#[derive(Deserialize)]
struct ResourceUsage {
    cpu: String,
    memory: String,
}

#[derive(Deserialize)]
struct ContainerMetrics {
    name: String,
    usage: ResourceUsage,
}

/// Execute top commands for resource usage
pub async fn execute(
    client: &ApiClient,
    command: TopCommands,
    default_namespace: &str,
) -> Result<()> {
    match command {
        TopCommands::Node { name, selector: _ } => {
            // Query metrics.k8s.io/v1 first and fall back to metrics.k8s.io/v1beta1 on 404 NotFound
            let (v1_path, v1beta1_path) = node_metrics_paths(name.as_deref());

            match fetch_metrics_with_fallback(client, &v1_path, &v1beta1_path).await {
                Ok(response) => {
                    if let Some(items) = response.get("items").and_then(|i| i.as_array()) {
                        println!(
                            "{:<20} {:<15} {:<15}",
                            "NAME", "CPU(cores)", "MEMORY(bytes)"
                        );
                        for item in items {
                            if let Ok(metrics) = serde_json::from_value::<NodeMetrics>(item.clone())
                            {
                                println!(
                                    "{:<20} {:<15} {:<15}",
                                    metrics.metadata.name, metrics.usage.cpu, metrics.usage.memory
                                );
                            }
                        }
                    } else if let Ok(metrics) = serde_json::from_value::<NodeMetrics>(response) {
                        println!(
                            "{:<20} {:<15} {:<15}",
                            "NAME", "CPU(cores)", "MEMORY(bytes)"
                        );
                        println!(
                            "{:<20} {:<15} {:<15}",
                            metrics.metadata.name, metrics.usage.cpu, metrics.usage.memory
                        );
                    }
                }
                Err(_) => {
                    println!(
                        "Error: Metrics API not available. Metrics Server might not be installed."
                    );
                    println!("Install metrics-server: kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml");
                }
            }
        }
        TopCommands::Pod {
            name,
            namespace,
            all_namespaces,
            selector: _,
            containers,
        } => {
            let ns = if all_namespaces {
                None
            } else {
                Some(namespace.as_deref().unwrap_or(default_namespace))
            };

            let (v1_path, v1beta1_path) = pod_metrics_paths(ns, name.as_deref());

            match fetch_metrics_with_fallback(client, &v1_path, &v1beta1_path).await {
                Ok(response) => {
                    if let Some(items) = response.get("items").and_then(|i| i.as_array()) {
                        if containers {
                            println!(
                                "{:<30} {:<20} {:<15} {:<15}",
                                "POD", "CONTAINER", "CPU(cores)", "MEMORY(bytes)"
                            );
                        } else {
                            println!("{:<30} {:<15} {:<15}", "POD", "CPU(cores)", "MEMORY(bytes)");
                        }

                        for item in items {
                            if let Ok(metrics) = serde_json::from_value::<PodMetrics>(item.clone())
                            {
                                if containers {
                                    for container in &metrics.containers {
                                        println!(
                                            "{:<30} {:<20} {:<15} {:<15}",
                                            metrics.metadata.name,
                                            container.name,
                                            container.usage.cpu,
                                            container.usage.memory
                                        );
                                    }
                                } else {
                                    let total_cpu: String = metrics
                                        .containers
                                        .first()
                                        .map(|c| c.usage.cpu.clone())
                                        .unwrap_or_default();
                                    let total_mem: String = metrics
                                        .containers
                                        .first()
                                        .map(|c| c.usage.memory.clone())
                                        .unwrap_or_default();
                                    println!(
                                        "{:<30} {:<15} {:<15}",
                                        metrics.metadata.name, total_cpu, total_mem
                                    );
                                }
                            }
                        }
                    } else if let Ok(metrics) = serde_json::from_value::<PodMetrics>(response) {
                        if containers {
                            println!(
                                "{:<30} {:<20} {:<15} {:<15}",
                                "POD", "CONTAINER", "CPU(cores)", "MEMORY(bytes)"
                            );
                            for container in &metrics.containers {
                                println!(
                                    "{:<30} {:<20} {:<15} {:<15}",
                                    metrics.metadata.name,
                                    container.name,
                                    container.usage.cpu,
                                    container.usage.memory
                                );
                            }
                        } else {
                            println!("{:<30} {:<15} {:<15}", "POD", "CPU(cores)", "MEMORY(bytes)");
                            let total_cpu: String = metrics
                                .containers
                                .first()
                                .map(|c| c.usage.cpu.clone())
                                .unwrap_or_default();
                            let total_mem: String = metrics
                                .containers
                                .first()
                                .map(|c| c.usage.memory.clone())
                                .unwrap_or_default();
                            println!(
                                "{:<30} {:<15} {:<15}",
                                metrics.metadata.name, total_cpu, total_mem
                            );
                        }
                    }
                }
                Err(_) => {
                    println!(
                        "Error: Metrics API not available. Metrics Server might not be installed."
                    );
                    println!("Install metrics-server: kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml");
                }
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_node_metrics_deserialization() {
        let json = r#"{
            "metadata": {"name": "node-1"},
            "usage": {"cpu": "250m", "memory": "1024Mi"}
        }"#;
        let metrics: NodeMetrics = serde_json::from_str(json).unwrap();
        assert_eq!(metrics.metadata.name, "node-1");
        assert_eq!(metrics.usage.cpu, "250m");
        assert_eq!(metrics.usage.memory, "1024Mi");
    }

    #[test]
    fn test_pod_metrics_deserialization() {
        let json = r#"{
            "metadata": {"name": "web-pod"},
            "containers": [
                {"name": "nginx", "usage": {"cpu": "100m", "memory": "64Mi"}},
                {"name": "sidecar", "usage": {"cpu": "50m", "memory": "32Mi"}}
            ]
        }"#;
        let metrics: PodMetrics = serde_json::from_str(json).unwrap();
        assert_eq!(metrics.metadata.name, "web-pod");
        assert_eq!(metrics.containers.len(), 2);
        assert_eq!(metrics.containers[0].name, "nginx");
        assert_eq!(metrics.containers[1].usage.cpu, "50m");
    }

    #[test]
    fn test_metrics_api_path_node() {
        let (v1, v1beta1) = node_metrics_paths(None);
        assert_eq!(v1, "/apis/metrics.k8s.io/v1/nodes");
        assert_eq!(v1beta1, "/apis/metrics.k8s.io/v1beta1/nodes");
    }

    #[test]
    fn test_metrics_api_path_specific_node() {
        let (v1, v1beta1) = node_metrics_paths(Some("node-1"));
        assert_eq!(v1, "/apis/metrics.k8s.io/v1/nodes/node-1");
        assert_eq!(v1beta1, "/apis/metrics.k8s.io/v1beta1/nodes/node-1");
    }

    #[test]
    fn test_metrics_api_path_pod_in_namespace() {
        let (v1, v1beta1) = pod_metrics_paths(Some("default"), None);
        assert_eq!(v1, "/apis/metrics.k8s.io/v1/namespaces/default/pods");
        assert_eq!(
            v1beta1,
            "/apis/metrics.k8s.io/v1beta1/namespaces/default/pods"
        );

        let (v1_named, v1beta1_named) = pod_metrics_paths(Some("default"), Some("web-pod"));
        assert_eq!(
            v1_named,
            "/apis/metrics.k8s.io/v1/namespaces/default/pods/web-pod"
        );
        assert_eq!(
            v1beta1_named,
            "/apis/metrics.k8s.io/v1beta1/namespaces/default/pods/web-pod"
        );

        let (v1_all, v1beta1_all) = pod_metrics_paths(None, None);
        assert_eq!(v1_all, "/apis/metrics.k8s.io/v1/pods");
        assert_eq!(v1beta1_all, "/apis/metrics.k8s.io/v1beta1/pods");
    }

    #[tokio::test]
    async fn test_fetch_metrics_v1_to_v1beta1_fallback_on_404() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            // First request: /apis/metrics.k8s.io/v1/nodes -> 404 NotFound
            let (mut stream1, _) = listener.accept().await.unwrap();
            let mut buf1 = [0u8; 1024];
            let n1 = stream1.read(&mut buf1).await.unwrap();
            let req1 = String::from_utf8_lossy(&buf1[..n1]);
            assert!(req1.starts_with("GET /apis/metrics.k8s.io/v1/nodes "));
            let resp1 = "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: 2\r\n\r\n{}";
            stream1.write_all(resp1.as_bytes()).await.unwrap();

            // Second request: /apis/metrics.k8s.io/v1beta1/nodes -> 200 OK
            let (mut stream2, _) = listener.accept().await.unwrap();
            let mut buf2 = [0u8; 1024];
            let n2 = stream2.read(&mut buf2).await.unwrap();
            let req2 = String::from_utf8_lossy(&buf2[..n2]);
            assert!(req2.starts_with("GET /apis/metrics.k8s.io/v1beta1/nodes "));
            let body2 = r#"{"kind":"NodeMetricsList","apiVersion":"metrics.k8s.io/v1beta1","items":[{"metadata":{"name":"node-1"},"usage":{"cpu":"125m","memory":"512Mi"}}]}"#;
            let resp2 = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                body2.len(),
                body2
            );
            stream2.write_all(resp2.as_bytes()).await.unwrap();
        });

        let client = ApiClient::new(&format!("http://{}", addr), false, None).unwrap();
        let (v1_path, v1beta1_path) = node_metrics_paths(None);
        let value = fetch_metrics_with_fallback(&client, &v1_path, &v1beta1_path)
            .await
            .unwrap();

        assert_eq!(value["apiVersion"], "metrics.k8s.io/v1beta1");
        assert_eq!(value["items"][0]["metadata"]["name"], "node-1");

        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_fetch_metrics_prefers_v1_when_available() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            // First request: /apis/metrics.k8s.io/v1/namespaces/default/pods -> 200 OK
            let (mut stream1, _) = listener.accept().await.unwrap();
            let mut buf1 = [0u8; 1024];
            let n1 = stream1.read(&mut buf1).await.unwrap();
            let req1 = String::from_utf8_lossy(&buf1[..n1]);
            assert!(req1.starts_with("GET /apis/metrics.k8s.io/v1/namespaces/default/pods "));
            let body1 = r#"{"kind":"PodMetricsList","apiVersion":"metrics.k8s.io/v1","items":[{"metadata":{"name":"pod-1"},"containers":[{"name":"app","usage":{"cpu":"50m","memory":"64Mi"}}]}]}"#;
            let resp1 = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                body1.len(),
                body1
            );
            stream1.write_all(resp1.as_bytes()).await.unwrap();
        });

        let client = ApiClient::new(&format!("http://{}", addr), false, None).unwrap();
        let (v1_path, v1beta1_path) = pod_metrics_paths(Some("default"), None);
        let value = fetch_metrics_with_fallback(&client, &v1_path, &v1beta1_path)
            .await
            .unwrap();

        assert_eq!(value["apiVersion"], "metrics.k8s.io/v1");
        assert_eq!(value["items"][0]["metadata"]["name"], "pod-1");

        server.await.unwrap();
    }

    #[test]
    fn test_container_metrics_deserialization() {
        let json = r#"{"name": "sidecar", "usage": {"cpu": "10m", "memory": "16Mi"}}"#;
        let metrics: ContainerMetrics = serde_json::from_str(json).unwrap();
        assert_eq!(metrics.name, "sidecar");
        assert_eq!(metrics.usage.cpu, "10m");
        assert_eq!(metrics.usage.memory, "16Mi");
    }

    #[test]
    fn test_pod_metrics_empty_containers() {
        let json = r#"{
            "metadata": {"name": "empty-pod"},
            "containers": []
        }"#;
        let metrics: PodMetrics = serde_json::from_str(json).unwrap();
        assert_eq!(metrics.metadata.name, "empty-pod");
        assert!(metrics.containers.is_empty());
    }
}

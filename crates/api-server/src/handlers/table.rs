/// Table output format support for kubectl get commands
///
/// This module implements the Table output format that kubectl uses to display
/// resources in a human-readable table format.
use rusternetes_common::resources::{Deployment, Service, ServicePort, ServiceType};
use rusternetes_common::types::{LabelSelector, ObjectMeta};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// Table is the response format for kubectl get requests with Accept: application/json;as=Table
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Table {
    /// APIVersion defines the versioned schema
    pub api_version: String,

    /// Kind is always "Table"
    pub kind: String,

    /// Standard list metadata
    pub metadata: TableMetadata,

    /// Column definitions for the table
    pub column_definitions: Vec<ColumnDefinition>,

    /// Rows of data
    pub rows: Vec<TableRow>,
}

/// Metadata for the table
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableMetadata {
    /// Resource version for the list
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource_version: Option<String>,

    /// Continue token for pagination
    #[serde(skip_serializing_if = "Option::is_none", rename = "continue")]
    pub continue_token: Option<String>,

    /// Remaining items count
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remaining_item_count: Option<i64>,
}

/// Column definition in the table
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ColumnDefinition {
    /// Name of the column
    pub name: String,

    /// Type of the column (e.g., "string", "integer", "date")
    #[serde(rename = "type")]
    pub column_type: String,

    /// Format hint (e.g., "name", "date-time")
    pub format: String,

    /// Description of the column
    pub description: String,

    /// Priority determines visibility (0 = always shown)
    pub priority: i32,
}

/// Single row in the table
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableRow {
    /// Cells contain the actual data
    pub cells: Vec<serde_json::Value>,

    /// Object contains the full resource (optional)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub object: Option<serde_json::Value>,
}

impl Table {
    /// Create a new Table
    pub fn new() -> Self {
        Self {
            api_version: "meta.k8s.io/v1".to_string(),
            kind: "Table".to_string(),
            metadata: TableMetadata {
                resource_version: None,
                continue_token: None,
                remaining_item_count: None,
            },
            column_definitions: Vec::new(),
            rows: Vec::new(),
        }
    }

    /// Add a column definition
    pub fn add_column(
        mut self,
        name: &str,
        column_type: &str,
        format: &str,
        description: &str,
        priority: i32,
    ) -> Self {
        self.column_definitions.push(ColumnDefinition {
            name: name.to_string(),
            column_type: column_type.to_string(),
            format: format.to_string(),
            description: description.to_string(),
            priority,
        });
        self
    }

    /// Add a row of data
    pub fn add_row(
        mut self,
        cells: Vec<serde_json::Value>,
        object: Option<serde_json::Value>,
    ) -> Self {
        self.rows.push(TableRow { cells, object });
        self
    }

    /// Set metadata
    pub fn with_metadata(
        mut self,
        resource_version: Option<String>,
        continue_token: Option<String>,
        remaining: Option<i64>,
    ) -> Self {
        self.metadata.resource_version = resource_version;
        self.metadata.continue_token = continue_token;
        self.metadata.remaining_item_count = remaining;
        self
    }
}

impl Default for Table {
    fn default() -> Self {
        Self::new()
    }
}

/// Helper function to create a table for Pods
pub fn pods_table<T>(pods: Vec<T>, resource_version: Option<String>) -> Table
where
    T: Serialize + HasPodInfo,
{
    let mut table = Table::new()
        .add_column(
            "NAME",
            "string",
            "name",
            "Name must be unique within a namespace",
            0,
        )
        .add_column(
            "READY",
            "string",
            "",
            "The aggregate readiness state of this pod for accepting traffic",
            0,
        )
        .add_column(
            "STATUS",
            "string",
            "",
            "The aggregate state of the containers in this pod",
            0,
        )
        .add_column(
            "RESTARTS",
            "integer",
            "",
            "The number of times the containers in this pod have been restarted",
            0,
        )
        .add_column("AGE", "string", "", "Age of the pod", 0);

    for pod in pods {
        let info = pod.pod_info();
        let cells = vec![
            serde_json::Value::String(info.name),
            serde_json::Value::String(info.ready),
            serde_json::Value::String(info.status),
            serde_json::Value::Number(info.restarts.into()),
            serde_json::Value::String(info.age),
        ];
        let object = serde_json::to_value(&pod).ok();
        table = table.add_row(cells, object);
    }

    table.with_metadata(resource_version, None, None)
}

/// Helper function to create a table for generic resources with just NAME and AGE
pub fn generic_table<T>(
    resources: Vec<T>,
    resource_version: Option<String>,
    resource_kind: &str,
) -> Table
where
    T: Serialize + HasMetadata,
{
    let mut table = Table::new()
        .add_column(
            "NAME",
            "string",
            "name",
            &format!(
                "Name must be unique within a namespace for {}",
                resource_kind
            ),
            0,
        )
        .add_column(
            "AGE",
            "string",
            "",
            &format!("Age of the {}", resource_kind),
            0,
        );

    for resource in resources {
        let metadata = resource.metadata();
        let name = metadata.name.clone();
        let age = format_age(metadata);

        let cells = vec![
            serde_json::Value::String(name),
            serde_json::Value::String(age),
        ];
        let object = serde_json::to_value(&resource).ok();
        table = table.add_row(cells, object);
    }

    table.with_metadata(resource_version, None, None)
}

/// Table for Services with the columns of upstream's printService.
/// SELECTOR has priority 1, so kubectl shows it only with `-o wide`.
pub fn services_table(services: Vec<Service>, resource_version: Option<String>) -> Table {
    let mut table = Table::new()
        .add_column(
            "NAME",
            "string",
            "name",
            "Name must be unique within a namespace",
            0,
        )
        .add_column(
            "TYPE",
            "string",
            "",
            "Type determines how the Service is exposed",
            0,
        )
        .add_column(
            "CLUSTER-IP",
            "string",
            "",
            "The IP address assigned to the service",
            0,
        )
        .add_column(
            "EXTERNAL-IP",
            "string",
            "",
            "The external addresses the service is reachable on",
            0,
        )
        .add_column(
            "PORT(S)",
            "string",
            "",
            "The ports exposed by the service",
            0,
        )
        .add_column("AGE", "string", "", "Age of the service", 0)
        .add_column(
            "SELECTOR",
            "string",
            "",
            "Route traffic to pods with labels matching this selector",
            1,
        );

    for svc in services {
        let service_type = svc
            .spec
            .service_type
            .clone()
            .unwrap_or(ServiceType::ClusterIP);
        let cluster_ip = svc
            .spec
            .cluster_ips
            .as_ref()
            .and_then(|ips| ips.first())
            .or(svc.spec.cluster_ip.as_ref())
            .filter(|ip| !ip.is_empty())
            .cloned()
            .unwrap_or_else(|| "<none>".to_string());
        let ports = match service_ports(&svc.spec.ports) {
            p if p.is_empty() => "<none>".to_string(),
            p => p,
        };
        let selector = format_labels(svc.spec.selector.as_ref());

        let cells = vec![
            serde_json::Value::String(svc.metadata.name.clone()),
            serde_json::Value::String(format!("{:?}", service_type)),
            serde_json::Value::String(cluster_ip),
            serde_json::Value::String(service_external_ip(&svc, &service_type)),
            serde_json::Value::String(ports),
            serde_json::Value::String(format_age(&svc.metadata)),
            serde_json::Value::String(selector),
        ];
        let object = serde_json::to_value(&svc).ok();
        table = table.add_row(cells, object);
    }

    table.with_metadata(resource_version, None, None)
}

/// Table for Deployments with the columns of upstream's printDeployment.
/// CONTAINERS, IMAGES and SELECTOR have priority 1 (`-o wide` only).
pub fn deployments_table(deployments: Vec<Deployment>, resource_version: Option<String>) -> Table {
    let mut table = Table::new()
        .add_column(
            "NAME",
            "string",
            "name",
            "Name must be unique within a namespace",
            0,
        )
        .add_column(
            "READY",
            "string",
            "",
            "Number of the pod with ready state",
            0,
        )
        .add_column(
            "UP-TO-DATE",
            "integer",
            "",
            "Total number of non-terminated pods targeted by this deployment that have the desired template spec",
            0,
        )
        .add_column(
            "AVAILABLE",
            "integer",
            "",
            "Total number of available pods (ready for at least minReadySeconds) targeted by this deployment",
            0,
        )
        .add_column("AGE", "string", "", "Age of the deployment", 0)
        .add_column(
            "CONTAINERS",
            "string",
            "",
            "Names of each container in the template",
            1,
        )
        .add_column(
            "IMAGES",
            "string",
            "",
            "Images referenced by each container in the template",
            1,
        )
        .add_column(
            "SELECTOR",
            "string",
            "",
            "Label selector for pods",
            1,
        );

    for deployment in deployments {
        let desired = deployment.spec.replicas.unwrap_or(1);
        let status = deployment.status.as_ref();
        let ready = status.and_then(|s| s.ready_replicas).unwrap_or(0);
        let updated = status.and_then(|s| s.updated_replicas).unwrap_or(0);
        let available = status.and_then(|s| s.available_replicas).unwrap_or(0);
        let containers = &deployment.spec.template.spec.containers;
        let names: Vec<&str> = containers.iter().map(|c| c.name.as_str()).collect();
        let images: Vec<&str> = containers.iter().map(|c| c.image.as_str()).collect();

        let cells = vec![
            serde_json::Value::String(deployment.metadata.name.clone()),
            serde_json::Value::String(format!("{}/{}", ready, desired)),
            serde_json::Value::Number(updated.into()),
            serde_json::Value::Number(available.into()),
            serde_json::Value::String(format_age(&deployment.metadata)),
            serde_json::Value::String(names.join(",")),
            serde_json::Value::String(images.join(",")),
            serde_json::Value::String(format_label_selector(&deployment.spec.selector)),
        ];
        let object = serde_json::to_value(&deployment).ok();
        table = table.add_row(cells, object);
    }

    table.with_metadata(resource_version, None, None)
}

/// "80/TCP,443:30443/TCP", as upstream's makePortString
fn service_ports(ports: &[ServicePort]) -> String {
    ports
        .iter()
        .map(|p| {
            let protocol = p.protocol.as_deref().unwrap_or("TCP");
            match p.node_port {
                Some(node_port) if node_port > 0 => {
                    format!("{}:{}/{}", p.port, node_port, protocol)
                }
                _ => format!("{}/{}", p.port, protocol),
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

/// As upstream's getServiceExternalIP
fn service_external_ip(svc: &Service, service_type: &ServiceType) -> String {
    let external_ips = svc.spec.external_ips.clone().unwrap_or_default();
    match service_type {
        ServiceType::ClusterIP | ServiceType::NodePort => {
            if external_ips.is_empty() {
                "<none>".to_string()
            } else {
                external_ips.join(",")
            }
        }
        ServiceType::LoadBalancer => {
            let ingress: BTreeSet<&str> = svc
                .status
                .as_ref()
                .and_then(|s| s.load_balancer.as_ref())
                .map(|lb| {
                    lb.ingress
                        .iter()
                        .filter_map(|i| {
                            i.ip.as_deref()
                                .filter(|ip| !ip.is_empty())
                                .or(i.hostname.as_deref().filter(|h| !h.is_empty()))
                        })
                        .collect()
                })
                .unwrap_or_default();
            let all: Vec<&str> = ingress
                .into_iter()
                .chain(external_ips.iter().map(String::as_str))
                .collect();
            if all.is_empty() {
                "<pending>".to_string()
            } else {
                all.join(",")
            }
        }
        ServiceType::ExternalName => svc.spec.external_name.clone().unwrap_or_default(),
    }
}

/// "a=1,b=2" sorted by key, or "<none>", as upstream's labels.FormatLabels
fn format_labels(labels: Option<&HashMap<String, String>>) -> String {
    let sorted: BTreeMap<&String, &String> = labels.into_iter().flatten().collect();
    if sorted.is_empty() {
        return "<none>".to_string();
    }
    sorted
        .iter()
        .map(|(k, v)| format!("{}={}", k, v))
        .collect::<Vec<_>>()
        .join(",")
}

/// A LabelSelector in selector syntax ("app=web,tier in (a,b)"), as upstream's
/// LabelSelectorAsSelector(...).String(): requirements sorted by key, values sorted
fn format_label_selector(selector: &LabelSelector) -> String {
    let mut requirements: Vec<(&str, String)> = selector
        .match_labels
        .iter()
        .flatten()
        .map(|(k, v)| (k.as_str(), format!("{}={}", k, v)))
        .collect();
    for expr in selector.match_expressions.iter().flatten() {
        let mut values: Vec<&str> = expr.values.iter().flatten().map(String::as_str).collect();
        values.sort_unstable();
        let values = values.join(",");
        let requirement = match expr.operator.as_str() {
            "In" => format!("{} in ({})", expr.key, values),
            "NotIn" => format!("{} notin ({})", expr.key, values),
            "Exists" => expr.key.clone(),
            "DoesNotExist" => format!("!{}", expr.key),
            _ => return "<invalid>".to_string(),
        };
        requirements.push((expr.key.as_str(), requirement));
    }
    requirements.sort_by(|a, b| a.0.cmp(b.0));
    requirements
        .into_iter()
        .map(|(_, r)| r)
        .collect::<Vec<_>>()
        .join(",")
}

/// Trait for extracting metadata from resources
pub trait HasMetadata {
    fn metadata(&self) -> &ObjectMeta;
}

/// Pod-specific information for table display
pub struct PodInfo {
    pub name: String,
    pub ready: String,
    pub status: String,
    pub restarts: i32,
    pub age: String,
}

/// Trait for extracting pod information
pub trait HasPodInfo {
    fn pod_info(&self) -> PodInfo;
}

/// Format age from metadata
fn format_age(metadata: &ObjectMeta) -> String {
    if let Some(creation_time) = &metadata.creation_timestamp {
        let now = chrono::Utc::now();
        let duration = now.signed_duration_since(*creation_time);

        if duration.num_days() > 0 {
            format!("{}d", duration.num_days())
        } else if duration.num_hours() > 0 {
            format!("{}h", duration.num_hours())
        } else if duration.num_minutes() > 0 {
            format!("{}m", duration.num_minutes())
        } else {
            format!("{}s", duration.num_seconds().max(0))
        }
    } else {
        "<unknown>".to_string()
    }
}

/// Check if the request wants table format
pub fn wants_table(accept_header: Option<&str>) -> bool {
    if let Some(accept) = accept_header {
        accept.contains("as=Table") || accept.contains("application/json;as=Table")
    } else {
        false
    }
}

// Trait implementations for common resource types

impl HasMetadata for rusternetes_common::resources::Pod {
    fn metadata(&self) -> &ObjectMeta {
        &self.metadata
    }
}

impl HasMetadata for rusternetes_common::resources::Deployment {
    fn metadata(&self) -> &ObjectMeta {
        &self.metadata
    }
}

impl HasMetadata for rusternetes_common::resources::Service {
    fn metadata(&self) -> &ObjectMeta {
        &self.metadata
    }
}

impl HasMetadata for rusternetes_common::resources::ReplicationController {
    fn metadata(&self) -> &ObjectMeta {
        &self.metadata
    }
}

impl HasMetadata for rusternetes_common::resources::ReplicaSet {
    fn metadata(&self) -> &ObjectMeta {
        &self.metadata
    }
}

impl HasPodInfo for rusternetes_common::resources::Pod {
    fn pod_info(&self) -> PodInfo {
        use rusternetes_common::types::Phase;

        let name = self.metadata.name.clone();
        let age = format_age(&self.metadata);

        // Calculate ready count and status
        let (ready_count, total_count, status, restarts) = if let Some(pod_status) = &self.status {
            let status_str = match &pod_status.phase {
                Some(Phase::Pending) => "Pending",
                Some(Phase::Running) => "Running",
                Some(Phase::Succeeded) => "Succeeded",
                Some(Phase::Failed) => "Failed",
                Some(Phase::Unknown) => "Unknown",
                Some(Phase::Active) => "Active",
                Some(Phase::Terminating) => "Terminating",
                None => "Pending",
            }
            .to_string();

            // Count ready containers
            let container_statuses = pod_status.container_statuses.as_ref();
            let ready = container_statuses
                .map(|statuses| statuses.iter().filter(|s| s.ready).count())
                .unwrap_or(0);
            let total = container_statuses
                .map(|statuses| statuses.len())
                .unwrap_or(0);

            // Calculate total restarts
            let restart_count = container_statuses
                .map(|statuses| statuses.iter().map(|s| s.restart_count).sum::<u32>())
                .unwrap_or(0);

            (ready, total, status_str, restart_count as i32)
        } else {
            (0, 0, "Pending".to_string(), 0)
        };

        let ready = format!("{}/{}", ready_count, total_count);

        PodInfo {
            name,
            ready,
            status,
            restarts,
            age,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_table_creation() {
        let table = Table::new()
            .add_column("NAME", "string", "name", "Resource name", 0)
            .add_column("AGE", "string", "", "Resource age", 0);

        assert_eq!(table.kind, "Table");
        assert_eq!(table.api_version, "meta.k8s.io/v1");
        assert_eq!(table.column_definitions.len(), 2);
    }

    #[test]
    fn test_wants_table() {
        assert!(wants_table(Some("application/json;as=Table")));
        assert!(wants_table(Some("application/json;as=Table;v=v1")));
        assert!(!wants_table(Some("application/json")));
        assert!(!wants_table(None));
    }

    fn service(spec: serde_json::Value, status: serde_json::Value) -> Service {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {"name": "svc"},
            "spec": spec,
            "status": status,
        }))
        .unwrap()
    }

    fn cells(table: &Table) -> Vec<Vec<String>> {
        table
            .rows
            .iter()
            .map(|r| {
                r.cells
                    .iter()
                    .map(|c| match c {
                        serde_json::Value::String(s) => s.clone(),
                        other => other.to_string(),
                    })
                    .collect()
            })
            .collect()
    }

    #[test]
    fn test_services_table_columns() {
        let table = services_table(
            vec![service(serde_json::json!({}), serde_json::json!({}))],
            None,
        );
        let columns: Vec<(&str, i32)> = table
            .column_definitions
            .iter()
            .map(|c| (c.name.as_str(), c.priority))
            .collect();
        assert_eq!(
            columns,
            vec![
                ("NAME", 0),
                ("TYPE", 0),
                ("CLUSTER-IP", 0),
                ("EXTERNAL-IP", 0),
                ("PORT(S)", 0),
                ("AGE", 0),
                ("SELECTOR", 1),
            ]
        );
        assert_eq!(table.rows[0].cells.len(), columns.len());
        assert!(table.rows[0].object.is_some());
    }

    #[test]
    fn test_services_table_cells() {
        let services = vec![
            service(
                serde_json::json!({
                    "clusterIP": "10.96.0.12",
                    "clusterIPs": ["10.96.0.12"],
                    "selector": {"tier": "cache", "app": "redis"},
                    "ports": [{"port": 6379}, {"port": 53, "protocol": "UDP"}],
                }),
                serde_json::json!({}),
            ),
            service(
                serde_json::json!({
                    "type": "NodePort",
                    "clusterIP": "10.96.0.13",
                    "externalIPs": ["192.0.2.1"],
                    "ports": [{"port": 80, "nodePort": 30080, "protocol": "TCP"}],
                }),
                serde_json::json!({}),
            ),
            service(
                serde_json::json!({"type": "LoadBalancer", "ports": [{"port": 443}]}),
                serde_json::json!({}),
            ),
            service(
                serde_json::json!({"type": "LoadBalancer", "externalIPs": ["192.0.2.9"]}),
                serde_json::json!({"loadBalancer": {"ingress": [
                    {"hostname": "lb.example.com"},
                    {"ip": "203.0.113.7"},
                ]}}),
            ),
            service(
                serde_json::json!({"type": "ExternalName", "externalName": "db.example.com"}),
                serde_json::json!({}),
            ),
            service(
                serde_json::json!({"clusterIP": "None"}),
                serde_json::json!({}),
            ),
        ];
        let rows: Vec<Vec<String>> = cells(&services_table(services, None))
            .into_iter()
            .map(|mut r| {
                r.remove(5); // AGE
                r.remove(0); // NAME
                r
            })
            .collect();
        let expected = [
            [
                "ClusterIP",
                "10.96.0.12",
                "<none>",
                "6379/TCP,53/UDP",
                "app=redis,tier=cache",
            ],
            [
                "NodePort",
                "10.96.0.13",
                "192.0.2.1",
                "80:30080/TCP",
                "<none>",
            ],
            ["LoadBalancer", "<none>", "<pending>", "443/TCP", "<none>"],
            [
                "LoadBalancer",
                "<none>",
                "203.0.113.7,lb.example.com,192.0.2.9",
                "<none>",
                "<none>",
            ],
            [
                "ExternalName",
                "<none>",
                "db.example.com",
                "<none>",
                "<none>",
            ],
            ["ClusterIP", "None", "<none>", "<none>", "<none>"],
        ];
        assert_eq!(
            rows,
            expected.map(|r| r.map(String::from).to_vec()).to_vec()
        );
    }

    #[test]
    fn test_deployments_table() {
        let deployment: Deployment = serde_json::from_value(serde_json::json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "web"},
            "spec": {
                "replicas": 3,
                "selector": {
                    "matchLabels": {"app": "web"},
                    "matchExpressions": [
                        {"key": "tier", "operator": "In", "values": ["front", "edge"]},
                        {"key": "canary", "operator": "DoesNotExist"},
                    ],
                },
                "template": {"spec": {"containers": [
                    {"name": "nginx", "image": "nginx:1.27"},
                    {"name": "sidecar", "image": "busybox"},
                ]}},
            },
            "status": {"replicas": 3, "updatedReplicas": 3, "readyReplicas": 2, "availableReplicas": 2},
        }))
        .unwrap();
        let mut unscaled = deployment.clone();
        unscaled.metadata.name = "new".to_string();
        unscaled.spec.replicas = None;
        unscaled.status = None;

        let table = deployments_table(vec![deployment, unscaled], Some("7".to_string()));
        let columns: Vec<(&str, i32)> = table
            .column_definitions
            .iter()
            .map(|c| (c.name.as_str(), c.priority))
            .collect();
        assert_eq!(
            columns,
            vec![
                ("NAME", 0),
                ("READY", 0),
                ("UP-TO-DATE", 0),
                ("AVAILABLE", 0),
                ("AGE", 0),
                ("CONTAINERS", 1),
                ("IMAGES", 1),
                ("SELECTOR", 1),
            ]
        );
        assert_eq!(table.metadata.resource_version, Some("7".to_string()));
        assert_eq!(table.rows[0].cells[2], serde_json::json!(3));

        let rows: Vec<Vec<String>> = cells(&table)
            .into_iter()
            .map(|mut r| {
                r.remove(4); // AGE
                r
            })
            .collect();
        let selector = "app=web,!canary,tier in (edge,front)";
        assert_eq!(
            rows[0],
            [
                "web",
                "2/3",
                "3",
                "2",
                "nginx,sidecar",
                "nginx:1.27,busybox",
                selector
            ]
        );
        assert_eq!(
            rows[1],
            [
                "new",
                "0/1",
                "0",
                "0",
                "nginx,sidecar",
                "nginx:1.27,busybox",
                selector
            ]
        );
    }

    #[test]
    fn test_format_label_selector() {
        let selector =
            |v: serde_json::Value| -> LabelSelector { serde_json::from_value(v).unwrap() };
        assert_eq!(format_label_selector(&selector(serde_json::json!({}))), "");
        assert_eq!(
            format_label_selector(&selector(serde_json::json!({
                "matchLabels": {"b": "2", "a": "1"},
                "matchExpressions": [
                    {"key": "c", "operator": "NotIn", "values": ["y", "x"]},
                    {"key": "aa", "operator": "Exists"},
                ],
            }))),
            "a=1,aa,b=2,c notin (x,y)"
        );
        assert_eq!(
            format_label_selector(&selector(serde_json::json!({
                "matchExpressions": [{"key": "a", "operator": "Bogus"}],
            }))),
            "<invalid>"
        );
    }
}

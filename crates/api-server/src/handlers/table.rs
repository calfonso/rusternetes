/// Table output format support for kubectl get commands
///
/// This module implements the Table output format that kubectl uses to display
/// resources in a human-readable table format.
use rusternetes_common::resources::{Deployment, Node, Service, ServicePort, ServiceType};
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

/// Table for Pods with the columns and cells of upstream's printPod.
/// IP, NODE, NOMINATED NODE and READINESS GATES have priority 1 (`-o wide`).
pub fn pods_table(
    pods: Vec<rusternetes_common::resources::Pod>,
    resource_version: Option<String>,
) -> Table {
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
            "The aggregate status of the containers in this pod",
            0,
        )
        .add_column(
            "RESTARTS",
            "string",
            "",
            "The number of times the containers in this pod have been restarted and when the last container in this pod has restarted",
            0,
        )
        .add_column("AGE", "string", "", "Age of the pod", 0)
        .add_column("IP", "string", "", "IP address allocated to the pod", 1)
        .add_column("NODE", "string", "", "The node the pod is bound to", 1)
        .add_column(
            "NOMINATED NODE",
            "string",
            "",
            "The node preemption nominated for the pod",
            1,
        )
        .add_column(
            "READINESS GATES",
            "string",
            "",
            "How many of the pod's readiness gates are true",
            1,
        );

    for pod in pods {
        let cells = pod_cells(&pod);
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

/// Table for nodes, with upstream printNode's columns; the wide ones are priority 1
pub fn nodes_table(nodes: Vec<Node>, resource_version: Option<String>) -> Table {
    let mut table = Table::new()
        .add_column(
            "NAME",
            "string",
            "name",
            "Name must be unique within a namespace",
            0,
        )
        .add_column("STATUS", "string", "", "The status of the node", 0)
        .add_column("ROLES", "string", "", "The roles of the node", 0)
        .add_column("AGE", "string", "", "Age of the node", 0)
        .add_column(
            "VERSION",
            "string",
            "",
            "Kubelet Version reported by the node",
            0,
        )
        .add_column(
            "INTERNAL-IP",
            "string",
            "",
            "Addresses reachable to the node",
            1,
        )
        .add_column(
            "EXTERNAL-IP",
            "string",
            "",
            "Addresses reachable to the node",
            1,
        )
        .add_column("OS-IMAGE", "string", "", "OS Image reported by the node", 1)
        .add_column(
            "KERNEL-VERSION",
            "string",
            "",
            "Kernel Version reported by the node",
            1,
        )
        .add_column(
            "CONTAINER-RUNTIME",
            "string",
            "",
            "ContainerRuntime Version reported by the node",
            1,
        );

    for node in nodes {
        let cells = node_cells(&node);
        let object = serde_json::to_value(&node).ok();
        table = table.add_row(cells, object);
    }

    table.with_metadata(resource_version, None, None)
}

/// One node's cells, as upstream's printNode computes them
fn node_cells(node: &Node) -> Vec<serde_json::Value> {
    let status = node.status.as_ref();
    let ready = status
        .and_then(|s| s.conditions.as_ref())
        .and_then(|conditions| conditions.iter().find(|c| c.condition_type == "Ready"));
    let mut state = vec![match ready {
        Some(c) if c.status == "True" => "Ready",
        Some(_) => "NotReady",
        None => "Unknown",
    }];
    if node.spec.as_ref().and_then(|s| s.unschedulable) == Some(true) {
        state.push("SchedulingDisabled");
    }

    let roles: BTreeSet<&str> = node
        .metadata
        .labels
        .iter()
        .flatten()
        .filter_map(
            |(key, value)| match key.strip_prefix("node-role.kubernetes.io/") {
                Some(role) if !role.is_empty() => Some(role),
                None if key == "kubernetes.io/role" && !value.is_empty() => Some(value.as_str()),
                _ => None,
            },
        )
        .collect();
    let roles = if roles.is_empty() {
        "<none>".to_string()
    } else {
        roles.into_iter().collect::<Vec<_>>().join(",")
    };

    let address = |kind: &str| {
        status
            .and_then(|s| s.addresses.as_ref())
            .and_then(|addresses| addresses.iter().find(|a| a.address_type == kind))
            .map_or("<none>".to_string(), |a| a.address.clone())
    };
    let info = status.and_then(|s| s.node_info.as_ref());
    let reported = |field: fn(&rusternetes_common::resources::NodeSystemInfo) -> &String| {
        info.map(field)
            .filter(|v| !v.is_empty())
            .map_or("<unknown>".to_string(), |v| v.clone())
    };

    vec![
        node.metadata.name.clone().into(),
        state.join(",").into(),
        roles.into(),
        format_age(&node.metadata).into(),
        info.map(|i| i.kubelet_version.clone())
            .unwrap_or_default()
            .into(),
        address("InternalIP").into(),
        address("ExternalIP").into(),
        reported(|i| &i.os_image).into(),
        reported(|i| &i.kernel_version).into(),
        reported(|i| &i.container_runtime_version).into(),
    ]
}

/// Format age from metadata
fn format_age(metadata: &ObjectMeta) -> String {
    match metadata.creation_timestamp {
        Some(created) => format_since(created),
        None => "<unknown>".to_string(),
    }
}

/// Time since `t` in its largest whole unit: "3d", "5h", "2m", "9s"
pub(crate) fn format_since(t: chrono::DateTime<chrono::Utc>) -> String {
    let duration = chrono::Utc::now().signed_duration_since(t);
    if duration.num_days() > 0 {
        format!("{}d", duration.num_days())
    } else if duration.num_hours() > 0 {
        format!("{}h", duration.num_hours())
    } else if duration.num_minutes() > 0 {
        format!("{}m", duration.num_minutes())
    } else {
        format!("{}s", duration.num_seconds().max(0))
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

/// One pod's cells, as upstream's printPod computes them
fn pod_cells(pod: &rusternetes_common::resources::Pod) -> Vec<serde_json::Value> {
    use rusternetes_common::resources::ContainerState;
    use rusternetes_common::types::Phase;

    let spec = pod.spec.as_ref();
    let status = pod.status.as_ref();
    let init_specs = spec
        .and_then(|s| s.init_containers.as_deref())
        .unwrap_or_default();
    let restartable = |name: &str| {
        init_specs
            .iter()
            .any(|c| c.name == name && c.restart_policy.as_deref() == Some("Always"))
    };
    let conditions = status
        .and_then(|s| s.conditions.as_deref())
        .unwrap_or_default();
    let condition_true = |kind: &str| {
        conditions
            .iter()
            .any(|c| c.condition_type == kind && c.status == "True")
    };

    let phase = status.and_then(|s| s.phase.as_ref());
    let phase_name = match phase {
        Some(Phase::Pending) | None => "Pending",
        Some(Phase::Running) => "Running",
        Some(Phase::Succeeded) => "Succeeded",
        Some(Phase::Failed) => "Failed",
        Some(Phase::Unknown) => "Unknown",
        Some(Phase::Active) => "Active",
        Some(Phase::Terminating) => "Terminating",
    };
    let mut reason = status
        .and_then(|s| s.reason.clone())
        .filter(|r| !r.is_empty())
        .unwrap_or_else(|| phase_name.to_string());
    if conditions.iter().any(|c| {
        c.condition_type == "PodScheduled" && c.reason.as_deref() == Some("SchedulingGated")
    }) {
        reason = "SchedulingGated".to_string();
    }

    let total = spec.map_or(0, |s| s.containers.len())
        + init_specs
            .iter()
            .filter(|c| c.restart_policy.as_deref() == Some("Always"))
            .count();
    let mut ready = 0;
    let mut restarts = 0;
    let mut restartable_restarts = 0;
    let mut last_restart = None;
    let mut last_restartable_restart = None;

    let mut initializing = false;
    let init_statuses = status
        .and_then(|s| s.init_container_statuses.as_deref())
        .unwrap_or_default();
    for (i, c) in init_statuses.iter().enumerate() {
        let finished = last_finished_at(c);
        restarts += c.restart_count;
        last_restart = last_restart.max(finished);
        if restartable(&c.name) {
            restartable_restarts += c.restart_count;
            last_restartable_restart = last_restartable_restart.max(finished);
        }
        match &c.state {
            Some(ContainerState::Terminated { exit_code: 0, .. }) => continue,
            _ if restartable(&c.name) && c.started == Some(true) => {
                if c.ready {
                    ready += 1;
                }
                continue;
            }
            Some(ContainerState::Terminated {
                reason: r,
                signal,
                exit_code,
                ..
            }) => {
                reason = match r.as_deref().filter(|r| !r.is_empty()) {
                    Some(r) => format!("Init:{r}"),
                    None => match signal.filter(|s| *s != 0) {
                        Some(s) => format!("Init:Signal:{s}"),
                        None => format!("Init:ExitCode:{exit_code}"),
                    },
                };
            }
            Some(ContainerState::Waiting {
                reason: Some(r), ..
            }) if !r.is_empty() && r != "PodInitializing" => {
                reason = format!("Init:{r}");
            }
            _ => reason = format!("Init:{}/{}", i, init_specs.len()),
        }
        initializing = true;
        break;
    }

    if !initializing || condition_true("Initialized") {
        restarts = restartable_restarts;
        last_restart = last_restartable_restart;
        let mut has_running = false;
        let statuses = status
            .and_then(|s| s.container_statuses.as_deref())
            .unwrap_or_default();
        for c in statuses.iter().rev() {
            restarts += c.restart_count;
            last_restart = last_restart.max(last_finished_at(c));
            match &c.state {
                Some(ContainerState::Waiting {
                    reason: Some(r), ..
                }) if !r.is_empty() => {
                    reason = r.clone();
                }
                Some(ContainerState::Terminated {
                    reason: Some(r), ..
                }) if !r.is_empty() => {
                    reason = r.clone();
                }
                Some(ContainerState::Terminated {
                    signal, exit_code, ..
                }) => {
                    reason = match signal.filter(|s| *s != 0) {
                        Some(s) => format!("Signal:{s}"),
                        None => format!("ExitCode:{exit_code}"),
                    };
                }
                Some(ContainerState::Running { .. }) if c.ready => {
                    has_running = true;
                    ready += 1;
                }
                _ => {}
            }
        }
        if reason == "Completed" && has_running {
            reason = if condition_true("Ready") {
                "Running"
            } else {
                "NotReady"
            }
            .to_string();
        }
    }

    if pod.metadata.deletion_timestamp.is_some() {
        if status.and_then(|s| s.reason.as_deref()) == Some("NodeLost") {
            reason = "Unknown".to_string();
        } else if !matches!(phase, Some(Phase::Succeeded) | Some(Phase::Failed)) {
            reason = "Terminating".to_string();
        }
    }

    let restarts = match last_restart {
        Some(t) if restarts != 0 => format!("{} ({} ago)", restarts, format_since(t)),
        _ => restarts.to_string(),
    };
    let none = || "<none>".to_string();
    let ip = status
        .and_then(|s| {
            s.pod_i_ps
                .as_ref()
                .and_then(|ips| ips.first())
                .map(|ip| ip.ip.clone())
                .or_else(|| s.pod_ip.clone())
        })
        .filter(|ip| !ip.is_empty())
        .unwrap_or_else(none);
    let node = spec
        .and_then(|s| s.node_name.clone())
        .filter(|n| !n.is_empty())
        .unwrap_or_else(none);
    let nominated = status
        .and_then(|s| s.nominated_node_name.clone())
        .filter(|n| !n.is_empty())
        .unwrap_or_else(none);
    let gates = spec
        .and_then(|s| s.readiness_gates.as_deref())
        .unwrap_or_default();
    let readiness_gates = if gates.is_empty() {
        none()
    } else {
        let met = gates
            .iter()
            .filter(|g| {
                conditions
                    .iter()
                    .find(|c| c.condition_type == g.condition_type)
                    .is_some_and(|c| c.status == "True")
            })
            .count();
        format!("{}/{}", met, gates.len())
    };

    [
        pod.metadata.name.clone(),
        format!("{}/{}", ready, total),
        reason,
        restarts,
        format_age(&pod.metadata),
        ip,
        node,
        nominated,
        readiness_gates,
    ]
    .into_iter()
    .map(serde_json::Value::String)
    .collect()
}

/// When the container last terminated, from its lastState
fn last_finished_at(
    c: &rusternetes_common::resources::ContainerStatus,
) -> Option<chrono::DateTime<chrono::Utc>> {
    match &c.last_state {
        Some(rusternetes_common::resources::ContainerState::Terminated { finished_at, .. }) => {
            *finished_at
        }
        _ => None,
    }
}

#[cfg(test)]
mod pod_table_tests {
    use super::*;

    fn pod_row(spec: serde_json::Value, status: serde_json::Value) -> Vec<String> {
        let pod: rusternetes_common::resources::Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "p"},
            "spec": spec,
            "status": status,
        }))
        .unwrap();
        let mut cells: Vec<String> = pod_cells(&pod)
            .into_iter()
            .map(|c| c.as_str().unwrap().to_string())
            .collect();
        cells.remove(4); // AGE
        cells.remove(0); // NAME
        cells
    }

    fn containers(names: &[&str]) -> serde_json::Value {
        names
            .iter()
            .map(|n| serde_json::json!({"name": n, "image": "busybox"}))
            .collect()
    }

    fn waiting(name: &str, reason: &str) -> serde_json::Value {
        serde_json::json!({"name": name, "ready": false, "restartCount": 0,
            "state": {"waiting": {"reason": reason}}})
    }

    fn running(name: &str, ready: bool) -> serde_json::Value {
        serde_json::json!({"name": name, "ready": ready, "restartCount": 0,
            "state": {"running": {}}})
    }

    fn terminated(name: &str, exit_code: i32, reason: Option<&str>) -> serde_json::Value {
        serde_json::json!({"name": name, "ready": false, "restartCount": 0,
            "state": {"terminated": {"exitCode": exit_code, "reason": reason}}})
    }

    #[test]
    fn test_pods_table_columns() {
        let table = pods_table(Vec::new(), None);
        let columns: Vec<(&str, &str, i32)> = table
            .column_definitions
            .iter()
            .map(|c| (c.name.as_str(), c.column_type.as_str(), c.priority))
            .collect();
        assert_eq!(
            columns,
            vec![
                ("NAME", "string", 0),
                ("READY", "string", 0),
                ("STATUS", "string", 0),
                ("RESTARTS", "string", 0),
                ("AGE", "string", 0),
                ("IP", "string", 1),
                ("NODE", "string", 1),
                ("NOMINATED NODE", "string", 1),
                ("READINESS GATES", "string", 1),
            ]
        );
    }

    #[test]
    fn test_pod_ready_and_status() {
        let two = || serde_json::json!({"containers": containers(&["a", "b"])});
        let one = || serde_json::json!({"containers": containers(&["a"])});
        let cases = [
            // Not started yet: READY counts the spec's containers.
            (
                two(),
                serde_json::json!({"phase": "Pending"}),
                "0/2",
                "Pending",
            ),
            (
                one(),
                serde_json::json!({"phase": "Pending", "reason": "ImagePullBackOff",
                    "containerStatuses": [waiting("a", "ImagePullBackOff")]}),
                "0/1",
                "ImagePullBackOff",
            ),
            (
                two(),
                serde_json::json!({"phase": "Running",
                    "containerStatuses": [running("a", true), waiting("b", "CrashLoopBackOff")]}),
                "1/2",
                "CrashLoopBackOff",
            ),
            (
                one(),
                serde_json::json!({"phase": "Failed",
                    "containerStatuses": [terminated("a", 3, Some("Error"))]}),
                "0/1",
                "Error",
            ),
            (
                one(),
                serde_json::json!({"phase": "Failed",
                    "containerStatuses": [terminated("a", 137, None)]}),
                "0/1",
                "ExitCode:137",
            ),
            (
                one(),
                serde_json::json!({"phase": "Succeeded",
                    "containerStatuses": [terminated("a", 0, Some("Completed"))]}),
                "0/1",
                "Completed",
            ),
            // One container completed, one still running.
            (
                two(),
                serde_json::json!({"phase": "Running",
                    "conditions": [{"type": "Ready", "status": "False"}],
                    "containerStatuses": [terminated("a", 0, Some("Completed")), running("b", true)]}),
                "1/2",
                "NotReady",
            ),
            (
                two(),
                serde_json::json!({"phase": "Running",
                    "containerStatuses": [running("a", true), running("b", true)]}),
                "2/2",
                "Running",
            ),
            (
                one(),
                serde_json::json!({"phase": "Pending",
                    "conditions": [{"type": "PodScheduled", "status": "False", "reason": "SchedulingGated"}]}),
                "0/1",
                "SchedulingGated",
            ),
        ];
        for (spec, status, ready, reason) in cases {
            let row = pod_row(spec, status.clone());
            assert_eq!(
                (row[0].as_str(), row[1].as_str()),
                (ready, reason),
                "{status}"
            );
        }
    }

    #[test]
    fn test_pod_init_container_status() {
        let spec = serde_json::json!({
            "initContainers": containers(&["init-a", "init-b"]),
            "containers": containers(&["app"]),
        });
        let cases = [
            (
                serde_json::json!([
                    terminated("init-a", 0, Some("Completed")),
                    running("init-b", false)
                ]),
                "Init:1/2",
            ),
            (
                serde_json::json!([waiting("init-a", "ErrImagePull")]),
                "Init:ErrImagePull",
            ),
            (
                serde_json::json!([terminated("init-a", 1, Some("Error"))]),
                "Init:Error",
            ),
            (
                serde_json::json!([terminated("init-a", 2, None)]),
                "Init:ExitCode:2",
            ),
        ];
        for (init_statuses, reason) in cases {
            let row = pod_row(
                spec.clone(),
                serde_json::json!({"phase": "Pending", "initContainerStatuses": init_statuses}),
            );
            assert_eq!((row[0].as_str(), row[1].as_str()), ("0/1", reason));
        }

        // A sidecar (restartable init container) counts toward READY.
        let row = pod_row(
            serde_json::json!({
                "initContainers": [{"name": "sidecar", "image": "envoy", "restartPolicy": "Always"}],
                "containers": containers(&["app"]),
            }),
            serde_json::json!({
                "phase": "Running",
                "conditions": [{"type": "Initialized", "status": "True"}],
                "initContainerStatuses": [{"name": "sidecar", "ready": true, "restartCount": 0,
                    "started": true, "state": {"running": {}}}],
                "containerStatuses": [running("app", true)],
            }),
        );
        assert_eq!((row[0].as_str(), row[1].as_str()), ("2/2", "Running"));
    }

    #[test]
    fn test_pod_restarts_terminating_and_wide_cells() {
        let finished = (chrono::Utc::now() - chrono::Duration::seconds(125)).to_rfc3339();
        let pod: rusternetes_common::resources::Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "web", "deletionTimestamp": chrono::Utc::now().to_rfc3339()},
            "spec": {
                "containers": containers(&["a"]),
                "nodeName": "node-1",
                "readinessGates": [{"conditionType": "example.com/lb"}, {"conditionType": "example.com/dns"}],
            },
            "status": {
                "phase": "Running",
                "podIPs": [{"ip": "10.0.0.7"}],
                "nominatedNodeName": "node-2",
                "conditions": [{"type": "example.com/lb", "status": "True"},
                               {"type": "example.com/dns", "status": "False"}],
                "containerStatuses": [{"name": "a", "ready": true, "restartCount": 4,
                    "state": {"running": {}},
                    "lastState": {"terminated": {"exitCode": 1, "finishedAt": finished}}}],
            },
        }))
        .unwrap();
        let table = pods_table(vec![pod], Some("9".to_string()));
        let mut cells: Vec<&str> = table.rows[0]
            .cells
            .iter()
            .map(|c| c.as_str().unwrap())
            .collect();
        cells.remove(4); // AGE
        assert_eq!(
            cells,
            [
                "web",
                "1/1",
                "Terminating",
                "4 (2m ago)",
                "10.0.0.7",
                "node-1",
                "node-2",
                "1/2"
            ]
        );
        assert_eq!(table.metadata.resource_version, Some("9".to_string()));
        assert!(table.rows[0].object.is_some());

        let row = pod_row(
            serde_json::json!({"containers": containers(&["a"])}),
            serde_json::json!({}),
        );
        assert_eq!(
            row,
            ["0/1", "Pending", "0", "<none>", "<none>", "<none>", "<none>"]
        );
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

#[cfg(test)]
mod node_table_tests {
    use super::*;

    fn node_row(node: serde_json::Value) -> Vec<String> {
        let node: Node = serde_json::from_value(node).unwrap();
        let mut cells: Vec<String> = node_cells(&node)
            .into_iter()
            .map(|c| c.as_str().unwrap().to_string())
            .collect();
        cells.remove(3); // AGE
        cells
    }

    #[test]
    fn a_reporting_node_shows_its_status_roles_and_system_info() {
        let row = node_row(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {"name": "node-1", "labels": {
                "node-role.kubernetes.io/control-plane": "",
                "node-role.kubernetes.io/worker": "",
                "kubernetes.io/hostname": "node-1"
            }},
            "spec": {"unschedulable": true},
            "status": {
                "conditions": [
                    {"type": "MemoryPressure", "status": "False"},
                    {"type": "Ready", "status": "True"}
                ],
                "addresses": [
                    {"type": "Hostname", "address": "node-1"},
                    {"type": "InternalIP", "address": "172.18.0.3"}
                ],
                "nodeInfo": {
                    "kubeletVersion": "v1.37.2",
                    "osImage": "Debian GNU/Linux 12",
                    "kernelVersion": "6.10.14",
                    "containerRuntimeVersion": "docker://27.4.0"
                }
            }
        }));
        assert_eq!(
            row,
            [
                "node-1",
                "Ready,SchedulingDisabled",
                "control-plane,worker",
                "v1.37.2",
                "172.18.0.3",
                "<none>",
                "Debian GNU/Linux 12",
                "6.10.14",
                "docker://27.4.0",
            ]
        );
    }

    #[test]
    fn a_node_that_reports_nothing_shows_placeholders() {
        let row = node_row(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {"name": "new", "labels": {"kubernetes.io/role": "edge"}}
        }));
        assert_eq!(
            row,
            [
                "new",
                "Unknown",
                "edge",
                "",
                "<none>",
                "<none>",
                "<unknown>",
                "<unknown>",
                "<unknown>"
            ]
        );

        let not_ready = node_row(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {"name": "gone"},
            "status": {"conditions": [{"type": "Ready", "status": "Unknown"}]}
        }));
        assert_eq!(&not_ready[1..3], ["NotReady", "<none>"]);
    }
}

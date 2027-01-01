use rusternetes_common::resources::{
    Node, NodeSelector, NodeSelectorRequirement, NodeSelectorTerm, Pod, Taint, Toleration,
    TopologySpreadConstraint,
};
use std::collections::HashMap;
use tracing::debug;

/// Scoring result for a node
#[derive(Debug, Clone)]
pub struct NodeScore {
    pub node_name: String,
    pub score: i32,
}

/// Check if pod tolerates all node taints
pub fn check_taints_tolerations(node: &Node, pod: &Pod) -> bool {
    let node_taints = match &node.spec {
        Some(spec) => match &spec.taints {
            Some(taints) => taints,
            None => return true, // No taints, pod can be scheduled
        },
        None => return true, // No spec, no taints
    };

    let pod_tolerations = match &pod.spec.as_ref().unwrap().tolerations {
        Some(tolerations) => tolerations,
        None => {
            // No tolerations, check if there are any NoSchedule or NoExecute taints
            return !node_taints
                .iter()
                .any(|t| t.effect == "NoSchedule" || t.effect == "NoExecute");
        }
    };

    // Check each taint to see if there's a matching toleration
    for taint in node_taints {
        if !taint_is_tolerated(taint, pod_tolerations) {
            debug!(
                "Pod {} does not tolerate taint {:?} on node {}",
                pod.metadata.name, taint, node.metadata.name
            );
            return false;
        }
    }

    true
}

/// Check if a specific taint is tolerated by any of the tolerations
fn taint_is_tolerated(taint: &Taint, tolerations: &[Toleration]) -> bool {
    // PreferNoSchedule is a soft constraint, always tolerated for hard scheduling
    if taint.effect == "PreferNoSchedule" {
        return true;
    }

    for toleration in tolerations {
        if toleration_matches_taint(toleration, taint) {
            return true;
        }
    }

    false
}

/// Check if a toleration matches a taint
fn toleration_matches_taint(toleration: &Toleration, taint: &Taint) -> bool {
    let operator = toleration.operator.as_deref().unwrap_or("Equal");

    // Check effect
    if let Some(ref effect) = toleration.effect {
        if effect != &taint.effect {
            return false;
        }
    }

    // Check operator
    match operator {
        "Exists" => {
            // If key is empty, tolerate all taints
            if toleration.key.is_none() {
                return true;
            }
            // Otherwise check key matches
            toleration.key.as_ref() == Some(&taint.key)
        }
        "Equal" => {
            // Both key and value must match
            toleration.key.as_ref() == Some(&taint.key)
                && toleration.value.as_ref() == taint.value.as_ref()
        }
        _ => false,
    }
}

/// Check node affinity requirements
pub fn check_node_affinity(node: &Node, pod: &Pod) -> (bool, i32) {
    let affinity = match &pod.spec.as_ref().unwrap().affinity {
        Some(a) => a,
        None => return (true, 0), // No affinity requirements
    };

    let node_affinity = match &affinity.node_affinity {
        Some(na) => na,
        None => return (true, 0),
    };

    // Check required node affinity (hard requirement)
    if let Some(ref required) = node_affinity.required_during_scheduling_ignored_during_execution {
        if !matches_node_selector(node, required) {
            return (false, 0);
        }
    }

    // Calculate score from preferred node affinity (soft requirement)
    let mut score = 0;
    if let Some(ref preferred) = node_affinity.preferred_during_scheduling_ignored_during_execution
    {
        for pref in preferred {
            if matches_node_selector_term(node, &pref.preference) {
                score += pref.weight;
            }
        }
    }

    (true, score)
}

/// Check pod affinity requirements
/// Returns (passes_hard_requirements, score)
pub fn check_pod_affinity(node: &Node, pod: &Pod, all_pods: &[Pod]) -> (bool, i32) {
    let affinity = match &pod.spec.as_ref().unwrap().affinity {
        Some(a) => a,
        None => return (true, 0), // No affinity requirements
    };

    let pod_affinity = match &affinity.pod_affinity {
        Some(pa) => pa,
        None => return (true, 0),
    };

    // Check required pod affinity (hard requirement)
    if let Some(ref required) = pod_affinity.required_during_scheduling_ignored_during_execution {
        for term in required {
            if !matches_pod_affinity_term(node, pod, term, all_pods, true) {
                debug!(
                    "Pod {} does not meet hard pod affinity requirement on node {}",
                    pod.metadata.name, node.metadata.name
                );
                return (false, 0);
            }
        }
    }

    // Calculate score from preferred pod affinity (soft requirement)
    let mut score = 0;
    if let Some(ref preferred) = pod_affinity.preferred_during_scheduling_ignored_during_execution {
        for weighted_term in preferred {
            if matches_pod_affinity_term(
                node,
                pod,
                &weighted_term.pod_affinity_term,
                all_pods,
                true,
            ) {
                score += weighted_term.weight;
            }
        }
    }

    (true, score)
}

/// Check pod anti-affinity requirements
/// Returns (passes_hard_requirements, score_penalty)
pub fn check_pod_anti_affinity(node: &Node, pod: &Pod, all_pods: &[Pod]) -> (bool, i32) {
    let affinity = match &pod.spec.as_ref().unwrap().affinity {
        Some(a) => a,
        None => return (true, 0), // No anti-affinity requirements
    };

    let pod_anti_affinity = match &affinity.pod_anti_affinity {
        Some(paa) => paa,
        None => return (true, 0),
    };

    // Check required pod anti-affinity (hard requirement)
    if let Some(ref required) =
        pod_anti_affinity.required_during_scheduling_ignored_during_execution
    {
        for term in required {
            // For anti-affinity, we check if matching pods exist
            // If they do, we CANNOT schedule on this node
            if matches_pod_affinity_term(node, pod, term, all_pods, false) {
                debug!(
                    "Pod {} violates hard pod anti-affinity requirement on node {}",
                    pod.metadata.name, node.metadata.name
                );
                return (false, 0);
            }
        }
    }

    // Calculate score penalty from preferred pod anti-affinity (soft requirement)
    let mut penalty = 0;
    if let Some(ref preferred) =
        pod_anti_affinity.preferred_during_scheduling_ignored_during_execution
    {
        for weighted_term in preferred {
            if matches_pod_affinity_term(
                node,
                pod,
                &weighted_term.pod_affinity_term,
                all_pods,
                false,
            ) {
                penalty += weighted_term.weight;
            }
        }
    }

    (true, penalty)
}

/// Check if node matches a node selector
fn matches_node_selector(node: &Node, selector: &NodeSelector) -> bool {
    // At least one term must match (OR logic)
    selector
        .node_selector_terms
        .iter()
        .any(|term| matches_node_selector_term(node, term))
}

/// Check if node matches a single node selector term
fn matches_node_selector_term(node: &Node, term: &NodeSelectorTerm) -> bool {
    // Check match expressions (labels)
    if let Some(ref expressions) = term.match_expressions {
        if !expressions
            .iter()
            .all(|expr| matches_node_selector_requirement(node, expr, true))
        {
            return false;
        }
    }

    // Check match fields
    if let Some(ref fields) = term.match_fields {
        if !fields
            .iter()
            .all(|expr| matches_node_selector_requirement(node, expr, false))
        {
            return false;
        }
    }

    true
}

/// Check if node matches a selector requirement
fn matches_node_selector_requirement(
    node: &Node,
    requirement: &NodeSelectorRequirement,
    is_label: bool,
) -> bool {
    let value = if is_label {
        // Get from node labels
        node.metadata
            .labels
            .as_ref()
            .and_then(|labels| labels.get(&requirement.key))
            .map(|s| s.as_str())
    } else {
        // Get from node fields
        get_node_field(node, &requirement.key)
    };

    let values = requirement.values.as_deref().unwrap_or(&[]);

    match requirement.operator.as_str() {
        "In" => value
            .map(|v| values.contains(&v.to_string()))
            .unwrap_or(false),
        "NotIn" => !value
            .map(|v| values.contains(&v.to_string()))
            .unwrap_or(false),
        "Exists" => value.is_some(),
        "DoesNotExist" => value.is_none(),
        "Gt" => {
            if let Some(v) = value {
                if let Ok(node_val) = v.parse::<i64>() {
                    if !values.is_empty() {
                        if let Ok(req_val) = values[0].parse::<i64>() {
                            return node_val > req_val;
                        }
                    }
                }
            }
            false
        }
        "Lt" => {
            if let Some(v) = value {
                if let Ok(node_val) = v.parse::<i64>() {
                    if !values.is_empty() {
                        if let Ok(req_val) = values[0].parse::<i64>() {
                            return node_val < req_val;
                        }
                    }
                }
            }
            false
        }
        _ => false,
    }
}

/// Get a field value from a node
fn get_node_field<'a>(node: &'a Node, field: &str) -> Option<&'a str> {
    match field {
        "metadata.name" => Some(&node.metadata.name),
        "metadata.namespace" => node.metadata.namespace.as_deref(),
        _ => None,
    }
}

/// Match a label selector against pod labels
fn match_selector(
    selector: &rusternetes_common::types::LabelSelector,
    labels: &Option<std::collections::HashMap<String, String>>,
) -> bool {
    // Check matchLabels
    if let Some(ref match_labels) = selector.match_labels {
        let pod_labels = match labels {
            Some(l) => l,
            None => return match_labels.is_empty(),
        };

        for (key, value) in match_labels {
            if pod_labels.get(key) != Some(value) {
                return false;
            }
        }
    }

    // Check matchExpressions
    if let Some(ref match_expressions) = selector.match_expressions {
        let pod_labels = labels.as_ref();

        for expr in match_expressions {
            let label_value = pod_labels.and_then(|l| l.get(&expr.key));
            let values = expr.values.as_deref().unwrap_or(&[]);

            let matches = match expr.operator.as_str() {
                "In" => label_value
                    .map(|v| values.contains(&v.as_str().to_string()))
                    .unwrap_or(false),
                "NotIn" => !label_value
                    .map(|v| values.contains(&v.as_str().to_string()))
                    .unwrap_or(false),
                "Exists" => label_value.is_some(),
                "DoesNotExist" => label_value.is_none(),
                _ => false,
            };

            if !matches {
                return false;
            }
        }
    }

    true
}

/// Check if a pod affinity term matches
/// For affinity (is_affinity=true): returns true if matching pods exist on node's topology
/// For anti-affinity (is_affinity=false): returns true if matching pods exist (indicating a conflict)
fn matches_pod_affinity_term(
    node: &Node,
    _pod: &Pod,
    term: &rusternetes_common::resources::PodAffinityTerm,
    all_pods: &[Pod],
    _is_affinity: bool,
) -> bool {
    // Get the topology key value from the node
    let _topology_value = match node.metadata.labels.as_ref() {
        Some(labels) => match labels.get(&term.topology_key) {
            Some(v) => v,
            None => {
                // Node doesn't have the topology key label
                return false;
            }
        },
        None => return false,
    };

    // Find all pods scheduled on nodes with the same topology value
    let matching_pods: Vec<&Pod> = all_pods
        .iter()
        .filter(|p| {
            // Skip pods that aren't scheduled yet
            if p.spec.as_ref().and_then(|s| s.node_name.as_ref()).is_none() {
                return false;
            }
            // A finished pod (Succeeded, Failed) holds no place on its node.
            if matches!(
                p.status.as_ref().and_then(|s| s.phase.as_ref()),
                Some(rusternetes_common::types::Phase::Succeeded)
                    | Some(rusternetes_common::types::Phase::Failed)
            ) {
                return false;
            }

            // Check if pod matches the label selector
            if !match_selector(&term.label_selector, &p.metadata.labels) {
                return false;
            }

            // Check namespace constraint
            if let Some(ref namespaces) = term.namespaces {
                let pod_ns = p.metadata.namespace.as_deref().unwrap_or("default");
                if !namespaces.contains(&pod_ns.to_string()) {
                    return false;
                }
            }

            // The pod must be in this node's topology domain. With the
            // per-node key that is this node itself; other keys need every
            // node's labels, which this check does not have: any matching
            // pod counts there (stricter than Kubernetes, never looser).
            if term.topology_key == "kubernetes.io/hostname" {
                return p.spec.as_ref().and_then(|s| s.node_name.as_deref())
                    == Some(node.metadata.name.as_str());
            }
            true
        })
        .collect();

    !matching_pods.is_empty()
}

/// Check if a pod's hostPort requirements conflict with pods already scheduled on the node.
/// Two pods conflict if they use the same hostPort AND the same protocol AND overlapping hostIPs.
/// A hostIP of "0.0.0.0", "::", or "" (empty/unset) means "all interfaces" and overlaps with
/// any other hostIP.
pub fn check_host_port_conflicts(node: &Node, pod: &Pod, all_pods: &[Pod]) -> bool {
    // Collect hostPorts requested by the incoming pod
    let incoming_ports = collect_host_ports(pod);
    if incoming_ports.is_empty() {
        return true; // No hostPort requirements, no conflict possible
    }

    let node_name = &node.metadata.name;

    // Collect hostPorts already in use on this node
    for existing_pod in all_pods {
        // Only consider pods scheduled on this node
        let on_this_node = existing_pod
            .spec
            .as_ref()
            .and_then(|s| s.node_name.as_ref())
            .map(|n| n == node_name)
            .unwrap_or(false);
        if !on_this_node {
            continue;
        }

        // K8s tracks UsedPorts for ALL pods assigned to a node (including
        // Pending). Only skip terminal pods (Succeeded/Failed) and terminating.
        let phase = existing_pod.status.as_ref().and_then(|s| s.phase.as_ref());
        if matches!(
            phase,
            Some(rusternetes_common::types::Phase::Succeeded)
                | Some(rusternetes_common::types::Phase::Failed)
        ) {
            continue;
        }
        if existing_pod.metadata.deletion_timestamp.is_some() {
            continue;
        }

        let existing_ports = collect_host_ports(existing_pod);
        for (inc_port, inc_protocol, inc_ip) in &incoming_ports {
            for (ex_port, ex_protocol, ex_ip) in &existing_ports {
                if inc_port == ex_port
                    && inc_protocol == ex_protocol
                    && host_ips_overlap(inc_ip, ex_ip)
                {
                    debug!(
                        "HostPort conflict: port {} protocol {} hostIP {} vs {} on node {}",
                        inc_port, inc_protocol, inc_ip, ex_ip, node_name
                    );
                    return false;
                }
            }
        }
    }

    true
}

/// Collect all (hostPort, protocol, hostIP) tuples from a pod's containers.
fn collect_host_ports(pod: &Pod) -> Vec<(u16, String, String)> {
    let mut result = Vec::new();
    if let Some(spec) = &pod.spec {
        for container in &spec.containers {
            if let Some(ports) = &container.ports {
                for port in ports {
                    if let Some(host_port) = port.host_port.filter(|&hp| hp > 0) {
                        let protocol = port.protocol.clone().unwrap_or_else(|| "TCP".to_string());
                        let host_ip = port.host_ip.clone().unwrap_or_default();
                        result.push((host_port, protocol, host_ip));
                    }
                }
            }
        }
        // Also check init containers
        if let Some(init_containers) = &spec.init_containers {
            for container in init_containers {
                if let Some(ports) = &container.ports {
                    for port in ports {
                        if let Some(host_port) = port.host_port.filter(|&hp| hp > 0) {
                            let protocol =
                                port.protocol.clone().unwrap_or_else(|| "TCP".to_string());
                            let host_ip = port.host_ip.clone().unwrap_or_default();
                            result.push((host_port, protocol, host_ip));
                        }
                    }
                }
            }
        }
    }
    result
}

/// Check if two hostIP values overlap.
/// "0.0.0.0", "::", and "" all mean "all interfaces" and overlap with everything.
fn host_ips_overlap(ip1: &str, ip2: &str) -> bool {
    let wildcard = |ip: &str| ip.is_empty() || ip == "0.0.0.0" || ip == "::";
    if wildcard(ip1) || wildcard(ip2) {
        return true;
    }
    ip1 == ip2
}

/// Calculate resource-based node score
pub fn calculate_resource_score(node: &Node, pod: &Pod) -> i32 {
    calculate_resource_score_with_pods(node, pod, &[])
}

/// Calculate resource score accounting for pods already scheduled on the node.
/// Returns 0 if the node can't fit the pod, otherwise a score 1-100.
pub fn calculate_resource_score_with_pods(node: &Node, pod: &Pod, all_pods: &[Pod]) -> i32 {
    let allocatable = match &node.status {
        Some(status) => match &status.allocatable {
            Some(a) => a,
            None => return 50,
        },
        None => return 50,
    };

    let requests = pod_requests(pod);
    let cpu_request = requests.get("cpu").copied().unwrap_or(0);
    let memory_request = requests.get("memory").copied().unwrap_or(0);

    // Calculate total allocatable
    let total_cpu = allocatable
        .get("cpu")
        .map(|s| parse_resource_quantity(s, "cpu"))
        .unwrap_or(0);
    let total_memory = allocatable
        .get("memory")
        .map(|s| parse_resource_quantity(s, "memory"))
        .unwrap_or(0);

    // Subtract resources used by pods already scheduled on this node.
    // K8s checks ALL resources (cpu, memory, AND extended resources like fakecpu).
    let mut used_cpu = 0i64;
    let mut used_memory = 0i64;
    let mut used_extended: std::collections::HashMap<String, i64> =
        std::collections::HashMap::new();
    let node_name = &node.metadata.name;
    for existing_pod in all_pods {
        let scheduled_on_this_node = existing_pod
            .spec
            .as_ref()
            .and_then(|s| s.node_name.as_ref())
            .map(|n| n == node_name)
            .unwrap_or(false);
        if !scheduled_on_this_node {
            continue;
        }
        // K8s tracks UsedPorts for ALL pods assigned to a node (including
        // Pending). Only skip terminal pods (Succeeded/Failed) and terminating.
        let phase = existing_pod.status.as_ref().and_then(|s| s.phase.as_ref());
        if matches!(
            phase,
            Some(rusternetes_common::types::Phase::Succeeded)
                | Some(rusternetes_common::types::Phase::Failed)
        ) {
            continue;
        }
        if existing_pod.metadata.deletion_timestamp.is_some() {
            continue;
        }
        if let Some(spec) = &existing_pod.spec {
            for container in &spec.containers {
                if let Some(ref resources) = container.resources {
                    if let Some(ref requests) = resources.requests {
                        if let Some(cpu) = requests.get("cpu") {
                            used_cpu += parse_resource_quantity(cpu, "cpu");
                        }
                        if let Some(memory) = requests.get("memory") {
                            used_memory += parse_resource_quantity(memory, "memory");
                        }
                        // Track extended resource usage
                        for (key, val) in requests {
                            if !matches!(key.as_str(), "cpu" | "memory") {
                                *used_extended.entry(key.clone()).or_insert(0) +=
                                    parse_resource_quantity(val, key);
                            }
                        }
                    }
                }
            }
        }
    }

    // Check extended resources requested by the pod against node allocatable.
    // If ANY extended resource is insufficient, return 0 (can't schedule).
    for (key, requested) in &requests {
        if matches!(key.as_str(), "cpu" | "memory" | "pods") {
            continue;
        }

        let capacity = allocatable
            .get(key)
            .map_or(0, |qty| parse_resource_quantity(qty, key));
        let used = used_extended.get(key).copied().unwrap_or(0);
        if *requested > capacity.saturating_sub(used) {
            return 0;
        }
    }

    let available_cpu = total_cpu - used_cpu;
    let available_memory = total_memory - used_memory;

    // If node can't fit the pod, return 0
    if cpu_request > available_cpu || memory_request > available_memory {
        return 0;
    }

    // Calculate score based on remaining capacity (0-100)
    // Higher remaining capacity = higher score (balanced scheduling)
    let cpu_score = if available_cpu > 0 {
        ((available_cpu - cpu_request) * 100 / available_cpu) as i32
    } else {
        0
    };

    let memory_score = if available_memory > 0 {
        ((available_memory - memory_request) * 100 / available_memory) as i32
    } else {
        0
    };

    // Return average score.
    // Zero is reserved for a pod that does not fit.
    ((cpu_score + memory_score) / 2).max(1)
}

fn pod_requests(pod: &Pod) -> std::collections::HashMap<String, i64> {
    let mut total = std::collections::HashMap::<String, i64>::new();

    for container in pod.spec.iter().flat_map(|spec| &spec.containers) {
        if let Some(requests) = container
            .resources
            .as_ref()
            .and_then(|r| r.requests.as_ref())
        {
            for (key, quantity) in requests {
                let sum = total.entry(key.clone()).or_default();
                *sum = sum.saturating_add(parse_resource_quantity(quantity, key));
            }
        }
    }

    total
}

/// Suffix multipliers for the Kubernetes `resource.Quantity` grammar.
///
/// Ordered longest-first so that the two-character binary suffixes match
/// before the single-character decimal ones (`"1Mi"` must not be read as
/// `"1M"` followed by a stray `i`).
const QUANTITY_SUFFIXES: &[(&str, f64)] = &[
    // binarySI
    ("Ki", 1024.0),
    ("Mi", 1_048_576.0),
    ("Gi", 1_073_741_824.0),
    ("Ti", 1_099_511_627_776.0),
    ("Pi", 1_125_899_906_842_624.0),
    ("Ei", 1_152_921_504_606_846_976.0),
    // decimalSI
    ("m", 0.001),
    ("k", 1_000.0),
    ("M", 1_000_000.0),
    ("G", 1_000_000_000.0),
    ("T", 1_000_000_000_000.0),
    ("P", 1_000_000_000_000_000.0),
    ("E", 1_000_000_000_000_000_000.0),
];

/// Parse a Kubernetes `resource.Quantity` string into its scalar value.
///
/// Implements the upstream grammar from
/// `k8s.io/apimachinery/pkg/api/resource/quantity.go`:
///
/// ```text
/// <quantity>        ::= <signedNumber><suffix>
/// <number>          ::= <digits> | <digits>.<digits> | <digits>. | .<digits>
/// <suffix>          ::= <binarySI> | <decimalExponent> | <decimalSI>
/// <binarySI>        ::= Ki | Mi | Gi | Ti | Pi | Ei
/// <decimalSI>       ::= m | "" | k | M | G | T | P | E
/// <decimalExponent> ::= "e" <signedNumber> | "E" <signedNumber>
/// ```
///
/// Note that `<number>` permits a decimal point with *every* suffix, so
/// `"0.5Gi"` is as valid as `"512Mi"` and denotes the same 536870912 bytes.
///
/// Returns `None` for input that is not a well-formed finite quantity.
fn parse_quantity_value(quantity: &str) -> Option<f64> {
    let quantity = quantity.trim();
    if quantity.is_empty() {
        return None;
    }

    // Bare numbers and the <decimalExponent> form ("129e6", "1.5", "12").
    // Attempted first because Rust's float parser already implements that
    // grammar exactly; it rejects suffixed forms such as "1E" or "1Gi",
    // which then fall through to the suffix table below.
    let value = match quantity.parse::<f64>() {
        Ok(value) => value,
        Err(_) => {
            let (digits, multiplier) =
                QUANTITY_SUFFIXES.iter().find_map(|(suffix, multiplier)| {
                    quantity.strip_suffix(suffix).map(|rest| (rest, multiplier))
                })?;
            digits.trim().parse::<f64>().ok()? * multiplier
        }
    };

    // `"inf"`/`"NaN"`/`"1e400"` parse as floats but are not quantities, and
    // casting them to i64 would saturate to a nonsense capacity.
    value.is_finite().then_some(value)
}

/// Parse a resource quantity into the unit the scheduler accounts in.
///
/// CPU is returned in millicores; every other resource is returned in its
/// base unit (bytes, for memory).
pub(crate) fn parse_resource_quantity(quantity: &str, resource_type: &str) -> i64 {
    let Some(value) = parse_quantity_value(quantity) else {
        return 0;
    };

    // CPU quantities are denominated in cores, so the shared `m` suffix
    // (10^-3) converts to millicores for free: "100m" -> 0.1 -> 100.
    let value = if resource_type == "cpu" {
        value * 1000.0
    } else {
        value
    };

    // Saturate rather than wrap; `as` on an out-of-range float is already
    // saturating in Rust, and rounding keeps "0.7" cores at 700m instead of
    // losing a millicore to binary representation error.
    value.round() as i64
}

/// System-critical priority threshold. Pods at or above this priority
/// can only be preempted by pods with strictly higher priority.
#[allow(dead_code)]
const SYSTEM_CRITICAL_PRIORITY: i32 = 2_000_000_000;

/// Check if preemption should occur and return pods to evict
/// Returns (should_preempt, pods_to_evict)
#[allow(dead_code)]
pub fn check_preemption(node: &Node, pod: &Pod, all_pods: &[Pod]) -> (bool, Vec<String>) {
    // Get the priority of the incoming pod
    let incoming_priority = pod.spec.as_ref().and_then(|s| s.priority).unwrap_or(0);

    // If incoming pod has priority <= 0, don't preempt
    if incoming_priority <= 0 {
        return (false, vec![]);
    }

    // Check preemptionPolicy on the pod spec — if "Never", do not preempt
    let preemption_policy = pod
        .spec
        .as_ref()
        .and_then(|s| s.preemption_policy.as_deref())
        .unwrap_or("PreemptLowerPriority");
    if preemption_policy == "Never" {
        debug!(
            "Pod {} has preemptionPolicy=Never, skipping preemption",
            pod.metadata.name
        );
        return (false, vec![]);
    }

    // Find all non-terminal pods on this node (K8s considers Pending and
    // Running pods as resource consumers and potential preemption victims).
    // Only skip terminal pods (Succeeded/Failed) and pods already terminating.
    let node_pods: Vec<&Pod> = all_pods
        .iter()
        .filter(|p| {
            let on_this_node = p
                .spec
                .as_ref()
                .and_then(|s| s.node_name.as_ref())
                .map(|n| n == &node.metadata.name)
                .unwrap_or(false);
            if !on_this_node {
                return false;
            }
            // Skip terminal pods (Succeeded/Failed) and terminating pods
            let phase = p.status.as_ref().and_then(|s| s.phase.as_ref());
            if matches!(
                phase,
                Some(rusternetes_common::types::Phase::Succeeded)
                    | Some(rusternetes_common::types::Phase::Failed)
            ) {
                return false;
            }
            p.metadata.deletion_timestamp.is_none()
        })
        .collect();

    // Find pods with lower priority that could be evicted
    // System-critical pods (priority >= 2000000000) are protected:
    // only pods with strictly higher priority may preempt them.
    let mut candidates: Vec<(&Pod, i32)> = node_pods
        .iter()
        .filter_map(|p| {
            let pod_priority = p.spec.as_ref().and_then(|s| s.priority).unwrap_or(0);
            if pod_priority >= incoming_priority {
                return None; // Can't evict equal or higher priority
            }
            // Protect system-critical pods — only strictly higher priority can preempt
            if pod_priority >= SYSTEM_CRITICAL_PRIORITY && incoming_priority <= pod_priority {
                return None;
            }
            Some((*p, pod_priority))
        })
        .collect();

    // If no candidates, can't preempt
    if candidates.is_empty() {
        return (false, vec![]);
    }

    // Sort by priority (lowest first) for eviction
    candidates.sort_by_key(|(_, priority)| *priority);

    // Calculate ALL resources needed by incoming pod (cpu, memory, AND extended resources)
    // K8s preemption considers all resource types, not just cpu/memory.
    // See: pkg/scheduler/framework/preemption/preemption.go
    let resources_needed = pod_requests(pod);

    // Get node's total allocatable resources (all types)
    let allocatable: &std::collections::HashMap<String, String> =
        match node.status.as_ref().and_then(|s| s.allocatable.as_ref()) {
            Some(a) => a,
            None => return (false, vec![]),
        };
    let mut total_resources: std::collections::HashMap<String, i64> =
        std::collections::HashMap::new();
    for (key, val) in allocatable {
        total_resources.insert(key.clone(), parse_resource_quantity(val, key));
    }

    // If the pod can't fit even on a completely empty node, preemption won't help
    for (key, needed) in &resources_needed {
        let total = total_resources.get(key).copied().unwrap_or(0);
        if *needed > total {
            return (false, vec![]);
        }
    }

    // Calculate resources used by ALL pods on this node (including non-candidates)
    let mut total_used: std::collections::HashMap<String, i64> = std::collections::HashMap::new();
    for p in &node_pods {
        if let Some(spec) = &p.spec {
            for container in &spec.containers {
                if let Some(ref resources) = container.resources {
                    if let Some(ref requests) = resources.requests {
                        for (key, val) in requests {
                            *total_used.entry(key.clone()).or_insert(0) +=
                                parse_resource_quantity(val, key);
                        }
                    }
                }
            }
        }
    }

    // Current remaining resources (before any eviction)
    let remaining = |key: &str| -> i64 {
        let total = total_resources.get(key).copied().unwrap_or(0);
        let used = total_used.get(key).copied().unwrap_or(0);
        total - used
    };

    // Check if all resources fit without eviction
    let all_fit = resources_needed
        .iter()
        .all(|(key, needed)| remaining(key) >= *needed);
    if all_fit {
        return (true, vec![]);
    }

    // K8s preemption algorithm: "remove all, then reprieve"
    // 1. Remove ALL lower-priority candidates and check if pod fits
    // 2. If it doesn't fit even with all removed → node not suitable
    // 3. Try to add back (reprieve) candidates from highest to lowest priority
    // 4. If adding a candidate back still lets the pod fit → reprieve it
    // 5. Final victims = candidates that could NOT be reprieved
    // See: pkg/scheduler/framework/plugins/defaultpreemption/default_preemption.go:233-300

    // Calculate total freed resources if ALL candidates are evicted
    let mut total_freed: std::collections::HashMap<String, i64> = std::collections::HashMap::new();
    for (candidate_pod, _) in &candidates {
        if let Some(spec) = &candidate_pod.spec {
            for container in &spec.containers {
                if let Some(ref resources) = container.resources {
                    if let Some(ref requests) = resources.requests {
                        for (key, val) in requests {
                            *total_freed.entry(key.clone()).or_insert(0) +=
                                parse_resource_quantity(val, key);
                        }
                    }
                }
            }
        }
    }

    // Check if pod fits even with ALL candidates removed
    let fits_without_all = resources_needed.iter().all(|(key, needed)| {
        let rem = remaining(key);
        let free = total_freed.get(key).copied().unwrap_or(0);
        (rem + free) >= *needed
    });
    if !fits_without_all {
        return (false, vec![]);
    }

    // Sort candidates by DESCENDING priority (highest first) for reprieve pass
    // K8s tries to reprieve higher-priority pods first
    let mut candidates_for_reprieve = candidates.clone();
    candidates_for_reprieve.sort_by_key(|(_, priority)| std::cmp::Reverse(*priority));

    // Track which candidates are victims (start with all as victims)
    let mut reprieved: std::collections::HashSet<String> = std::collections::HashSet::new();

    // Try to reprieve each candidate (highest priority first)
    for (candidate_pod, _) in &candidates_for_reprieve {
        // Calculate resources freed by all NON-reprieved candidates (excluding this one)
        let mut freed_without_this: std::collections::HashMap<String, i64> =
            std::collections::HashMap::new();
        for (other_pod, _) in &candidates {
            if other_pod.metadata.name == candidate_pod.metadata.name {
                continue; // Skip the candidate we're trying to reprieve
            }
            if reprieved.contains(&other_pod.metadata.name) {
                continue; // Skip already-reprieved pods
            }
            if let Some(spec) = &other_pod.spec {
                for container in &spec.containers {
                    if let Some(ref resources) = container.resources {
                        if let Some(ref requests) = resources.requests {
                            for (key, val) in requests {
                                *freed_without_this.entry(key.clone()).or_insert(0) +=
                                    parse_resource_quantity(val, key);
                            }
                        }
                    }
                }
            }
        }

        // Check if pod still fits without evicting this candidate
        let fits_without = resources_needed.iter().all(|(key, needed)| {
            let rem = remaining(key);
            let free = freed_without_this.get(key).copied().unwrap_or(0);
            (rem + free) >= *needed
        });

        if fits_without {
            // Pod fits without evicting this candidate → reprieve it
            reprieved.insert(candidate_pod.metadata.name.clone());
        }
        // else: must evict this candidate
    }

    // Collect final victims (candidates that were NOT reprieved)
    let pods_to_evict: Vec<String> = candidates
        .iter()
        .filter(|(p, _)| !reprieved.contains(&p.metadata.name))
        .map(|(p, _)| p.metadata.name.clone())
        .collect();

    if pods_to_evict.is_empty() {
        // All candidates were reprieved — pod fits without any eviction
        return (true, vec![]);
    }

    debug!(
        "Preemption possible on node {}: evicting {} pods (reprieved {})",
        node.metadata.name,
        pods_to_evict.len(),
        reprieved.len()
    );
    (true, pods_to_evict)
}

/// Check topology spread constraints for a pod
/// Returns (passes_hard_constraints, score_penalty)
pub fn check_topology_spread_constraints(
    node: &Node,
    pod: &Pod,
    all_pods: &[Pod],
    all_nodes: &[Node],
) -> (bool, i32) {
    let constraints = match &pod.spec {
        Some(spec) => match &spec.topology_spread_constraints {
            Some(c) => c,
            None => return (true, 0), // No constraints
        },
        None => return (true, 0),
    };

    let mut total_penalty = 0;

    for constraint in constraints {
        let (passes, penalty) =
            check_single_topology_constraint(node, pod, constraint, all_pods, all_nodes);

        if !passes {
            return (false, 0); // Hard constraint failed
        }

        total_penalty += penalty;
    }

    (true, total_penalty)
}

/// Check a single topology spread constraint
fn check_single_topology_constraint(
    node: &Node,
    _pod: &Pod,
    constraint: &TopologySpreadConstraint,
    all_pods: &[Pod],
    all_nodes: &[Node],
) -> (bool, i32) {
    // Get the topology value for the candidate node
    let node_topology_value = match node.metadata.labels.as_ref() {
        Some(labels) => match labels.get(&constraint.topology_key) {
            Some(v) => v.clone(),
            None => {
                // Node doesn't have the topology key
                // If whenUnsatisfiable is DoNotSchedule, we can't schedule here
                if constraint.when_unsatisfiable == "DoNotSchedule" {
                    return (false, 0);
                }
                return (true, 0);
            }
        },
        None => {
            if constraint.when_unsatisfiable == "DoNotSchedule" {
                return (false, 0);
            }
            return (true, 0);
        }
    };

    // Find all pods that match the label selector
    let matching_pods: Vec<&Pod> = all_pods
        .iter()
        .filter(|p| {
            // Skip unscheduled pods
            if p.spec.as_ref().and_then(|s| s.node_name.as_ref()).is_none() {
                return false;
            }

            // Check if pod matches the label selector
            if let Some(ref selector) = constraint.label_selector {
                match_selector(selector, &p.metadata.labels)
            } else {
                // No label selector means match all pods
                true
            }
        })
        .collect();

    // Count pods per topology domain
    let mut domain_counts: HashMap<String, i32> = HashMap::new();

    // Initialize counts for all domains
    for n in all_nodes {
        if let Some(labels) = &n.metadata.labels {
            if let Some(topology_value) = labels.get(&constraint.topology_key) {
                domain_counts.entry(topology_value.clone()).or_insert(0);
            }
        }
    }

    // Count matching pods per domain
    for p in &matching_pods {
        if let Some(spec) = &p.spec {
            if let Some(node_name) = &spec.node_name {
                // Find the node this pod is on
                if let Some(pod_node) = all_nodes.iter().find(|n| &n.metadata.name == node_name) {
                    if let Some(labels) = &pod_node.metadata.labels {
                        if let Some(topology_value) = labels.get(&constraint.topology_key) {
                            *domain_counts.entry(topology_value.clone()).or_insert(0) += 1;
                        }
                    }
                }
            }
        }
    }

    // Calculate skew if we place this pod on the candidate node
    let current_count = domain_counts
        .get(&node_topology_value)
        .copied()
        .unwrap_or(0);
    let new_count = current_count + 1;

    // Find min and max counts
    let min_count = domain_counts.values().min().copied().unwrap_or(0);
    let max_count = domain_counts.values().max().copied().unwrap_or(0);

    // Calculate skew after placing pod
    let skew = if new_count > min_count {
        new_count - min_count
    } else {
        max_count - min_count
    };

    // Check if skew exceeds max_skew
    if skew > constraint.max_skew {
        if constraint.when_unsatisfiable == "DoNotSchedule" {
            debug!(
                "Topology spread constraint violated: skew {} > max_skew {} for topology key {}",
                skew, constraint.max_skew, constraint.topology_key
            );
            return (false, 0);
        } else {
            // ScheduleAnyway - allow but penalize
            let penalty = (skew - constraint.max_skew) * 10; // Penalty proportional to skew violation
            return (true, penalty);
        }
    }

    // Check minDomains if specified
    if let Some(min_domains) = constraint.min_domains {
        let num_domains = domain_counts.len() as i32;
        if num_domains < min_domains {
            if constraint.when_unsatisfiable == "DoNotSchedule" {
                return (false, 0);
            } else {
                let penalty = (min_domains - num_domains) * 5;
                return (true, penalty);
            }
        }
    }

    // Constraint satisfied - add small penalty based on imbalance to prefer better spread
    let imbalance_penalty = ((new_count as f32 - min_count as f32) * 2.0) as i32;
    (true, imbalance_penalty.max(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(name: &str) -> Node {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Node",
            "metadata": {"name": name, "labels": {"kubernetes.io/hostname": name}}
        }))
        .unwrap()
    }

    fn web_pod(name: &str, on: Option<&str>) -> Pod {
        let mut spec = serde_json::json!({
            "containers": [{"name": "main", "image": "busybox"}],
            "affinity": {"podAntiAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [
                {"labelSelector": {"matchLabels": {"app": "web"}}, "topologyKey": "kubernetes.io/hostname"}]}}
        });
        if let Some(n) = on {
            spec["nodeName"] = serde_json::json!(n);
        }
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": name, "namespace": "default", "labels": {"app": "web"}},
            "spec": spec
        }))
        .unwrap()
    }

    /// Hostname anti-affinity spreads replicas: a matching pod on another
    /// node does not keep a pod off this one (it kept every replica but the
    /// first Pending).
    #[test]
    fn hostname_anti_affinity_only_counts_pods_on_the_same_node() {
        let running = vec![web_pod("web-1", Some("w1"))];
        let new = web_pod("web-2", None);
        assert!(!check_pod_anti_affinity(&node("w1"), &new, &running).0);
        assert!(check_pod_anti_affinity(&node("w2"), &new, &running).0);
    }

    /// A Failed pod (a node rebooted under it) does not keep its replacement off the node.
    #[test]
    fn a_finished_pod_does_not_count_for_anti_affinity() {
        let mut failed = web_pod("web-1", Some("w2"));
        failed.status =
            Some(serde_json::from_value(serde_json::json!({"phase": "Failed"})).unwrap());
        assert!(check_pod_anti_affinity(&node("w2"), &web_pod("web-2", None), &[failed]).0);
    }

    #[test]
    fn test_parse_cpu_quantity() {
        assert_eq!(parse_resource_quantity("100m", "cpu"), 100);
        assert_eq!(parse_resource_quantity("1", "cpu"), 1000);
        assert_eq!(parse_resource_quantity("2", "cpu"), 2000);
        // Decimal CPU values (common in K8s)
        assert_eq!(parse_resource_quantity("0.5", "cpu"), 500);
        assert_eq!(parse_resource_quantity("0.8", "cpu"), 800);
        assert_eq!(parse_resource_quantity("1.5", "cpu"), 1500);
        assert_eq!(parse_resource_quantity("0.1", "cpu"), 100);
        assert_eq!(parse_resource_quantity("0.25", "cpu"), 250);
    }

    #[test]
    fn test_parse_memory_quantity() {
        assert_eq!(parse_resource_quantity("1Ki", "memory"), 1024);
        assert_eq!(parse_resource_quantity("1Mi", "memory"), 1024 * 1024);
        assert_eq!(parse_resource_quantity("1Gi", "memory"), 1024 * 1024 * 1024);
        assert_eq!(
            parse_resource_quantity("8Gi", "memory"),
            8 * 1024 * 1024 * 1024
        );
        // SI units
        assert_eq!(parse_resource_quantity("128M", "memory"), 128_000_000);
        assert_eq!(parse_resource_quantity("1G", "memory"), 1_000_000_000);
        // Plain bytes
        assert_eq!(parse_resource_quantity("128974848", "memory"), 128974848);
        // Scientific notation
        assert_eq!(parse_resource_quantity("129e6", "memory"), 129_000_000);
    }

    /// The `<number>` production allows a decimal point with every suffix,
    /// so these are ordinary quantities that a pod spec may carry. They used
    /// to parse as 0, which reads to the scheduler as "requests nothing".
    #[test]
    fn test_parse_fractional_memory_quantity() {
        assert_eq!(parse_resource_quantity("0.5Gi", "memory"), 536_870_912);
        assert_eq!(parse_resource_quantity("1.5Gi", "memory"), 1_610_612_736);
        assert_eq!(parse_resource_quantity("0.5Mi", "memory"), 524_288);
        assert_eq!(parse_resource_quantity("2.5Mi", "memory"), 2_621_440);
        assert_eq!(parse_resource_quantity("0.5Ki", "memory"), 512);
        assert_eq!(parse_resource_quantity("1.5G", "memory"), 1_500_000_000);
        assert_eq!(parse_resource_quantity("0.5M", "memory"), 500_000);
        assert_eq!(parse_resource_quantity("1.5k", "memory"), 1_500);
        // A fractional quantity must never round down to "free".
        assert!(parse_resource_quantity("0.25Gi", "memory") > 0);
    }

    /// `Pi`/`Ei` complete the binarySI set; both previously parsed as 0.
    #[test]
    fn test_parse_large_binary_suffixes() {
        assert_eq!(parse_resource_quantity("1Ti", "memory"), 1_099_511_627_776);
        assert_eq!(
            parse_resource_quantity("1Pi", "memory"),
            1_125_899_906_842_624
        );
        assert_eq!(
            parse_resource_quantity("1Ei", "memory"),
            1_152_921_504_606_846_976
        );
        assert_eq!(
            parse_resource_quantity("2Pi", "memory"),
            2_251_799_813_685_248
        );
    }

    /// Decimal SI suffixes and the bare `<decimalExponent>` form.
    #[test]
    fn test_parse_decimal_si_and_exponent() {
        assert_eq!(parse_resource_quantity("1T", "memory"), 1_000_000_000_000);
        assert_eq!(
            parse_resource_quantity("1P", "memory"),
            1_000_000_000_000_000
        );
        assert_eq!(
            parse_resource_quantity("1E", "memory"),
            1_000_000_000_000_000_000
        );
        assert_eq!(parse_resource_quantity("1k", "memory"), 1_000);
        // "E"/"e" as an exponent marker rather than the exa suffix.
        assert_eq!(parse_resource_quantity("129E6", "memory"), 129_000_000);
        assert_eq!(parse_resource_quantity("1.5e3", "memory"), 1_500);
    }

    /// CPU accepts the same grammar; `m` is the shared 10^-3 decimalSI suffix.
    #[test]
    fn test_parse_cpu_fractional_and_milli() {
        assert_eq!(parse_resource_quantity("100m", "cpu"), 100);
        assert_eq!(parse_resource_quantity("1500m", "cpu"), 1500);
        assert_eq!(parse_resource_quantity("0.7", "cpu"), 700);
        assert_eq!(parse_resource_quantity("2.5", "cpu"), 2500);
        // Fractional millicores round to the nearest millicore.
        assert_eq!(parse_resource_quantity("10.5m", "cpu"), 11);
    }

    /// Malformed input must degrade to 0 rather than a saturated i64: an
    /// `inf` node capacity would otherwise look like infinite headroom.
    #[test]
    fn test_parse_quantity_rejects_malformed_input() {
        for bad in ["", "   ", "abc", "Gi", "1Xi", "--5", "inf", "NaN", "1e400"] {
            assert_eq!(
                parse_resource_quantity(bad, "memory"),
                0,
                "expected {bad:?} to parse as 0"
            );
            assert_eq!(
                parse_resource_quantity(bad, "cpu"),
                0,
                "expected {bad:?} to parse as 0"
            );
        }
    }

    #[test]
    fn test_toleration_matches_taint() {
        let taint = Taint {
            key: "key1".to_string(),
            value: Some("value1".to_string()),
            effect: "NoSchedule".to_string(),
            time_added: None,
        };

        let toleration = Toleration {
            key: Some("key1".to_string()),
            operator: Some("Equal".to_string()),
            value: Some("value1".to_string()),
            effect: Some("NoSchedule".to_string()),
            toleration_seconds: None,
        };

        assert!(toleration_matches_taint(&toleration, &taint));
    }

    use rusternetes_common::resources::NodeStatus;

    /// Helper: create a minimal container with resource requests
    fn make_container(cpu: &str, memory: &str) -> rusternetes_common::resources::Container {
        let mut requests = HashMap::new();
        requests.insert("cpu".to_string(), cpu.to_string());
        requests.insert("memory".to_string(), memory.to_string());
        rusternetes_common::resources::Container {
            name: "main".to_string(),
            image: "busybox".to_string(),
            command: None,
            args: None,
            working_dir: None,
            ports: None,
            env: None,
            env_from: None,
            resources: Some(rusternetes_common::types::ResourceRequirements {
                requests: Some(requests),
                limits: None,
                claims: None,
            }),
            volume_mounts: None,
            volume_devices: None,
            image_pull_policy: None,
            liveness_probe: None,
            readiness_probe: None,
            startup_probe: None,
            security_context: None,
            restart_policy: None,
            resize_policy: None,
            lifecycle: None,
            termination_message_path: None,
            termination_message_policy: None,
            stdin: None,
            stdin_once: None,
            tty: None,
        }
    }

    /// Helper: create a node with allocatable CPU and memory
    fn make_node(name: &str, cpu: &str, memory: &str) -> Node {
        let mut allocatable = HashMap::new();
        allocatable.insert("cpu".to_string(), cpu.to_string());
        allocatable.insert("memory".to_string(), memory.to_string());
        let mut node = Node::new(name);
        node.status = Some(NodeStatus {
            capacity: None,
            allocatable: Some(allocatable),
            conditions: None,
            addresses: None,
            node_info: None,
            images: None,
            volumes_in_use: None,
            volumes_attached: None,
            daemon_endpoints: None,
            config: None,
            features: None,
            declared_features: None,
            runtime_handlers: None,
        });
        node
    }

    /// Helper: create a pod with given name, priority, and resource requests, scheduled on a node
    fn make_scheduled_pod(
        name: &str,
        priority: i32,
        cpu: &str,
        memory: &str,
        node_name: &str,
    ) -> Pod {
        let spec = rusternetes_common::resources::PodSpec {
            containers: vec![make_container(cpu, memory)],
            priority: Some(priority),
            node_name: Some(node_name.to_string()),
            ..Default::default()
        };
        let mut pod = Pod::new(name, spec);
        pod.status = Some(rusternetes_common::resources::PodStatus {
            phase: Some(rusternetes_common::types::Phase::Running),
            ..Default::default()
        });
        pod
    }

    /// Helper: create an unscheduled pod (the incoming pod wanting resources)
    fn make_incoming_pod(
        name: &str,
        priority: i32,
        cpu: &str,
        memory: &str,
        preemption_policy: Option<&str>,
    ) -> Pod {
        let spec = rusternetes_common::resources::PodSpec {
            containers: vec![make_container(cpu, memory)],
            priority: Some(priority),
            preemption_policy: preemption_policy.map(|s| s.to_string()),
            ..Default::default()
        };
        Pod::new(name, spec)
    }

    #[test]
    fn test_preemption_policy_never_should_not_preempt() {
        // Node with 2 CPUs
        let node = make_node("node-1", "2", "4Gi");

        // Existing low-priority pod using 1 CPU on node-1
        let existing = make_scheduled_pod("low-pri-pod", 100, "1", "1Gi", "node-1");

        // Incoming high-priority pod with preemptionPolicy=Never
        let incoming = make_incoming_pod("high-pri-pod", 1000, "2", "2Gi", Some("Never"));

        let (can_preempt, pods_to_evict) = check_preemption(&node, &incoming, &[existing]);

        assert!(
            !can_preempt,
            "Pod with preemptionPolicy=Never should not preempt"
        );
        assert!(
            pods_to_evict.is_empty(),
            "No pods should be evicted when preemptionPolicy=Never"
        );
    }

    #[test]
    fn preemption_accounts_for_assigned_pending_extended_resource_consumers() {
        let mut node = make_node("node-1", "4", "8Gi");
        let resource = "example.com/fakecpu";
        node.status
            .as_mut()
            .unwrap()
            .allocatable
            .as_mut()
            .unwrap()
            .insert(resource.into(), "1k".into());

        let request = |mut pod: Pod, amount: &str| {
            pod.spec.as_mut().unwrap().containers[0]
                .resources
                .as_mut()
                .unwrap()
                .requests
                .as_mut()
                .unwrap()
                .insert(resource.into(), amount.into());
            pod
        };

        let first = request(make_scheduled_pod("rs-pod1", 1, "0", "0", "node-1"), "200");
        let mut second = request(make_scheduled_pod("rs-pod2", 2, "0", "0", "node-1"), "300");
        second.status.as_mut().unwrap().phase = Some(rusternetes_common::types::Phase::Pending);
        let third = request(make_scheduled_pod("rs-pod3", 3, "0", "0", "node-1"), "450");
        let incoming = request(make_incoming_pod("preemptor", 4, "0", "0", None), "500");

        let existing = [first, second, third];

        assert!(calculate_resource_score(&node, &existing[0]) > 0);
        assert_eq!(
            calculate_resource_score_with_pods(&node, &incoming, &existing),
            0
        );

        let (can_preempt, victims) = check_preemption(&node, &incoming, &existing);

        assert!(can_preempt);
        assert_eq!(victims.len(), 2);
        assert!(victims.iter().any(|name| name.ends_with("rs-pod1")));
        assert!(victims.iter().any(|name| name.ends_with("rs-pod2")));
    }

    #[test]
    fn test_preemption_blocked_for_system_critical_pod() {
        // Node with 2 CPUs
        let node = make_node("node-1", "2", "4Gi");

        // Existing system-critical pod (priority 2000000000) using 1 CPU
        let system_pod = make_scheduled_pod("system-critical", 2_000_000_000, "1", "1Gi", "node-1");

        // Incoming pod with priority 1000000000 — lower than the system-critical pod
        let incoming = make_incoming_pod("wants-resources", 1_000_000_000, "2", "2Gi", None);

        let (can_preempt, pods_to_evict) = check_preemption(&node, &incoming, &[system_pod]);

        // The incoming pod has lower priority than the system-critical pod,
        // so it should NOT be able to preempt it
        assert!(
            !can_preempt || pods_to_evict.is_empty(),
            "System-critical pod (priority >= 2000000000) should not be preempted by lower-priority pod"
        );
    }

    #[test]
    fn test_preemption_works_normally_for_lower_priority_pods() {
        // Sanity check: normal preemption still works
        let node = make_node("node-1", "2000m", "4Gi");

        // Existing low-priority pod using 1500m CPU
        let existing = make_scheduled_pod("low-pri", 100, "1500m", "1Gi", "node-1");

        // Incoming high-priority pod needs 1500m CPU (won't fit without eviction)
        let incoming = make_incoming_pod("high-pri", 1000, "1500m", "1Gi", None);

        let (can_preempt, pods_to_evict) = check_preemption(&node, &incoming, &[existing]);

        assert!(can_preempt, "Normal preemption should work");
        assert!(
            pods_to_evict.contains(&"low-pri".to_string()),
            "Low-priority pod should be evicted"
        );
    }

    // ---- HostPort conflict detection tests ----

    use rusternetes_common::resources::ContainerPort;

    /// Helper: create a container with a hostPort binding
    fn make_container_with_host_port(
        host_port: u16,
        protocol: &str,
        host_ip: &str,
    ) -> rusternetes_common::resources::Container {
        rusternetes_common::resources::Container {
            name: "main".to_string(),
            image: "busybox".to_string(),
            command: None,
            args: None,
            working_dir: None,
            ports: Some(vec![ContainerPort {
                container_port: 80,
                name: None,
                protocol: Some(protocol.to_string()),
                host_port: Some(host_port),
                host_ip: if host_ip.is_empty() {
                    None
                } else {
                    Some(host_ip.to_string())
                },
            }]),
            env: None,
            env_from: None,
            resources: None,
            volume_mounts: None,
            volume_devices: None,
            image_pull_policy: None,
            liveness_probe: None,
            readiness_probe: None,
            startup_probe: None,
            security_context: None,
            restart_policy: None,
            resize_policy: None,
            lifecycle: None,
            termination_message_path: None,
            termination_message_policy: None,
            stdin: None,
            stdin_once: None,
            tty: None,
        }
    }

    /// Helper: create a pod with a hostPort, scheduled on a node
    fn make_host_port_pod(
        name: &str,
        host_port: u16,
        protocol: &str,
        host_ip: &str,
        node_name: &str,
    ) -> Pod {
        let spec = rusternetes_common::resources::PodSpec {
            containers: vec![make_container_with_host_port(host_port, protocol, host_ip)],
            node_name: Some(node_name.to_string()),
            ..Default::default()
        };
        let mut pod = Pod::new(name, spec);
        pod.status = Some(rusternetes_common::resources::PodStatus {
            phase: Some(rusternetes_common::types::Phase::Running),
            ..Default::default()
        });
        pod
    }

    /// Helper: create an unscheduled pod with a hostPort (incoming pod)
    fn make_incoming_host_port_pod(
        name: &str,
        host_port: u16,
        protocol: &str,
        host_ip: &str,
    ) -> Pod {
        let spec = rusternetes_common::resources::PodSpec {
            containers: vec![make_container_with_host_port(host_port, protocol, host_ip)],
            ..Default::default()
        };
        Pod::new(name, spec)
    }

    #[test]
    fn test_host_port_no_conflict_when_no_host_ports() {
        let node = make_node("node-1", "2", "4Gi");
        let incoming = make_incoming_pod("pod-a", 0, "100m", "128Mi", None);
        assert!(
            check_host_port_conflicts(&node, &incoming, &[]),
            "Pod without hostPort should have no conflicts"
        );
    }

    #[test]
    fn test_host_port_conflict_same_port_same_protocol_same_ip() {
        let node = make_node("node-1", "2", "4Gi");
        let existing = make_host_port_pod("existing", 8080, "TCP", "", "node-1");
        let incoming = make_incoming_host_port_pod("incoming", 8080, "TCP", "");

        assert!(
            !check_host_port_conflicts(&node, &incoming, &[existing]),
            "Same hostPort, same protocol, same (wildcard) hostIP should conflict"
        );
    }

    #[test]
    fn test_host_port_no_conflict_different_port() {
        let node = make_node("node-1", "2", "4Gi");
        let existing = make_host_port_pod("existing", 8080, "TCP", "", "node-1");
        let incoming = make_incoming_host_port_pod("incoming", 9090, "TCP", "");

        assert!(
            check_host_port_conflicts(&node, &incoming, &[existing]),
            "Different hostPort should not conflict"
        );
    }

    #[test]
    fn test_host_port_no_conflict_different_protocol() {
        let node = make_node("node-1", "2", "4Gi");
        let existing = make_host_port_pod("existing", 8080, "TCP", "", "node-1");
        let incoming = make_incoming_host_port_pod("incoming", 8080, "UDP", "");

        assert!(
            check_host_port_conflicts(&node, &incoming, &[existing]),
            "Same hostPort but different protocol should not conflict"
        );
    }

    #[test]
    fn test_host_port_no_conflict_different_host_ip() {
        let node = make_node("node-1", "2", "4Gi");
        let existing = make_host_port_pod("existing", 8080, "TCP", "10.0.0.1", "node-1");
        let incoming = make_incoming_host_port_pod("incoming", 8080, "TCP", "10.0.0.2");

        assert!(
            check_host_port_conflicts(&node, &incoming, &[existing]),
            "Same hostPort and protocol but different specific hostIPs should not conflict"
        );
    }

    #[test]
    fn test_host_port_conflict_wildcard_vs_specific_ip() {
        let node = make_node("node-1", "2", "4Gi");
        // Existing pod binds to 0.0.0.0 (all interfaces)
        let existing = make_host_port_pod("existing", 8080, "TCP", "0.0.0.0", "node-1");
        // Incoming pod binds to a specific IP
        let incoming = make_incoming_host_port_pod("incoming", 8080, "TCP", "10.0.0.1");

        assert!(
            !check_host_port_conflicts(&node, &incoming, &[existing]),
            "Wildcard hostIP (0.0.0.0) should conflict with any specific IP"
        );
    }

    #[test]
    fn test_host_port_conflict_empty_vs_specific_ip() {
        let node = make_node("node-1", "2", "4Gi");
        // Existing pod with empty hostIP (means all interfaces)
        let existing = make_host_port_pod("existing", 8080, "TCP", "", "node-1");
        // Incoming pod binds to a specific IP
        let incoming = make_incoming_host_port_pod("incoming", 8080, "TCP", "10.0.0.1");

        assert!(
            !check_host_port_conflicts(&node, &incoming, &[existing]),
            "Empty hostIP (wildcard) should conflict with any specific IP"
        );
    }

    #[test]
    fn test_host_port_no_conflict_on_different_node() {
        let node = make_node("node-1", "2", "4Gi");
        // Existing pod on node-2 (different node)
        let existing = make_host_port_pod("existing", 8080, "TCP", "", "node-2");
        let incoming = make_incoming_host_port_pod("incoming", 8080, "TCP", "");

        assert!(
            check_host_port_conflicts(&node, &incoming, &[existing]),
            "Pods on different nodes should not conflict"
        );
    }

    #[test]
    fn test_host_port_no_conflict_terminated_pod() {
        let node = make_node("node-1", "2", "4Gi");
        let mut existing = make_host_port_pod("existing", 8080, "TCP", "", "node-1");
        // Mark existing pod as Succeeded (terminated)
        existing.status = Some(rusternetes_common::resources::PodStatus {
            phase: Some(rusternetes_common::types::Phase::Succeeded),
            ..Default::default()
        });
        let incoming = make_incoming_host_port_pod("incoming", 8080, "TCP", "");

        assert!(
            check_host_port_conflicts(&node, &incoming, &[existing]),
            "Terminated pods should not cause conflicts"
        );
    }

    #[test]
    fn test_host_port_allows_same_port_different_ip_and_protocol() {
        // This is the exact scenario from the conformance test:
        // Two pods with same hostPort but different hostIP and protocol should coexist
        let node = make_node("node-1", "2", "4Gi");
        let existing = make_host_port_pod("pod-tcp", 8080, "TCP", "10.0.0.1", "node-1");
        let incoming = make_incoming_host_port_pod("pod-udp", 8080, "UDP", "10.0.0.2");

        assert!(
            check_host_port_conflicts(&node, &incoming, &[existing]),
            "Same hostPort with different hostIP AND different protocol should not conflict"
        );
    }

    #[test]
    fn test_host_ips_overlap() {
        // Wildcard cases
        assert!(host_ips_overlap("", "10.0.0.1"));
        assert!(host_ips_overlap("10.0.0.1", ""));
        assert!(host_ips_overlap("0.0.0.0", "10.0.0.1"));
        assert!(host_ips_overlap("10.0.0.1", "0.0.0.0"));
        assert!(host_ips_overlap("::", "10.0.0.1"));
        assert!(host_ips_overlap("", ""));
        assert!(host_ips_overlap("0.0.0.0", "0.0.0.0"));

        // Specific IPs
        assert!(host_ips_overlap("10.0.0.1", "10.0.0.1"));
        assert!(!host_ips_overlap("10.0.0.1", "10.0.0.2"));
        assert!(!host_ips_overlap("192.168.1.1", "10.0.0.1"));
    }
}

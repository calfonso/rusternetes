use rusternetes_common::resources::{
    IPBlock, Namespace, NetworkPolicy, NetworkPolicyPeer, NetworkPolicyPort, NetworkPolicySpec, Pod,
};
use rusternetes_common::types::{LabelSelector, Phase};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::net::Ipv4Addr;

/// Top-level `filter` chain hooked into `FORWARD` (before `KUBE-FORWARD`).
pub const NETPOL_FORWARD_CHAIN: &str = "KUBE-NWPLCY";
/// Top-level `filter` chain hooked into `INPUT` (enforces pod egress to host IPs).
pub const NETPOL_INPUT_CHAIN: &str = "KUBE-NWPLCY-IN";
/// Dispatch chain for egress-isolated pods.
pub const NETPOL_EGRESS_CHAIN: &str = "KUBE-NWPLCY-EGRESS";
/// Dispatch chain for ingress-isolated pods.
pub const NETPOL_INGRESS_CHAIN: &str = "KUBE-NWPLCY-INGRESS";
/// Prefix shared by all dynamically generated NetworkPolicy chains (`<= 26` chars total).
pub const NETPOL_DYNAMIC_CHAIN_PREFIX: &str = "KUBE-NP-";

/// Packet mark bit used internally while evaluating `ipBlock` rules with `except`.
/// Cleared before leaving `KUBE-NWPLCY` / `KUBE-NWPLCY-IN`.
pub const NETPOL_ALLOW_MARK: &str = "0x10000/0x10000";
pub const NETPOL_CLEAR_MARK: &str = "0x0/0x10000";

const METADATA_NAME_LABEL: &str = "kubernetes.io/metadata.name";

/// Compiled `filter` table ruleset for Kubernetes `NetworkPolicy` enforcement,
/// ready for atomic application via `iptables-restore --noflush`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompiledNetworkPolicyRules {
    /// Complete `*filter ... COMMIT` payload for `iptables-restore --noflush`.
    pub iptables_restore_rules: String,
    /// Dynamic chains (`KUBE-NP-*`) referenced by this ruleset.
    pub dynamic_chains: Vec<String>,
    /// Number of pod IPv4 endpoints isolated for ingress.
    pub isolated_ingress_pods: usize,
    /// Number of pod IPv4 endpoints isolated for egress.
    pub isolated_egress_pods: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Direction {
    Ingress,
    Egress,
}

impl Direction {
    fn addr_flag(self) -> &'static str {
        match self {
            Self::Ingress => "-s",
            Self::Egress => "-d",
        }
    }

    fn tag(self) -> &'static str {
        match self {
            Self::Ingress => "I",
            Self::Egress => "E",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Protocol {
    Tcp,
    Udp,
    Sctp,
}

impl Protocol {
    fn parse(raw: Option<&str>) -> Option<Self> {
        match raw.unwrap_or("TCP").to_ascii_uppercase().as_str() {
            "TCP" => Some(Self::Tcp),
            "UDP" => Some(Self::Udp),
            "SCTP" => Some(Self::Sctp),
            _ => None,
        }
    }

    fn as_iptables(self) -> &'static str {
        match self {
            Self::Tcp => "tcp",
            Self::Udp => "udp",
            Self::Sctp => "sctp",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum PortMatch {
    Any,
    ProtoOnly(Protocol),
    Single(Protocol, u16),
    Range(Protocol, u16, u16),
}

impl PortMatch {
    fn format_args(&self) -> String {
        match self {
            Self::Any => String::new(),
            Self::ProtoOnly(proto) => format!(" -p {}", proto.as_iptables()),
            Self::Single(proto, port) => format!(" -p {} --dport {}", proto.as_iptables(), port),
            Self::Range(proto, start, end) => {
                format!(" -p {} --dport {}:{}", proto.as_iptables(), start, end)
            }
        }
    }
}

enum ParsedPort<'a> {
    ProtoOnly(Protocol),
    Single(Protocol, u16),
    Range(Protocol, u16, u16),
    Named(Protocol, &'a str),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum PeerAddr {
    Any,
    Cidr(String),
    IpBlockWithExcept { cidr: String, except: Vec<String> },
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct AllowRule {
    peer: PeerAddr,
    port: PortMatch,
}

#[derive(Debug, Clone)]
struct NamedContainerPort {
    name: String,
    protocol: Protocol,
    port: u16,
}

#[derive(Debug, Clone)]
struct IndexedPod {
    namespace: String,
    labels: HashMap<String, String>,
    ips: Vec<Ipv4Addr>,
    named_ports: Vec<NamedContainerPort>,
    terminating: bool,
}

/// Evaluate a Kubernetes `LabelSelector` (`matchLabels` + `matchExpressions`).
pub fn matches_label_selector(selector: &LabelSelector, labels: &HashMap<String, String>) -> bool {
    if let Some(match_labels) = &selector.match_labels {
        for (key, value) in match_labels {
            if labels.get(key) != Some(value) {
                return false;
            }
        }
    }

    if let Some(expressions) = &selector.match_expressions {
        for req in expressions {
            let actual = labels.get(&req.key);
            let matched = match req.operator.as_str() {
                "In" => actual.is_some_and(|v| {
                    req.values
                        .as_ref()
                        .is_some_and(|vals| vals.iter().any(|item| item == v))
                }),
                "NotIn" => actual.is_none_or(|v| {
                    req.values
                        .as_ref()
                        .is_none_or(|vals| !vals.iter().any(|item| item == v))
                }),
                "Exists" => actual.is_some(),
                "DoesNotExist" => actual.is_none(),
                _ => false,
            };

            if !matched {
                return false;
            }
        }
    }

    true
}

/// Determine effective `(ingress, egress)` policy types per Kubernetes spec.
///
/// When `spec.policyTypes` is omitted or empty:
/// - `Ingress` is always implied.
/// - `Egress` is implied if and only if `spec.egress` is `Some(...)`.
pub fn effective_policy_types(spec: &NetworkPolicySpec) -> (bool, bool) {
    match spec.policy_types.as_deref() {
        Some(types) if !types.is_empty() => (
            types.iter().any(|t| t == "Ingress"),
            types.iter().any(|t| t == "Egress"),
        ),
        _ => (true, spec.egress.is_some()),
    }
}

/// Compile Kubernetes `NetworkPolicy` resources into deterministic IPv4 `filter`
/// table rules suitable for `iptables-restore --noflush`.
pub fn compile_network_policy_rules(
    policies: &[NetworkPolicy],
    pods: &[Pod],
    namespaces: &[Namespace],
) -> CompiledNetworkPolicyRules {
    let ns_labels = index_namespaces(namespaces, pods, policies);
    let indexed_pods = index_pods(pods);

    let mut ingress_rules_by_ip: BTreeMap<Ipv4Addr, BTreeSet<AllowRule>> = BTreeMap::new();
    let mut egress_rules_by_ip: BTreeMap<Ipv4Addr, BTreeSet<AllowRule>> = BTreeMap::new();

    for policy in policies {
        let policy_ns = policy.metadata.namespace.as_deref().unwrap_or("default");
        let (applies_ingress, applies_egress) = effective_policy_types(&policy.spec);

        if !applies_ingress && !applies_egress {
            continue;
        }

        for target_pod in indexed_pods.iter().filter(|pod| {
            pod.namespace == policy_ns
                && matches_label_selector(&policy.spec.pod_selector, &pod.labels)
        }) {
            if applies_ingress {
                for &ip in &target_pod.ips {
                    let allow_set = ingress_rules_by_ip.entry(ip).or_default();
                    collect_ingress_rules(
                        policy_ns,
                        target_pod,
                        policy.spec.ingress.as_deref(),
                        &indexed_pods,
                        &ns_labels,
                        allow_set,
                    );
                }
            }

            if applies_egress {
                for &ip in &target_pod.ips {
                    let allow_set = egress_rules_by_ip.entry(ip).or_default();
                    collect_egress_rules(
                        policy_ns,
                        policy.spec.egress.as_deref(),
                        &indexed_pods,
                        &ns_labels,
                        allow_set,
                    );
                }
            }
        }
    }

    render_filter_rules(&ingress_rules_by_ip, &egress_rules_by_ip)
}

fn index_namespaces(
    namespaces: &[Namespace],
    pods: &[Pod],
    policies: &[NetworkPolicy],
) -> HashMap<String, HashMap<String, String>> {
    let mut ns_labels: HashMap<String, HashMap<String, String>> = HashMap::new();

    for ns in namespaces {
        let mut labels = ns.metadata.labels.clone().unwrap_or_default();
        labels
            .entry(METADATA_NAME_LABEL.to_string())
            .or_insert_with(|| ns.metadata.name.clone());
        ns_labels.insert(ns.metadata.name.clone(), labels);
    }

    for pod in pods {
        let ns_name = pod.metadata.namespace.as_deref().unwrap_or("default");
        ns_labels.entry(ns_name.to_string()).or_insert_with(|| {
            let mut m = HashMap::new();
            m.insert(METADATA_NAME_LABEL.to_string(), ns_name.to_string());
            m
        });
    }

    for policy in policies {
        let ns_name = policy.metadata.namespace.as_deref().unwrap_or("default");
        ns_labels.entry(ns_name.to_string()).or_insert_with(|| {
            let mut m = HashMap::new();
            m.insert(METADATA_NAME_LABEL.to_string(), ns_name.to_string());
            m
        });
    }

    ns_labels
}

fn index_pods(pods: &[Pod]) -> Vec<IndexedPod> {
    let mut indexed = Vec::new();
    let mut active_ips: HashSet<Ipv4Addr> = HashSet::new();

    for pod in pods {
        if pod.spec.as_ref().and_then(|s| s.host_network) == Some(true) {
            continue;
        }

        if matches!(
            pod.status.as_ref().and_then(|s| s.phase.as_ref()),
            Some(Phase::Succeeded | Phase::Failed)
        ) {
            continue;
        }

        let ips = extract_pod_ipv4s(pod);
        if ips.is_empty() {
            continue;
        }

        let terminating = pod.metadata.is_being_deleted();
        if !terminating {
            active_ips.extend(&ips);
        }

        let namespace = pod
            .metadata
            .namespace
            .as_deref()
            .unwrap_or("default")
            .to_string();
        let labels = pod.metadata.labels.clone().unwrap_or_default();
        let named_ports = extract_named_ports(pod);

        indexed.push(IndexedPod {
            namespace,
            labels,
            ips,
            named_ports,
            terminating,
        });
    }

    // If a terminating pod still carries an IP that has already been reassigned
    // to a live pod, drop that stale IP from the terminating pod.
    for pod in &mut indexed {
        if pod.terminating {
            pod.ips.retain(|ip| !active_ips.contains(ip));
        }
    }
    indexed.retain(|pod| !pod.ips.is_empty());

    indexed
}

fn extract_pod_ipv4s(pod: &Pod) -> Vec<Ipv4Addr> {
    let Some(status) = &pod.status else {
        return Vec::new();
    };

    let mut ips = BTreeSet::new();
    if let Some(ip_str) = &status.pod_ip {
        if let Ok(ip) = ip_str.trim().parse::<Ipv4Addr>() {
            ips.insert(ip);
        }
    }

    if let Some(pod_ips) = &status.pod_i_ps {
        for entry in pod_ips {
            if let Ok(ip) = entry.ip.trim().parse::<Ipv4Addr>() {
                ips.insert(ip);
            }
        }
    }

    ips.into_iter().collect()
}

fn extract_named_ports(pod: &Pod) -> Vec<NamedContainerPort> {
    let Some(spec) = &pod.spec else {
        return Vec::new();
    };

    let mut ports = Vec::new();
    let all_containers = spec
        .containers
        .iter()
        .chain(spec.init_containers.iter().flatten());

    for container in all_containers {
        for cp in container.ports.iter().flatten() {
            let Some(name) = cp.name.as_deref().filter(|n| !n.is_empty()) else {
                continue;
            };
            if cp.container_port == 0 {
                continue;
            }
            let Some(protocol) = Protocol::parse(cp.protocol.as_deref()) else {
                continue;
            };
            ports.push(NamedContainerPort {
                name: name.to_string(),
                protocol,
                port: cp.container_port,
            });
        }
    }

    ports
}

fn parse_network_policy_port(port: &NetworkPolicyPort) -> Option<ParsedPort<'_>> {
    let protocol = Protocol::parse(port.protocol.as_deref())?;

    match &port.port {
        None | Some(serde_json::Value::Null) => Some(ParsedPort::ProtoOnly(protocol)),
        Some(serde_json::Value::Number(num)) => {
            let start = num.as_u64().and_then(|v| u16::try_from(v).ok())?;
            if start == 0 {
                return None;
            }

            match port.end_port {
                None => Some(ParsedPort::Single(protocol, start)),
                Some(end) if end == i32::from(start) => Some(ParsedPort::Single(protocol, start)),
                Some(end) if end > i32::from(start) && end <= i32::from(u16::MAX) => {
                    Some(ParsedPort::Range(protocol, start, end as u16))
                }
                Some(_) => None,
            }
        }
        Some(serde_json::Value::String(name)) => {
            if name.is_empty() || port.end_port.is_some() {
                return None;
            }
            Some(ParsedPort::Named(protocol, name.as_str()))
        }
        Some(_) => None,
    }
}

fn resolve_named_port_on_pod(pod: &IndexedPod, protocol: Protocol, name: &str) -> Vec<PortMatch> {
    pod.named_ports
        .iter()
        .filter(|np| np.protocol == protocol && np.name == name)
        .map(|np| PortMatch::Single(protocol, np.port))
        .collect()
}

fn collect_ingress_rules(
    policy_ns: &str,
    target_pod: &IndexedPod,
    ingress: Option<&[rusternetes_common::resources::NetworkPolicyIngressRule]>,
    all_pods: &[IndexedPod],
    ns_labels: &HashMap<String, HashMap<String, String>>,
    out: &mut BTreeSet<AllowRule>,
) {
    let Some(rules) = ingress else {
        return;
    };

    for rule in rules {
        let resolved_ports = resolve_ingress_ports(target_pod, rule.ports.as_deref());
        if resolved_ports.is_empty() {
            continue;
        }

        let peer_addrs = match rule.from.as_deref() {
            None | Some([]) => vec![PeerAddr::Any],
            Some(peers) => resolve_peer_addrs(policy_ns, peers, all_pods, ns_labels),
        };

        for peer in &peer_addrs {
            for port in &resolved_ports {
                out.insert(AllowRule {
                    peer: peer.clone(),
                    port: port.clone(),
                });
            }
        }
    }
}

fn resolve_ingress_ports(
    target_pod: &IndexedPod,
    ports: Option<&[NetworkPolicyPort]>,
) -> Vec<PortMatch> {
    let Some(ports) = ports else {
        return vec![PortMatch::Any];
    };
    if ports.is_empty() {
        return vec![PortMatch::Any];
    }

    let mut resolved = Vec::new();
    for port in ports {
        match parse_network_policy_port(port) {
            Some(ParsedPort::ProtoOnly(proto)) => resolved.push(PortMatch::ProtoOnly(proto)),
            Some(ParsedPort::Single(proto, num)) => resolved.push(PortMatch::Single(proto, num)),
            Some(ParsedPort::Range(proto, start, end)) => {
                resolved.push(PortMatch::Range(proto, start, end))
            }
            Some(ParsedPort::Named(proto, name)) => {
                resolved.extend(resolve_named_port_on_pod(target_pod, proto, name));
            }
            None => {}
        }
    }

    resolved
}

fn collect_egress_rules(
    policy_ns: &str,
    egress: Option<&[rusternetes_common::resources::NetworkPolicyEgressRule]>,
    all_pods: &[IndexedPod],
    ns_labels: &HashMap<String, HashMap<String, String>>,
    out: &mut BTreeSet<AllowRule>,
) {
    let Some(rules) = egress else {
        return;
    };

    for rule in rules {
        let ports = rule.ports.as_deref().unwrap_or(&[]);
        let any_port = ports.is_empty();

        let mut static_ports = Vec::new();
        let mut named_ports = Vec::new();

        if any_port {
            static_ports.push(PortMatch::Any);
        } else {
            for port in ports {
                match parse_network_policy_port(port) {
                    Some(ParsedPort::ProtoOnly(proto)) => {
                        static_ports.push(PortMatch::ProtoOnly(proto));
                    }
                    Some(ParsedPort::Single(proto, num)) => {
                        static_ports.push(PortMatch::Single(proto, num));
                    }
                    Some(ParsedPort::Range(proto, start, end)) => {
                        static_ports.push(PortMatch::Range(proto, start, end));
                    }
                    Some(ParsedPort::Named(proto, name)) => {
                        named_ports.push((proto, name));
                    }
                    None => {}
                }
            }
        }

        match rule.to.as_deref() {
            None | Some([]) => {
                for port in &static_ports {
                    out.insert(AllowRule {
                        peer: PeerAddr::Any,
                        port: port.clone(),
                    });
                }

                // Named ports on an unrestricted `to` resolve against every pod
                // exposing that named port.
                for (proto, name) in &named_ports {
                    for dest_pod in all_pods {
                        let matched_ports = resolve_named_port_on_pod(dest_pod, *proto, name);
                        for port in &matched_ports {
                            for &ip in &dest_pod.ips {
                                out.insert(AllowRule {
                                    peer: PeerAddr::Cidr(format!("{ip}/32")),
                                    port: port.clone(),
                                });
                            }
                        }
                    }
                }
            }
            Some(peers) => {
                for peer in peers {
                    if let Some(ip_block) = &peer.ip_block {
                        if let Some(addr) = parse_ip_block(ip_block) {
                            for port in &static_ports {
                                out.insert(AllowRule {
                                    peer: addr.clone(),
                                    port: port.clone(),
                                });
                            }
                        }
                        continue;
                    }

                    for dest_pod in matching_peer_pods(policy_ns, peer, all_pods, ns_labels) {
                        for port in &static_ports {
                            for &ip in &dest_pod.ips {
                                out.insert(AllowRule {
                                    peer: PeerAddr::Cidr(format!("{ip}/32")),
                                    port: port.clone(),
                                });
                            }
                        }

                        for (proto, name) in &named_ports {
                            let matched_ports = resolve_named_port_on_pod(dest_pod, *proto, name);
                            for port in &matched_ports {
                                for &ip in &dest_pod.ips {
                                    out.insert(AllowRule {
                                        peer: PeerAddr::Cidr(format!("{ip}/32")),
                                        port: port.clone(),
                                    });
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn resolve_peer_addrs(
    policy_ns: &str,
    peers: &[NetworkPolicyPeer],
    all_pods: &[IndexedPod],
    ns_labels: &HashMap<String, HashMap<String, String>>,
) -> Vec<PeerAddr> {
    let mut addrs = Vec::new();

    for peer in peers {
        if let Some(ip_block) = &peer.ip_block {
            if let Some(addr) = parse_ip_block(ip_block) {
                addrs.push(addr);
            }
            continue;
        }

        for pod in matching_peer_pods(policy_ns, peer, all_pods, ns_labels) {
            for &ip in &pod.ips {
                addrs.push(PeerAddr::Cidr(format!("{ip}/32")));
            }
        }
    }

    addrs
}

fn matching_peer_pods<'a>(
    policy_ns: &str,
    peer: &NetworkPolicyPeer,
    all_pods: &'a [IndexedPod],
    ns_labels: &HashMap<String, HashMap<String, String>>,
) -> Vec<&'a IndexedPod> {
    match (&peer.namespace_selector, &peer.pod_selector) {
        (Some(ns_sel), Some(pod_sel)) => all_pods
            .iter()
            .filter(|pod| {
                ns_labels
                    .get(&pod.namespace)
                    .is_some_and(|labels| matches_label_selector(ns_sel, labels))
                    && matches_label_selector(pod_sel, &pod.labels)
            })
            .collect(),
        (Some(ns_sel), None) => all_pods
            .iter()
            .filter(|pod| {
                ns_labels
                    .get(&pod.namespace)
                    .is_some_and(|labels| matches_label_selector(ns_sel, labels))
            })
            .collect(),
        (None, Some(pod_sel)) => all_pods
            .iter()
            .filter(|pod| {
                pod.namespace == policy_ns && matches_label_selector(pod_sel, &pod.labels)
            })
            .collect(),
        (None, None) => Vec::new(),
    }
}

fn parse_ip_block(block: &IPBlock) -> Option<PeerAddr> {
    let cidr = normalize_ipv4_cidr(&block.cidr)?;

    let mut excepts: BTreeSet<String> = BTreeSet::new();
    for raw_except in block.except.iter().flatten() {
        if let Some(normalized) = normalize_ipv4_cidr(raw_except) {
            excepts.insert(normalized);
        }
    }

    if excepts.is_empty() {
        Some(PeerAddr::Cidr(cidr))
    } else {
        Some(PeerAddr::IpBlockWithExcept {
            cidr,
            except: excepts.into_iter().collect(),
        })
    }
}

fn normalize_ipv4_cidr(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let (ip_str, prefix) = match trimmed.split_once('/') {
        Some((ip_part, prefix_part)) => {
            let prefix: u8 = prefix_part.parse().ok()?;
            if prefix > 32 {
                return None;
            }
            (ip_part, prefix)
        }
        None => (trimmed, 32),
    };

    let ip: Ipv4Addr = ip_str.parse().ok()?;
    let mask = if prefix == 0 {
        0u32
    } else {
        !0u32 << (32 - prefix)
    };
    let network = Ipv4Addr::from(u32::from(ip) & mask);

    Some(format!("{network}/{prefix}"))
}

fn render_filter_rules(
    ingress_rules_by_ip: &BTreeMap<Ipv4Addr, BTreeSet<AllowRule>>,
    egress_rules_by_ip: &BTreeMap<Ipv4Addr, BTreeSet<AllowRule>>,
) -> CompiledNetworkPolicyRules {
    let mut dynamic_chains: Vec<String> = Vec::new();
    let mut ipblock_chains: BTreeMap<String, (Direction, String, Vec<String>)> = BTreeMap::new();
    let mut chain_bodies: Vec<String> = Vec::new();
    let mut egress_dispatch: Vec<String> = Vec::new();
    let mut ingress_dispatch: Vec<String> = Vec::new();
    let mut uses_ipblock_mark = false;

    for (&pod_ip, allow_rules) in egress_rules_by_ip {
        let chain = pod_chain_name(Direction::Egress, pod_ip);
        dynamic_chains.push(chain.clone());
        egress_dispatch.push(format!(
            "-A {NETPOL_EGRESS_CHAIN} -s {pod_ip}/32 -j {chain}\n"
        ));

        let (body, used_mark) =
            render_pod_chain(&chain, Direction::Egress, allow_rules, &mut ipblock_chains);
        uses_ipblock_mark |= used_mark;
        chain_bodies.push(body);
    }

    for (&pod_ip, allow_rules) in ingress_rules_by_ip {
        let chain = pod_chain_name(Direction::Ingress, pod_ip);
        dynamic_chains.push(chain.clone());
        ingress_dispatch.push(format!(
            "-A {NETPOL_INGRESS_CHAIN} -d {pod_ip}/32 -j {chain}\n"
        ));

        let (body, used_mark) =
            render_pod_chain(&chain, Direction::Ingress, allow_rules, &mut ipblock_chains);
        uses_ipblock_mark |= used_mark;
        chain_bodies.push(body);
    }

    let mut all_dynamic_chains: Vec<String> = ipblock_chains.keys().cloned().collect();
    all_dynamic_chains.extend(dynamic_chains);

    let mut rules = String::new();
    rules.push_str("*filter\n");
    rules.push_str(&format!(":{NETPOL_FORWARD_CHAIN} - [0:0]\n"));
    rules.push_str(&format!(":{NETPOL_INPUT_CHAIN} - [0:0]\n"));
    rules.push_str(&format!(":{NETPOL_EGRESS_CHAIN} - [0:0]\n"));
    rules.push_str(&format!(":{NETPOL_INGRESS_CHAIN} - [0:0]\n"));

    for chain in &all_dynamic_chains {
        rules.push_str(&format!(":{chain} - [0:0]\n"));
    }

    for (ib_chain, (dir, cidr, excepts)) in &ipblock_chains {
        let flag = dir.addr_flag();
        for except_cidr in excepts {
            rules.push_str(&format!("-A {ib_chain} {flag} {except_cidr} -j RETURN\n"));
        }
        rules.push_str(&format!(
            "-A {ib_chain} {flag} {cidr} -j MARK --set-xmark {NETPOL_ALLOW_MARK}\n"
        ));
    }

    for body in &chain_bodies {
        rules.push_str(body);
    }

    for line in &egress_dispatch {
        rules.push_str(line);
    }

    for line in &ingress_dispatch {
        rules.push_str(line);
    }

    let has_egress = !egress_rules_by_ip.is_empty();
    let has_ingress = !ingress_rules_by_ip.is_empty();

    if has_egress || has_ingress {
        rules.push_str(&format!(
            "-A {NETPOL_FORWARD_CHAIN} -m conntrack --ctstate RELATED,ESTABLISHED -j RETURN\n"
        ));
        if has_egress {
            rules.push_str(&format!(
                "-A {NETPOL_FORWARD_CHAIN} -j {NETPOL_EGRESS_CHAIN}\n"
            ));
        }
        if has_ingress {
            rules.push_str(&format!(
                "-A {NETPOL_FORWARD_CHAIN} -j {NETPOL_INGRESS_CHAIN}\n"
            ));
        }
        if uses_ipblock_mark {
            rules.push_str(&format!(
                "-A {NETPOL_FORWARD_CHAIN} -m mark --mark {NETPOL_ALLOW_MARK} -j MARK --set-xmark {NETPOL_CLEAR_MARK}\n"
            ));
        }
    }

    if has_egress {
        rules.push_str(&format!(
            "-A {NETPOL_INPUT_CHAIN} -m conntrack --ctstate RELATED,ESTABLISHED -j RETURN\n"
        ));
        rules.push_str(&format!(
            "-A {NETPOL_INPUT_CHAIN} -j {NETPOL_EGRESS_CHAIN}\n"
        ));
        if uses_ipblock_mark {
            rules.push_str(&format!(
                "-A {NETPOL_INPUT_CHAIN} -m mark --mark {NETPOL_ALLOW_MARK} -j MARK --set-xmark {NETPOL_CLEAR_MARK}\n"
            ));
        }
    }

    rules.push_str("COMMIT\n");

    CompiledNetworkPolicyRules {
        iptables_restore_rules: rules,
        dynamic_chains: all_dynamic_chains,
        isolated_ingress_pods: ingress_rules_by_ip.len(),
        isolated_egress_pods: egress_rules_by_ip.len(),
    }
}

fn render_pod_chain(
    chain: &str,
    dir: Direction,
    allow_rules: &BTreeSet<AllowRule>,
    ipblock_chains: &mut BTreeMap<String, (Direction, String, Vec<String>)>,
) -> (String, bool) {
    let mut out = String::new();

    if allow_rules.contains(&AllowRule {
        peer: PeerAddr::Any,
        port: PortMatch::Any,
    }) {
        out.push_str(&format!("-A {chain} -j RETURN\n"));
        out.push_str(&format!("-A {chain} -j DROP\n"));
        return (out, false);
    }

    let uses_ipblock_except = allow_rules
        .iter()
        .any(|rule| matches!(rule.peer, PeerAddr::IpBlockWithExcept { .. }));

    if uses_ipblock_except {
        out.push_str(&format!(
            "-A {chain} -j MARK --set-xmark {NETPOL_CLEAR_MARK}\n"
        ));
    }

    let flag = dir.addr_flag();

    for rule in allow_rules {
        let port_args = rule.port.format_args();
        match &rule.peer {
            PeerAddr::Any => {
                out.push_str(&format!("-A {chain}{port_args} -j RETURN\n"));
            }
            PeerAddr::Cidr(cidr) => {
                out.push_str(&format!("-A {chain} {flag} {cidr}{port_args} -j RETURN\n"));
            }
            PeerAddr::IpBlockWithExcept { cidr, except } => {
                let ib_chain = ipblock_chain_name(dir, cidr, except);
                ipblock_chains
                    .entry(ib_chain.clone())
                    .or_insert_with(|| (dir, cidr.clone(), except.clone()));

                out.push_str(&format!(
                    "-A {chain} {flag} {cidr}{port_args} -j {ib_chain}\n"
                ));
                out.push_str(&format!(
                    "-A {chain} -m mark --mark {NETPOL_ALLOW_MARK} -j RETURN\n"
                ));
            }
        }
    }

    out.push_str(&format!("-A {chain} -j DROP\n"));
    (out, uses_ipblock_except)
}

fn pod_chain_name(dir: Direction, ip: Ipv4Addr) -> String {
    let key = format!("{}:{ip}", dir.tag());
    let hash = fnv1a_64(key.as_bytes());
    format!("{NETPOL_DYNAMIC_CHAIN_PREFIX}{}-{hash:016x}", dir.tag())
}

fn ipblock_chain_name(dir: Direction, cidr: &str, except: &[String]) -> String {
    let mut key = format!("B:{}:{cidr}", dir.tag());
    for e in except {
        key.push('!');
        key.push_str(e);
    }
    let hash = fnv1a_64(key.as_bytes());
    format!("{NETPOL_DYNAMIC_CHAIN_PREFIX}B-{hash:016x}")
}

/// Deterministic 64-bit FNV-1a hash for stable, <=26-char iptables chain names.
fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusternetes_common::resources::{
        Container, ContainerPort, NetworkPolicyEgressRule, NetworkPolicyIngressRule, PodSpec,
        PodStatus,
    };
    use rusternetes_common::types::{LabelSelectorRequirement, ObjectMeta, TypeMeta};
    use serde_json::json;

    // -------------------------------------------------------------------------
    // Test helpers: resource builders
    // -------------------------------------------------------------------------

    fn make_namespace(name: &str, labels: Option<Vec<(&str, &str)>>) -> Namespace {
        let mut ns = Namespace::new(name);
        ns.metadata.labels = labels.map(|pairs| {
            pairs
                .into_iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        });
        ns
    }

    fn make_pod(
        name: &str,
        namespace: &str,
        ip: &str,
        labels: Vec<(&str, &str)>,
        ports: Vec<(Option<&str>, u16, Option<&str>)>,
    ) -> Pod {
        let container_ports: Vec<ContainerPort> = ports
            .into_iter()
            .map(|(port_name, container_port, protocol)| ContainerPort {
                container_port,
                name: port_name.map(String::from),
                protocol: protocol.map(String::from),
                host_port: None,
                host_ip: None,
            })
            .collect();

        let container = Container {
            name: "app".to_string(),
            image: "registry.fedoraproject.org/fedora-minimal:latest".to_string(),
            ports: if container_ports.is_empty() {
                None
            } else {
                Some(container_ports)
            },
            command: None,
            args: None,
            working_dir: None,
            env: None,
            env_from: None,
            resources: None,
            volume_mounts: None,
            volume_devices: None,
            liveness_probe: None,
            readiness_probe: None,
            startup_probe: None,
            lifecycle: None,
            termination_message_path: None,
            termination_message_policy: None,
            image_pull_policy: None,
            security_context: None,
            stdin: None,
            stdin_once: None,
            tty: None,
            resize_policy: None,
            restart_policy: None,
        };

        Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta {
                name: name.to_string(),
                namespace: Some(namespace.to_string()),
                labels: Some(
                    labels
                        .into_iter()
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .collect(),
                ),
                ..ObjectMeta::default()
            },
            spec: Some(PodSpec {
                containers: vec![container],
                ..PodSpec::default()
            }),
            status: Some(PodStatus {
                phase: Some(Phase::Running),
                pod_ip: Some(ip.to_string()),
                ..PodStatus::default()
            }),
        }
    }

    fn selector_labels(pairs: Vec<(&str, &str)>) -> LabelSelector {
        LabelSelector {
            match_labels: Some(
                pairs
                    .into_iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
            ),
            match_expressions: None,
        }
    }

    fn empty_selector() -> LabelSelector {
        LabelSelector::default()
    }

    // -------------------------------------------------------------------------
    // Minimal iptables-restore filter evaluator for deterministic packet tests
    // -------------------------------------------------------------------------

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Verdict {
        Allow,
        Drop,
    }

    #[derive(Debug, Clone, Copy)]
    struct Packet<'a> {
        src: Ipv4Addr,
        dst: Ipv4Addr,
        proto: &'a str,
        dport: u16,
        established: bool,
    }

    fn cidr_contains(cidr: &str, ip: Ipv4Addr) -> bool {
        let (net_str, prefix_str) = cidr.split_once('/').unwrap();
        let net: Ipv4Addr = net_str.parse().unwrap();
        let prefix: u8 = prefix_str.parse().unwrap();
        let mask = if prefix == 0 {
            0u32
        } else {
            !0u32 << (32 - prefix)
        };
        (u32::from(ip) & mask) == (u32::from(net) & mask)
    }

    fn parse_rules_table(restore_text: &str) -> HashMap<String, Vec<Vec<String>>> {
        let mut chains: HashMap<String, Vec<Vec<String>>> = HashMap::new();
        for line in restore_text.lines() {
            let line = line.trim();
            if let Some(rest) = line.strip_prefix(':') {
                let name = rest.split_whitespace().next().unwrap();
                assert!(
                    name.len() <= 28,
                    "iptables chain name exceeds 28 chars: {name}"
                );
                chains.entry(name.to_string()).or_default();
            } else if let Some(rest) = line.strip_prefix("-A ") {
                let tokens: Vec<String> = rest.split_whitespace().map(String::from).collect();
                let chain = tokens[0].clone();
                chains.entry(chain).or_default().push(tokens[1..].to_vec());
            }
        }
        chains
    }

    fn eval_chain(
        chains: &HashMap<String, Vec<Vec<String>>>,
        chain: &str,
        pkt: Packet<'_>,
        mark: &mut u32,
    ) -> Verdict {
        let Some(rules) = chains.get(chain) else {
            panic!("jumped to undeclared chain {chain}");
        };

        for tokens in rules {
            if !rule_matches(tokens, pkt, *mark) {
                continue;
            }

            let jump_idx = tokens.iter().position(|t| t == "-j").unwrap();
            let target = tokens[jump_idx + 1].as_str();
            match target {
                "RETURN" => return Verdict::Allow,
                "DROP" => return Verdict::Drop,
                "MARK" => {
                    let xmark_idx = tokens.iter().position(|t| t == "--set-xmark").unwrap();
                    let (val_s, mask_s) = tokens[xmark_idx + 1].split_once('/').unwrap();
                    let val = u32::from_str_radix(val_s.trim_start_matches("0x"), 16).unwrap();
                    let m = u32::from_str_radix(mask_s.trim_start_matches("0x"), 16).unwrap();
                    *mark = (*mark & !m) ^ val;
                }
                subchain => {
                    if eval_chain(chains, subchain, pkt, mark) == Verdict::Drop {
                        return Verdict::Drop;
                    }
                }
            }
        }

        Verdict::Allow
    }

    fn rule_matches(tokens: &[String], pkt: Packet<'_>, mark: u32) -> bool {
        let mut i = 0;
        while i < tokens.len() {
            match tokens[i].as_str() {
                "-s" => {
                    if !cidr_contains(&tokens[i + 1], pkt.src) {
                        return false;
                    }
                    i += 2;
                }
                "-d" => {
                    if !cidr_contains(&tokens[i + 1], pkt.dst) {
                        return false;
                    }
                    i += 2;
                }
                "-p" => {
                    if tokens[i + 1] != pkt.proto {
                        return false;
                    }
                    i += 2;
                }
                "--dport" => {
                    let spec = &tokens[i + 1];
                    let ok = if let Some((s, e)) = spec.split_once(':') {
                        let start: u16 = s.parse().unwrap();
                        let end: u16 = e.parse().unwrap();
                        pkt.dport >= start && pkt.dport <= end
                    } else {
                        pkt.dport == spec.parse::<u16>().unwrap()
                    };
                    if !ok {
                        return false;
                    }
                    i += 2;
                }
                "-m" => match tokens[i + 1].as_str() {
                    "conntrack" => {
                        assert_eq!(tokens[i + 2], "--ctstate");
                        assert_eq!(tokens[i + 3], "RELATED,ESTABLISHED");
                        if !pkt.established {
                            return false;
                        }
                        i += 4;
                    }
                    "mark" => {
                        assert_eq!(tokens[i + 2], "--mark");
                        let (val_s, mask_s) = tokens[i + 3].split_once('/').unwrap();
                        let val = u32::from_str_radix(val_s.trim_start_matches("0x"), 16).unwrap();
                        let m = u32::from_str_radix(mask_s.trim_start_matches("0x"), 16).unwrap();
                        if (mark & m) != val {
                            return false;
                        }
                        i += 4;
                    }
                    other => panic!("unexpected -m module in test evaluator: {other}"),
                },
                "-j" => break,
                other => panic!("unexpected token in test evaluator: {other}"),
            }
        }
        true
    }

    fn eval_forward(compiled: &CompiledNetworkPolicyRules, pkt: Packet<'_>) -> Verdict {
        let chains = parse_rules_table(&compiled.iptables_restore_rules);
        let mut mark = 0u32;
        let verdict = eval_chain(&chains, NETPOL_FORWARD_CHAIN, pkt, &mut mark);
        if verdict == Verdict::Allow {
            assert_eq!(
                mark, 0,
                "packet mark leaked after KUBE-NWPLCY allow:\n{}",
                compiled.iptables_restore_rules
            );
        }
        verdict
    }

    fn eval_input(compiled: &CompiledNetworkPolicyRules, pkt: Packet<'_>) -> Verdict {
        let chains = parse_rules_table(&compiled.iptables_restore_rules);
        let mut mark = 0u32;
        let verdict = eval_chain(&chains, NETPOL_INPUT_CHAIN, pkt, &mut mark);
        if verdict == Verdict::Allow {
            assert_eq!(
                mark, 0,
                "packet mark leaked after KUBE-NWPLCY-IN allow:\n{}",
                compiled.iptables_restore_rules
            );
        }
        verdict
    }

    fn pkt<'a>(src: &str, dst: &str, proto: &'a str, dport: u16) -> Packet<'a> {
        Packet {
            src: src.parse().unwrap(),
            dst: dst.parse().unwrap(),
            proto,
            dport,
            established: false,
        }
    }

    // -------------------------------------------------------------------------
    // Unit Tests
    // -------------------------------------------------------------------------

    #[test]
    fn no_policies_produces_empty_passthrough_chains() {
        let pods = vec![
            make_pod("a", "default", "10.88.0.2", vec![("app", "a")], vec![]),
            make_pod("b", "default", "10.88.0.3", vec![("app", "b")], vec![]),
        ];
        let namespaces = vec![make_namespace("default", None)];

        let compiled = compile_network_policy_rules(&[], &pods, &namespaces);

        assert_eq!(compiled.isolated_ingress_pods, 0);
        assert_eq!(compiled.isolated_egress_pods, 0);
        assert!(compiled.dynamic_chains.is_empty());
        assert_eq!(
            compiled.iptables_restore_rules,
            "*filter\n:KUBE-NWPLCY - [0:0]\n:KUBE-NWPLCY-IN - [0:0]\n:KUBE-NWPLCY-EGRESS - [0:0]\n:KUBE-NWPLCY-INGRESS - [0:0]\nCOMMIT\n"
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.0.2", "10.88.0.3", "tcp", 80)),
            Verdict::Allow
        );
    }

    #[test]
    fn default_deny_ingress_and_default_policy_types_inference() {
        let pods = vec![
            make_pod("web", "default", "10.88.0.10", vec![("app", "web")], vec![]),
            make_pod(
                "other",
                "default",
                "10.88.0.11",
                vec![("app", "other")],
                vec![],
            ),
            make_pod(
                "outside",
                "other-ns",
                "10.88.0.12",
                vec![("app", "web")],
                vec![],
            ),
        ];
        let namespaces = vec![
            make_namespace("default", None),
            make_namespace("other-ns", None),
        ];

        // Omitted policyTypes and omitted egress -> Ingress-only default deny!
        let deny_ingress = NetworkPolicy::new(
            "deny-web-ingress",
            "default",
            NetworkPolicySpec {
                pod_selector: selector_labels(vec![("app", "web")]),
                ingress: None,
                egress: None,
                policy_types: None,
            },
        );

        let compiled = compile_network_policy_rules(&[deny_ingress], &pods, &namespaces);

        assert_eq!(compiled.isolated_ingress_pods, 1);
        assert_eq!(compiled.isolated_egress_pods, 0);
        assert!(compiled
            .iptables_restore_rules
            .contains("-A KUBE-NWPLCY -m conntrack --ctstate RELATED,ESTABLISHED -j RETURN"));

        // New ingress to default/web is dropped.
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.0.11", "10.88.0.10", "tcp", 80)),
            Verdict::Drop
        );
        // Established reply to default/web is still allowed.
        let mut reply = pkt("10.88.0.11", "10.88.0.10", "tcp", 45000);
        reply.established = true;
        assert_eq!(eval_forward(&compiled, reply), Verdict::Allow);
        // Egress from default/web is NOT isolated (allowed).
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.0.10", "10.88.0.11", "tcp", 80)),
            Verdict::Allow
        );
        // Non-selected pod in same namespace and matching-label pod in another namespace stay open.
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.0.10", "10.88.0.11", "tcp", 80)),
            Verdict::Allow
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.0.11", "10.88.0.12", "tcp", 80)),
            Verdict::Allow
        );
    }

    #[test]
    fn default_deny_egress_blocks_forward_and_host_input_while_allowing_replies() {
        let pods = vec![
            make_pod(
                "locked",
                "default",
                "10.88.0.20",
                vec![("role", "locked")],
                vec![],
            ),
            make_pod(
                "peer",
                "default",
                "10.88.0.21",
                vec![("role", "peer")],
                vec![],
            ),
        ];

        // Explicit policyTypes: ["Egress"] with empty egress: [] -> Egress-only default deny.
        let deny_egress = NetworkPolicy::new(
            "deny-all-egress",
            "default",
            NetworkPolicySpec {
                pod_selector: selector_labels(vec![("role", "locked")]),
                ingress: None,
                egress: Some(vec![]),
                policy_types: Some(vec!["Egress".to_string()]),
            },
        );

        let compiled = compile_network_policy_rules(&[deny_egress], &pods, &[]);

        assert_eq!(compiled.isolated_ingress_pods, 0);
        assert_eq!(compiled.isolated_egress_pods, 1);

        // Egress from locked -> peer and locked -> external and locked -> host API server dropped.
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.0.20", "10.88.0.21", "tcp", 80)),
            Verdict::Drop
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.0.20", "8.8.8.8", "udp", 53)),
            Verdict::Drop
        );
        assert_eq!(
            eval_input(&compiled, pkt("10.88.0.20", "10.88.0.1", "tcp", 6443)),
            Verdict::Drop
        );

        // Established reply from locked -> host (e.g., kubelet probe response) is allowed!
        let mut probe_reply = pkt("10.88.0.20", "10.88.0.1", "tcp", 51234);
        probe_reply.established = true;
        assert_eq!(eval_input(&compiled, probe_reply), Verdict::Allow);

        // Ingress to locked is NOT isolated (allowed).
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.0.21", "10.88.0.20", "tcp", 8080)),
            Verdict::Allow
        );
        // Non-isolated pod can still reach host API server.
        assert_eq!(
            eval_input(&compiled, pkt("10.88.0.21", "10.88.0.1", "tcp", 6443)),
            Verdict::Allow
        );
    }

    #[test]
    fn omitted_policy_types_with_empty_egress_implies_both_ingress_and_egress() {
        let pods = vec![make_pod(
            "p",
            "default",
            "10.88.0.30",
            vec![("app", "p")],
            vec![],
        )];

        let policy = NetworkPolicy::new(
            "implicit-both",
            "default",
            NetworkPolicySpec {
                pod_selector: empty_selector(),
                ingress: None,
                egress: Some(vec![]),
                policy_types: None,
            },
        );

        let compiled = compile_network_policy_rules(&[policy], &pods, &[]);

        assert_eq!(compiled.isolated_ingress_pods, 1);
        assert_eq!(compiled.isolated_egress_pods, 1);
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.0.99", "10.88.0.30", "tcp", 80)),
            Verdict::Drop
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.0.30", "10.88.0.99", "tcp", 80)),
            Verdict::Drop
        );
    }

    #[test]
    fn same_namespace_pod_selector_with_match_labels_and_match_expressions() {
        let pods = vec![
            make_pod("db", "app", "10.88.1.10", vec![("tier", "db")], vec![]),
            make_pod(
                "api-v1",
                "app",
                "10.88.1.11",
                vec![("tier", "api"), ("version", "v1"), ("canary", "false")],
                vec![],
            ),
            make_pod(
                "api-v2",
                "app",
                "10.88.1.12",
                vec![("tier", "api"), ("version", "v2")],
                vec![],
            ),
            make_pod(
                "api-legacy",
                "app",
                "10.88.1.13",
                vec![("tier", "api"), ("version", "v0"), ("deprecated", "yes")],
                vec![],
            ),
            make_pod(
                "other-ns-api",
                "other",
                "10.88.1.14",
                vec![("tier", "api"), ("version", "v1")],
                vec![],
            ),
        ];

        let policy = NetworkPolicy::new(
            "allow-active-apis",
            "app",
            NetworkPolicySpec {
                pod_selector: selector_labels(vec![("tier", "db")]),
                policy_types: Some(vec!["Ingress".to_string()]),
                egress: None,
                ingress: Some(vec![NetworkPolicyIngressRule {
                    ports: Some(vec![NetworkPolicyPort {
                        protocol: Some("TCP".to_string()),
                        port: Some(json!(5432)),
                        end_port: None,
                    }]),
                    from: Some(vec![NetworkPolicyPeer {
                        pod_selector: Some(LabelSelector {
                            match_labels: Some(
                                [("tier".to_string(), "api".to_string())]
                                    .into_iter()
                                    .collect(),
                            ),
                            match_expressions: Some(vec![
                                LabelSelectorRequirement {
                                    key: "version".to_string(),
                                    operator: "In".to_string(),
                                    values: Some(vec!["v1".to_string(), "v2".to_string()]),
                                },
                                LabelSelectorRequirement {
                                    key: "deprecated".to_string(),
                                    operator: "DoesNotExist".to_string(),
                                    values: None,
                                },
                                LabelSelectorRequirement {
                                    key: "tier".to_string(),
                                    operator: "Exists".to_string(),
                                    values: None,
                                },
                                LabelSelectorRequirement {
                                    key: "canary".to_string(),
                                    operator: "NotIn".to_string(),
                                    values: Some(vec!["true".to_string()]),
                                },
                            ]),
                        }),
                        namespace_selector: None,
                        ip_block: None,
                    }]),
                }]),
            },
        );

        let compiled = compile_network_policy_rules(&[policy], &pods, &[]);

        // api-v1 and api-v2 match all requirements on port 5432.
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.1.11", "10.88.1.10", "tcp", 5432)),
            Verdict::Allow
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.1.12", "10.88.1.10", "tcp", 5432)),
            Verdict::Allow
        );
        // Wrong port is dropped.
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.1.11", "10.88.1.10", "tcp", 5433)),
            Verdict::Drop
        );
        // api-legacy fails version In & deprecated DoesNotExist.
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.1.13", "10.88.1.10", "tcp", 5432)),
            Verdict::Drop
        );
        // Same labels in a different namespace must NOT match podSelector-only peer.
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.1.14", "10.88.1.10", "tcp", 5432)),
            Verdict::Drop
        );
    }

    #[test]
    fn cross_namespace_selector_and_combined_namespace_pod_intersection() {
        let namespaces = vec![
            make_namespace("backend", None), // relies on kubernetes.io/metadata.name fallback
            make_namespace("frontend", Some(vec![("env", "prod")])),
            make_namespace("staging", Some(vec![("env", "staging")])),
            make_namespace("ops", None), // relies on kubernetes.io/metadata.name fallback
        ];

        let pods = vec![
            make_pod("svc", "backend", "10.88.2.10", vec![("app", "svc")], vec![]),
            make_pod(
                "fe-good",
                "frontend",
                "10.88.2.20",
                vec![("role", "client")],
                vec![],
            ),
            make_pod(
                "fe-other",
                "frontend",
                "10.88.2.21",
                vec![("role", "batch")],
                vec![],
            ),
            make_pod(
                "stg-client",
                "staging",
                "10.88.2.30",
                vec![("role", "client")],
                vec![],
            ),
            make_pod(
                "ops-tool",
                "ops",
                "10.88.2.40",
                vec![("role", "debug")],
                vec![],
            ),
        ];

        let policy = NetworkPolicy::new(
            "allow-prod-clients-and-ops-ns",
            "backend",
            NetworkPolicySpec {
                pod_selector: selector_labels(vec![("app", "svc")]),
                policy_types: Some(vec!["Ingress".to_string()]),
                egress: None,
                ingress: Some(vec![NetworkPolicyIngressRule {
                    ports: None,
                    from: Some(vec![
                        // Combined peer: intersection of env=prod namespace AND role=client pod.
                        NetworkPolicyPeer {
                            namespace_selector: Some(selector_labels(vec![("env", "prod")])),
                            pod_selector: Some(selector_labels(vec![("role", "client")])),
                            ip_block: None,
                        },
                        // Namespace-only peer using kubernetes.io/metadata.name fallback.
                        NetworkPolicyPeer {
                            namespace_selector: Some(selector_labels(vec![(
                                "kubernetes.io/metadata.name",
                                "ops",
                            )])),
                            pod_selector: None,
                            ip_block: None,
                        },
                    ]),
                }]),
            },
        );

        let compiled = compile_network_policy_rules(&[policy], &pods, &namespaces);

        // Matches combined (env=prod AND role=client).
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.2.20", "10.88.2.10", "tcp", 8080)),
            Verdict::Allow
        );
        // Same namespace env=prod, wrong pod role -> dropped!
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.2.21", "10.88.2.10", "tcp", 8080)),
            Verdict::Drop
        );
        // Right pod role, wrong namespace env=staging -> dropped!
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.2.30", "10.88.2.10", "tcp", 8080)),
            Verdict::Drop
        );
        // Matches namespaceSelector on kubernetes.io/metadata.name=ops (fallback).
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.2.40", "10.88.2.10", "tcp", 8080)),
            Verdict::Allow
        );
    }

    #[test]
    fn ip_block_with_except_and_additive_union() {
        let pods = vec![make_pod(
            "gateway",
            "default",
            "10.88.3.10",
            vec![("app", "gw")],
            vec![],
        )];

        // Policy 1: allow 10.0.0.0/8 except 10.1.0.0/16 and 10.2.0.0/24 on TCP 443.
        let p1 = NetworkPolicy::new(
            "allow-corp-cidr",
            "default",
            NetworkPolicySpec {
                pod_selector: selector_labels(vec![("app", "gw")]),
                policy_types: Some(vec!["Ingress".to_string()]),
                egress: None,
                ingress: Some(vec![NetworkPolicyIngressRule {
                    ports: Some(vec![NetworkPolicyPort {
                        protocol: Some("TCP".to_string()),
                        port: Some(json!(443)),
                        end_port: None,
                    }]),
                    from: Some(vec![NetworkPolicyPeer {
                        pod_selector: None,
                        namespace_selector: None,
                        ip_block: Some(IPBlock {
                            cidr: "10.0.0.0/8".to_string(),
                            except: Some(vec![
                                "10.1.0.0/16".to_string(),
                                "10.2.0.0/24".to_string(),
                            ]),
                        }),
                    }]),
                }]),
            },
        );

        // Policy 2 (additive union): explicitly allow 10.1.0.5/32 even though p1 excepted 10.1.0.0/16!
        let p2 = NetworkPolicy::new(
            "allow-admin-host",
            "default",
            NetworkPolicySpec {
                pod_selector: selector_labels(vec![("app", "gw")]),
                policy_types: Some(vec!["Ingress".to_string()]),
                egress: None,
                ingress: Some(vec![NetworkPolicyIngressRule {
                    ports: Some(vec![NetworkPolicyPort {
                        protocol: Some("TCP".to_string()),
                        port: Some(json!(443)),
                        end_port: None,
                    }]),
                    from: Some(vec![NetworkPolicyPeer {
                        pod_selector: None,
                        namespace_selector: None,
                        ip_block: Some(IPBlock {
                            cidr: "10.1.0.5/32".to_string(),
                            except: None,
                        }),
                    }]),
                }]),
            },
        );

        let compiled = compile_network_policy_rules(&[p1, p2], &pods, &[]);

        // Verify except CIDRs return BEFORE the cidr MARK rule in the helper chain.
        let except_pos = compiled
            .iptables_restore_rules
            .find("-s 10.1.0.0/16 -j RETURN")
            .expect("except RETURN rule missing");
        let cidr_mark_pos = compiled
            .iptables_restore_rules
            .find("-s 10.0.0.0/8 -j MARK --set-xmark 0x10000/0x10000")
            .expect("cidr MARK rule missing");
        assert!(
            except_pos < cidr_mark_pos,
            "except RETURN must precede cidr MARK:\n{}",
            compiled.iptables_restore_rules
        );

        // Inside 10.0.0.0/8, not excepted -> allowed on 443, dropped on 80.
        assert_eq!(
            eval_forward(&compiled, pkt("10.5.0.1", "10.88.3.10", "tcp", 443)),
            Verdict::Allow
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.5.0.1", "10.88.3.10", "tcp", 80)),
            Verdict::Drop
        );
        // Inside excepted subnets -> dropped.
        assert_eq!(
            eval_forward(&compiled, pkt("10.1.2.3", "10.88.3.10", "tcp", 443)),
            Verdict::Drop
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.2.0.99", "10.88.3.10", "tcp", 443)),
            Verdict::Drop
        );
        // Explicitly re-allowed by Policy 2 (additive union!) -> allowed!
        assert_eq!(
            eval_forward(&compiled, pkt("10.1.0.5", "10.88.3.10", "tcp", 443)),
            Verdict::Allow
        );
        // Outside 10.0.0.0/8 -> dropped.
        assert_eq!(
            eval_forward(&compiled, pkt("192.168.1.5", "10.88.3.10", "tcp", 443)),
            Verdict::Drop
        );
    }

    #[test]
    fn numeric_ports_end_port_ranges_and_named_ports_ingress_and_egress() {
        let pods = vec![
            make_pod(
                "client",
                "default",
                "10.88.4.10",
                vec![("app", "client")],
                vec![],
            ),
            make_pod(
                "server-a",
                "default",
                "10.88.4.20",
                vec![("app", "server")],
                vec![
                    (Some("http"), 8080, Some("TCP")),
                    (Some("dns"), 5353, Some("UDP")),
                ],
            ),
            make_pod(
                "server-b",
                "default",
                "10.88.4.21",
                vec![("app", "server")],
                vec![(Some("http"), 9090, Some("TCP"))],
            ),
        ];

        // Server ingress: allows numeric 443, range 8000-8010 TCP, named "http" TCP, named "dns" UDP.
        let server_ingress = NetworkPolicy::new(
            "server-ports",
            "default",
            NetworkPolicySpec {
                pod_selector: selector_labels(vec![("app", "server")]),
                policy_types: Some(vec!["Ingress".to_string()]),
                egress: None,
                ingress: Some(vec![NetworkPolicyIngressRule {
                    from: None, // all sources
                    ports: Some(vec![
                        NetworkPolicyPort {
                            protocol: None, // defaults to TCP
                            port: Some(json!(443)),
                            end_port: None,
                        },
                        NetworkPolicyPort {
                            protocol: Some("TCP".to_string()),
                            port: Some(json!(8000)),
                            end_port: Some(8010),
                        },
                        NetworkPolicyPort {
                            protocol: Some("TCP".to_string()),
                            port: Some(json!("http")),
                            end_port: None,
                        },
                        NetworkPolicyPort {
                            protocol: Some("UDP".to_string()),
                            port: Some(json!("dns")),
                            end_port: None,
                        },
                        NetworkPolicyPort {
                            protocol: Some("TCP".to_string()),
                            port: Some(json!("nonexistent")),
                            end_port: None,
                        },
                    ]),
                }]),
            },
        );

        // Client egress: allows named "http" TCP to app=server pods ONLY.
        let client_egress = NetworkPolicy::new(
            "client-egress-named",
            "default",
            NetworkPolicySpec {
                pod_selector: selector_labels(vec![("app", "client")]),
                policy_types: Some(vec!["Egress".to_string()]),
                ingress: None,
                egress: Some(vec![NetworkPolicyEgressRule {
                    to: Some(vec![NetworkPolicyPeer {
                        pod_selector: Some(selector_labels(vec![("app", "server")])),
                        namespace_selector: None,
                        ip_block: None,
                    }]),
                    ports: Some(vec![NetworkPolicyPort {
                        protocol: Some("TCP".to_string()),
                        port: Some(json!("http")),
                        end_port: None,
                    }]),
                }]),
            },
        );

        let compiled = compile_network_policy_rules(&[server_ingress, client_egress], &pods, &[]);

        assert!(compiled
            .iptables_restore_rules
            .contains("-p tcp --dport 8000:8010 -j RETURN"));

        // External -> server-a: numeric 443, range 8000..=8010, named http=8080, named dns=5353/udp.
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.4.99", "10.88.4.20", "tcp", 443)),
            Verdict::Allow
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.4.99", "10.88.4.20", "tcp", 8005)),
            Verdict::Allow
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.4.99", "10.88.4.20", "tcp", 8011)),
            Verdict::Drop
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.4.99", "10.88.4.20", "tcp", 8080)),
            Verdict::Allow
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.4.99", "10.88.4.20", "udp", 5353)),
            Verdict::Allow
        );
        // server-a does not expose 9090; server-b resolves "http" to 9090 (not 8080).
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.4.99", "10.88.4.20", "tcp", 9090)),
            Verdict::Drop
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.4.99", "10.88.4.21", "tcp", 9090)),
            Verdict::Allow
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.4.99", "10.88.4.21", "tcp", 8080)),
            Verdict::Drop
        );

        // Client -> server-a:8080 and client -> server-b:9090 pass BOTH egress AND ingress!
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.4.10", "10.88.4.20", "tcp", 8080)),
            Verdict::Allow
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.4.10", "10.88.4.21", "tcp", 9090)),
            Verdict::Allow
        );
        // Client -> server-a:443 is allowed by server-a ingress, but BLOCKED by client egress!
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.4.10", "10.88.4.20", "tcp", 443)),
            Verdict::Drop
        );
    }

    #[test]
    fn simultaneous_egress_allow_and_ingress_deny_enforces_both_sides() {
        let pods = vec![
            make_pod("a", "default", "10.88.5.10", vec![("app", "a")], vec![]),
            make_pod("b", "default", "10.88.5.20", vec![("app", "b")], vec![]),
        ];

        // Pod A explicitly allows egress to Pod B.
        let allow_egress_a = NetworkPolicy::new(
            "a-allow-b",
            "default",
            NetworkPolicySpec {
                pod_selector: selector_labels(vec![("app", "a")]),
                policy_types: Some(vec!["Egress".to_string()]),
                ingress: None,
                egress: Some(vec![NetworkPolicyEgressRule {
                    ports: None,
                    to: Some(vec![NetworkPolicyPeer {
                        pod_selector: Some(selector_labels(vec![("app", "b")])),
                        namespace_selector: None,
                        ip_block: None,
                    }]),
                }]),
            },
        );

        // Pod B denies ALL ingress.
        let deny_ingress_b = NetworkPolicy::new(
            "b-deny-all",
            "default",
            NetworkPolicySpec {
                pod_selector: selector_labels(vec![("app", "b")]),
                policy_types: Some(vec!["Ingress".to_string()]),
                ingress: Some(vec![]),
                egress: None,
            },
        );

        let compiled = compile_network_policy_rules(&[allow_egress_a, deny_ingress_b], &pods, &[]);

        // Egress from A -> B passes Egress chain via RETURN, then MUST be dropped by B's Ingress chain!
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.5.10", "10.88.5.20", "tcp", 80)),
            Verdict::Drop
        );
    }

    #[test]
    fn policy_deletion_cleans_up_all_dynamic_chains_and_restores_passthrough() {
        let pods = vec![
            make_pod("web", "default", "10.88.6.10", vec![("app", "web")], vec![]),
            make_pod("cli", "default", "10.88.6.11", vec![("app", "cli")], vec![]),
        ];
        let policy = NetworkPolicy::new(
            "deny-web",
            "default",
            NetworkPolicySpec {
                pod_selector: selector_labels(vec![("app", "web")]),
                policy_types: Some(vec!["Ingress".to_string(), "Egress".to_string()]),
                ingress: Some(vec![]),
                egress: Some(vec![]),
            },
        );

        let before = compile_network_policy_rules(&[policy], &pods, &[]);
        assert_eq!(before.isolated_ingress_pods, 1);
        assert_eq!(before.isolated_egress_pods, 1);
        assert_eq!(before.dynamic_chains.len(), 2);
        assert_eq!(
            eval_forward(&before, pkt("10.88.6.11", "10.88.6.10", "tcp", 80)),
            Verdict::Drop
        );

        // Policy deleted: recompiling with empty policy slice clears all dynamic chains and rules.
        let after = compile_network_policy_rules(&[], &pods, &[]);
        assert_eq!(after.isolated_ingress_pods, 0);
        assert_eq!(after.isolated_egress_pods, 0);
        assert!(after.dynamic_chains.is_empty());
        assert!(!after.iptables_restore_rules.contains("DROP"));
        assert!(!after
            .iptables_restore_rules
            .contains(NETPOL_DYNAMIC_CHAIN_PREFIX));
        assert_eq!(
            eval_forward(&after, pkt("10.88.6.11", "10.88.6.10", "tcp", 80)),
            Verdict::Allow
        );
    }

    #[test]
    fn host_network_and_terminated_pods_are_never_isolated() {
        let mut host_pod = make_pod(
            "node-agent",
            "kube-system",
            "192.168.122.10",
            vec![],
            vec![],
        );
        host_pod.spec.as_mut().unwrap().host_network = Some(true);

        let mut done_pod = make_pod("job-1", "kube-system", "10.88.7.50", vec![], vec![]);
        done_pod.status.as_mut().unwrap().phase = Some(Phase::Succeeded);

        let deny_all = NetworkPolicy::new(
            "deny-all",
            "kube-system",
            NetworkPolicySpec {
                pod_selector: empty_selector(),
                policy_types: Some(vec!["Ingress".to_string(), "Egress".to_string()]),
                ingress: Some(vec![]),
                egress: Some(vec![]),
            },
        );

        let compiled = compile_network_policy_rules(&[deny_all], &[host_pod, done_pod], &[]);

        assert_eq!(compiled.isolated_ingress_pods, 0);
        assert_eq!(compiled.isolated_egress_pods, 0);
        assert!(compiled.dynamic_chains.is_empty());
    }

    #[test]
    fn non_empty_from_with_zero_matching_pods_does_not_fail_open() {
        let pods = vec![make_pod(
            "target",
            "default",
            "10.88.8.10",
            vec![("app", "target")],
            vec![],
        )];

        let policy = NetworkPolicy::new(
            "allow-ghost",
            "default",
            NetworkPolicySpec {
                pod_selector: selector_labels(vec![("app", "target")]),
                policy_types: Some(vec!["Ingress".to_string()]),
                egress: None,
                ingress: Some(vec![NetworkPolicyIngressRule {
                    ports: Some(vec![NetworkPolicyPort {
                        protocol: Some("TCP".to_string()),
                        port: Some(json!(80)),
                        end_port: None,
                    }]),
                    from: Some(vec![NetworkPolicyPeer {
                        pod_selector: Some(selector_labels(vec![("app", "does-not-exist")])),
                        namespace_selector: None,
                        ip_block: None,
                    }]),
                }]),
            },
        );

        let compiled = compile_network_policy_rules(&[policy], &pods, &[]);

        assert_eq!(compiled.isolated_ingress_pods, 1);
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.8.99", "10.88.8.10", "tcp", 80)),
            Verdict::Drop
        );
    }

    #[test]
    fn deterministic_output_independent_of_input_order() {
        let pods_a = vec![
            make_pod("a", "ns1", "10.88.9.10", vec![("app", "a")], vec![]),
            make_pod("b", "ns1", "10.88.9.20", vec![("app", "b")], vec![]),
        ];
        let pods_b = vec![pods_a[1].clone(), pods_a[0].clone()];

        let pol1 = NetworkPolicy::new(
            "p1",
            "ns1",
            NetworkPolicySpec {
                pod_selector: selector_labels(vec![("app", "a")]),
                policy_types: Some(vec!["Ingress".to_string()]),
                egress: None,
                ingress: Some(vec![NetworkPolicyIngressRule {
                    ports: None,
                    from: Some(vec![NetworkPolicyPeer {
                        pod_selector: Some(selector_labels(vec![("app", "b")])),
                        namespace_selector: None,
                        ip_block: None,
                    }]),
                }]),
            },
        );
        let pol2 = NetworkPolicy::new(
            "p2",
            "ns1",
            NetworkPolicySpec {
                pod_selector: selector_labels(vec![("app", "b")]),
                policy_types: Some(vec!["Egress".to_string()]),
                ingress: None,
                egress: Some(vec![NetworkPolicyEgressRule {
                    ports: None,
                    to: Some(vec![NetworkPolicyPeer {
                        pod_selector: Some(selector_labels(vec![("app", "a")])),
                        namespace_selector: None,
                        ip_block: None,
                    }]),
                }]),
            },
        );

        let r1 = compile_network_policy_rules(&[pol1.clone(), pol2.clone()], &pods_a, &[]);
        let r2 = compile_network_policy_rules(&[pol2, pol1], &pods_b, &[]);

        assert_eq!(r1, r2);
    }

    #[test]
    fn egress_ip_block_with_except_and_protocol_only_ports() {
        let pods = vec![make_pod(
            "worker",
            "default",
            "10.88.10.10",
            vec![("app", "worker")],
            vec![],
        )];

        let policy = NetworkPolicy::new(
            "egress-internet-not-private",
            "default",
            NetworkPolicySpec {
                pod_selector: selector_labels(vec![("app", "worker")]),
                policy_types: Some(vec!["Egress".to_string()]),
                ingress: None,
                egress: Some(vec![
                    NetworkPolicyEgressRule {
                        // Allow all UDP (any port) to 0.0.0.0/0 except 10.0.0.0/8.
                        ports: Some(vec![NetworkPolicyPort {
                            protocol: Some("UDP".to_string()),
                            port: None,
                            end_port: None,
                        }]),
                        to: Some(vec![NetworkPolicyPeer {
                            pod_selector: None,
                            namespace_selector: None,
                            ip_block: Some(IPBlock {
                                cidr: "0.0.0.0/0".to_string(),
                                except: Some(vec!["10.0.0.0/8".to_string()]),
                            }),
                        }]),
                    },
                    NetworkPolicyEgressRule {
                        // Allow SCTP 38412 to 198.51.100.0/24 without except (direct rule).
                        ports: Some(vec![NetworkPolicyPort {
                            protocol: Some("SCTP".to_string()),
                            port: Some(json!(38412)),
                            end_port: None,
                        }]),
                        to: Some(vec![NetworkPolicyPeer {
                            pod_selector: None,
                            namespace_selector: None,
                            ip_block: Some(IPBlock {
                                cidr: "198.51.100.0/24".to_string(),
                                except: None,
                            }),
                        }]),
                    },
                ]),
            },
        );

        let compiled = compile_network_policy_rules(&[policy], &pods, &[]);

        // Direct rule for SCTP without except, helper chain for 0.0.0.0/0 except 10.0.0.0/8.
        assert!(compiled
            .iptables_restore_rules
            .contains("-d 198.51.100.0/24 -p sctp --dport 38412 -j RETURN"));
        assert!(compiled
            .iptables_restore_rules
            .contains("-d 10.0.0.0/8 -j RETURN"));

        // External UDP allowed on any port; TCP blocked; private 10.x UDP blocked (excepted).
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.10.10", "1.1.1.1", "udp", 53)),
            Verdict::Allow
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.10.10", "1.1.1.1", "udp", 12345)),
            Verdict::Allow
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.10.10", "1.1.1.1", "tcp", 443)),
            Verdict::Drop
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.10.10", "10.88.10.20", "udp", 53)),
            Verdict::Drop
        );
        // Host INPUT also enforces the same egress rule and cleans up the mark!
        assert_eq!(
            eval_input(&compiled, pkt("10.88.10.10", "10.88.10.1", "udp", 53)),
            Verdict::Drop
        );
        assert_eq!(
            eval_input(&compiled, pkt("10.88.10.10", "192.0.2.1", "udp", 53)),
            Verdict::Allow
        );
        // SCTP 38412 to 198.51.100.5 allowed, wrong port dropped.
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.10.10", "198.51.100.5", "sctp", 38412)),
            Verdict::Allow
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.10.10", "198.51.100.5", "sctp", 38413)),
            Verdict::Drop
        );
    }

    #[test]
    fn separate_namespace_and_pod_peers_are_unioned_and_allow_all_works() {
        let namespaces = vec![
            make_namespace("team-a", Some(vec![("team", "a")])),
            make_namespace("team-b", Some(vec![("team", "b")])),
        ];
        let pods = vec![
            make_pod(
                "target",
                "team-a",
                "10.88.11.10",
                vec![("app", "target")],
                vec![],
            ),
            make_pod(
                "same-ns-ok",
                "team-a",
                "10.88.11.11",
                vec![("role", "caller")],
                vec![],
            ),
            make_pod(
                "same-ns-no",
                "team-a",
                "10.88.11.12",
                vec![("role", "other")],
                vec![],
            ),
            make_pod(
                "other-ns-any",
                "team-b",
                "10.88.11.20",
                vec![("role", "other")],
                vec![],
            ),
            make_pod(
                "open-pod",
                "team-a",
                "10.88.11.30",
                vec![("app", "open")],
                vec![],
            ),
        ];

        // Two separate peers in `from` -> OR (union):
        //   1. ANY pod in namespace team=b
        //   2. OR role=caller pods in team-a (policy's namespace)
        let union_policy = NetworkPolicy::new(
            "union-peers",
            "team-a",
            NetworkPolicySpec {
                pod_selector: selector_labels(vec![("app", "target")]),
                policy_types: Some(vec!["Ingress".to_string()]),
                egress: None,
                ingress: Some(vec![NetworkPolicyIngressRule {
                    ports: None,
                    from: Some(vec![
                        NetworkPolicyPeer {
                            namespace_selector: Some(selector_labels(vec![("team", "b")])),
                            pod_selector: None,
                            ip_block: None,
                        },
                        NetworkPolicyPeer {
                            namespace_selector: None,
                            pod_selector: Some(selector_labels(vec![("role", "caller")])),
                            ip_block: None,
                        },
                    ]),
                }]),
            },
        );

        // Allow-all ingress (`ingress: [{}]`) allows every source & port.
        let allow_all_policy = NetworkPolicy::new(
            "allow-all-open",
            "team-a",
            NetworkPolicySpec {
                pod_selector: selector_labels(vec![("app", "open")]),
                policy_types: Some(vec!["Ingress".to_string()]),
                egress: None,
                ingress: Some(vec![NetworkPolicyIngressRule {
                    ports: None,
                    from: None,
                }]),
            },
        );

        let compiled =
            compile_network_policy_rules(&[union_policy, allow_all_policy], &pods, &namespaces);

        assert_eq!(
            eval_forward(&compiled, pkt("10.88.11.11", "10.88.11.10", "tcp", 80)),
            Verdict::Allow
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.11.20", "10.88.11.10", "tcp", 80)),
            Verdict::Allow
        );
        assert_eq!(
            eval_forward(&compiled, pkt("10.88.11.12", "10.88.11.10", "tcp", 80)),
            Verdict::Drop
        );
        assert_eq!(
            eval_forward(&compiled, pkt("203.0.113.5", "10.88.11.30", "tcp", 1234)),
            Verdict::Allow
        );
    }

    #[test]
    fn ipv6_cidrs_and_dual_stack_pod_ips_skip_ipv6_cleanly() {
        let mut pod = make_pod(
            "dual",
            "default",
            "10.88.12.10",
            vec![("app", "dual")],
            vec![],
        );
        pod.status.as_mut().unwrap().pod_i_ps = Some(vec![
            rusternetes_common::resources::PodIP {
                ip: "10.88.12.10".to_string(),
            },
            rusternetes_common::resources::PodIP {
                ip: "fd00::10".to_string(),
            },
        ]);

        let policy = NetworkPolicy::new(
            "mixed-ipblock",
            "default",
            NetworkPolicySpec {
                pod_selector: selector_labels(vec![("app", "dual")]),
                policy_types: Some(vec!["Ingress".to_string()]),
                egress: None,
                ingress: Some(vec![NetworkPolicyIngressRule {
                    ports: None,
                    from: Some(vec![
                        NetworkPolicyPeer {
                            pod_selector: None,
                            namespace_selector: None,
                            ip_block: Some(IPBlock {
                                cidr: "2001:db8::/32".to_string(),
                                except: None,
                            }),
                        },
                        NetworkPolicyPeer {
                            pod_selector: None,
                            namespace_selector: None,
                            ip_block: Some(IPBlock {
                                cidr: "198.51.100.7/24".to_string(), // host bits normalized
                                except: None,
                            }),
                        },
                    ]),
                }]),
            },
        );

        let compiled = compile_network_policy_rules(&[policy], &[pod], &[]);

        assert_eq!(compiled.isolated_ingress_pods, 1);
        assert!(!compiled.iptables_restore_rules.contains("fd00"));
        assert!(!compiled.iptables_restore_rules.contains("2001:db8"));
        assert!(compiled
            .iptables_restore_rules
            .contains("-s 198.51.100.0/24 -j RETURN"));
        assert_eq!(
            eval_forward(&compiled, pkt("198.51.100.42", "10.88.12.10", "tcp", 80)),
            Verdict::Allow
        );
        assert_eq!(
            eval_forward(&compiled, pkt("192.0.2.1", "10.88.12.10", "tcp", 80)),
            Verdict::Drop
        );
    }
}

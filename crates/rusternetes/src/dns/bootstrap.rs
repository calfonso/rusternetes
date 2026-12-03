use anyhow::{bail, Result};
use rusternetes_common::{
    resources::{
        service::{ServicePort, ServiceSpec},
        EndpointAddress, EndpointPort, EndpointSlice, EndpointSubset, Endpoints, IntOrString, Node,
        Service, ServiceType,
    },
    types::ObjectMeta,
    Error,
};
use rusternetes_storage::{build_key, Storage};
use std::{collections::HashMap, net::Ipv4Addr};

const NAME: &str = "kube-dns";
const NAMESPACE: &str = "kube-system";
const SERVICE_KEY: &str = "/registry/services/kube-system/kube-dns";
const ENDPOINTS_KEY: &str = "/registry/endpoints/kube-system/kube-dns";
const SLICE_KEY: &str = "/registry/endpointslices/kube-system/kube-dns";

pub(super) async fn node_ipv4(storage: &impl Storage, node: &str) -> Result<Ipv4Addr> {
    // UDP connect selects a source address via the routing table without
    // sending packets. Prefer it to picking an arbitrary bridge interface.
    let default_route_ip = || {
        let socket = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
        socket.connect("198.51.100.1:53").ok()?;
        socket.local_addr().ok()?.ip().to_string().parse().ok()
    };
    if let Some(ip) = default_route_ip().filter(usable_ipv4) {
        return Ok(ip);
    }

    if let Ok(node) = storage.get::<Node>(&build_key("nodes", None, node)).await {
        if let Some(ip) = node
            .status
            .and_then(|status| status.addresses)
            .into_iter()
            .flatten()
            .filter(|a| a.address_type == "InternalIP")
            .filter_map(|a| a.address.parse().ok())
            .find(usable_ipv4)
        {
            return Ok(ip);
        }
    }

    // Air-gapped nodes without a default gateway still have a local LAN IPv4
    // on their primary interface even on a cold boot with an empty database.
    if let Some(ip) = global_interface_ipv4() {
        return Ok(ip);
    }

    bail!("No usable IPv4 address for the embedded DNS endpoint")
}

fn global_interface_ipv4() -> Option<Ipv4Addr> {
    if let Ok(output) = std::process::Command::new("ip")
        .args(["-4", "-o", "addr", "show", "scope", "global"])
        .output()
    {
        if output.status.success() {
            let stdout = String::from_utf8_lossy(&output.stdout);
            if let Some(ip) = parse_ip_addr_output(&stdout) {
                return Some(ip);
            }
        }
    }

    if let Ok(output) = std::process::Command::new("hostname").arg("-I").output() {
        if output.status.success() {
            let stdout = String::from_utf8_lossy(&output.stdout);
            if let Some(ip) = stdout
                .split_whitespace()
                .filter_map(|s| s.parse::<Ipv4Addr>().ok())
                .find(usable_ipv4)
            {
                return Some(ip);
            }
        }
    }

    None
}

fn parse_ip_addr_output(stdout: &str) -> Option<Ipv4Addr> {
    let is_virtual_iface = |name: &str| {
        name == "lo"
            || name.starts_with("podman")
            || name.starts_with("cni")
            || name.starts_with("docker")
            || name.starts_with("virbr")
            || name.starts_with("br-")
            || name.starts_with("veth")
            || name.starts_with("r9s-")
    };

    let mut fallback = None;
    for line in stdout.lines() {
        // Format: "2: enp1s0    inet 192.168.122.129/24 brd ... scope global ..."
        let mut fields = line.split_whitespace();
        let _idx = fields.next()?;
        let iface = fields.next()?;
        let family = fields.next()?;
        let cidr = fields.next()?;
        if family != "inet" {
            continue;
        }
        let Some(ip) = cidr
            .split('/')
            .next()
            .and_then(|s| s.parse::<Ipv4Addr>().ok())
            .filter(usable_ipv4)
        else {
            continue;
        };

        if !is_virtual_iface(iface) {
            return Some(ip);
        }
        fallback.get_or_insert(ip);
    }

    fallback
}

pub(super) fn usable_ipv4(ip: &Ipv4Addr) -> bool {
    !ip.is_loopback() && !ip.is_unspecified() && !ip.is_multicast() && !ip.is_broadcast()
}

pub(super) async fn reconcile(
    storage: &impl Storage,
    cluster_ip: Ipv4Addr,
    node_ip: Ipv4Addr,
    port: u16,
) -> Result<()> {
    anyhow::ensure!(
        usable_ipv4(&node_ip),
        "Invalid embedded DNS endpoint IP {node_ip}"
    );
    ensure_service(storage, cluster_ip.to_string(), port).await?;

    let mut endpoints = Endpoints::new(
        NAME,
        vec![EndpointSubset {
            addresses: Some(vec![EndpointAddress {
                ip: node_ip.to_string(),
                hostname: None,
                node_name: None,
                target_ref: None,
            }]),
            not_ready_addresses: None,
            ports: Some(
                dns_ports()
                    .map(|(name, protocol)| EndpointPort {
                        name: Some(name.into()),
                        port,
                        protocol: Some(protocol.into()),
                        app_protocol: None,
                    })
                    .collect(),
            ),
        }],
    );
    init_meta(&mut endpoints.metadata);
    let skip_mirror = "endpointslice.kubernetes.io/skip-mirror";
    match storage.get::<Endpoints>(ENDPOINTS_KEY).await {
        Ok(mut current) => {
            if current.subsets != endpoints.subsets
                || label(&current.metadata, skip_mirror) != Some("true")
            {
                current.subsets = endpoints.subsets.clone();
                current
                    .metadata
                    .labels
                    .get_or_insert_with(HashMap::new)
                    .insert(skip_mirror.into(), "true".into());
                storage.update(ENDPOINTS_KEY, &current).await?;
            }
        }
        Err(Error::NotFound(_)) => {
            endpoints.metadata.labels = Some(HashMap::from([(skip_mirror.into(), "true".into())]));
            storage.create(ENDPOINTS_KEY, &endpoints).await?;
        }
        Err(e) => return Err(e.into()),
    }

    let mut slice = EndpointSlice::from_endpoints(&endpoints).remove(0);
    init_meta(&mut slice.metadata);
    let managed_by = "endpointslice.kubernetes.io/managed-by";
    let service_name = "kubernetes.io/service-name";
    slice.metadata.labels = Some(HashMap::from([
        (managed_by.into(), "dns.rusternetes.io".into()),
        (service_name.into(), NAME.into()),
    ]));
    match storage.get::<EndpointSlice>(SLICE_KEY).await {
        Ok(mut current) => {
            if current.address_type != slice.address_type
                || current.endpoints != slice.endpoints
                || current.ports != slice.ports
                || label(&current.metadata, managed_by) != label(&slice.metadata, managed_by)
                || label(&current.metadata, service_name) != Some(NAME)
            {
                current.address_type = slice.address_type;
                current.endpoints = slice.endpoints;
                current.ports = slice.ports;
                current
                    .metadata
                    .labels
                    .get_or_insert_with(HashMap::new)
                    .extend(slice.metadata.labels.unwrap_or_default());
                storage.update(SLICE_KEY, &current).await?;
            }
        }
        Err(Error::NotFound(_)) => {
            storage.create(SLICE_KEY, &slice).await?;
        }
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

async fn ensure_service(storage: &impl Storage, cluster_ip: String, port: u16) -> Result<()> {
    let current = match storage.get::<Service>(SERVICE_KEY).await {
        Ok(service) => Some(service),
        Err(Error::NotFound(_)) => None,
        Err(e) => return Err(e.into()),
    };
    if current.as_ref().and_then(|s| s.spec.cluster_ip.as_deref()) != Some(cluster_ip.as_str()) {
        let services: Vec<Service> = storage.list("/registry/services/").await?;
        if let Some(service) = services.iter().find(|s| {
            (s.metadata.name != NAME || s.metadata.namespace.as_deref() != Some(NAMESPACE))
                && s.spec
                    .cluster_ip
                    .iter()
                    .chain(s.spec.cluster_ips.iter().flatten())
                    .any(|ip| *ip == cluster_ip)
        }) {
            bail!(
                "Embedded DNS ClusterIP {cluster_ip} is already used by Service {}/{}",
                service.metadata.namespace.as_deref().unwrap_or("default"),
                service.metadata.name
            );
        }
    }

    let desired = ServiceSpec {
        service_type: Some(ServiceType::ClusterIP),
        cluster_ip: Some(cluster_ip.clone()),
        cluster_ips: Some(vec![cluster_ip]),
        ports: dns_ports()
            .map(|(name, protocol)| ServicePort {
                name: Some(name.into()),
                port: 53,
                target_port: Some(IntOrString::Int(port.into())),
                protocol: Some(protocol.into()),
                node_port: None,
                app_protocol: None,
            })
            .collect(),
        ..Default::default()
    };
    if let Some(mut service) = current {
        let spec = &service.spec;
        let ports_match = spec.ports.len() == desired.ports.len()
            && desired.ports.iter().all(|wanted| {
                spec.ports.iter().any(|p| {
                    p.name == wanted.name
                        && p.protocol == wanted.protocol
                        && p.port == wanted.port
                        && p.target_port == wanted.target_port
                        && p.node_port.is_none()
                })
            });
        if spec.service_type != desired.service_type
            || spec.selector.is_some()
            || spec.cluster_ip != desired.cluster_ip
            || spec.cluster_ips != desired.cluster_ips
            || !ports_match
        {
            service.spec = desired;
            storage.update(SERVICE_KEY, &service).await?;
        }
    } else {
        let mut service = Service::new(NAME, desired);
        init_meta(&mut service.metadata);
        storage.create(SERVICE_KEY, &service).await?;
    }
    Ok(())
}

fn dns_ports() -> impl Iterator<Item = (&'static str, &'static str)> {
    [("dns", "UDP"), ("dns-tcp", "TCP")].into_iter()
}

fn init_meta(meta: &mut ObjectMeta) {
    meta.namespace = Some(NAMESPACE.into());
    meta.ensure_uid();
    meta.ensure_creation_timestamp();
}

fn label<'a>(meta: &'a ObjectMeta, key: &str) -> Option<&'a str> {
    meta.labels.as_ref()?.get(key).map(String::as_str)
}

#[cfg(test)]
mod tests {
    use super::parse_ip_addr_output;
    use std::net::Ipv4Addr;

    #[test]
    fn prefers_non_virtual_interface_when_no_default_route() {
        let sample = "\
2: r9s-crio0    inet 10.85.0.1/16 brd 10.85.255.255 scope global r9s-crio0\\ valid_lft forever
3: podman0    inet 10.88.0.1/16 brd 10.88.255.255 scope global podman0\\ valid_lft forever
4: enp1s0    inet 192.168.122.129/24 brd 192.168.122.255 scope global dynamic enp1s0\\ valid_lft 3500sec
";
        assert_eq!(
            parse_ip_addr_output(sample),
            Some(Ipv4Addr::new(192, 168, 122, 129))
        );
    }

    #[test]
    fn falls_back_to_bridge_ip_if_only_virtual_interfaces_exist() {
        let sample = "2: r9s-crio0    inet 10.85.0.1/16 scope global r9s-crio0\n";
        assert_eq!(
            parse_ip_addr_output(sample),
            Some(Ipv4Addr::new(10, 85, 0, 1))
        );
    }
}

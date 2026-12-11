use super::wire::{self, Data, Reply, ANY, CNAME, NOERROR, NXDOMAIN, SRV};
use rusternetes_common::{
    resources::{EndpointSlice, Endpoints, IntOrString, Pod, Service, ServiceType},
    types::{ObjectMeta, Phase},
};
use rusternetes_storage::Storage;
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    net::IpAddr,
};

pub(super) struct Records {
    domain: String,
    soa: Data,
    names: HashMap<String, BTreeSet<Data>>,
}

impl Records {
    pub async fn load(storage: &impl Storage, domain: &str) -> anyhow::Result<Self> {
        let (services, endpoints, slices, pods) = tokio::try_join!(
            storage.list("/registry/services/"),
            storage.list("/registry/endpoints/"),
            storage.list("/registry/endpointslices/"),
            storage.list("/registry/pods/"),
        )?;

        Ok(Self::build(domain, services, endpoints, slices, pods))
    }

    pub fn build(
        domain: &str,
        services: Vec<Service>,
        endpoints: Vec<Endpoints>,
        slices: Vec<EndpointSlice>,
        pods: Vec<Pod>,
    ) -> Self {
        let ns = format!("ns.dns.{domain}");
        let mut records = Self {
            domain: domain.into(),
            soa: Data::Soa {
                ns: ns.clone(),
                contact: format!("hostmaster.{domain}"),
            },
            names: HashMap::new(),
        };
        records.insert(domain, records.soa.clone());
        records.insert(domain, Data::Ns(ns.clone()));
        records.insert(&format!("dns-version.{domain}"), Data::Txt("1.1.0"));

        let mut slices_by_service: HashMap<_, Vec<_>> = HashMap::new();
        for slice in &slices {
            if let Some(name) = slice
                .metadata
                .labels
                .as_ref()
                .and_then(|labels| labels.get("kubernetes.io/service-name"))
            {
                slices_by_service
                    .entry((namespace(&slice.metadata), name.as_str()))
                    .or_default()
                    .push(slice);
            }
        }
        let endpoints_by_service: HashMap<_, _> = endpoints
            .iter()
            .map(|ep| ((namespace(&ep.metadata), ep.metadata.name.as_str()), ep))
            .collect();

        let mut pods_by_namespace: HashMap<_, Vec<_>> = HashMap::new();
        for pod in &pods {
            let Some(status) = &pod.status else {
                continue;
            };
            if matches!(status.phase, Some(Phase::Succeeded | Phase::Failed)) {
                continue;
            }
            let ips = status
                .pod_ip
                .iter()
                .chain(status.pod_i_ps.iter().flatten().map(|entry| &entry.ip))
                .filter_map(|ip| ip.parse::<IpAddr>().ok())
                .collect::<BTreeSet<_>>();
            if ips.is_empty() {
                continue;
            }
            let namespace = namespace(&pod.metadata);
            for ip in &ips {
                records.insert(
                    &format!("{}.{namespace}.pod.{domain}", ip_label(*ip)),
                    Data::Address(*ip),
                );
            }
            pods_by_namespace
                .entry(namespace)
                .or_default()
                .push((pod, ips));
        }

        for service in &services {
            let namespace = namespace(&service.metadata);
            let service_name = service.metadata.name.as_str();
            let key = (namespace, service_name);
            let fqdn = format!("{service_name}.{namespace}.svc.{domain}");
            let spec = &service.spec;
            let headless = spec.cluster_ip.as_deref() == Some("None");
            if spec.service_type == Some(ServiceType::ExternalName) {
                if let Some(target) = &spec.external_name {
                    let target = target.trim_end_matches('.').to_ascii_lowercase();
                    if wire::valid_name(&target) {
                        records.insert(&fqdn, Data::Cname(target));
                    }
                }
                continue;
            }

            if !headless {
                let mut has_ip = false;
                for ip in spec
                    .cluster_ip
                    .iter()
                    .chain(spec.cluster_ips.iter().flatten())
                {
                    if let Ok(ip) = ip.parse() {
                        has_ip = true;
                        records.address(&fqdn, ip);
                        if service_name == "kube-dns" && namespace == "kube-system" {
                            records.insert(&ns, Data::Address(ip));
                        }
                    }
                }
                if has_ip {
                    for port in &spec.ports {
                        records.srv(
                            &fqdn,
                            port.name.as_deref(),
                            port.protocol.as_deref(),
                            port.port,
                            &fqdn,
                        );
                    }
                }
            }

            let publish_unready = spec.publish_not_ready_addresses.unwrap_or(false);
            if let Some(slices) = slices_by_service.get(&key) {
                for slice in slices {
                    for endpoint in &slice.endpoints {
                        let ready = endpoint.conditions.as_ref().and_then(|c| c.ready);
                        if ready == Some(false) && !publish_unready {
                            continue;
                        }
                        for ip in &endpoint.addresses {
                            records.endpoint(
                                &fqdn,
                                headless,
                                ip,
                                endpoint.hostname.as_deref(),
                                slice.ports.iter().filter_map(|port| {
                                    Some((
                                        port.name.as_deref(),
                                        port.protocol.as_deref(),
                                        port.port?.try_into().ok()?,
                                    ))
                                }),
                            );
                        }
                    }
                }
            } else if let Some(endpoints) = endpoints_by_service.get(&key) {
                for subset in &endpoints.subsets {
                    let unready = publish_unready.then_some(&subset.not_ready_addresses);
                    let addresses = subset
                        .addresses
                        .iter()
                        .chain(unready.into_iter().flatten())
                        .flatten();
                    for endpoint in addresses {
                        records.endpoint(
                            &fqdn,
                            headless,
                            &endpoint.ip,
                            endpoint.hostname.as_deref(),
                            subset
                                .ports
                                .iter()
                                .flatten()
                                .map(|p| (p.name.as_deref(), p.protocol.as_deref(), p.port)),
                        );
                    }
                }
            } else if let Some(selector) = spec.selector.as_ref().filter(|s| !s.is_empty()) {
                // The endpoint controllers may not yet have published this Service.
                for (pod, ips) in pods_by_namespace.get(namespace).into_iter().flatten() {
                    let Some(labels) = &pod.metadata.labels else {
                        continue;
                    };
                    if !selector.iter().all(|(k, v)| labels.get(k) == Some(v)) {
                        continue;
                    }
                    let ready = pod.status.as_ref().is_some_and(|status| {
                        status.conditions.iter().flatten().any(|condition| {
                            condition.condition_type == "Ready" && condition.status == "True"
                        })
                    });
                    if !publish_unready && (!ready || pod.metadata.deletion_timestamp.is_some()) {
                        continue;
                    }
                    let hostname = pod.spec.as_ref().and_then(|spec| {
                        if spec.subdomain.as_deref() == Some(service_name) {
                            spec.hostname.as_deref().or(Some(&pod.metadata.name))
                        } else {
                            None
                        }
                    });
                    let ports = spec.ports.iter().filter_map(|p| {
                        let protocol = p.protocol.as_deref().unwrap_or("TCP");
                        let port = match &p.target_port {
                            None => p.port,
                            Some(IntOrString::Int(port)) => (*port).try_into().ok()?,
                            Some(IntOrString::String(name)) => {
                                pod.spec
                                    .as_ref()?
                                    .containers
                                    .iter()
                                    .flat_map(|c| c.ports.iter().flatten())
                                    .find(|p| {
                                        p.name.as_ref() == Some(name)
                                            && p.protocol.as_deref().unwrap_or("TCP") == protocol
                                    })?
                                    .container_port
                            }
                        };
                        Some((p.name.as_deref(), Some(protocol), port))
                    });
                    for ip in ips {
                        records.endpoint(&fqdn, headless, &ip.to_string(), hostname, ports.clone());
                    }
                }
            }
        }

        // Ancestors of existing records are empty non-terminals, not NXDOMAIN.
        let ancestors: HashSet<_> = records
            .names
            .keys()
            .filter(|name| name.ends_with(&format!(".{domain}")))
            .flat_map(|name| name.match_indices('.').map(|(i, _)| &name[i + 1..]))
            .map(str::to_owned)
            .collect();
        for owner in ancestors {
            records.names.entry(owner).or_default();
        }
        records
    }

    fn insert(&mut self, owner: &str, data: Data) {
        if wire::valid_name(owner) {
            self.names.entry(owner.into()).or_default().insert(data);
        }
    }

    fn address(&mut self, owner: &str, ip: IpAddr) {
        self.insert(owner, Data::Address(ip));
        self.insert(&reverse(ip), Data::Ptr(owner.into()));
    }

    fn srv(
        &mut self,
        owner: &str,
        name: Option<&str>,
        proto: Option<&str>,
        port: u16,
        target: &str,
    ) {
        if let Some(name) = name.filter(|name| !name.is_empty()) {
            let proto = proto.unwrap_or("TCP").to_ascii_lowercase();
            self.insert(
                &format!("_{name}._{proto}.{owner}"),
                Data::Srv(port, target.into()),
            );
        }
    }

    fn endpoint<'a>(
        &mut self,
        owner: &str,
        headless: bool,
        ip: &str,
        hostname: Option<&str>,
        ports: impl Iterator<Item = (Option<&'a str>, Option<&'a str>, u16)>,
    ) {
        let Ok(ip) = ip.parse() else {
            return;
        };
        let label = ip_label(ip);
        let alias = format!("{label}.{owner}");
        let hostname = hostname.filter(|h| !h.contains('.') && wire::valid_name(h));
        let target = format!(
            "{}.{owner}",
            hostname.unwrap_or(&label).to_ascii_lowercase()
        );
        if !wire::valid_name(&target) {
            return;
        }
        self.address(&target, ip);
        self.insert(&alias, Data::Address(ip));
        if headless {
            self.insert(owner, Data::Address(ip));
            for (name, protocol, port) in ports {
                self.srv(owner, name, protocol, port, &target);
            }
        }
    }

    pub fn answer<'a>(&'a self, name: &'a str, kind: u16) -> Option<Reply<'a>> {
        let records = self.names.get(name);
        let in_zone = name == self.domain
            || name
                .strip_suffix(self.domain.as_str())
                .is_some_and(|prefix| prefix.ends_with('.'));
        if records.is_none() && !in_zone {
            return None;
        }

        let mut reply = Reply {
            code: if records.is_some() { NOERROR } else { NXDOMAIN },
            authoritative: true,
            ..Default::default()
        };
        for data in records.into_iter().flatten() {
            let data_type = data.kind();
            if kind == ANY || kind == data_type || data_type == CNAME {
                reply.answers.push((name, data));
            }
        }
        if reply.answers.is_empty() {
            let zone = if in_zone {
                self.domain.as_str()
            } else if name.ends_with(".ip6.arpa") {
                "ip6.arpa"
            } else {
                "in-addr.arpa"
            };
            reply.authority.push((zone, &self.soa));
        } else if kind == SRV || kind == ANY {
            let mut targets = HashSet::new();
            for (_, data) in &reply.answers {
                if let Data::Srv(_, target) = data {
                    if targets.insert(target) {
                        for addr in self.names.get(target).into_iter().flatten() {
                            if matches!(addr, Data::Address(_)) {
                                reply.additional.push((target, addr));
                            }
                        }
                    }
                }
            }
        }
        Some(reply)
    }
}

fn namespace(meta: &ObjectMeta) -> &str {
    meta.namespace.as_deref().unwrap_or("default")
}

fn ip_label(ip: IpAddr) -> String {
    ip.to_string().replace(['.', ':'], "-")
}

fn reverse(ip: IpAddr) -> String {
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, c, d] = ip.octets();
            format!("{d}.{c}.{b}.{a}.in-addr.arpa")
        }
        IpAddr::V6(ip) => {
            let mut name = String::new();
            use std::fmt::Write;
            for octet in ip.octets().iter().rev() {
                let _ = write!(name, "{:x}.{:x}.", octet & 0xf, octet >> 4);
            }
            name.push_str("ip6.arpa");
            name
        }
    }
}

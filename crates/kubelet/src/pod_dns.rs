use rusternetes_common::resources::Pod;
use std::net::IpAddr;

#[derive(Default)]
pub(crate) struct DnsConfig {
    pub servers: Vec<String>,
    pub searches: Vec<String>,
    pub options: Vec<String>,
}

impl DnsConfig {
    pub(crate) fn for_pod(pod: &Pod, cluster_dns: &str, cluster_domain: &str) -> Self {
        let spec = pod.spec.as_ref();
        let host_network = spec.and_then(|s| s.host_network).unwrap_or(false);
        let policy = spec
            .and_then(|s| s.dns_policy.as_deref())
            .unwrap_or("ClusterFirst");
        let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");
        let mut config = match policy {
            "None" => Self::default(),
            "Default" => Self::node(host_network),
            "ClusterFirstWithHostNet" => Self::cluster(namespace, cluster_dns, cluster_domain),
            _ if host_network => Self::node(true),
            _ => Self::cluster(namespace, cluster_dns, cluster_domain),
        };

        if let Some(overrides) = spec.and_then(|s| s.dns_config.as_ref()) {
            for server in overrides.nameservers.iter().flatten() {
                if !config.servers.contains(server) {
                    config.servers.push(server.clone());
                }
            }
            for search in overrides.searches.iter().flatten() {
                if !config.searches.contains(search) {
                    config.searches.push(search.clone());
                }
            }
            for option in overrides.options.iter().flatten() {
                config
                    .options
                    .retain(|old| old.split(':').next() != Some(option.name.as_str()));
                config.options.push(match &option.value {
                    Some(value) => format!("{}:{value}", option.name),
                    None => option.name.clone(),
                });
            }
        }

        // Kubernetes limits the number of nameservers to three.
        config.servers.truncate(3);
        config
    }

    fn node(host_network: bool) -> Self {
        let host = std::fs::read_to_string("/etc/resolv.conf").unwrap_or_default();
        Self::from_node(&host, host_network, || {
            std::fs::read_to_string("/run/systemd/resolve/resolv.conf").unwrap_or_default()
        })
    }

    fn from_node(host: &str, host_network: bool, upstream: impl FnOnce() -> String) -> Self {
        let mut config = Self::parse(host);
        if !host_network {
            config.servers.retain(|ip| !is_loopback(ip));
            if config.servers.is_empty() {
                config.servers = Self::parse(&upstream()).servers;
                config.servers.retain(|ip| !is_loopback(ip));
            }
        }
        config
    }

    fn cluster(namespace: &str, cluster_dns: &str, domain: &str) -> Self {
        Self {
            servers: vec![cluster_dns.to_owned()],
            searches: vec![
                format!("{namespace}.svc.{domain}"),
                format!("svc.{domain}"),
                domain.to_owned(),
            ],
            options: vec!["ndots:5".into()],
        }
    }

    fn parse(content: &str) -> Self {
        let mut config = Self::default();
        for line in content.lines() {
            let line = line.split(['#', ';']).next().unwrap_or_default();
            let mut words = line.split_whitespace();
            match words.next() {
                Some("nameserver") => {
                    if let Some(server) = words.next().filter(|s| s.parse::<IpAddr>().is_ok()) {
                        config.servers.push(server.into());
                    }
                }
                Some("search") => config.searches = words.map(str::to_owned).collect(),
                Some("domain") => config.searches = words.take(1).map(str::to_owned).collect(),
                Some("options") => config.options.extend(words.map(str::to_owned)),
                _ => {}
            }
        }
        config
    }

    pub(crate) fn resolv_conf(&self) -> String {
        let mut content = String::new();
        for server in &self.servers {
            content.push_str(&format!("nameserver {server}\n"));
        }
        if !self.searches.is_empty() {
            content.push_str(&format!("search {}\n", self.searches.join(" ")));
        }
        if !self.options.is_empty() {
            content.push_str(&format!("options {}\n", self.options.join(" ")));
        }
        content
    }
}

fn is_loopback(ip: &str) -> bool {
    ip.parse::<IpAddr>()
        .is_ok_and(|ip| ip.to_canonical().is_loopback())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_pod_uses_real_upstreams_instead_of_the_host_stub() {
        let config = DnsConfig::from_node(
            "nameserver 127.0.0.53\nnameserver ::1\nsearch local.test\noptions edns0\n",
            false,
            || "nameserver 192.168.122.1 # libvirt\nnameserver 127.0.0.1\n".into(),
        );

        assert_eq!(
            config.resolv_conf(),
            "nameserver 192.168.122.1\nsearch local.test\noptions edns0\n"
        );
    }

    #[test]
    fn host_network_can_use_the_stub() {
        let config = DnsConfig::from_node("nameserver 127.0.0.53", true, || unreachable!());

        assert_eq!(config.servers, ["127.0.0.53"]);
    }

    #[test]
    fn cluster_first_is_the_default_policy() {
        let pod = Pod::new("example", Default::default());
        let config = DnsConfig::for_pod(&pod, "10.96.0.10", "cluster.local");

        assert_eq!(config.servers, ["10.96.0.10"]);
        assert_eq!(
            config.searches,
            [
                "default.svc.cluster.local",
                "svc.cluster.local",
                "cluster.local"
            ]
        );
        assert_eq!(config.options, ["ndots:5"]);
    }

    #[test]
    fn none_uses_only_explicit_dns_config() {
        use rusternetes_common::resources::pod::{PodDNSConfig, PodDNSConfigOption};
        let mut pod = Pod::new("example", Default::default());
        pod.spec.as_mut().unwrap().dns_policy = Some("None".into());
        assert!(DnsConfig::for_pod(&pod, "10.96.0.10", "cluster.local")
            .resolv_conf()
            .is_empty());

        pod.spec.as_mut().unwrap().dns_config = Some(PodDNSConfig {
            nameservers: Some(vec!["192.0.2.53".into()]),
            searches: Some(vec!["local.test".into()]),
            options: Some(vec![
                PodDNSConfigOption {
                    name: "ndots".into(),
                    value: Some("3".into()),
                },
                PodDNSConfigOption {
                    name: "edns0".into(),
                    value: None,
                },
            ]),
        });
        let config = DnsConfig::for_pod(&pod, "10.96.0.10", "cluster.local");

        assert_eq!(
            config.resolv_conf(),
            "nameserver 192.0.2.53\nsearch local.test\noptions ndots:3 edns0\n"
        );
    }

    #[test]
    fn cluster_dns_precedes_custom_dns_and_keeps_kubernetes_search_paths() {
        let mut pod = Pod::new("example", Default::default());
        pod.metadata.namespace = Some("test".into());
        let spec = pod.spec.as_mut().unwrap();
        spec.host_network = Some(true);
        spec.dns_policy = Some("ClusterFirstWithHostNet".into());
        spec.dns_config = Some(rusternetes_common::resources::pod::PodDNSConfig {
            nameservers: Some(vec!["192.0.2.53".into(), "10.96.0.10".into()]),
            searches: Some(vec!["local.test".into()]),
            options: None,
        });

        let config = DnsConfig::for_pod(&pod, "10.96.0.10", "cluster.local");

        assert_eq!(
            config.resolv_conf(),
            "nameserver 10.96.0.10\nnameserver 192.0.2.53\n\
             search test.svc.cluster.local svc.cluster.local cluster.local local.test\noptions ndots:5\n"
        );
    }
}

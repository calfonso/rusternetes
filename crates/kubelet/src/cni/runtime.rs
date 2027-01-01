use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tracing::{debug, info, warn};

use super::config::{CniConfigManager, NetworkConfigList};
use super::plugin::CniPluginManager;
use super::result::{CniError, CniResult, ErrorCode};
use super::CniCommand;

/// Network attachment information for a container
#[derive(Debug, Clone)]
pub struct NetworkAttachment {
    /// Container ID
    pub container_id: String,

    /// Network namespace path
    pub netns: String,

    /// Interface name
    pub ifname: String,

    /// Network configuration used
    pub network: String,

    /// CNI result from ADD operation
    pub result: CniResult,

    /// The `CNI_CONTAINERID` the ADD passed (DEL must pass the same one)
    pub cni_id: String,
}

/// CNI Runtime - high-level interface for container network lifecycle
pub struct CniRuntime {
    /// Plugin manager
    plugin_manager: Arc<Mutex<CniPluginManager>>,

    /// Configuration manager
    config_manager: CniConfigManager,

    /// Active network attachments (container_id -> attachments)
    attachments: Arc<Mutex<HashMap<String, Vec<NetworkAttachment>>>>,

    /// Default network to use
    default_network: Option<String>,

    /// Where the `CNI_CONTAINERID` of each network namespace's attachment
    /// is kept, so a DEL after a kubelet or node restart passes the id its
    /// ADD did (as a CRI runtime keeps its sandbox ids).
    state_dir: Option<PathBuf>,
}

/// The `CNI_CONTAINERID` for a pod sandbox the kubelet names by `id` (the
/// pod's UID; see `ContainerRuntime`'s `pod_cni_id`): 64 hex digits, the
/// shape CRI runtimes pass. Plugins derive
/// interface names from it — Cilium's temporary peer is `tmp` + its first
/// five characters, so a pod name with a `:` or `.` there (`web` → `web:e`
/// of `web:eth0`) became an invalid interface name ("unable to create veth
/// pair: invalid argument"). Deterministic, so ADD, CHECK and DEL agree.
pub fn cni_container_id(id: &str) -> String {
    use sha2::Digest as _;
    sha2::Sha256::digest(id.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

impl CniRuntime {
    /// Create a new CNI runtime
    pub fn new(plugin_paths: Vec<PathBuf>, config_dir: PathBuf) -> Result<Self, CniError> {
        let mut plugin_manager = CniPluginManager::new(plugin_paths);
        plugin_manager.discover_plugins()?;

        let config_manager = CniConfigManager::new(config_dir);

        Ok(Self {
            plugin_manager: Arc::new(Mutex::new(plugin_manager)),
            config_manager,
            attachments: Arc::new(Mutex::new(HashMap::new())),
            default_network: None,
            state_dir: None,
        })
    }

    /// Keep each attachment's `CNI_CONTAINERID` in `dir` (see `state_dir`).
    pub fn with_state_dir(mut self, dir: PathBuf) -> Self {
        self.state_dir = Some(dir);
        self
    }

    fn id_record(&self, netns: &str) -> Option<PathBuf> {
        let name = Path::new(netns).file_name()?.to_str()?;
        Some(self.state_dir.as_ref()?.join(name))
    }

    /// The `CNI_CONTAINERID` recorded for the attachment in `netns`.
    fn recorded_id(&self, netns: &str) -> Option<String> {
        let record = std::fs::read_to_string(self.id_record(netns)?).ok()?;
        let id = record.lines().next()?.trim();
        (!id.is_empty()).then(|| id.to_string())
    }

    /// The recorded attachments (`namespace/name`) of pods named `pod_name`.
    pub fn recorded_for(&self, pod_name: &str) -> Vec<String> {
        let records = self.state_dir.as_ref().map(std::fs::read_dir);
        let Some(Ok(records)) = records else {
            return Vec::new();
        };
        records
            .flatten()
            .filter_map(|e| std::fs::read_to_string(e.path()).ok())
            .filter_map(|record| record.lines().nth(1).map(str::to_string))
            .filter(|id| id.split_once('/').is_some_and(|(_, name)| name == pod_name))
            .collect()
    }

    /// The record: the `CNI_CONTAINERID`, then what the attachment is kept as.
    fn record_id(&self, netns: &str, container_id: &str, cni_id: &str) {
        let Some(path) = self.id_record(netns) else {
            return;
        };
        let written = path
            .parent()
            .map_or(Ok(()), std::fs::create_dir_all)
            .and_then(|()| std::fs::write(&path, format!("{cni_id}\n{container_id}\n")));
        if let Err(e) = written {
            warn!("Failed to record the CNI id in {}: {}", path.display(), e);
        }
    }

    fn forget_id(&self, netns: &str) {
        if let Some(path) = self.id_record(netns) {
            let _ = std::fs::remove_file(path);
        }
    }

    /// The `CNI_CONTAINERID` a DEL or CHECK of `container_id`'s attachment
    /// in `netns` passes: the one its ADD passed.
    fn attached_id(&self, container_id: &str, netns: &str, network: &str) -> String {
        self.recorded_id(netns)
            .or_else(|| {
                self.attachments
                    .lock()
                    .unwrap()
                    .get(container_id)?
                    .iter()
                    .find(|a| a.network == network)
                    .map(|a| a.cni_id.clone())
            })
            .unwrap_or_else(|| cni_container_id(container_id))
    }

    /// Set the default network to use
    pub fn with_default_network(mut self, network: String) -> Self {
        self.default_network = Some(network);
        self
    }

    /// Run `call` outside the async worker threads: a plugin is a child
    /// process, and waiting for it on a worker stops the other tasks there.
    pub async fn run_blocking<T: Send + 'static>(
        self: &Arc<Self>,
        call: impl FnOnce(&Self) -> Result<T, CniError> + Send + 'static,
    ) -> Result<T, CniError> {
        let cni = Arc::clone(self);
        tokio::task::spawn_blocking(move || call(&cni))
            .await
            .unwrap_or_else(|e| Err(CniError::new(ErrorCode::IoFailure, e.to_string())))
    }

    /// Setup network for a container (ADD operation)
    pub fn setup_network(
        &self,
        container_id: &str,
        netns: &str,
        ifname: &str,
        network_name: Option<&str>,
    ) -> Result<CniResult, CniError> {
        self.setup_network_with_args(container_id, netns, ifname, network_name, None)
    }

    /// Setup network for a container (ADD operation) with `CNI_ARGS`
    /// (`K8S_POD_NAMESPACE=…;K8S_POD_NAME=…`, as the CRI runtimes pass them).
    pub fn setup_network_with_args(
        &self,
        container_id: &str,
        netns: &str,
        ifname: &str,
        network_name: Option<&str>,
        args: Option<&str>,
    ) -> Result<CniResult, CniError> {
        let cni_id = cni_container_id(container_id);
        self.setup_network_for(container_id, &cni_id, netns, ifname, network_name, args)
    }

    /// Setup network (ADD operation) for the attachment kept as
    /// `container_id`, passing `cni_id` as `CNI_CONTAINERID` (a pod's: see
    /// `cni_container_id`).
    pub fn setup_network_for(
        &self,
        container_id: &str,
        cni_id: &str,
        netns: &str,
        ifname: &str,
        network_name: Option<&str>,
        args: Option<&str>,
    ) -> Result<CniResult, CniError> {
        info!(
            "Setting up network for container {} in netns {}",
            container_id, netns
        );

        // Validate inputs
        if container_id.is_empty() {
            return Err(CniError::new(
                ErrorCode::InvalidEnvironmentVariables,
                "Container ID cannot be empty".to_string(),
            ));
        }

        if netns.is_empty() {
            return Err(CniError::new(
                ErrorCode::InvalidEnvironmentVariables,
                "Network namespace cannot be empty".to_string(),
            ));
        }

        // Check if netns exists
        if !Path::new(netns).exists() {
            return Err(CniError::new(
                ErrorCode::InvalidEnvironmentVariables,
                format!("Network namespace {} does not exist", netns),
            ));
        }

        // Get network configuration
        let network = self.get_network_config(network_name)?;

        // Execute ADD command. A plugin the network names but the last scan
        // did not see (installed after start, e.g. by a CNI agent's pod) is
        // looked for again before giving up.
        let mut plugin_manager = self.plugin_manager.lock().unwrap();
        if network
            .plugins
            .iter()
            .any(|p| !plugin_manager.has_plugin(&p.plugin_type))
        {
            plugin_manager.discover_plugins()?;
        }
        // An earlier attachment in this netns (a start that failed after
        // its ADD, an earlier pod of this name, a kubelet or node restart:
        // host-local keeps its addresses on disk) would make the ADD fail
        // with "duplicate allocation" for ever. DEL it first, by the id its
        // ADD passed; DEL of nothing is no error to a plugin (CNI spec), and
        // its failure here is not the ADD's.
        let earlier = self.attached_id(container_id, netns, &network.name);
        let mut stale = vec![earlier];
        if stale[0] != cni_id {
            stale.push(cni_id.to_string());
        }
        for id in &stale {
            if let Err(e) =
                plugin_manager.execute_network(CniCommand::Del, &network, id, netns, ifname, args)
            {
                debug!(
                    "DEL before ADD for container {} on {}: {}",
                    container_id, network.name, e.msg
                );
            }
        }
        // Before the ADD: a DEL after a crash in it still finds the id.
        self.record_id(netns, container_id, cni_id);
        if let Some(earlier) = self.attachments.lock().unwrap().get_mut(container_id) {
            earlier.retain(|a| a.network != network.name);
        }
        let result = plugin_manager.execute_network(
            CniCommand::Add,
            &network,
            cni_id,
            netns,
            ifname,
            args,
        )?;

        // Store attachment
        let attachment = NetworkAttachment {
            container_id: container_id.to_string(),
            netns: netns.to_string(),
            ifname: ifname.to_string(),
            network: network.name.clone(),
            result: result.clone(),
            cni_id: cni_id.to_string(),
        };

        let mut attachments = self.attachments.lock().unwrap();
        attachments
            .entry(container_id.to_string())
            .or_default()
            .push(attachment);

        info!(
            "Network setup complete for container {}, IP: {:?}",
            container_id,
            result.primary_ip()
        );

        Ok(result)
    }

    /// Teardown network for a container (DEL operation)
    pub fn teardown_network(
        &self,
        container_id: &str,
        netns: &str,
        ifname: &str,
        network_name: Option<&str>,
    ) -> Result<(), CniError> {
        info!(
            "Tearing down network for container {} in netns {}",
            container_id, netns
        );

        // Get network configuration
        let network = self.get_network_config(network_name)?;

        // Execute DEL command, with the id the ADD passed
        let cni_id = self.attached_id(container_id, netns, &network.name);
        let plugin_manager = self.plugin_manager.lock().unwrap();
        plugin_manager.execute_network(CniCommand::Del, &network, &cni_id, netns, ifname, None)?;
        self.forget_id(netns);

        // Remove attachment
        let mut attachments = self.attachments.lock().unwrap();
        if let Some(container_attachments) = attachments.get_mut(container_id) {
            container_attachments.retain(|a| a.network != network.name);
            if container_attachments.is_empty() {
                attachments.remove(container_id);
            }
        }

        info!("Network teardown complete for container {}", container_id);

        Ok(())
    }

    /// Check network configuration for a container (CHECK operation)
    pub fn check_network(
        &self,
        container_id: &str,
        netns: &str,
        ifname: &str,
        network_name: Option<&str>,
    ) -> Result<(), CniError> {
        debug!(
            "Checking network for container {} in netns {}",
            container_id, netns
        );

        // Get network configuration
        let network = self.get_network_config(network_name)?;

        // Skip check if disabled in config
        if network.disable_check == Some(true) {
            debug!("Check disabled for network {}", network.name);
            return Ok(());
        }

        // Execute CHECK command
        let cni_id = self.attached_id(container_id, netns, &network.name);
        let plugin_manager = self.plugin_manager.lock().unwrap();
        plugin_manager.execute_network(
            CniCommand::Check,
            &network,
            &cni_id,
            netns,
            ifname,
            None,
        )?;

        debug!("Network check passed for container {}", container_id);

        Ok(())
    }

    /// Teardown all networks for a container
    pub fn teardown_all_networks(&self, container_id: &str) -> Result<(), CniError> {
        info!("Tearing down all networks for container {}", container_id);

        let attachments = {
            let attachments_lock = self.attachments.lock().unwrap();
            attachments_lock
                .get(container_id)
                .cloned()
                .unwrap_or_default()
        };

        for attachment in attachments {
            if let Err(e) = self.teardown_network(
                container_id,
                &attachment.netns,
                &attachment.ifname,
                Some(&attachment.network),
            ) {
                warn!(
                    "Failed to teardown network {} for container {}: {}",
                    attachment.network, container_id, e
                );
            }
        }

        Ok(())
    }

    /// Get network attachments for a container
    pub fn get_attachments(&self, container_id: &str) -> Vec<NetworkAttachment> {
        let attachments = self.attachments.lock().unwrap();
        attachments.get(container_id).cloned().unwrap_or_default()
    }

    /// Get the primary IP address for a container
    pub fn get_container_ip(&self, container_id: &str) -> Option<String> {
        let attachments = self.attachments.lock().unwrap();
        attachments
            .get(container_id)
            .and_then(|atts| atts.first())
            .and_then(|att| att.result.primary_ip())
            .map(|ip| ip.to_string())
    }

    /// Reload plugin discovery
    pub fn reload_plugins(&self) -> Result<(), CniError> {
        info!("Reloading CNI plugins");
        let mut plugin_manager = self.plugin_manager.lock().unwrap();
        plugin_manager.discover_plugins()
    }

    /// Get network configuration by name or use default
    fn get_network_config(
        &self,
        network_name: Option<&str>,
    ) -> Result<NetworkConfigList, CniError> {
        if let Some(name) = network_name {
            self.config_manager.get_config(name)
        } else if let Some(default) = &self.default_network {
            self.config_manager.get_config(default)
        } else {
            self.config_manager.get_default_config()
        }
    }

    /// List available networks
    pub fn list_networks(&self) -> Result<Vec<String>, CniError> {
        let configs = self.config_manager.load_configs()?;
        Ok(configs.into_iter().map(|c| c.name).collect())
    }

    /// Get statistics about active attachments
    pub fn get_stats(&self) -> NetworkStats {
        let attachments = self.attachments.lock().unwrap();
        NetworkStats {
            total_containers: attachments.len(),
            total_attachments: attachments.values().map(|v| v.len()).sum(),
        }
    }
}

/// Network statistics
#[derive(Debug, Clone)]
pub struct NetworkStats {
    pub total_containers: usize,
    pub total_attachments: usize,
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn cni_container_ids_are_64_hex_and_stable() {
        let a = cni_container_id("web");
        assert_eq!(a.len(), 64);
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(a, cni_container_id("web"));
        assert_ne!(a, cni_container_id("web2"));
    }

    #[cfg(unix)]
    #[test]
    fn add_finds_a_plugin_installed_after_start_and_passes_a_hex_id_and_cni_args() {
        use std::os::unix::fs::PermissionsExt;
        let plugins = TempDir::new().unwrap();
        let configs = TempDir::new().unwrap();
        let netns = TempDir::new().unwrap();
        std::fs::write(
            configs.path().join("10-late.conflist"),
            r#"{"cniVersion":"1.0.0","name":"late-net","plugins":[{"type":"late"}]}"#,
        )
        .unwrap();
        let runtime = CniRuntime::new(
            vec![plugins.path().to_path_buf()],
            configs.path().to_path_buf(),
        )
        .unwrap();

        // The plugin is installed after the runtime scanned its directory
        // (a CNI agent's pod copies it in after the kubelet started).
        let seen = netns.path().join("seen");
        let plugin = plugins.path().join("late");
        std::fs::write(
            &plugin,
            format!(
                "#!/bin/sh\ncat >/dev/null\necho \"$CNI_CONTAINERID $CNI_ARGS\" > {}\necho '{{\"cniVersion\":\"1.0.0\",\"ips\":[]}}'\n",
                seen.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&plugin, std::fs::Permissions::from_mode(0o755)).unwrap();

        runtime
            .setup_network_with_args(
                "web",
                netns.path().to_str().unwrap(),
                "eth0",
                None,
                Some("K8S_POD_NAMESPACE=shop;K8S_POD_NAME=web"),
            )
            .expect("ADD finds the late plugin");
        assert_eq!(
            std::fs::read_to_string(seen).unwrap().trim(),
            format!(
                "{} K8S_POD_NAMESPACE=shop;K8S_POD_NAME=web",
                cni_container_id("web")
            )
        );
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "current_thread")]
    async fn a_slow_plugin_does_not_stop_other_tasks() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TempDir::new().unwrap();
        let (plugins, configs) = (dir.path().join("bin"), dir.path().join("net.d"));
        std::fs::create_dir_all(&plugins).unwrap();
        std::fs::create_dir_all(&configs).unwrap();
        let (started, go) = (dir.path().join("started"), dir.path().join("go"));
        // Ends only after another task has written `go`.
        let script = format!(
            "#!/bin/sh\ncat >/dev/null\ntouch {}\ni=0\nwhile [ ! -e {} ]; do i=$((i+1)); [ $i -gt 100 ] && exit 1; sleep 0.1; done\necho '{{\"cniVersion\":\"1.0.0\",\"ips\":[]}}'\n",
            started.display(),
            go.display()
        );
        let plugin = plugins.join("slow");
        std::fs::write(&plugin, script).unwrap();
        std::fs::set_permissions(&plugin, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::write(
            configs.join("10-slow.conflist"),
            r#"{"cniVersion":"1.0.0","name":"slow-net","plugins":[{"type":"slow"}]}"#,
        )
        .unwrap();
        let runtime = Arc::new(CniRuntime::new(vec![plugins], configs).unwrap());

        let other = tokio::spawn(async move {
            while !started.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            std::fs::write(go, "").unwrap();
        });
        let netns = dir.path().display().to_string();
        runtime
            .run_blocking(move |cni| cni.setup_network("web", &netns, "eth0", None))
            .await
            .expect("the plugin ends because the other task ran");
        other.await.unwrap();
    }

    /// A host-local-like plugin: one address per CNI_CONTAINERID, kept as a
    /// file `allocated-<id>` in `state` until DEL; a second ADD of one id is
    /// refused as host-local refuses it.
    #[cfg(unix)]
    fn ipam_network(plugins: &Path, configs: &Path, state: &Path) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::write(
            configs.join("10-ipam.conflist"),
            r#"{"cniVersion":"1.0.0","name":"ipam-net","plugins":[{"type":"ipam"}]}"#,
        )
        .unwrap();
        let plugin = plugins.join("ipam");
        std::fs::write(
            &plugin,
            format!(
                "#!/bin/sh\ncat >/dev/null\nf={}/allocated-$CNI_CONTAINERID\n\
                 case $CNI_COMMAND in\n\
                 ADD) if [ -e $f ]; then echo '{{\"cniVersion\":\"1.0.0\",\"code\":999,\"msg\":\"duplicate allocation is not allowed\"}}'; exit 1; fi\n\
                 touch $f; echo '{{\"cniVersion\":\"1.0.0\",\"ips\":[{{\"address\":\"10.244.0.2/16\"}}]}}';;\n\
                 DEL) rm -f $f;;\n\
                 esac\n",
                state.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&plugin, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[cfg(unix)]
    fn allocated(state: &Path) -> Vec<String> {
        let mut ids: Vec<String> = std::fs::read_dir(state)
            .unwrap()
            .filter_map(|e| {
                let name = e.unwrap().file_name().to_string_lossy().into_owned();
                name.strip_prefix("allocated-").map(str::to_string)
            })
            .collect();
        ids.sort();
        ids
    }

    /// A retried ADD for the same pod (its start failed after the first
    /// ADD, or the node restarted: host-local keeps addresses on disk) must
    /// not fail with "duplicate allocation": the earlier attachment of that
    /// container id is deleted before the ADD.
    #[cfg(unix)]
    #[test]
    fn a_retried_add_replaces_the_earlier_attachment() {
        let plugins = TempDir::new().unwrap();
        let configs = TempDir::new().unwrap();
        let netns = TempDir::new().unwrap();
        let state = TempDir::new().unwrap();
        ipam_network(plugins.path(), configs.path(), state.path());
        let runtime = CniRuntime::new(
            vec![plugins.path().to_path_buf()],
            configs.path().to_path_buf(),
        )
        .unwrap();
        let ns = netns.path().to_str().unwrap();
        runtime
            .setup_network_with_args("web", ns, "eth0", None, None)
            .expect("first ADD");
        runtime
            .setup_network_with_args("web", ns, "eth0", None, None)
            .expect("a retried ADD replaces the earlier attachment");
        assert_eq!(runtime.get_stats().total_attachments, 1);
        runtime.teardown_network("web", ns, "eth0", None).unwrap();
        assert!(allocated(state.path()).is_empty());
    }

    /// The DEL passes the CNI_CONTAINERID its ADD passed, also from a
    /// kubelet started again (nothing in memory); a later pod of the same
    /// name (a new id) frees the earlier one's address before its ADD.
    #[cfg(unix)]
    #[test]
    fn del_passes_the_id_add_passed_after_a_restart() {
        let plugins = TempDir::new().unwrap();
        let configs = TempDir::new().unwrap();
        let netns = TempDir::new().unwrap();
        let state = TempDir::new().unwrap();
        let ids = TempDir::new().unwrap();
        ipam_network(plugins.path(), configs.path(), state.path());
        let kubelet = || {
            CniRuntime::new(
                vec![plugins.path().to_path_buf()],
                configs.path().to_path_buf(),
            )
            .unwrap()
            .with_state_dir(ids.path().join("cni"))
        };
        let ns = netns.path().join("cni-web");
        std::fs::create_dir(&ns).unwrap();
        let ns = ns.to_str().unwrap();
        let (first, second) = (cni_container_id("uid-1"), cni_container_id("uid-2"));

        kubelet()
            .setup_network_for("web", &first, ns, "eth0", None, None)
            .unwrap();
        assert_eq!(allocated(state.path()), std::slice::from_ref(&first));
        kubelet().teardown_network("web", ns, "eth0", None).unwrap();
        assert!(allocated(state.path()).is_empty());

        kubelet()
            .setup_network_for("web", &first, ns, "eth0", None, None)
            .unwrap();
        // The pod was deleted while the kubelet was down; its successor:
        kubelet()
            .setup_network_for("web", &second, ns, "eth0", None, None)
            .unwrap();
        assert_eq!(allocated(state.path()), [second]);
    }

    /// `web` in two namespaces: the second ADD leaves the first pod's
    /// attachment alone, and each DEL frees its own.
    #[cfg(unix)]
    #[test]
    fn pods_of_one_name_in_two_namespaces_keep_their_own_attachment() {
        let plugins = TempDir::new().unwrap();
        let configs = TempDir::new().unwrap();
        let state = TempDir::new().unwrap();
        let ids = TempDir::new().unwrap();
        ipam_network(plugins.path(), configs.path(), state.path());
        let runtime = CniRuntime::new(
            vec![plugins.path().to_path_buf()],
            configs.path().to_path_buf(),
        )
        .unwrap()
        .with_state_dir(ids.path().to_path_buf());
        let netns = TempDir::new().unwrap();
        let add = |pod: &str, uid: &str| {
            let ns = netns.path().join(crate::runtime::pod_netns_name(pod));
            std::fs::create_dir(&ns).unwrap();
            let ns = ns.to_str().unwrap().to_string();
            let id = cni_container_id(uid);
            runtime
                .setup_network_for(pod, &id, &ns, "eth0", None, None)
                .unwrap();
            (ns, id)
        };
        let (a_ns, a_id) = add("ns-a/web", "uid-a");
        let (_, b_id) = add("ns-b/web", "uid-b");
        add("ns-b/web-2", "uid-c");

        assert_eq!(allocated(state.path()).len(), 3);
        let mut recorded = runtime.recorded_for("web");
        recorded.sort();
        assert_eq!(recorded, ["ns-a/web", "ns-b/web"]);

        runtime
            .teardown_network("ns-a/web", &a_ns, "eth0", None)
            .unwrap();
        let left = allocated(state.path());
        assert!(!left.contains(&a_id) && left.contains(&b_id), "{left:?}");
        assert_eq!(runtime.recorded_for("web"), ["ns-b/web"]);
    }

    #[test]
    fn test_cni_runtime_creation() {
        let temp_plugin_dir = TempDir::new().unwrap();
        let temp_config_dir = TempDir::new().unwrap();

        let runtime = CniRuntime::new(
            vec![temp_plugin_dir.path().to_path_buf()],
            temp_config_dir.path().to_path_buf(),
        );

        assert!(runtime.is_ok());
    }

    #[test]
    fn test_default_network() {
        let temp_plugin_dir = TempDir::new().unwrap();
        let temp_config_dir = TempDir::new().unwrap();

        let runtime = CniRuntime::new(
            vec![temp_plugin_dir.path().to_path_buf()],
            temp_config_dir.path().to_path_buf(),
        )
        .unwrap()
        .with_default_network("test-network".to_string());

        assert_eq!(runtime.default_network, Some("test-network".to_string()));
    }

    #[test]
    fn test_get_stats() {
        let temp_plugin_dir = TempDir::new().unwrap();
        let temp_config_dir = TempDir::new().unwrap();

        let runtime = CniRuntime::new(
            vec![temp_plugin_dir.path().to_path_buf()],
            temp_config_dir.path().to_path_buf(),
        )
        .unwrap();

        let stats = runtime.get_stats();
        assert_eq!(stats.total_containers, 0);
        assert_eq!(stats.total_attachments, 0);
    }

    #[test]
    fn test_setup_network_validation() {
        let temp_plugin_dir = TempDir::new().unwrap();
        let temp_config_dir = TempDir::new().unwrap();

        let runtime = CniRuntime::new(
            vec![temp_plugin_dir.path().to_path_buf()],
            temp_config_dir.path().to_path_buf(),
        )
        .unwrap();

        // Test with empty container ID
        let result = runtime.setup_network("", "/var/run/netns/test", "eth0", None);
        assert!(result.is_err());

        // Test with empty netns
        let result = runtime.setup_network("container1", "", "eth0", None);
        assert!(result.is_err());
    }
}

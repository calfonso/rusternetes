//! The store as one of three or five Raft replicas, each in its own control plane process.

use anyhow::{anyhow, Context, Result};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tracing::{error, info, warn};
use tunnr_etcd::server::{raft, ServeOptions};

const PEER_PORT: u16 = 2380;
const WAIT_FOR_MAJORITY: Duration = Duration::from_secs(120);

#[derive(clap::Args, Debug)]
pub struct StoreReplicaArgs {
    /// Keep the store as a Raft replica in this process: its id in
    /// --store-raft-peers. --serve-etcd serves it, and --etcd-servers has to
    /// name that address (`--storage-backend etcd`).
    #[arg(long, requires_all = ["store_raft_peers", "serve_etcd_cert_file"])]
    store_raft_id: Option<u64>,

    /// All replicas, this one too: `1=10.0.0.1,2=10.0.0.2,3=10.0.0.3`. They
    /// talk on port 2380, or the port given (`1=10.0.0.1:12380`). Their
    /// --serve-etcd-cert-file certificates have one common name.
    #[arg(long, requires = "store_raft_id")]
    store_raft_peers: Option<String>,

    /// Directory of the replica: log, snapshot and state.
    #[arg(long, default_value = "./data/raft")]
    store_raft_dir: PathBuf,

    /// File that says `leader` or `follower`, for a virtual IP that follows
    /// the leader.
    #[arg(long, requires = "store_raft_id")]
    store_raft_leader_file: Option<PathBuf>,

    /// File with the state of the replica (role, term, log) as `key=value` lines.
    #[arg(long, requires = "store_raft_id")]
    store_raft_status_file: Option<PathBuf>,
}

impl StoreReplicaArgs {
    pub fn enabled(&self) -> bool {
        self.store_raft_id.is_some()
    }

    fn config(&self, serve_addr: SocketAddr, options: &ServeOptions) -> Result<raft::RaftConfig> {
        let id = self.store_raft_id.context("--store-raft-id is not given")?;
        let peers: BTreeMap<u64, raft::Peer> = raft::parse_peers(
            self.store_raft_peers.as_deref().unwrap_or_default(),
            PEER_PORT,
            "https",
            serve_addr.port(),
        )
        .map_err(|e| anyhow!("--store-raft-peers: {e}"))?;
        let own = peers
            .get(&id)
            .with_context(|| format!("replica {id} is not in --store-raft-peers"))?;
        let port = own
            .raft_addr
            .rsplit_once(':')
            .and_then(|(_, port)| port.parse().ok())
            .unwrap_or(PEER_PORT);
        let listen = SocketAddr::new(serve_addr.ip(), port);
        let tls = options
            .tls
            .as_ref()
            .context("a store replica needs --serve-etcd-cert-file")?;

        let mut config = raft::RaftConfig::new(id, peers.clone(), listen, &self.store_raft_dir);
        config.leader_file = self.store_raft_leader_file.clone();
        config.status_file = self.store_raft_status_file.clone();
        config.tls = Some(raft::RaftTls {
            cert_pem: tls.cert_pem.clone(),
            key_pem: tls.key_pem.clone(),
            ca_pem: tls.client_ca_pem.clone(),
            peer_certs: Vec::new(),
        });
        Ok(config)
    }

    /// Start the replica, serve it on `serve_addr`, and wait until a majority answers.
    pub async fn start(&self, serve_addr: &str, options: ServeOptions) -> Result<()> {
        let serve_addr: SocketAddr = serve_addr
            .parse()
            .with_context(|| format!("--serve-etcd {serve_addr}"))?;
        let config = self.config(serve_addr, &options)?;
        let (id, replicas) = (config.id, config.peers.len());
        let node = raft::start(config)
            .await
            .map_err(|e| anyhow!("store replica {id}: {e}"))?;
        let listener = tokio::net::TcpListener::bind(serve_addr).await?;
        info!("Store replica {id} of {replicas} on {serve_addr}");
        let served = node.clone();
        tokio::spawn(async move {
            let serve = tunnr_etcd::server::serve_raft(
                served,
                listener,
                options,
                std::future::pending::<()>(),
            );
            if let Err(e) = serve.await {
                error!("Store replica {id}: {e}");
            }
        });

        // Known to be led is not enough: the components' first reads and writes
        // fail until a majority answers.
        let answers = async {
            while let Err(e) = node.read_barrier().await {
                info!("Store replica {id} waits for the others: {}", e.message());
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        };
        match tokio::time::timeout(WAIT_FOR_MAJORITY, answers).await {
            Ok(()) => info!("Store replica {id}: the leader is {:?}", node.leader()),
            Err(_) => warn!("Store replica {id}: no majority yet"),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, KeyPair};
    use rusternetes_storage::{etcd::EtcdStorage, EtcdTlsFiles, Storage};
    use serde_json::{json, Value};

    fn free_port() -> u16 {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn three_replicas_keep_one_store() {
        rusternetes_common::tls::ensure_crypto_provider();
        let dir = tempfile::tempdir().unwrap();
        let ca_key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = params.self_signed(&ca_key).unwrap();
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec!["127.0.0.1".into()]).unwrap();
        params
            .distinguished_name
            .push(DnType::CommonName, "kube-apiserver");
        params
            .distinguished_name
            .push(DnType::OrganizationName, "system:masters");
        let cert = params.signed_by(&key, &ca, &ca_key).unwrap();
        let file = |name: &str, pem: String| {
            let path = dir.path().join(name);
            std::fs::write(&path, pem).unwrap();
            path.display().to_string()
        };
        let files = EtcdTlsFiles {
            ca: file("ca.crt", ca.pem()),
            cert: file("tls.crt", cert.pem()),
            key: file("tls.key", key.serialize_pem()),
        };

        let peers: Vec<String> = (1..=3)
            .map(|id| format!("{id}=127.0.0.1:{}", free_port()))
            .collect();
        let addrs: Vec<String> = (1..=3)
            .map(|_| format!("127.0.0.1:{}", free_port()))
            .collect();
        let starts = addrs.iter().zip(1..).map(|(addr, id)| {
            let args = StoreReplicaArgs {
                store_raft_id: Some(id),
                store_raft_peers: Some(peers.join(",")),
                store_raft_dir: dir.path().join(id.to_string()),
                store_raft_leader_file: Some(dir.path().join(format!("{id}.leader"))),
                store_raft_status_file: None,
            };
            let options = ServeOptions {
                client_url: format!("https://{addr}"),
                tls: Some(tunnr_etcd::server::ServeTls {
                    cert_pem: std::fs::read(&files.cert).unwrap(),
                    key_pem: std::fs::read(&files.key).unwrap(),
                    client_ca_pem: std::fs::read(&files.ca).unwrap(),
                }),
                node_authz: Some(Default::default()),
                ..Default::default()
            };
            async move { args.start(addr, options).await }
        });
        futures::future::try_join_all(starts).await.unwrap();

        let key = "/registry/configmaps/default/a";
        let object =
            json!({"kind": "ConfigMap", "metadata": {"name": "a", "namespace": "default"}});
        for (i, addr) in addrs.iter().enumerate() {
            let replica = EtcdStorage::new_tls(vec![format!("https://{addr}")], &files)
                .await
                .unwrap();
            if i == 0 {
                replica.create::<Value>(key, &object).await.unwrap();
            }
            let read: Value = replica.get(key).await.unwrap();
            assert_eq!(read["metadata"]["name"], "a", "replica {addr}");
        }
        let leaders = || {
            (1..=3)
                .filter(|id| {
                    let said = std::fs::read_to_string(dir.path().join(format!("{id}.leader")));
                    said.is_ok_and(|said| said.trim() == "leader")
                })
                .count()
        };
        // Written once a majority has confirmed the leader.
        for _ in 0..100 {
            if leaders() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(leaders(), 1);
    }

    #[test]
    fn a_replica_has_to_be_one_of_the_peers() {
        let args = StoreReplicaArgs {
            store_raft_id: Some(4),
            store_raft_peers: Some("1=10.0.0.1,2=10.0.0.2,3=10.0.0.3".into()),
            store_raft_dir: "raft".into(),
            store_raft_leader_file: None,
            store_raft_status_file: None,
        };
        let addr = "0.0.0.0:2379".parse().unwrap();
        let error = args.config(addr, &ServeOptions::default()).err().unwrap();
        assert!(error.to_string().contains("replica 4"));
    }
}

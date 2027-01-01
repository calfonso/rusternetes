//! Heartbeats of the control plane components.
//!
//! The API server, scheduler and controller manager are tasks of one process, so the process
//! being there does not show that they run. Each one renews the Lease
//! `kube-system/<component>-<node>` while it runs, as a kubelet does in `kube-node-lease`.

use anyhow::Result;
use rusternetes_common::resources::{Lease, LeaseSpec};
use rusternetes_storage::{build_key, Storage};
use std::future::Future;
use std::time::Duration;
use tracing::warn;

const RENEW_INTERVAL: Duration = Duration::from_secs(10);
const LEASE_SECONDS: i32 = 40;

async fn renew(storage: &impl Storage, name: &str, node: &str) -> Result<()> {
    let key = build_key("leases", Some("kube-system"), name);
    let now = Some(chrono::Utc::now());
    match storage.get::<Lease>(&key).await {
        Ok(mut lease) => {
            if let Some(spec) = lease.spec.as_mut() {
                spec.renew_time = now;
            }
            storage.update(&key, &lease).await?;
        }
        Err(rusternetes_common::Error::NotFound(_)) => {
            let lease = Lease::new(name, "kube-system").with_spec(LeaseSpec {
                holder_identity: Some(node.to_string()),
                lease_duration_seconds: Some(LEASE_SECONDS),
                acquire_time: now,
                renew_time: now,
                lease_transitions: None,
                preferred_holder: None,
                strategy: None,
            });
            storage.create(&key, &lease).await?;
        }
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

/// Run `component`, and renew its Lease until it ends. With `port`, only while
/// that local port takes connections.
pub async fn during<T>(
    storage: &impl Storage,
    component: &str,
    node: &str,
    port: Option<u16>,
    run: impl Future<Output = T>,
) -> T {
    let name = format!("{component}-{node}");
    let beat = async {
        let mut timer = tokio::time::interval(RENEW_INTERVAL);
        loop {
            timer.tick().await;
            if let Some(port) = port {
                if tokio::net::TcpStream::connect(("127.0.0.1", port))
                    .await
                    .is_err()
                {
                    continue;
                }
            }
            if let Err(e) = renew(storage, &name, node).await {
                warn!("Heartbeat of {name} failed: {e:#}");
            }
        }
    };
    tokio::select! {
        result = run => result,
        () = beat => unreachable!("a heartbeat does not end"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusternetes_storage::MemoryStorage;

    async fn renewed(storage: &MemoryStorage, name: &str) -> Option<chrono::DateTime<chrono::Utc>> {
        let key = build_key("leases", Some("kube-system"), name);
        storage.get::<Lease>(&key).await.ok()?.spec?.renew_time
    }

    #[tokio::test]
    async fn a_component_renews_its_lease_until_it_ends() {
        let storage = MemoryStorage::new();
        tokio::time::pause();
        let run = tokio::time::sleep(RENEW_INTERVAL * 2 + RENEW_INTERVAL / 2);
        let first = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            renewed(&storage, "kube-scheduler-n1").await.unwrap()
        };
        let ((), first) = tokio::join!(during(&storage, "kube-scheduler", "n1", None, run), first);
        let last = renewed(&storage, "kube-scheduler-n1").await.unwrap();
        assert!(last > first);

        tokio::time::sleep(RENEW_INTERVAL * 3).await;
        assert_eq!(renewed(&storage, "kube-scheduler-n1").await, Some(last));
    }

    #[tokio::test]
    async fn a_component_whose_port_is_closed_has_no_lease() {
        let storage = MemoryStorage::new();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let run = tokio::time::sleep(Duration::from_millis(200));
        during(&storage, "kube-apiserver", "n1", Some(port), run).await;
        assert!(renewed(&storage, "kube-apiserver-n1").await.is_none());
    }
}

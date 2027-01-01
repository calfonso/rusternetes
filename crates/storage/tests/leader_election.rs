//! Leader election of two processes on one etcd (a tunnr-etcd served here).

use rusternetes_common::leader_election::{LeaderElectionConfig, LeaderElector};
use rusternetes_storage::etcd::EtcdStorage;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{sleep, timeout, Instant};

async fn elector(url: &str, identity: &str) -> (Arc<LeaderElector>, tokio::task::JoinHandle<()>) {
    let storage = EtcdStorage::new(vec![url.to_string()]).await.unwrap();
    let config = LeaderElectionConfig {
        identity: identity.to_string(),
        lock_key: "/test/leader".to_string(),
        lease_duration: 3,
        renew_interval: 1,
        retry_interval: 1,
    };
    let elector = Arc::new(LeaderElector::with_client(storage.client(), config));
    let run = elector.clone();
    let task = tokio::spawn(async move { run.run().await.unwrap() });
    (elector, task)
}

async fn leads(elector: &LeaderElector) -> Instant {
    while !elector.is_leader().await {
        sleep(Duration::from_millis(50)).await;
    }
    Instant::now()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_leader_that_cannot_renew_stops_before_the_next_one_starts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.redb");
    let store = tunnr_etcd::Store::open(path, tunnr_etcd::Options::main()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let options = tunnr_etcd::server::ServeOptions {
        client_url: url.clone(),
        ..Default::default()
    };
    tokio::spawn(tunnr_etcd::server::serve(
        store,
        listener,
        options,
        std::future::pending(),
    ));

    let (one, renewing) = elector(&url, "one").await;
    leads(&one).await;
    let (two, _) = elector(&url, "two").await;

    // Longer than a lease: `one` renews it.
    assert!(timeout(Duration::from_secs(5), one.lost()).await.is_err());
    assert!(!two.is_leader().await);

    renewing.abort();
    let lost = async {
        one.lost().await;
        Instant::now()
    };
    let (lost, leads) = timeout(Duration::from_secs(20), async {
        tokio::join!(lost, leads(&two))
    })
    .await
    .unwrap();
    assert!(lost < leads);
}

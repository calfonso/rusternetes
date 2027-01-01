use crate::{Error, Result};
use etcd_client::{Client, Compare, CompareOp, LeaseGrantOptions, TxnOp};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, RwLock};
use tokio::time::{interval, sleep, Instant};
use tracing::{debug, error, info, warn};

/// Leader election state
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaderState {
    /// This instance is the leader
    Leader,
    /// This instance is a follower
    Follower,
    /// Leadership state is unknown (initial state or connection lost)
    Unknown,
}

/// Configuration for leader election
#[derive(Debug, Clone)]
pub struct LeaderElectionConfig {
    /// Unique identifier for this instance
    pub identity: String,
    /// etcd key used for leader election
    pub lock_key: String,
    /// How long the lease should last (seconds)
    pub lease_duration: u64,
    /// How often to renew the lease (seconds, should be < lease_duration)
    pub renew_interval: u64,
    /// How often to check leadership status (seconds)
    pub retry_interval: u64,
}

impl Default for LeaderElectionConfig {
    fn default() -> Self {
        Self {
            identity: uuid::Uuid::new_v4().to_string(),
            lock_key: "/rusternetes/leader".to_string(),
            lease_duration: 15,
            renew_interval: 5,
            retry_interval: 2,
        }
    }
}

/// LeaderElector manages leader election using etcd
pub struct LeaderElector {
    client: Arc<Mutex<Client>>,
    config: LeaderElectionConfig,
    state: Arc<RwLock<LeaderState>>,
    lease_id: Arc<Mutex<Option<i64>>>,
    shutdown: Arc<RwLock<bool>>,
    /// When the last successful renewal began
    renewed_at: std::sync::Mutex<Option<Instant>>,
}

impl LeaderElector {
    /// Create a new LeaderElector
    pub async fn new(endpoints: Vec<String>, config: LeaderElectionConfig) -> Result<Self> {
        let client = Client::connect(endpoints, None)
            .await
            .map_err(|e| Error::Storage(format!("Failed to connect to etcd: {}", e)))?;

        Ok(Self::with_client(client, config))
    }

    /// Create a new LeaderElector on a client that is already connected
    pub fn with_client(client: Client, config: LeaderElectionConfig) -> Self {
        info!(
            identity = %config.identity,
            lock_key = %config.lock_key,
            "Leader election client initialized"
        );

        Self {
            client: Arc::new(Mutex::new(client)),
            config,
            state: Arc::new(RwLock::new(LeaderState::Unknown)),
            lease_id: Arc::new(Mutex::new(None)),
            shutdown: Arc::new(RwLock::new(false)),
            renewed_at: std::sync::Mutex::new(None),
        }
    }

    /// Get the current leader state
    pub async fn get_state(&self) -> LeaderState {
        self.state.read().await.clone()
    }

    /// Check if this instance is the leader
    pub async fn is_leader(&self) -> bool {
        matches!(self.get_state().await, LeaderState::Leader)
    }

    /// Get the current leader identity
    pub async fn get_leader(&self) -> Result<Option<String>> {
        let mut client = self.client.lock().await;

        let resp = client
            .get(self.config.lock_key.clone(), None)
            .await
            .map_err(|e| Error::Storage(format!("Failed to get leader: {}", e)))?;

        if let Some(kv) = resp.kvs().first() {
            let leader = kv
                .value_str()
                .map_err(|e| Error::Storage(format!("Invalid UTF-8 in leader value: {}", e)))?
                .to_string();
            Ok(Some(leader))
        } else {
            Ok(None)
        }
    }

    /// Run the leader election loop
    pub async fn run(&self) -> Result<()> {
        info!(identity = %self.config.identity, "Starting leader election");

        loop {
            // Check if we should shutdown
            if *self.shutdown.read().await {
                info!("Leader election shutting down");
                self.release_leadership().await?;
                break;
            }

            match self.renew_leadership().await {
                Ok(true) => {
                    // We acquired or maintained leadership
                    self.run_as_leader().await?;
                }
                Ok(false) => {
                    // We are a follower
                    self.run_as_follower().await?;
                }
                Err(e) => {
                    error!(error = %e, "Error in leader election");
                    *self.state.write().await = LeaderState::Unknown;
                    sleep(Duration::from_secs(self.config.retry_interval)).await;
                }
            }
        }

        Ok(())
    }

    /// Wait until this instance, which was the leader, has to stop: another
    /// one is the leader, or the lease was not renewed for two thirds of its
    /// time. In the last third nobody else can have it yet.
    pub async fn lost(&self) {
        let deadline = Duration::from_secs(self.config.lease_duration) * 2 / 3;
        loop {
            let renewed_at = *self.renewed_at.lock().unwrap();
            if self.get_state().await == LeaderState::Follower
                || renewed_at.is_some_and(|at| at.elapsed() > deadline)
            {
                return;
            }
            sleep(Duration::from_millis(200)).await;
        }
    }

    /// Attempt to acquire or keep leadership, for no longer than a renewal may take
    async fn renew_leadership(&self) -> Result<bool> {
        let began = Instant::now();
        let limit = Duration::from_secs(self.config.renew_interval);
        let leader = tokio::time::timeout(limit, self.attempt_leadership())
            .await
            .map_err(|_| Error::Storage("etcd did not answer in time".to_string()))??;
        if leader {
            *self.renewed_at.lock().unwrap() = Some(began);
        }
        Ok(leader)
    }

    /// Attempt to acquire leadership
    async fn attempt_leadership(&self) -> Result<bool> {
        let mut client = self.client.lock().await;
        if *self.shutdown.read().await {
            return Ok(false);
        }

        // Create or renew lease
        let lease_id = self.get_or_create_lease(&mut client).await?;

        // Try to acquire the lock using a transaction
        // Only set the key if it doesn't exist (version == 0) or if we already own it
        let txn = etcd_client::Txn::new()
            .when(vec![
                // Either the key doesn't exist
                Compare::version(self.config.lock_key.clone(), CompareOp::Equal, 0),
            ])
            .and_then(vec![TxnOp::put(
                self.config.lock_key.clone(),
                self.config.identity.clone(),
                Some(etcd_client::PutOptions::new().with_lease(lease_id)),
            )])
            .or_else(vec![TxnOp::get(self.config.lock_key.clone(), None)]);

        let txn_resp = client
            .txn(txn)
            .await
            .map_err(|e| Error::Storage(format!("Failed to execute transaction: {}", e)))?;

        if txn_resp.succeeded() {
            // We acquired leadership!
            let old_state = self.state.read().await.clone();
            *self.state.write().await = LeaderState::Leader;

            if old_state != LeaderState::Leader {
                info!(
                    identity = %self.config.identity,
                    "🎉 Acquired leadership"
                );
            }

            Ok(true)
        } else {
            // Someone else is the leader - check who it is
            let get_resp = client
                .get(self.config.lock_key.clone(), None)
                .await
                .map_err(|e| Error::Storage(format!("Failed to get current leader: {}", e)))?;

            if let Some(kv) = get_resp.kvs().first() {
                let current_leader = kv.value_str().ok().unwrap_or("unknown");

                // Check if the current leader is us (key exists from previous run)
                if current_leader == self.config.identity {
                    // We already own the lock, update it with our lease
                    client
                        .put(
                            self.config.lock_key.clone(),
                            self.config.identity.clone(),
                            Some(etcd_client::PutOptions::new().with_lease(lease_id)),
                        )
                        .await
                        .map_err(|e| Error::Storage(format!("Failed to update lock: {}", e)))?;

                    *self.state.write().await = LeaderState::Leader;
                    debug!("Refreshed leadership");
                    return Ok(true);
                }

                let old_state = self.state.read().await.clone();
                *self.state.write().await = LeaderState::Follower;

                if old_state == LeaderState::Leader {
                    warn!(
                        identity = %self.config.identity,
                        leader = %current_leader,
                        "Lost leadership"
                    );
                } else if old_state == LeaderState::Unknown {
                    debug!(
                        identity = %self.config.identity,
                        leader = %current_leader,
                        "Running as follower"
                    );
                }
            }

            Ok(false)
        }
    }

    /// Get or create a lease
    async fn get_or_create_lease(&self, client: &mut Client) -> Result<i64> {
        let mut lease_id_guard = self.lease_id.lock().await;

        // Check if we have an existing lease
        if let Some(lease_id) = *lease_id_guard {
            // Try to keep it alive
            match client.lease_keep_alive(lease_id).await {
                Ok(_) => {
                    debug!(lease_id = lease_id, "Renewed lease");
                    return Ok(lease_id);
                }
                Err(e) => {
                    warn!(
                        lease_id = lease_id,
                        error = %e,
                        "Failed to renew lease, creating new one"
                    );
                }
            }
        }

        // Create a new lease
        let lease = client
            .lease_grant(
                self.config.lease_duration as i64,
                Some(LeaseGrantOptions::new()),
            )
            .await
            .map_err(|e| Error::Storage(format!("Failed to create lease: {}", e)))?;

        let new_lease_id = lease.id();
        *lease_id_guard = Some(new_lease_id);
        debug!(lease_id = new_lease_id, "Created new lease");

        Ok(new_lease_id)
    }

    /// Run the leader loop - renew lease periodically
    async fn run_as_leader(&self) -> Result<()> {
        let mut renew_timer = interval(Duration::from_secs(self.config.renew_interval));
        renew_timer.tick().await; // First tick completes immediately

        loop {
            renew_timer.tick().await;

            // Check if we should shutdown
            if *self.shutdown.read().await {
                return Ok(());
            }

            // Verify we're still the leader and renew lease
            match self.renew_leadership().await {
                Ok(true) => {
                    // Still the leader, continue
                    continue;
                }
                Ok(false) => {
                    // Lost leadership
                    warn!("Lost leadership, returning to election loop");
                    return Ok(());
                }
                Err(e) => {
                    error!(error = %e, "Error maintaining leadership");
                    *self.state.write().await = LeaderState::Unknown;
                    return Ok(());
                }
            }
        }
    }

    /// Run the follower loop - check for leader changes
    async fn run_as_follower(&self) -> Result<()> {
        sleep(Duration::from_secs(self.config.retry_interval)).await;
        Ok(())
    }

    /// Release leadership (called on shutdown)
    async fn release_leadership(&self) -> Result<()> {
        let mut client = self.client.lock().await;
        if !self.is_leader().await {
            return Ok(());
        }

        info!(identity = %self.config.identity, "Releasing leadership");

        // The lock is bound to the lease and goes with it: one write, because
        // the other control plane nodes may stop too.
        if let Some(lease_id) = self.lease_id.lock().await.take() {
            client
                .lease_revoke(lease_id)
                .await
                .map_err(|e| Error::Storage(format!("Failed to release leadership: {}", e)))?;
            info!("Successfully released leadership");
        }

        *self.state.write().await = LeaderState::Unknown;

        Ok(())
    }

    /// Initiate shutdown
    pub async fn shutdown(&self) {
        *self.shutdown.write().await = true;
    }

    /// Leave the election now. A leader gives up the lock, so the next one
    /// does not wait until the lease is over.
    pub async fn leave(&self) -> Result<()> {
        self.shutdown().await;
        self.release_leadership().await
    }

    /// Wait until nobody holds the lock
    pub async fn released(&self) -> Result<()> {
        while self.get_leader().await?.is_some() {
            sleep(Duration::from_millis(50)).await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore] // Requires running etcd
    async fn test_leader_election() {
        // Start etcd: docker run -d -p 2379:2379 quay.io/coreos/etcd:v3.5.17 \
        //   /usr/local/bin/etcd --listen-client-urls http://0.0.0.0:2379 \
        //   --advertise-client-urls http://localhost:2379

        let endpoints = vec!["http://localhost:2379".to_string()];

        let config1 = LeaderElectionConfig {
            identity: "instance-1".to_string(),
            lock_key: "/test/leader".to_string(),
            lease_duration: 5,
            renew_interval: 2,
            retry_interval: 1,
        };

        let config2 = LeaderElectionConfig {
            identity: "instance-2".to_string(),
            lock_key: "/test/leader".to_string(),
            lease_duration: 5,
            renew_interval: 2,
            retry_interval: 1,
        };

        let elector1 = Arc::new(
            LeaderElector::new(endpoints.clone(), config1)
                .await
                .unwrap(),
        );
        let elector2 = Arc::new(
            LeaderElector::new(endpoints.clone(), config2)
                .await
                .unwrap(),
        );

        // Start both electors
        let elector1_clone = elector1.clone();
        let handle1 = tokio::spawn(async move { elector1_clone.run().await });

        let elector2_clone = elector2.clone();
        let handle2 = tokio::spawn(async move { elector2_clone.run().await });

        // Wait for leader election
        sleep(Duration::from_secs(3)).await;

        // Exactly one should be leader
        let is_leader_1 = elector1.is_leader().await;
        let is_leader_2 = elector2.is_leader().await;
        assert!(is_leader_1 ^ is_leader_2, "Exactly one should be leader");

        // Shutdown
        elector1.shutdown().await;
        elector2.shutdown().await;

        let _ = tokio::join!(handle1, handle2);
    }
}

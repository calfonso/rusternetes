//! Watch Cache / Multiplexer
//!
//! Maintains a single etcd watch per resource prefix and fans out events
//! to all subscribed client watches. This avoids creating N etcd watches
//! for N clients, which overwhelms etcd and exhausts HTTP/2 stream limits.

use axum::{
    http::{header, HeaderValue},
    response::{IntoResponse, Response},
};
use rusternetes_storage::StorageBackend;
use rusternetes_storage::{Storage, WatchEvent, WatchStream};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tokio::sync::{broadcast, watch, RwLock};
use tracing::{debug, error, info};

/// Maximum number of events to retain in the history ring buffer per prefix
/// K8s default watch cache capacity is 1000 events.
/// 5000 × 26 prefixes × ~3KB = ~390MB of memory.
const HISTORY_CAPACITY: usize = 500;

/// A cached watch event with metadata
#[derive(Debug, Clone)]
pub struct CachedWatchEvent {
    pub event: WatchEventData,
    pub revision: i64,
}

/// The event data (simplified from WatchEvent).
/// Uses Arc<String> for value JSON to avoid cloning large JSON strings
/// across multiple broadcast subscribers and the history buffer.
#[derive(Debug, Clone)]
pub enum WatchEventData {
    Added(String, Arc<String>),    // key, value JSON
    Modified(String, Arc<String>), // key, value JSON
    Deleted(String, Arc<String>),  // key, previous value JSON
}

#[derive(Clone)]
struct PrefixWatch {
    events: broadcast::Sender<CachedWatchEvent>,
    started: watch::Receiver<bool>,
}

/// WatchCache manages shared watch streams for resource prefixes.
/// Instead of one etcd watch per client, we have one per prefix.
pub struct WatchCache {
    watchers: Arc<RwLock<HashMap<String, PrefixWatch>>>,
    storage: Arc<StorageBackend>,
    /// Ring buffer of recent events per prefix for history replay
    history: Arc<RwLock<HashMap<String, VecDeque<CachedWatchEvent>>>>,
}

impl WatchCache {
    pub fn new(storage: Arc<StorageBackend>) -> Self {
        Self {
            watchers: Arc::new(RwLock::new(HashMap::new())),
            storage,
            history: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// The request can use a direct storage read or storage-backed watch, but
    /// neither can yet satisfy a resourceVersion ahead of storage itself.
    pub(crate) async fn retry_after_for_future_revision(
        &self,
        requested: Option<&str>,
    ) -> rusternetes_common::Result<Option<Response>> {
        let Some(requested) = requested.filter(|rv| !rv.is_empty()) else {
            return Ok(None);
        };

        let revision = requested
            .parse::<i64>()
            .ok()
            .filter(|rv| *rv >= 0)
            .ok_or_else(|| {
                rusternetes_common::Error::BadRequest(format!(
                    "invalid resourceVersion: {requested}"
                ))
            })?;

        if revision == 0 || self.storage.current_revision().await? >= revision {
            return Ok(None);
        }

        Ok(Some(Self::retry_response(revision)))
    }

    pub(crate) fn retry_response(revision: i64) -> Response {
        let mut response = rusternetes_common::Error::TooManyRequests(format!(
            "resourceVersion {revision} is not available yet",
        ))
        .into_response();
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        response
    }

    /// Subscribe to watch events for a resource prefix.
    /// Returns a broadcast receiver that will receive all events for this prefix.
    /// If no etcd watch exists for this prefix, one is started.
    pub async fn subscribe(&self, prefix: &str) -> broadcast::Receiver<CachedWatchEvent> {
        let existing = self.watchers.read().await.get(prefix).cloned();

        let (rx, mut started) = if let Some(watcher) = existing {
            (watcher.events.subscribe(), watcher.started)
        } else {
            let mut watchers = self.watchers.write().await;
            if let Some(watcher) = watchers.get(prefix) {
                (watcher.events.subscribe(), watcher.started.clone())
            } else {
                let (events, rx) = broadcast::channel(1000);
                let (mark_started, started) = watch::channel(false);
                watchers.insert(
                    prefix.to_owned(),
                    PrefixWatch {
                        events: events.clone(),
                        started: started.clone(),
                    },
                );
                self.spawn_watch(prefix, events, mark_started);
                (rx, started)
            }
        };

        // Register the client before the underlying watch can deliver events,
        // but don't return the first client response until storage has subscribed.
        let _ =
            tokio::time::timeout(std::time::Duration::from_secs(5), started.wait_for(|v| *v)).await;
        rx
    }

    fn spawn_watch(
        &self,
        prefix: &str,
        events: broadcast::Sender<CachedWatchEvent>,
        started: watch::Sender<bool>,
    ) {
        let storage = self.storage.clone();
        let prefix_owned = prefix.to_string();
        let history_ref = self.history.clone();
        let watchers_ref = self.watchers.clone();
        // Namespaced prefixes look like `/registry/<kind>/<namespace>/` (>= 4 slashes).
        // Ephemeral test namespaces are deleted after each test; reaping idle
        // namespaced watches prevents unbounded etcd gRPC stream + history growth.
        let is_namespaced_prefix = prefix_owned.matches('/').count() >= 4;

        tokio::spawn(async move {
            info!(
                "WatchCache: starting shared watch for prefix {}",
                prefix_owned
            );
            loop {
                match storage.watch(&prefix_owned).await {
                    Ok(mut stream) => {
                        started.send_replace(true);
                        use futures::StreamExt;
                        let mut idle_check =
                            tokio::time::interval(std::time::Duration::from_secs(30));
                        idle_check.tick().await;
                        loop {
                            let event_result = tokio::select! {
                                next_ev = stream.next() => match next_ev {
                                    Some(ev) => ev,
                                    None => break,
                                },
                                _ = idle_check.tick(), if is_namespaced_prefix => {
                                    if events.receiver_count() == 0 {
                                        let mut watchers = watchers_ref.write().await;
                                        if events.receiver_count() == 0 {
                                            watchers.remove(&prefix_owned);
                                            history_ref.write().await.remove(&prefix_owned);
                                            debug!(
                                                "WatchCache: reaped idle namespaced watch for {}",
                                                prefix_owned
                                            );
                                            return;
                                        }
                                    }
                                    continue;
                                }
                            };
                            // Extract the resourceVersion from the event value's metadata.
                            // Uses string search instead of full JSON parse since the format
                            // is controlled by our inject_resource_version() and is always
                            // "resourceVersion":"<digits>".
                            fn extract_rv(value: &str) -> i64 {
                                const NEEDLE: &str = "\"resourceVersion\":\"";
                                if let Some(start) = value.find(NEEDLE) {
                                    let num_start = start + NEEDLE.len();
                                    if let Some(end) = value[num_start..].find('"') {
                                        return value[num_start..num_start + end]
                                            .parse::<i64>()
                                            .unwrap_or(0);
                                    }
                                }
                                0
                            }

                            let cached = match event_result {
                                Ok(WatchEvent::Added(key, value)) => {
                                    let rev = extract_rv(&value);
                                    CachedWatchEvent {
                                        event: WatchEventData::Added(key, Arc::new(value)),
                                        revision: rev,
                                    }
                                }
                                Ok(WatchEvent::Modified(key, value)) => {
                                    let rev = extract_rv(&value);
                                    CachedWatchEvent {
                                        event: WatchEventData::Modified(key, Arc::new(value)),
                                        revision: rev,
                                    }
                                }
                                Ok(WatchEvent::Deleted(key, prev_value)) => {
                                    let rev = extract_rv(&prev_value);
                                    CachedWatchEvent {
                                        event: WatchEventData::Deleted(key, Arc::new(prev_value)),
                                        revision: rev,
                                    }
                                }
                                Err(_) => break,
                            };

                            // Append to history ring buffer
                            {
                                let mut hist: tokio::sync::RwLockWriteGuard<
                                    '_,
                                    HashMap<String, VecDeque<CachedWatchEvent>>,
                                > = history_ref.write().await;
                                let buf = hist.entry(prefix_owned.clone()).or_default();
                                buf.push_back(cached.clone());
                                while buf.len() > HISTORY_CAPACITY {
                                    buf.pop_front();
                                }
                            }

                            // Broadcast to live subscribers (Err is OK if no receivers)
                            let _ = events.send(cached);
                        }
                        // A new stream cannot replay changes missed between streams.
                        history_ref.write().await.remove(&prefix_owned);
                        // Stream ended, reconnect after brief pause
                        // Don't check subscriber count here — new subscribers may arrive
                        debug!(
                            "WatchCache: stream ended for {}, reconnecting",
                            prefix_owned
                        );
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                    Err(e) => {
                        error!(
                            "WatchCache: failed to create watch for {}: {}",
                            prefix_owned, e
                        );
                        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    }
                }
            }
        });
    }

    /// Subscribe to watch events and replay any historical events since the
    /// given resourceVersion. Returns (historical_events, live_receiver).
    /// The caller should send historical events first, then consume the receiver.
    pub(crate) async fn subscribe_from(
        &self,
        prefix: &str,
        since_revision: i64,
    ) -> Option<(Vec<CachedWatchEvent>, broadcast::Receiver<CachedWatchEvent>)> {
        // Subscribe first to avoid missing events between history query and subscribe
        let rx = self.subscribe(prefix).await;

        // Then get historical events
        let history = self.history.read().await;
        let buffer = history.get(prefix)?;

        // Never use an empty or lagging cache, or a buffer that no longer
        // covers the starting revision. Storage replay is preferred.
        if !(buffer.front()?.revision..=buffer.back()?.revision).contains(&since_revision) {
            return None;
        }

        let events = buffer
            .iter()
            .filter(|e| e.revision > since_revision)
            .cloned()
            .collect();
        Some((events, rx))
    }
}

/// Convert a broadcast receiver into a WatchStream compatible with existing handlers.
pub fn broadcast_to_stream(mut rx: broadcast::Receiver<CachedWatchEvent>) -> WatchStream {
    let stream = async_stream::stream! {
        loop {
            match rx.recv().await {
                Ok(cached) => {
                    let event = match cached.event {
                        WatchEventData::Added(key, value) => WatchEvent::Added(key, (*value).clone()),
                        WatchEventData::Modified(key, value) => WatchEvent::Modified(key, (*value).clone()),
                        WatchEventData::Deleted(key, prev) => WatchEvent::Deleted(key, (*prev).clone()),
                    };
                    yield Ok(event);
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    debug!("Watch stream lagged by {} events, continuing", n);
                    continue;
                }
                Err(broadcast::error::RecvError::Closed) => {
                    break;
                }
            }
        }
    };
    Box::pin(stream)
}

/// Convert historical events + a broadcast receiver into a WatchStream.
/// Historical events are replayed first (in order), then live events follow.
pub fn broadcast_to_stream_with_history(
    history: Vec<CachedWatchEvent>,
    mut rx: broadcast::Receiver<CachedWatchEvent>,
) -> WatchStream {
    // Track the highest revision we replayed so we can deduplicate
    let max_history_rev = history.iter().map(|e| e.revision).max().unwrap_or(0);

    let stream = async_stream::stream! {
        // Replay historical events first
        for cached in history {
            let event = match cached.event {
                WatchEventData::Added(key, value) => WatchEvent::Added(key, (*value).clone()),
                WatchEventData::Modified(key, value) => WatchEvent::Modified(key, (*value).clone()),
                WatchEventData::Deleted(key, prev) => WatchEvent::Deleted(key, (*prev).clone()),
            };
            yield Ok(event);
        }

        // Then stream live events, skipping any that overlap with history
        loop {
            match rx.recv().await {
                Ok(cached) => {
                    // Skip events we already replayed from history
                    if cached.revision <= max_history_rev {
                        continue;
                    }
                    let event = match cached.event {
                        WatchEventData::Added(key, value) => WatchEvent::Added(key, (*value).clone()),
                        WatchEventData::Modified(key, value) => WatchEvent::Modified(key, (*value).clone()),
                        WatchEventData::Deleted(key, prev) => WatchEvent::Deleted(key, (*prev).clone()),
                    };
                    yield Ok(event);
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    debug!("Watch stream lagged by {} events, continuing", n);
                    continue;
                }
                Err(broadcast::error::RecvError::Closed) => {
                    break;
                }
            }
        }
    };
    Box::pin(stream)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;

    #[tokio::test]
    async fn cache_replay_requires_coverage_for_the_requested_revision() {
        let cache = WatchCache::new(Arc::new(StorageBackend::new_memory()));
        let prefix = "/registry/namespaces/";
        let (tx, _rx) = broadcast::channel(4);
        let (_, started) = watch::channel(true);
        cache.watchers.write().await.insert(
            prefix.into(),
            PrefixWatch {
                events: tx,
                started,
            },
        );
        assert!(cache.subscribe_from(prefix, 5).await.is_none());

        let event = |revision| CachedWatchEvent {
            event: WatchEventData::Added("ns".into(), Arc::new("{}".into())),
            revision,
        };
        cache
            .history
            .write()
            .await
            .insert(prefix.into(), VecDeque::from([event(4), event(6)]));

        assert!(cache.subscribe_from(prefix, 3).await.is_none());
        assert!(cache.subscribe_from(prefix, 7).await.is_none());

        let (events, _) = cache.subscribe_from(prefix, 5).await.unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].revision, 6);
    }

    #[tokio::test]
    async fn future_resource_version_returns_429_with_retry_after() {
        let storage = Arc::new(StorageBackend::new_memory());
        let cache = WatchCache::new(storage.clone());
        let current = storage.current_revision().await.unwrap();
        let future = (current + 1000).to_string();

        assert!(cache
            .retry_after_for_future_revision(None)
            .await
            .unwrap()
            .is_none());
        assert!(cache
            .retry_after_for_future_revision(Some(""))
            .await
            .unwrap()
            .is_none());
        assert!(cache
            .retry_after_for_future_revision(Some("0"))
            .await
            .unwrap()
            .is_none());
        assert!(cache
            .retry_after_for_future_revision(Some(&current.to_string()))
            .await
            .unwrap()
            .is_none());

        let response = cache
            .retry_after_for_future_revision(Some(&future))
            .await
            .unwrap()
            .expect("expected 429 response for future resourceVersion");
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            response
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("1")
        );

        assert!(matches!(
            cache
                .retry_after_for_future_revision(Some("not-a-rv"))
                .await,
            Err(rusternetes_common::Error::BadRequest(_))
        ));
        assert!(matches!(
            cache.retry_after_for_future_revision(Some("-1")).await,
            Err(rusternetes_common::Error::BadRequest(_))
        ));
    }
}

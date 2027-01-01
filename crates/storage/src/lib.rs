use async_trait::async_trait;
use rusternetes_common::authz::AuthzStorage;
use rusternetes_common::{Error, Result};
use serde::{de::DeserializeOwned, Serialize};
use std::borrow::Cow;
use std::{future::Future, sync::Arc, time::Duration};

pub use rusternetes_common::encryption::EncryptionTransformer;

pub mod concurrency;
pub mod etcd;
pub mod memory;
#[cfg(feature = "redb")]
pub mod redb;
#[cfg(any(feature = "sqlite", feature = "redis"))]
pub mod rhino;
pub mod workqueue;

// Re-export MemoryStorage for convenient testing
pub use memory::MemoryStorage;

// Re-export work queue types
pub use workqueue::{extract_key, WorkQueue, WorkQueueConfig, RECONCILE_ALL_SENTINEL};

// Re-export RhinoStorage when sqlite or redis features are enabled
#[cfg(feature = "sqlite")]
pub type RhinoStorage = rhino::RhinoStorage<::rhino::SqliteBackend>;
#[cfg(feature = "redis")]
pub type RhinoRedisStorage = rhino::RhinoStorage<::rhino::RedisBackend>;
#[cfg(feature = "redb")]
pub use redb::RedbStorage;

/// Storage trait for persisting Kubernetes resources
#[async_trait]
pub trait Storage: Send + Sync {
    /// Create a new resource
    async fn create<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync;

    /// Get a resource by key
    async fn get<T>(&self, key: &str) -> Result<T>
    where
        T: DeserializeOwned + Send + Sync;

    /// Update an existing resource
    async fn update<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync;

    /// Update a resource with raw JSON value (for GC operations)
    async fn update_raw(&self, key: &str, value: &serde_json::Value) -> Result<()>;

    /// Delete a resource
    async fn delete(&self, key: &str) -> Result<()>;

    /// List resources with a given prefix
    async fn list<T>(&self, prefix: &str) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync;

    /// Watch for changes to resources with a given prefix
    async fn watch(&self, prefix: &str) -> Result<WatchStream>;

    /// Watch for changes starting from a specific revision
    async fn watch_from_revision(&self, prefix: &str, revision: i64) -> Result<WatchStream>;

    /// Get the current storage revision (etcd mod_revision)
    async fn current_revision(&self) -> Result<i64>;

    /// Check if a revision has been compacted (no longer available)
    async fn is_revision_compacted(&self, revision: i64) -> Result<bool>;
}

/// Event types for watch operations
#[derive(Debug, Clone)]
pub enum WatchEvent {
    Added(String, String),    // key, value
    Modified(String, String), // key, value
    Deleted(String, String),  // key, previous value (for Kubernetes compliance)
}

/// Stream of watch events
pub type WatchStream = futures::stream::BoxStream<'static, Result<WatchEvent>>;

/// Blanket implementation so `Arc<S>` can be used wherever `S: Storage` is required.
#[async_trait]
impl<S: Storage> Storage for std::sync::Arc<S> {
    async fn create<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        (**self).create(key, value).await
    }

    async fn get<T>(&self, key: &str) -> Result<T>
    where
        T: DeserializeOwned + Send + Sync,
    {
        (**self).get(key).await
    }

    async fn update<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        (**self).update(key, value).await
    }

    async fn update_raw(&self, key: &str, value: &serde_json::Value) -> Result<()> {
        (**self).update_raw(key, value).await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        (**self).delete(key).await
    }

    async fn list<T>(&self, prefix: &str) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        (**self).list(prefix).await
    }

    async fn watch(&self, prefix: &str) -> Result<WatchStream> {
        (**self).watch(prefix).await
    }

    async fn watch_from_revision(&self, prefix: &str, revision: i64) -> Result<WatchStream> {
        (**self).watch_from_revision(prefix, revision).await
    }

    async fn current_revision(&self) -> Result<i64> {
        (**self).current_revision().await
    }

    async fn is_revision_compacted(&self, revision: i64) -> Result<bool> {
        (**self).is_revision_compacted(revision).await
    }
}

/// Configuration for selecting a storage backend.
pub enum StorageConfig {
    /// Use an external etcd cluster.
    Etcd {
        /// Etcd endpoint URLs (e.g. `["http://localhost:2379"]`).
        endpoints: Vec<String>,
    },
    /// Use an embedded SQLite database via rhino (requires `sqlite` feature).
    #[cfg(feature = "sqlite")]
    Sqlite {
        /// Path to the SQLite database file.
        path: String,
    },
    /// Use Redis via rhino (requires `redis` feature).
    #[cfg(feature = "redis")]
    Redis {
        /// Redis connection URL (e.g. `"redis://localhost:6379"`).
        url: String,
    },
    /// Use the embedded redb store (requires `redb` feature): one file, no
    /// external process, no rhino.
    #[cfg(feature = "redb")]
    Redb {
        /// Path to the redb database file.
        path: String,
    },
}

/// Unified storage backend that dispatches to etcd, SQLite, Redis, or in-memory at runtime.
///
/// This allows all components to remain generic over `S: Storage` while the
/// concrete backend is chosen once at startup via `StorageConfig`.
#[allow(clippy::large_enum_variant)]
pub enum StorageBackend {
    Etcd(etcd::EtcdStorage),
    #[cfg(feature = "sqlite")]
    Sqlite(RhinoStorage),
    #[cfg(feature = "redis")]
    Redis(RhinoRedisStorage),
    #[cfg(feature = "redb")]
    Redb(RedbStorage),
    /// In-memory backend backed by `MemoryStorage`. Intended for unit/integration
    /// tests that need a full `ApiServerState` without an external store.
    Memory(Arc<MemoryStorage>),
}

impl StorageBackend {
    /// Create a new storage backend from the given configuration.
    pub async fn new(config: StorageConfig) -> Result<Self> {
        match config {
            StorageConfig::Etcd { endpoints } => {
                let storage =
                    connect_with_retry("etcd", || etcd::EtcdStorage::new(endpoints.clone()))
                        .await?;
                Ok(StorageBackend::Etcd(storage))
            }
            #[cfg(feature = "sqlite")]
            StorageConfig::Sqlite { path } => {
                let storage = RhinoStorage::new(&path).await?;
                Ok(StorageBackend::Sqlite(storage))
            }
            #[cfg(feature = "redis")]
            StorageConfig::Redis { url } => {
                let storage =
                    connect_with_retry("Redis", || RhinoRedisStorage::new_redis(&url)).await?;
                Ok(StorageBackend::Redis(storage))
            }
            #[cfg(feature = "redb")]
            StorageConfig::Redb { path } => {
                let storage = RedbStorage::new(&path).await?;
                Ok(StorageBackend::Redb(storage))
            }
        }
    }

    /// Construct an in-memory backend suitable for unit/integration tests.
    /// Wraps `MemoryStorage` in an `Arc` so the same handle can be cloned by
    /// the caller (e.g. for `inject_conflicts(...)`) while the enum owns one
    /// copy.
    pub fn new_memory() -> Self {
        StorageBackend::Memory(Arc::new(MemoryStorage::new()))
    }

    /// Encrypt values at rest (`--encryption-provider-config`): written
    /// encrypted by the transformer's resources, read back through it. Only
    /// the etcd and redb backends store encrypted values; the others refuse
    /// rather than keep the values in plaintext.
    pub fn with_encryption(self, t: Arc<EncryptionTransformer>) -> Result<Self> {
        match self {
            StorageBackend::Etcd(mut s) => {
                s.set_encryption(t);
                Ok(StorageBackend::Etcd(s))
            }
            #[cfg(feature = "redb")]
            StorageBackend::Redb(mut s) => {
                s.set_encryption(t);
                Ok(StorageBackend::Redb(s))
            }
            _ => Err(rusternetes_common::Error::Storage(
                "--encryption-provider-config needs the etcd or redb storage backend".into(),
            )),
        }
    }
}

async fn connect_with_retry<T, F>(backend: &str, mut connect: impl FnMut() -> F) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    const ATTEMPTS: usize = 6;
    for attempt in 1..=ATTEMPTS {
        let result = tokio::time::timeout(Duration::from_secs(2), connect())
            .await
            .unwrap_or_else(|_| Err(Error::Storage(format!("{backend} connection timed out"))));

        match result {
            Err(error) if attempt < ATTEMPTS => {
                tracing::warn!("{backend} not ready (attempt {attempt}/{ATTEMPTS}): {error}");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            result => return result,
        }
    }
    unreachable!()
}

#[async_trait]
impl Storage for StorageBackend {
    async fn create<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        match self {
            StorageBackend::Etcd(s) => Storage::create(s, key, value).await,
            #[cfg(feature = "sqlite")]
            StorageBackend::Sqlite(s) => Storage::create(s, key, value).await,
            #[cfg(feature = "redis")]
            StorageBackend::Redis(s) => Storage::create(s, key, value).await,
            #[cfg(feature = "redb")]
            StorageBackend::Redb(s) => Storage::create(s, key, value).await,
            StorageBackend::Memory(s) => Storage::create(s.as_ref(), key, value).await,
        }
    }

    async fn get<T>(&self, key: &str) -> Result<T>
    where
        T: DeserializeOwned + Send + Sync,
    {
        match self {
            StorageBackend::Etcd(s) => Storage::get(s, key).await,
            #[cfg(feature = "sqlite")]
            StorageBackend::Sqlite(s) => Storage::get(s, key).await,
            #[cfg(feature = "redis")]
            StorageBackend::Redis(s) => Storage::get(s, key).await,
            #[cfg(feature = "redb")]
            StorageBackend::Redb(s) => Storage::get(s, key).await,
            StorageBackend::Memory(s) => Storage::get(s.as_ref(), key).await,
        }
    }

    async fn update<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        match self {
            StorageBackend::Etcd(s) => Storage::update(s, key, value).await,
            #[cfg(feature = "sqlite")]
            StorageBackend::Sqlite(s) => Storage::update(s, key, value).await,
            #[cfg(feature = "redis")]
            StorageBackend::Redis(s) => Storage::update(s, key, value).await,
            #[cfg(feature = "redb")]
            StorageBackend::Redb(s) => Storage::update(s, key, value).await,
            StorageBackend::Memory(s) => Storage::update(s.as_ref(), key, value).await,
        }
    }

    async fn update_raw(&self, key: &str, value: &serde_json::Value) -> Result<()> {
        match self {
            StorageBackend::Etcd(s) => Storage::update_raw(s, key, value).await,
            #[cfg(feature = "sqlite")]
            StorageBackend::Sqlite(s) => Storage::update_raw(s, key, value).await,
            #[cfg(feature = "redis")]
            StorageBackend::Redis(s) => Storage::update_raw(s, key, value).await,
            #[cfg(feature = "redb")]
            StorageBackend::Redb(s) => Storage::update_raw(s, key, value).await,
            StorageBackend::Memory(s) => Storage::update_raw(s.as_ref(), key, value).await,
        }
    }

    async fn delete(&self, key: &str) -> Result<()> {
        match self {
            StorageBackend::Etcd(s) => Storage::delete(s, key).await,
            #[cfg(feature = "sqlite")]
            StorageBackend::Sqlite(s) => Storage::delete(s, key).await,
            #[cfg(feature = "redis")]
            StorageBackend::Redis(s) => Storage::delete(s, key).await,
            #[cfg(feature = "redb")]
            StorageBackend::Redb(s) => Storage::delete(s, key).await,
            StorageBackend::Memory(s) => Storage::delete(s.as_ref(), key).await,
        }
    }

    async fn list<T>(&self, prefix: &str) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        match self {
            StorageBackend::Etcd(s) => Storage::list(s, prefix).await,
            #[cfg(feature = "sqlite")]
            StorageBackend::Sqlite(s) => Storage::list(s, prefix).await,
            #[cfg(feature = "redis")]
            StorageBackend::Redis(s) => Storage::list(s, prefix).await,
            #[cfg(feature = "redb")]
            StorageBackend::Redb(s) => Storage::list(s, prefix).await,
            StorageBackend::Memory(s) => Storage::list(s.as_ref(), prefix).await,
        }
    }

    async fn watch(&self, prefix: &str) -> Result<WatchStream> {
        match self {
            StorageBackend::Etcd(s) => Storage::watch(s, prefix).await,
            #[cfg(feature = "sqlite")]
            StorageBackend::Sqlite(s) => Storage::watch(s, prefix).await,
            #[cfg(feature = "redis")]
            StorageBackend::Redis(s) => Storage::watch(s, prefix).await,
            #[cfg(feature = "redb")]
            StorageBackend::Redb(s) => Storage::watch(s, prefix).await,
            StorageBackend::Memory(s) => Storage::watch(s.as_ref(), prefix).await,
        }
    }

    async fn watch_from_revision(&self, prefix: &str, revision: i64) -> Result<WatchStream> {
        match self {
            StorageBackend::Etcd(s) => Storage::watch_from_revision(s, prefix, revision).await,
            #[cfg(feature = "sqlite")]
            StorageBackend::Sqlite(s) => Storage::watch_from_revision(s, prefix, revision).await,
            #[cfg(feature = "redis")]
            StorageBackend::Redis(s) => Storage::watch_from_revision(s, prefix, revision).await,
            #[cfg(feature = "redb")]
            StorageBackend::Redb(s) => Storage::watch_from_revision(s, prefix, revision).await,
            StorageBackend::Memory(s) => {
                Storage::watch_from_revision(s.as_ref(), prefix, revision).await
            }
        }
    }

    async fn current_revision(&self) -> Result<i64> {
        match self {
            StorageBackend::Etcd(s) => Storage::current_revision(s).await,
            #[cfg(feature = "sqlite")]
            StorageBackend::Sqlite(s) => Storage::current_revision(s).await,
            #[cfg(feature = "redis")]
            StorageBackend::Redis(s) => Storage::current_revision(s).await,
            #[cfg(feature = "redb")]
            StorageBackend::Redb(s) => Storage::current_revision(s).await,
            StorageBackend::Memory(s) => Storage::current_revision(s.as_ref()).await,
        }
    }

    async fn is_revision_compacted(&self, revision: i64) -> Result<bool> {
        match self {
            StorageBackend::Etcd(s) => Storage::is_revision_compacted(s, revision).await,
            #[cfg(feature = "sqlite")]
            StorageBackend::Sqlite(s) => Storage::is_revision_compacted(s, revision).await,
            #[cfg(feature = "redis")]
            StorageBackend::Redis(s) => Storage::is_revision_compacted(s, revision).await,
            #[cfg(feature = "redb")]
            StorageBackend::Redb(s) => Storage::is_revision_compacted(s, revision).await,
            StorageBackend::Memory(s) => Storage::is_revision_compacted(s.as_ref(), revision).await,
        }
    }
}

// AuthzStorage for StorageBackend — delegates to the inner implementation.
#[async_trait]
impl rusternetes_common::authz::AuthzStorage for StorageBackend {
    async fn get<T>(&self, key: &str, namespace: Option<&str>) -> Result<T>
    where
        T: DeserializeOwned + Send + Sync,
    {
        match self {
            StorageBackend::Etcd(s) => AuthzStorage::get(s, key, namespace).await,
            #[cfg(feature = "sqlite")]
            StorageBackend::Sqlite(s) => AuthzStorage::get(s, key, namespace).await,
            #[cfg(feature = "redis")]
            StorageBackend::Redis(s) => AuthzStorage::get(s, key, namespace).await,
            #[cfg(feature = "redb")]
            StorageBackend::Redb(s) => AuthzStorage::get(s, key, namespace).await,
            StorageBackend::Memory(s) => AuthzStorage::get(s.as_ref(), key, namespace).await,
        }
    }

    async fn list<T>(&self, namespace: Option<&str>) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        match self {
            StorageBackend::Etcd(s) => AuthzStorage::list(s, namespace).await,
            #[cfg(feature = "sqlite")]
            StorageBackend::Sqlite(s) => AuthzStorage::list(s, namespace).await,
            #[cfg(feature = "redis")]
            StorageBackend::Redis(s) => AuthzStorage::list(s, namespace).await,
            #[cfg(feature = "redb")]
            StorageBackend::Redb(s) => AuthzStorage::list(s, namespace).await,
            StorageBackend::Memory(s) => AuthzStorage::list(s.as_ref(), namespace).await,
        }
    }
}

/// Encryption at rest (`--encryption-provider-config`) of a backend: `None`
/// stores every value as it is.
pub(crate) type Encryption = Option<Arc<EncryptionTransformer>>;

/// The bytes to store for the serialized value `json` at `key`.
pub(crate) fn seal(enc: &Encryption, key: &str, json: Vec<u8>) -> Result<Vec<u8>> {
    match enc {
        Some(t) if t.applies(key) => t
            .encode(key, &json)
            .map_err(|e| rusternetes_common::Error::Storage(format!("encrypting {key}: {e:#}"))),
        _ => Ok(json),
    }
}

/// The serialized value of the bytes stored at `key`.
pub(crate) fn open<'a>(enc: &Encryption, key: &str, stored: &'a [u8]) -> Result<Cow<'a, [u8]>> {
    match enc {
        Some(t) => match t.decode_if(key, stored) {
            Ok(Some(v)) => Ok(Cow::Owned(v)),
            Ok(None) => Ok(Cow::Borrowed(stored)),
            Err(e) => Err(rusternetes_common::Error::Storage(format!("decrypting {key}: {e:#}"))),
        },
        None if stored.starts_with(rusternetes_common::encryption::ENCRYPTED_PREFIX) => {
            Err(rusternetes_common::Error::Storage(format!(
                "{key} is encrypted at rest, but this process runs without --encryption-provider-config"
            )))
        }
        None => Ok(Cow::Borrowed(stored)),
    }
}

/// [`open`] as UTF-8 text.
pub(crate) fn open_str(enc: &Encryption, key: &str, stored: &[u8]) -> Result<String> {
    let v = open(enc, key, stored)?;
    String::from_utf8(v.into_owned()).map_err(|e| {
        rusternetes_common::Error::Storage(format!("Invalid UTF-8 in value at {key}: {e}"))
    })
}

/// Helper function to build resource keys
pub fn build_key(resource_type: &str, namespace: Option<&str>, name: &str) -> String {
    match namespace {
        Some(ns) => format!("/registry/{}/{}/{}", resource_type, ns, name),
        None => format!("/registry/{}/{}", resource_type, name),
    }
}

/// Helper function to build prefix for listing
pub fn build_prefix(resource_type: &str, namespace: Option<&str>) -> String {
    match namespace {
        Some(ns) => format!("/registry/{}/{}/", resource_type, ns),
        None => format!("/registry/{}/", resource_type),
    }
}

#[cfg(test)]
mod connection_tests {
    use super::*;

    #[tokio::test]
    async fn external_storage_retries_when_the_service_is_not_ready() {
        let mut attempts = 0;
        let result = connect_with_retry("test backend", || {
            attempts += 1;
            std::future::ready(if attempts == 1 {
                Err(Error::Storage("connection refused".into()))
            } else {
                Ok("connected")
            })
        })
        .await
        .unwrap();

        assert_eq!(attempts, 2);
        assert_eq!(result, "connected");
    }
}

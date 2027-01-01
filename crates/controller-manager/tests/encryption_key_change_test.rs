//! A StorageVersionMigration writes every Secret again, so that an old
//! encryption key can go.

use rusternetes_common::encryption::{AesGcmProvider, EncryptionConfig, EncryptionTransformer};
use rusternetes_common::resources::StorageVersionMigration;
use rusternetes_controller_manager::controllers::storage_version_migration::StorageVersionMigrationController;
use rusternetes_storage::{build_key, redb::RedbStorage, Storage};
use serde_json::{json, Value};
use std::sync::Arc;

fn keys(keys: &[(&str, &[u8; 32])]) -> Arc<EncryptionTransformer> {
    let config = EncryptionConfig::aesgcm(&["secrets"], keys);
    Arc::new(EncryptionTransformer::from_config(config).unwrap())
}

#[tokio::test]
async fn a_migration_moves_every_secret_to_the_new_key() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.redb");
    let mut storage = RedbStorage::new(path.to_str().unwrap()).await.unwrap();
    let (old, new) = (
        AesGcmProvider::generate_key(),
        AesGcmProvider::generate_key(),
    );
    let secret = |name: &str| {
        json!({
            "apiVersion": "v1", "kind": "Secret",
            "metadata": {"name": name, "namespace": "default"},
            "data": {"password": "c2VjcmV0"}
        })
    };
    let key = |name: &str| build_key("secrets", Some("default"), name);

    // One from before encryption, one with the old key.
    let _: Value = storage.create(&key("a"), &secret("a")).await.unwrap();
    storage.set_encryption(keys(&[("old", &old)]));
    let _: Value = storage.create(&key("b"), &secret("b")).await.unwrap();

    storage.set_encryption(keys(&[("new", &new), ("old", &old)]));
    let migration: StorageVersionMigration = serde_json::from_value(json!({
        "apiVersion": "storagemigration.k8s.io/v1", "kind": "StorageVersionMigration",
        "metadata": {"name": "secrets"},
        "spec": {"resource": {"group": "", "resource": "secrets"}}
    }))
    .unwrap();
    let migration_key = build_key("storageversionmigrations", None, "secrets");
    storage.create(&migration_key, &migration).await.unwrap();
    let storage = Arc::new(storage);
    StorageVersionMigrationController::new(storage.clone())
        .reconcile_all()
        .await
        .unwrap();

    for name in ["a", "b"] {
        let stored = storage.store().get(key(name)).unwrap().value;
        assert!(stored.starts_with(b"k8s:enc:aesgcm:v1:new:"), "{name}");
        let read: Value = storage.get(&key(name)).await.unwrap();
        assert_eq!(read["data"]["password"], "c2VjcmV0");
    }
    let done: Value = storage.get(&migration_key).await.unwrap();
    assert!(done["status"]["conditions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|c| c["type"] == "Succeeded" && c["status"] == "True"));
}

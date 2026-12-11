use anyhow::Result;
use chrono::Utc;
use futures::StreamExt;
use rusternetes_common::resources::{
    MigrationCondition, MigrationConditionType, StorageVersionMigration,
    StorageVersionMigrationStatus,
};
use rusternetes_storage::{build_key, build_prefix, Storage};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, info, warn};

/// Controller that executes StorageVersionMigration resources (KEP-4192 GA in K8s 1.37).
///
/// For each pending StorageVersionMigration, it lists all objects for the target
/// `spec.resource` in storage, re-writes each object so it is persisted in the latest
/// storage representation (bumping its resourceVersion), and updates the migration's
/// status conditions (`Running`, `Succeeded`, `Failed`) and `status.resourceVersion`.
pub struct StorageVersionMigrationController<S: Storage> {
    storage: Arc<S>,
    interval: Duration,
}

impl<S: Storage + 'static> StorageVersionMigrationController<S> {
    pub fn new(storage: Arc<S>) -> Self {
        Self {
            storage,
            interval: Duration::from_secs(5),
        }
    }

    #[allow(dead_code)]
    pub fn with_interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    pub async fn run(&self) -> Result<()> {
        info!("Starting StorageVersionMigration controller");

        let prefix = build_prefix("storageversionmigrations", None);

        loop {
            if let Err(e) = self.reconcile_all().await {
                error!("StorageVersionMigration reconcile_all error: {}", e);
            }

            let watch_result = self.storage.watch(&prefix).await;
            let mut watch = match watch_result {
                Ok(w) => w,
                Err(e) => {
                    warn!(
                        "Failed to establish StorageVersionMigration watch: {}, retrying",
                        e
                    );
                    tokio::time::sleep(self.interval).await;
                    continue;
                }
            };

            let mut resync = tokio::time::interval(self.interval);
            resync.tick().await;

            let mut watch_broken = false;
            while !watch_broken {
                tokio::select! {
                    event = watch.next() => {
                        match event {
                            Some(Ok(_)) => {
                                if let Err(e) = self.reconcile_all().await {
                                    error!("StorageVersionMigration reconcile error: {}", e);
                                }
                            }
                            Some(Err(e)) => {
                                warn!("StorageVersionMigration watch error: {}, reconnecting", e);
                                watch_broken = true;
                            }
                            None => {
                                warn!("StorageVersionMigration watch closed, reconnecting");
                                watch_broken = true;
                            }
                        }
                    }
                    _ = resync.tick() => {
                        if let Err(e) = self.reconcile_all().await {
                            error!("StorageVersionMigration resync error: {}", e);
                        }
                    }
                }
            }
        }
    }

    pub async fn reconcile_all(&self) -> Result<()> {
        let prefix = build_prefix("storageversionmigrations", None);
        let migrations: Vec<StorageVersionMigration> = self.storage.list(&prefix).await?;

        for migration in &migrations {
            if let Err(e) = self.reconcile_one(migration).await {
                error!(
                    "Failed to reconcile StorageVersionMigration {}: {}",
                    migration.metadata.name, e
                );
            }
        }

        Ok(())
    }

    pub async fn reconcile_one(&self, migration: &StorageVersionMigration) -> Result<()> {
        // Already terminal? Skip.
        if is_condition_true(migration, &MigrationConditionType::Succeeded)
            || is_condition_true(migration, &MigrationConditionType::Failed)
        {
            return Ok(());
        }

        let migration_key = build_key("storageversionmigrations", None, &migration.metadata.name);
        let resource_name = migration.spec.resource.resource.trim();
        let group = migration.spec.resource.group.trim();
        let version = migration.spec.resource.version.trim();

        if resource_name.is_empty() {
            let mut updated = migration.clone();
            set_terminal_status(
                &mut updated,
                MigrationConditionType::Failed,
                "InvalidSpec",
                "spec.resource.resource must not be empty",
                None,
            );
            self.storage.update(&migration_key, &updated).await?;
            return Ok(());
        }

        // Transition to Running=True
        let mut running = migration.clone();
        set_running_status(&mut running);
        let mut current = self.storage.update(&migration_key, &running).await?;

        // Determine storage resource bucket: built-in `/registry/{resource}/` or CRD `/registry/{group_underscored}_{resource}/`
        let (storage_bucket, items) = self.load_target_objects(group, resource_name).await?;

        debug!(
            "Migrating {} objects for StorageVersionMigration {} (bucket={})",
            items.len(),
            current.metadata.name,
            storage_bucket
        );

        let mut migrated_count = 0usize;
        let mut latest_rv: i64 = 0;

        for mut obj in items {
            let obj_name = match obj.pointer("/metadata/name").and_then(|v| v.as_str()) {
                Some(n) if !n.is_empty() => n.to_string(),
                _ => continue,
            };
            let obj_ns = obj
                .pointer("/metadata/namespace")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string());

            // Update apiVersion if spec.resource.version was explicitly requested
            if !version.is_empty() {
                let target_api_version = if group.is_empty() {
                    version.to_string()
                } else {
                    format!("{}/{}", group, version)
                };
                if let Some(map) = obj.as_object_mut() {
                    map.insert("apiVersion".to_string(), Value::String(target_api_version));
                }
            }

            let obj_key = build_key(&storage_bucket, obj_ns.as_deref(), &obj_name);
            match self.storage.update(&obj_key, &obj).await {
                Ok(written) => {
                    migrated_count += 1;
                    if let Some(rv) = written
                        .pointer("/metadata/resourceVersion")
                        .and_then(|v| v.as_str())
                        .and_then(|s| s.parse::<i64>().ok())
                    {
                        if rv > latest_rv {
                            latest_rv = rv;
                        }
                    }
                }
                Err(rusternetes_common::Error::NotFound(_)) => {
                    // Object was deleted concurrently during migration — skip
                    continue;
                }
                Err(e) => {
                    let msg = format!("Failed to migrate object {}: {}", obj_key, e);
                    set_terminal_status(
                        &mut current,
                        MigrationConditionType::Failed,
                        "MigrationFailed",
                        &msg,
                        if latest_rv > 0 {
                            Some(latest_rv.to_string())
                        } else {
                            None
                        },
                    );
                    let _ = self.storage.update(&migration_key, &current).await;
                    return Err(anyhow::anyhow!(msg));
                }
            }
        }

        let rv_str = if latest_rv > 0 {
            Some(latest_rv.to_string())
        } else {
            current
                .metadata
                .resource_version
                .clone()
                .or_else(|| Some("1".to_string()))
        };

        set_terminal_status(
            &mut current,
            MigrationConditionType::Succeeded,
            "MigrationSucceeded",
            &format!(
                "Successfully migrated {} {} object(s)",
                migrated_count, resource_name
            ),
            rv_str,
        );
        self.storage.update(&migration_key, &current).await?;

        info!(
            "StorageVersionMigration {} succeeded ({} objects migrated)",
            current.metadata.name, migrated_count
        );

        Ok(())
    }

    async fn load_target_objects(
        &self,
        group: &str,
        resource_name: &str,
    ) -> Result<(String, Vec<Value>)> {
        // First check CRD bucket if group is non-empty and a CRD exists for `{resource}.{group}`
        if !group.is_empty() {
            let crd_key = build_key(
                "customresourcedefinitions",
                None,
                &format!("{}.{}", resource_name, group),
            );
            if self.storage.get::<Value>(&crd_key).await.is_ok() {
                let crd_bucket = format!("{}_{}", group.replace('.', "_"), resource_name);
                let crd_prefix = build_prefix(&crd_bucket, None);
                let items: Vec<Value> = self.storage.list(&crd_prefix).await?;
                return Ok((crd_bucket, items));
            }
        }

        // Standard built-in resource bucket
        let prefix = build_prefix(resource_name, None);
        let items: Vec<Value> = self.storage.list(&prefix).await?;
        Ok((resource_name.to_string(), items))
    }
}

fn is_condition_true(
    migration: &StorageVersionMigration,
    cond_type: &MigrationConditionType,
) -> bool {
    migration
        .status
        .as_ref()
        .and_then(|s| s.conditions.as_ref())
        .is_some_and(|conds| {
            conds
                .iter()
                .any(|c| &c.condition_type == cond_type && c.status == "True")
        })
}

fn set_running_status(migration: &mut StorageVersionMigration) {
    let now = Utc::now();
    let status = migration
        .status
        .get_or_insert_with(StorageVersionMigrationStatus::default);
    let conditions = status.conditions.get_or_insert_with(Vec::new);
    conditions.retain(|c| c.condition_type != MigrationConditionType::Running);
    conditions.push(MigrationCondition {
        condition_type: MigrationConditionType::Running,
        status: "True".to_string(),
        last_update_time: Some(now),
        last_transition_time: Some(now),
        reason: Some("MigrationRunning".to_string()),
        message: Some("Storage version migration is in progress".to_string()),
    });
}

fn set_terminal_status(
    migration: &mut StorageVersionMigration,
    terminal_type: MigrationConditionType,
    reason: &str,
    message: &str,
    resource_version: Option<String>,
) {
    let now = Utc::now();
    let status = migration
        .status
        .get_or_insert_with(StorageVersionMigrationStatus::default);
    if resource_version.is_some() {
        status.resource_version = resource_version;
    }
    let conditions = status.conditions.get_or_insert_with(Vec::new);
    conditions.retain(|c| {
        c.condition_type != MigrationConditionType::Running
            && c.condition_type != MigrationConditionType::Succeeded
            && c.condition_type != MigrationConditionType::Failed
    });
    conditions.push(MigrationCondition {
        condition_type: MigrationConditionType::Running,
        status: "False".to_string(),
        last_update_time: Some(now),
        last_transition_time: Some(now),
        reason: Some(reason.to_string()),
        message: Some(message.to_string()),
    });
    conditions.push(MigrationCondition {
        condition_type: terminal_type,
        status: "True".to_string(),
        last_update_time: Some(now),
        last_transition_time: Some(now),
        reason: Some(reason.to_string()),
        message: Some(message.to_string()),
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusternetes_common::resources::ConfigMap;
    use rusternetes_storage::memory::MemoryStorage;
    use std::collections::HashMap;

    #[tokio::test]
    async fn test_storage_version_migration_rewrites_objects_and_succeeds() {
        let storage = Arc::new(MemoryStorage::new());

        // Seed two ConfigMaps in storage (starting with an older apiVersion to observe rewrite)
        let mut cm1 = ConfigMap::new("cm-1", "default");
        cm1.type_meta.api_version = "v1alpha1".to_string();
        cm1.data = Some(HashMap::from([("k".into(), "v1".into())]));
        cm1.metadata.ensure_uid();
        storage
            .create(&build_key("configmaps", Some("default"), "cm-1"), &cm1)
            .await
            .unwrap();

        let mut cm2 = ConfigMap::new("cm-2", "other");
        cm2.type_meta.api_version = "v1alpha1".to_string();
        cm2.data = Some(HashMap::from([("k".into(), "v2".into())]));
        cm2.metadata.ensure_uid();
        storage
            .create(&build_key("configmaps", Some("other"), "cm-2"), &cm2)
            .await
            .unwrap();

        // Create StorageVersionMigration targeting configmaps v1
        let svm = StorageVersionMigration::new("migrate-configmaps", "", "v1", "configmaps");
        let svm_key = build_key("storageversionmigrations", None, "migrate-configmaps");
        storage.create(&svm_key, &svm).await.unwrap();

        let controller = StorageVersionMigrationController::new(storage.clone());
        controller.reconcile_all().await.unwrap();

        // Verify both ConfigMaps were re-written with target apiVersion v1
        let after_cm1: ConfigMap = storage
            .get(&build_key("configmaps", Some("default"), "cm-1"))
            .await
            .unwrap();
        let after_cm2: ConfigMap = storage
            .get(&build_key("configmaps", Some("other"), "cm-2"))
            .await
            .unwrap();
        assert_eq!(after_cm1.type_meta.api_version, "v1");
        assert_eq!(after_cm2.type_meta.api_version, "v1");

        // Verify migration status is Succeeded=True and Running=False
        let updated_svm: StorageVersionMigration = storage.get(&svm_key).await.unwrap();
        assert!(is_condition_true(
            &updated_svm,
            &MigrationConditionType::Succeeded
        ));
        assert!(!is_condition_true(
            &updated_svm,
            &MigrationConditionType::Running
        ));
        assert!(updated_svm
            .status
            .as_ref()
            .and_then(|s| s.resource_version.as_ref())
            .is_some());

        // Second reconcile is a no-op (idempotent)
        let status_after_first = updated_svm.status.clone();
        controller.reconcile_all().await.unwrap();
        let after_second: StorageVersionMigration = storage.get(&svm_key).await.unwrap();
        assert_eq!(after_second.status, status_after_first);
    }

    #[tokio::test]
    async fn test_storage_version_migration_empty_resource_fails() {
        let storage = Arc::new(MemoryStorage::new());
        let svm = StorageVersionMigration::new("bad-migration", "", "v1", "");
        let svm_key = build_key("storageversionmigrations", None, "bad-migration");
        storage.create(&svm_key, &svm).await.unwrap();

        let controller = StorageVersionMigrationController::new(storage.clone());
        controller.reconcile_all().await.unwrap();

        let updated: StorageVersionMigration = storage.get(&svm_key).await.unwrap();
        assert!(is_condition_true(&updated, &MigrationConditionType::Failed));
    }
}

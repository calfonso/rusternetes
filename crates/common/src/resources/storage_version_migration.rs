// StorageVersionMigration resource (storagemigration.k8s.io/v1, KEP-4192 GA in 1.37)

use crate::types::ObjectMeta;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

fn default_api_version() -> String {
    "storagemigration.k8s.io/v1".to_string()
}

fn default_kind() -> String {
    "StorageVersionMigration".to_string()
}

/// StorageVersionMigration represents a migration of stored data to the latest storage version.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct StorageVersionMigration {
    #[serde(default = "default_api_version")]
    pub api_version: String,

    #[serde(default = "default_kind")]
    pub kind: String,

    pub metadata: ObjectMeta,

    #[serde(default)]
    pub spec: StorageVersionMigrationSpec,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<StorageVersionMigrationStatus>,
}

impl StorageVersionMigration {
    pub fn new(name: &str, group: &str, version: &str, resource: &str) -> Self {
        Self {
            api_version: default_api_version(),
            kind: default_kind(),
            metadata: ObjectMeta::new(name),
            spec: StorageVersionMigrationSpec {
                resource: GroupResource {
                    group: group.to_string(),
                    version: version.to_string(),
                    resource: resource.to_string(),
                },
                continue_token: None,
            },
            status: None,
        }
    }
}

/// StorageVersionMigrationSpec is the specification of the storage version migration.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct StorageVersionMigrationSpec {
    /// The resource that is being migrated.
    #[serde(default)]
    pub resource: GroupResource,

    /// The token used in the list options to get the next chunk of objects to migrate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continue_token: Option<String>,
}

/// GroupResource (or GroupVersionResource) identifies the target resource to migrate.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct GroupResource {
    #[serde(default)]
    pub group: String,

    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub version: String,

    #[serde(default)]
    pub resource: String,
}

/// StorageVersionMigrationStatus represents the current status of the migration.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct StorageVersionMigrationStatus {
    /// The latest available observations of the migration's current state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conditions: Option<Vec<MigrationCondition>>,

    /// ResourceVersion to compare with the GC cache for performing the migration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_version: Option<String>,
}

/// MigrationConditionType represents the type of a StorageVersionMigration condition.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum MigrationConditionType {
    Running,
    Succeeded,
    Failed,
    #[serde(untagged)]
    Other(String),
}

/// MigrationCondition describes the state of a migration at a certain point.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct MigrationCondition {
    #[serde(rename = "type")]
    pub condition_type: MigrationConditionType,

    pub status: String,

    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::time::k8s_time::serialize",
        deserialize_with = "crate::time::k8s_time::deserialize"
    )]
    pub last_update_time: Option<DateTime<Utc>>,

    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::time::k8s_time::serialize",
        deserialize_with = "crate::time::k8s_time::deserialize"
    )]
    pub last_transition_time: Option<DateTime<Utc>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::SubsecRound;

    #[test]
    fn test_storage_version_migration_roundtrip() {
        let now = Utc::now().trunc_subsecs(0);
        let mut svm = StorageVersionMigration::new("migrate-secrets", "", "v1", "secrets");
        svm.metadata.creation_timestamp = Some(now);
        svm.status = Some(StorageVersionMigrationStatus {
            conditions: Some(vec![MigrationCondition {
                condition_type: MigrationConditionType::Succeeded,
                status: "True".to_string(),
                last_update_time: Some(now),
                last_transition_time: Some(now),
                reason: Some("MigrationSucceeded".to_string()),
                message: Some("Migrated 3 objects".to_string()),
            }]),
            resource_version: Some("42".to_string()),
        });

        let json = serde_json::to_string(&svm).unwrap();
        assert!(json.contains("\"apiVersion\":\"storagemigration.k8s.io/v1\""));
        assert!(json.contains("\"kind\":\"StorageVersionMigration\""));
        assert!(json.contains("\"resourceVersion\":\"42\""));
        assert!(json.contains("\"type\":\"Succeeded\""));

        let decoded: StorageVersionMigration = serde_json::from_str(&json).unwrap();
        assert_eq!(svm, decoded);
    }

    #[test]
    fn test_storage_version_migration_custom_condition_type() {
        let payload = serde_json::json!({
            "apiVersion": "storagemigration.k8s.io/v1",
            "kind": "StorageVersionMigration",
            "metadata": { "name": "test-svm" },
            "spec": { "resource": { "group": "", "resource": "foo" } },
            "status": {
                "conditions": [{
                    "type": "TestCondition",
                    "status": "True",
                    "reason": "TestReason",
                    "message": "TestMessage",
                    "lastTransitionTime": "2026-01-01T00:00:00Z"
                }]
            }
        });

        let decoded: StorageVersionMigration = serde_json::from_value(payload).unwrap();
        let cond = &decoded
            .status
            .as_ref()
            .unwrap()
            .conditions
            .as_ref()
            .unwrap()[0];
        assert_eq!(
            cond.condition_type,
            MigrationConditionType::Other("TestCondition".to_string())
        );

        let reencoded = serde_json::to_value(&decoded).unwrap();
        assert_eq!(
            reencoded["status"]["conditions"][0]["type"],
            "TestCondition"
        );
    }
}

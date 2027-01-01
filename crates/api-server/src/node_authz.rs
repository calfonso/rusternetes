//! What a node may do through the API: a kubelet's own objects, and what the
//! pods bound to it refer to. Everyone else, and the rest, is RBAC.

use async_trait::async_trait;
use rusternetes_common::auth::UserInfo;
use rusternetes_common::authz::{Authorizer, Decision, RBACAuthorizer, RequestAttributes};
use rusternetes_common::resources::{NonResourceRule, ResourceRule};
use rusternetes_common::Result;
use rusternetes_storage::{build_key, build_prefix, Storage, StorageBackend};
use serde_json::Value;
use std::collections::HashSet;
use std::sync::Arc;

/// The rights of nodes, then RBAC.
pub struct ClusterAuthorizer {
    storage: Arc<StorageBackend>,
    rbac: RBACAuthorizer<StorageBackend>,
}

/// The node behind `user`: `system:node:<node>` in the group `system:nodes`.
fn node_of(user: &UserInfo) -> Option<&str> {
    let node = user.username.strip_prefix("system:node:")?;
    (!node.is_empty() && user.groups.iter().any(|g| g == "system:nodes")).then_some(node)
}

fn is_bound(pod: &Value, node: &str) -> bool {
    pod["spec"]["nodeName"] == node
}

impl ClusterAuthorizer {
    pub fn new(storage: Arc<StorageBackend>) -> Self {
        Self {
            rbac: RBACAuthorizer::new(storage.clone()),
            storage,
        }
    }

    async fn pod_is_bound(&self, node: &str, namespace: &str, name: &str) -> bool {
        let key = build_key("pods", Some(namespace), name);
        self.storage
            .get::<Value>(&key)
            .await
            .is_ok_and(|pod| is_bound(&pod, node))
    }

    /// Whether a pod bound to `node` refers to the object.
    async fn is_used(
        &self,
        node: &str,
        namespace: &str,
        resource: &str,
        name: &str,
    ) -> Result<bool> {
        let pods: Vec<Value> = self
            .storage
            .list(&build_prefix("pods", Some(namespace)))
            .await?;
        Ok(pods
            .iter()
            .any(|pod| is_bound(pod, node) && references(pod, resource).contains(name)))
    }

    async fn node_may(&self, node: &str, attrs: &RequestAttributes) -> Result<bool> {
        let verb = attrs.verb.as_str();
        let name = attrs.name.as_deref();
        let namespace = attrs.namespace.as_deref();
        let read = matches!(verb, "get" | "list" | "watch");
        let write = matches!(verb, "create" | "update" | "patch");
        let own = name == Some(node);
        // the handlers put a subresource in `subresource` or in `resource`
        let resource = match &attrs.subresource {
            Some(sub) => format!("{}/{sub}", attrs.resource),
            None => attrs.resource.clone(),
        };
        Ok(match (attrs.api_group.as_str(), resource.as_str()) {
            ("", "nodes") | ("storage.k8s.io", "csinodes") => read || (own && write),
            ("", "nodes/status") => own && (read || write),
            ("coordination.k8s.io", "leases") => {
                own && namespace == Some("kube-node-lease") && (verb == "get" || write)
            }
            ("", "pods") if read => true,
            ("", "pods" | "pods/status") => match (namespace, name) {
                (Some(namespace), Some(name)) if matches!(verb, "update" | "patch" | "delete") => {
                    self.pod_is_bound(node, namespace, name).await
                }
                _ => false,
            },
            ("", "secrets" | "configmaps" | "persistentvolumeclaims" | "serviceaccounts")
                if verb == "get" =>
            {
                match (namespace, name) {
                    (Some(namespace), Some(name)) => {
                        self.is_used(node, namespace, &resource, name).await?
                    }
                    _ => false,
                }
            }
            ("", "serviceaccounts/token") if verb == "create" => match (namespace, name) {
                (Some(namespace), Some(name)) => {
                    self.is_used(node, namespace, "serviceaccounts", name)
                        .await?
                }
                _ => false,
            },
            ("", "services" | "endpoints" | "persistentvolumes" | "namespaces")
            | ("discovery.k8s.io", "endpointslices")
            | ("networking.k8s.io", "networkpolicies")
            | ("node.k8s.io", "runtimeclasses")
            | ("storage.k8s.io", "volumeattachments" | "csidrivers") => read,
            ("" | "events.k8s.io", "events") => write,
            ("certificates.k8s.io", "certificatesigningrequests" | "podcertificaterequests") => {
                read || verb == "create"
            }
            ("authentication.k8s.io", "tokenreviews" | "selfsubjectreviews") => verb == "create",
            (
                "authorization.k8s.io",
                "subjectaccessreviews"
                | "localsubjectaccessreviews"
                | "selfsubjectaccessreviews"
                | "selfsubjectrulesreviews",
            ) => verb == "create",
            _ => false,
        })
    }
}

/// The names of the objects of kind `resource` that `pod` refers to.
fn references<'a>(pod: &'a Value, resource: &str) -> HashSet<&'a str> {
    let spec = &pod["spec"];
    let account = spec["serviceAccountName"].as_str().unwrap_or("default");
    let list = |value: &'a Value| value.as_array().into_iter().flatten();
    let volumes = || list(&spec["volumes"]);
    let sources = || volumes().flat_map(move |v| list(&v["projected"]["sources"]));
    let containers = || {
        ["initContainers", "containers", "ephemeralContainers"]
            .into_iter()
            .flat_map(move |kind| list(&spec[kind]))
    };
    let env = || containers().flat_map(move |c| list(&c["env"]));
    let env_from = || containers().flat_map(move |c| list(&c["envFrom"]));
    let names: Vec<&Value> = match resource {
        "serviceaccounts" => return HashSet::from([account]),
        "persistentvolumeclaims" => volumes()
            .map(|v| &v["persistentVolumeClaim"]["claimName"])
            .collect(),
        "configmaps" => volumes()
            .map(|v| &v["configMap"]["name"])
            .chain(sources().map(|s| &s["configMap"]["name"]))
            .chain(env().map(|e| &e["valueFrom"]["configMapKeyRef"]["name"]))
            .chain(env_from().map(|e| &e["configMapRef"]["name"]))
            .collect(),
        "secrets" => volumes()
            .flat_map(|v| {
                [
                    &v["secret"]["secretName"],
                    &v["csi"]["nodePublishSecretRef"]["name"],
                ]
            })
            .chain(sources().map(|s| &s["secret"]["name"]))
            .chain(env().map(|e| &e["valueFrom"]["secretKeyRef"]["name"]))
            .chain(env_from().map(|e| &e["secretRef"]["name"]))
            .chain(list(&spec["imagePullSecrets"]).map(|s| &s["name"]))
            .collect(),
        _ => Vec::new(),
    };
    names.into_iter().filter_map(Value::as_str).collect()
}

#[async_trait]
impl Authorizer for ClusterAuthorizer {
    async fn authorize(&self, attrs: &RequestAttributes) -> Result<Decision> {
        if let Some(node) = node_of(&attrs.user) {
            if !attrs.is_non_resource_request && self.node_may(node, attrs).await? {
                return Ok(Decision::Allow);
            }
        }
        self.rbac.authorize(attrs).await
    }

    async fn get_user_rules(
        &self,
        user: &UserInfo,
        namespace: &str,
    ) -> Result<(Vec<ResourceRule>, Vec<NonResourceRule>)> {
        self.rbac.get_user_rules(user, namespace).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    async fn cluster() -> ClusterAuthorizer {
        let storage = Arc::new(StorageBackend::Memory(Arc::new(
            rusternetes_storage::memory::MemoryStorage::new(),
        )));
        for (pod, node) in [("a", "w1"), ("b", "w2")] {
            let key = build_key("pods", Some("shop"), pod);
            let object = json!({
                "metadata": {"name": pod, "namespace": "shop"},
                "spec": {
                    "nodeName": node,
                    "serviceAccountName": format!("account-{pod}"),
                    "imagePullSecrets": [{"name": format!("pull-{pod}")}],
                    "containers": [{
                        "env": [{"valueFrom": {"secretKeyRef": {"name": format!("env-{pod}")}}}],
                        "envFrom": [{"configMapRef": {"name": format!("env-{pod}")}}]
                    }],
                    "volumes": [
                        {"secret": {"secretName": format!("volume-{pod}")}},
                        {"persistentVolumeClaim": {"claimName": format!("claim-{pod}")}},
                        {"projected": {"sources": [{"configMap": {"name": format!("root-{pod}")}}]}}
                    ]
                }
            });
            storage.create(&key, &object).await.unwrap();
        }
        ClusterAuthorizer::new(storage)
    }

    fn user(name: &str, group: &str) -> UserInfo {
        UserInfo {
            username: name.into(),
            uid: String::new(),
            groups: vec![group.into()],
            extra: Default::default(),
        }
    }

    /// A request as `verb group/resource[/sub] [namespace/]name`.
    async fn may(cluster: &ClusterAuthorizer, user: UserInfo, request: &str) -> bool {
        let words: Vec<_> = request.split(' ').collect();
        let (group, resource) = words[1].split_once('/').unwrap();
        let mut attrs = RequestAttributes::new(user, words[0], resource).with_api_group(group);
        if let Some(object) = words.get(2) {
            let (namespace, name) = object.split_once('/').unwrap_or(("", object));
            if !namespace.is_empty() {
                attrs = attrs.with_namespace(namespace);
            }
            if !name.is_empty() {
                attrs = attrs.with_name(name);
            }
        }
        cluster.authorize(&attrs).await.unwrap() == Decision::Allow
    }

    #[tokio::test]
    async fn a_node_has_its_own_objects_and_those_of_its_pods() {
        let cluster = cluster().await;
        let node = || user("system:node:w1", "system:nodes");
        for request in [
            "create /nodes w1",
            "list /nodes",
            "patch /nodes/status w1",
            "update coordination.k8s.io/leases kube-node-lease/w1",
            "create storage.k8s.io/csinodes w1",
            "list /pods",
            "patch /pods/status shop/a",
            "delete /pods shop/a",
            "get /secrets shop/env-a",
            "get /secrets shop/volume-a",
            "get /secrets shop/pull-a",
            "get /configmaps shop/env-a",
            "get /configmaps shop/root-a",
            "get /persistentvolumeclaims shop/claim-a",
            "create /serviceaccounts/token shop/account-a",
            "create /events shop/",
            "create certificates.k8s.io/certificatesigningrequests",
        ] {
            assert!(may(&cluster, node(), request).await, "{request}");
        }
        for request in [
            "create /nodes w2",
            "create /nodes",
            "patch /nodes/status w2",
            "delete /nodes w1",
            "update coordination.k8s.io/leases kube-node-lease/w2",
            "update coordination.k8s.io/leases kube-system/w1",
            "create /pods shop/c",
            "patch /pods/status shop/b",
            "create /pods/exec shop/a",
            "get /secrets shop/env-b",
            "list /secrets shop/",
            "watch /secrets",
            "get /configmaps shop/env-b",
            "create /serviceaccounts/token shop/account-b",
            "create /serviceaccounts/token kube-system/admin",
            "update certificates.k8s.io/certificatesigningrequests/approval mine",
        ] {
            assert!(!may(&cluster, node(), request).await, "{request}");
        }
    }

    #[tokio::test]
    async fn the_name_alone_makes_no_node() {
        let cluster = cluster().await;
        let user = user("system:node:w1", "developers");
        assert!(!may(&cluster, user, "create /nodes w1").await);
    }
}

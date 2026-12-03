//! In-process API extensions supplied by the embedding binary at startup.
use crate::{
    handlers::discovery::{APIGroup, APIResource, APIResourceList, GroupVersionForDiscovery},
    state::ApiServerState,
};
use axum::{routing::get, Json, Router};
use rusternetes_common::admission::PodAdmissionPlugins;
use rusternetes_storage::StorageBackend;
use serde_json::{json, Value};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Default)]
pub struct ApiExtensions {
    /// Resource routes receive normal authentication middleware. Handlers must authorize verbs.
    pub routes: Router<Arc<ApiServerState>>,
    pub admission_plugins: PodAdmissionPlugins<StorageBackend>,
    groups: BTreeMap<String, Vec<Version>>,
}

struct Version {
    name: String,
    list: APIResourceList,
}

impl ApiExtensions {
    /// Register a version of a new API group. Register the preferred version first.
    /// Resource names with a slash (e.g. `widgets/status`) describe subresources.
    #[allow(dead_code)] // Used by embedding binaries via lib.rs, not the standalone api-server binary.
    pub fn register_version(&mut self, group: &str, version: &str, resources: Vec<APIResource>) {
        assert!(!group.is_empty() && !version.is_empty());
        assert!(
            !crate::handlers::discovery::get_api_group_names()
                .iter()
                .any(|(g, _)| *g == group),
            "group {group} is already served"
        );
        let versions = self.groups.entry(group.into()).or_default();
        assert!(
            !versions.iter().any(|v| v.name == version),
            "duplicate discovery for {group}/{version}"
        );

        versions.push(Version {
            name: version.into(),
            list: APIResourceList {
                kind: "APIResourceList".into(),
                api_version: "v1".into(),
                group_version: format!("{group}/{version}"),
                resources,
            },
        });
    }

    pub(crate) fn api_groups(&self) -> impl Iterator<Item = APIGroup> + '_ {
        self.groups.iter().map(|(name, versions)| {
            let versions: Vec<_> = versions
                .iter()
                .map(|v| GroupVersionForDiscovery {
                    version: v.name.clone(),
                    group_version: v.list.group_version.clone(),
                })
                .collect();
            APIGroup {
                name: name.clone(),
                preferred_version: versions[0].clone(),
                versions,
            }
        })
    }

    pub(crate) fn discovery_routes(&self) -> Router<Arc<ApiServerState>> {
        let mut router = Router::new();
        for group in self.api_groups() {
            let path = format!("/apis/{}", group.name);
            for version in &self.groups[&group.name] {
                let list = version.list.clone();
                let route = get(move || async move { Json(list) });
                let path = format!("/apis/{}", version.list.group_version);
                router = router
                    .route(&path, route.clone())
                    .route(&format!("{path}/"), route);
            }

            let mut body = json!(group);
            body["kind"] = json!("APIGroup");
            body["apiVersion"] = json!("v1");
            let route = get(move || async move { Json(body) });
            router = router
                .route(&path, route.clone())
                .route(&format!("{path}/"), route);
        }
        router
    }

    pub(crate) fn resource_kind(
        &self,
        group: &str,
        version: Option<&str>,
        resource: &str,
    ) -> Option<(String, String)> {
        self.groups
            .get(group)?
            .iter()
            .filter(|v| version.is_none_or(|name| v.name == name))
            .find_map(|v| {
                v.list
                    .resources
                    .iter()
                    .find(|r| r.name == resource)
                    .map(|r| (r.kind.clone(), v.list.group_version.clone()))
            })
    }

    pub(crate) fn aggregated_groups(&self) -> impl Iterator<Item = Value> + '_ {
        self.groups.iter().map(|(group, versions)| {
            let versions: Vec<_> = versions
                .iter()
                .map(|v| {
                    json!({
                        "version": v.name,
                        "freshness": "Current",
                        "resources": v.aggregated_resources(group)
                    })
                })
                .collect();
            json!({"metadata":{"name":group}, "versions":versions})
        })
    }
}

impl Version {
    fn aggregated_resources(&self, group: &str) -> Vec<Value> {
        let resources = &self.list.resources;
        let kind = |r: &APIResource| json!({"group":group, "version":self.name, "kind":r.kind});

        resources.iter().filter(|r| !r.name.contains('/')).map(|r| {
            let mut entry = json!({
                "resource": r.name, "singularResource": r.singular_name,
                "scope": if r.namespaced { "Namespaced" } else { "Cluster" },
                "responseKind": kind(r), "verbs": r.verbs,
            });
            if let Some(names) = &r.short_names {
                entry["shortNames"] = json!(names);
            }
            if let Some(categories) = &r.categories {
                entry["categories"] = json!(categories);
            }
            let subs: Vec<_> = resources.iter().filter_map(|sub| {
                let (parent, name) = sub.name.split_once('/')?;
                (parent == r.name).then(|| json!({"subresource":name, "responseKind":kind(sub), "verbs":sub.verbs}))
            }).collect();
            if !subs.is_empty() {
                entry["subresources"] = json!(subs);
            }
            entry
        }).collect()
    }
}

use axum::{
    body::Body,
    http::{Method, Request, StatusCode},
    Router,
};
use rusternetes_api_server::{router::build_router, state::ApiServerState};
use rusternetes_common::{
    auth::TokenManager, authz::AlwaysAllowAuthorizer, observability::MetricsRegistry,
    resources::Namespace,
};
use rusternetes_storage::{build_key, memory::MemoryStorage, Storage, StorageBackend};
use serde_json::{json, Value};
use std::sync::Arc;
use tower::ServiceExt;

fn setup() -> (Router, Arc<StorageBackend>) {
    let storage = Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())));
    let state = ApiServerState::new(
        storage.clone(),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    );

    (build_router(Arc::new(state), None), storage)
}

async fn send(
    router: &Router,
    method: Method,
    path: &str,
    accept: &str,
    content_type: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header("accept", accept)
        .header("content-type", content_type)
        .body(body.map_or_else(Body::empty, |v| Body::from(v.to_string())))
        .unwrap();

    let resp = router.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 2 * 1024 * 1024)
        .await
        .unwrap();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into()))
    };
    (status, json)
}

async fn get_json(router: &Router, path: &str) -> (StatusCode, Value) {
    send(
        router,
        Method::GET,
        path,
        "application/json",
        "application/json",
        None,
    )
    .await
}

async fn post_json(router: &Router, path: &str, body: Value) -> (StatusCode, Value) {
    send(
        router,
        Method::POST,
        path,
        "application/json",
        "application/json",
        Some(body),
    )
    .await
}

async fn put_json(router: &Router, path: &str, body: Value) -> (StatusCode, Value) {
    send(
        router,
        Method::PUT,
        path,
        "application/json",
        "application/json",
        Some(body),
    )
    .await
}

async fn patch_merge(router: &Router, path: &str, body: Value) -> (StatusCode, Value) {
    send(
        router,
        Method::PATCH,
        path,
        "application/json",
        "application/merge-patch+json",
        Some(body),
    )
    .await
}

async fn delete_json(router: &Router, path: &str) -> (StatusCode, Value) {
    send(
        router,
        Method::DELETE,
        path,
        "application/json",
        "application/json",
        None,
    )
    .await
}

#[tokio::test]
async fn test_mutating_admission_policy_discovery() {
    let (router, _) = setup();

    // Legacy /apis discovery advertises v1 (preferred) and v1beta1 for admissionregistration.k8s.io
    let (status, apis) = get_json(&router, "/apis").await;
    assert_eq!(status, StatusCode::OK);
    let groups = apis["groups"].as_array().unwrap();
    let adm_group = groups
        .iter()
        .find(|g| g["name"] == "admissionregistration.k8s.io")
        .expect("admissionregistration.k8s.io must be advertised in /apis");
    assert_eq!(
        adm_group["preferredVersion"]["groupVersion"],
        "admissionregistration.k8s.io/v1"
    );
    let versions: Vec<&str> = adm_group["versions"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["version"].as_str())
        .collect();
    assert!(versions.contains(&"v1"));
    assert!(versions.contains(&"v1beta1"));

    // Group endpoint /apis/admissionregistration.k8s.io
    let (status, group_doc) = get_json(&router, "/apis/admissionregistration.k8s.io").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        group_doc["preferredVersion"]["groupVersion"],
        "admissionregistration.k8s.io/v1"
    );

    // Version discovery endpoints (v1 and v1beta1)
    for (path, expected_gv) in [
        (
            "/apis/admissionregistration.k8s.io/v1",
            "admissionregistration.k8s.io/v1",
        ),
        (
            "/apis/admissionregistration.k8s.io/v1beta1",
            "admissionregistration.k8s.io/v1beta1",
        ),
    ] {
        let (status, res_list) = get_json(&router, path).await;
        assert_eq!(status, StatusCode::OK, "path {}: {}", path, res_list);
        assert_eq!(res_list["groupVersion"], expected_gv);
        let names: Vec<&str> = res_list["resources"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|r| r["name"].as_str())
            .collect();
        assert!(names.contains(&"mutatingadmissionpolicies"));
        assert!(names.contains(&"mutatingadmissionpolicybindings"));
    }

    // Aggregated discovery
    let (status, agg) = send(
        &router,
        Method::GET,
        "/apis",
        "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList",
        "application/json",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let agg_adm = agg["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["metadata"]["name"] == "admissionregistration.k8s.io")
        .expect("admissionregistration.k8s.io must appear in aggregated discovery");
    let agg_v1 = agg_adm["versions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["version"] == "v1")
        .expect("v1 must appear in aggregated discovery");
    let agg_names: Vec<&str> = agg_v1["resources"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| r["resource"].as_str())
        .collect();
    assert!(agg_names.contains(&"mutatingadmissionpolicies"));
    assert!(agg_names.contains(&"mutatingadmissionpolicybindings"));
}

#[tokio::test]
async fn test_mutating_admission_policy_crud_and_cel_mutations() {
    let (router, storage) = setup();

    let ns = Namespace::new("default");
    storage
        .create(&build_key("namespaces", None, "default"), &ns)
        .await
        .unwrap();

    // Policy 1: ApplyConfiguration + JSONPatch with variables & K8s Object{}/JSONPatch{} syntax
    let policy = json!({
        "apiVersion": "admissionregistration.k8s.io/v1",
        "kind": "MutatingAdmissionPolicy",
        "metadata": { "name": "a-inject-defaults" },
        "spec": {
            "failurePolicy": "Fail",
            "reinvocationPolicy": "IfNeeded",
            "matchConstraints": {
                "resourceRules": [{
                    "apiGroups": [""],
                    "apiVersions": ["v1"],
                    "operations": ["CREATE"],
                    "resources": ["configmaps"]
                }]
            },
            "variables": [
                { "name": "team", "expression": "'platform'" }
            ],
            "mutations": [
                {
                    "patchType": "ApplyConfiguration",
                    "applyConfiguration": {
                        "expression": "Object{metadata: Object.metadata{labels: {'managed-by': variables.team}}}"
                    }
                },
                {
                    "patchType": "JSONPatch",
                    "jsonPatch": {
                        "expression": "[JSONPatch{op: 'add', path: '/data/injected', value: 'yes'}]"
                    }
                }
            ]
        }
    });

    let (s, created_policy) = post_json(
        &router,
        "/apis/admissionregistration.k8s.io/v1/mutatingadmissionpolicies",
        policy,
    )
    .await;
    assert_eq!(s, StatusCode::CREATED, "resp: {}", created_policy);
    assert_eq!(created_policy["metadata"]["name"], "a-inject-defaults");

    // Binding via v1beta1 alias is visible on v1 as well
    let binding = json!({
        "apiVersion": "admissionregistration.k8s.io/v1beta1",
        "kind": "MutatingAdmissionPolicyBinding",
        "metadata": { "name": "a-inject-defaults-binding" },
        "spec": {
            "policyName": "a-inject-defaults"
        }
    });
    let (s, _) = post_json(
        &router,
        "/apis/admissionregistration.k8s.io/v1beta1/mutatingadmissionpolicybindings",
        binding,
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);

    // Create a ConfigMap and verify BOTH ApplyConfiguration and JSONPatch mutated it
    let cm = json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": { "name": "app-cfg", "namespace": "default" },
        "data": { "existing": "1" }
    });
    let (s, created_cm) = post_json(&router, "/api/v1/namespaces/default/configmaps", cm).await;
    assert_eq!(s, StatusCode::CREATED, "resp: {}", created_cm);
    assert_eq!(created_cm["metadata"]["labels"]["managed-by"], "platform");
    assert_eq!(created_cm["data"]["injected"], "yes");
    assert_eq!(created_cm["data"]["existing"], "1");

    // Verify GET, LIST (with resourceVersion), PATCH, UPDATE, DELETE, DELETECOLLECTION
    let (s, fetched) = get_json(
        &router,
        "/apis/admissionregistration.k8s.io/v1/mutatingadmissionpolicies/a-inject-defaults",
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(fetched["metadata"]["name"], "a-inject-defaults");

    let (s, patched) = patch_merge(
        &router,
        "/apis/admissionregistration.k8s.io/v1/mutatingadmissionpolicies/a-inject-defaults",
        json!({ "metadata": { "labels": { "tier": "core" } } }),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "resp: {}", patched);
    assert_eq!(patched["metadata"]["labels"]["tier"], "core");

    let (s, list) = get_json(
        &router,
        "/apis/admissionregistration.k8s.io/v1/mutatingadmissionpolicies",
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(list["items"].as_array().unwrap().len(), 1);
    assert!(
        !list["metadata"]["resourceVersion"]
            .as_str()
            .unwrap_or("")
            .is_empty(),
        "list response must populate metadata.resourceVersion"
    );

    let (s, _) = delete_json(
        &router,
        "/apis/admissionregistration.k8s.io/v1/mutatingadmissionpolicybindings/a-inject-defaults-binding",
    )
    .await;
    assert_eq!(s, StatusCode::OK);

    let (s, _) = delete_json(
        &router,
        "/apis/admissionregistration.k8s.io/v1/mutatingadmissionpolicies",
    )
    .await;
    assert_eq!(s, StatusCode::OK);

    let (s, empty_list) = get_json(
        &router,
        "/apis/admissionregistration.k8s.io/v1/mutatingadmissionpolicies",
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert!(empty_list["items"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn test_mutating_admission_policy_reinvocation_and_failure_policy() {
    let (router, storage) = setup();

    let ns = Namespace::new("default");
    storage
        .create(&build_key("namespaces", None, "default"), &ns)
        .await
        .unwrap();

    // Policy A runs first (alphabetically) with reinvocationPolicy: IfNeeded.
    // On first pass, data.step2 does not exist yet so it sets step1="initial".
    // Policy B then adds data.step2="ready".
    // On reinvocation, Policy A sees data.step2=="ready" and sets data.step1="reinvoked".
    let policy_a = json!({
        "apiVersion": "admissionregistration.k8s.io/v1",
        "kind": "MutatingAdmissionPolicy",
        "metadata": { "name": "a-reinvoke-policy" },
        "spec": {
            "reinvocationPolicy": "IfNeeded",
            "failurePolicy": "Fail",
            "matchConstraints": {
                "resourceRules": [{
                    "apiGroups": [""],
                    "apiVersions": ["v1"],
                    "operations": ["CREATE"],
                    "resources": ["configmaps"]
                }]
            },
            "mutations": [{
                "patchType": "ApplyConfiguration",
                "applyConfiguration": {
                    "expression": "{'data': {'step1': ('step2' in object.data ? 'reinvoked' : 'initial')}}"
                }
            }]
        }
    });
    let policy_b = json!({
        "apiVersion": "admissionregistration.k8s.io/v1",
        "kind": "MutatingAdmissionPolicy",
        "metadata": { "name": "b-second-policy" },
        "spec": {
            "failurePolicy": "Fail",
            "matchConstraints": {
                "resourceRules": [{
                    "apiGroups": [""],
                    "apiVersions": ["v1"],
                    "operations": ["CREATE"],
                    "resources": ["configmaps"]
                }]
            },
            "mutations": [{
                "patchType": "ApplyConfiguration",
                "applyConfiguration": {
                    "expression": "{'data': {'step2': 'ready'}}"
                }
            }]
        }
    });

    assert_eq!(
        post_json(
            &router,
            "/apis/admissionregistration.k8s.io/v1/mutatingadmissionpolicies",
            policy_a
        )
        .await
        .0,
        StatusCode::CREATED
    );
    assert_eq!(
        post_json(
            &router,
            "/apis/admissionregistration.k8s.io/v1/mutatingadmissionpolicies",
            policy_b
        )
        .await
        .0,
        StatusCode::CREATED
    );

    for (bname, pname) in [
        ("a-reinvoke-binding", "a-reinvoke-policy"),
        ("b-second-binding", "b-second-policy"),
    ] {
        let binding = json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "MutatingAdmissionPolicyBinding",
            "metadata": { "name": bname },
            "spec": { "policyName": pname }
        });
        assert_eq!(
            post_json(
                &router,
                "/apis/admissionregistration.k8s.io/v1/mutatingadmissionpolicybindings",
                binding
            )
            .await
            .0,
            StatusCode::CREATED
        );
    }

    let cm = json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": { "name": "reinvoke-cm", "namespace": "default" },
        "data": { "orig": "1" }
    });
    let (s, created_cm) = post_json(&router, "/api/v1/namespaces/default/configmaps", cm).await;
    assert_eq!(s, StatusCode::CREATED, "resp: {}", created_cm);
    assert_eq!(created_cm["data"]["step2"], "ready");
    assert_eq!(created_cm["data"]["step1"], "reinvoked");

    // Add a broken policy with failurePolicy=Ignore and verify ConfigMap creation still succeeds
    let ignored_policy = json!({
        "apiVersion": "admissionregistration.k8s.io/v1",
        "kind": "MutatingAdmissionPolicy",
        "metadata": { "name": "c-broken-policy" },
        "spec": {
            "failurePolicy": "Ignore",
            "matchConstraints": {
                "resourceRules": [{
                    "apiGroups": [""],
                    "apiVersions": ["v1"],
                    "operations": ["CREATE"],
                    "resources": ["configmaps"]
                }]
            },
            "mutations": [{
                "patchType": "ApplyConfiguration",
                "applyConfiguration": {
                    "expression": "object.nonexistent.field.boom"
                }
            }]
        }
    });
    assert_eq!(
        post_json(
            &router,
            "/apis/admissionregistration.k8s.io/v1/mutatingadmissionpolicies",
            ignored_policy
        )
        .await
        .0,
        StatusCode::CREATED
    );
    assert_eq!(
        post_json(
            &router,
            "/apis/admissionregistration.k8s.io/v1/mutatingadmissionpolicybindings",
            json!({
                "apiVersion": "admissionregistration.k8s.io/v1",
                "kind": "MutatingAdmissionPolicyBinding",
                "metadata": { "name": "c-broken-binding" },
                "spec": { "policyName": "c-broken-policy" }
            })
        )
        .await
        .0,
        StatusCode::CREATED
    );

    let cm_ignored = json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": { "name": "ignored-err-cm", "namespace": "default" },
        "data": { "orig": "1" }
    });
    let (s, resp) = post_json(&router, "/api/v1/namespaces/default/configmaps", cm_ignored).await;
    assert_eq!(s, StatusCode::CREATED, "resp: {}", resp);

    // Switch c-broken-policy to failurePolicy=Fail and verify ConfigMap creation is rejected
    let (s, _) = patch_merge(
        &router,
        "/apis/admissionregistration.k8s.io/v1/mutatingadmissionpolicies/c-broken-policy",
        json!({ "spec": { "failurePolicy": "Fail" } }),
    )
    .await;
    assert_eq!(s, StatusCode::OK);

    let cm2 = json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": { "name": "blocked-cm", "namespace": "default" },
        "data": { "orig": "1" }
    });
    let (s, err_resp) = post_json(&router, "/api/v1/namespaces/default/configmaps", cm2).await;
    assert_eq!(s, StatusCode::FORBIDDEN, "resp: {}", err_resp);
}

#[tokio::test]
async fn test_mutating_admission_policy_mutates_deployments() {
    let (router, storage) = setup();

    let ns_name = "mutating-admission-policy-e2e";
    // Create namespace WITHOUT manually setting kubernetes.io/metadata.name to verify automatic fallback
    let ns = Namespace::new(ns_name);
    storage
        .create(&build_key("namespaces", None, ns_name), &ns)
        .await
        .unwrap();

    // Policy 1: ApplyConfiguration adding annotations + replicas + sidecar container
    let policy_apply = json!({
        "apiVersion": "admissionregistration.k8s.io/v1",
        "kind": "MutatingAdmissionPolicy",
        "metadata": { "name": "a-mutate-deployment-apply" },
        "spec": {
            "failurePolicy": "Fail",
            "reinvocationPolicy": "Never",
            "matchConstraints": {
                "resourceRules": [{
                    "apiGroups": ["apps"],
                    "apiVersions": ["v1"],
                    "operations": ["CREATE", "UPDATE"],
                    "resources": ["deployments"]
                }]
            },
            "mutations": [{
                "patchType": "ApplyConfiguration",
                "applyConfiguration": {
                    "expression": r#"
                        Object{
                            metadata: Object.metadata{
                                annotations: {
                                    "mutated-by": "apply-config"
                                }
                            },
                            spec: Object.spec{
                                replicas: 2,
                                template: Object.spec.template{
                                    spec: Object.spec.template.spec{
                                        containers: [
                                            Object.spec.template.spec.containers{
                                                name: "sidecar",
                                                image: "busybox:latest"
                                            }
                                        ]
                                    }
                                }
                            }
                        }
                    "#
                }
            }]
        }
    });
    assert_eq!(
        post_json(
            &router,
            "/apis/admissionregistration.k8s.io/v1/mutatingadmissionpolicies",
            policy_apply
        )
        .await
        .0,
        StatusCode::CREATED
    );

    let binding_apply = json!({
        "apiVersion": "admissionregistration.k8s.io/v1",
        "kind": "MutatingAdmissionPolicyBinding",
        "metadata": { "name": "a-mutate-deployment-apply-binding" },
        "spec": {
            "policyName": "a-mutate-deployment-apply",
            "matchResources": {
                "namespaceSelector": {
                    "matchLabels": {
                        "kubernetes.io/metadata.name": ns_name
                    }
                }
            }
        }
    });
    assert_eq!(
        post_json(
            &router,
            "/apis/admissionregistration.k8s.io/v1/mutatingadmissionpolicybindings",
            binding_apply
        )
        .await
        .0,
        StatusCode::CREATED
    );

    // Policy 2: JSONPatch adding a slash-containing annotation key via jsonPatch.escapeKey
    let policy_json_patch = json!({
        "apiVersion": "admissionregistration.k8s.io/v1",
        "kind": "MutatingAdmissionPolicy",
        "metadata": { "name": "b-mutate-deployment-annotations" },
        "spec": {
            "failurePolicy": "Fail",
            "reinvocationPolicy": "Never",
            "matchConstraints": {
                "resourceRules": [{
                    "apiGroups": ["apps"],
                    "apiVersions": ["v1"],
                    "operations": ["CREATE", "UPDATE"],
                    "resources": ["deployments"]
                }]
            },
            "mutations": [{
                "patchType": "JSONPatch",
                "jsonPatch": {
                    "expression": r#"
                        !has(object.metadata.annotations) ? [
                            JSONPatch{
                                op: "add",
                                path: "/metadata/annotations",
                                value: {"example.com/mutated": "yes"}
                            }
                        ] : [
                            JSONPatch{
                                op: "add",
                                path: "/metadata/annotations/" + jsonPatch.escapeKey("example.com/mutated"),
                                value: "yes"
                            }
                        ]
                    "#
                }
            }]
        }
    });
    assert_eq!(
        post_json(
            &router,
            "/apis/admissionregistration.k8s.io/v1/mutatingadmissionpolicies",
            policy_json_patch
        )
        .await
        .0,
        StatusCode::CREATED
    );

    let binding_json_patch = json!({
        "apiVersion": "admissionregistration.k8s.io/v1",
        "kind": "MutatingAdmissionPolicyBinding",
        "metadata": { "name": "b-mutate-deployment-annotations-binding" },
        "spec": {
            "policyName": "b-mutate-deployment-annotations",
            "matchResources": {
                "namespaceSelector": {
                    "matchLabels": {
                        "kubernetes.io/metadata.name": ns_name
                    }
                }
            }
        }
    });
    assert_eq!(
        post_json(
            &router,
            "/apis/admissionregistration.k8s.io/v1/mutatingadmissionpolicybindings",
            binding_json_patch
        )
        .await
        .0,
        StatusCode::CREATED
    );

    let marker_deploy = json!({
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {
            "name": "marker-deployment",
            "namespace": ns_name
        },
        "spec": {
            "replicas": 1,
            "selector": { "matchLabels": { "app": "marker" } },
            "template": {
                "metadata": { "labels": { "app": "marker" } },
                "spec": {
                    "containers": [{
                        "name": "main",
                        "image": "registry.k8s.io/pause:3.10"
                    }]
                }
            }
        }
    });

    // Dry-run create returns mutated deployment without persisting it
    let (s, dry_created) = post_json(
        &router,
        &format!(
            "/apis/apps/v1/namespaces/{}/deployments?dryRun=All",
            ns_name
        ),
        marker_deploy.clone(),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED, "resp: {}", dry_created);
    assert_eq!(
        dry_created["metadata"]["annotations"]["mutated-by"],
        "apply-config"
    );
    assert_eq!(
        dry_created["metadata"]["annotations"]["example.com/mutated"],
        "yes"
    );
    assert_eq!(dry_created["spec"]["replicas"], 2);
    let containers = dry_created["spec"]["template"]["spec"]["containers"]
        .as_array()
        .unwrap();
    assert_eq!(containers.len(), 2, "must preserve main + inject sidecar");

    // Real create persists mutated deployment
    let (s, created) = post_json(
        &router,
        &format!("/apis/apps/v1/namespaces/{}/deployments", ns_name),
        marker_deploy,
    )
    .await;
    assert_eq!(s, StatusCode::CREATED, "resp: {}", created);
    assert_eq!(
        created["metadata"]["annotations"]["mutated-by"],
        "apply-config"
    );
    assert_eq!(
        created["metadata"]["annotations"]["example.com/mutated"],
        "yes"
    );
    assert_eq!(created["spec"]["replicas"], 2);
    let persisted_containers = created["spec"]["template"]["spec"]["containers"]
        .as_array()
        .unwrap();
    assert_eq!(persisted_containers.len(), 2);
    assert_eq!(persisted_containers[0]["name"], "main");
    assert_eq!(persisted_containers[1]["name"], "sidecar");

    // Update also applies MutatingAdmissionPolicy
    let mut updated_req = created.clone();
    updated_req["spec"]["replicas"] = json!(5);
    updated_req["metadata"]["annotations"]
        .as_object_mut()
        .unwrap()
        .remove("example.com/mutated");
    let (s, updated) = put_json(
        &router,
        &format!(
            "/apis/apps/v1/namespaces/{}/deployments/marker-deployment",
            ns_name
        ),
        updated_req,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "resp: {}", updated);
    assert_eq!(updated["spec"]["replicas"], 2);
    assert_eq!(
        updated["metadata"]["annotations"]["example.com/mutated"],
        "yes"
    );
}

#[tokio::test]
async fn test_mutating_admission_policy_mutates_pods() {
    let (router, storage) = setup();

    let ns_name = "pod-map-test";
    let ns = Namespace::new(ns_name);
    storage
        .create(&build_key("namespaces", None, ns_name), &ns)
        .await
        .unwrap();

    // Parameter ConfigMap referenced via paramRef
    let param_cm = json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": { "name": "pod-defaults", "namespace": ns_name },
        "data": { "owner": "sre" }
    });
    assert_eq!(
        post_json(
            &router,
            &format!("/api/v1/namespaces/{}/configmaps", ns_name),
            param_cm
        )
        .await
        .0,
        StatusCode::CREATED
    );

    let policy = json!({
        "apiVersion": "admissionregistration.k8s.io/v1",
        "kind": "MutatingAdmissionPolicy",
        "metadata": { "name": "mutate-pods-with-params" },
        "spec": {
            "paramKind": { "apiVersion": "v1", "kind": "ConfigMap" },
            "failurePolicy": "Fail",
            "reinvocationPolicy": "Never",
            "matchConstraints": {
                "resourceRules": [{
                    "apiGroups": [""],
                    "apiVersions": ["v1"],
                    "operations": ["CREATE", "UPDATE"],
                    "resources": ["pods"]
                }]
            },
            "matchConditions": [{
                "name": "not-exempt",
                "expression": "!has(object.metadata.labels) || !('skip-mutation' in object.metadata.labels)"
            }],
            "mutations": [{
                "patchType": "ApplyConfiguration",
                "applyConfiguration": {
                    "expression": "Object{metadata: Object.metadata{labels: {'owner': params.data.owner}}}"
                }
            }]
        }
    });
    assert_eq!(
        post_json(
            &router,
            "/apis/admissionregistration.k8s.io/v1/mutatingadmissionpolicies",
            policy
        )
        .await
        .0,
        StatusCode::CREATED
    );

    let binding = json!({
        "apiVersion": "admissionregistration.k8s.io/v1",
        "kind": "MutatingAdmissionPolicyBinding",
        "metadata": { "name": "mutate-pods-with-params-binding" },
        "spec": {
            "policyName": "mutate-pods-with-params",
            "paramRef": {
                "name": "pod-defaults",
                "namespace": ns_name
            }
        }
    });
    assert_eq!(
        post_json(
            &router,
            "/apis/admissionregistration.k8s.io/v1/mutatingadmissionpolicybindings",
            binding
        )
        .await
        .0,
        StatusCode::CREATED
    );

    // Matching pod gets mutated on CREATE
    let pod = json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": { "name": "demo-pod", "namespace": ns_name },
        "spec": {
            "containers": [{ "name": "app", "image": "registry.k8s.io/pause:3.10" }]
        }
    });
    let (s, created_pod) = post_json(
        &router,
        &format!("/api/v1/namespaces/{}/pods", ns_name),
        pod,
    )
    .await;
    assert_eq!(s, StatusCode::CREATED, "resp: {}", created_pod);
    assert_eq!(created_pod["metadata"]["labels"]["owner"], "sre");

    // Exempt pod (matchCondition returns false) is NOT mutated
    let exempt_pod = json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": "exempt-pod",
            "namespace": ns_name,
            "labels": { "skip-mutation": "true" }
        },
        "spec": {
            "containers": [{ "name": "app", "image": "registry.k8s.io/pause:3.10" }]
        }
    });
    let (s, created_exempt) = post_json(
        &router,
        &format!("/api/v1/namespaces/{}/pods", ns_name),
        exempt_pod,
    )
    .await;
    assert_eq!(s, StatusCode::CREATED, "resp: {}", created_exempt);
    assert!(created_exempt["metadata"]["labels"]["owner"].is_null());
}

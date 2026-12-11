use axum::{
    body::Body,
    http::{Method, Request, StatusCode},
    Router,
};
use futures::StreamExt;
use rusternetes_api_server::{router::build_router, state::ApiServerState};
use rusternetes_common::{
    auth::TokenManager,
    authz::AlwaysAllowAuthorizer,
    observability::MetricsRegistry,
    resources::Namespace,
    types::{ObjectMeta, TypeMeta},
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

async fn patch_with_ct(
    router: &Router,
    path: &str,
    content_type: &str,
    body: Value,
) -> (StatusCode, Value) {
    send(
        router,
        Method::PATCH,
        path,
        "application/json",
        content_type,
        Some(body),
    )
    .await
}

#[tokio::test]
async fn test_certificates_137_discovery_endpoints() {
    let (router, _) = setup();

    let (status, apis) = get_json(&router, "/apis").await;
    assert_eq!(status, StatusCode::OK);
    let cert_group = apis["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["name"] == "certificates.k8s.io")
        .expect("certificates.k8s.io group missing in /apis");
    assert_eq!(
        cert_group["preferredVersion"]["groupVersion"],
        "certificates.k8s.io/v1"
    );
    let cert_versions: Vec<&str> = cert_group["versions"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["version"].as_str())
        .collect();
    assert_eq!(cert_versions, vec!["v1", "v1beta1"]);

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
    let agg_cert = agg["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["metadata"]["name"] == "certificates.k8s.io")
        .expect("certificates.k8s.io missing in aggregated discovery");
    let agg_versions: Vec<&str> = agg_cert["versions"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["version"].as_str())
        .collect();
    assert_eq!(agg_versions, vec!["v1", "v1beta1"]);

    let (status, group) = get_json(&router, "/apis/certificates.k8s.io").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(group["preferredVersion"]["version"], "v1");
    let group_versions: Vec<&str> = group["versions"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["version"].as_str())
        .collect();
    assert_eq!(group_versions, vec!["v1", "v1beta1"]);

    let (status, v1_resources) = get_json(&router, "/apis/certificates.k8s.io/v1").await;
    assert_eq!(status, StatusCode::OK);
    let v1_names: Vec<&str> = v1_resources["resources"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| r["name"].as_str())
        .collect();
    assert!(v1_names.contains(&"certificatesigningrequests"));
    assert!(v1_names.contains(&"clustertrustbundles"));
    assert!(v1_names.contains(&"podcertificaterequests"));
    assert!(v1_names.contains(&"podcertificaterequests/status"));

    let (status, v1beta1_resources) = get_json(&router, "/apis/certificates.k8s.io/v1beta1").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        v1beta1_resources["groupVersion"],
        "certificates.k8s.io/v1beta1"
    );
    let v1beta1_names: Vec<&str> = v1beta1_resources["resources"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| r["name"].as_str())
        .collect();
    assert!(v1beta1_names.contains(&"clustertrustbundles"));
    assert!(v1beta1_names.contains(&"podcertificaterequests"));
    assert!(v1beta1_names.contains(&"podcertificaterequests/status"));
    assert!(!v1beta1_names.contains(&"certificatesigningrequests"));
}

#[tokio::test]
async fn test_cluster_trust_bundle_crud_versions_finalizers_and_deletecollection() {
    let (router, _) = setup();

    let ctb = json!({
        "apiVersion": "certificates.k8s.io/v1",
        "kind": "ClusterTrustBundle",
        "metadata": {
            "name": "example.com:signer:root",
            "labels": { "env": "test" },
            "finalizers": ["example.com/cleanup"]
        },
        "spec": {
            "signerName": "example.com/signer",
            "trustBundle": "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"
        }
    });

    // Dry-run create does not persist
    let (status, dry_created) = post_json(
        &router,
        "/apis/certificates.k8s.io/v1/clustertrustbundles?dryRun=All",
        ctb.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "resp: {}", dry_created);
    assert_eq!(
        get_json(
            &router,
            "/apis/certificates.k8s.io/v1/clustertrustbundles/example.com:signer:root"
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );

    // Real create
    let (status, created) = post_json(
        &router,
        "/apis/certificates.k8s.io/v1/clustertrustbundles",
        ctb,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "resp: {}", created);
    assert_eq!(created["apiVersion"], "certificates.k8s.io/v1");
    assert_eq!(created["spec"]["signerName"], "example.com/signer");

    // Readable via v1beta1 and v1alpha1 aliases with version-matched apiVersion
    for version in ["v1beta1", "v1alpha1"] {
        let (status, got) = get_json(
            &router,
            &format!(
                "/apis/certificates.k8s.io/{}/clustertrustbundles/example.com:signer:root",
                version
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "version {} resp: {}", version, got);
        assert_eq!(
            got["apiVersion"],
            format!("certificates.k8s.io/{}", version)
        );
    }

    // Update via PUT
    let mut updated_body = created.clone();
    updated_body["spec"]["trustBundle"] =
        json!("-----BEGIN CERTIFICATE-----\nUPDATED\n-----END CERTIFICATE-----\n");
    let (status, updated) = put_json(
        &router,
        "/apis/certificates.k8s.io/v1/clustertrustbundles/example.com:signer:root",
        updated_body,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "resp: {}", updated);
    assert!(updated["spec"]["trustBundle"]
        .as_str()
        .unwrap()
        .contains("UPDATED"));

    // Delete with finalizer sets deletionTimestamp instead of removing immediately
    let (status, deleting) = delete_json(
        &router,
        "/apis/certificates.k8s.io/v1beta1/clustertrustbundles/example.com:signer:root",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "resp: {}", deleting);
    assert_eq!(deleting["apiVersion"], "certificates.k8s.io/v1beta1");
    assert!(deleting["metadata"]["deletionTimestamp"].is_string());

    // Remove finalizer via merge patch, then deletecollection
    let (status, cleared) = patch_with_ct(
        &router,
        "/apis/certificates.k8s.io/v1/clustertrustbundles/example.com:signer:root",
        "application/merge-patch+json",
        json!({ "metadata": { "finalizers": [] } }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "resp: {}", cleared);

    let (status, _) = delete_json(
        &router,
        "/apis/certificates.k8s.io/v1/clustertrustbundles?labelSelector=env%3Dtest",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        get_json(
            &router,
            "/apis/certificates.k8s.io/v1/clustertrustbundles/example.com:signer:root"
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn test_pod_certificate_request_crud_status_and_deletecollection() {
    let (router, _) = setup();
    let ns = "default";
    let base = format!(
        "/apis/certificates.k8s.io/v1/namespaces/{}/podcertificaterequests",
        ns
    );
    let item_url = format!("{}/pod-cert-1", base);
    let status_url = format!("{}/status", item_url);

    let pcr = json!({
        "apiVersion": "certificates.k8s.io/v1",
        "kind": "PodCertificateRequest",
        "metadata": {
            "name": "pod-cert-1",
            "namespace": ns,
            "labels": { "app": "web" }
        },
        "spec": {
            "signerName": "example.com/pod-signer",
            "podName": "app-0",
            "podUID": "pod-uid-1",
            "serviceAccountName": "default",
            "serviceAccountUID": "sa-uid-1",
            "nodeName": "node-1",
            "nodeUID": "node-uid-1",
            "maxExpirationSeconds": 3600,
            "stubPKCS10Request": "Y3Ny",
            "pkixPublicKey": "cHVibGlj",
            "proofOfPossession": "cHJvb2Y="
        }
    });

    let (status, created) = post_json(&router, &base, pcr).await;
    assert_eq!(status, StatusCode::CREATED, "resp: {}", created);
    assert_eq!(created["apiVersion"], "certificates.k8s.io/v1");
    assert_eq!(created["spec"]["podUID"], "pod-uid-1");
    assert_eq!(created["spec"]["stubPKCS10Request"], "Y3Ny");

    // Readable via v1beta1 alias
    let (status, got_beta) = get_json(
        &router,
        "/apis/certificates.k8s.io/v1beta1/namespaces/default/podcertificaterequests/pod-cert-1",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "resp: {}", got_beta);
    assert_eq!(got_beta["apiVersion"], "certificates.k8s.io/v1beta1");

    // PUT /status
    let mut status_update = created.clone();
    status_update["status"] = json!({
        "certificateChain": "-----BEGIN CERTIFICATE-----\nLEAF\n-----END CERTIFICATE-----\n",
        "beginRefreshAt": "2026-12-01T16:00:00Z",
        "notBefore": "2026-12-01T15:00:00Z",
        "notAfter": "2026-12-01T17:00:00Z",
        "conditions": [{
            "type": "Issued",
            "status": "True",
            "reason": "Issued"
        }]
    });
    let (status, updated) = put_json(&router, &status_url, status_update).await;
    assert_eq!(status, StatusCode::OK, "resp: {}", updated);
    assert!(updated["status"]["certificateChain"]
        .as_str()
        .unwrap()
        .contains("LEAF"));
    assert_eq!(updated["status"]["beginRefreshAt"], "2026-12-01T16:00:00Z");

    // GET /status
    let (status, got_status) = get_json(&router, &status_url).await;
    assert_eq!(status, StatusCode::OK, "resp: {}", got_status);
    assert_eq!(got_status["status"]["conditions"][0]["type"], "Issued");

    // PATCH /status (strategic merge patch) preserves spec and updates status
    let (status, patched_status) = patch_with_ct(
        &router,
        &status_url,
        "application/strategic-merge-patch+json",
        json!({
            "apiVersion": "certificates.k8s.io/v1",
            "kind": "PodCertificateRequest",
            "metadata": { "name": "pod-cert-1", "namespace": ns },
            "status": {
                "conditions": [{
                    "type": "Issued",
                    "status": "True",
                    "reason": "Reissued",
                    "message": "Issued by signer",
                    "lastTransitionTime": "2026-12-01T17:19:52Z"
                }]
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "resp: {}", patched_status);
    assert_eq!(patched_status["spec"]["podUID"], "pod-uid-1");
    assert_eq!(
        patched_status["status"]["conditions"][0]["reason"],
        "Reissued"
    );

    // Cluster-wide and namespaced list with labelSelector
    let (status, all_list) = get_json(
        &router,
        "/apis/certificates.k8s.io/v1/podcertificaterequests?labelSelector=app%3Dweb",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(all_list["items"].as_array().unwrap().len(), 1);

    // DeleteCollection with labelSelector
    let (status, _) = delete_json(&router, &format!("{}?labelSelector=app%3Dweb", base)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(get_json(&router, &item_url).await.0, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn test_certificate_lists_populate_resource_version_when_empty() {
    let (router, _) = setup();

    let endpoints = [
        "/apis/certificates.k8s.io/v1/clustertrustbundles",
        "/apis/certificates.k8s.io/v1beta1/clustertrustbundles",
        "/apis/certificates.k8s.io/v1/namespaces/default/podcertificaterequests",
        "/apis/certificates.k8s.io/v1beta1/namespaces/default/podcertificaterequests",
        "/apis/certificates.k8s.io/v1/podcertificaterequests",
        "/apis/certificates.k8s.io/v1beta1/podcertificaterequests",
    ];

    for path in endpoints {
        let (status, list) = get_json(&router, path).await;
        assert_eq!(status, StatusCode::OK, "path {} failed: {}", path, list);
        assert_eq!(
            list["items"].as_array().map(Vec::len),
            Some(0),
            "expected empty list for {}",
            path
        );
        let rv = list["metadata"]["resourceVersion"]
            .as_str()
            .unwrap_or_default();
        assert!(
            !rv.is_empty(),
            "empty list for {} must populate metadata.resourceVersion, got: {}",
            path,
            list
        );
    }
}

#[tokio::test]
async fn test_certificate_watch_streams_added_events() {
    let (router, _) = setup();

    // Verify list resourceVersion -> follow-up watch catches subsequent create
    let (_, initial_list) =
        get_json(&router, "/apis/certificates.k8s.io/v1/clustertrustbundles").await;
    let rv = initial_list["metadata"]["resourceVersion"]
        .as_str()
        .unwrap()
        .to_string();

    let watch_req = Request::builder()
        .method(Method::GET)
        .uri(format!(
            "/apis/certificates.k8s.io/v1/watch/clustertrustbundles?resourceVersion={}",
            rv
        ))
        .header("accept", "application/json")
        .body(Body::empty())
        .unwrap();

    let resp = router.clone().oneshot(watch_req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let router_for_create = router.clone();
    let create_task = tokio::spawn(async move {
        let (status, created) = post_json(
            &router_for_create,
            "/apis/certificates.k8s.io/v1/clustertrustbundles",
            json!({
                "apiVersion": "certificates.k8s.io/v1",
                "kind": "ClusterTrustBundle",
                "metadata": { "name": "example.com:watch:root" },
                "spec": {
                    "signerName": "example.com/watch",
                    "trustBundle": "-----BEGIN CERTIFICATE-----\nWATCH\n-----END CERTIFICATE-----\n"
                }
            }),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "resp: {}", created);
    });

    let mut body_stream = resp.into_body().into_data_stream();
    let chunk = tokio::time::timeout(std::time::Duration::from_secs(3), body_stream.next())
        .await
        .expect("timed out waiting for ClusterTrustBundle watch event")
        .expect("watch stream ended early")
        .expect("watch chunk error");
    create_task.await.unwrap();

    let event: Value = serde_json::from_slice(&chunk).unwrap();
    assert_eq!(event["type"], "ADDED");
    assert_eq!(event["object"]["kind"], "ClusterTrustBundle");
    assert_eq!(
        event["object"]["metadata"]["name"],
        "example.com:watch:root"
    );
}

#[tokio::test]
async fn test_pod_certificate_and_trust_bundle_projection_validation() {
    let (router, storage) = setup();

    // Seed default namespace for pod creation
    let ns = Namespace {
        type_meta: TypeMeta {
            kind: "Namespace".to_string(),
            api_version: "v1".to_string(),
        },
        metadata: ObjectMeta::new("default"),
        spec: None,
        status: None,
    };
    storage
        .create(&build_key("namespaces", None, "default"), &ns)
        .await
        .unwrap();

    // Valid pod with both podCertificate (defaulting maxExpirationSeconds) and clusterTrustBundle
    let valid_pod = json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": { "name": "cert-pod", "namespace": "default" },
        "spec": {
            "containers": [{ "name": "app", "image": "registry.fedoraproject.org/fedora-minimal:41" }],
            "volumes": [{
                "name": "tls",
                "projected": {
                    "sources": [
                        {
                            "podCertificate": {
                                "signerName": "example.com/pod-signer",
                                "keyType": "ED25519",
                                "credentialBundlePath": "bundle.pem"
                            }
                        },
                        {
                            "clusterTrustBundle": {
                                "signerName": "example.com/pod-signer",
                                "labelSelector": {},
                                "path": "ca.pem"
                            }
                        }
                    ]
                }
            }]
        }
    });
    let (status, created_pod) =
        post_json(&router, "/api/v1/namespaces/default/pods", valid_pod).await;
    assert_eq!(status, StatusCode::CREATED, "resp: {}", created_pod);
    assert_eq!(
        created_pod["spec"]["volumes"][0]["projected"]["sources"][0]["podCertificate"]
            ["maxExpirationSeconds"],
        86_400
    );

    // Invalid maxExpirationSeconds (< 3600) is rejected with 422
    let invalid_pod = json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": { "name": "bad-cert-pod", "namespace": "default" },
        "spec": {
            "containers": [{ "name": "app", "image": "registry.fedoraproject.org/fedora-minimal:41" }],
            "volumes": [{
                "name": "tls",
                "projected": {
                    "sources": [{
                        "podCertificate": {
                            "signerName": "example.com/pod-signer",
                            "keyType": "ECDSAP256",
                            "credentialBundlePath": "bundle.pem",
                            "maxExpirationSeconds": 3599
                        }
                    }]
                }
            }]
        }
    });
    let (status, err_resp) =
        post_json(&router, "/api/v1/namespaces/default/pods", invalid_pod).await;
    assert_eq!(
        status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "resp: {}",
        err_resp
    );
}

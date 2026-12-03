use base64::Engine;
use rusternetes::manifests::{
    load_manifests_from_dirs, run_manifest_applier, sort_manifests, ApplySummary,
    ManifestApplierConfig,
};
use rusternetes_api_server::ApiServerConfig;
use rusternetes_storage::{MemoryStorage, Storage, StorageBackend};
use serde_json::Value;
use std::fs;
use std::net::TcpListener;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

fn free_loopback_addr() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local addr").to_string()
}

async fn spawn_test_api_server() -> (String, Arc<StorageBackend>, tokio::task::JoinHandle<()>) {
    let addr = free_loopback_addr();
    let storage = Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())));

    let api_config = ApiServerConfig {
        bind_address: addr.clone(),
        tls: false,
        skip_auth: true,
        ..Default::default()
    };

    let server_storage = storage.clone();
    let handle = tokio::spawn(async move {
        let _ = rusternetes_api_server::run(server_storage, api_config).await;
    });

    (addr, storage, handle)
}

#[test]
fn raw_multidoc_yaml_sorts_namespace_before_workloads() {
    let tmp = TempDir::new().unwrap();

    // Intentionally name Deployment file BEFORE Namespace file lexicographically.
    fs::write(
        tmp.path().join("01-app.yaml"),
        r#"
# Leading comment and empty doc
---
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: web
  namespace: ordering-demo
spec:
  replicas: 1
  selector:
    matchLabels:
      app: web
  template:
    metadata:
      labels:
        app: web
    spec:
      containers:
        - name: web
          image: quay.io/fedora/python-312:latest
---
apiVersion: v1
kind: Service
metadata:
  name: web
  namespace: ordering-demo
spec:
  selector:
    app: web
  ports:
    - port: 8080
"#,
    )
    .unwrap();

    fs::write(
        tmp.path().join("99-ns.yaml"),
        r#"
apiVersion: v1
kind: ConfigMap
metadata:
  name: web-cfg
  namespace: ordering-demo
data:
  mode: test
---
apiVersion: v1
kind: Namespace
metadata:
  name: ordering-demo
"#,
    )
    .unwrap();

    let mut manifests = load_manifests_from_dirs(&[tmp.path().to_path_buf()]).unwrap();
    assert_eq!(manifests.len(), 4);

    sort_manifests(&mut manifests);

    let kinds: Vec<&str> = manifests
        .iter()
        .map(|m| m.object["kind"].as_str().unwrap())
        .collect();
    assert_eq!(
        kinds,
        vec!["Namespace", "ConfigMap", "Service", "Deployment"]
    );
}

#[test]
fn kustomization_renders_generators_labels_images_and_prevents_double_scan() {
    let tmp = TempDir::new().unwrap();
    let base_dir = tmp.path().join("demo");
    let sub_dir = base_dir.join("sub");
    fs::create_dir_all(&sub_dir).unwrap();

    fs::write(
        sub_dir.join("kustomization.yaml"),
        r#"
resources:
  - namespace.yaml
"#,
    )
    .unwrap();

    fs::write(
        sub_dir.join("namespace.yaml"),
        r#"
apiVersion: v1
kind: Namespace
metadata:
  name: kust-demo
"#,
    )
    .unwrap();

    fs::write(
        base_dir.join("app.yaml"),
        r#"
apiVersion: apps/v1
kind: Deployment
metadata:
  name: counter
spec:
  replicas: 1
  selector:
    matchLabels:
      app: counter
  template:
    metadata:
      labels:
        app: counter
    spec:
      containers:
        - name: app
          image: localhost:5000/demo/counter:v1
          envFrom:
            - configMapRef:
                name: app-config
            - secretRef:
                name: app-secret
---
apiVersion: v1
kind: Service
metadata:
  name: counter
spec:
  selector:
    app: counter
  ports:
    - port: 8080
"#,
    )
    .unwrap();

    fs::write(base_dir.join("banner.txt"), "hello-airgap").unwrap();
    fs::write(base_dir.join("token.txt"), "s3cr3t-value").unwrap();

    fs::write(
        base_dir.join("kustomization.yaml"),
        r#"
namespace: kust-demo
namePrefix: edge-
nameSuffix: -v1
commonLabels:
  managed-by: rusternetes
commonAnnotations:
  rusternetes.io/source: manifests
resources:
  - sub
  - app.yaml
configMapGenerator:
  - name: app-config
    literals:
      - MODE=offline
    files:
      - banner.txt
secretGenerator:
  - name: app-secret
    literals:
      - API_KEY=topsecret
    files:
      - token=token.txt
images:
  - name: localhost:5000/demo/counter
    newName: quay.io/fedora/python-312
    digest: sha256:69f099eb11fbb6734cf2057677554ecb6af4b8293cd9b89e4b18060db6c79215
"#,
    )
    .unwrap();

    // Scan parent tmp dir: kustomization in `demo/` must NOT also raw-scan `app.yaml` or `sub/namespace.yaml`.
    let manifests = load_manifests_from_dirs(&[tmp.path().to_path_buf()]).unwrap();
    assert_eq!(
        manifests.len(),
        5,
        "expected Namespace + Deployment + Service + ConfigMap + Secret"
    );

    // Namespace keeps its own name (excluded from namePrefix/nameSuffix) and has no metadata.namespace.
    let ns = manifests
        .iter()
        .find(|m| m.object["kind"] == "Namespace")
        .unwrap();
    assert_eq!(ns.object["metadata"]["name"], "kust-demo");
    assert!(ns.object["metadata"].get("namespace").is_none());
    assert_eq!(ns.object["metadata"]["labels"]["managed-by"], "rusternetes");

    // Generated ConfigMap has deterministic hash suffix, literals + file, and namespace.
    let cm = manifests
        .iter()
        .find(|m| m.object["kind"] == "ConfigMap")
        .unwrap();
    let cm_name = cm.object["metadata"]["name"].as_str().unwrap();
    assert!(cm_name.starts_with("edge-app-config-"));
    assert!(cm_name.ends_with("-v1"));
    assert_eq!(cm.object["metadata"]["namespace"], "kust-demo");
    assert_eq!(cm.object["data"]["MODE"], "offline");
    assert_eq!(cm.object["data"]["banner.txt"], "hello-airgap");

    // Generated Secret base64-encodes literals and files.
    let secret = manifests
        .iter()
        .find(|m| m.object["kind"] == "Secret")
        .unwrap();
    let secret_name = secret.object["metadata"]["name"].as_str().unwrap();
    assert!(secret_name.starts_with("edge-app-secret-"));
    assert!(secret_name.ends_with("-v1"));
    assert_eq!(
        secret.object["data"]["API_KEY"],
        base64::engine::general_purpose::STANDARD.encode("topsecret")
    );
    assert_eq!(
        secret.object["data"]["token"],
        base64::engine::general_purpose::STANDARD.encode("s3cr3t-value")
    );

    // Deployment got namespace, prefix/suffix, commonLabels, commonAnnotations,
    // image digest override, AND rewritten configMapRef/secretRef names.
    let deploy = manifests
        .iter()
        .find(|m| m.object["kind"] == "Deployment")
        .unwrap();
    assert_eq!(deploy.object["metadata"]["name"], "edge-counter-v1");
    assert_eq!(deploy.object["metadata"]["namespace"], "kust-demo");
    assert_eq!(
        deploy.object["spec"]["selector"]["matchLabels"]["managed-by"],
        "rusternetes"
    );
    assert_eq!(
        deploy.object["spec"]["template"]["metadata"]["labels"]["managed-by"],
        "rusternetes"
    );
    assert_eq!(
        deploy.object["spec"]["template"]["metadata"]["annotations"]["rusternetes.io/source"],
        "manifests"
    );
    assert_eq!(
        deploy.object["spec"]["template"]["spec"]["containers"][0]["image"],
        "quay.io/fedora/python-312@sha256:69f099eb11fbb6734cf2057677554ecb6af4b8293cd9b89e4b18060db6c79215"
    );
    assert_eq!(
        deploy.object["spec"]["template"]["spec"]["containers"][0]["envFrom"][0]["configMapRef"]
            ["name"],
        cm_name
    );
    assert_eq!(
        deploy.object["spec"]["template"]["spec"]["containers"][0]["envFrom"][1]["secretRef"]
            ["name"],
        secret_name
    );

    // Service selector also gets commonLabels so it continues to match Pod template.
    let svc = manifests
        .iter()
        .find(|m| m.object["kind"] == "Service")
        .unwrap();
    assert_eq!(svc.object["spec"]["selector"]["managed-by"], "rusternetes");
}

#[tokio::test]
async fn missing_manifests_directory_is_silently_skipped() {
    let tmp = TempDir::new().unwrap();
    let missing = tmp.path().join("does-not-exist");

    let summary = run_manifest_applier(ManifestApplierConfig {
        manifests_dirs: vec![missing],
        bind_address: "127.0.0.1:1".to_string(),
        tls: false,
        client_ca_file: None,
        client_cert_file: None,
        client_key_file: None,
        ready_timeout: Duration::from_secs(1),
    })
    .await
    .unwrap();

    assert_eq!(summary, ApplySummary::default());
}

#[tokio::test]
async fn end_to_end_kustomize_apply_and_idempotent_reapply_preserves_clusterip_and_pvc() {
    let (addr, storage, server_handle) = spawn_test_api_server().await;
    let tmp = TempDir::new().unwrap();
    let app_dir = tmp.path().join("airgap");
    fs::create_dir_all(&app_dir).unwrap();

    // Put workload in 01-workload.yaml and namespace in 99-ns.yaml to verify
    // dependency ordering against a live API server as well.
    fs::write(
        app_dir.join("01-workload.yaml"),
        r#"
apiVersion: apps/v1
kind: Deployment
metadata:
  name: demo-counter
spec:
  replicas: 1
  selector:
    matchLabels:
      app: demo-counter
  template:
    metadata:
      labels:
        app: demo-counter
    spec:
      containers:
        - name: counter
          image: demo-image:v1
          envFrom:
            - configMapRef:
                name: demo-settings
---
apiVersion: v1
kind: Service
metadata:
  name: demo-counter
spec:
  type: ClusterIP
  selector:
    app: demo-counter
  ports:
    - name: http
      port: 8080
      targetPort: 8080
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: demo-data
spec:
  accessModes:
    - ReadWriteOnce
  resources:
    requests:
      storage: 1Gi
"#,
    )
    .unwrap();

    fs::write(
        app_dir.join("99-ns.yaml"),
        r#"
apiVersion: v1
kind: Namespace
metadata:
  name: airgap-demo
"#,
    )
    .unwrap();

    let kustomization_v1 = r#"
namespace: airgap-demo
commonLabels:
  app.kubernetes.io/part-of: airgap-test
generatorOptions:
  disableNameSuffixHash: true
configMapGenerator:
  - name: demo-settings
    literals:
      - GREETING=offline-v1
resources:
  - 01-workload.yaml
  - 99-ns.yaml
images:
  - name: demo-image
    newName: quay.io/fedora/python-312
    newTag: "3.12"
"#;
    fs::write(app_dir.join("kustomization.yaml"), kustomization_v1).unwrap();

    let config = ManifestApplierConfig {
        manifests_dirs: vec![tmp.path().to_path_buf()],
        bind_address: addr.clone(),
        tls: false,
        client_ca_file: None,
        client_cert_file: None,
        client_key_file: None,
        ready_timeout: Duration::from_secs(15),
    };

    // Pass 1: fresh apply creates all resources.
    let expected_count = 5;
    let pass1 = run_manifest_applier(config.clone()).await.unwrap();
    assert_eq!(pass1.created, expected_count);
    assert_eq!(pass1.updated, 0);
    assert_eq!(pass1.failed, 0);

    // Inspect created Service ClusterIP & UID.
    let svc_key = "/registry/services/airgap-demo/demo-counter";
    let svc_before: Value = storage.get(svc_key).await.unwrap();
    let orig_cluster_ip = svc_before["spec"]["clusterIP"]
        .as_str()
        .unwrap()
        .to_string();
    let orig_svc_uid = svc_before["metadata"]["uid"].as_str().unwrap().to_string();
    assert!(!orig_cluster_ip.is_empty());

    // Simulate a bound PVC (as controller-manager would leave it before reboot).
    let pvc_key = "/registry/persistentvolumeclaims/airgap-demo/demo-data";
    let mut pvc_bound: Value = storage.get(pvc_key).await.unwrap();
    let orig_pvc_uid = pvc_bound["metadata"]["uid"].as_str().unwrap().to_string();
    pvc_bound["spec"]["volumeName"] = Value::String("pv-persistent-123".to_string());
    pvc_bound["status"] = serde_json::json!({ "phase": "Bound" });
    storage.update(pvc_key, &pvc_bound).await.unwrap();

    // Pass 2: simulate restart with identical manifests — must be 100% idempotent.
    let pass2 = run_manifest_applier(config.clone()).await.unwrap();
    assert_eq!(pass2.created, 0);
    assert_eq!(pass2.updated, expected_count);
    assert_eq!(pass2.failed, 0);

    let svc_after: Value = storage.get(svc_key).await.unwrap();
    assert_eq!(svc_after["spec"]["clusterIP"], orig_cluster_ip);
    assert_eq!(svc_after["metadata"]["uid"], orig_svc_uid);

    let pvc_after: Value = storage.get(pvc_key).await.unwrap();
    assert_eq!(pvc_after["spec"]["volumeName"], "pv-persistent-123");
    assert_eq!(pvc_after["status"]["phase"], "Bound");
    assert_eq!(pvc_after["metadata"]["uid"], orig_pvc_uid);

    // Pass 3: update kustomization image tag & ConfigMap literal, re-apply.
    let kustomization_v2 = kustomization_v1
        .replace("GREETING=offline-v1", "GREETING=offline-v2")
        .replace("newTag: \"3.12\"", "newTag: \"3.12-updated\"");
    fs::write(app_dir.join("kustomization.yaml"), &kustomization_v2).unwrap();

    let pass3 = run_manifest_applier(config).await.unwrap();
    assert_eq!(pass3.created, 0);
    assert_eq!(pass3.updated, expected_count);
    assert_eq!(pass3.failed, 0);

    let cm_after: Value = storage
        .get("/registry/configmaps/airgap-demo/demo-settings")
        .await
        .unwrap();
    assert_eq!(cm_after["data"]["GREETING"], "offline-v2");

    let deploy_after: Value = storage
        .get("/registry/deployments/airgap-demo/demo-counter")
        .await
        .unwrap();
    assert_eq!(
        deploy_after["spec"]["template"]["spec"]["containers"][0]["image"],
        "quay.io/fedora/python-312:3.12-updated"
    );

    // ClusterIP & bound PVC still intact after update pass.
    let svc_final: Value = storage.get(svc_key).await.unwrap();
    assert_eq!(svc_final["spec"]["clusterIP"], orig_cluster_ip);
    let pvc_final: Value = storage.get(pvc_key).await.unwrap();
    assert_eq!(pvc_final["spec"]["volumeName"], "pv-persistent-123");

    server_handle.abort();
}

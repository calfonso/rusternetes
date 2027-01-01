//! The etcd backend over TLS, against a tunnr-etcd that asks for a client certificate.

use rcgen::{BasicConstraints, Certificate, CertificateParams, DnType, IsCa, KeyPair};
use rusternetes_storage::{etcd::EtcdStorage, EtcdTlsFiles, Storage};
use serde_json::{json, Value};
use tunnr_etcd::server::{serve, NodeAuthz, ServeOptions, ServeTls};

struct Ca {
    cert: Certificate,
    key: KeyPair,
}

fn ca() -> Ca {
    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let cert = params.self_signed(&key).unwrap();
    Ca { cert, key }
}

impl Ca {
    fn sign(&self, cn: &str, group: &str) -> (String, String) {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec!["127.0.0.1".into()]).unwrap();
        params.distinguished_name.push(DnType::CommonName, cn);
        params
            .distinguished_name
            .push(DnType::OrganizationName, group);
        let cert = params.signed_by(&key, &self.cert, &self.key).unwrap();
        (cert.pem(), key.serialize_pem())
    }
}

struct Served {
    dir: tempfile::TempDir,
    ca: Ca,
    addr: std::net::SocketAddr,
}

impl Served {
    async fn start() -> Self {
        rusternetes_common::tls::ensure_crypto_provider();
        let dir = tempfile::tempdir().unwrap();
        let ca = ca();
        let (cert, key) = ca.sign("etcd", "etcd");
        let store =
            tunnr_etcd::Store::open(dir.path().join("store.redb"), tunnr_etcd::Options::main())
                .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let options = ServeOptions {
            client_url: format!("https://{addr}"),
            tls: Some(ServeTls {
                cert_pem: cert.into(),
                key_pem: key.into(),
                client_ca_pem: ca.cert.pem().into(),
            }),
            node_authz: Some(NodeAuthz::default()),
            ..Default::default()
        };
        tokio::spawn(serve(store, listener, options, std::future::pending()));
        Self { dir, ca, addr }
    }

    async fn connect(
        &self,
        name: &str,
        (cert, key): (String, String),
    ) -> rusternetes_common::Result<EtcdStorage> {
        let write = |file: &str, pem: String| {
            let path = self.dir.path().join(format!("{name}-{file}"));
            std::fs::write(&path, pem).unwrap();
            path.display().to_string()
        };
        let files = EtcdTlsFiles {
            ca: write("ca.crt", self.ca.cert.pem()),
            cert: write("tls.crt", cert),
            key: write("tls.key", key),
        };
        EtcdStorage::new_tls(vec![format!("https://{}", self.addr)], &files).await
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_gets_what_its_certificate_allows() {
    let served = Served::start().await;
    let admin = served.ca.sign("apiserver", "system:masters");
    let admin = served.connect("admin", admin).await.unwrap();
    for node in ["n1", "n2"] {
        let object = json!({"kind": "Node", "metadata": {"name": node}});
        admin
            .create::<Value>(&format!("/registry/nodes/{node}"), &object)
            .await
            .unwrap();
    }
    let secret = "/registry/secrets/default/db";
    let object = json!({"kind": "Secret", "metadata": {"name": "db", "namespace": "default"}});
    admin.create::<Value>(secret, &object).await.unwrap();

    let node = served.ca.sign("system:node:n1", "system:nodes");
    let node = served.connect("n1", node).await.unwrap();
    let own: Value = node.get("/registry/nodes/n1").await.unwrap();
    node.update::<Value>("/registry/nodes/n1", &own)
        .await
        .unwrap();
    let other: Value = node.get("/registry/nodes/n2").await.unwrap();
    assert!(node
        .update::<Value>("/registry/nodes/n2", &other)
        .await
        .is_err());
    assert!(node.get::<Value>(secret).await.is_err());

    let user = served.ca.sign("jane", "developers");
    assert!(served.connect("jane", user).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_without_a_certificate_of_the_ca_is_refused() {
    let served = Served::start().await;
    let stranger = ca().sign("apiserver", "system:masters");
    assert!(served.connect("stranger", stranger).await.is_err());

    let plain = vec![format!("http://{}", served.addr)];
    assert!(EtcdStorage::new(plain).await.is_err());
}

#[tokio::test]
async fn a_plaintext_endpoint_is_refused() {
    let files = EtcdTlsFiles {
        ca: "ca.crt".into(),
        cert: "tls.crt".into(),
        key: "tls.key".into(),
    };
    let endpoints = vec![
        "https://10.0.0.1:2379".into(),
        "http://10.0.0.2:2379".into(),
    ];
    let error = EtcdStorage::new_tls(endpoints, &files).await.err().unwrap();
    assert!(error.to_string().contains("http://10.0.0.2:2379"));
}

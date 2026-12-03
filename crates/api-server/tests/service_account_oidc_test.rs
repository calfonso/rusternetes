#[path = "support/tls.rs"]
mod tls_fixtures;

use axum_server::tls_rustls::RustlsConfig;
use jsonwebtoken::{decode, decode_header, jwk::JwkSet, Algorithm, DecodingKey, Validation};
use rusternetes_api_server::{
    middleware::ClientIdentityAcceptor, router::build_router, state::ApiServerState,
};
use rusternetes_common::{
    auth::{ServiceAccountClaims, TokenManager, SERVICE_ACCOUNT_ISSUER},
    authz::AlwaysAllowAuthorizer,
    observability::MetricsRegistry,
    resources::ServiceAccount,
    tls::FrontProxyIdentity,
};
use rusternetes_storage::{Storage, StorageBackend};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};

#[tokio::test]
async fn bearer_only_https_client_discovers_and_verifies_service_account_token() {
    let storage = Arc::new(StorageBackend::new_memory());
    let mut account = ServiceAccount::new("test", "default");
    account.metadata.ensure_uid();
    storage
        .create("/registry/serviceaccounts/default/test", &account)
        .await
        .unwrap();

    let key = rcgen::KeyPair::generate().unwrap().serialize_pem();
    let manager = Arc::new(TokenManager::new_es256(key.as_bytes()).unwrap());
    let initial_token = manager
        .generate_token(ServiceAccountClaims::new(
            "test".into(),
            "default".into(),
            account.metadata.uid.clone(),
            1,
        ))
        .unwrap();
    let state = Arc::new(
        ApiServerState::new(
            storage,
            manager,
            Arc::new(AlwaysAllowAuthorizer),
            Arc::new(MetricsRegistry::new()),
            true,
        )
        .with_tls_credentials_required(true),
    );
    let router = build_router(state, None);

    let (tls, server_ca) = tls_fixtures::server_tls("127.0.0.1");
    let trusted_client = FrontProxyIdentity::generate().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let client_ca = dir.path().join("client-ca.pem");
    std::fs::write(&client_ca, &trusted_client.ca_pem).unwrap();
    let config = tls
        .into_mtls_server_config(client_ca.to_str().unwrap())
        .unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(
        axum_server::from_tcp(listener)
            .acceptor(ClientIdentityAcceptor::new(RustlsConfig::from_config(
                config,
            )))
            .serve(router.into_make_service()),
    );
    let client_builder = || {
        reqwest::Client::builder()
            .use_rustls_tls()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .add_root_certificate(reqwest::Certificate::from_pem(server_ca.as_bytes()).unwrap())
    };
    let client = client_builder().build().unwrap();

    let base = format!("https://{addr}");
    let review = format!("{base}/apis/authentication.k8s.io/v1/selfsubjectreviews");
    let review_body =
        json!({"apiVersion": "authentication.k8s.io/v1", "kind": "SelfSubjectReview"});
    let rejected = client
        .post(&review)
        .json(&review_body)
        .header("x-remote-user", "not-a-verified-client")
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), 401);

    let mtls_client = client_builder()
        .identity(reqwest::Identity::from_pem(trusted_client.identity_pem.as_bytes()).unwrap())
        .build()
        .unwrap();
    let accepted: Value = mtls_client
        .post(&review)
        .json(&review_body)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        accepted["status"]["userInfo"]["username"],
        FrontProxyIdentity::COMMON_NAME
    );

    let response: Value = client
        .post(format!(
            "{base}/api/v1/namespaces/default/serviceaccounts/test/token"
        ))
        .bearer_auth(initial_token)
        .json(
            &json!({"apiVersion":"authentication.k8s.io/v1","kind":"TokenRequest",
            "metadata":{"name":"test"},
            "spec":{"audiences":["oidc-test"],"expirationSeconds":600}}),
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let token = response["status"]["token"].as_str().unwrap();
    let wrong_audience = client
        .post(&review)
        .bearer_auth(token)
        .json(&review_body)
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_audience.status(), 401);
    let discovery: Value = client
        .get(format!("{base}/.well-known/openid-configuration"))
        .bearer_auth(token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(discovery["issuer"], SERVICE_ACCOUNT_ISSUER);
    assert_eq!(
        discovery["jwks_uri"],
        format!("{SERVICE_ACCOUNT_ISSUER}/openid/v1/jwks")
    );
    assert_eq!(
        discovery["id_token_signing_alg_values_supported"],
        json!(["ES256"])
    );

    let jwks: JwkSet = client
        .get(format!("{base}/openid/v1/jwks"))
        .bearer_auth(token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let header = decode_header(token).unwrap();
    assert_eq!(header.alg, Algorithm::ES256);
    let public_key =
        DecodingKey::from_jwk(jwks.find(header.kid.as_deref().unwrap()).unwrap()).unwrap();
    let mut validation = Validation::new(Algorithm::ES256);
    validation.set_issuer(&[SERVICE_ACCOUNT_ISSUER]);
    validation.set_audience(&["oidc-test"]);
    let claims = decode::<ServiceAccountClaims>(token, &public_key, &validation)
        .unwrap()
        .claims;

    assert_eq!(claims.sub, "system:serviceaccount:default:test");
    assert_eq!(claims.exp - claims.iat, 600);
    assert_eq!(claims.kubernetes.unwrap().svcacct.uid, account.metadata.uid);
    server.abort();
}

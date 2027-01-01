//! The node server over mutual TLS. Whoever reaches it can run commands in
//! every pod of the node, so it takes only client certificates of the group
//! `system:masters`, which may do everything in the cluster already.

use std::sync::Arc;

use anyhow::{Context, Result};
use rustls::client::danger::HandshakeSignatureValid;
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::server::WebPkiClientVerifier;
use rustls::{DigitallySignedStruct, DistinguishedName, SignatureScheme};

const ADMIN_GROUP: &str = "system:masters";

/// The TLS of the node server, read from its files.
#[derive(Clone, Debug)]
pub struct ServingTls(Arc<rustls::ServerConfig>);

impl ServingTls {
    /// The certificate and key to serve, and the CA of its clients, in PEM.
    pub fn from_files(cert: &str, key: &str, client_ca: &str) -> Result<Self> {
        rusternetes_common::tls::ensure_crypto_provider();
        let mut roots = rustls::RootCertStore::empty();
        for ca in certificates(client_ca)? {
            roots.add(ca).with_context(|| client_ca.to_string())?;
        }
        let verifier = WebPkiClientVerifier::builder(Arc::new(roots)).build()?;
        let key = PrivateKeyDer::from_pem_file(key).with_context(|| key.to_string())?;
        let mut config = rustls::ServerConfig::builder()
            .with_client_cert_verifier(Arc::new(AdminsOnly(verifier)))
            .with_single_cert(certificates(cert)?, key)?;
        // WebSocket needs HTTP/1.1
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(Self(Arc::new(config)))
    }
}

impl From<ServingTls> for axum_server::tls_rustls::RustlsConfig {
    fn from(tls: ServingTls) -> Self {
        Self::from_config(tls.0)
    }
}

fn certificates(path: &str) -> Result<Vec<CertificateDer<'static>>> {
    CertificateDer::pem_file_iter(path)
        .and_then(|certs| certs.collect())
        .with_context(|| path.to_string())
}

fn is_admin(certificate: &[u8]) -> bool {
    x509_parser::parse_x509_certificate(certificate).is_ok_and(|(_, c)| {
        c.subject()
            .iter_organization()
            .any(|o| o.as_str() == Ok(ADMIN_GROUP))
    })
}

/// The check of the client CA, then the group.
#[derive(Debug)]
struct AdminsOnly(Arc<dyn ClientCertVerifier>);

impl ClientCertVerifier for AdminsOnly {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        self.0.root_hint_subjects()
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        let verified = self.0.verify_client_cert(end_entity, intermediates, now)?;
        if is_admin(end_entity) {
            Ok(verified)
        } else {
            Err(rustls::CertificateError::ApplicationVerificationFailure.into())
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

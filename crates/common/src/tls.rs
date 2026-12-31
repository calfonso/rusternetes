use crate::keys::{self, KeyPair};
use anyhow::{Context, Result};
use rcgen::{CertificateParams, DistinguishedName, DnType, Ia5String, SanType};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::str::FromStr;
use std::sync::Arc;

fn install_crypto_provider() {
    use rustls::crypto::CryptoProvider;
    #[cfg(not(feature = "rustcrypto"))]
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    #[cfg(feature = "rustcrypto")]
    let provider = rustls_rustcrypto::provider();
    let _ = CryptoProvider::install_default(provider);
    // With two backends built in, jsonwebtoken picks none and panics.
    #[cfg(feature = "rustcrypto")]
    let _ = jsonwebtoken::crypto::rust_crypto::DEFAULT_PROVIDER.install_default();
}

static CRYPTO_INIT: std::sync::Once = std::sync::Once::new();

/// Install the crypto of this build for TLS, HTTP clients and tokens. Call it
/// first in `main`: an HTTP client made before it takes another one.
pub fn ensure_crypto_provider() {
    CRYPTO_INIT.call_once(install_crypto_provider);
}

/// TLS certificate configuration
pub struct TlsConfig {
    pub cert: Vec<CertificateDer<'static>>,
    pub key: PrivateKeyDer<'static>,
    pub cert_pem: Option<String>, // PEM-encoded certificate for distribution to clients
}

impl TlsConfig {
    /// Generate a self-signed certificate for development/testing
    pub fn generate_self_signed(common_name: &str, subject_alt_names: Vec<String>) -> Result<Self> {
        ensure_crypto_provider();
        let mut params = CertificateParams::default();

        // Set certificate validity (10 years for development/testing)
        // Valid from 2024 to 2034
        params.not_before = rcgen::date_time_ymd(2024, 1, 1);
        params.not_after = rcgen::date_time_ymd(2034, 12, 31);

        // Mark this as a CA certificate so it can be trusted as a root CA
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);

        // Set distinguished name
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, common_name);
        dn.push(DnType::OrganizationName, "Rusternetes");
        dn.push(DnType::CountryName, "US");
        params.distinguished_name = dn;

        // Add subject alternative names (SANs)
        for san in subject_alt_names {
            if san.parse::<std::net::IpAddr>().is_ok() {
                params
                    .subject_alt_names
                    .push(SanType::IpAddress(san.parse()?));
            } else {
                params
                    .subject_alt_names
                    .push(SanType::DnsName(Ia5String::from_str(&san)?));
            }
        }

        // Generate certificate
        let key_pair = KeyPair::generate()?;
        keys::identify(&mut params, &key_pair);
        let cert = params.self_signed(&key_pair)?;
        let cert_pem = cert.pem();
        let key_pem = key_pair.serialize_pem();

        // Parse to rustls types
        let cert_der = rustls_pemfile::certs(&mut cert_pem.as_bytes())
            .collect::<std::result::Result<Vec<_>, _>>()
            .context("Failed to parse certificate")?;

        let key_der = rustls_pemfile::private_key(&mut key_pem.as_bytes())
            .context("Failed to read private key")?
            .ok_or_else(|| anyhow::anyhow!("Failed to parse private key"))?;

        Ok(TlsConfig {
            cert: cert_der,
            key: key_der,
            cert_pem: Some(cert_pem),
        })
    }

    /// Load certificate and key from PEM files
    pub fn from_pem_files(cert_path: &str, key_path: &str) -> Result<Self> {
        ensure_crypto_provider();
        let cert_pem = std::fs::read(cert_path).context("Failed to read certificate file")?;
        let key_pem = std::fs::read(key_path).context("Failed to read key file")?;

        let cert_der = rustls_pemfile::certs(&mut cert_pem.as_slice())
            .collect::<std::result::Result<Vec<_>, _>>()
            .context("Failed to parse certificate")?;

        let key_der = rustls_pemfile::private_key(&mut key_pem.as_slice())
            .context("Failed to read private key")?
            .ok_or_else(|| anyhow::anyhow!("Failed to parse private key"))?;

        Ok(TlsConfig {
            cert: cert_der,
            key: key_der,
            cert_pem: String::from_utf8(cert_pem).ok(), // Try to convert to String, None if invalid UTF-8
        })
    }

    /// Create rustls server config
    pub fn into_server_config(self) -> Result<Arc<rustls::ServerConfig>> {
        ensure_crypto_provider();
        let mut config = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(self.cert, self.key)
            .context("Failed to create server config")?;

        // Enable HTTP/2 via ALPN negotiation.
        // K8s API server advertises h2 and http/1.1.
        // Go's client-go prefers HTTP/2 for multiplexed watch streams.
        // Without ALPN, client-go falls back to HTTP/1.1 which has
        // connection pooling issues that cause "context canceled" watch errors.
        // K8s ref: staging/src/k8s.io/apiserver/pkg/server/options/serving.go
        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];

        Ok(Arc::new(config))
    }

    /// Offer client certificates without requiring one from bearer-token clients.
    /// rustls still verifies any certificate the client presents.
    pub fn into_mtls_server_config(
        self,
        client_ca_cert_path: &str,
    ) -> Result<Arc<rustls::ServerConfig>> {
        ensure_crypto_provider();
        // Load client CA certificate
        let client_ca_pem =
            std::fs::read(client_ca_cert_path).context("Failed to read client CA certificate")?;
        let client_ca_certs = rustls_pemfile::certs(&mut client_ca_pem.as_slice())
            .collect::<std::result::Result<Vec<_>, _>>()
            .context("Failed to parse client CA certificate")?;

        let mut client_auth_roots = rustls::RootCertStore::empty();
        client_auth_roots.add_parsable_certificates(client_ca_certs);

        let client_cert_verifier =
            rustls::server::WebPkiClientVerifier::builder(Arc::new(client_auth_roots))
                .allow_unauthenticated()
                .build()
                .context("Failed to build client cert verifier")?;

        let mut config = rustls::ServerConfig::builder()
            .with_client_cert_verifier(client_cert_verifier)
            .with_single_cert(self.cert, self.key)
            .context("Failed to create mTLS server config")?;

        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];

        Ok(Arc::new(config))
    }
}

/// A dedicated client identity for the API aggregator. Its CA must only
/// authenticate request headers from the aggregator, not ordinary users.
pub struct FrontProxyIdentity {
    pub ca_pem: String,
    pub identity_pem: String,
}

impl FrontProxyIdentity {
    pub const COMMON_NAME: &str = "rusternetes-front-proxy";

    pub fn generate() -> Result<Self> {
        let mut ca = CertificateParams::default();
        ca.distinguished_name = DistinguishedName::new();
        ca.distinguished_name
            .push(DnType::CommonName, "Rusternetes front-proxy CA");
        ca.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Constrained(0));
        ca.key_usages = vec![rcgen::KeyUsagePurpose::KeyCertSign];
        let ca_key = KeyPair::generate()?;
        keys::identify(&mut ca, &ca_key);
        let ca = ca.self_signed(&ca_key)?;

        let mut client = CertificateParams::default();
        client.distinguished_name = DistinguishedName::new();
        client
            .distinguished_name
            .push(DnType::CommonName, Self::COMMON_NAME);
        client.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
        client.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
        let client_key = KeyPair::generate()?;
        keys::identify(&mut client, &client_key);
        let client = client.signed_by(&client_key, &ca, &ca_key)?;

        Ok(Self {
            ca_pem: ca.pem(),
            identity_pem: format!("{}{}", client.pem(), client_key.serialize_pem()),
        })
    }
}

/// TLS configuration for clients
pub struct TlsClientConfig {
    pub ca_cert: Vec<CertificateDer<'static>>,
    pub client_cert: Option<Vec<CertificateDer<'static>>>,
    pub client_key: Option<PrivateKeyDer<'static>>,
}

impl TlsClientConfig {
    /// Create client config with CA certificate (server verification only)
    pub fn new(ca_cert_path: &str) -> Result<Self> {
        let ca_pem = std::fs::read(ca_cert_path).context("Failed to read CA certificate")?;
        let ca_cert = rustls_pemfile::certs(&mut ca_pem.as_slice())
            .collect::<std::result::Result<Vec<_>, _>>()
            .context("Failed to parse CA certificate")?;

        Ok(TlsClientConfig {
            ca_cert,
            client_cert: None,
            client_key: None,
        })
    }

    /// Create client config with mTLS (client certificate authentication)
    pub fn new_with_client_cert(
        ca_cert_path: &str,
        client_cert_path: &str,
        client_key_path: &str,
    ) -> Result<Self> {
        let ca_pem = std::fs::read(ca_cert_path).context("Failed to read CA certificate")?;
        let ca_cert = rustls_pemfile::certs(&mut ca_pem.as_slice())
            .collect::<std::result::Result<Vec<_>, _>>()
            .context("Failed to parse CA certificate")?;

        let client_cert_pem =
            std::fs::read(client_cert_path).context("Failed to read client certificate")?;
        let client_cert = rustls_pemfile::certs(&mut client_cert_pem.as_slice())
            .collect::<std::result::Result<Vec<_>, _>>()
            .context("Failed to parse client certificate")?;

        let client_key_pem = std::fs::read(client_key_path).context("Failed to read client key")?;
        let client_key = rustls_pemfile::private_key(&mut client_key_pem.as_slice())
            .context("Failed to read client private key")?
            .ok_or_else(|| anyhow::anyhow!("Failed to parse client private key"))?;

        Ok(TlsClientConfig {
            ca_cert,
            client_cert: Some(client_cert),
            client_key: Some(client_key),
        })
    }

    /// Create rustls client config
    pub fn into_client_config(self) -> Result<Arc<rustls::ClientConfig>> {
        let mut root_cert_store = rustls::RootCertStore::empty();
        root_cert_store.add_parsable_certificates(self.ca_cert);

        let config = rustls::ClientConfig::builder().with_root_certificates(root_cert_store);

        let config = if let (Some(cert), Some(key)) = (self.client_cert, self.client_key) {
            config
                .with_client_auth_cert(cert, key)
                .context("Failed to create client config with client auth")?
        } else {
            config.with_no_client_auth()
        };

        Ok(Arc::new(config))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_crypto_is_the_one_this_build_names() {
        ensure_crypto_provider();
        let provider = rustls::crypto::CryptoProvider::get_default().unwrap();
        // Only aws-lc has the post-quantum key exchange.
        let post_quantum = provider
            .kx_groups
            .iter()
            .any(|g| g.name() == rustls::NamedGroup::X25519MLKEM768);
        assert_eq!(post_quantum, !cfg!(feature = "rustcrypto"));
        #[cfg(feature = "rustcrypto")]
        assert!(std::ptr::eq(
            jsonwebtoken::crypto::CryptoProvider::try_get_default().unwrap(),
            &jsonwebtoken::crypto::rust_crypto::DEFAULT_PROVIDER
        ));
    }

    #[test]
    fn test_generate_self_signed_cert() {
        let tls_config = TlsConfig::generate_self_signed(
            "localhost",
            vec!["localhost".to_string(), "127.0.0.1".to_string()],
        )
        .expect("Failed to generate self-signed certificate");

        assert!(!tls_config.cert.is_empty());

        // Should be able to create server config
        let _server_config = tls_config
            .into_server_config()
            .expect("Failed to create server config");
    }

    #[test]
    fn test_cert_with_multiple_sans() {
        let tls_config = TlsConfig::generate_self_signed(
            "rusternetes-api",
            vec![
                "localhost".to_string(),
                "api.rusternetes.local".to_string(),
                "127.0.0.1".to_string(),
                "::1".to_string(),
            ],
        )
        .expect("Failed to generate certificate");

        assert!(!tls_config.cert.is_empty());
    }
}

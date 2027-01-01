//! How the API server reaches the node server of a kubelet: over plain HTTP, or
//! with a certificate of its own over mutual TLS.

use anyhow::{Context, Result};
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer, ServerName};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;

const PORT: u16 = 10250;
const TIMEOUT: Duration = Duration::from_secs(10);

pub trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}

#[derive(Clone, Default)]
pub struct KubeletClient {
    tls: Option<Arc<rustls::ClientConfig>>,
}

impl KubeletClient {
    /// The CA of the kubelets, and the certificate and key to show them, in PEM.
    pub fn from_files(ca: &str, cert: &str, key: &str) -> Result<Self> {
        rusternetes_common::tls::ensure_crypto_provider();
        let mut roots = rustls::RootCertStore::empty();
        for ca_cert in certificates(ca)? {
            roots.add(ca_cert).with_context(|| ca.to_string())?;
        }
        let key = PrivateKeyDer::from_pem_file(key).with_context(|| key.to_string())?;
        let config = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_client_auth_cert(certificates(cert)?, key)?;
        Ok(Self {
            tls: Some(Arc::new(config)),
        })
    }

    /// Kubelets serve exec and attach over mutual TLS only.
    pub fn can_exec(&self) -> bool {
        self.tls.is_some()
    }

    /// GET `path` of the kubelet at `ip`. A `follow`ed answer has no time limit.
    pub async fn get(&self, ip: &str, path: &str, follow: bool) -> Result<reqwest::Response> {
        let mut client = reqwest::Client::builder().connect_timeout(TIMEOUT);
        if !follow {
            client = client.timeout(TIMEOUT);
        }
        let mut scheme = "http";
        if let Some(tls) = &self.tls {
            client = client.use_preconfigured_tls(tls.as_ref().clone());
            scheme = "https";
        }
        let url = format!("{scheme}://{}{path}", authority(ip));
        let answer = client.build()?.get(&url).send().await?;
        if !answer.status().is_success() {
            anyhow::bail!("{url} answered {}", answer.status());
        }
        Ok(answer)
    }

    /// A connection to the kubelet at `ip`.
    pub async fn connect(&self, ip: &str) -> Result<Box<dyn Io>> {
        let address: std::net::IpAddr = ip.parse().with_context(|| ip.to_string())?;
        self.connect_to((address, PORT).into()).await
    }

    async fn connect_to(&self, address: std::net::SocketAddr) -> Result<Box<dyn Io>> {
        tokio::time::timeout(TIMEOUT, async {
            let tcp = TcpStream::connect(address).await?;
            let Some(tls) = &self.tls else {
                return Ok(Box::new(tcp) as Box<dyn Io>);
            };
            let name = ServerName::IpAddress(address.ip().into());
            let tls = tokio_rustls::TlsConnector::from(tls.clone());
            Ok(Box::new(tls.connect(name, tcp).await?) as Box<dyn Io>)
        })
        .await?
    }
}

/// `ip:10250`, as it stands in a URL.
pub fn authority(ip: &str) -> String {
    if ip.contains(':') {
        format!("[{ip}]:{PORT}")
    } else {
        format!("{ip}:{PORT}")
    }
}

fn certificates(path: &str) -> Result<Vec<CertificateDer<'static>>> {
    CertificateDer::pem_file_iter(path)
        .and_then(|certs| certs.collect())
        .with_context(|| path.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_ipv6_address_stands_in_brackets() {
        assert_eq!(authority("10.0.0.2"), "10.0.0.2:10250");
        assert_eq!(authority("fd00::2"), "[fd00::2]:10250");
    }
}

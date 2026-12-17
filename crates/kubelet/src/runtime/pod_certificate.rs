use anyhow::{Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use chrono::{DateTime, TimeDelta, Utc};
#[cfg(not(feature = "rustcrypto"))]
use rcgen::KeyPair;
#[cfg(feature = "rustcrypto")]
use rusternetes_common::keys::rustcrypto::PodKey as KeyPair;
use rusternetes_common::resources::{
    pod::PodCertificateProjection, Node, Pod, PodCertificateRequest, PodCertificateRequestSpec,
    ServiceAccount, Volume,
};
use rusternetes_common::types::OwnerReference;
use rusternetes_common::Error;
use rusternetes_storage::{build_key, Storage};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use super::{projection_path, publish_data_file};

#[derive(Clone, Hash, Eq, PartialEq)]
struct ProjectionId {
    namespace: String,
    pod: String,
    uid: String,
    volume: String,
    index: usize,
}

struct KeyMaterial {
    key: KeyPair,
    csr: String,
}

impl KeyMaterial {
    #[cfg(feature = "rustcrypto")]
    fn generate(key_type: &str) -> Result<Self> {
        let key = KeyPair::generate(key_type)?
            .with_context(|| format!("Unsupported PodCertificate key type {key_type:?}"))?;
        let csr = STANDARD.encode(key.request_der());
        Ok(Self { key, csr })
    }

    #[cfg(not(feature = "rustcrypto"))]
    fn generate(key_type: &str) -> Result<Self> {
        use rcgen::*;
        let key = match key_type {
            "RSA3072" => KeyPair::generate_rsa_for(&PKCS_RSA_SHA256, RsaKeySize::_3072)?,
            "RSA4096" => KeyPair::generate_rsa_for(&PKCS_RSA_SHA256, RsaKeySize::_4096)?,
            "ECDSAP256" => KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?,
            "ECDSAP384" => KeyPair::generate_for(&PKCS_ECDSA_P384_SHA384)?,
            "ECDSAP521" => KeyPair::generate_for(&PKCS_ECDSA_P521_SHA512)?,
            "ED25519" => KeyPair::generate_for(&PKCS_ED25519)?,
            _ => anyhow::bail!("Unsupported PodCertificate key type {key_type:?}"),
        };

        // Kubernetes v1 signs an empty-subject PKCS#10 request as proof of
        // possession. The separate key/proof fields were for the older API.
        let mut stub = CertificateParams::default();
        stub.distinguished_name = DistinguishedName::new();
        let csr = STANDARD.encode(stub.serialize_request(&key)?.der());
        Ok(Self { key, csr })
    }
}

#[derive(Clone)]
struct Pending {
    name: String,
    key: Arc<KeyMaterial>,
    deadline: DateTime<Utc>,
}

struct Issued {
    key: Arc<KeyMaterial>,
    chain: String,
    refresh_at: Option<DateTime<Utc>>,
    expires_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Default)]
struct Projection {
    pending: Option<Pending>,
    issued: Option<Arc<Issued>>,
}

#[derive(Default)]
pub(super) struct Manager {
    projections: Mutex<HashMap<ProjectionId, Projection>>,
}

impl Manager {
    pub(super) fn forget(&self, namespace: &str, pod_name: &str, uid: Option<&str>) {
        self.projections.lock().unwrap().retain(|id, _| {
            id.namespace != namespace || id.pod != pod_name || uid.is_some_and(|uid| uid != id.uid)
        });
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn project(
        &self,
        storage: &impl Storage,
        pod: &Pod,
        volume: &Volume,
        index: usize,
        source: &PodCertificateProjection,
        dir: &str,
        mode: Option<i32>,
        group: Option<u32>,
    ) -> Result<()> {
        let paths = source
            .paths()
            .map(|path| path.map(|path| projection_path(dir, path)));
        let [bundle, key, chain] = paths;
        let (bundle, key, chain) = (bundle.transpose()?, key.transpose()?, chain.transpose()?);
        anyhow::ensure!(
            bundle.is_some() || key.is_some() || chain.is_some(),
            "PodCertificate has no output path"
        );

        let id = ProjectionId {
            namespace: pod
                .metadata
                .namespace
                .as_deref()
                .unwrap_or("default")
                .into(),
            pod: pod.metadata.name.clone(),
            uid: pod.metadata.uid.clone(),
            volume: volume.name.clone(),
            index,
        };
        let cert = self.get_credentials(storage, &id, pod, source).await?;

        // Match projected volume defaults inside the Pod. The host's
        // credential directory is only traversable by the kubelet user.
        let mode = if group.is_some() {
            0o600
        } else {
            mode.unwrap_or(0o644)
        };
        if let Some(bundle) = bundle {
            publish_data_file(
                &bundle,
                cert.key.key.serialize_pem() + &cert.chain,
                mode,
                group,
            )?;
        }
        if let Some(key) = key {
            publish_data_file(&key, cert.key.key.serialize_pem(), mode, group)?;
        }
        if let Some(chain) = chain {
            publish_data_file(&chain, &cert.chain, mode, group)?;
        }

        Ok(())
    }

    async fn get_credentials(
        &self,
        storage: &impl Storage,
        id: &ProjectionId,
        pod: &Pod,
        source: &PodCertificateProjection,
    ) -> Result<Arc<Issued>> {
        let now = Utc::now();
        let mut projection = self
            .projections
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .unwrap_or_default();

        if let Some(pending) = &projection.pending {
            let key = build_key("podcertificaterequests", Some(&id.namespace), &pending.name);
            match storage.get::<PodCertificateRequest>(&key).await {
                Ok(request) => {
                    let status = request.status.unwrap_or_default();
                    let denied = status.conditions.iter().flatten().any(|condition| {
                        matches!(condition.condition_type.as_str(), "Denied" | "Failed")
                            && condition.status == "True"
                    });
                    if !denied {
                        if let Some(chain) = status.certificate_chain.filter(|v| !v.is_empty()) {
                            let certs = pem::parse_many(&chain)?;
                            let leaf = certs.first().context("PodCertificate chain is empty")?;
                            anyhow::ensure!(
                                leaf.tag() == "CERTIFICATE",
                                "Invalid PodCertificate chain"
                            );
                            let (_, leaf) = x509_parser::parse_x509_certificate(leaf.contents())
                                .map_err(|e| anyhow::anyhow!("Invalid PodCertificate leaf: {e}"))?;
                            anyhow::ensure!(
                                leaf.public_key().raw == pending.key.key.public_key_der(),
                                "Issued PodCertificate does not match requested key"
                            );
                            projection.issued = Some(Arc::new(Issued {
                                key: pending.key.clone(),
                                chain,
                                refresh_at: status.begin_refresh_at,
                                expires_at: status.not_after,
                            }));
                            projection.pending = None;
                        }
                    }
                }
                Err(Error::NotFound(_)) => projection.pending = None,
                Err(error) => return Err(error.into()),
            }
        }

        let usable = projection
            .issued
            .clone()
            .filter(|cert| cert.expires_at.is_none_or(|expires| expires > now));
        if projection
            .pending
            .as_ref()
            .is_some_and(|pending| pending.deadline <= now)
        {
            projection.pending = None;
        }
        if projection.pending.is_none()
            && usable
                .as_ref()
                .is_none_or(|cert| cert.refresh_at.is_some_and(|at| at <= now))
        {
            projection.pending = Some(create_request(storage, id, pod, source).await?);
        }
        self.projections
            .lock()
            .unwrap()
            .insert(id.clone(), projection);

        usable.context("Waiting for PodCertificateRequest to be issued")
    }
}

async fn create_request(
    storage: &impl Storage,
    id: &ProjectionId,
    pod: &Pod,
    source: &PodCertificateProjection,
) -> Result<Pending> {
    let spec = pod
        .spec
        .as_ref()
        .context("PodCertificate requires a pod spec")?;
    let service_account_name = spec.service_account_name.as_deref().unwrap_or("default");
    let node_name = spec
        .node_name
        .as_deref()
        .context("PodCertificate requires a scheduled pod")?;
    let account: ServiceAccount = storage
        .get(&build_key(
            "serviceaccounts",
            Some(&id.namespace),
            service_account_name,
        ))
        .await?;
    let node: Node = storage.get(&build_key("nodes", None, node_name)).await?;
    anyhow::ensure!(
        !id.uid.is_empty() && !account.metadata.uid.is_empty() && !node.metadata.uid.is_empty(),
        "PodCertificate requires pod, service account, and node UIDs"
    );

    let key_type = source.key_type.clone();
    let key =
        Arc::new(tokio::task::spawn_blocking(move || KeyMaterial::generate(&key_type)).await??);
    let name = format!("req-{}", uuid::Uuid::new_v4());
    let mut request = PodCertificateRequest::new(
        &name,
        &id.namespace,
        PodCertificateRequestSpec {
            signer_name: source.signer_name.clone(),
            pod_name: id.pod.clone(),
            pod_uid: id.uid.clone(),
            service_account_name: service_account_name.into(),
            service_account_uid: account.metadata.uid,
            node_name: node_name.into(),
            node_uid: node.metadata.uid,
            max_expiration_seconds: Some(
                source
                    .max_expiration_seconds
                    .unwrap_or(PodCertificateProjection::DEFAULT_EXPIRATION_SECONDS),
            ),
            stub_pkcs10_request: Some(key.csr.clone()),
            unverified_user_annotations: source.user_annotations.clone(),
            ..Default::default()
        },
    );
    request.metadata.owner_references =
        Some(vec![OwnerReference::new("v1", "Pod", &id.pod, &id.uid)]);
    request.metadata.ensure_uid();
    request.metadata.ensure_creation_timestamp();
    storage
        .create(
            &build_key("podcertificaterequests", Some(&id.namespace), &name),
            &request,
        )
        .await?;

    Ok(Pending {
        name,
        key,
        deadline: Utc::now() + TimeDelta::minutes(10),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use x509_parser::{certification_request::X509CertificationRequest, prelude::FromDer};

    #[test]
    fn supported_key_types_emit_a_stub_request_for_the_generated_key() {
        for key_type in [
            "RSA3072",
            "RSA4096",
            "ECDSAP256",
            "ECDSAP384",
            "ECDSAP521",
            "ED25519",
        ] {
            let material = KeyMaterial::generate(key_type).unwrap();
            let der = STANDARD.decode(&material.csr).unwrap();

            let (rest, request) = X509CertificationRequest::from_der(&der).unwrap();

            assert!(rest.is_empty(), "{key_type}");
            // x509-parser has no P-521.
            if key_type != "ECDSAP521" {
                request.verify_signature().expect(key_type);
            }
            let info = request.certification_request_info;
            assert!(info.subject.iter().next().is_none(), "{key_type}");
            assert_eq!(
                info.subject_pki.raw,
                material.key.public_key_der(),
                "{key_type}"
            );
        }
    }
}

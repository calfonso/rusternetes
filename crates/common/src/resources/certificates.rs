use crate::types::ObjectMeta;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// CertificateSigningRequest is used to request a certificate from a certificate authority
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CertificateSigningRequest {
    #[serde(default = "default_api_version")]
    pub api_version: String,
    #[serde(default = "default_kind")]
    pub kind: String,
    pub metadata: ObjectMeta,
    /// CSR spec — optional to allow status-only patches/applies to deserialize
    #[serde(default)]
    pub spec: CertificateSigningRequestSpec,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<CertificateSigningRequestStatus>,
}

fn default_api_version() -> String {
    "certificates.k8s.io/v1".to_string()
}

fn default_kind() -> String {
    "CertificateSigningRequest".to_string()
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CertificateSigningRequestSpec {
    /// Base64-encoded PKCS#10 CSR data
    #[serde(default)]
    pub request: String,

    /// signerName indicates the requested signer
    #[serde(default)]
    pub signer_name: String,

    /// expirationSeconds is the requested duration of validity
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expiration_seconds: Option<i32>,

    /// usages specifies a set of key usages requested in the issued certificate
    #[serde(default)]
    pub usages: Vec<KeyUsage>,

    /// username contains the name of the user that created the CertificateSigningRequest
    #[serde(skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,

    /// uid contains the uid of the user that created the CertificateSigningRequest
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uid: Option<String>,

    /// groups contains group membership of the user that created the CertificateSigningRequest
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub groups: Option<Vec<String>>,

    /// extra contains extra attributes of the user that created the CertificateSigningRequest
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extra: Option<HashMap<String, Vec<String>>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum KeyUsage {
    #[serde(rename = "signing")]
    Signing,
    #[serde(rename = "digital signature")]
    DigitalSignature,
    #[serde(rename = "content commitment")]
    ContentCommitment,
    #[serde(rename = "key encipherment")]
    KeyEncipherment,
    #[serde(rename = "key agreement")]
    KeyAgreement,
    #[serde(rename = "data encipherment")]
    DataEncipherment,
    #[serde(rename = "cert sign")]
    CertSign,
    #[serde(rename = "crl sign")]
    CRLSign,
    #[serde(rename = "encipher only")]
    EncipherOnly,
    #[serde(rename = "decipher only")]
    DecipherOnly,
    #[serde(rename = "any")]
    Any,
    #[serde(rename = "server auth")]
    ServerAuth,
    #[serde(rename = "client auth")]
    ClientAuth,
    #[serde(rename = "code signing")]
    CodeSigning,
    #[serde(rename = "email protection")]
    EmailProtection,
    #[serde(rename = "s/mime")]
    SMIME,
    #[serde(rename = "ipsec end system")]
    IPSECEndSystem,
    #[serde(rename = "ipsec tunnel")]
    IPSECTunnel,
    #[serde(rename = "ipsec user")]
    IPSECUser,
    #[serde(rename = "timestamping")]
    Timestamping,
    #[serde(rename = "ocsp signing")]
    OCSPSigning,
    #[serde(rename = "microsoft sgc")]
    MicrosoftSGC,
    #[serde(rename = "netscape sgc")]
    NetscapeSGC,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CertificateSigningRequestStatus {
    /// conditions applied to the request
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conditions: Option<Vec<CertificateSigningRequestCondition>>,

    /// certificate is populated with an issued certificate
    #[serde(skip_serializing_if = "Option::is_none")]
    pub certificate: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CertificateSigningRequestCondition {
    /// type of the condition
    #[serde(rename = "type")]
    pub type_: String,

    /// status of the condition
    pub status: String,

    /// reason indicates a brief reason for the request state
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,

    /// message contains a human readable message with details about the request state
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,

    /// lastUpdateTime is the time of the last update to this condition
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_update_time: Option<String>,

    /// lastTransitionTime is the time the condition last transitioned
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_transition_time: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum CertificateSigningRequestConditionType {
    Approved,
    Denied,
    Failed,
}

// =============================================================================
// ClusterTrustBundle (certificates.k8s.io/v1, KEP-3257 GA)
// =============================================================================

fn default_cluster_trust_bundle_kind() -> String {
    "ClusterTrustBundle".to_string()
}

/// ClusterTrustBundle is a cluster-scoped container for X.509 trust anchors (root certificates).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ClusterTrustBundle {
    #[serde(default = "default_api_version")]
    pub api_version: String,

    #[serde(default = "default_cluster_trust_bundle_kind")]
    pub kind: String,

    pub metadata: ObjectMeta,

    #[serde(default)]
    pub spec: ClusterTrustBundleSpec,
}

impl ClusterTrustBundle {
    pub fn new(name: &str, signer_name: Option<String>, trust_bundle: String) -> Self {
        Self {
            api_version: default_api_version(),
            kind: default_cluster_trust_bundle_kind(),
            metadata: ObjectMeta::new(name),
            spec: ClusterTrustBundleSpec {
                signer_name,
                trust_bundle,
            },
        }
    }
}

/// ClusterTrustBundleSpec contains the signer and trust anchors.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ClusterTrustBundleSpec {
    /// signerName indicates the associated signer, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signer_name: Option<String>,

    /// trustBundle contains the individual X.509 trust anchors for this bundle,
    /// as PEM bundle of PEM-encoded X.509 CERTIFICATE blocks.
    #[serde(default)]
    pub trust_bundle: String,
}

// =============================================================================
// PodCertificateRequest (certificates.k8s.io/v1, KEP-4317)
// =============================================================================

fn default_pod_certificate_request_kind() -> String {
    "PodCertificateRequest".to_string()
}

/// PodCertificateRequest encodes a pod requesting a certificate from a given signer.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PodCertificateRequest {
    #[serde(default = "default_api_version")]
    pub api_version: String,

    #[serde(default = "default_pod_certificate_request_kind")]
    pub kind: String,

    pub metadata: ObjectMeta,

    #[serde(default)]
    pub spec: PodCertificateRequestSpec,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<PodCertificateRequestStatus>,
}

impl PodCertificateRequest {
    pub fn new(name: &str, namespace: &str, spec: PodCertificateRequestSpec) -> Self {
        Self {
            api_version: default_api_version(),
            kind: default_pod_certificate_request_kind(),
            metadata: ObjectMeta::new(name).with_namespace(namespace),
            spec,
            status: None,
        }
    }
}

/// PodCertificateRequestSpec describes the certificate request.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PodCertificateRequestSpec {
    /// signerName indicates the requested signer.
    #[serde(default)]
    pub signer_name: String,

    /// podName is the name of the pod into which the certificate will be mounted.
    #[serde(default)]
    pub pod_name: String,

    /// podUID is the UID of the pod into which the certificate will be mounted.
    #[serde(rename = "podUID", default)]
    pub pod_uid: String,

    /// serviceAccountName is the name of the service account the pod is running as.
    #[serde(default)]
    pub service_account_name: String,

    /// serviceAccountUID is the UID of the service account the pod is running as.
    #[serde(rename = "serviceAccountUID", default)]
    pub service_account_uid: String,

    /// nodeName is the name of the node the pod is assigned to.
    #[serde(default)]
    pub node_name: String,

    /// nodeUID is the UID of the node the pod is assigned to.
    #[serde(rename = "nodeUID", default)]
    pub node_uid: String,

    /// maxExpirationSeconds is the maximum lifetime permitted for the certificate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_expiration_seconds: Option<i32>,

    /// A DER-encoded PKCS#10 request, represented as base64 on the wire.
    #[serde(
        rename = "stubPKCS10Request",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub stub_pkcs10_request: Option<String>,

    /// pkixPublicKey is the PKIX-serialized public key the signer will issue the certificate to (base64).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub pkix_public_key: String,

    /// proofOfPossession proves that the requesting kubelet holds the private key (base64).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub proof_of_possession: String,

    /// unverifiedUserAnnotations allow pod authors to pass additional information to the signer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unverified_user_annotations: Option<HashMap<String, String>>,
}

/// PodCertificateRequestStatus describes the status of the request, and holds the certificate data
/// if the request is issued.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PodCertificateRequestStatus {
    /// conditions applied to the request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conditions: Option<Vec<PodCertificateRequestCondition>>,

    /// certificateChain is populated with an issued certificate by the signer (PEM chain).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub certificate_chain: Option<String>,

    /// beginRefreshAt is the time at which the kubelet should begin trying to refresh the certificate.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::time::k8s_time::serialize",
        deserialize_with = "crate::time::k8s_time::deserialize"
    )]
    pub begin_refresh_at: Option<DateTime<Utc>>,

    /// notBefore is the time at which the certificate becomes valid.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::time::k8s_time::serialize",
        deserialize_with = "crate::time::k8s_time::deserialize"
    )]
    pub not_before: Option<DateTime<Utc>>,

    /// notAfter is the time at which the certificate expires.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::time::k8s_time::serialize",
        deserialize_with = "crate::time::k8s_time::deserialize"
    )]
    pub not_after: Option<DateTime<Utc>>,
}

/// PodCertificateRequestCondition describes a condition of a PodCertificateRequest.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PodCertificateRequestCondition {
    #[serde(rename = "type")]
    pub condition_type: String,

    pub status: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,

    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::time::k8s_time::serialize",
        deserialize_with = "crate::time::k8s_time::deserialize"
    )]
    pub last_transition_time: Option<DateTime<Utc>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::SubsecRound;

    #[test]
    fn test_cluster_trust_bundle_roundtrip() {
        let mut ctb = ClusterTrustBundle::new(
            "example.com:signer:bundle1",
            Some("example.com/signer".to_string()),
            "-----BEGIN CERTIFICATE-----\nMIIB...\n-----END CERTIFICATE-----\n".to_string(),
        );
        ctb.metadata.creation_timestamp =
            ctb.metadata.creation_timestamp.map(|t| t.trunc_subsecs(0));

        let json = serde_json::to_string(&ctb).unwrap();
        assert!(json.contains("\"apiVersion\":\"certificates.k8s.io/v1\""));
        assert!(json.contains("\"kind\":\"ClusterTrustBundle\""));
        assert!(json.contains("\"signerName\":\"example.com/signer\""));
        assert!(json.contains("\"trustBundle\""));

        let decoded: ClusterTrustBundle = serde_json::from_str(&json).unwrap();
        assert_eq!(ctb, decoded);
    }

    #[test]
    fn test_pod_certificate_request_roundtrip() {
        let now = Utc::now().trunc_subsecs(0);
        let mut pcr = PodCertificateRequest::new(
            "pcr-1",
            "default",
            PodCertificateRequestSpec {
                signer_name: "example.com/pod-signer".to_string(),
                pod_name: "web-0".to_string(),
                pod_uid: "11111111-2222-3333-4444-555555555555".to_string(),
                service_account_name: "default".to_string(),
                service_account_uid: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_string(),
                node_name: "node-1".to_string(),
                node_uid: "99999999-8888-7777-6666-555555555555".to_string(),
                max_expiration_seconds: Some(3600),
                stub_pkcs10_request: Some("Y3Ny".into()),
                pkix_public_key: "cHVibGljLWtleQ==".to_string(),
                proof_of_possession: "c2lnbmF0dXJl".to_string(),
                unverified_user_annotations: None,
            },
        );
        pcr.metadata.creation_timestamp = Some(now);
        pcr.status = Some(PodCertificateRequestStatus {
            conditions: Some(vec![PodCertificateRequestCondition {
                condition_type: "Issued".to_string(),
                status: "True".to_string(),
                reason: Some("Issued".to_string()),
                message: Some("Certificate issued".to_string()),
                last_transition_time: Some(now),
                observed_generation: Some(1),
            }]),
            certificate_chain: Some(
                "-----BEGIN CERTIFICATE-----\nMIIB...\n-----END CERTIFICATE-----\n".to_string(),
            ),
            begin_refresh_at: Some(now),
            not_before: Some(now),
            not_after: Some(now),
        });

        let json = serde_json::to_string(&pcr).unwrap();
        assert!(json.contains("\"podUID\":\"11111111-2222-3333-4444-555555555555\""));
        assert!(json.contains("\"serviceAccountUID\":\"aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee\""));
        assert!(json.contains("\"nodeUID\":\"99999999-8888-7777-6666-555555555555\""));
        assert!(json.contains("\"stubPKCS10Request\":\"Y3Ny\""));
        assert!(json.contains("\"pkixPublicKey\":\"cHVibGljLWtleQ==\""));
        assert!(json.contains("\"proofOfPossession\":\"c2lnbmF0dXJl\""));
        assert!(json.contains("\"certificateChain\""));
        assert!(json.contains("\"beginRefreshAt\""));
        assert!(json.contains("\"notBefore\""));
        assert!(json.contains("\"notAfter\""));

        let decoded: PodCertificateRequest = serde_json::from_str(&json).unwrap();
        assert_eq!(pcr, decoded);
    }
}

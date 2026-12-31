//! Keys on RustCrypto. rcgen signs with them as keys from outside; built without
//! a crypto library of its own it leaves the serial number to its caller.

use p256::ecdsa::signature::{Keypair, Signer};
use p256::elliptic_curve::Generate;
use rcgen::{CertificateParams, Error, KeyIdMethod, PublicKeyData, SignatureAlgorithm};
use sha2::{Digest, Sha256};
use x509_cert::der::{pem::LineEnding, Encode};
use x509_cert::request::{CertReq, CertReqInfo};
use x509_cert::spki::{
    DynSignatureAlgorithmIdentifier, EncodePublicKey, SignatureBitStringEncoding,
    SubjectPublicKeyInfoOwned,
};
use zeroize::Zeroizing;

use p256::pkcs8::{DecodePrivateKey, EncodePrivateKey};

/// A P-256 key, used as `rcgen::KeyPair` is.
pub struct KeyPair {
    pair: rcgen::KeyPair,
    pem: Zeroizing<String>,
}

struct P256 {
    key: p256::ecdsa::SigningKey,
    public: Vec<u8>,
}

impl rcgen::RemoteKeyPair for P256 {
    fn public_key(&self) -> &[u8] {
        &self.public
    }

    fn sign(&self, msg: &[u8]) -> Result<Vec<u8>, Error> {
        let signature: p256::ecdsa::DerSignature =
            self.key.try_sign(msg).map_err(|_| Error::RemoteKeyError)?;
        Ok(signature.as_bytes().to_vec())
    }

    fn algorithm(&self) -> &'static SignatureAlgorithm {
        &rcgen::PKCS_ECDSA_P256_SHA256
    }
}

impl KeyPair {
    pub fn generate() -> Result<Self, Error> {
        let key = p256::ecdsa::SigningKey::try_generate().map_err(|_| Error::RemoteKeyError)?;
        Self::new(key)
    }

    /// PKCS#8, or SEC1 as `openssl ecparam -genkey` writes it, after an
    /// `EC PARAMETERS` block.
    pub fn from_pem(pem: &str) -> Result<Self, Error> {
        let key = match pem.find("-----BEGIN EC PRIVATE KEY-----") {
            Some(sec1) => p256::SecretKey::from_sec1_pem(&pem[sec1..])
                .map(p256::ecdsa::SigningKey::from)
                .map_err(|_| Error::CouldNotParseKeyPair)?,
            None => p256::ecdsa::SigningKey::from_pkcs8_pem(pem)
                .map_err(|_| Error::CouldNotParseKeyPair)?,
        };
        Self::new(key)
    }

    fn new(key: p256::ecdsa::SigningKey) -> Result<Self, Error> {
        let pem = key
            .to_pkcs8_pem(LineEnding::LF)
            .map_err(|_| Error::RemoteKeyError)?;
        let public = key.verifying_key().to_sec1_point(false).as_bytes().to_vec();
        let pair = rcgen::KeyPair::from_remote(Box::new(P256 { key, public }))?;
        Ok(Self { pair, pem })
    }

    pub fn serialize_pem(&self) -> String {
        self.pem.to_string()
    }
}

impl std::ops::Deref for KeyPair {
    type Target = rcgen::KeyPair;

    fn deref(&self) -> &rcgen::KeyPair {
        &self.pair
    }
}

impl PublicKeyData for KeyPair {
    fn der_bytes(&self) -> &[u8] {
        self.pair.der_bytes()
    }

    fn algorithm(&self) -> &SignatureAlgorithm {
        self.pair.algorithm()
    }
}

/// Give the certificate the serial number and the key identifier rcgen derives
/// from its key when it has a crypto library.
pub fn identify(params: &mut CertificateParams, key: &KeyPair) {
    let mut serial = Sha256::digest(key.der_bytes())[..20].to_vec();
    serial[0] &= 0x7f;
    params.serial_number = Some(serial.into());
    params.key_identifier_method =
        KeyIdMethod::PreSpecified(Sha256::digest(key.public_key_der())[..20].to_vec());
}

/// A key of any type a pod certificate may ask for.
pub struct PodKey {
    pem: Zeroizing<String>,
    public_key_der: Vec<u8>,
    request_der: Vec<u8>,
}

impl PodKey {
    /// None if `key_type` is not a Kubernetes pod certificate key type.
    pub fn generate(key_type: &str) -> anyhow::Result<Option<Self>> {
        use rsa::pkcs1v15::SigningKey as Rsa;

        let rsa = |bits| rsa::PrivateKey::new(&mut getrandom::SysRng, bits).map(Rsa::<Sha256>::new);
        Ok(Some(match key_type {
            "RSA3072" => Self::new::<_, rsa::pkcs1v15::Signature>(rsa(3072)?)?,
            "RSA4096" => Self::new::<_, rsa::pkcs1v15::Signature>(rsa(4096)?)?,
            "ECDSAP256" => {
                Self::new::<_, p256::ecdsa::DerSignature>(p256::ecdsa::SigningKey::try_generate()?)?
            }
            "ECDSAP384" => {
                Self::new::<_, p384::ecdsa::DerSignature>(p384::ecdsa::SigningKey::try_generate()?)?
            }
            "ECDSAP521" => {
                Self::new::<_, p521::ecdsa::DerSignature>(p521::ecdsa::SigningKey::try_generate()?)?
            }
            "ED25519" => {
                Self::new::<_, ed25519_dalek::Signature>(ed25519_dalek::SigningKey::try_generate()?)?
            }
            _ => return Ok(None),
        }))
    }

    /// The key and its PKCS#10 request with an empty subject. rcgen cannot
    /// make the request: it knows P-521 only with aws-lc.
    fn new<K, S>(key: K) -> anyhow::Result<Self>
    where
        K: Signer<S> + Keypair + EncodePrivateKey + DynSignatureAlgorithmIdentifier,
        K::VerifyingKey: EncodePublicKey,
        S: SignatureBitStringEncoding,
    {
        let public_key = SubjectPublicKeyInfoOwned::from_key(&key.verifying_key())?;
        let public_key_der = public_key.to_der()?;
        let info = CertReqInfo {
            version: Default::default(),
            subject: Default::default(),
            public_key,
            attributes: Default::default(),
        };
        let signature = key.try_sign(&info.to_der()?)?.to_bitstring()?;
        let request = CertReq {
            info,
            algorithm: key.signature_algorithm_identifier()?,
            signature,
        };
        Ok(Self {
            pem: key.to_pkcs8_pem(LineEnding::LF)?,
            public_key_der,
            request_der: request.to_der()?,
        })
    }

    pub fn serialize_pem(&self) -> String {
        self.pem.to_string()
    }

    pub fn public_key_der(&self) -> Vec<u8> {
        self.public_key_der.clone()
    }

    pub fn request_der(&self) -> &[u8] {
        &self.request_der
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use p521::ecdsa::signature::Verifier;
    use x509_cert::der::{Decode, Encode};

    // x509-parser, which checks the other types in the kubelet, has no P-521.
    #[test]
    fn a_p521_request_is_signed_by_its_key() {
        let key = PodKey::generate("ECDSAP521").unwrap().unwrap();
        let request = CertReq::from_der(key.request_der()).unwrap();
        let public = p521::ecdsa::VerifyingKey::from_sec1_bytes(
            request.info.public_key.subject_public_key.raw_bytes(),
        )
        .unwrap();
        let signature =
            p521::ecdsa::DerSignature::from_bytes(request.signature.raw_bytes()).unwrap();

        public
            .verify(&request.info.to_der().unwrap(), &signature)
            .unwrap();
    }

    #[test]
    fn a_key_survives_its_pem() {
        let key = KeyPair::generate().unwrap();
        let read = KeyPair::from_pem(&key.serialize_pem()).unwrap();
        assert_eq!(read.public_key_der(), key.public_key_der());
    }

    #[test]
    fn a_sec1_pem_as_openssl_writes_it_is_read() {
        let key = p256::SecretKey::try_generate().unwrap();
        let sec1 = key.to_sec1_pem(LineEnding::LF).unwrap();
        let parameters =
            "-----BEGIN EC PARAMETERS-----\nBggqhkjOPQMBBw==\n-----END EC PARAMETERS-----\n";
        let expected = KeyPair::new(key.into()).unwrap();
        for pem in [sec1.to_string(), format!("{parameters}{}", *sec1)] {
            let read = KeyPair::from_pem(&pem).unwrap();
            assert_eq!(read.public_key_der(), expected.public_key_der());
        }
    }
}

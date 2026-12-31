//! Private keys, on the crypto backend this build has.

#[cfg(not(feature = "rustcrypto"))]
pub use rcgen::KeyPair;
#[cfg(feature = "rustcrypto")]
pub use rustcrypto::{identify, KeyPair};

#[cfg(feature = "rustcrypto")]
pub mod rustcrypto;

#[cfg(all(no_c_crypto, not(feature = "rustcrypto")))]
compile_error!("no_c_crypto needs the feature rustcrypto");

/// rcgen fills in the serial number and the key identifier itself.
#[cfg(not(feature = "rustcrypto"))]
pub fn identify(_: &mut rcgen::CertificateParams, _: &KeyPair) {}

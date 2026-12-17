//! Private keys, on the crypto backend this build has.

#[cfg(not(feature = "rustcrypto"))]
pub use rcgen::KeyPair;
#[cfg(feature = "rustcrypto")]
pub use rustcrypto::KeyPair;

#[cfg(feature = "rustcrypto")]
pub mod rustcrypto;

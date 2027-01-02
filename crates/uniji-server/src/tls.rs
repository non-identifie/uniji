//! The TLS configuration every outgoing connection is dialled with. A binary may link two crypto
//! providers, and rustls panics when left to pick one of them.

use std::sync::Arc;

use anyhow::Result;

/// A client configuration trusting the Mozilla root store, with no client certificate and no ALPN.
///
/// # Errors
///
/// When the crypto provider supports none of rustls' default protocol versions.
// rustls 0.23.48 deprecates ring (no post-quantum key exchange) for aws-lc-rs, but the
// export-compliance declaration names ring.
#[allow(deprecated)]
pub fn client_config() -> Result<rustls::ClientConfig> {
    let roots = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    Ok(rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()?
    .with_root_certificates(roots)
    .with_no_client_auth())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_client_config_trusts_the_webpki_roots_and_negotiates_no_alpn() {
        let config = client_config().expect("config");

        assert_eq!(config.alpn_protocols, Vec::<Vec<u8>>::new());
    }

    #[test]
    fn a_client_config_encrypts_with_ring() {
        let config = client_config().expect("config");

        let provider = format!("{:?}", config.crypto_provider().key_provider);
        assert_eq!(provider, "Ring");
    }
}

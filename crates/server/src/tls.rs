//! The roots this server trusts when it is a TLS client: Mozilla's (the `webpki-roots` crate) and
//! the machine's trust store. The mail server, the relay's WebSocket and the forwarded REST calls
//! all use them.
//!
//! The binary links both the `ring` and the `aws-lc-rs` providers of rustls and installs no
//! process default, so a client configuration made the short way
//! (`ClientConfig::builder()`) panics. [`client_config`] names the `ring` provider.

use std::sync::{Arc, Mutex, OnceLock, PoisonError};

/// The roots of the machine's trust store that can be used, in DER. One that cannot be read is
/// left out (a store often holds a few), and a store that cannot be read at all gives none:
/// Mozilla's roots are still there, so neither stops the server.
pub(crate) fn machine_roots() -> Vec<Vec<u8>> {
    let found = rustls_native_certs::load_native_certs();
    let mut usable = rustls::RootCertStore::empty();
    let roots: Vec<Vec<u8>> = found
        .certs
        .into_iter()
        .filter(|root| usable.add(root.clone()).is_ok())
        .map(|root| root.to_vec())
        .collect();
    if !found.errors.is_empty() {
        tracing::warn!(
            "part of the machine's trust store could not be read ({} errors); {} of its roots \
             are trusted as a TLS client",
            found.errors.len(),
            roots.len()
        );
    }
    roots
}

/// Roots a test added ([`trust_also`]), and whether the settings were built (so that they are read).
static EXTRA: Mutex<(bool, Vec<Vec<u8>>)> = Mutex::new((false, Vec::new()));

/// Adds a root (DER) to what the relay's and the forward's TLS settings trust, for a test whose
/// holder has a certificate of its own. Call it before either is first built; a later call panics,
/// because the settings are made once and would not see it.
#[doc(hidden)]
pub fn trust_also(der: Vec<u8>) {
    let mut extra = EXTRA.lock().unwrap_or_else(PoisonError::into_inner);
    assert!(
        !extra.0,
        "trust_also was called after the TLS settings were built; call it before any server starts"
    );
    extra.1.push(der);
}

/// The roots [`trust_also`] added; from now on it panics.
pub(crate) fn extra_roots() -> Vec<Vec<u8>> {
    let mut extra = EXTRA.lock().unwrap_or_else(PoisonError::into_inner);
    extra.0 = true;
    extra.1.clone()
}

/// The TLS client settings of the relay: the `ring` provider, the safe default protocol versions,
/// Mozilla's roots and the machine's, no client certificate. Made once (it reads the machine's
/// trust store, with blocking I/O) and kept; a failure is kept too.
pub(crate) fn client_config() -> anyhow::Result<Arc<rustls::ClientConfig>> {
    static CONFIG: OnceLock<Result<Arc<rustls::ClientConfig>, String>> = OnceLock::new();
    CONFIG
        .get_or_init(|| build_client_config().map_err(|e| format!("{e:#}")))
        .clone()
        .map_err(|e| anyhow::anyhow!(e))
}

fn build_client_config() -> anyhow::Result<Arc<rustls::ClientConfig>> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    for root in machine_roots().into_iter().chain(extra_roots()) {
        // (A root that does not parse is left out, as for the mail server.)
        let _ = roots.add(root.into());
    }
    // (Deprecated since rustls 0.23.48 for its lack of post-quantum key exchange, which a
    // cluster's own servers do not need; the named provider is what matters here.)
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(config))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    #[test]
    fn the_client_settings_are_made_without_a_process_default() {
        // (No provider is installed in the test process: the short way would panic.)
        let first = super::client_config().unwrap();
        // Built once: the same settings every time.
        assert!(Arc::ptr_eq(&first, &super::client_config().unwrap()));
    }
}

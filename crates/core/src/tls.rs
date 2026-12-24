// Project:   dfe-fetcher
// File:      crates/core/src/tls.rs
// Purpose:   The client TLS default every HTTPS source shares
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The `public-rest` default for a client of a source reached over HTTPS.

use scalo::crypto::CryptoProfile;
use scalo::tls::{ClientTlsConfig, TlsException, TrustChoice};

/// scalo's built-in `public-rest` exception, which a client trusting only the
/// stock OS CA roots takes on `cnsa2`, since every server it can verify then
/// has a public CA chain. scalo reserves the name, so a spelt-out copy is refused.
#[must_use]
pub fn public_rest_exception() -> Option<TlsException> {
    TlsException::built_in("public-rest").ok()
}

/// `tls` with [`public_rest_exception`] added when it names no exception, its
/// profile takes one, and it trusts the stock OS CA roots and no CA file.
/// `public-web` already offers what the exception adds, and scalo refuses an
/// exception that adds nothing to its profile, so that profile takes none.
#[must_use]
pub fn with_public_rest_default(tls: &ClientTlsConfig) -> ClientTlsConfig {
    with_public_rest(tls, os_roots_replaced())
}

/// Whether `SSL_CERT_FILE` or `SSL_CERT_DIR` replaces the OS roots, which is
/// one way a private CA reaches them.
fn os_roots_replaced() -> bool {
    ["SSL_CERT_FILE", "SSL_CERT_DIR"]
        .iter()
        .any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()))
}

/// [`with_public_rest_default`] with the OS roots' state given.
fn with_public_rest(tls: &ClientTlsConfig, os_roots_replaced: bool) -> ClientTlsConfig {
    let mut tls = tls.clone();
    let public_roots_only = matches!(tls.trust, TrustChoice::Native | TrustChoice::Platform)
        && tls.ca_paths.is_empty()
        && !os_roots_replaced;
    if public_roots_only
        && tls.exception.is_none()
        && tls.profile.takes_exceptions()
        && tls.profile != CryptoProfile::PublicWeb
    {
        tls.exception = public_rest_exception();
    }
    tls
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The `public-rest` exception reaches a client that trusts the stock OS
    /// CA roots alone, and never one with a CA file, replaced OS roots, its
    /// own exception or `cnsa2-strict`.
    #[test]
    fn the_public_rest_exception_reaches_only_a_client_on_the_public_roots() {
        let ca = || vec![std::path::PathBuf::from("/etc/tls/ca.pem")];
        let operator = TlsException::new("operator-ca", "the operator's API signs with RSA")
            .signatures(["public_pki"]);
        let cases = [
            (
                "native",
                ClientTlsConfig::default(),
                false,
                Some("public-rest"),
            ),
            (
                "platform",
                ClientTlsConfig {
                    trust: TrustChoice::Platform,
                    ..ClientTlsConfig::default()
                },
                false,
                Some("public-rest"),
            ),
            ("replaced OS roots", ClientTlsConfig::default(), true, None),
            (
                "bundle",
                ClientTlsConfig {
                    trust: TrustChoice::Bundle,
                    ca_paths: ca(),
                    ..ClientTlsConfig::default()
                },
                false,
                None,
            ),
            (
                "native with a CA file",
                ClientTlsConfig {
                    ca_paths: ca(),
                    ..ClientTlsConfig::default()
                },
                false,
                None,
            ),
            (
                "its own exception",
                ClientTlsConfig {
                    exception: Some(operator),
                    ..ClientTlsConfig::default()
                },
                false,
                Some("operator-ca"),
            ),
            (
                "cnsa2-strict",
                ClientTlsConfig {
                    profile: CryptoProfile::Cnsa2Strict,
                    ..ClientTlsConfig::default()
                },
                false,
                None,
            ),
            (
                "public-web",
                ClientTlsConfig {
                    profile: CryptoProfile::PublicWeb,
                    ..ClientTlsConfig::default()
                },
                false,
                None,
            ),
        ];
        for (case, tls, replaced, want) in cases {
            let tls = with_public_rest(&tls, replaced);
            assert_eq!(
                tls.exception.as_ref().map(TlsException::name),
                want,
                "{case}"
            );
        }
    }
}

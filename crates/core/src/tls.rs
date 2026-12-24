// Project:   dfe-fetcher
// File:      crates/core/src/tls.rs
// Purpose:   The client TLS default every HTTPS source shares
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The `public-rest` default for a client of a source reached over HTTPS.

use std::ffi::OsString;
use std::sync::Once;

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
    let replaced = os_roots_replaced(|name| std::env::var_os(name));
    let (tls, withheld_by) = with_public_rest(tls, replaced);
    if let Some(variable) = withheld_by {
        // Once: the exchange path rebuilds its config on every token request.
        static SAID: Once = Once::new();
        SAID.call_once(|| {
            tracing::info!(
                variable,
                "TLS exception public-rest not applied: the variable replaces the OS CA roots; \
                 a server on a public CA needs `exception: public-rest`"
            );
        });
    }
    tls
}

/// Which of `SSL_CERT_FILE` and `SSL_CERT_DIR` replace the OS roots, which is
/// one way a private CA reaches them.
fn os_roots_replaced(var: impl Fn(&str) -> Option<OsString>) -> Option<&'static str> {
    let set = |name| var(name).is_some_and(|value| !value.is_empty());
    match (set("SSL_CERT_FILE"), set("SSL_CERT_DIR")) {
        (true, true) => Some("SSL_CERT_FILE and SSL_CERT_DIR"),
        (true, false) => Some("SSL_CERT_FILE"),
        (false, true) => Some("SSL_CERT_DIR"),
        (false, false) => None,
    }
}

/// [`with_public_rest_default`] with the OS roots' state given, and the
/// variable that alone withheld the exception.
fn with_public_rest(
    tls: &ClientTlsConfig,
    replaced: Option<&'static str>,
) -> (ClientTlsConfig, Option<&'static str>) {
    let mut tls = tls.clone();
    let takes_default = matches!(tls.trust, TrustChoice::Native | TrustChoice::Platform)
        && tls.ca_paths.is_empty()
        && tls.exception.is_none()
        && tls.profile.takes_exceptions()
        && tls.profile != CryptoProfile::PublicWeb;
    if !takes_default {
        return (tls, None);
    }
    if replaced.is_none() {
        tls.exception = public_rest_exception();
    }
    (tls, replaced)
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
                None,
                Some("public-rest"),
            ),
            (
                "platform",
                ClientTlsConfig {
                    trust: TrustChoice::Platform,
                    ..ClientTlsConfig::default()
                },
                None,
                Some("public-rest"),
            ),
            (
                "replaced OS roots",
                ClientTlsConfig::default(),
                Some("SSL_CERT_FILE"),
                None,
            ),
            (
                "bundle",
                ClientTlsConfig {
                    trust: TrustChoice::Bundle,
                    ca_paths: ca(),
                    ..ClientTlsConfig::default()
                },
                None,
                None,
            ),
            (
                "native with a CA file",
                ClientTlsConfig {
                    ca_paths: ca(),
                    ..ClientTlsConfig::default()
                },
                None,
                None,
            ),
            (
                "its own exception",
                ClientTlsConfig {
                    exception: Some(operator),
                    ..ClientTlsConfig::default()
                },
                None,
                Some("operator-ca"),
            ),
            (
                "cnsa2-strict",
                ClientTlsConfig {
                    profile: CryptoProfile::Cnsa2Strict,
                    ..ClientTlsConfig::default()
                },
                None,
                None,
            ),
            (
                "public-web",
                ClientTlsConfig {
                    profile: CryptoProfile::PublicWeb,
                    ..ClientTlsConfig::default()
                },
                None,
                None,
            ),
            (
                "cnsa2-strict on replaced OS roots",
                ClientTlsConfig {
                    profile: CryptoProfile::Cnsa2Strict,
                    ..ClientTlsConfig::default()
                },
                Some("SSL_CERT_DIR"),
                None,
            ),
        ];
        for (case, tls, replaced, want) in cases {
            let (got, withheld_by) = with_public_rest(&tls, replaced);
            assert_eq!(
                got.exception.as_ref().map(TlsException::name),
                want,
                "{case}"
            );
            // The variable is reported only where it changed the outcome.
            let (untouched, _) = with_public_rest(&tls, None);
            let withheld = untouched.exception.is_some() && got.exception.is_none();
            assert_eq!(withheld_by, replaced.filter(|_| withheld), "{case}");
        }
    }

    #[test]
    fn the_variable_that_replaces_the_os_roots_is_named() {
        type Env = &'static [(&'static str, &'static str)];
        let cases: [(Env, Option<&str>); 5] = [
            (&[], None),
            (&[("SSL_CERT_FILE", ""), ("SSL_CERT_DIR", "")], None),
            (&[("SSL_CERT_FILE", "/ca.pem")], Some("SSL_CERT_FILE")),
            (&[("SSL_CERT_DIR", "/certs")], Some("SSL_CERT_DIR")),
            (
                &[("SSL_CERT_FILE", "/ca.pem"), ("SSL_CERT_DIR", "/certs")],
                Some("SSL_CERT_FILE and SSL_CERT_DIR"),
            ),
        ];
        for (env, want) in cases {
            let got = os_roots_replaced(|name| {
                env.iter()
                    .find(|(set, _)| *set == name)
                    .map(|(_, value)| OsString::from(value))
            });
            assert_eq!(got, want, "{env:?}");
        }
    }
}

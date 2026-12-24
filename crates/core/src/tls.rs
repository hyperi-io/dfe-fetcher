// Project:   dfe-fetcher
// File:      crates/core/src/tls.rs
// Purpose:   The client TLS default every HTTPS source shares
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The TLS exception a client of a source reached over HTTPS takes by default.

use std::ffi::OsString;
use std::path::Path;
use std::sync::Once;

use scalo::crypto::{CryptoProfile, ExceptionAxis};
use scalo::tls::{ClientTlsConfig, TlsException, TrustChoice};

/// scalo's built-in `public-rest` exception, which a client trusting only the
/// stock OS CA roots takes on `cnsa2`, since every server it can verify then
/// has a public CA chain. scalo reserves the name, so a spelt-out copy is refused.
#[must_use]
pub fn public_rest_exception() -> Option<TlsException> {
    TlsException::built_in("public-rest").ok()
}

/// What a ClickHouse store takes instead of `public-rest`: the same additions,
/// then `secp256r1`, which ClickHouse 24.8 and 25.3 offer alone over HTTPS.
#[must_use]
pub fn clickhouse_public_exception() -> Option<TlsException> {
    let public = public_rest_exception()?;
    let exception = TlsException::new(
        "clickhouse-public",
        "a public ClickHouse's CA chain, and x25519 or secp256r1 key exchange",
    )
    .signatures(public.names(ExceptionAxis::Signatures).iter().cloned())
    .groups(public.names(ExceptionAxis::Groups).iter().cloned())
    .groups(["secp256r1"]);
    Some(exception)
}

/// `tls` with [`public_rest_exception`] added when it names no exception, its
/// profile takes one, and it trusts the stock OS CA roots and no CA file.
/// `public-web` already offers what the exception adds, and scalo refuses an
/// exception that adds nothing to its profile, so that profile takes none.
#[must_use]
pub fn with_public_rest_default(tls: &ClientTlsConfig) -> ClientTlsConfig {
    // Once: the exchange path rebuilds its config on every token request.
    static SAID: Once = Once::new();
    with_default(tls, public_rest_exception(), &SAID)
}

/// [`with_public_rest_default`] adding [`clickhouse_public_exception`].
#[must_use]
pub fn with_clickhouse_default(tls: &ClientTlsConfig) -> ClientTlsConfig {
    static SAID: Once = Once::new();
    with_default(tls, clickhouse_public_exception(), &SAID)
}

/// `tls` with `exception` added where the default applies, saying once when
/// the environment alone withheld it.
fn with_default(
    tls: &ClientTlsConfig,
    exception: Option<TlsException>,
    said: &Once,
) -> ClientTlsConfig {
    let replaced = os_roots_replaced(|name| std::env::var_os(name));
    let name = exception.as_ref().map(|e| e.name().to_owned());
    let (tls, withheld_by) = with_exception(tls, exception, replaced);
    if let (Some(variable), Some(withheld)) = (withheld_by, name) {
        said.call_once(|| {
            tracing::info!(
                variable,
                withheld,
                "TLS default exception not applied: the variable replaces the OS CA roots, so \
                 name an exception for a server on a public CA"
            );
        });
    }
    tls
}

/// What a path field holding PEM text is refused with.
pub const PEM_IN_PATH: &str = "holds PEM text or a line break where a file path belongs";

/// The path field of `tls` holding a PEM header or a line break, so the load
/// can refuse it by name: an error naming the path would print a pasted key.
#[must_use]
pub fn pem_in_a_path_field(tls: &ClientTlsConfig) -> Option<&'static str> {
    let pasted = |path: &Path| {
        let text = path.to_string_lossy();
        text.contains("-----BEGIN") || text.contains(['\n', '\r'])
    };
    if tls.ca_paths.iter().any(|path| pasted(path)) {
        Some("ca_paths")
    } else if tls.client_cert_path.as_deref().is_some_and(pasted) {
        Some("client_cert_path")
    } else if tls.client_key_path.as_deref().is_some_and(pasted) {
        Some("client_key_path")
    } else {
        None
    }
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

/// [`with_default`] with the OS roots' state given, and the variable that
/// alone withheld the exception.
fn with_exception(
    tls: &ClientTlsConfig,
    exception: Option<TlsException>,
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
        tls.exception = exception;
    }
    (tls, replaced)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A default exception reaches a client that trusts the stock OS
    /// CA roots alone, and never one with a CA file, replaced OS roots, its
    /// own exception or `cnsa2-strict`.
    #[test]
    fn a_default_exception_reaches_only_a_client_on_the_public_roots() {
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
        for default in [public_rest_exception(), clickhouse_public_exception()] {
            let name = default.as_ref().expect("a default").name().to_owned();
            for (case, tls, replaced, want) in &cases {
                // A row wanting `public-rest` wants whichever default was given.
                let want = want.map(|w| if w == "public-rest" { name.as_str() } else { w });
                let (got, withheld_by) = with_exception(tls, default.clone(), *replaced);
                assert_eq!(
                    got.exception.as_ref().map(TlsException::name),
                    want,
                    "{name}, {case}"
                );
                // The variable is reported only where it changed the outcome.
                let (untouched, _) = with_exception(tls, default.clone(), None);
                let withheld = untouched.exception.is_some() && got.exception.is_none();
                assert_eq!(withheld_by, replaced.filter(|_| withheld), "{name}, {case}");
            }
        }
    }

    /// The ClickHouse default resolves on the profile, and adds `secp256r1`
    /// after what `public-rest` adds.
    #[test]
    fn the_clickhouse_default_is_public_rest_then_secp256r1() {
        let rest = public_rest_exception().expect("built in");
        let clickhouse = clickhouse_public_exception().expect("built from it");
        assert_eq!(
            clickhouse.names(ExceptionAxis::Signatures),
            rest.names(ExceptionAxis::Signatures)
        );
        let mut groups = rest.names(ExceptionAxis::Groups).to_vec();
        groups.push("secp256r1".to_owned());
        assert_eq!(clickhouse.names(ExceptionAxis::Groups), groups);
        let tls = ClientTlsConfig {
            exception: Some(clickhouse),
            ..ClientTlsConfig::default()
        };
        tls.client_tls()
            .and_then(|tls| tls.profile_settings())
            .expect("cnsa2 takes it");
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

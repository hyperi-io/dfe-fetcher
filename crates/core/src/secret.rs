// Project:   dfe-fetcher
// File:      crates/core/src/secret.rs
// Purpose:   A credential spec resolved once, on first use, through the resolver an I/O crate supplies
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The once-resolved secret.
//!
//! A credential spec (`vault:<mount>/<path>:<key>` and its `bao:` and
//! `openbao:` spellings, `env:VAR`, `file:<path>`, or a literal) is resolved
//! the first time it is read and held for the life of its owner, so a vault
//! round trip happens once per process, not once per tick. The cell is here;
//! the resolver is the I/O crate's, named by the type parameter, so core never
//! reaches a vault or the environment itself.
//!
//! The first path segment is the KV v2 mount. A `data/` segment after it is
//! accepted and ignored.

use std::fmt;
use std::marker::PhantomData;

use scalo::SensitiveString;
use tokio::sync::OnceCell;

use crate::error::{Error, Result};

/// Turns a credential spec into its plaintext.
pub trait ResolveSecret {
    /// Resolve `spec`; a spec that does not resolve is a credential error.
    fn resolve(spec: &str) -> impl Future<Output = Result<SensitiveString>> + Send;
}

/// scalo's secret resolver (`vault:...`, `env:VAR`, `file:path`, or a literal)
/// as the cell's resolver.
#[derive(Debug)]
pub struct ScaloSecrets;

impl ResolveSecret for ScaloSecrets {
    async fn resolve(spec: &str) -> Result<SensitiveString> {
        scalo::secrets::resolve(spec)
            .await
            .map(SensitiveString::from)
            .map_err(|e| Error::Credential(e.to_string()))
    }
}

/// A credential spec resolved on first use through scalo.
pub type ScaloSecret = Secret<ScaloSecrets>;

/// A credential spec resolved on first use through `R`.
pub struct Secret<R> {
    spec: SensitiveString,
    resolved: OnceCell<SensitiveString>,
    resolver: PhantomData<fn() -> R>,
}

impl<R> fmt::Debug for Secret<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Secret")
            .field("resolved", &self.resolved.initialized())
            .finish_non_exhaustive()
    }
}

impl<R: ResolveSecret> Secret<R> {
    /// Wrap a spec.
    #[must_use]
    pub fn new(spec: SensitiveString) -> Self {
        Self {
            spec,
            resolved: OnceCell::new(),
            resolver: PhantomData,
        }
    }

    /// The plaintext value, resolving the spec the first time.
    ///
    /// # Errors
    ///
    /// Returns the resolver's error when the spec does not resolve.
    pub async fn value(&self) -> Result<&str> {
        let resolved = self
            .resolved
            .get_or_try_init(|| R::resolve(self.spec.expose()))
            .await?;
        Ok(resolved.expose())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::error::Error;

    /// Upper-cases a spec and refuses one starting with `missing:`.
    struct Upper;

    impl ResolveSecret for Upper {
        fn resolve(spec: &str) -> impl Future<Output = Result<SensitiveString>> + Send {
            std::future::ready(match spec.strip_prefix("missing:") {
                Some(name) => Err(Error::Credential(format!("`{name}` is not set"))),
                None => Ok(SensitiveString::from(spec.to_ascii_uppercase())),
            })
        }
    }

    static CALLS: AtomicUsize = AtomicUsize::new(0);

    /// `Upper`, counting its calls. Only the test that reads `CALLS` uses it, so a test
    /// running beside it on another thread cannot move the count.
    struct CountedUpper;

    impl ResolveSecret for CountedUpper {
        fn resolve(spec: &str) -> impl Future<Output = Result<SensitiveString>> + Send {
            CALLS.fetch_add(1, Ordering::SeqCst);
            Upper::resolve(spec)
        }
    }

    #[tokio::test]
    async fn a_spec_resolves_once_and_the_plaintext_never_reaches_debug() {
        let secret: Secret<CountedUpper> =
            Secret::new(SensitiveString::from("Driver=x;Server=y".to_owned()));
        let before = CALLS.load(Ordering::SeqCst);
        assert_eq!(secret.value().await.unwrap(), "DRIVER=X;SERVER=Y");
        assert_eq!(secret.value().await.unwrap(), "DRIVER=X;SERVER=Y");
        assert_eq!(
            CALLS.load(Ordering::SeqCst) - before,
            1,
            "the resolver runs once per secret"
        );
        let debug = format!("{secret:?}");
        assert!(
            !debug.contains("Server=y") && !debug.contains("SERVER=Y"),
            "neither the spec nor the value is printed"
        );
    }

    #[tokio::test]
    async fn a_literal_resolves_to_itself_and_an_unset_env_reference_is_a_credential_error() {
        let secret = ScaloSecret::new(SensitiveString::from("Driver=x;Server=y".to_owned()));
        assert_eq!(secret.value().await.unwrap(), "Driver=x;Server=y");
        let unset = ScaloSecret::new(SensitiveString::from(
            "env:DFE_FETCHER_CORE_TEST_UNSET_VARIABLE".to_owned(),
        ));
        assert!(matches!(
            unset.value().await.unwrap_err(),
            Error::Credential(_)
        ));
    }

    #[tokio::test]
    async fn a_spec_that_does_not_resolve_is_the_resolvers_error_every_time() {
        let secret: Secret<Upper> = Secret::new(SensitiveString::from("missing:VAR".to_owned()));
        let err = secret.value().await.unwrap_err();
        assert!(
            matches!(err, Error::Credential(_)),
            "an unresolved spec is a credential error"
        );
        assert!(
            err.to_string().contains("`VAR` is not set"),
            "the error names the unset variable"
        );
        assert!(
            secret.value().await.is_err(),
            "a failed resolution is not cached as a value"
        );
    }
}

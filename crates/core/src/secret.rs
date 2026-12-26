// Project:   dfe-fetcher
// File:      crates/core/src/secret.rs
// Purpose:   A credential spec resolved once, on first use, through scalo's resolver
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The once-resolved secret.
//!
//! A credential spec (`vault:<mount>/<path>:<key>` and its `bao:` and
//! `openbao:` spellings, `env:VAR`, `file:<path>`, or a literal) is resolved
//! the first time it is read and held for the life of its owner, so a vault
//! round trip happens once per process, not once per tick.
//!
//! The first path segment is the KV v2 mount. A `data/` segment after it is
//! accepted and ignored.

use std::fmt;

use scalo::SensitiveString;
use tokio::sync::OnceCell;

use crate::error::{Error, Result};

/// A credential spec resolved on first use through scalo.
pub struct Secret {
    spec: SensitiveString,
    resolved: OnceCell<SensitiveString>,
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Secret")
            .field("resolved", &self.resolved.initialized())
            .finish_non_exhaustive()
    }
}

impl Secret {
    /// Wrap a spec.
    #[must_use]
    pub fn new(spec: SensitiveString) -> Self {
        Self {
            spec,
            resolved: OnceCell::new(),
        }
    }

    /// The plaintext value, resolving the spec the first time.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Credential`] when the spec does not resolve.
    pub async fn value(&self) -> Result<&str> {
        let resolved = self
            .resolved
            .get_or_try_init(|| async {
                scalo::secrets::resolve(self.spec.expose())
                    .await
                    .map(SensitiveString::from)
                    .map_err(|e| Error::Credential(e.to_string()))
            })
            .await?;
        Ok(resolved.expose())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A spec that does not resolve is tried again at the next read, and one
    /// that did is never read from its store again.
    #[tokio::test]
    async fn a_spec_resolves_once_and_the_plaintext_never_reaches_debug() {
        let dir = tempfile::TempDir::new().unwrap();
        let store = dir.path().join("dsn");
        let secret = Secret::new(format!("file:{}", store.display()).into());
        for _ in 0..2 {
            assert!(matches!(secret.value().await, Err(Error::Credential(_))));
        }
        std::fs::write(&store, "Driver=x;Server=y").unwrap();
        assert_eq!(secret.value().await.unwrap(), "Driver=x;Server=y");
        std::fs::write(&store, "rotated").unwrap();
        assert_eq!(secret.value().await.unwrap(), "Driver=x;Server=y");
        assert!(!format!("{secret:?}").contains("Server=y"));
    }

    #[tokio::test]
    async fn a_literal_resolves_to_itself_and_an_unset_env_reference_is_a_credential_error() {
        let secret = Secret::new("Driver=x;Server=y".into());
        assert_eq!(secret.value().await.unwrap(), "Driver=x;Server=y");
        let unset = Secret::new("env:DFE_FETCHER_CORE_TEST_UNSET_VARIABLE".into());
        assert!(matches!(
            unset.value().await.unwrap_err(),
            Error::Credential(_)
        ));
    }
}

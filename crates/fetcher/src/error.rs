// Project:   dfe-fetcher
// File:      crates/fetcher/src/error.rs
// Purpose:   Centralised error types
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Centralised error types for dfe-fetcher.
//!
//! Uses `thiserror` for ergonomic error derivation with automatic
//! `From` implementations for common conversions.

use thiserror::Error;

/// Main error type for dfe-fetcher.
#[derive(Error, Debug)]
pub enum Error {
    /// Configuration loading or validation error.
    #[error("configuration error: {0}")]
    Config(String),

    /// Source fetch error (API call to external service failed).
    #[error("source error: {0}")]
    Source(String),

    /// Authentication/credential error for external services.
    #[error("credential error: {0}")]
    Credential(String),

    /// I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// The transport is unusable for every record: closed, timed out, the
    /// broker or topic gone, not authorised. The tick aborts with no
    /// checkpoint and the scheduler re-fetches.
    #[error("transport error: {0}")]
    Transport(String),

    /// The transport refused ONE record for what the record is (its size,
    /// its format) and would refuse it again: the record is dead-lettered
    /// whole and the rest of the batch goes on.
    #[error("transport refused the record: {0}")]
    TransportRecord(String),

    /// The destination is full and the batch must be held.
    ///
    /// Distinct from [`Error::Transport`] because it is not a delivery failure:
    /// the records are still good and the cursor must NOT advance past them.
    /// Never dead-lettered -- a DLQ is for records that cannot be delivered,
    /// and on the direct transport there is no broker holding one.
    #[error("destination backpressured: {0}")]
    Backpressured(String),

    /// The record splits into more objects than the memory limit can ever hold.
    #[error(
        "the record splits into more objects than fit in the memory limit ({limit} bytes); send fewer in one request"
    )]
    OverBudget {
        /// The memory limit.
        limit: u64,
    },

    /// Cursor store error.
    #[error("cursor error: {0}")]
    Cursor(String),

    /// Shutdown requested.
    #[error("shutdown requested")]
    Shutdown,

    /// Dead letter queue error.
    #[error("DLQ error: {0}")]
    Dlq(#[from] scalo::dlq::DlqError),

    /// An error raised inside the source framework (a shape, the batcher, the
    /// rules or a checkpoint), carried whole so its typed HTTP status survives
    /// to the metrics label.
    #[error(transparent)]
    Framework(#[from] dfe_fetcher_core::Error),
}

/// Longest error text one log line takes, as long as the HTTP error body read.
const LOGGED_BYTES: usize = 4096;

/// Result type alias for dfe-fetcher operations.
pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    /// The bounded `code` label of `dfe_fetcher_api_errors_total` for this
    /// failure: a framework error carries its TYPED classification (`throttle`,
    /// `4xx`, `5xx`, `timeout`, `origin_refused`, `oversize_page`,
    /// `page_ceiling`, `soap_fault`), and anything else -- a transport, a checkpoint write --
    /// is not an HTTP answer, so it is a `timeout` or `network` by its text.
    #[must_use]
    pub fn api_error_code(&self) -> &'static str {
        match self {
            Error::Framework(inner) => inner.api_error_code(),
            other => dfe_fetcher_core::error::non_http_error_code(&other.to_string()),
        }
    }

    /// The error as text for a log line, cut where it quotes a provider at length.
    #[must_use]
    pub fn logged(&self) -> String {
        let text = self.to_string();
        if text.len() <= LOGGED_BYTES {
            return text;
        }
        let head = &text[..text.floor_char_boundary(LOGGED_BYTES)];
        format!("{head}... ({} bytes)", text.len())
    }
}

impl From<String> for Error {
    fn from(s: String) -> Self {
        Error::Config(s)
    }
}

impl From<&str> for Error {
    fn from(s: &str) -> Self {
        Error::Config(s.to_string())
    }
}

impl From<scalo::yaml::YamlError> for Error {
    fn from(err: scalo::yaml::YamlError) -> Self {
        Error::Config(format!("YAML parse error: {err}"))
    }
}

impl From<serde_json::Error> for Error {
    fn from(err: serde_json::Error) -> Self {
        Error::Source(format!("JSON error: {err}"))
    }
}

impl From<scalo::secrets::CredentialError> for Error {
    fn from(e: scalo::secrets::CredentialError) -> Self {
        Error::Credential(e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_error_display() {
        let err = Error::Source("API rate limited".to_string());
        assert_eq!(err.to_string(), "source error: API rate limited");
    }

    #[test]
    fn test_error_from_string() {
        let err: Error = "test error".into();
        assert!(matches!(err, Error::Config(_)));
    }

    #[test]
    fn a_logged_error_is_cut_on_a_character_boundary() {
        for (text, want) in [
            ("short".to_owned(), "source error: short".to_owned()),
            (
                format!("x{}", "\u{e9}".repeat(LOGGED_BYTES)),
                format!(
                    "source error: x{}... ({} bytes)",
                    "\u{e9}".repeat((LOGGED_BYTES - 15) / 2),
                    2 * LOGGED_BYTES + 15
                ),
            ),
        ] {
            assert_eq!(Error::Source(text).logged(), want);
        }
    }

    // --- Display tests for all variants ---

    #[test]
    fn test_display_config() {
        let err = Error::Config("bad yaml".to_string());
        assert_eq!(err.to_string(), "configuration error: bad yaml");
    }

    #[test]
    fn test_display_source() {
        let err = Error::Source("API down".to_string());
        assert_eq!(err.to_string(), "source error: API down");
    }

    #[test]
    fn test_display_credential() {
        let err = Error::Credential("expired token".to_string());
        assert_eq!(err.to_string(), "credential error: expired token");
    }

    #[test]
    fn test_display_transport() {
        let err = Error::Transport("gRPC channel closed".to_string());
        assert_eq!(err.to_string(), "transport error: gRPC channel closed");
    }

    #[test]
    fn test_display_cursor() {
        let err = Error::Cursor("file locked".to_string());
        assert_eq!(err.to_string(), "cursor error: file locked");
    }

    #[test]
    fn test_display_shutdown() {
        let err = Error::Shutdown;
        assert_eq!(err.to_string(), "shutdown requested");
    }

    #[test]
    fn test_display_io() {
        let err = Error::Io(std::io::Error::new(std::io::ErrorKind::NotFound, "gone"));
        assert_eq!(err.to_string(), "I/O error: gone");
    }

    // --- From conversions ---

    #[test]
    fn test_from_serde_yaml_error() {
        let yaml_err = scalo::yaml::from_str::<serde_json::Value>(
            "{{{{",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .unwrap_err();
        let err: Error = yaml_err.into();
        match &err {
            Error::Config(msg) => assert!(
                msg.starts_with("YAML parse error"),
                "expected YAML parse error prefix, got: {msg}"
            ),
            other => panic!("expected Error::Config, got: {other:?}"),
        }
    }

    #[test]
    fn test_from_serde_json_error() {
        let json_err = serde_json::from_str::<serde_json::Value>("{bad}").unwrap_err();
        let err: Error = json_err.into();
        match &err {
            Error::Source(msg) => assert!(
                msg.starts_with("JSON error"),
                "expected JSON error prefix, got: {msg}"
            ),
            other => panic!("expected Error::Source, got: {other:?}"),
        }
    }

    #[test]
    fn test_from_io_error() {
        let io_err = std::io::Error::new(std::io::ErrorKind::PermissionDenied, "denied");
        let err: Error = io_err.into();
        assert!(matches!(err, Error::Io(_)));
    }

    #[test]
    fn test_from_str_ref() {
        let err: Error = "some config issue".into();
        assert!(matches!(err, Error::Config(ref s) if s == "some config issue"));
    }

    #[test]
    fn test_from_owned_string() {
        let err: Error = String::from("owned error").into();
        assert!(matches!(err, Error::Config(ref s) if s == "owned error"));
    }
}

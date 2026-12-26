// Project:   dfe-fetcher
// File:      crates/fetcher/src/config/unknown.rs
// Purpose:   Which config file keys and env vars nothing reads
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The config is read twice over: by the fetcher's own `Config`, and by
//! scalo's runtime. A key is unread when neither takes it.

use std::collections::BTreeMap;

use scalo::dlq::FileDlqConfig;
use scalo::metrics::MetricsSettings;
use serde::{Deserialize, Serialize};

use super::{Config, ENV_PREFIX, KafkaTlsConfig};
use crate::error::{Error, Result};

/// The top-level keys scalo reads from the file and `Config` has no field for.
/// scalo publishes no such list, so a section it gains is added here.
const SCALO_KEYS: &[&str] = &[
    "app_env",
    "deployment",
    "edge",
    "expression",
    "geoip",
    "health",
    "http_client",
    "http_server",
    "log_format",
    "log_level",
    "logger",
    "memory",
    "otel_tracing",
    "parse",
    "secrets",
    "shutdown",
    "sink_stack",
    "tls",
    "transport",
    "version_check",
];

/// The sections read a second time: by scalo's own types, and by name under a
/// flattened struct, where serde drops an unknown key without reporting it.
#[derive(Default, Deserialize)]
#[serde(default)]
struct Shared {
    metrics: Option<MetricsSettings>,
    kafka: Option<SharedKafka>,
    dlq: Option<SharedDlq>,
}

/// The keys of a section, by name.
type Keys = BTreeMap<String, serde_json::Value>;

#[derive(Default, Deserialize)]
#[serde(default)]
struct SharedDlq {
    /// `FileDlqConfig` flattens its write options.
    file: Option<Keys>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct SharedKafka {
    /// `KafkaTlsConfig` flattens scalo's TLS section.
    tls: Option<Keys>,
}

/// The keys of a file that nothing reads.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Unread {
    /// Dotted paths inside a section, which refuse the load.
    pub(super) nested: Vec<String>,
    /// Top-level keys no section is called, which are warned of.
    pub(super) top_level: Vec<String>,
}

/// Sort `ignored`, the keys `Config` took no field for in `content`, into what
/// nothing reads. `origin` names the file in errors.
pub(super) fn unread(content: &str, origin: &str, ignored: &[String]) -> Result<Unread> {
    let shared =
        scalo::yaml::from_str_reporting::<Shared>(content, origin, scalo::yaml::Profile::Config)
            .map_err(|e| Error::Config(format!("YAML parse error: {e}")))?;

    let mut unread = Unread::default();
    let mut shared_ignored = Vec::new();
    for key in ignored.iter().map(|key| dotted(key)) {
        match key.split_once('.') {
            Some(("metrics", _)) => shared_ignored.push(key),
            Some(_) => unread.nested.push(key),
            None if SCALO_KEYS.contains(&key.as_str()) => {}
            None => unread.top_level.push(key),
        }
    }
    // A key only scalo's type takes is read, and so is one only ours takes. What
    // is left is a key scalo's type skipped under a path ours skipped too.
    unread.nested.extend(
        shared
            .unknown_keys
            .iter()
            .map(|key| dotted(key))
            .filter(|key| key.starts_with("metrics.") && under_any(key, &shared_ignored)),
    );
    if let Some(tls) = shared.value.kafka.and_then(|kafka| kafka.tls) {
        unread
            .nested
            .extend(unfielded::<KafkaTlsConfig>("kafka.tls", &tls)?);
    }
    if let Some(file) = shared.value.dlq.and_then(|dlq| dlq.file) {
        unread
            .nested
            .extend(unfielded::<FileDlqConfig>("dlq.file", &file)?);
    }
    Ok(unread)
}

/// The config keys and environment variables of a merged config that nothing
/// reads.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct UnreadMerged {
    /// Dotted paths no variable set.
    pub(super) keys: Vec<String>,
    /// Nested variables, by the name they were set under. A flat one is left
    /// out: the flat overrides read those.
    pub(super) variables: Vec<String>,
}

/// What nothing reads in `merged`, a config with the environment laid over it.
/// `files` says `merged` has the settings files too. Without them a variable set
/// every key, one inside a map the variable holds included.
///
/// # Errors
///
/// Names every key and variable under `kafka.tls`, because a producer would
/// run without the CA or client certificate it was given.
pub(super) fn unread_merged(merged: &figment::Figment, files: bool) -> Result<UnreadMerged> {
    const ORIGIN: &str = "the merged config";
    let merged: serde_json::Value = merged
        .extract()
        .map_err(|_| Error::Config(format!("{ORIGIN} is not a config")))?;
    let set = env_names();
    let split = |ignored: Vec<String>| {
        let mut variables: Vec<String> = set
            .iter()
            .filter(|(key, _)| key.contains('.') && under_any(key, &ignored))
            .map(|(_, name)| name.clone())
            .collect();
        let from_env = |path: &String| set.iter().any(|(key, _)| under(key, path));
        let mut keys: Vec<String> = ignored.into_iter().filter(|key| !from_env(key)).collect();
        if !files {
            for (key, name) in &set {
                let before = keys.len();
                keys.retain(|path| !under(path, key));
                if keys.len() < before {
                    variables.push(name.clone());
                }
            }
        }
        UnreadMerged { keys, variables }
    };

    if let Some(tls) = merged.pointer("/kafka/tls").and_then(|tls| tls.as_object()) {
        let tls = tls.clone().into_iter().collect();
        let UnreadMerged { keys, variables } =
            split(unfielded::<KafkaTlsConfig>("kafka.tls", &tls)?);
        let refused = [keys, variables].concat();
        if !refused.is_empty() {
            return Err(Error::Config(format!(
                "unknown config key `{}`: nothing reads it, check its spelling",
                refused.join("`, `")
            )));
        }
    }

    let ignored = || -> Result<Vec<String>> {
        let content = merged.to_string();
        let (_, ignored) = Config::parse_yaml(&content, ORIGIN)?;
        let unread = unread(&content, ORIGIN, &ignored)?;
        Ok([unread.nested, unread.top_level].concat())
    };
    // The merge has loaded by now, so a second parse that fails costs only the
    // warning, and its error could quote a secret.
    Ok(split(ignored().unwrap_or_default()))
}

/// Each variable the config reads, as the dotted key it sets and its name. An
/// empty one counts as unset.
fn env_names() -> Vec<(String, String)> {
    std::env::vars_os()
        .filter(|(_, value)| !value.is_empty())
        .filter_map(|(name, _)| {
            let name = name.into_string().ok()?;
            let key = name.get(ENV_PREFIX.len()..)?.strip_prefix('_')?;
            if !name[..ENV_PREFIX.len()].eq_ignore_ascii_case(ENV_PREFIX) {
                return None;
            }
            let key = key.trim_start_matches('_').replace("__", ".");
            Some((key.to_lowercase(), name))
        })
        .collect()
}

/// The `keys` of the section at `path` that `T` serialises no field for.
fn unfielded<T: Default + Serialize>(path: &str, keys: &Keys) -> Result<Vec<String>> {
    let fields =
        serde_json::to_value(T::default()).map_err(|e| Error::Config(format!("{path}: {e}")))?;
    Ok(keys
        .keys()
        .filter(|key| fields.get(key.as_str()).is_none())
        .map(|key| format!("{path}.{key}"))
        .collect())
}

/// `path` without the `?` serde_ignored writes for each `Option` it passes
/// through.
fn dotted(path: &str) -> String {
    path.split('.')
        .filter(|segment| *segment != "?")
        .collect::<Vec<_>>()
        .join(".")
}

/// Whether `key` is one of `paths` or sits under one.
fn under_any(key: &str, paths: &[String]) -> bool {
    paths.iter().any(|path| under(key, path))
}

/// Whether `key` is `path` or sits under it.
fn under(key: &str, path: &str) -> bool {
    key.strip_prefix(path)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
}

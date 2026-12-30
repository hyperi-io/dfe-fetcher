// Project:   dfe-fetcher
// File:      crates/fetcher/src/config/mod.rs
// Purpose:   Configuration loading and validation
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Configuration management using scalo's 7-layer cascade.
//!
//! Priority (highest to lowest):
//! 1. CLI arguments
//! 2. Flat env overrides (`DFE_FETCHER_KAFKA_BROKERS`, see [`ApplyFlatEnv`])
//! 3. Nested env vars, `__` between levels, either separator after the prefix:
//!    `DFE_FETCHER__SOURCES__AWS__ACCESS_KEY_ID` and
//!    `DFE_FETCHER_SOURCES__AWS__ACCESS_KEY_ID` (the docs form) reach the same
//!    key
//! 4. `./.env` in the working directory, never a parent's, when no `--config`
//!    is given
//! 5. The file named by `--config`, else settings.{env}.yaml / settings.yaml /
//!    defaults.yaml from the scalo cascade
//! 6. Hard-coded defaults
//!
//! Layer 3 applies on BOTH load paths. `--config` reads the fetcher's own
//! sections straight from the file, not through the scalo cascade, so without
//! the env merge in `apply_nested_env` every env var above would be silently
//! dropped in exactly the deployment that sets them. The file is also the
//! cascade's settings layer, where the runtime reads `version_check` and
//! `metrics`.

pub mod builtin;
pub mod resolve;
mod signed_files;
mod unknown;

pub use builtin::{Block, BuiltinInstance, REGISTRY};
pub use signed_files::{
    ClosedGap, MAX_RECORD, SignedFilesConfig, SignedSite, SignedSiteWrites, SiteKeys,
};
pub(crate) use signed_files::{largest_kept_whole, write_keys};

use std::collections::{BTreeMap, BTreeSet, HashMap};

use dfe_fetcher_core::autoparse::explain_duplicate;
use dfe_fetcher_core::batch::AccumulateConfig;
use dfe_fetcher_core::envelope::OversizePolicy;
use dfe_fetcher_db::DbInstance;
use dfe_fetcher_file::FileInstance;
use dfe_fetcher_rest::RestInstance;
use dfe_fetcher_rest::profile::SignaturePreset;
use scalo::config;
use scalo::config::flat_env::{self, ApplyFlatEnv};
use scalo::config::sensitive::SensitiveString;
use scalo::dlq::DlqConfig;
use scalo::transport::AcknowledgementsConfig;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

/// Environment variable prefix for configuration.
pub const ENV_PREFIX: &str = "DFE_FETCHER";

/// The hot-reloadable config handle every component holds.
pub type SharedConfig = scalo::config::shared::SharedConfig<Config>;

/// Main configuration struct.
///
/// ## Hot-reload behaviour
///
/// The config file is re-read on SIGHUP, when the file changes, and every
/// `config_reload_secs` when that is set. A reload that does not validate is
/// refused and the running config kept, and an intake that cannot start on its
/// new settings goes back to its last working ones, or stays stopped when its
/// token, `allow_unauthenticated`, `allow_insecure_transport` or TLS changed.
/// While a reloaded `ingest.auth_token` does not resolve, a listener that had a
/// token keeps running on it and one that had none is stopped.
/// Not every setting takes effect without a restart.
///
/// **Hot-reloaded:**
/// - `scheduler.default_interval_secs`, `scheduler.jitter_percent`,
///   `cursor.default_window_hours`, `cursor.on_missing_cursor` -- the scheduler
///   re-reads them on each tick
/// - `sources.*.filter`, `output.routes`, `output.topic_suffix`,
///   `kafka.topic_suffix`, `org_id`, `default_org_id`, `unwrap_nested_json`,
///   `accumulate`, `oversize`, `self_regulation` -- each source re-reads them
///   on each tick, and `org_id` and `default_org_id` are also re-read for each
///   extractor record
/// - adding, removing or changing a source, `enabled` and credentials
///   included -- its fetch task is started, stopped or rebuilt, its `env:` and
///   `vault:` specs resolved first
/// - `ingest.*` -- the listener is closed and started again, `auth_token`
///   resolved first
/// - `signed_files.*` -- the reader is closed and opened again, each
///   `public_keys_file` read afresh
/// - `extractors.*` -- a container extractor added, removed or changed is
///   started, stopped or replaced, and the Vector extractor is rebuilt, as it
///   is when the topic suffix changes
///
/// **Requires pod restart:**
/// - `output.*` other than the two above -- transports and destinations are
///   built at startup
/// - `kafka.*` other than `topic_suffix` -- transport config bound at startup
/// - `metrics.*` -- metrics server binds at startup
/// - `instance_id` -- cursor key prefix set at startup
/// - `cursor.directory` -- cursor store created at startup
/// - `scheduler.max_concurrent_fetches` -- semaphore created at startup
/// - `dlq.*` -- DLQ created at startup
/// - `memory.*` -- memory guard created at startup
/// - `config_reload_secs` -- the reloader's own intervals are set at startup
/// - `rest_client.*` -- the REST client and credential exchange client are
///   built at startup
/// - `scaling.*` -- scaling pressure is built at startup
/// - `health.*` -- the list is handed to scalo at startup
/// - `version_check.*` -- the check is set up at startup
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct Config {
    /// Scheduler configuration.
    pub scheduler: SchedulerConfig,

    /// Native source modules configuration.
    pub sources: SourcesConfig,

    /// External extractors configuration (containers, vector).
    pub extractors: ExtractorsConfig,

    /// HTTP ingest server configuration (for container extractors to post data).
    pub ingest: IngestConfig,

    /// Signed files from remote sites, read from a folder.
    pub signed_files: SignedFilesConfig,

    /// Components whose failure shows in health and never fails `/readyz`, read
    /// at startup. A list here replaces the default, which names the readers of
    /// signed files.
    #[serde(default = "default_health")]
    pub health: scalo::health::HealthConfig,

    /// Kafka producer configuration (output).
    pub kafka: KafkaConfig,

    /// Metrics configuration.
    pub metrics: MetricsConfig,

    /// Dead letter queue configuration.
    #[serde(default = "default_dlq")]
    pub dlq: DlqConfig,

    /// Periodic config reload interval in seconds (0 = disabled, SIGHUP only).
    #[serde(default)]
    pub config_reload_secs: u64,

    /// Instance identity for cursor isolation across multiple fetcher pods.
    /// Auto-derived from source config if omitted.
    #[serde(default)]
    pub instance_id: Option<String>,

    /// The org every record this instance emits belongs to, stamped as
    /// `_org_id`. The engine fills it from the org of the source the instance
    /// polls. Unset, null or empty takes `default_org_id`.
    #[serde(default)]
    pub org_id: Option<String>,

    /// The org a record takes when `org_id` binds none.
    #[serde(default = "default_org_id")]
    pub default_org_id: String,

    /// Output transport configuration.
    #[serde(default)]
    pub output: OutputConfig,

    /// Cursor store configuration.
    #[serde(default)]
    pub cursor: CursorConfig,

    /// Scaling pressure served at `/scaling/pressure` for an external autoscaler
    /// to read. The chart declares no KEDA trigger against it.
    #[serde(default)]
    pub scaling: scalo::scaling::ScalingPressureConfig,

    /// Recursively unwrap double-serialised JSON string fields before delivery.
    ///
    /// When enabled (default), any string field whose value parses as a JSON
    /// object or array is replaced with the parsed value. This makes such
    /// fields queryable as nested JSON in downstream systems like ClickHouse.
    ///
    /// Set to `false` for sources that intentionally store JSON as strings.
    #[serde(default = "default_unwrap_nested_json")]
    pub unwrap_nested_json: bool,

    /// Batch bounds for framework sources: rows and bytes per flush, and how
    /// long a partial batch waits. Overridable per source under
    /// `sources.rest.<id>.accumulate`.
    #[serde(default)]
    pub accumulate: AccumulateConfig,

    /// When a framework row is too large to send.
    #[serde(default)]
    pub oversize: OversizePolicy,

    /// The memory-pressure brake on framework sources: when the memory guard
    /// crosses `pause_above` a source stops polling its provider until the
    /// buffer drains below `resume_below`, or for `max_hold_secs`.
    #[serde(default)]
    pub self_regulation: SelfRegulationConfig,

    /// ODBC driver settings that apply to every `sources.db` instance.
    #[serde(default)]
    pub odbc: OdbcConfig,

    /// The HTTP client every REST source and credential exchange sends through.
    #[serde(default)]
    pub rest_client: RestClientConfig,

    /// Path to the config file (set by loader, not deserialized).
    #[serde(skip)]
    pub config_path: Option<String>,

    /// Every top-level key of the file that no section is called, or every key
    /// nothing reads when no file is named (set by the loader, not
    /// deserialized). The loader runs before the logger exists, so it keeps
    /// them here for [`report_unknown_keys`](Self::report_unknown_keys).
    #[serde(skip)]
    pub unknown_keys: Vec<String>,

    /// Every nested environment variable no field takes, by the name it was set
    /// under, kept for [`report_unknown_keys`](Self::report_unknown_keys) too.
    #[serde(skip)]
    pub unknown_variables: Vec<String>,
}

/// The memory-pressure brake, `self_regulation` in the cascade.
///
/// A local section rather than scalo's own because that one carries no JSON
/// schema and the deployment contract derives one from every section here.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct SelfRegulationConfig {
    /// Master switch; off means framework sources never pause for pressure.
    pub enabled: bool,
    /// Memory pressure ratio at which polling pauses.
    pub pause_above: f64,
    /// Memory pressure ratio at which polling resumes; below `pause_above`.
    pub resume_below: f64,
    /// Longest one pause lasts, above 0 while `enabled`: the source flushes
    /// what it holds, waits up to this many seconds for the ratio to fall, then
    /// polls on, because memory the pause itself cannot release (a pumped
    /// cursor, a file chunk, an open row) may hold it above `resume_below` for
    /// ever. `self_regulation_inbound_paused` is the signal an alert watches for
    /// a pause that keeps recurring.
    pub max_hold_secs: u64,
}

impl Default for SelfRegulationConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            pause_above: 0.80,
            resume_below: 0.65,
            max_hold_secs: 30,
        }
    }
}

impl SelfRegulationConfig {
    /// The hysteresis band, when the brake is on.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] when the band is not `0 <= resume_below <
    /// pause_above <= 1`.
    pub fn hysteresis(&self) -> Result<Option<scalo::governor::Hysteresis>> {
        if !self.enabled {
            return Ok(None);
        }
        if self.max_hold_secs == 0 {
            return Err(Error::Config(
                "self_regulation.max_hold_secs must be > 0".into(),
            ));
        }
        scalo::governor::Hysteresis::new(self.pause_above, self.resume_below)
            .map(Some)
            .map_err(|e| Error::Config(format!("self_regulation: {e}")))
    }

    /// The longest one pause lasts.
    #[must_use]
    pub fn max_hold(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.max_hold_secs)
    }
}

/// ODBC driver settings, `odbc` in the cascade.
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct OdbcConfig {
    /// Microsoft ODBC Driver for SQL Server.
    pub mssql: MssqlOdbcConfig,
}

/// The REST client, `rest_client` in the cascade.
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct RestClientConfig {
    /// scalo's client TLS section: the profile, the trust store and CA files,
    /// a client certificate and an exception. With only the stock OS roots
    /// trusted (no CA file, no `SSL_CERT_FILE` or `SSL_CERT_DIR`) and no
    /// exception named, the client takes `public-rest`
    /// (`signatures: public_pki`, `groups: x25519`). `server_name` is refused:
    /// the URL's host is the name checked.
    pub tls: scalo::tls::ClientTlsConfig,
}

/// Microsoft ODBC Driver for SQL Server, `odbc.mssql` in the cascade.
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct MssqlOdbcConfig {
    /// Accept Microsoft's licence for its SQL Server ODBC driver
    /// (<https://aka.ms/odbc18eula>). Until it is true, a `sources.db`
    /// instance with dialect `mssql` is refused at load.
    pub accept_eula: bool,
}

/// Where Microsoft publishes the SQL Server ODBC driver licence.
const MSSQL_ODBC_EULA_URL: &str = "https://aka.ms/odbc18eula";

const fn default_unwrap_nested_json() -> bool {
    true
}

/// The org a record takes when no org is bound: the same built-in value in
/// every DFE component.
pub const DEFAULT_ORG_ID: &str = "default";

fn default_org_id() -> String {
    DEFAULT_ORG_ID.to_string()
}

/// The fleet DLQ standard: one fixed per-app topic and the shared spool path.
///
/// Fetcher entries carry topic destinations, so scalo's per-table routing would
/// target `{topic}.dlq` names nothing creates.
fn default_dlq() -> DlqConfig {
    let mut dlq = DlqConfig::default();
    dlq.kafka.routing = scalo::dlq::DlqRouting::Common;
    dlq.kafka.common_topic = Some("dfe_fetcher_dlq".to_string());
    dlq.file.path = "/var/spool/dfe/dlq".into();
    dlq
}

/// Give the [`default_dlq`] values to the fields `written` leaves out, since a
/// `dlq:` block written in part deserialises them as scalo's own.
fn fill_dlq(dlq: &mut DlqConfig, written: &serde_json::Value) {
    let own = default_dlq();
    let unset = |field: &str| written.pointer(field).is_none();
    if unset("/dlq/file/path") {
        dlq.file.path = own.file.path;
    }
    if unset("/dlq/kafka/routing") {
        dlq.kafka.routing = own.kafka.routing;
    }
    if unset("/dlq/kafka/common_topic") {
        dlq.kafka.common_topic = own.kafka.common_topic;
    }
}

/// The `health` section of a config that has none.
fn default_health() -> scalo::health::HealthConfig {
    scalo::health::HealthConfig {
        report_only: vec!["transport:signed-files".to_owned()],
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            scheduler: SchedulerConfig::default(),
            sources: SourcesConfig::default(),
            extractors: ExtractorsConfig::default(),
            ingest: IngestConfig::default(),
            signed_files: SignedFilesConfig::default(),
            health: default_health(),
            kafka: KafkaConfig::default(),
            metrics: MetricsConfig::default(),
            dlq: default_dlq(),
            config_reload_secs: 0,
            instance_id: None,
            org_id: None,
            default_org_id: default_org_id(),
            output: OutputConfig::default(),
            cursor: CursorConfig::default(),
            scaling: scalo::scaling::ScalingPressureConfig::default(),
            unwrap_nested_json: default_unwrap_nested_json(),
            accumulate: AccumulateConfig::default(),
            oversize: OversizePolicy::default(),
            self_regulation: SelfRegulationConfig::default(),
            odbc: OdbcConfig::default(),
            rest_client: RestClientConfig::default(),
            config_path: None,
            unknown_keys: Vec::new(),
            unknown_variables: Vec::new(),
        }
    }
}

impl Config {
    /// The output topic suffix in force, `output.topic_suffix` over
    /// `kafka.topic_suffix`.
    ///
    /// Every path that builds a topic or derives `_source` from one must use
    /// this: a caller that reads `kafka.topic_suffix` directly publishes to a
    /// different topic than the native sources do once `output.topic_suffix`
    /// is set, and leaves the suffix on `_source`, which dfe-loader picks the
    /// table from.
    #[must_use]
    pub fn topic_suffix(&self) -> &str {
        self.output
            .topic_suffix
            .as_deref()
            .unwrap_or(&self.kafka.topic_suffix)
    }

    /// The org every record carries as `_org_id`: `org_id` when it names one,
    /// else `default_org_id`.
    #[must_use]
    pub fn stamped_org(&self) -> &str {
        self.org_id
            .as_deref()
            .filter(|org| !org.is_empty())
            .unwrap_or(&self.default_org_id)
    }

    /// Whether anything in this config can produce a record: an enabled source,
    /// a container extractor, the Vector extractor's gRPC receiver, the ingest
    /// listener, or the signed files reader.
    ///
    /// The idle gate's `work_state` and the transport checks in
    /// [`validate`](Self::validate) read the same predicate, so an empty config
    /// cannot idle by one definition and be refused by another. Every listener
    /// that can receive a record belongs here, or a deployment configured with
    /// only that listener reports itself idle while records arrive.
    #[must_use]
    pub fn has_work(&self) -> bool {
        self.sources.any_enabled()
            || !self.extractors.containers.is_empty()
            || self.extractors.vector.enabled
            || self.ingest.enabled
            || self.signed_files.enabled
    }

    /// Load configuration with cascade: CLI -> ENV -> .env -> file -> defaults
    ///
    /// # Errors
    ///
    /// Returns an error when the config file cannot be read or parsed, the
    /// cascade fails, or `kafka.tls` has a key nothing reads. A key nothing
    /// reads anywhere else fails a named file and is warned of in the cascade,
    /// whose files can be shared with other programs.
    pub fn load(config_path: Option<&str>) -> Result<Self> {
        // If an explicit config file is provided, load it directly
        if let Some(path) = config_path {
            return Self::load_from_file(path);
        }

        // Otherwise, read scalo's 7-layer cascade, which run_app sets up.
        let cfg = config::try_get().ok_or_else(|| {
            Error::Config("the config cascade is not set up: scalo's run_app sets it up".into())
        })?;

        // A deserialise failure is fatal. Defaulting instead discards the whole
        // file over one mistyped value, leaving a fetcher with no sources
        // enabled that reports healthy and fetches nothing. Every field is
        // `#[serde(default)]`, so an absent config file deserialises cleanly.
        let mut config: Config = cfg.unmarshal().map_err(|e| {
            Error::Config(explain_duplicate(format!(
                "failed to parse configuration: {e}"
            )))
        })?;

        // Store config path for reload support
        config.config_path = config_path.map(String::from);

        let cascade: serde_json::Value = cfg
            .unmarshal()
            .map_err(|e| Error::Config(format!("failed to parse configuration: {e}")))?;
        fill_dlq(&mut config.dlq, &cascade);
        apply_nested_env(&mut config, Some(&cascade))?;

        // Apply flat env var overrides (DFE_FETCHER_*)
        config.apply_flat_env("DFE_FETCHER");

        Ok(config)
    }

    /// Load configuration from a YAML file directly.
    ///
    /// This is the path every container takes: the entrypoint passes
    /// `--config /etc/dfe/fetcher.yaml`, and the file is deserialised here
    /// rather than through the scalo cascade. Env layering therefore has to
    /// happen here too, or the deployment's env vars reach nothing.
    ///
    /// # Errors
    ///
    /// Returns an error when the file cannot be read or parsed, a section of it
    /// has a key nothing reads, or an environment override does not deserialise.
    pub fn load_from_file(path: &str) -> Result<Self> {
        let content = std::fs::read_to_string(path)
            .map_err(|e| Error::Config(format!("failed to read config file: {e}")))?;

        let (mut config, ignored) = Self::parse_yaml(&content, path)?;
        let unread = unknown::unread(&content, path, &ignored)?;
        if !unread.nested.is_empty() {
            return Err(Error::Config(format!(
                "unknown config key `{}` in {path}: nothing reads it, check its spelling",
                unread.nested.join("`, `")
            )));
        }
        apply_nested_env(&mut config, None)?;
        config.apply_flat_env("DFE_FETCHER");
        // After the env merge: it round-trips the config through serde, which
        // drops every `#[serde(skip)]` field.
        config.config_path = Some(path.to_string());
        config.unknown_keys.extend(unread.top_level);
        Ok(config)
    }

    /// Warn of every config key and nested environment variable that nothing
    /// reads and that did not fail the load.
    ///
    /// The loader only records them, since it runs before the logger exists, so
    /// each caller that has a logger reports the config it loaded.
    pub fn report_unknown_keys(&self) {
        let path = self.config_path.as_deref().unwrap_or_default();
        for key in &self.unknown_keys {
            tracing::warn!(
                key,
                path,
                "unknown config key ignored -- check its spelling; it does nothing"
            );
        }
        for variable in &self.unknown_variables {
            tracing::warn!(
                variable,
                "unknown environment variable ignored -- check its spelling; it does nothing"
            );
        }
    }

    /// Parse a YAML config, returning it with the dotted path of every key
    /// serde ignored because no field names it. `origin` names the file in errors.
    ///
    /// # Errors
    ///
    /// Returns an error when `content` is not valid YAML for the config.
    pub fn parse_yaml(content: &str, origin: &str) -> Result<(Self, Vec<String>)> {
        let loaded = scalo::yaml::from_str_reporting(content, origin, scalo::yaml::Profile::Config)
            .map_err(|e| Error::Config(explain_duplicate(format!("YAML parse error: {e}"))))?;
        let mut config: Self = loaded.value;
        let written: serde_json::Value =
            scalo::yaml::from_str(content, origin, scalo::yaml::Profile::Config)
                .map_err(|e| Error::Config(format!("YAML parse error: {e}")))?;
        fill_dlq(&mut config.dlq, &written);
        Ok((config, loaded.unknown_keys))
    }

    /// Register all config sections in the global config registry.
    /// Enables the /config debug endpoint and change notifications.
    pub fn register_in_registry(&self) {
        use scalo::config::registry;
        registry::register("scheduler", &self.scheduler);
        registry::register("sources", &self.sources);
        registry::register("extractors", &self.extractors);
        registry::register("ingest", &self.ingest);
        registry::register("signed_files", &self.signed_files);
        registry::register("health", &self.health);
        registry::register("kafka", &self.kafka);
        registry::register("metrics", &self.metrics);
        registry::register("dlq", &self.dlq);
        registry::register("output", &self.output);
        registry::register("cursor", &self.cursor);
        registry::register("scaling", &self.scaling);
        registry::register("accumulate", &self.accumulate);
        registry::register("oversize", &self.oversize);
        registry::register("self_regulation", &self.self_regulation);
        registry::register("odbc", &self.odbc);
        registry::register("rest_client", &self.rest_client);
    }

    /// The DLQ as this deployment can run it: a gRPC-only fetcher has no broker
    /// for its Kafka backend, and one that reads signed files cuts no payload.
    pub(crate) fn runnable_dlq(&self) -> DlqConfig {
        let mut dlq = self.dlq.clone();
        if self.signed_files.enabled {
            dlq.max_payload_bytes.get_or_insert(usize::MAX);
        }
        dlq.kafka.enabled &= self.output.uses_bus();
        dlq
    }

    /// Validate the configuration.
    ///
    /// # Errors
    ///
    /// Returns an error naming the first contradictory or missing setting.
    pub fn validate(&self) -> Result<()> {
        // A missing broker or endpoint is a contradiction only once something
        // would send to it; with nothing to send, the config is valid but empty
        // of work and the idle gate holds it (main.rs `work_state`).
        if self.has_work() {
            if self.output.includes_kafka() {
                // Check output.kafka first, then the top-level kafka section
                let has_output_brokers = self
                    .output
                    .kafka
                    .as_ref()
                    .is_some_and(|k| !k.brokers.is_empty());
                if !has_output_brokers && self.kafka.brokers.is_empty() {
                    return Err(Error::Config(
                        "kafka brokers required when output.type includes kafka".into(),
                    ));
                }
            }
            if self.output.includes_grpc()
                && self
                    .output
                    .grpc
                    .as_ref()
                    .is_none_or(|g| g.endpoint.is_none())
            {
                return Err(Error::Config(
                    "grpc.endpoint required when output.type includes grpc".into(),
                ));
            }
        }

        self.output.validate_routes()?;

        if self.output.kafka.is_none()
            && let Some(field) = self.kafka.tls.unused_material()
        {
            return Err(Error::Config(format!(
                "kafka.tls.{field} is set and kafka.tls.enabled is not, so the producer would \
                 connect without TLS. Set kafka.tls.enabled to true, or to false to leave TLS off"
            )));
        }

        if self.default_org_id.is_empty() {
            return Err(Error::Config(
                "default_org_id is empty, and it is the org a record takes when org_id binds \
                 none. Remove the key to take the built-in `default`, or name an org"
                    .into(),
            ));
        }

        // A dead-letter queue with nothing to write to is refused here, before a start.
        self.runnable_dlq().validate().map_err(|e| {
            let broker = if self.output.uses_bus() {
                ""
            } else {
                "; a gRPC-only output has no Kafka broker, so `dlq.file` has to be usable"
            };
            Error::Config(format!("dlq: {e}{broker}"))
        })?;

        // `metrics.enabled` reaches nothing: the runtime always starts the
        // metrics server, and the same listener serves /livez and /readyz, so
        // there is no build in which switching it off is honoured. Say so
        // rather than accepting the key and serving metrics anyway.
        if !self.metrics.enabled {
            return Err(Error::Config(
                "metrics.enabled: false is not honoured -- the metrics listener also serves \
                 /livez and /readyz, so it always starts. Remove the key, or keep the port \
                 off the network (the chart's Service and the Prometheus scrape annotations \
                 are what expose it)."
                    .into(),
            ));
        }

        // Validate scheduler config
        if self.scheduler.default_interval_secs == 0 {
            return Err(Error::Config(
                "scheduler.default_interval_secs must be > 0".into(),
            ));
        }
        if self.scheduler.max_concurrent_fetches == 0 {
            return Err(Error::Config(
                "scheduler.max_concurrent_fetches must be > 0: no source would ever fetch".into(),
            ));
        }

        if self.cursor.default_window_hours > MAX_WINDOW_HOURS {
            return Err(Error::Config(format!(
                "cursor.default_window_hours must be at most {MAX_WINDOW_HOURS} (100 years)"
            )));
        }

        // Validate container extractor names are unique
        {
            let mut seen = std::collections::HashSet::new();
            for container in &self.extractors.containers {
                if !seen.insert(&container.name) {
                    return Err(Error::Config(format!(
                        "duplicate container extractor name: '{}'",
                        container.name
                    )));
                }
                refuse_zero_interval(
                    &format!("extractors.containers.{}", container.name),
                    container.interval_secs,
                )?;
                if container.topic.is_empty() {
                    return Err(Error::Config(format!(
                        "container extractor '{}' has empty topic",
                        container.name
                    )));
                }
                // An env value is handed to the container verbatim, so a spec
                // the resolver cannot read reaches the tool as literal text
                // and comes back as that tool's auth error, not ours.
                for (key, value) in &container.env {
                    if let Err(issue) = scalo::secrets::check_spec(value) {
                        return Err(Error::Config(format!(
                            "container extractor '{}' env '{key}': {issue}",
                            container.name
                        )));
                    }
                    if let Some(issue) = reserved_container_env_issue(key) {
                        return Err(Error::Config(format!(
                            "container extractor '{}' env '{key}': {issue}",
                            container.name
                        )));
                    }
                }
            }
        }

        // Validate ingest bind address
        if self.ingest.enabled
            && self
                .ingest
                .bind_address
                .parse::<std::net::SocketAddr>()
                .is_err()
        {
            return Err(Error::Config(format!(
                "invalid ingest bind address: '{}'",
                self.ingest.bind_address
            )));
        }
        if self.ingest.enabled
            && !self.ingest.has_auth_token()
            && !self.ingest.allow_unauthenticated
        {
            return Err(Error::Config(
                "ingest is enabled with no auth_token, so anything that can reach the port could \
                 write to any topic -- set ingest.auth_token, or ingest.allow_unauthenticated: true \
                 to run it open"
                    .into(),
            ));
        }

        self.signed_files
            .validate(&self.cursor.directory, &self.runnable_dlq())?;
        if self.signed_files.enabled
            && self.output.includes_kafka()
            && !crate::output::awaits_brokers(&self.output, &self.kafka)
        {
            return Err(Error::Config(
                "signed_files needs Kafka to acknowledge each record, and the producer's acks is 0"
                    .into(),
            ));
        }

        // Validate source filter expressions (CEL). Driven by the same table
        // the pipeline routes on, so a filter cannot be validated here and then
        // ignored at runtime, or applied at runtime without being checked.
        for (source, filter) in self.sources.filters() {
            let Some(expr) = filter else { continue };
            let errors = scalo::expression::validate(expr);
            if !errors.is_empty() {
                return Err(Error::Config(format!(
                    "sources.{source}.filter invalid: {}",
                    errors.join(", ")
                )));
            }
        }

        self.validate_secret_references()?;

        // Validate multi-endpoint connection ids: each connection needs a
        // non-empty id, unique within its type. The id is the cursor key (C4)
        // and the metric/log label; a collision would cross-checkpoint two
        // accounts. Only enabled types are checked (a disabled type never
        // spawns). Empty `connections` resolves to the block's own name.
        for block in REGISTRY.iter().filter(|b| b.enabled(&self.sources)) {
            validate_connection_ids(block.name, &block.connection_ids(&self.sources))?;
        }
        validate_cursor_key_space(&self.sources.scheduled_connections())?;

        // Validate the Vector listeners: which instance each serves, and each
        // address.
        if self.extractors.vector.enabled {
            let mut seen = std::collections::HashSet::new();
            for instance in &self.extractors.vector.instances {
                if !seen.insert(&instance.name) {
                    return Err(Error::Config(format!(
                        "duplicate Vector instance name: '{}'",
                        instance.name
                    )));
                }
                if instance.mode == VectorMode::Container {
                    self.extractors.vector.image_for(instance)?;
                    let clash = format!("vector-{}", instance.name);
                    if self.extractors.containers.iter().any(|c| c.name == clash) {
                        return Err(Error::Config(format!(
                            "container extractor '{clash}' and Vector instance '{}' would run \
                             containers of the same name, so rename one",
                            instance.name
                        )));
                    }
                }
            }
            let vector = &self.extractors.vector;
            let plaintext_allowed = vector.listen_tls.is_some()
                || vector.allow_insecure_transport
                || !scalo::env::is_production();
            let mut bound = std::collections::BTreeSet::new();
            for listener in vector.listeners()? {
                let Ok(address) = listener.bind_address.parse::<std::net::SocketAddr>() else {
                    return Err(Error::Config(format!(
                        "invalid vector gRPC bind address: '{}'",
                        listener.bind_address
                    )));
                };
                // Port 0 takes a free one each time.
                if !bound.insert(address) && address.port() != 0 {
                    return Err(Error::Config(format!(
                        "extractors.vector: two listeners bind {address}. Give each instance its \
                         own grpc_bind_address"
                    )));
                }
                // scalo refuses the same listener at bind, after a reload has
                // already stopped the running one.
                if !plaintext_allowed && !address.ip().to_canonical().is_loopback() {
                    return Err(Error::Config(format!(
                        "extractors.vector: the listener on {address} would take records \
                         unencrypted, which production refuses off loopback. Set \
                         extractors.vector.listen_tls, or \
                         extractors.vector.allow_insecure_transport: true where something else \
                         protects the traffic"
                    )));
                }
            }
        }

        self.accumulate.validate()?;
        self.self_regulation.hysteresis()?;
        self.validate_builtin_instances()?;
        // After the instances, so a misspelt service is refused by its own name.
        self.validate_service_settings()?;
        self.validate_rest_instances()?;
        self.validate_db_instances()?;
        self.validate_file_instances()?;
        // Last: a property of the whole deployment, meaningful once the
        // sources it counts are known to be sound.
        self.validate_instance_id()?;

        Ok(())
    }

    /// Refuse a typed block, enabled or not, whose `credential_secret` or
    /// `private_key_secret` holds anything but a secret reference. An empty
    /// value is an unset one.
    fn validate_secret_references(&self) -> Result<()> {
        let sources = scalo::expose_during(|| serde_json::to_value(&self.sources))
            .map_err(|e| Error::Config(format!("sources cannot be read: {e}")))?;
        for block in REGISTRY {
            if let Some(settings) = sources.get(block.name) {
                refuse_secret_literals(&format!("sources.{}", block.name), settings)?;
            }
        }
        Ok(())
    }

    /// Refuse a service setting nothing reads, in a typed block enabled or not.
    fn validate_service_settings(&self) -> Result<()> {
        let sources = serde_json::to_value(&self.sources)
            .map_err(|e| Error::Config(format!("sources cannot be read: {e}")))?;
        for block in REGISTRY {
            if let Some(settings) = sources.get(block.name) {
                builtin::refuse_unread_service_settings(block.name, settings)?;
            }
        }
        Ok(())
    }

    /// Refuse a config that schedules more than one source and sets no
    /// `instance_id`.
    ///
    /// The instance id prefixes every cursor key (`{instance_id}.{connection_id}`)
    /// and labels every metric series. [`derive_instance_id`] reads only the
    /// aws, azure, m365 and gcp blocks, so a deployment built from
    /// `sources.rest`, `sources.db`, `sources.file` or any other typed block
    /// falls through to [`FALLBACK_INSTANCE_ID`] and shares it with every
    /// fetcher in the same position -- two of them then read and write each
    /// other's fetch windows. Deriving an id from the generic families instead
    /// would have to pick one source out of several, which is no more distinct
    /// than the fallback, so the config is refused and the operator names the
    /// deployment.
    ///
    /// More than one source means more than one entry in
    /// [`scheduled_connection_ids`](SourcesConfig::scheduled_connection_ids),
    /// which is exactly the set the instance id is joined with to form a cursor
    /// key. A single-source fetcher keeps loading: that is the standalone
    /// shape, and there is nothing to pick between.
    fn validate_instance_id(&self) -> Result<()> {
        if self.instance_id.is_some() || derive_instance_id(self) != FALLBACK_INSTANCE_ID {
            return Ok(());
        }
        let scheduled = self.sources.scheduled_connection_ids();
        if scheduled.len() < 2 {
            return Ok(());
        }
        Err(Error::Config(format!(
            "instance_id is unset and cannot be derived from these sources, so this fetcher \
             would run as '{FALLBACK_INSTANCE_ID}' -- the id every other fetcher without one \
             also gets. The instance id prefixes every cursor key and labels every metric \
             series, so two fetchers sharing it read and write each other's fetch windows. \
             Set instance_id to a value unique to this deployment. Sources scheduled here: {}",
            scheduled.into_iter().collect::<Vec<_>>().join(", ")
        )))
    }

    /// Map every enabled built-in block (`sources.github`, `sources.okta`)
    /// onto its shipped profile and bind each connection, so a missing
    /// credential, a scope set both ways or a service the profile lacks fails
    /// here with the block's name, not at the first tick.
    fn validate_builtin_instances(&self) -> Result<()> {
        self.validate_builtin_instances_against(crate::profiles::shipped())
    }

    /// [`Self::validate_builtin_instances`] over an explicit profile set, so a
    /// test can hand it a profile that fails its own validation.
    fn validate_builtin_instances_against(
        &self,
        shipped: &std::collections::BTreeMap<String, dfe_fetcher_rest::profile::RestProfile>,
    ) -> Result<()> {
        for BuiltinInstance {
            connection_id,
            instance,
        } in self.sources.builtin_instances()?
        {
            let profile = dfe_fetcher_rest::profile::bound::resolve_profile(&instance, shipped)?;
            let block = match &instance.profile {
                dfe_fetcher_rest::profile::ProfileRef::Named(name) => name.clone(),
                dfe_fetcher_rest::profile::ProfileRef::Inline(_) => connection_id.clone(),
            };
            refuse_zero_interval(
                &format!("sources.{block} ({connection_id})"),
                instance.interval_secs,
            )?;
            let mut issues = profile.validate();
            issues.extend(instance.validate(&profile));
            if let Some(first) = issues.first() {
                return Err(Error::Config(format!(
                    "sources.{block} ({connection_id}): {first}{}",
                    if issues.len() > 1 {
                        format!(" (and {} more)", issues.len() - 1)
                    } else {
                        String::new()
                    }
                )));
            }
        }
        Ok(())
    }

    /// Check every enabled `sources.db` instance so a missing dialect, an
    /// engine this binary was built without, or a bad store fails here with
    /// its field path, not at the first tick.
    fn validate_db_instances(&self) -> Result<()> {
        let typed: Vec<&str> = self
            .sources
            .enabled_flags()
            .into_iter()
            .map(|(n, _)| n)
            .collect();
        for (id, instance) in &self.sources.db {
            if id.trim().is_empty() {
                return Err(Error::Config(
                    "sources.db: every instance needs a non-empty id".into(),
                ));
            }
            if typed.contains(&id.as_str()) || self.sources.rest.contains_key(id) {
                return Err(Error::Config(format!(
                    "sources.db.{id}: `{id}` is already a source name; instance ids are cursor \
                     keys and metric labels and must not collide with one"
                )));
            }
            if !instance.enabled {
                continue;
            }
            refuse_zero_interval(&format!("sources.db.{id}"), instance.interval_secs)?;
            if instance.dialect() == Some(dfe_fetcher_db::Dialect::Mssql)
                && !self.odbc.mssql.accept_eula
            {
                return Err(Error::Config(format!(
                    "sources.db.{id}: dialect `mssql` uses the Microsoft ODBC Driver for SQL \
                     Server, which needs its licence accepted: read {MSSQL_ODBC_EULA_URL} and \
                     set `odbc.mssql.accept_eula: true` (env \
                     DFE_FETCHER__ODBC__MSSQL__ACCEPT_EULA=true)"
                )));
            }
            if let Some(filter) = &instance.filter {
                let errors = scalo::expression::validate(filter);
                if !errors.is_empty() {
                    return Err(Error::Config(format!(
                        "sources.db.{id}.filter invalid: {}",
                        errors.join(", ")
                    )));
                }
            }
            let issues = instance.validate();
            if let Some(first) = issues.first() {
                return Err(Error::Config(format!(
                    "sources.db.{id}.{first}{}",
                    if issues.len() > 1 {
                        format!(" (and {} more)", issues.len() - 1)
                    } else {
                        String::new()
                    }
                )));
            }
        }
        Ok(())
    }

    /// Check every enabled `sources.file` instance so a glob that does not
    /// parse, a tail on a binary built without the tailer, or a unit that is
    /// neither dump nor tail fails here with its field path, not at the
    /// first tick.
    fn validate_file_instances(&self) -> Result<()> {
        let typed: Vec<&str> = self
            .sources
            .enabled_flags()
            .into_iter()
            .map(|(n, _)| n)
            .collect();
        for (id, instance) in &self.sources.file {
            if id.trim().is_empty() {
                return Err(Error::Config(
                    "sources.file: every instance needs a non-empty id".into(),
                ));
            }
            if typed.contains(&id.as_str())
                || self.sources.rest.contains_key(id)
                || self.sources.db.contains_key(id)
            {
                return Err(Error::Config(format!(
                    "sources.file.{id}: `{id}` is already a source name; instance ids are cursor \
                     keys and metric labels and must not collide with one"
                )));
            }
            if !instance.enabled {
                continue;
            }
            refuse_zero_interval(&format!("sources.file.{id}"), instance.interval_secs)?;
            if let Some(filter) = &instance.filter {
                let errors = scalo::expression::validate(filter);
                if !errors.is_empty() {
                    return Err(Error::Config(format!(
                        "sources.file.{id}.filter invalid: {}",
                        errors.join(", ")
                    )));
                }
            }
            let issues = instance.validate();
            if let Some(first) = issues.first() {
                return Err(Error::Config(format!(
                    "sources.file.{id}.{first}{}",
                    if issues.len() > 1 {
                        format!(" (and {} more)", issues.len() - 1)
                    } else {
                        String::new()
                    }
                )));
            }
        }
        Ok(())
    }

    /// Bind every enabled `sources.rest` instance to its profile so a bad
    /// profile, an unknown shipped name, an unaccepted auth mode or a missing
    /// credential field fails here with its field path, not at the first tick.
    fn validate_rest_instances(&self) -> Result<()> {
        let typed: Vec<&str> = self
            .sources
            .enabled_flags()
            .into_iter()
            .map(|(n, _)| n)
            .collect();
        let shipped = crate::profiles::shipped();
        for (id, instance) in &self.sources.rest {
            if id.trim().is_empty() {
                return Err(Error::Config(
                    "sources.rest: every instance needs a non-empty id".into(),
                ));
            }
            if typed.contains(&id.as_str()) {
                return Err(Error::Config(format!(
                    "sources.rest.{id}: `{id}` is a built-in source type name; instance ids \
                     are cursor keys and metric labels and must not collide with one"
                )));
            }
            if !instance.enabled {
                continue;
            }
            refuse_zero_interval(&format!("sources.rest.{id}"), instance.interval_secs)?;
            let profile = dfe_fetcher_rest::profile::bound::resolve_profile(instance, shipped)
                .map_err(|e| Error::Config(format!("sources.rest.{id}.profile: {e}")))?;
            let mut issues = profile.validate();
            issues.extend(instance.validate(&profile));
            if let Some(first) = issues.first() {
                return Err(Error::Config(format!(
                    "sources.rest.{id}.{first}{}",
                    if issues.len() > 1 {
                        format!(" (and {} more)", issues.len() - 1)
                    } else {
                        String::new()
                    }
                )));
            }
            if let Some(acc) = &instance.accumulate {
                acc.validate()
                    .map_err(|e| Error::Config(format!("sources.rest.{id}.{e}")))?;
            }
        }
        Ok(())
    }
}

/// Merge `DFE_FETCHER...` env vars onto an already-loaded config, `__` nesting.
///
/// figment's `prefixed` strips exactly `DFE_FETCHER_`, so
/// `DFE_FETCHER__SOURCES__AWS__ACCESS_KEY_ID` arrives as the key
/// `_sources.aws.access_key_id`, which matches no field and serde drops
/// without a word. Trimming the separator figment leaves behind is what makes
/// that form reach the same key as `DFE_FETCHER_SOURCES__AWS__ACCESS_KEY_ID`;
/// no section starts with `_`.
///
/// An empty value counts as unset, matching `scalo::config::flat_env`. A
/// deployment can declare an env var with no value behind it, so without this
/// an unset credential would arrive as `Some("")` and sign requests with an
/// empty key instead of failing on the missing one.
///
/// figment parses each value as a number, bool or list where it looks like
/// one, so a key whose field wants a string and was given digits (a numeric
/// secret, an account id) is merged again as the exact text. An error names
/// each key and the type it found, never the value, because the value may be
/// a secret. A variable no field takes is left in `unknown_variables`, and with
/// `cascade`, the merged settings files, a key nothing reads in `unknown_keys`.
/// Either fails the merge under `kafka.tls`.
///
/// `config_path` is `#[serde(skip)]`, so the round trip through serde loses it --
/// it is carried across by hand.
fn apply_nested_env(config: &mut Config, cascade: Option<&serde_json::Value>) -> Result<()> {
    use figment::Figment;
    use figment::error::{Actual, Kind};
    use figment::providers::{Env, Serialized};
    use scalo::config::sensitive::expose_during;

    let config_path = config.config_path.clone();
    // `Env::raw` hands over the untouched variable name, which is what makes
    // the value reachable for the empty check.
    let env = || {
        let prefix = format!("{ENV_PREFIX}_");
        Env::raw()
            .filter_map(move |key| {
                if !key.starts_with(&prefix)
                    || std::env::var(key.as_str()).is_ok_and(|v| v.is_empty())
                {
                    return None;
                }
                Some(key.as_str()[prefix.len()..].trim_start_matches('_').into())
            })
            .split("__")
    };

    let mut verbatim: Vec<(String, String)> = Vec::new();
    loop {
        // Secrets already in the config serialise as `***REDACTED***` outside
        // an expose window, which would overwrite them with the mask.
        let extracted = expose_during(|| {
            let skip = verbatim.clone();
            let parsed = env().filter(move |key| {
                !skip
                    .iter()
                    .any(|(k, _)| key.as_str().eq_ignore_ascii_case(k))
            });
            let over = |base: Figment| {
                verbatim
                    .iter()
                    .fold(base.merge(parsed.clone()), |figment, (key, value)| {
                        figment.merge(Serialized::default(key, value))
                    })
            };
            let figment = over(Figment::from(Serialized::defaults(&*config)));
            let merged = figment.extract::<Config>().map_err(Box::new)?;
            // The config itself has no trace of a key it took no field for.
            Ok((
                merged,
                cascade.map_or(figment, |c| over(Figment::from(Serialized::defaults(c)))),
            ))
        });
        let causes: Vec<figment::Error> = match extracted {
            Ok((merged, whole)) => {
                *config = merged;
                config.config_path = config_path;
                let unread = unknown::unread_merged(&whole, cascade.is_some())?;
                config.unknown_variables = unread.variables;
                if cascade.is_some() {
                    config.unknown_keys = unread.keys;
                }
                return Ok(());
            }
            Err(e) => {
                let e: Box<figment::Error> = e;
                (*e).into_iter().collect()
            }
        };
        let mut retry = false;
        for cause in &causes {
            let Kind::InvalidType(
                Actual::Unsigned(_)
                | Actual::Signed(_)
                | Actual::Float(_)
                | Actual::Bool(_)
                | Actual::Seq
                | Actual::Map,
                expected,
            ) = &cause.kind
            else {
                continue;
            };
            let path = cause.path.join(".");
            if !expected.contains("string")
                || verbatim.iter().any(|(k, _)| k.eq_ignore_ascii_case(&path))
            {
                continue;
            }
            if let Some((key, value)) = env()
                .iter()
                .find(|(k, _)| k.as_str().eq_ignore_ascii_case(&path))
            {
                verbatim.push((key.as_str().to_owned(), value));
                retry = true;
            }
        }
        if !retry {
            return Err(Error::Config(explain_duplicate(format!(
                "failed to apply {ENV_PREFIX} environment overrides: {}",
                without_values(&causes)
            ))));
        }
    }
}

/// Each env extraction error as its key and the type found there, never the
/// value.
fn without_values(causes: &[figment::Error]) -> String {
    use figment::error::{Actual, Kind};

    let shape = |actual: &Actual| match actual {
        Actual::Str(_) => "a string",
        Actual::Unsigned(_) | Actual::Signed(_) => "an integer",
        Actual::Float(_) => "a float",
        Actual::Bool(_) => "a bool",
        Actual::Seq => "a sequence",
        Actual::Map => "a map",
        _ => "another type",
    };
    causes
        .iter()
        .map(|e| {
            let found = match &e.kind {
                Kind::InvalidType(actual, expected) | Kind::InvalidValue(actual, expected) => {
                    format!("found {}, expected {expected}", shape(actual))
                }
                Kind::Message(_) => "the value does not parse".to_owned(),
                other => other.to_string(),
            };
            format!("{}: {found}", e.path.join("."))
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// Overlay a per-connection optional field onto the resolved config: when the
/// connection sets it, its value wins; when unset, the shared type-level value
/// stays. Used by every block's [`ConnectionOverlay::overlay`].
///
/// Takes `&Option<T>` (not `Option<&T>`) so call sites can pass `&connection.field`
/// directly; `clone_from` reuses the destination allocation.
#[allow(clippy::ref_option)]
fn overlay_opt<T: Clone>(dst: &mut Option<T>, src: &Option<T>) {
    if src.is_some() {
        dst.clone_from(src);
    }
}

/// An empty secret reference is an unset one, so it can't win over the literal
/// credential beside it.
fn empty_is_unset<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<SensitiveString>, D::Error> {
    Ok(Option::<SensitiveString>::deserialize(deserializer)?
        .filter(|secret| !secret.expose().is_empty()))
}

/// Refuse the first `credential_secret` or `private_key_secret` at or below
/// `settings` that names no secret, by its path and never its value.
fn refuse_secret_literals(path: &str, settings: &serde_json::Value) -> Result<()> {
    match settings {
        serde_json::Value::Object(fields) => {
            for (name, value) in fields {
                let path = format!("{path}.{name}");
                match value.as_str() {
                    Some(spec)
                        if matches!(name.as_str(), "credential_secret" | "private_key_secret")
                            && !spec.is_empty() =>
                    {
                        if !scalo::secrets::is_reference(spec) {
                            return Err(Error::Config(format!(
                                "{path}: takes a secret reference such as \
                                 `vault:kv/data/app:key`, `env:NAME` or `file:/path`, \
                                 not the secret itself"
                            )));
                        }
                        scalo::secrets::check_spec(spec)
                            .map_err(|issue| Error::Config(format!("{path}: {issue}")))?;
                    }
                    _ => refuse_secret_literals(&path, value)?,
                }
            }
        }
        serde_json::Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                refuse_secret_literals(&format!("{path}[{index}]"), item)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Validate the connection ids of one source type: each must be non-empty and
/// unique within the type (they become cursor keys and metric labels).
fn validate_connection_ids(type_name: &str, ids: &[&str]) -> Result<()> {
    let mut seen = std::collections::HashSet::new();
    for id in ids {
        if id.trim().is_empty() {
            return Err(Error::Config(format!(
                "sources.{type_name}: every connection needs a non-empty 'id'"
            )));
        }
        if !seen.insert(*id) {
            return Err(Error::Config(format!(
                "sources.{type_name}: duplicate connection id '{id}' (ids must be unique)"
            )));
        }
    }
    Ok(())
}

/// Refuse connection ids that would share a cursor key across sources.
///
/// A connection's cursor keys are `<instance>.<id>` and
/// `<instance>.<id>.<unit>`, compared without case, so two ids equal after
/// normalising collide, and an id that starts with another id and a `.`
/// collides with that id's units.
fn validate_cursor_key_space(scheduled: &[(&'static str, &str)]) -> Result<()> {
    let normalised: Vec<(&str, &str, String)> = scheduled
        .iter()
        .map(|&(owner, id)| (owner, id, crate::cursor::normalize_cursor_key(id)))
        .collect();
    for (i, (owner, id, key)) in normalised.iter().enumerate() {
        for (other_owner, other, other_key) in &normalised[i + 1..] {
            if key == other_key {
                return Err(Error::Config(format!(
                    "sources.{owner} `{id}` and sources.{other_owner} `{other}` are the same cursor \
                     key `{key}`: connection ids are cursor keys compared without case, so each \
                     must be unique across every source"
                )));
            }
            for (long, long_owner, short, short_owner) in [
                (key, owner, other_key, other_owner),
                (other_key, other_owner, key, owner),
            ] {
                if long.len() > short.len()
                    && long.starts_with(short.as_str())
                    && long.as_bytes()[short.len()] == b'.'
                {
                    return Err(Error::Config(format!(
                        "sources.{long_owner} `{long}` starts with sources.{short_owner} \
                         `{short}.`, so its cursor key is the cursor key of a `{short}` unit. \
                         Rename one of them"
                    )));
                }
            }
        }
    }
    Ok(())
}

/// Refuse an `interval_secs` of 0: the scheduler would start each fetch the
/// moment the last one ended, and a scheduled container extractor's timer
/// panics on a zero period.
fn refuse_zero_interval(owner: &str, interval_secs: Option<u64>) -> Result<()> {
    if interval_secs == Some(0) {
        return Err(Error::Config(format!("{owner}: interval_secs must be > 0")));
    }
    Ok(())
}

/// The instance id [`derive_instance_id`] falls back to when nothing in the
/// config names or distinguishes the deployment. Every fetcher that reaches it
/// gets the same one, which is why [`Config::validate`] refuses it for a config
/// carrying more than one source.
const FALLBACK_INSTANCE_ID: &str = "dfe-fetcher";

/// Derive instance ID from config. Uses explicit value if set,
/// otherwise auto-derives from first enabled source's distinguishing config.
#[must_use]
pub fn derive_instance_id(config: &Config) -> String {
    use sha2::{Digest, Sha256};

    if let Some(ref id) = config.instance_id {
        return id.to_lowercase();
    }

    if config.sources.aws.enabled {
        let input = format!(
            "{}{}",
            config.sources.aws.region,
            config.sources.aws.access_key_id.as_deref().unwrap_or("")
        );
        let hash = hex::encode(&Sha256::digest(input.as_bytes())[..4]);
        return format!("aws-{hash}");
    }
    if config.sources.azure.enabled {
        let input = format!(
            "{}{}",
            config.sources.azure.tenant_id.as_deref().unwrap_or(""),
            config
                .sources
                .azure
                .subscription_id
                .as_deref()
                .unwrap_or("")
        );
        let hash = hex::encode(&Sha256::digest(input.as_bytes())[..4]);
        return format!("azure-{hash}");
    }
    if config.sources.m365.enabled {
        let input = config.sources.m365.tenant_id.as_deref().unwrap_or("");
        let hash = hex::encode(&Sha256::digest(input.as_bytes())[..4]);
        return format!("m365-{hash}");
    }
    if config.sources.gcp.enabled {
        let input = config.sources.gcp.project_id.as_deref().unwrap_or("");
        let hash = hex::encode(&Sha256::digest(input.as_bytes())[..4]);
        return format!("gcp-{hash}");
    }

    FALLBACK_INSTANCE_ID.to_string()
}

/// The startup warning for an `instance_id` the config left unset, or `None`
/// when it is set. The fallback id is the same in every such fetcher, so two of
/// them read and write each other's cursor keys, and the warning says that.
#[must_use]
pub fn unset_instance_id_warning(config: &Config) -> Option<String> {
    if config.instance_id.is_some() {
        return None;
    }
    let derived = derive_instance_id(config);
    Some(if derived == FALLBACK_INSTANCE_ID {
        format!(
            "Instance ID fell back to '{FALLBACK_INSTANCE_ID}', which every fetcher without \
             'instance_id' shares, so two of them collide on cursor keys. Set 'instance_id' \
             in config"
        )
    } else {
        "Instance ID was auto-derived from the source config. Set 'instance_id' in config \
         for stable cursor keys"
            .to_string()
    })
}

/// Reload configuration from the same source.
///
/// # Errors
///
/// Returns the errors of [`Config::load`].
pub fn reload_config(current: &Config) -> Result<Config> {
    Config::load(current.config_path.as_deref())
}

impl ApplyFlatEnv for Config {
    fn apply_flat_env(&mut self, prefix: &str) {
        // Kafka
        if let Some(v) = flat_env::flat_env_list(prefix, "KAFKA_BROKERS") {
            self.kafka.brokers = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "KAFKA_CLIENT_ID") {
            self.kafka.client_id = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "KAFKA_SASL_MECHANISM") {
            let sasl = self.kafka.sasl.get_or_insert_with(SaslConfig::default);
            // No `enabled = true` here: an existing block keeps whatever it
            // set, and a block created by this line already defaults to on.
            sasl.mechanism = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "KAFKA_SECURITY_PROTOCOL") {
            self.kafka.tls.enabled = Some(v.to_uppercase().contains("SSL"));
        }
        if let Some(v) = flat_env::flat_env_bool(prefix, "KAFKA_ALLOW_INSECURE_TRANSPORT") {
            self.kafka.allow_insecure_transport = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "KAFKA_SASL_USER") {
            let sasl = self.kafka.sasl.get_or_insert_with(SaslConfig::default);
            sasl.username = v;
        }
        if let Some(v) = flat_env::flat_env_string_sensitive(prefix, "KAFKA_SASL_PASSWORD") {
            let sasl = self.kafka.sasl.get_or_insert_with(SaslConfig::default);
            sasl.password = SensitiveString::from(v);
        }

        // Scheduler
        if let Some(v) = flat_env::flat_env_parsed::<u64>(prefix, "DEFAULT_INTERVAL_SECS") {
            self.scheduler.default_interval_secs = v;
        }

        // Topic suffix
        if let Some(v) = flat_env::flat_env_string(prefix, "TOPIC_SUFFIX") {
            self.kafka.topic_suffix = v;
        }

        // Metrics
        if let Some(v) = flat_env::flat_env_string(prefix, "METRICS_ADDRESS") {
            self.metrics.address = v;
        }

        // Config reload
        if let Some(v) = flat_env::flat_env_parsed::<u64>(prefix, "CONFIG_RELOAD_SECS") {
            self.config_reload_secs = v;
        }

        // DLQ (fleet-uniform names: DLQ_ENABLED / DLQ_TOPIC / DLQ_MODE).
        // TOPIC routes every entry to one fixed topic (the per-app standard,
        // e.g. dfe_fetcher_dlq) rather than per-destination suffix topics.
        if let Some(v) = flat_env::flat_env_bool(prefix, "DLQ_ENABLED") {
            self.dlq.enabled = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "DLQ_PATH") {
            self.dlq.file.path = v.into();
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "DLQ_TOPIC") {
            self.dlq.kafka.routing = scalo::dlq::DlqRouting::Common;
            self.dlq.kafka.common_topic = Some(v);
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "DLQ_MODE") {
            use scalo::dlq::DlqMode;
            self.dlq.mode = match v.as_str() {
                "fan_out" => DlqMode::FanOut,
                "file_only" => DlqMode::FileOnly,
                "kafka_only" => DlqMode::KafkaOnly,
                "cascade" => DlqMode::Cascade,
                other => {
                    // A typo'd mode must not silently pick a backend -- cascade
                    // includes the file backend, an EROFS no-op deployed.
                    tracing::warn!(mode = %other, "unknown DLQ_MODE, using cascade");
                    DlqMode::Cascade
                }
            };
        }
    }
}

// =============================================================================
// Scheduler configuration
// =============================================================================

/// Scheduler configuration for fetch timing.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct SchedulerConfig {
    /// Default fetch interval in seconds (used when source doesn't specify its own).
    pub default_interval_secs: u64,

    /// Maximum concurrent fetch tasks across all sources.
    pub max_concurrent_fetches: usize,

    /// Jitter percentage (0-100) added to intervals to avoid thundering herd.
    pub jitter_percent: u8,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            default_interval_secs: 300, // 5 minutes
            max_concurrent_fetches: 10,
            jitter_percent: 10,
        }
    }
}

// =============================================================================
// Sources configuration
// =============================================================================

/// Top-level sources configuration.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct SourcesConfig {
    /// AWS source configuration.
    pub aws: AwsSourceConfig,

    /// Azure source configuration.
    pub azure: AzureSourceConfig,

    /// Microsoft 365 source configuration.
    pub m365: M365SourceConfig,

    /// Google Cloud Platform source configuration.
    pub gcp: GcpSourceConfig,

    /// GitHub audit-log source configuration.
    pub github: GithubSourceConfig,

    /// Okta System Log source configuration.
    pub okta: OktaSourceConfig,

    /// Cloudflare audit-log source configuration.
    pub cloudflare: CloudflareSourceConfig,

    /// 1Password Events Reporting source configuration.
    pub onepassword: OnePasswordSourceConfig,

    /// CrowdStrike Falcon source configuration.
    pub crowdstrike: CrowdstrikeSourceConfig,

    /// Slack audit-log source configuration.
    pub slack: SlackSourceConfig,

    /// Bitwarden Events API source configuration.
    pub bitwarden: BitwardenSourceConfig,

    /// Duo Admin API source configuration.
    pub duo: DuoSourceConfig,

    /// PyPI supply-chain audit source configuration.
    pub pypi: PypiSourceConfig,

    /// crates.io supply-chain audit source configuration.
    pub crates_io: CratesIoSourceConfig,

    /// Go module-proxy supply-chain audit source configuration.
    pub go_modules: GoModulesSourceConfig,

    /// Google Workspace Reports API source configuration.
    ///
    /// Requires a Google Workspace service account with domain-wide
    /// delegation and Admin-console scope grants.
    pub google_workspace: GoogleWorkspaceSourceConfig,

    /// GCP Pub/Sub pull source configuration.
    ///
    /// Requires a tenant-side Log Sink, Pub/Sub topic and subscription.
    pub gcp_pubsub: GcpPubsubSourceConfig,

    /// Object-store source configuration: S3, and the stores that speak its API.
    pub object_store: ObjectStoreSourceConfig,

    /// Salesforce audit source configuration (SetupAuditTrail,
    /// LoginHistory, EventLogFile).
    ///
    /// Requires a Salesforce connected app and an integration user.
    pub salesforce: SalesforceSourceConfig,

    /// Declarative REST sources on the source framework, keyed by instance id.
    ///
    /// Each entry binds a profile (a shipped one by name, or written inline)
    /// to one deployment's identity: base URL, credential kind and refs,
    /// topic, interval, per-unit narrowing. The id is the connection id: the
    /// cursor key, the metric and log label, and the `_source_fetcher` prefix.
    pub rest: BTreeMap<String, RestInstance>,

    /// Database sources on the source framework, keyed by instance id.
    ///
    /// Each entry names an engine (`odbc` with a dialect, `clickhouse`,
    /// `mongodb` or `hana`), its connection string as a credential spec, the block-cursor bounds,
    /// and the stores: each a query dumped whole into the snapshot envelope
    /// or tailed by keyset. The id is the connection id, as for `rest`. An
    /// engine this binary was built without is refused at load.
    pub db: BTreeMap<String, DbInstance>,

    /// File sources on the source framework, keyed by instance id.
    ///
    /// Each entry names units: a `dump` (globs of NDJSON, JSON-array or CSV
    /// files, gzip by magic, each read once into the snapshot envelope) or
    /// a `tail` (files followed through rotation, lines committed after
    /// acknowledgement). The id is the connection id, as for `rest`. A tail
    /// on a binary built without the tailer is refused at load.
    pub file: BTreeMap<String, FileInstance>,
}

impl Default for SourcesConfig {
    fn default() -> Self {
        Self {
            rest: BTreeMap::new(),
            db: BTreeMap::new(),
            file: BTreeMap::new(),
            aws: AwsSourceConfig::default(),
            azure: AzureSourceConfig::default(),
            m365: M365SourceConfig::default(),
            gcp: GcpSourceConfig::default(),
            github: GithubSourceConfig::default(),
            okta: OktaSourceConfig::default(),
            cloudflare: CloudflareSourceConfig::default(),
            onepassword: OnePasswordSourceConfig::default(),
            crowdstrike: CrowdstrikeSourceConfig::default(),
            slack: SlackSourceConfig::default(),
            bitwarden: BitwardenSourceConfig::default(),
            duo: DuoSourceConfig::default(),
            pypi: PypiSourceConfig::default(),
            crates_io: CratesIoSourceConfig::default(),
            go_modules: GoModulesSourceConfig::default(),
            google_workspace: GoogleWorkspaceSourceConfig::default(),
            gcp_pubsub: GcpPubsubSourceConfig::default(),
            object_store: ObjectStoreSourceConfig::default(),
            salesforce: SalesforceSourceConfig::default(),
        }
    }
}

impl SourcesConfig {
    /// Every typed block's CEL `filter`, keyed by its `sources.` name, read
    /// off the [registry](builtin::REGISTRY).
    ///
    /// One table drives both `Config::validate` and the per-row rules a
    /// driver compiles, so a filter cannot be accepted at startup and then
    /// never applied. `test_filter_table_covers_every_source` fails if a
    /// block with a `filter` field is missing from the registry.
    #[must_use]
    pub fn filters(&self) -> Vec<(&'static str, Option<&str>)> {
        builtin::REGISTRY
            .iter()
            .map(|block| (block.name, block.filter(self)))
            .collect()
    }

    /// Every typed block's `enabled` flag, keyed by its `sources.` name,
    /// read off the [registry](builtin::REGISTRY).
    #[must_use]
    pub fn enabled_flags(&self) -> Vec<(&'static str, bool)> {
        builtin::REGISTRY
            .iter()
            .map(|block| (block.name, block.enabled(self)))
            .collect()
    }

    /// Whether any source is enabled: a typed source, a REST instance, a
    /// database instance or a file instance.
    #[must_use]
    pub fn any_enabled(&self) -> bool {
        self.enabled_flags().iter().any(|(_, enabled)| *enabled)
            || self.rest.values().any(|r| r.enabled)
            || self.db.values().any(|d| d.enabled)
            || self.file.values().any(|f| f.enabled)
    }

    /// Every connection id the config schedules a fetch task for: each
    /// enabled built-in block's resolved connections, plus each enabled
    /// `sources.rest`, `sources.db` and `sources.file` entry. Exactly the set
    /// `main` expands at start, so the set of running tasks can be diffed
    /// against the live config.
    ///
    /// Infallible, so a reload can never skip the diff for a config error.
    #[must_use]
    pub fn scheduled_connection_ids(&self) -> BTreeSet<&str> {
        self.scheduled_connections()
            .into_iter()
            .map(|(_, id)| id)
            .collect()
    }

    /// [`Self::scheduled_connection_ids`] with each id's `sources.` block and
    /// nothing merged, so two sources naming one id both appear.
    #[must_use]
    pub fn scheduled_connections(&self) -> Vec<(&'static str, &str)> {
        builtin::REGISTRY
            .iter()
            .filter(|block| block.enabled(self))
            .flat_map(|block| {
                block
                    .connection_ids(self)
                    .into_iter()
                    .map(move |id| (block.name, id))
            })
            .chain(
                self.rest
                    .iter()
                    .filter(|(_, instance)| instance.enabled)
                    .map(|(id, _)| ("rest", id.as_str())),
            )
            .chain(
                self.db
                    .iter()
                    .filter(|(_, instance)| instance.enabled)
                    .map(|(id, _)| ("db", id.as_str())),
            )
            .chain(
                self.file
                    .iter()
                    .filter(|(_, instance)| instance.enabled)
                    .map(|(id, _)| ("file", id.as_str())),
            )
            .collect()
    }

    /// The batch bounds a `sources.rest`, `sources.db` or `sources.file`
    /// entry sets for itself, by its connection id; `None` when it sets none
    /// and the deployment's `accumulate` applies.
    #[must_use]
    pub fn accumulate_for_source(&self, connection_id: &str) -> Option<AccumulateConfig> {
        if let Some(instance) = self.rest.get(connection_id) {
            return instance.accumulate;
        }
        if let Some(instance) = self.db.get(connection_id) {
            return instance.accumulate;
        }
        self.file.get(connection_id).and_then(|i| i.accumulate)
    }

    /// The CEL keep-filter of the source a driver runs, by its connection
    /// id: a `sources.rest`, `sources.db` or `sources.file` entry's own
    /// filter, or the type-wide filter of the typed block whose resolved
    /// connection ids include it; `None` when nothing owns the id or it has
    /// no filter.
    ///
    /// The id is resolved through the registry, never by splitting the
    /// `_source_fetcher` tag on `.`, so a connection under `connections[]`
    /// (`gh-acme`) finds its block's filter and `gcp_pubsub` cannot match a
    /// `gcp` prefix.
    #[must_use]
    pub fn filter_for_source(&self, connection_id: &str) -> Option<&str> {
        if let Some(instance) = self.rest.get(connection_id) {
            return instance.filter.as_deref();
        }
        if let Some(instance) = self.db.get(connection_id) {
            return instance.filter.as_deref();
        }
        if let Some(instance) = self.file.get(connection_id) {
            return instance.filter.as_deref();
        }
        builtin::REGISTRY
            .iter()
            .find(|block| block.connection_ids(self).contains(&connection_id))
            .and_then(|block| block.filter(self))
    }
}

// =============================================================================
// Multi-endpoint (GA 2.2) connection model
// =============================================================================
//
// A source TYPE (e.g. AWS) maps 1:1 to a fetcher pod group and carries a
// `connections` list -- many accounts/tenants of that ONE type, each polled by
// its own scheduler task. Type-wide fields (`services`, `topic`, `filter`, the
// default `interval_secs`) live at the top of the type config and are SHARED by
// every connection. Connection-specific fields (credentials, region, endpoints)
// live per entry in `connections`. When `connections` is empty the top-level
// fields define a single implicit connection (id = the type name), preserving
// single-account configs and their cursor keys.

/// One resolved connection, ready to instantiate a source.
///
/// Produced by each type config's `resolved()`: the shared type-level fields
/// merged with one connection's identity/credentials, tagged with a stable
/// `id`. The `id` is the connection's cursor key (C4) and its metric/log/DLQ
/// label -- keep it identical to the engine's source-def connection `id`.
#[derive(Debug, Clone)]
pub struct Resolved<C> {
    /// Stable connection id: cursor key + metric/log/DLQ label.
    pub id: String,

    /// Per-connection source config (shared type fields + this connection).
    pub config: C,

    /// Effective fetch-interval override for this connection, in seconds.
    /// Per-connection override falls back to the type-level `interval_secs`.
    pub interval_secs: Option<u64>,
}

impl<C> Resolved<C> {
    /// Wrap a single config as a one-element connection list (the implicit
    /// single-connection form: id defaults to the type name).
    pub fn single(id: impl Into<String>, config: C, interval_secs: Option<u64>) -> Vec<Self> {
        vec![Self {
            id: id.into(),
            config,
            interval_secs,
        }]
    }
}

/// A typed source block that carries a `connections` list.
///
/// The type-wide fields are shared by every connection and each entry
/// overlays its own identity on a copy of them; a block supplies the overlay
/// and inherits the one `resolved` expansion.
pub trait ConnectionOverlay: Clone {
    /// One entry of the block's `connections`.
    type Connection;

    /// The block's `connections`.
    fn connections(&self) -> &[Self::Connection];

    /// The block's `connections`, cleared on the per-connection copy because
    /// the runtime config never re-reads it.
    fn connections_mut(&mut self) -> &mut Vec<Self::Connection>;

    /// The type-level interval a connection without its own inherits.
    fn interval_secs(&self) -> Option<u64>;

    /// A connection's stable id.
    fn connection_id(connection: &Self::Connection) -> &str;

    /// A connection's own interval override.
    fn connection_interval_secs(connection: &Self::Connection) -> Option<u64>;

    /// Write the connection's set fields over the type-wide ones.
    fn overlay(&mut self, connection: &Self::Connection);

    /// The ids the block resolves to: each connection's own, or `default_id`
    /// alone for the implicit single connection.
    fn connection_ids<'a>(&'a self, default_id: &'a str) -> Vec<&'a str> {
        if self.connections().is_empty() {
            return vec![default_id];
        }
        self.connections().iter().map(Self::connection_id).collect()
    }

    /// Expand into one resolved config per connection (C1/C4). With no
    /// `connections`, returns the single implicit connection keyed on
    /// `default_id`.
    #[must_use]
    fn resolved(&self, default_id: &str) -> Vec<Resolved<Self>> {
        let without_connections = || {
            let mut copy = self.clone();
            copy.connections_mut().clear();
            copy
        };
        if self.connections().is_empty() {
            return Resolved::single(default_id, without_connections(), self.interval_secs());
        }
        self.connections()
            .iter()
            .map(|connection| {
                let mut config = without_connections();
                config.overlay(connection);
                Resolved {
                    id: Self::connection_id(connection).to_owned(),
                    config,
                    interval_secs: Self::connection_interval_secs(connection)
                        .or(self.interval_secs()),
                }
            })
            .collect()
    }
}

/// One AWS connection: an account/region + its credentials. Type-wide fields
/// (`services`, `topic`, `filter`) are shared and stay on [`AwsSourceConfig`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
pub struct AwsConnection {
    /// Stable, unique connection id (cursor key + metric/log label).
    pub id: String,

    /// AWS region. Inherits the type-level `region` when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,

    /// Access key ID (prefer `credential_secret` in production).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_key_id: Option<String>,

    /// Secret access key (always redacted in serialisation).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_access_key: Option<SensitiveString>,

    /// Assume role ARN for cross-account access.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assume_role_arn: Option<String>,

    /// Secret source for credentials ("provider:path:key").
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// Endpoint URL override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint_override: Option<String>,

    /// Per-connection fetch-interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,
}

/// AWS source configuration.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct AwsSourceConfig {
    /// Enable AWS source.
    pub enabled: bool,

    /// AWS region.
    pub region: String,

    /// Access key ID (prefer secrets manager in production).
    pub access_key_id: Option<String>,

    /// Secret access key (prefer secrets manager in production; always redacted in serialisation).
    pub secret_access_key: Option<SensitiveString>,

    /// Assume role ARN for cross-account access.
    pub assume_role_arn: Option<String>,

    /// Secret source for credentials.
    /// Format: `vault:<mount>/<path>:<key>` (e.g. `vault:kv/data/aws:credentials`),
    /// where the first segment is the KV v2 mount and a `data` segment after it is
    /// optional.
    #[serde(deserialize_with = "empty_is_unset")]
    pub credential_secret: Option<SensitiveString>,

    /// Fetch interval override in seconds.
    pub interval_secs: Option<u64>,

    /// Services to fetch from.
    pub services: Vec<AwsService>,

    /// Output Kafka topic.
    pub topic: String,

    /// Endpoint URL override for testing (e.g., wiremock server URI).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint_override: Option<String>,

    /// CEL filter expression applied to fetched records.
    #[serde(default)]
    pub filter: Option<String>,

    /// Multiple accounts/regions of this type, each polled independently.
    /// Empty = a single implicit connection from the fields above.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub connections: Vec<AwsConnection>,
}

impl Default for AwsSourceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            region: "us-east-1".to_string(),
            access_key_id: None,
            secret_access_key: None,
            assume_role_arn: None,
            credential_secret: None,
            interval_secs: None,
            services: vec![],
            topic: "aws".to_string(),
            endpoint_override: None,
            filter: None,
            connections: vec![],
        }
    }
}

impl ConnectionOverlay for AwsSourceConfig {
    type Connection = AwsConnection;

    fn connections(&self) -> &[AwsConnection] {
        &self.connections
    }

    fn connections_mut(&mut self) -> &mut Vec<AwsConnection> {
        &mut self.connections
    }

    fn interval_secs(&self) -> Option<u64> {
        self.interval_secs
    }

    fn connection_id(connection: &AwsConnection) -> &str {
        &connection.id
    }

    fn connection_interval_secs(connection: &AwsConnection) -> Option<u64> {
        connection.interval_secs
    }

    fn overlay(&mut self, connection: &AwsConnection) {
        if let Some(region) = &connection.region {
            self.region.clone_from(region);
        }
        overlay_opt(&mut self.access_key_id, &connection.access_key_id);
        overlay_opt(&mut self.secret_access_key, &connection.secret_access_key);
        overlay_opt(&mut self.assume_role_arn, &connection.assume_role_arn);
        overlay_opt(&mut self.credential_secret, &connection.credential_secret);
        overlay_opt(&mut self.endpoint_override, &connection.endpoint_override);
    }
}

/// AWS service to fetch data from.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct AwsService {
    /// Service name (e.g., "cloudtrail", "guardduty", "securityhub", "config").
    pub name: String,

    /// Service-specific configuration.
    #[serde(default)]
    pub config: HashMap<String, serde_json::Value>,
}

/// One Azure connection: a tenant/subscription + its service-principal
/// credentials. Type-wide fields (`services`, `topic`, `filter`) are shared and
/// stay on [`AzureSourceConfig`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
pub struct AzureConnection {
    /// Stable, unique connection id (cursor key + metric/log label).
    pub id: String,

    /// Azure tenant ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,

    /// Client (application) ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,

    /// Client secret (always redacted in serialisation).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<SensitiveString>,

    /// Secret source for credentials ("provider:path:key").
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// Subscription ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscription_id: Option<String>,

    /// Management API base URL override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub management_url_override: Option<String>,

    /// Graph API base URL override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub graph_url_override: Option<String>,

    /// Token endpoint URL override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_url_override: Option<String>,

    /// Per-connection fetch-interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,
}

/// Azure source configuration.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct AzureSourceConfig {
    /// Enable Azure source.
    pub enabled: bool,

    /// Azure tenant ID.
    pub tenant_id: Option<String>,

    /// Client (application) ID.
    pub client_id: Option<String>,

    /// Client secret (prefer secrets manager in production; always redacted in serialisation).
    pub client_secret: Option<SensitiveString>,

    /// Secret source for credentials.
    #[serde(deserialize_with = "empty_is_unset")]
    pub credential_secret: Option<SensitiveString>,

    /// Subscription ID.
    pub subscription_id: Option<String>,

    /// Fetch interval override in seconds.
    pub interval_secs: Option<u64>,

    /// Services to fetch from.
    pub services: Vec<AzureService>,

    /// Output Kafka topic.
    pub topic: String,

    /// Management API base URL override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub management_url_override: Option<String>,

    /// Graph API base URL override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub graph_url_override: Option<String>,

    /// Token endpoint URL override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_url_override: Option<String>,

    /// CEL filter expression applied to fetched records.
    #[serde(default)]
    pub filter: Option<String>,

    /// Multiple tenants/subscriptions of this type, each polled independently.
    /// Empty = a single implicit connection from the fields above.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub connections: Vec<AzureConnection>,
}

impl Default for AzureSourceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            tenant_id: None,
            client_id: None,
            client_secret: None,
            credential_secret: None,
            subscription_id: None,
            interval_secs: None,
            services: vec![],
            topic: "azure".to_string(),
            management_url_override: None,
            graph_url_override: None,
            token_url_override: None,
            filter: None,
            connections: vec![],
        }
    }
}

impl ConnectionOverlay for AzureSourceConfig {
    type Connection = AzureConnection;

    fn connections(&self) -> &[AzureConnection] {
        &self.connections
    }

    fn connections_mut(&mut self) -> &mut Vec<AzureConnection> {
        &mut self.connections
    }

    fn interval_secs(&self) -> Option<u64> {
        self.interval_secs
    }

    fn connection_id(connection: &AzureConnection) -> &str {
        &connection.id
    }

    fn connection_interval_secs(connection: &AzureConnection) -> Option<u64> {
        connection.interval_secs
    }

    fn overlay(&mut self, connection: &AzureConnection) {
        overlay_opt(&mut self.tenant_id, &connection.tenant_id);
        overlay_opt(&mut self.client_id, &connection.client_id);
        overlay_opt(&mut self.client_secret, &connection.client_secret);
        overlay_opt(&mut self.credential_secret, &connection.credential_secret);
        overlay_opt(&mut self.subscription_id, &connection.subscription_id);
        overlay_opt(
            &mut self.management_url_override,
            &connection.management_url_override,
        );
        overlay_opt(&mut self.graph_url_override, &connection.graph_url_override);
        overlay_opt(&mut self.token_url_override, &connection.token_url_override);
    }
}

/// Azure service to fetch data from.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct AzureService {
    /// Service name (e.g., "activity_log", "defender", "sentinel",
    /// "entra_signins", "entra_directory_audits", "entra_provisioning",
    /// "log_analytics").
    pub name: String,

    /// Service-specific configuration.
    #[serde(default)]
    pub config: HashMap<String, serde_json::Value>,
}

/// One M365 connection: a tenant + its application credentials. Type-wide
/// fields (`services`, `topic`, `filter`) are shared and stay on
/// [`M365SourceConfig`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
pub struct M365Connection {
    /// Stable, unique connection id (cursor key + metric/log label).
    pub id: String,

    /// Azure AD tenant ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,

    /// Client (application) ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,

    /// Client secret (always redacted in serialisation).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<SensitiveString>,

    /// Secret source for credentials ("provider:path:key").
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// Management API (manage.office.com) base URL override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub management_url_override: Option<String>,

    /// Graph API base URL override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub graph_url_override: Option<String>,

    /// Token endpoint URL override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_url_override: Option<String>,

    /// Per-connection fetch-interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,
}

/// Microsoft 365 source configuration.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct M365SourceConfig {
    /// Enable M365 source.
    pub enabled: bool,

    /// Azure AD tenant ID.
    pub tenant_id: Option<String>,

    /// Client (application) ID.
    pub client_id: Option<String>,

    /// Client secret (prefer secrets manager in production; always redacted in serialisation).
    pub client_secret: Option<SensitiveString>,

    /// Secret source for credentials.
    #[serde(deserialize_with = "empty_is_unset")]
    pub credential_secret: Option<SensitiveString>,

    /// Fetch interval override in seconds.
    pub interval_secs: Option<u64>,

    /// Services to fetch from.
    pub services: Vec<M365Service>,

    /// Output Kafka topic.
    pub topic: String,

    /// Management API (manage.office.com) base URL override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub management_url_override: Option<String>,

    /// Graph API base URL override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub graph_url_override: Option<String>,

    /// Token endpoint URL override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_url_override: Option<String>,

    /// The `PublisherIdentifier` every Management Activity call carries,
    /// keying this deployment's OMAP rate budget; the shared default unless
    /// set, and an operator who set `M365_PUBLISHER_IDENTIFIER` in the
    /// environment must move it here, as the environment is no longer read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_identifier: Option<String>,

    /// CEL filter expression applied to fetched records.
    #[serde(default)]
    pub filter: Option<String>,

    /// Multiple tenants of this type, each polled independently.
    /// Empty = a single implicit connection from the fields above.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub connections: Vec<M365Connection>,
}

impl Default for M365SourceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            tenant_id: None,
            client_id: None,
            client_secret: None,
            credential_secret: None,
            interval_secs: None,
            services: vec![],
            topic: "m365".to_string(),
            management_url_override: None,
            graph_url_override: None,
            token_url_override: None,
            publisher_identifier: None,
            filter: None,
            connections: vec![],
        }
    }
}

impl ConnectionOverlay for M365SourceConfig {
    type Connection = M365Connection;

    fn connections(&self) -> &[M365Connection] {
        &self.connections
    }

    fn connections_mut(&mut self) -> &mut Vec<M365Connection> {
        &mut self.connections
    }

    fn interval_secs(&self) -> Option<u64> {
        self.interval_secs
    }

    fn connection_id(connection: &M365Connection) -> &str {
        &connection.id
    }

    fn connection_interval_secs(connection: &M365Connection) -> Option<u64> {
        connection.interval_secs
    }

    fn overlay(&mut self, connection: &M365Connection) {
        overlay_opt(&mut self.tenant_id, &connection.tenant_id);
        overlay_opt(&mut self.client_id, &connection.client_id);
        overlay_opt(&mut self.client_secret, &connection.client_secret);
        overlay_opt(&mut self.credential_secret, &connection.credential_secret);
        overlay_opt(
            &mut self.management_url_override,
            &connection.management_url_override,
        );
        overlay_opt(&mut self.graph_url_override, &connection.graph_url_override);
        overlay_opt(&mut self.token_url_override, &connection.token_url_override);
    }
}

/// M365 service to fetch data from.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct M365Service {
    /// Service name (e.g., "audit_log", "exchange_audit", "dlp", "alerts").
    pub name: String,

    /// Service-specific configuration.
    #[serde(default)]
    pub config: HashMap<String, serde_json::Value>,
}

/// One GCP connection: a project + its service-account credentials. Type-wide
/// fields (`services`, `topic`, `filter`) are shared and stay on
/// [`GcpSourceConfig`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
pub struct GcpConnection {
    /// Stable, unique connection id (cursor key + metric/log label).
    pub id: String,

    /// GCP project ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,

    /// The service-account key JSON, or the path of its file. A value opening
    /// with `{` is the key itself, which is how a Secret set as an env var delivers it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_account_key: Option<SensitiveString>,

    /// Secret source for credentials ("provider:path:key").
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// API base URL override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Token endpoint URL override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_url_override: Option<String>,

    /// Per-connection fetch-interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,
}

/// Google Cloud Platform source configuration.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct GcpSourceConfig {
    /// Enable GCP source.
    pub enabled: bool,

    /// GCP project ID.
    pub project_id: Option<String>,

    /// The service-account key JSON, or the path of its file. A value opening
    /// with `{` is the key itself, which is how a Secret set as an env var delivers it.
    pub service_account_key: Option<SensitiveString>,

    /// Secret source for credentials.
    #[serde(deserialize_with = "empty_is_unset")]
    pub credential_secret: Option<SensitiveString>,

    /// Fetch interval override in seconds.
    pub interval_secs: Option<u64>,

    /// Services to fetch from.
    pub services: Vec<GcpService>,

    /// Output Kafka topic.
    pub topic: String,

    /// API base URL override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Token endpoint URL override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_url_override: Option<String>,

    /// CEL filter expression applied to fetched records.
    #[serde(default)]
    pub filter: Option<String>,

    /// Multiple projects of this type, each polled independently.
    /// Empty = a single implicit connection from the fields above.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub connections: Vec<GcpConnection>,
}

impl Default for GcpSourceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            project_id: None,
            service_account_key: None,
            credential_secret: None,
            interval_secs: None,
            services: vec![],
            topic: "gcp".to_string(),
            api_url_override: None,
            token_url_override: None,
            filter: None,
            connections: vec![],
        }
    }
}

impl ConnectionOverlay for GcpSourceConfig {
    type Connection = GcpConnection;

    fn connections(&self) -> &[GcpConnection] {
        &self.connections
    }

    fn connections_mut(&mut self) -> &mut Vec<GcpConnection> {
        &mut self.connections
    }

    fn interval_secs(&self) -> Option<u64> {
        self.interval_secs
    }

    fn connection_id(connection: &GcpConnection) -> &str {
        &connection.id
    }

    fn connection_interval_secs(connection: &GcpConnection) -> Option<u64> {
        connection.interval_secs
    }

    fn overlay(&mut self, connection: &GcpConnection) {
        overlay_opt(&mut self.project_id, &connection.project_id);
        overlay_opt(
            &mut self.service_account_key,
            &connection.service_account_key,
        );
        overlay_opt(&mut self.credential_secret, &connection.credential_secret);
        overlay_opt(&mut self.api_url_override, &connection.api_url_override);
        overlay_opt(&mut self.token_url_override, &connection.token_url_override);
    }
}

/// GCP service to fetch data from.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct GcpService {
    /// Service name (e.g., "admin_activity", "data_access", "system_event",
    /// "policy_denied", "vpc_flow_logs", "dns_queries", "storage_access",
    /// "scc", "cloud_logging").
    pub name: String,

    /// Service-specific configuration.
    #[serde(default)]
    pub config: HashMap<String, serde_json::Value>,
}

/// GitHub source configuration.
///
/// Pulls audit-log events from either a GitHub organisation
/// (`/orgs/{org}/audit-log`) or a GitHub Enterprise Cloud account
/// (`/enterprises/{enterprise}/audit-log`). Set exactly one of `org` or
/// `enterprise` per fetcher instance - scale to multiple by deploying multiple
/// fetcher instances with different configs (per the no-horizontal-scaling rule
/// in CLAUDE.md).
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct GithubSourceConfig {
    /// Enable GitHub source.
    pub enabled: bool,

    /// Organisation slug for `/orgs/{org}/audit-log`. Exactly one of `org` /
    /// `enterprise` must be set when enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub org: Option<String>,

    /// Enterprise slug for `/enterprises/{enterprise}/audit-log`. Requires a
    /// GitHub Enterprise Cloud plan.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enterprise: Option<String>,

    /// Personal Access Token, fine-grained PAT, or GitHub App installation
    /// token. Required scope: `read:audit_log`. Enterprise audit logs take a
    /// classic PAT only. Always redacted on serialisation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<SensitiveString>,

    /// Secret source spec for the token (e.g. `vault:kv/data/github:token`).
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// API base URL override for testing (e.g. wiremock).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Fetch interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,

    /// Services to fetch from.
    pub services: Vec<GithubService>,

    /// Output Kafka topic.
    pub topic: String,

    /// CEL filter expression applied to fetched records.
    #[serde(default)]
    pub filter: Option<String>,

    /// Multiple orgs/enterprises of this type, each polled independently.
    /// Empty = a single implicit connection from the fields above.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub connections: Vec<GithubConnection>,
}

/// One GitHub connection: an org or enterprise + its token. Type-wide fields
/// (`services`, `topic`, `filter`) are shared and stay on
/// [`GithubSourceConfig`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
pub struct GithubConnection {
    /// Stable, unique connection id (cursor key + metric/log label).
    pub id: String,

    /// Organisation slug for `/orgs/{org}/audit-log`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub org: Option<String>,

    /// Enterprise slug for `/enterprises/{enterprise}/audit-log`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enterprise: Option<String>,

    /// Audit-log token (always redacted on serialisation).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<SensitiveString>,

    /// Secret source spec for the token ("provider:path:key").
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// API base URL override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Per-connection fetch-interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,
}

impl Default for GithubSourceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            org: None,
            enterprise: None,
            token: None,
            credential_secret: None,
            api_url_override: None,
            interval_secs: None,
            services: vec![],
            topic: "github".to_string(),
            filter: None,
            connections: vec![],
        }
    }
}

impl ConnectionOverlay for GithubSourceConfig {
    type Connection = GithubConnection;

    fn connections(&self) -> &[GithubConnection] {
        &self.connections
    }

    fn connections_mut(&mut self) -> &mut Vec<GithubConnection> {
        &mut self.connections
    }

    fn interval_secs(&self) -> Option<u64> {
        self.interval_secs
    }

    fn connection_id(connection: &GithubConnection) -> &str {
        &connection.id
    }

    fn connection_interval_secs(connection: &GithubConnection) -> Option<u64> {
        connection.interval_secs
    }

    fn overlay(&mut self, connection: &GithubConnection) {
        overlay_opt(&mut self.org, &connection.org);
        overlay_opt(&mut self.enterprise, &connection.enterprise);
        overlay_opt(&mut self.token, &connection.token);
        overlay_opt(&mut self.credential_secret, &connection.credential_secret);
        overlay_opt(&mut self.api_url_override, &connection.api_url_override);
    }
}

/// GitHub service to fetch data from.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct GithubService {
    /// Service name (currently only "audit_log").
    pub name: String,

    /// Service-specific configuration. Recognised keys for `audit_log`:
    /// - `include`: one of `"all"` (default), `"web"`, or `"git"`.
    #[serde(default)]
    pub config: HashMap<String, serde_json::Value>,
}

/// Okta source configuration.
///
/// Pulls events from the Okta System Log API
/// (`{tenant_url}/api/v1/logs`). One Okta tenant per fetcher instance.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct OktaSourceConfig {
    /// Enable Okta source.
    pub enabled: bool,

    /// Tenant URL, e.g. `https://your-tenant.okta.com` (no trailing slash).
    /// The OAuth-style preview API uses `oktapreview.com`; either is accepted
    /// here verbatim. Override per environment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_url: Option<String>,

    /// SSWS API token (legacy auth) or bearer token from OAuth.
    /// Always redacted on serialisation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<SensitiveString>,

    /// If `true`, send the token as `Authorization: SSWS <token>` (Okta's
    /// legacy API-token header). If `false`, send as `Authorization: Bearer
    /// <token>` (OAuth access token). Default: `true`.
    #[serde(default = "default_okta_use_ssws")]
    pub use_ssws_header: bool,

    /// Secret source spec for the token (e.g. `vault:kv/data/okta:token`).
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// API base override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Fetch interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,

    /// Services to fetch from.
    pub services: Vec<OktaService>,

    /// Output Kafka topic.
    pub topic: String,

    /// CEL filter expression applied to fetched records.
    #[serde(default)]
    pub filter: Option<String>,

    /// Multiple tenants of this type, each polled independently.
    /// Empty = a single implicit connection from the fields above.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub connections: Vec<OktaConnection>,
}

/// One Okta connection: a tenant URL + its token. Type-wide fields (`services`,
/// `topic`, `filter`) are shared and stay on [`OktaSourceConfig`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
pub struct OktaConnection {
    /// Stable, unique connection id (cursor key + metric/log label).
    pub id: String,

    /// Tenant URL, e.g. `https://your-tenant.okta.com` (no trailing slash).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_url: Option<String>,

    /// SSWS API token or OAuth bearer token (always redacted).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<SensitiveString>,

    /// Override the SSWS vs Bearer header choice for this connection.
    /// Inherits the type-level `use_ssws_header` when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub use_ssws_header: Option<bool>,

    /// Secret source spec for the token ("provider:path:key").
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// API base override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Per-connection fetch-interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,
}

fn default_okta_use_ssws() -> bool {
    true
}

impl Default for OktaSourceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            tenant_url: None,
            token: None,
            use_ssws_header: true,
            credential_secret: None,
            api_url_override: None,
            interval_secs: None,
            services: vec![],
            topic: "okta".to_string(),
            filter: None,
            connections: vec![],
        }
    }
}

impl ConnectionOverlay for OktaSourceConfig {
    type Connection = OktaConnection;

    fn connections(&self) -> &[OktaConnection] {
        &self.connections
    }

    fn connections_mut(&mut self) -> &mut Vec<OktaConnection> {
        &mut self.connections
    }

    fn interval_secs(&self) -> Option<u64> {
        self.interval_secs
    }

    fn connection_id(connection: &OktaConnection) -> &str {
        &connection.id
    }

    fn connection_interval_secs(connection: &OktaConnection) -> Option<u64> {
        connection.interval_secs
    }

    fn overlay(&mut self, connection: &OktaConnection) {
        overlay_opt(&mut self.tenant_url, &connection.tenant_url);
        overlay_opt(&mut self.token, &connection.token);
        if let Some(v) = connection.use_ssws_header {
            self.use_ssws_header = v;
        }
        overlay_opt(&mut self.credential_secret, &connection.credential_secret);
        overlay_opt(&mut self.api_url_override, &connection.api_url_override);
    }
}

/// Okta service to fetch data from.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct OktaService {
    /// Service name (currently only "system_log").
    pub name: String,

    /// Service-specific configuration. Recognised keys for `system_log`:
    /// - `filter`: OData-style filter applied server-side
    ///   (e.g. `eventType eq "user.session.start"`).
    /// - `limit`: per-page size (Okta caps at 1000).
    #[serde(default)]
    pub config: HashMap<String, serde_json::Value>,
}

/// Cloudflare source configuration.
///
/// Pulls events from Cloudflare's REST API. One account per fetcher instance.
/// Auth: scoped API token (read-only). Account ID required for audit logs.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct CloudflareSourceConfig {
    /// Enable Cloudflare source.
    pub enabled: bool,

    /// Account ID (32-char hex) for account-level audit logs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,

    /// API token. Always redacted on serialisation.
    /// Required token permission for the v1 account audit-logs endpoint this
    /// source calls (`/accounts/{id}/audit_logs`): **Account Settings: Read**.
    /// (The separate "Account Audit Logs Read" permission applies to the
    /// newer v2 `/accounts/{id}/logs/audit` API, which this source does not
    /// use yet.)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<SensitiveString>,

    /// Secret source spec for the token (e.g. `vault:kv/data/cloudflare:token`).
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// API base override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Fetch interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,

    /// Services to fetch from.
    pub services: Vec<CloudflareService>,

    /// Output Kafka topic.
    pub topic: String,

    /// CEL filter expression applied to fetched records.
    #[serde(default)]
    pub filter: Option<String>,

    /// Multiple accounts of this type, each polled independently.
    /// Empty = a single implicit connection from the fields above.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub connections: Vec<CloudflareConnection>,
}

/// One Cloudflare connection: an account + its token. Type-wide fields
/// (`services`, `topic`, `filter`) are shared and stay on
/// [`CloudflareSourceConfig`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
pub struct CloudflareConnection {
    /// Stable, unique connection id (cursor key + metric/log label).
    pub id: String,

    /// Account ID (32-char hex) for account-level audit logs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,

    /// API token (always redacted on serialisation).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<SensitiveString>,

    /// Secret source spec for the token ("provider:path:key").
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// API base override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Per-connection fetch-interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,
}

impl Default for CloudflareSourceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            account_id: None,
            token: None,
            credential_secret: None,
            api_url_override: None,
            interval_secs: None,
            services: vec![],
            topic: "cloudflare".to_string(),
            filter: None,
            connections: vec![],
        }
    }
}

impl ConnectionOverlay for CloudflareSourceConfig {
    type Connection = CloudflareConnection;

    fn connections(&self) -> &[CloudflareConnection] {
        &self.connections
    }

    fn connections_mut(&mut self) -> &mut Vec<CloudflareConnection> {
        &mut self.connections
    }

    fn interval_secs(&self) -> Option<u64> {
        self.interval_secs
    }

    fn connection_id(connection: &CloudflareConnection) -> &str {
        &connection.id
    }

    fn connection_interval_secs(connection: &CloudflareConnection) -> Option<u64> {
        connection.interval_secs
    }

    fn overlay(&mut self, connection: &CloudflareConnection) {
        overlay_opt(&mut self.account_id, &connection.account_id);
        overlay_opt(&mut self.token, &connection.token);
        overlay_opt(&mut self.credential_secret, &connection.credential_secret);
        overlay_opt(&mut self.api_url_override, &connection.api_url_override);
    }
}

/// Cloudflare service to fetch data from.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct CloudflareService {
    /// Service name (currently only "audit_logs").
    pub name: String,

    /// Service-specific configuration. Recognised keys for `audit_logs`:
    /// - `actor_email`: filter by acting user (optional).
    /// - `action_type`: filter by action category (optional).
    /// - `per_page`: page size (default 100, max 1000).
    #[serde(default)]
    pub config: HashMap<String, serde_json::Value>,
}

/// 1Password Events Reporting source configuration.
///
/// Pulls events from the 1Password Events Reporting API
/// (`events.1password.com/api/v2/*`). Requires a 1Password Business or
/// Enterprise account with Events Reporting enabled.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct OnePasswordSourceConfig {
    /// Enable 1Password source.
    pub enabled: bool,

    /// Events Reporting API token (Bearer token, generated from the
    /// 1Password Business dashboard). Always redacted on serialisation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<SensitiveString>,

    /// Secret source spec for the token
    /// (e.g. `vault:kv/data/onepassword:events_token`).
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// API base override for testing.
    /// Production default: `https://events.1password.com`.
    /// EU-region tenants: `https://events.ent.1password.eu`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Fetch interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,

    /// Services to fetch from.
    pub services: Vec<OnePasswordService>,

    /// Output Kafka topic.
    pub topic: String,

    /// CEL filter expression applied to fetched records.
    #[serde(default)]
    pub filter: Option<String>,

    /// Multiple 1Password accounts of this type, each polled independently.
    /// Empty = a single implicit connection from the fields above.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub connections: Vec<OnePasswordConnection>,
}

/// One 1Password connection: an account + its Events Reporting token. Type-wide
/// fields (`services`, `topic`, `filter`) are shared and stay on
/// [`OnePasswordSourceConfig`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
pub struct OnePasswordConnection {
    /// Stable, unique connection id (cursor key + metric/log label).
    pub id: String,

    /// Events Reporting API token (always redacted on serialisation).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<SensitiveString>,

    /// Secret source spec for the token ("provider:path:key").
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// API base override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Per-connection fetch-interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,
}

impl Default for OnePasswordSourceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            token: None,
            credential_secret: None,
            api_url_override: None,
            interval_secs: None,
            services: vec![],
            topic: "onepassword".to_string(),
            filter: None,
            connections: vec![],
        }
    }
}

impl ConnectionOverlay for OnePasswordSourceConfig {
    type Connection = OnePasswordConnection;

    fn connections(&self) -> &[OnePasswordConnection] {
        &self.connections
    }

    fn connections_mut(&mut self) -> &mut Vec<OnePasswordConnection> {
        &mut self.connections
    }

    fn interval_secs(&self) -> Option<u64> {
        self.interval_secs
    }

    fn connection_id(connection: &OnePasswordConnection) -> &str {
        &connection.id
    }

    fn connection_interval_secs(connection: &OnePasswordConnection) -> Option<u64> {
        connection.interval_secs
    }

    fn overlay(&mut self, connection: &OnePasswordConnection) {
        overlay_opt(&mut self.token, &connection.token);
        overlay_opt(&mut self.credential_secret, &connection.credential_secret);
        overlay_opt(&mut self.api_url_override, &connection.api_url_override);
    }
}

/// 1Password service to fetch data from. Each maps to one Events Reporting
/// endpoint: `signinattempts`, `itemusages`, or `auditevents`.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct OnePasswordService {
    /// Service name: one of "signin_attempts", "item_usages", "audit_events".
    pub name: String,

    /// Service-specific configuration. Recognised keys:
    /// - `limit`: page size (default 100, max 1000).
    #[serde(default)]
    pub config: HashMap<String, serde_json::Value>,
}

/// CrowdStrike Falcon source configuration.
///
/// Pulls detections, incidents, and host data from CrowdStrike Falcon's
/// public API via OAuth2 client_credentials. Region-aware: each Falcon
/// instance lives on a different cloud (US-1, US-2, EU-1, US-GOV-1) and
/// the API host changes accordingly.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct CrowdstrikeSourceConfig {
    /// Enable CrowdStrike source.
    pub enabled: bool,

    /// API base URL for the region the tenant lives on.
    /// Examples:
    /// - US-1: `https://api.crowdstrike.com` (default)
    /// - US-2: `https://api.us-2.crowdstrike.com`
    /// - EU-1: `https://api.eu-1.crowdstrike.com`
    /// - US-GOV-1: `https://api.laggar.gcw.crowdstrike.com`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// OAuth2 client ID (Falcon API client, created in Falcon admin console).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,

    /// OAuth2 client secret. Always redacted on serialisation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<SensitiveString>,

    /// Secret source spec for the client_secret
    /// (e.g. `vault:kv/data/crowdstrike:client_secret`).
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// Fetch interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,

    /// Services to fetch from.
    pub services: Vec<CrowdstrikeService>,

    /// Output Kafka topic.
    pub topic: String,

    /// CEL filter expression applied to fetched records.
    #[serde(default)]
    pub filter: Option<String>,

    /// Multiple Falcon tenants of this type, each polled independently.
    /// Empty = a single implicit connection from the fields above.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub connections: Vec<CrowdstrikeConnection>,
}

/// One CrowdStrike connection: a Falcon tenant (region + OAuth2 client). Type-
/// wide fields (`services`, `topic`, `filter`) are shared and stay on
/// [`CrowdstrikeSourceConfig`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
pub struct CrowdstrikeConnection {
    /// Stable, unique connection id (cursor key + metric/log label).
    pub id: String,

    /// API base URL for the region the tenant lives on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// OAuth2 client ID (Falcon API client).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,

    /// OAuth2 client secret (always redacted on serialisation).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<SensitiveString>,

    /// Secret source spec for the client_secret ("provider:path:key").
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// Per-connection fetch-interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,
}

impl Default for CrowdstrikeSourceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            api_url_override: None,
            client_id: None,
            client_secret: None,
            credential_secret: None,
            interval_secs: None,
            services: vec![],
            topic: "crowdstrike".to_string(),
            filter: None,
            connections: vec![],
        }
    }
}

impl ConnectionOverlay for CrowdstrikeSourceConfig {
    type Connection = CrowdstrikeConnection;

    fn connections(&self) -> &[CrowdstrikeConnection] {
        &self.connections
    }

    fn connections_mut(&mut self) -> &mut Vec<CrowdstrikeConnection> {
        &mut self.connections
    }

    fn interval_secs(&self) -> Option<u64> {
        self.interval_secs
    }

    fn connection_id(connection: &CrowdstrikeConnection) -> &str {
        &connection.id
    }

    fn connection_interval_secs(connection: &CrowdstrikeConnection) -> Option<u64> {
        connection.interval_secs
    }

    fn overlay(&mut self, connection: &CrowdstrikeConnection) {
        overlay_opt(&mut self.api_url_override, &connection.api_url_override);
        overlay_opt(&mut self.client_id, &connection.client_id);
        overlay_opt(&mut self.client_secret, &connection.client_secret);
        overlay_opt(&mut self.credential_secret, &connection.credential_secret);
    }
}

/// CrowdStrike service to fetch data from.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct CrowdstrikeService {
    /// Service name (currently only "alerts" - returns enriched EPP alert
    /// entities from the Alerts API v2).
    pub name: String,

    /// Service-specific configuration. Recognised keys for `alerts`:
    /// - `limit`: query page size (default 100, max 1000).
    /// - `filter`: Falcon Query Language clause appended to the auto-built
    ///   `created_timestamp:>'<start>'+created_timestamp:<'<end>'`.
    #[serde(default)]
    pub config: HashMap<String, serde_json::Value>,
}

/// Slack audit-log source configuration.
///
/// Pulls audit-log events from `https://api.slack.com/audit/v1/logs`.
/// Enterprise Grid only - requires an Org Admin token with the
/// `auditlogs:read` scope.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct SlackSourceConfig {
    /// Enable Slack source.
    pub enabled: bool,

    /// Org-admin user token (`xoxp-...`) with `auditlogs:read`.
    /// Always redacted on serialisation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<SensitiveString>,

    /// Secret source spec for the token
    /// (e.g. `vault:kv/data/slack:audit_token`).
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// API base override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Fetch interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,

    /// Services to fetch from.
    pub services: Vec<SlackService>,

    /// Output Kafka topic.
    pub topic: String,

    /// CEL filter expression applied to fetched records.
    #[serde(default)]
    pub filter: Option<String>,

    /// Multiple Slack orgs of this type, each polled independently.
    /// Empty = a single implicit connection from the fields above.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub connections: Vec<SlackConnection>,
}

/// One Slack connection: an Enterprise Grid org + its admin token. Type-wide
/// fields (`services`, `topic`, `filter`) are shared and stay on
/// [`SlackSourceConfig`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
pub struct SlackConnection {
    /// Stable, unique connection id (cursor key + metric/log label).
    pub id: String,

    /// Org-admin user token (always redacted on serialisation).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<SensitiveString>,

    /// Secret source spec for the token ("provider:path:key").
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// API base override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Per-connection fetch-interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,
}

impl Default for SlackSourceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            token: None,
            credential_secret: None,
            api_url_override: None,
            interval_secs: None,
            services: vec![],
            topic: "slack".to_string(),
            filter: None,
            connections: vec![],
        }
    }
}

impl ConnectionOverlay for SlackSourceConfig {
    type Connection = SlackConnection;

    fn connections(&self) -> &[SlackConnection] {
        &self.connections
    }

    fn connections_mut(&mut self) -> &mut Vec<SlackConnection> {
        &mut self.connections
    }

    fn interval_secs(&self) -> Option<u64> {
        self.interval_secs
    }

    fn connection_id(connection: &SlackConnection) -> &str {
        &connection.id
    }

    fn connection_interval_secs(connection: &SlackConnection) -> Option<u64> {
        connection.interval_secs
    }

    fn overlay(&mut self, connection: &SlackConnection) {
        overlay_opt(&mut self.token, &connection.token);
        overlay_opt(&mut self.credential_secret, &connection.credential_secret);
        overlay_opt(&mut self.api_url_override, &connection.api_url_override);
    }
}

/// Slack service to fetch data from.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct SlackService {
    /// Service name (currently only "audit_logs").
    pub name: String,

    /// Service-specific configuration. Recognised keys for `audit_logs`:
    /// - `action`: filter by action name (e.g. `user_login`).
    /// - `entity`: filter by entity type (`user` / `workspace` / etc).
    /// - `limit`: per-page size (default 200, max 1000).
    #[serde(default)]
    pub config: HashMap<String, serde_json::Value>,
}

/// Bitwarden Events API source configuration.
///
/// Pulls events from a Bitwarden Teams/Enterprise organisation via
/// `/public/events`. Auth: OAuth2 client_credentials against
/// `/identity/connect/token` using organisation API credentials.
///
/// Supports both Bitwarden Cloud and self-hosted instances - set
/// `api_url_override` and `identity_url_override` for self-hosted.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct BitwardenSourceConfig {
    /// Enable Bitwarden source.
    pub enabled: bool,

    /// Organisation API client ID. Generated in Bitwarden admin:
    /// Settings > Organization info > "View API Key".
    /// Format is `organization.<uuid>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,

    /// Organisation API client secret. Always redacted on serialisation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<SensitiveString>,

    /// Secret source spec for the client_secret
    /// (e.g. `vault:kv/data/bitwarden:client_secret`).
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// API base override (default `https://api.bitwarden.com`).
    /// Self-hosted: `https://your-host/api`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Identity/token endpoint override
    /// (default `https://identity.bitwarden.com/connect/token`).
    /// Self-hosted: `https://your-host/identity/connect/token`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity_url_override: Option<String>,

    /// Fetch interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,

    /// Services to fetch from.
    pub services: Vec<BitwardenService>,

    /// Output Kafka topic.
    pub topic: String,

    /// CEL filter expression applied to fetched records.
    #[serde(default)]
    pub filter: Option<String>,

    /// Multiple Bitwarden organisations of this type, each polled independently.
    /// Empty = a single implicit connection from the fields above.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub connections: Vec<BitwardenConnection>,
}

/// One Bitwarden connection: an organisation + its API credentials. Type-wide
/// fields (`services`, `topic`, `filter`) are shared and stay on
/// [`BitwardenSourceConfig`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
pub struct BitwardenConnection {
    /// Stable, unique connection id (cursor key + metric/log label).
    pub id: String,

    /// Organisation API client ID (`organization.<uuid>`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,

    /// Organisation API client secret (always redacted on serialisation).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<SensitiveString>,

    /// Secret source spec for the client_secret ("provider:path:key").
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// API base override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Identity/token endpoint override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity_url_override: Option<String>,

    /// Per-connection fetch-interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,
}

impl Default for BitwardenSourceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            client_id: None,
            client_secret: None,
            credential_secret: None,
            api_url_override: None,
            identity_url_override: None,
            interval_secs: None,
            services: vec![],
            topic: "bitwarden".to_string(),
            filter: None,
            connections: vec![],
        }
    }
}

impl ConnectionOverlay for BitwardenSourceConfig {
    type Connection = BitwardenConnection;

    fn connections(&self) -> &[BitwardenConnection] {
        &self.connections
    }

    fn connections_mut(&mut self) -> &mut Vec<BitwardenConnection> {
        &mut self.connections
    }

    fn interval_secs(&self) -> Option<u64> {
        self.interval_secs
    }

    fn connection_id(connection: &BitwardenConnection) -> &str {
        &connection.id
    }

    fn connection_interval_secs(connection: &BitwardenConnection) -> Option<u64> {
        connection.interval_secs
    }

    fn overlay(&mut self, connection: &BitwardenConnection) {
        overlay_opt(&mut self.client_id, &connection.client_id);
        overlay_opt(&mut self.client_secret, &connection.client_secret);
        overlay_opt(&mut self.credential_secret, &connection.credential_secret);
        overlay_opt(&mut self.api_url_override, &connection.api_url_override);
        overlay_opt(
            &mut self.identity_url_override,
            &connection.identity_url_override,
        );
    }
}

/// Bitwarden service to fetch data from.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct BitwardenService {
    /// Service name (currently only "events").
    pub name: String,

    /// Service-specific configuration. No recognised keys yet.
    #[serde(default)]
    pub config: HashMap<String, serde_json::Value>,
}

/// Which version of Duo's request signing a tenant's endpoints verify.
///
/// Duo documents version 5 and some of its newer Admin API endpoints accept
/// nothing else, so it is the default. Version 2 is Duo's legacy scheme and is
/// here for a tenant whose endpoints still verify it; it keys its HMAC with
/// SHA-1, so a connection on it warns at startup.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum DuoSignatureVersion {
    /// HMAC-SHA512 over seven canonical lines.
    #[default]
    V5,
    /// HMAC-SHA1 over five of them.
    V2,
}

impl DuoSignatureVersion {
    /// The signing scheme this version selects.
    #[must_use]
    pub const fn preset(self) -> SignaturePreset {
        match self {
            DuoSignatureVersion::V5 => SignaturePreset::DuoV5,
            DuoSignatureVersion::V2 => SignaturePreset::DuoV2,
        }
    }
}

/// Duo Admin API source configuration.
///
/// Pulls authentication events from a Duo tenant's
/// `api-XXXXXXXX.duosecurity.com/admin/v2/logs/authentication` endpoint.
/// Auth uses Duo's own scheme: a keyed digest over a canonical request string,
/// transported in a Basic auth header. `signature_version` picks which version
/// of it the tenant verifies.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct DuoSourceConfig {
    /// Enable Duo source.
    pub enabled: bool,

    /// API hostname (without scheme). Format: `api-XXXXXXXX.duosecurity.com`.
    /// Available in the Duo Admin Panel under Applications > Admin API.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_host: Option<String>,

    /// Integration key (`ikey`). Identifies the Admin API integration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub integration_key: Option<String>,

    /// Secret key (`skey`). Keys the request signature.
    /// Always redacted on serialisation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_key: Option<SensitiveString>,

    /// Secret source spec for the secret_key
    /// (e.g. `vault:kv/data/duo:skey`).
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// Which version of Duo's request signing the tenant verifies; `v5`
    /// unless an older tenant needs `v2`, which signs SHA-1 and warns.
    pub signature_version: DuoSignatureVersion,

    /// API base override for testing (full URL incl. scheme). Production
    /// should use `api_host` only; this is for mock servers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Fetch interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,

    /// Services to fetch from.
    pub services: Vec<DuoService>,

    /// Output Kafka topic.
    pub topic: String,

    /// CEL filter expression applied to fetched records.
    #[serde(default)]
    pub filter: Option<String>,

    /// Multiple Duo tenants of this type, each polled independently.
    /// Empty = a single implicit connection from the fields above.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub connections: Vec<DuoConnection>,
}

/// One Duo connection: a tenant (api_host) + its integration/secret keys.
/// Type-wide fields (`services`, `topic`, `filter`) are shared and stay on
/// [`DuoSourceConfig`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
pub struct DuoConnection {
    /// Stable, unique connection id (cursor key + metric/log label).
    pub id: String,

    /// API hostname (without scheme).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_host: Option<String>,

    /// Integration key (`ikey`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub integration_key: Option<String>,

    /// Secret key (`skey`) (always redacted on serialisation).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_key: Option<SensitiveString>,

    /// Secret source spec for the secret_key ("provider:path:key").
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// API base override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Which version of Duo's request signing this tenant verifies, in place
    /// of the type-wide one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature_version: Option<DuoSignatureVersion>,

    /// Per-connection fetch-interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,
}

impl Default for DuoSourceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            api_host: None,
            integration_key: None,
            secret_key: None,
            credential_secret: None,
            signature_version: DuoSignatureVersion::default(),
            api_url_override: None,
            interval_secs: None,
            services: vec![],
            topic: "duo".to_string(),
            filter: None,
            connections: vec![],
        }
    }
}

impl ConnectionOverlay for DuoSourceConfig {
    type Connection = DuoConnection;

    fn connections(&self) -> &[DuoConnection] {
        &self.connections
    }

    fn connections_mut(&mut self) -> &mut Vec<DuoConnection> {
        &mut self.connections
    }

    fn interval_secs(&self) -> Option<u64> {
        self.interval_secs
    }

    fn connection_id(connection: &DuoConnection) -> &str {
        &connection.id
    }

    fn connection_interval_secs(connection: &DuoConnection) -> Option<u64> {
        connection.interval_secs
    }

    fn overlay(&mut self, connection: &DuoConnection) {
        overlay_opt(&mut self.api_host, &connection.api_host);
        overlay_opt(&mut self.integration_key, &connection.integration_key);
        overlay_opt(&mut self.secret_key, &connection.secret_key);
        overlay_opt(&mut self.credential_secret, &connection.credential_secret);
        overlay_opt(&mut self.api_url_override, &connection.api_url_override);
        if let Some(version) = connection.signature_version {
            self.signature_version = version;
        }
    }
}

/// Duo service to fetch data from.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct DuoService {
    /// Service name (currently only "authentication_logs").
    pub name: String,

    /// Service-specific configuration. Recognised keys for
    /// `authentication_logs`:
    /// - `limit`: per-page size (default 100, max 1000).
    #[serde(default)]
    pub config: HashMap<String, serde_json::Value>,
}

// -----------------------------------------------------------------------------
// Public-registry supply-chain audit sources (no auth required)
// -----------------------------------------------------------------------------

/// PyPI source configuration.
///
/// Fetches metadata for a configured list of PyPI packages on each tick.
/// Use case: supply-chain monitoring of HyperI-published Python packages -
/// downstream tooling computes deltas against a known-good baseline and
/// alerts on unexpected version, file, or maintainer changes.
///
/// No authentication required - all responses come from
/// `https://pypi.org/pypi/<package>/json`.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct PypiSourceConfig {
    /// Enable PyPI source.
    pub enabled: bool,

    /// Package names to monitor. Each becomes one record per fetch tick.
    pub packages: Vec<String>,

    /// API base override for testing (default `https://pypi.org`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Fetch interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,

    /// Output Kafka topic.
    pub topic: String,

    /// CEL filter expression applied to fetched records.
    #[serde(default)]
    pub filter: Option<String>,
}

impl Default for PypiSourceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            packages: vec![],
            api_url_override: None,
            interval_secs: None,
            topic: "pypi".to_string(),
            filter: None,
        }
    }
}

/// crates.io source configuration.
///
/// Fetches metadata for a configured list of crates on each tick.
/// No authentication required - all responses come from
/// `https://crates.io/api/v1/crates/<name>`.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct CratesIoSourceConfig {
    /// Enable crates.io source.
    pub enabled: bool,

    /// Crate names to monitor.
    pub crates: Vec<String>,

    /// API base override for testing (default `https://crates.io`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Fetch interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,

    /// Output Kafka topic.
    pub topic: String,

    /// CEL filter expression applied to fetched records.
    #[serde(default)]
    pub filter: Option<String>,
}

impl Default for CratesIoSourceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            crates: vec![],
            api_url_override: None,
            interval_secs: None,
            topic: "crates_io".to_string(),
            filter: None,
        }
    }
}

/// Google Workspace Reports API source configuration.
///
/// Live use requires a GCP service account with domain-wide delegation and
/// the Admin-console scope grants for the Reports API.
///
/// Pulls per-application audit/activity reports from
/// `admin.googleapis.com/admin/reports/v1/activity/users/all/applications/<app>`.
/// Auth: OAuth2 service account using JWT-with-subject (RS256) - the SA
/// impersonates a designated Workspace admin email so the Reports API
/// returns data scoped to the tenant.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct GoogleWorkspaceSourceConfig {
    /// Enable Google Workspace source.
    pub enabled: bool,

    /// The service-account key JSON, or the path of its file, read as on the
    /// GCP source. The SA must have domain-wide delegation enabled and the
    /// required Reports API scopes granted in the Workspace Admin console.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_account_key: Option<SensitiveString>,

    /// Secret source spec for the SA key
    /// (e.g. `vault:kv/data/google_workspace:sa_key`).
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// Admin email the SA impersonates (the `sub` claim of the signed JWT).
    /// Must be a Workspace admin in the target tenant; without this the
    /// Reports API returns 403.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admin_email: Option<String>,

    /// Customer ID. Defaults to `my_customer` (the tenant the SA's
    /// impersonated admin belongs to). Explicit C-prefixed IDs are only
    /// needed for multi-tenant reseller scenarios.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub customer_id: Option<String>,

    /// API base override for testing
    /// (default `https://admin.googleapis.com`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Token endpoint override for testing
    /// (default `https://oauth2.googleapis.com/token`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_url_override: Option<String>,

    /// Fetch interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,

    /// Services to fetch from.
    pub services: Vec<GoogleWorkspaceService>,

    /// Output Kafka topic.
    pub topic: String,

    /// CEL filter expression applied to fetched records.
    #[serde(default)]
    pub filter: Option<String>,

    /// Multiple Workspace tenants of this type, each polled independently.
    /// Empty = a single implicit connection from the fields above.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub connections: Vec<GoogleWorkspaceConnection>,
}

/// One Google Workspace connection: a tenant (impersonated admin) + its SA key.
/// Type-wide fields (`services`, `topic`, `filter`) are shared and stay on
/// [`GoogleWorkspaceSourceConfig`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
pub struct GoogleWorkspaceConnection {
    /// Stable, unique connection id (cursor key + metric/log label).
    pub id: String,

    /// The service-account key JSON, or the path of its file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_account_key: Option<SensitiveString>,

    /// Secret source spec for the SA key ("provider:path:key").
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// Admin email the SA impersonates (the `sub` claim of the signed JWT).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admin_email: Option<String>,

    /// Customer ID (defaults to `my_customer` when unset).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub customer_id: Option<String>,

    /// API base override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Token endpoint override for testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_url_override: Option<String>,

    /// Per-connection fetch-interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,
}

impl Default for GoogleWorkspaceSourceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            service_account_key: None,
            credential_secret: None,
            admin_email: None,
            customer_id: None,
            api_url_override: None,
            token_url_override: None,
            interval_secs: None,
            services: vec![],
            topic: "google_workspace".to_string(),
            filter: None,
            connections: vec![],
        }
    }
}

impl ConnectionOverlay for GoogleWorkspaceSourceConfig {
    type Connection = GoogleWorkspaceConnection;

    fn connections(&self) -> &[GoogleWorkspaceConnection] {
        &self.connections
    }

    fn connections_mut(&mut self) -> &mut Vec<GoogleWorkspaceConnection> {
        &mut self.connections
    }

    fn interval_secs(&self) -> Option<u64> {
        self.interval_secs
    }

    fn connection_id(connection: &GoogleWorkspaceConnection) -> &str {
        &connection.id
    }

    fn connection_interval_secs(connection: &GoogleWorkspaceConnection) -> Option<u64> {
        connection.interval_secs
    }

    fn overlay(&mut self, connection: &GoogleWorkspaceConnection) {
        overlay_opt(
            &mut self.service_account_key,
            &connection.service_account_key,
        );
        overlay_opt(&mut self.credential_secret, &connection.credential_secret);
        overlay_opt(&mut self.admin_email, &connection.admin_email);
        overlay_opt(&mut self.customer_id, &connection.customer_id);
        overlay_opt(&mut self.api_url_override, &connection.api_url_override);
        overlay_opt(&mut self.token_url_override, &connection.token_url_override);
    }
}

/// Google Workspace service. Each maps to one `applicationName` under the
/// Reports API: `login`, `admin`, `drive`, `mobile`, `groups`, `calendar`,
/// `chat`, `meet`, `token`, etc.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct GoogleWorkspaceService {
    /// Service name; passed directly as the `applicationName` URL segment.
    pub name: String,

    /// Service-specific configuration. Recognised keys:
    /// - `event_name`: filter to a single event name (optional).
    #[serde(default)]
    pub config: HashMap<String, serde_json::Value>,
}

/// Salesforce audit source configuration.
///
/// Live use requires a Salesforce connected app and an integration user.
///
/// Pulls security/audit data from a Salesforce org via the REST API:
/// - `setup_audit_trail` - admin config changes (SOQL, every org)
/// - `login_history` - login events (SOQL, every org)
/// - `event_log_file` - runtime events as downloadable CSV log files
///   (7 event types free with 1-day retention; 70+ with the Event
///   Monitoring / Shield add-on)
///
/// Auth is OAuth2 against `<login_url>/services/oauth2/token`, via one of
/// two server-to-server flows selected by which fields are set:
/// - **JWT bearer** (Salesforce-recommended): set `client_id` (connected
///   app consumer key), `username` (integration user), and one of
///   `private_key` / `private_key_secret` (RSA private key PEM). An RS256
///   JWT is signed and exchanged for a token.
/// - **client credentials**: set `client_id` + one of `client_secret` /
///   `credential_secret`. Requires the connected app to have the client-
///   credentials flow enabled with a run-as user.
///
/// The token response carries an `instance_url` which is used for all
/// subsequent API calls (not `login_url`). `instance_url_override` pins it
/// for testing or custom-domain deployments.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct SalesforceSourceConfig {
    /// Enable Salesforce source.
    pub enabled: bool,

    /// OAuth2 login base URL. Default `https://login.salesforce.com`.
    /// Sandboxes use `https://test.salesforce.com`; My Domain orgs may use
    /// `https://<mydomain>.my.salesforce.com`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub login_url: Option<String>,

    /// REST API version path segment. Default `v60.0`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_version: Option<String>,

    /// Connected app consumer key. Used as the JWT `iss` claim (JWT bearer)
    /// or the `client_id` form field (client credentials).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,

    /// Integration username (JWT `sub` claim). JWT-bearer flow only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,

    /// RSA private key PEM for the JWT-bearer flow (full
    /// `-----BEGIN PRIVATE KEY-----` ... block). JWT-bearer flow only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_key: Option<SensitiveString>,

    /// Secret source spec resolving to the RSA private key PEM
    /// (e.g. `vault:kv/data/salesforce:private_key`). Takes precedence over
    /// `private_key` when set. JWT-bearer flow only.
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub private_key_secret: Option<SensitiveString>,

    /// Connected app consumer secret. client-credentials flow only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<SensitiveString>,

    /// Secret source spec resolving to the consumer secret
    /// (e.g. `vault:kv/data/salesforce:client_secret`). Takes precedence
    /// over `client_secret` when set. client-credentials flow only.
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// Pin the API instance URL instead of using the token response's
    /// `instance_url`. For testing or custom-domain deployments.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_url_override: Option<String>,

    /// Fetch interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,

    /// Services to fetch from.
    pub services: Vec<SalesforceService>,

    /// Output Kafka topic.
    pub topic: String,

    /// CEL filter expression applied to fetched records.
    #[serde(default)]
    pub filter: Option<String>,

    /// Multiple Salesforce orgs of this type, each polled independently.
    /// Empty = a single implicit connection from the fields above.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub connections: Vec<SalesforceConnection>,
}

/// One Salesforce connection: an org + its OAuth2 credentials (JWT-bearer or
/// client-credentials). Type-wide fields (`services`, `topic`, `filter`) are
/// shared and stay on [`SalesforceSourceConfig`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
pub struct SalesforceConnection {
    /// Stable, unique connection id (cursor key + metric/log label).
    pub id: String,

    /// OAuth2 login base URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub login_url: Option<String>,

    /// REST API version path segment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_version: Option<String>,

    /// Connected app consumer key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,

    /// Integration username (JWT `sub` claim). JWT-bearer flow only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,

    /// RSA private key PEM for the JWT-bearer flow.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_key: Option<SensitiveString>,

    /// Secret source spec resolving to the RSA private key PEM.
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub private_key_secret: Option<SensitiveString>,

    /// Connected app consumer secret (client-credentials flow only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<SensitiveString>,

    /// Secret source spec resolving to the consumer secret ("provider:path:key").
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// Pin the API instance URL for this connection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_url_override: Option<String>,

    /// Per-connection fetch-interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,
}

impl Default for SalesforceSourceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            login_url: None,
            api_version: None,
            client_id: None,
            username: None,
            private_key: None,
            private_key_secret: None,
            client_secret: None,
            credential_secret: None,
            instance_url_override: None,
            interval_secs: None,
            services: vec![],
            topic: "salesforce".to_string(),
            filter: None,
            connections: vec![],
        }
    }
}

impl ConnectionOverlay for SalesforceSourceConfig {
    type Connection = SalesforceConnection;

    fn connections(&self) -> &[SalesforceConnection] {
        &self.connections
    }

    fn connections_mut(&mut self) -> &mut Vec<SalesforceConnection> {
        &mut self.connections
    }

    fn interval_secs(&self) -> Option<u64> {
        self.interval_secs
    }

    fn connection_id(connection: &SalesforceConnection) -> &str {
        &connection.id
    }

    fn connection_interval_secs(connection: &SalesforceConnection) -> Option<u64> {
        connection.interval_secs
    }

    fn overlay(&mut self, connection: &SalesforceConnection) {
        overlay_opt(&mut self.login_url, &connection.login_url);
        overlay_opt(&mut self.api_version, &connection.api_version);
        overlay_opt(&mut self.client_id, &connection.client_id);
        overlay_opt(&mut self.username, &connection.username);
        overlay_opt(&mut self.private_key, &connection.private_key);
        overlay_opt(&mut self.private_key_secret, &connection.private_key_secret);
        overlay_opt(&mut self.client_secret, &connection.client_secret);
        overlay_opt(&mut self.credential_secret, &connection.credential_secret);
        overlay_opt(
            &mut self.instance_url_override,
            &connection.instance_url_override,
        );
    }
}

/// Salesforce service. `name` selects the audit surface:
/// `setup_audit_trail`, `login_history`, or `event_log_file`.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct SalesforceService {
    /// Service name (audit surface to pull).
    pub name: String,

    /// Service-specific configuration. Recognised keys (event_log_file):
    /// - `event_types`: array of EventType values to include (default all)
    /// - `interval`: `"Hourly"` or `"Daily"` (default `"Daily"`)
    #[serde(default)]
    pub config: HashMap<String, serde_json::Value>,
}

/// GCP Pub/Sub pull source configuration.
///
/// Live use requires, in the tenant's GCP project:
///
/// 1. A Cloud Logging Log Sink that routes the desired log entries
///    (audit, VPC flow, DNS query, custom workloads) into a Pub/Sub topic.
/// 2. A Pub/Sub subscription on that topic for the fetcher SA to pull
///    from.
/// 3. `roles/pubsub.subscriber` on the subscription, granted to the
///    fetcher's GCP SA.
///
/// Subscriptions are read via the REST `:pull` endpoint (synchronous
/// pull); the fetcher acknowledges drained messages with `:acknowledge`
/// after they have been emitted to Kafka. The gRPC StreamingPull variant
/// is intentionally not used - fetcher volumes do not justify the extra
/// dependency surface (tonic + protobuf). If a tenant's subscription
/// ever sustains volumes that REST pull cannot keep up with, revisit
/// with a v2 source.
///
/// Each subscription is one entry under `subscriptions`. The fetcher
/// emits one record per Pub/Sub message; `message.data` is base64
/// decoded and parsed as JSON if possible (typical for Log Sink
/// payloads), otherwise emitted as a string.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct GcpPubsubSourceConfig {
    /// Enable Pub/Sub pull source.
    pub enabled: bool,

    /// The GCP service-account key JSON, or the path of its file, read as on
    /// the GCP source. The SA must have `roles/pubsub.subscriber` on every
    /// configured subscription.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_account_key: Option<SensitiveString>,

    /// Secret source spec for the SA key
    /// (e.g. `vault:kv/data/gcp-pubsub:sa_key`).
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// API base override for testing
    /// (default `https://pubsub.googleapis.com`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// OAuth2 token endpoint override for testing
    /// (default `https://oauth2.googleapis.com/token`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_url_override: Option<String>,

    /// Fetch interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,

    /// Subscriptions to pull from. Each becomes one `FetchResult`
    /// tagged `gcp_pubsub.<subscription-id>`.
    pub subscriptions: Vec<GcpPubsubSubscription>,

    /// Output Kafka topic.
    pub topic: String,

    /// CEL filter expression applied to fetched records.
    #[serde(default)]
    pub filter: Option<String>,
}

impl Default for GcpPubsubSourceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            service_account_key: None,
            credential_secret: None,
            api_url_override: None,
            token_url_override: None,
            interval_secs: None,
            subscriptions: vec![],
            topic: "gcp_pubsub".to_string(),
            filter: None,
        }
    }
}

/// A single Pub/Sub subscription configuration.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct GcpPubsubSubscription {
    /// GCP project ID owning the subscription.
    pub project_id: String,

    /// Subscription ID (the short name, not the fully-qualified path).
    pub subscription_id: String,

    /// Maximum messages to pull per tick. Default 1000 (the REST API cap).
    #[serde(default = "default_pubsub_max_messages")]
    pub max_messages: u32,

    /// Whether to return immediately when the subscription is empty,
    /// or block for `returnImmediately=false` server-side wait.
    /// Default true (single-shot, fits the polling fetcher model).
    #[serde(default = "default_pubsub_return_immediately")]
    pub return_immediately: bool,
}

fn default_pubsub_max_messages() -> u32 {
    1000
}

fn default_pubsub_return_immediately() -> bool {
    true
}

/// Object-store source family configuration.
///
/// Polls one or more bucket prefixes on an S3 or S3-compatible store,
/// emitting one record per line of every new object since the cursor.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct ObjectStoreSourceConfig {
    /// Enable object-store source.
    pub enabled: bool,

    /// One or more cloud-store backends to poll.
    pub backends: Vec<ObjectStoreBackendConfig>,

    /// Fetch interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,

    /// Default output topic. Each prefix may override it with its own
    /// `topic:` field.
    pub topic: String,

    /// CEL filter expression applied to fetched records.
    #[serde(default)]
    pub filter: Option<String>,
}

impl Default for ObjectStoreSourceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            backends: vec![],
            interval_secs: None,
            topic: "object_store".to_string(),
            filter: None,
        }
    }
}

/// One backend: provider + auth + buckets/containers to tail.
///
/// Provider is selected by the `provider` discriminator (serde-tagged
/// enum). S3 is the only provider.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "provider", rename_all = "snake_case")]
pub enum ObjectStoreBackendConfig {
    /// Amazon S3 (or S3-compatible: MinIO, R2, B2 via endpoint_override).
    S3(S3BackendConfig),
}

/// S3 backend configuration.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct S3BackendConfig {
    /// AWS region for SigV4 signing + endpoint construction.
    pub region: String,

    /// Optional S3 endpoint override for S3-compatible stores
    /// (MinIO, R2, B2) or for VPC endpoints. When unset, uses
    /// `https://<bucket>.s3.<region>.amazonaws.com`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint_override: Option<String>,

    /// AWS access key ID. May be a `vault:` or `env:` spec.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_key_id: Option<String>,

    /// AWS secret access key. May be a `vault:` or `env:` spec.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_access_key: Option<SensitiveString>,

    /// Vault secret spec containing both access_key_id +
    /// secret_access_key as a JSON object.
    #[serde(
        default,
        deserialize_with = "empty_is_unset",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret: Option<SensitiveString>,

    /// Seconds an object must age before it is read, used only where the
    /// store refuses `ListMultipartUploads`. Default 300 (the profile's).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settle_secs: Option<u64>,

    /// Buckets + prefixes to tail.
    pub buckets: Vec<ObjectStoreBucket>,
}

/// One bucket to tail, plus its prefixes.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ObjectStoreBucket {
    /// Bucket name.
    pub bucket: String,

    /// Prefixes within the bucket to poll. At least one is required.
    pub prefixes: Vec<ObjectStorePrefix>,
}

/// One prefix to tail, plus its format and routing.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ObjectStorePrefix {
    /// Object key prefix (may be empty to scan the whole bucket).
    #[serde(default)]
    pub prefix: String,

    /// Object format. Drives parser dispatch and gzip handling.
    pub format: ObjectStoreFormat,

    /// Source tag attached to emitted records (e.g. `aws_cloudtrail`,
    /// `aws_vpc_flow`, `gcp_audit_sink`). Becomes the `source` field on
    /// the `FetchResult` as `object_store.<source_tag>`.
    pub source_tag: String,

    /// Per-prefix Kafka topic override. Falls back to the source-level
    /// `topic` when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
}

/// Object body format. Drives gzip handling + parser dispatch.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ObjectStoreFormat {
    /// Gzipped JSON-lines (one JSON value per newline).
    JsonGz,
    /// Plain JSON-lines (one JSON value per newline).
    Jsonl,
    /// Single JSON document (array -> one record per element,
    /// object -> one record).
    Json,
    /// XML document (records split on the repeated element, one record per
    /// element). A SOAP envelope is unwrapped and a SOAP Fault fails the
    /// unit.
    Xml,
    /// Gzipped plain text. Emits each non-empty line as `{"line": "..."}` -
    /// there is no ALB / CloudFront / S3 access-log parsing.
    TextGz,
    /// Plain text. Same as `text_gz` minus the gunzip step.
    Text,
}

/// Go module-proxy source configuration.
///
/// Fetches version list + per-version `.info` metadata for a configured list
/// of Go modules. The default proxy is Google's at
/// `https://proxy.golang.org` - free for everyone, GOPROXY-compatible.
///
/// No authentication required.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct GoModulesSourceConfig {
    /// Enable Go modules source.
    pub enabled: bool,

    /// Module paths to monitor (e.g. `github.com/hyperi-io/dfe-loader`).
    pub modules: Vec<String>,

    /// Module proxy base override (default `https://proxy.golang.org`).
    /// Use an internal mirror if desired.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url_override: Option<String>,

    /// Fetch interval override in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,

    /// Output Kafka topic.
    pub topic: String,

    /// CEL filter expression applied to fetched records.
    #[serde(default)]
    pub filter: Option<String>,
}

impl Default for GoModulesSourceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            modules: vec![],
            api_url_override: None,
            interval_secs: None,
            topic: "go_modules".to_string(),
            filter: None,
        }
    }
}

// =============================================================================
// Extractors configuration (containers, vector)
// =============================================================================

/// External extractors configuration.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct ExtractorsConfig {
    /// Container-based extractors.
    pub containers: Vec<ContainerExtractorConfig>,

    /// Vector.dev extractor integration.
    pub vector: VectorExtractorConfig,
}

impl Default for ExtractorsConfig {
    fn default() -> Self {
        Self {
            containers: vec![],
            vector: VectorExtractorConfig::default(),
        }
    }
}

/// How a container extractor runs.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "kebab-case")]
pub enum ContainerMode {
    /// One run per tick.
    #[default]
    Scheduled,
    /// Long-running, restarted when it stops.
    Continuous,
}

/// How a container extractor's records reach the fetcher.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "kebab-case")]
pub enum Communication {
    /// JSON lines on stdout.
    #[default]
    Stdout,
    /// POST to `/ingest`.
    Http,
}

/// When a container extractor's image is pulled.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "kebab-case")]
pub enum PullPolicy {
    /// Before every launch.
    Always,
    /// Only when the runtime has no copy.
    #[default]
    IfNotPresent,
    /// The image must already be there.
    Never,
}

/// How a Vector instance runs.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "kebab-case")]
pub enum VectorMode {
    /// The fetcher runs it as a container.
    #[default]
    Container,
    /// It runs beside the fetcher and pushes to it.
    Sidecar,
}

/// Container-based extractor configuration.
///
/// Each container runs an isolated extraction tool (any language/runtime).
/// One container per source + config -- no horizontal scaling needed.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ContainerExtractorConfig {
    /// Unique name for this extractor instance.
    pub name: String,

    /// Container image (e.g., "ghcr.io/org/tool:latest").
    pub image: String,

    /// Container runtime (docker, podman). Default: "docker".
    pub runtime: Option<String>,

    /// Run mode.
    #[serde(default)]
    pub mode: ContainerMode,

    /// How the container's records reach the fetcher.
    #[serde(default)]
    pub communication: Communication,

    /// Output Kafka topic for this extractor's data.
    pub topic: String,

    /// Fetch interval for scheduled mode (seconds).
    pub interval_secs: Option<u64>,

    /// Environment variables passed to the container. A value may be an
    /// `env:`, `vault:` or `file:` spec, resolved at each launch; values reach
    /// the runtime through its environment, never its argument list.
    #[serde(default)]
    // Ordered, so an unchanged extractor compares equal across reloads.
    pub env: BTreeMap<String, String>,

    /// Volume mounts (host:container format).
    #[serde(default)]
    pub volumes: Vec<String>,

    /// Docker network to attach to.
    pub network: Option<String>,

    /// Container memory limit (e.g., "512m", "1g").
    pub memory_limit: Option<String>,

    /// Container CPU limit (e.g., 0.5, 1.0, 2.0).
    pub cpu_limit: Option<f64>,

    /// Override container command.
    pub command: Option<Vec<String>>,

    /// Timeout in seconds for a scheduled (one-shot) container's whole run,
    /// stdout included (0 = no timeout). At the timeout the container is
    /// killed and the run fails.
    #[serde(default)]
    pub timeout_secs: Option<u64>,

    /// Image pull policy.
    #[serde(default)]
    pub pull_policy: PullPolicy,

    /// Maximum restart attempts for continuous mode (0 = unlimited).
    #[serde(default)]
    pub max_restart_attempts: u32,

    /// Maximum backoff delay between restarts in seconds.
    #[serde(default = "default_restart_backoff_max")]
    pub max_restart_backoff_secs: u64,

    /// Seconds of stable running before resetting backoff counter.
    #[serde(default = "default_stable_after")]
    pub stable_after_secs: u64,
}

pub(crate) fn default_restart_backoff_max() -> u64 {
    60
}

pub(crate) fn default_stable_after() -> u64 {
    300
}

/// Container extractor env names that also reach the docker/podman CLI's own
/// process, not just the container's.
///
/// The launcher passes each `env` entry to the CLI as `--env NAME`, with the
/// resolved value set in the CLI *process's* environment (`Command::env`) so
/// it never appears on the command line. A name the CLI or its runtime reads
/// -- `PATH` to find the binary, `HOME` for its config dir, `XDG_RUNTIME_DIR`
/// for the podman socket -- retargets the docker/podman invocation itself
/// rather than only the container, and `CONTAINER_HOST`/`DOCKER_*` name the
/// daemon it talks to.
const RESERVED_CONTAINER_ENV_NAMES: [&str; 3] = ["PATH", "HOME", "XDG_RUNTIME_DIR"];

/// Why `name` cannot be used as a container extractor's env key, or `None`
/// when it is safe to pass to the docker/podman CLI's own environment.
fn reserved_container_env_issue(name: &str) -> Option<String> {
    if RESERVED_CONTAINER_ENV_NAMES.contains(&name) {
        return Some(format!(
            "also sets the docker/podman CLI's own {name}, not just the container's -- rename \
             this variable"
        ));
    }
    if name == "CONTAINER_HOST" || name.starts_with("DOCKER_") {
        return Some(
            "also configures which docker/podman daemon the CLI talks to, not just the \
             container's environment -- rename this variable"
                .to_string(),
        );
    }
    None
}

/// Vector.dev extractor configuration.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct VectorExtractorConfig {
    /// Enable Vector extractor integration.
    pub enabled: bool,

    /// The shared gRPC listener for Vector sink data, the one the chart
    /// publishes. Its pushes land on the topic of the one instance with no
    /// `grpc_bind_address` of its own, or on `vector` when there is none.
    pub grpc_bind_address: String,

    /// TLS for every listener of this section, as every scalo listener reads
    /// it. `client_auth: required` is the one way a listener checks who is
    /// pushing. Unset, the listeners serve plaintext, which production refuses
    /// off loopback without `allow_insecure_transport`. This build reads
    /// `vault:`, `env:` and `file:` specs here and refuses `aws:` ones.
    pub listen_tls: Option<scalo::tls::ServerTlsConfig>,

    /// Let the listeners serve plaintext off loopback in production. Default
    /// `false`. Set `true` only where something else protects the traffic,
    /// such as a mesh that encrypts it.
    pub allow_insecure_transport: bool,

    /// The image a container-mode instance runs when it names none, pinned by
    /// digest (`timberio/vector:<tag>@sha256:<digest>`). Unset, a container
    /// instance without its own `image` is refused at load. A deployment sets
    /// it from the stack's pinned Vector, `DFE_FETCHER_EXTRACTORS__VECTOR__IMAGE`.
    pub image: Option<String>,

    /// Vector instances. A Vector push names no instance, so the listener a
    /// push arrives on is what says which instance sent it: at most one
    /// instance shares `grpc_bind_address`, and each other one gives its own.
    pub instances: Vec<VectorInstance>,

    /// When the receiver answers a push. Enabled (the default), a push is
    /// answered only once its events are delivered to the outputs or confirmed
    /// in the DLQ, and a failure answers `UNAVAILABLE` so Vector re-sends.
    /// Disabled, a push is answered once queued, and a crash or a failed
    /// delivery loses what was answered.
    pub acknowledgements: AcknowledgementsConfig,
}

impl Default for VectorExtractorConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            grpc_bind_address: "0.0.0.0:6000".to_string(),
            listen_tls: None,
            allow_insecure_transport: false,
            image: None,
            instances: vec![],
            acknowledgements: AcknowledgementsConfig::default(),
        }
    }
}

/// A managed Vector instance configuration.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct VectorInstance {
    /// Instance name.
    pub name: String,

    /// Run mode.
    #[serde(default)]
    pub mode: VectorMode,

    /// Container image for container mode, pinned by digest. Unset, the
    /// instance runs `extractors.vector.image`.
    #[serde(default)]
    pub image: Option<String>,

    /// Inline Vector configuration, TOML or YAML, for container mode. It is
    /// written to a file in a private temporary directory (`.yaml` when it
    /// parses as a YAML mapping, else `.toml`), mounted read-only, passed to
    /// Vector with `--config`, and removed when the fetcher stops.
    pub vector_config: Option<String>,

    /// Path, on the container runtime's host, to a Vector configuration file
    /// for container mode. It is mounted read-only under its own file name,
    /// whose extension tells Vector its format, and passed with `--config`.
    pub vector_config_path: Option<String>,

    /// Output topic (before the suffix) for the events this instance pushes.
    pub topic: String,

    /// The instance's own gRPC listener. Its pushes land on this instance's
    /// `topic`, and its Vector `vector` sink must point here. Unset, the
    /// instance shares `extractors.vector.grpc_bind_address`, which only one
    /// instance may do. The chart publishes only the shared listener, so an
    /// own listener serves a sidecar in the pod or a container on the host.
    #[serde(default)]
    pub grpc_bind_address: Option<String>,
}

/// The topic, before the suffix, that the shared Vector listener's pushes land
/// on when no instance shares it.
pub const DEFAULT_VECTOR_TOPIC: &str = "vector";

/// One gRPC listener the Vector extractor opens.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorListener {
    /// The address it binds.
    pub bind_address: String,
    /// The topic, before the suffix, that pushes arriving on it land on.
    pub topic: String,
}

impl VectorExtractorConfig {
    /// The image a container-mode instance runs: its own, else the shared
    /// `extractors.vector.image`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] when neither names one.
    pub fn image_for<'a>(&'a self, instance: &'a VectorInstance) -> Result<&'a str> {
        instance
            .image
            .as_deref()
            .or(self.image.as_deref())
            .filter(|image| !image.trim().is_empty())
            .ok_or_else(|| {
                Error::Config(format!(
                    "extractors.vector.instances: container instance '{}' has no image. Set its \
                     `image`, or `extractors.vector.image` \
                     (DFE_FETCHER_EXTRACTORS__VECTOR__IMAGE) for every container instance",
                    instance.name
                ))
            })
    }

    /// The listeners the extractor opens: the shared one first, then one per
    /// instance that names its own address.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] when more than one instance shares the
    /// shared listener: their pushes carry nothing that tells them apart.
    pub fn listeners(&self) -> Result<Vec<VectorListener>> {
        let shared: Vec<&VectorInstance> = self
            .instances
            .iter()
            .filter(|i| i.grpc_bind_address.is_none())
            .collect();
        if shared.len() > 1 {
            let names: Vec<&str> = shared.iter().map(|i| i.name.as_str()).collect();
            return Err(Error::Config(format!(
                "extractors.vector.instances {} all share grpc_bind_address {}: a Vector push \
                 names no instance, so their events cannot be told apart and land on one topic. \
                 Give every instance but one its own grpc_bind_address",
                names.join(", "),
                self.grpc_bind_address
            )));
        }
        let mut listeners = vec![VectorListener {
            bind_address: self.grpc_bind_address.clone(),
            topic: shared
                .first()
                .map_or_else(|| DEFAULT_VECTOR_TOPIC.to_owned(), |i| i.topic.clone()),
        }];
        listeners.extend(self.instances.iter().filter_map(|i| {
            i.grpc_bind_address.as_ref().map(|address| VectorListener {
                bind_address: address.clone(),
                topic: i.topic.clone(),
            })
        }));
        Ok(listeners)
    }
}

// =============================================================================
// Ingest server configuration (for container extractors)
// =============================================================================

/// HTTP ingest server for container extractors to post data.
///
/// Off unless a deployment enables it. `/ingest/{source}/{topic}` takes the
/// destination topic from the URL, so an exposed listener with no token lets
/// anything that can reach the port write to any topic.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct IngestConfig {
    /// Enable ingest HTTP endpoint. Off by default.
    pub enabled: bool,

    /// Bind address.
    pub bind_address: String,

    /// Maximum request body size in bytes.
    pub max_body_size: usize,

    /// Bearer token for authentication (credential resolver format). An
    /// enabled listener with no token, or one that resolves empty, refuses to
    /// start unless `allow_unauthenticated` is set.
    ///
    /// Sensitive because this one is resolved at load and then held: the
    /// resolved token sits in the config for the life of the process, so a
    /// `Debug`, a `Serialize` or the published schema would otherwise show it.
    #[serde(default)]
    pub auth_token: Option<SensitiveString>,

    /// Run the listener with no `auth_token`, so anything that can reach the
    /// port can write to any topic. Off by default.
    pub allow_unauthenticated: bool,

    /// When a POST is answered. Enabled (the default), only once its record
    /// is delivered to the outputs or confirmed in the DLQ, and `503` with
    /// `Retry-After` otherwise so the client re-sends. Disabled, a POST is
    /// answered `200` as soon as it is accepted and delivered after, so a
    /// failed delivery or a crash loses it.
    pub acknowledgements: AcknowledgementsConfig,
}

impl Default for IngestConfig {
    fn default() -> Self {
        Self {
            // Off unless a deployment asks for it: the listener is work in its
            // own right, so defaulting it on holds every fetcher out of idle
            // and binds a port no deployment publishes.
            enabled: false,
            bind_address: "0.0.0.0:8080".to_string(),
            max_body_size: 10 * 1024 * 1024, // 10MB
            auth_token: None,
            allow_unauthenticated: false,
            acknowledgements: AcknowledgementsConfig::default(),
        }
    }
}

impl IngestConfig {
    /// Whether `auth_token` holds a non-empty value, resolved or still a spec.
    #[must_use]
    pub fn has_auth_token(&self) -> bool {
        self.auth_token
            .as_ref()
            .is_some_and(|token| !token.expose().is_empty())
    }
}

// =============================================================================
// Kafka configuration (output)
// =============================================================================

/// The Kafka producer. `output.kafka`, scalo's own section with its profiles,
/// replaces everything here but `topic_suffix` when set.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct KafkaConfig {
    /// Broker addresses.
    pub brokers: Vec<String>,

    /// Client ID.
    pub client_id: String,

    /// Suffix appended to source topic names.
    pub topic_suffix: String,

    /// SASL configuration.
    pub sasl: Option<SaslConfig>,

    /// TLS configuration.
    pub tls: KafkaTlsConfig,

    /// Let production produce over `plaintext` or `sasl_plaintext`, for
    /// in-cluster traffic a mesh already encrypts. Default `false`. SASL PLAIN
    /// still needs TLS.
    pub allow_insecure_transport: bool,

    /// Producer-specific settings.
    pub producer: ProducerConfig,

    /// Raw librdkafka properties, winning over `producer` and every setting
    /// scalo derives, on each producer this section builds: the output, the
    /// DLQ, and a bus destination with no broker settings of its own.
    /// `message.max.bytes` here sets the producer's record ceiling, and
    /// `producer.batch_size` is held under it. Not read when `output.kafka`
    /// is set.
    pub librdkafka_overrides: HashMap<String, String>,
}

impl Default for KafkaConfig {
    fn default() -> Self {
        Self {
            brokers: vec![],
            client_id: "dfe-fetcher".to_string(),
            topic_suffix: "_land".to_string(),
            sasl: None,
            tls: KafkaTlsConfig::default(),
            allow_insecure_transport: false,
            producer: ProducerConfig::default(),
            librdkafka_overrides: HashMap::new(),
        }
    }
}

/// SASL authentication configuration.
///
/// Every field defaults, so the Kafka Secret's env vars are a complete SASL
/// block on their own. Without that, a partial block was a startup parse error.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct SaslConfig {
    /// Enable SASL. Defaults to TRUE, because reaching this struct at all means
    /// a `kafka.sasl` block exists -- written by hand or built out of the Kafka
    /// Secret's env vars -- and that is a request for SASL.
    /// `enabled: false` still switches it off and is never inferred away.
    /// `kafka.sasl` itself defaults to absent, so a config that says nothing
    /// gets no SASL.
    pub enabled: bool,

    /// SASL mechanism, in librdkafka's spelling: `PLAIN`, `SCRAM-SHA-256`,
    /// `SCRAM-SHA-512`, `GSSAPI`, `OAUTHBEARER`. Passed through verbatim, so
    /// anything else is refused by the client at connect.
    pub mechanism: String,

    /// Username.
    pub username: String,

    /// Password (always redacted in serialisation/debug output).
    ///
    /// The schema default is pinned to the empty string: serialising the real
    /// default outside an expose window yields the mask, and a UI that
    /// pre-filled a password box with `***REDACTED***` would send that as the
    /// password.
    #[schemars(extend("default" = ""))]
    pub password: SensitiveString,
}

impl Default for SaslConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            mechanism: "SCRAM-SHA-512".to_string(),
            username: String::new(),
            password: SensitiveString::default(),
        }
    }
}

/// Kafka TLS configuration: `enabled` beside scalo's client `tls` section
/// (`profile`, `trust`, `ca_paths`, `client_cert_path`, `client_key_path`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct KafkaTlsConfig {
    /// Enable TLS for Kafka. Off when unset, which a CA, client certificate or
    /// pin beside it does not allow.
    pub enabled: Option<bool>,

    /// The client TLS section. A private CA is `trust: bundle` with `ca_paths`.
    #[serde(flatten)]
    pub client: scalo::tls::ClientTlsConfig,
}

impl KafkaTlsConfig {
    /// Whether the producer runs over TLS.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.enabled.unwrap_or(false)
    }

    /// The first setting that only a TLS connection reads, while `enabled` is
    /// left out.
    fn unused_material(&self) -> Option<&'static str> {
        if self.enabled.is_some() {
            return None;
        }
        [
            ("ca_paths", !self.client.ca_paths.is_empty()),
            ("client_cert_path", self.client.client_cert_path.is_some()),
            ("client_key_path", self.client.client_key_path.is_some()),
            ("pin_sha256", !self.client.pin_sha256.is_empty()),
        ]
        .into_iter()
        .find_map(|(name, set)| set.then_some(name))
    }
}

/// Kafka producer settings.
///
/// Every field is unset by default and a field left unset is not sent, so the
/// producer runs on scalo's own settings (batch size, linger, codec at its
/// level, acks, retries) and a change to those reaches the fetcher. Set a
/// field to override scalo for that one property.
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct ProducerConfig {
    /// Maximum batch size in bytes. Held under `message.max.bytes` when the
    /// producer's record ceiling is lowered.
    pub batch_size: Option<usize>,

    /// Maximum messages per batch.
    pub batch_messages: Option<usize>,

    /// Linger time in milliseconds.
    pub linger_ms: Option<u32>,

    /// Compression type (none, gzip, snappy, lz4, zstd). Unset, scalo's codec
    /// runs: zstd at `compression.level` 3.
    pub compression: Option<String>,

    /// Acknowledgment level (0, 1, all).
    pub acks: Option<String>,

    /// Number of retries.
    pub retries: Option<u32>,
}

// =============================================================================
// Metrics configuration
// =============================================================================

/// Metrics configuration.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct MetricsConfig {
    /// Enable metrics.
    pub enabled: bool,

    /// Metrics server address.
    pub address: String,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            address: "0.0.0.0:9090".to_string(),
        }
    }
}

// =============================================================================
// Output transport configuration
// =============================================================================

/// The default transports a record is delivered over. Any other value stops
/// startup.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum OutputType {
    /// The bus, a topic per source.
    #[default]
    Kafka,
    /// Direct gRPC to a DFE service's Push listener.
    Grpc,
    /// Both the bus and direct gRPC.
    Both,
}

impl OutputType {
    /// The name this type has in the config.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Kafka => "kafka",
            Self::Grpc => "grpc",
            Self::Both => "both",
        }
    }
}

/// Output transport mode.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct OutputConfig {
    /// Transport type: `kafka`, `grpc` or `both`.
    #[serde(rename = "type")]
    pub output_type: OutputType,

    /// Kafka transport configuration (scalo KafkaConfig).
    #[serde(default)]
    pub kafka: Option<scalo::transport::KafkaConfig>,

    /// gRPC transport configuration (scalo GrpcConfig, client mode).
    #[serde(default)]
    pub grpc: Option<scalo::transport::GrpcConfig>,

    /// Suffix appended to source topic names (e.g., "_land").
    /// If set, takes precedence over `kafka.topic_suffix`.
    #[serde(default)]
    pub topic_suffix: Option<String>,

    /// Named destinations beyond the default transports, keyed by name.
    ///
    /// The default destination is the source's own -- its topic on the bus,
    /// the configured endpoint on the direct transport. A destination declared
    /// here is reached by a [`route`](Self::routes) naming it, so a record can
    /// go to a transform instead of, or as well as, the default.
    #[serde(default)]
    pub destinations: std::collections::HashMap<String, DestinationSpec>,

    /// Per-record routes over the named destinations (first match wins).
    #[serde(default)]
    pub routes: Vec<OutputRoute>,
}

/// A declared destination: exactly one transport block.
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct DestinationSpec {
    /// Deliver over gRPC to a scalo Push listener (a transform, the loader,
    /// the archiver).
    pub grpc: Option<scalo::transport::GrpcConfig>,

    /// Deliver over the bus.
    pub kafka: Option<KafkaDestination>,
}

/// A bus destination.
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct KafkaDestination {
    /// Broker settings for this destination. Unset reuses the output's own.
    pub config: Option<scalo::transport::KafkaConfig>,

    /// Topic label, suffixed on delivery like a source's own topic. Unset
    /// means the record's own source topic.
    pub topic: Option<String>,
}

/// A per-record route: matched records go to the named destination(s) instead
/// of the default. The first route in declared order that matches wins.
///
/// A route naming one destination names the source the record belongs to: the
/// record's `_source` is that name, so it lands in that source's table. A
/// fan-out keeps the fetching source's `_source`. No route changes `_org_id`.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct OutputRoute {
    /// Field to match: a top-level key, or a dotted path into nested objects.
    pub match_field: String,

    /// Value to match: a string as written, a number or a boolean as its JSON
    /// text.
    pub match_value: String,

    /// Destination for matched records: one name, or a list to fan out.
    pub destination: DestinationRef,
}

/// One destination name, or a list of them to fan a matched record out to.
///
/// A fan-out is delivered when every destination has accepted it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum DestinationRef {
    /// A single destination name.
    One(String),
    /// Several destination names -- the record goes to all of them.
    Many(Vec<String>),
}

impl DestinationRef {
    /// The names, one or many.
    pub fn names(&self) -> &[String] {
        match self {
            Self::One(name) => std::slice::from_ref(name),
            Self::Many(names) => names,
        }
    }
}

/// Most destinations one route may name: the emitter tracks which have taken
/// a held record in one 64-bit set, so a re-send skips them.
pub const MAX_ROUTE_DESTINATIONS: usize = 64;

impl From<&str> for DestinationRef {
    fn from(name: &str) -> Self {
        Self::One(name.to_string())
    }
}

impl Default for OutputConfig {
    fn default() -> Self {
        Self {
            output_type: OutputType::default(),
            kafka: None,
            grpc: None,
            topic_suffix: None,
            destinations: std::collections::HashMap::new(),
            routes: Vec::new(),
        }
    }
}

impl OutputConfig {
    /// Check if output includes Kafka transport.
    pub fn includes_kafka(&self) -> bool {
        matches!(self.output_type, OutputType::Kafka | OutputType::Both)
    }

    /// Check if output includes gRPC transport.
    pub fn includes_grpc(&self) -> bool {
        matches!(self.output_type, OutputType::Grpc | OutputType::Both)
    }

    /// Whether anything the output can reach is on the bus -- the default
    /// transports or a declared destination. A deployment where this is false
    /// has no broker, so nothing may fall back to a Kafka topic.
    pub fn uses_bus(&self) -> bool {
        self.includes_kafka() || self.destinations.values().any(|d| d.kafka.is_some())
    }

    /// The routes as the framework's rules compile them, in declared order.
    pub fn rule_routes(&self) -> Vec<dfe_fetcher_core::rules::Route> {
        self.routes
            .iter()
            .map(|r| {
                dfe_fetcher_core::rules::Route::new(
                    &r.match_field,
                    &r.match_value,
                    r.destination.names(),
                )
            })
            .collect()
    }

    /// Validate the named destinations and the routes over them.
    ///
    /// A route an earlier one always matches first is logged as a warning.
    ///
    /// # Errors
    /// A destination without exactly one transport block, a bus destination
    /// whose topic is empty, a route naming a destination that was never
    /// declared or more than [`MAX_ROUTE_DESTINATIONS`] of them, or a route
    /// whose `match_field` is not a dotted path.
    pub fn validate_routes(&self) -> Result<()> {
        for (name, spec) in &self.destinations {
            match (&spec.grpc, &spec.kafka) {
                (Some(_), None) => {}
                (None, Some(bus)) => {
                    if bus.topic.as_deref().is_some_and(str::is_empty) {
                        return Err(Error::Config(format!(
                            "output.destinations.{name}.kafka.topic is empty; name a topic or leave it unset"
                        )));
                    }
                }
                _ => {
                    return Err(Error::Config(format!(
                        "output.destinations.{name} needs exactly one of grpc or kafka"
                    )));
                }
            }
        }
        for (i, route) in self.routes.iter().enumerate() {
            if route.destination.names().len() > MAX_ROUTE_DESTINATIONS {
                return Err(Error::Config(format!(
                    "output.routes[{i}] names {} destinations, more than the {MAX_ROUTE_DESTINATIONS} a record is tracked across",
                    route.destination.names().len()
                )));
            }
            for name in route.destination.names() {
                if !self.destinations.contains_key(name) {
                    return Err(Error::Config(format!(
                        "output.routes names destination '{name}', which is not declared under output.destinations"
                    )));
                }
            }
        }
        let found = dfe_fetcher_core::rules::check_routes(&self.rule_routes());
        if let Some(error) = found.iter().find(|d| d.is_error()) {
            return Err(Error::Config(format!(
                "output.routes{}: {}",
                route_position(error.rule.as_deref()),
                error.message
            )));
        }
        for warning in &found {
            tracing::warn!(
                route = %route_position(warning.rule.as_deref()),
                message = %warning.message,
                "output.routes holds a route that never fires"
            );
        }
        Ok(())
    }
}

/// `[n]` for a finding on the route at position `n` of `output.routes`, or
/// nothing for one that names no route.
fn route_position(rule: Option<&str>) -> String {
    rule.and_then(dfe_fetcher_core::rules::route_index)
        .map(|n| format!("[{n}]"))
        .unwrap_or_default()
}

// =============================================================================
// Cursor store configuration
// =============================================================================

/// The widest `cursor.default_window_hours`, 100 years.
const MAX_WINDOW_HOURS: u64 = 876_000;

/// Cursor store configuration for incremental fetching.
///
/// Cursors are stored as individual JSON files in `directory`, one per
/// connection (e.g. `prod-aws.aws-acct-123.cursor.json`); every service of a
/// connection shares its cursor. The directory should be PVC-backed for pod
/// restart persistence.
///
/// If `directory` is empty, the cursor store falls back to the config
/// file's parent directory with a warning.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct CursorConfig {
    /// Directory for cursor files. Each connection gets its own file named
    /// `{instance_id}.{connection_id}.cursor.json`; a single implicit
    /// connection uses the source type name as its id.
    /// Empty = fall back to config file directory (with warning).
    pub directory: String,

    /// The widest span one tick fetches, in hours, and the lookback when no
    /// cursor exists -- a source further behind than this drains a span per
    /// tick, floored at the time from one tick to the next. At most 876000.
    pub default_window_hours: u64,

    /// What a tick does when its source has no cursor. A cursor never stored
    /// counts in `dfe_fetcher_cursor_cold_start_total{source}`, and the first
    /// one per source logs a warning, because an empty store cannot tell a new
    /// source from a lost cursor (a cursor directory with no volume behind it
    /// loses every cursor on a restart). A read that fails is not a missing
    /// cursor and this setting does not apply to it: the tick is refused, so
    /// the window stays at the stored cursor, and it counts in
    /// `dfe_fetcher_cursor_read_failures_total{source}` and logs an error.
    pub on_missing_cursor: MissingCursor,
}

impl Default for CursorConfig {
    fn default() -> Self {
        Self {
            directory: String::new(), // empty = auto-resolve from config path
            default_window_hours: 1,
            on_missing_cursor: MissingCursor::default(),
        }
    }
}

/// What a tick does when its source has no cursor.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum MissingCursor {
    /// Fetch the last `default_window_hours` and carry on, so a new source
    /// starts on its own. A lost cursor can skip whatever came before that.
    #[default]
    Lookback,
    /// Fetch nothing and fail the tick until an operator writes a cursor or
    /// switches back to `lookback`, so a lost cursor never skips data.
    Refuse,
}

#[cfg(test)]
#[allow(
    unsafe_code,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::field_reassign_with_default
)]
mod tests {
    use super::*;

    /// The ingest token is resolved at load and held for the life of the
    /// process, so neither a `Debug` log line nor a serialised config may show it.
    #[test]
    fn the_resolved_ingest_token_never_prints_or_serialises() {
        let ingest: IngestConfig =
            serde_json::from_value(serde_json::json!({"auth_token": "tok-resolved-at-load"}))
                .expect("an ingest block");
        assert!(
            !format!("{ingest:?}").contains("tok-resolved-at-load"),
            "Debug shows the token: {ingest:?}"
        );
        let serialised = serde_json::to_string(&ingest).expect("serialise");
        assert!(
            !serialised.contains("tok-resolved-at-load"),
            "Serialize shows the token: {serialised}"
        );
    }

    #[test]
    fn test_default_config() {
        let config = Config::default();
        assert_eq!(config.scheduler.default_interval_secs, 300);
        assert_eq!(config.kafka.producer.batch_messages, None);
        assert_eq!(config.kafka.topic_suffix, "_land");
    }

    #[test]
    fn test_config_validation() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        assert!(config.validate().is_ok());
    }

    /// A zero interval or concurrency is refused at load, naming its key: a
    /// zero interval re-fetches without pause, a zero-period container timer
    /// panics the process, and no permit means no source ever fetches.
    #[test]
    fn a_zero_interval_or_concurrency_is_refused_naming_its_key() {
        const OUTPUT: &str = "output:\n  type: kafka\n  kafka:\n    brokers: [localhost:9092]\n";
        let rest = |interval: u64| {
            format!(
                "sources:\n  rest:\n    rz:\n      enabled: true\n      topic: runzero\n      \
                 interval_secs: {interval}\n      profile: runzero\n      auth: {{ mode: bearer, \
                 token: \"env:RZ_TOKEN\" }}\n      vars: {{ base_url: \"https://rz.example/api/v1.0\" }}\n"
            )
        };
        let cases = [
            ("scheduler", "scheduler:\n  default_interval_secs: 0\n".to_owned(), "scheduler.default_interval_secs"),
            ("concurrency", "scheduler:\n  max_concurrent_fetches: 0\n".to_owned(), "scheduler.max_concurrent_fetches"),
            ("rest", rest(0), "sources.rest.rz: interval_secs"),
            (
                "typed block",
                "sources:\n  aws:\n    enabled: true\n    interval_secs: 0\n    access_key_id: AKIAPROBE\n    \
                 secret_access_key: \"env:AWS_SECRET\"\n    services: [{ name: cloudtrail }]\n"
                    .to_owned(),
                "sources.aws (aws): interval_secs",
            ),
            (
                "typed connection",
                "sources:\n  aws:\n    enabled: true\n    services: [{ name: cloudtrail }]\n    connections:\n      \
                 - { id: acct, interval_secs: 0, access_key_id: AKIAPROBE, secret_access_key: \"env:AWS_SECRET\" }\n"
                    .to_owned(),
                "sources.aws (acct): interval_secs",
            ),
            (
                "file",
                "sources:\n  file:\n    exports:\n      topic: exports\n      interval_secs: 0\n      units:\n        \
                 - { unit: assets, dump: { paths: [\"/data/*.jsonl\"] } }\n"
                    .to_owned(),
                "sources.file.exports: interval_secs",
            ),
            (
                "db",
                "sources:\n  db:\n    inv:\n      engine: clickhouse\n      connection_string: \"env:DSN\"\n      \
                 interval_secs: 0\n      topic: inventory\n      stores:\n        \
                 - { unit: rows, shape: tail, limit: 50, max_pages_per_tick: 3, row_key: \"/id\", \
                 query: \"SELECT 1\", key: [id] }\n"
                    .to_owned(),
                "sources.db.inv: interval_secs",
            ),
            (
                "container",
                "extractors:\n  containers:\n    - { name: probe, image: \"busybox:1.37\", topic: probe, interval_secs: 0 }\n"
                    .to_owned(),
                "extractors.containers.probe: interval_secs",
            ),
        ];
        for (name, yaml, key) in cases {
            let (config, _) = Config::parse_yaml(&format!("{OUTPUT}{yaml}"), "test").expect(name);
            let err = config.validate().expect_err(name).to_string();
            assert!(err.contains(key), "{name}: {err}");
        }
        let (config, _) =
            Config::parse_yaml(&format!("{OUTPUT}{}", rest(60)), "test").expect("rest");
        config.validate().expect("a non-zero interval loads");
    }

    // -- env override tests --

    // Serialise all tests that mutate process-wide env vars
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn with_env<F: FnOnce()>(vars: &[(&str, &str)], f: F) {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        for (k, v) in vars {
            // SAFETY: test-only, serialised by ENV_LOCK
            unsafe { std::env::set_var(k, v) };
        }
        f();
        for (k, _) in vars {
            // SAFETY: test-only, serialised by ENV_LOCK
            unsafe { std::env::remove_var(k) };
        }
    }

    #[test]
    fn test_env_override_kafka_brokers() {
        with_env(
            &[("DFE_FETCHER_KAFKA_BROKERS", "broker1:9092, broker2:9092")],
            || {
                let mut config = Config::default();
                config.apply_flat_env("DFE_FETCHER");
                assert_eq!(
                    config.kafka.brokers,
                    vec!["broker1:9092".to_string(), "broker2:9092".to_string()]
                );
            },
        );
    }

    #[test]
    fn test_env_override_kafka_client_id() {
        with_env(&[("DFE_FETCHER_KAFKA_CLIENT_ID", "my-fetcher")], || {
            let mut config = Config::default();
            config.apply_flat_env("DFE_FETCHER");
            assert_eq!(config.kafka.client_id, "my-fetcher");
        });
    }

    #[test]
    fn test_env_override_default_interval() {
        with_env(&[("DFE_FETCHER_DEFAULT_INTERVAL_SECS", "60")], || {
            let mut config = Config::default();
            config.apply_flat_env("DFE_FETCHER");
            assert_eq!(config.scheduler.default_interval_secs, 60);
        });
    }

    #[test]
    fn test_env_override_topic_suffix() {
        with_env(&[("DFE_FETCHER_TOPIC_SUFFIX", "_raw")], || {
            let mut config = Config::default();
            config.apply_flat_env("DFE_FETCHER");
            assert_eq!(config.kafka.topic_suffix, "_raw");
        });
    }

    #[test]
    fn test_topic_suffix_defaults_to_the_kafka_value() {
        let config = Config::default();
        assert_eq!(config.topic_suffix(), "_land");
    }

    #[test]
    fn test_topic_suffix_prefers_the_output_value() {
        let mut config = Config::default();
        config.output.topic_suffix = Some("_raw".to_string());
        assert_eq!(config.topic_suffix(), "_raw");
    }

    #[test]
    fn test_topic_suffix_honours_an_empty_output_value() {
        let mut config = Config::default();
        config.output.topic_suffix = Some(String::new());
        assert_eq!(config.topic_suffix(), "");
    }

    /// A bus destination naming an empty topic would deliver to the suffix
    /// alone, so it is refused at load; naming none keeps the record's topic.
    #[test]
    fn a_bus_destination_with_an_empty_topic_is_refused() {
        let bus = |topic: Option<&str>| DestinationSpec {
            grpc: None,
            kafka: Some(KafkaDestination {
                config: None,
                topic: topic.map(str::to_owned),
            }),
        };
        let mut config = Config::default();
        config
            .output
            .destinations
            .insert("okta".to_string(), bus(Some("")));

        let err = config
            .output
            .validate_routes()
            .expect_err("an empty topic is refused");
        assert!(
            err.to_string()
                .contains("output.destinations.okta.kafka.topic is empty"),
            "{err}"
        );

        config
            .output
            .destinations
            .insert("okta".to_string(), bus(None));
        config
            .output
            .validate_routes()
            .expect("an unset topic is valid");
    }

    /// A route whose `match_field` is not a dotted path matches nothing, so it
    /// is refused at load with its position, through scalo's rule set check.
    #[test]
    fn a_route_whose_field_is_no_dotted_path_is_refused_at_load() {
        let (mut config, _) = Config::parse_yaml(
            "output:\n  destinations:\n    inventory:\n      grpc:\n        endpoint: http://127.0.0.1:1\n  routes:\n    - match_field: kind\n      match_value: asset\n      destination: inventory\n    - match_field: 'a..b'\n      match_value: x\n      destination: inventory\n",
            "fetcher.yaml",
        )
        .expect("config");
        let err = config
            .validate()
            .expect_err("a route that can never match is refused");
        assert!(err.to_string().contains("output.routes[1]"), "{err}");

        config.output.routes.pop();
        config.validate().expect("the remaining route is valid");
    }

    /// A route naming more destinations than a held record is tracked across
    /// is refused at load, and one at the limit is valid.
    #[test]
    fn a_route_past_the_tracked_destination_count_is_refused() {
        let route_to = |count: usize| {
            let names: Vec<String> = (0..count).map(|i| format!("d{i}")).collect();
            let mut destinations = String::new();
            for name in &names {
                destinations.push_str(&format!(
                    "    {name}:\n      grpc:\n        endpoint: http://127.0.0.1:1\n"
                ));
            }
            let (config, _) = Config::parse_yaml(
                &format!(
                    "output:\n  destinations:\n{destinations}  routes:\n    - match_field: kind\n      match_value: asset\n      destination: [{}]\n",
                    names.join(", ")
                ),
                "fetcher.yaml",
            )
            .expect("config");
            config.output.validate_routes()
        };
        let err = route_to(MAX_ROUTE_DESTINATIONS + 1).expect_err("one too many");
        assert!(
            err.to_string().contains("output.routes[0] names 65"),
            "{err}"
        );
        route_to(MAX_ROUTE_DESTINATIONS).expect("at the limit");
    }

    /// An org binding names the org every record carries. Unset, null or
    /// empty takes `default_org_id`, whose built-in value is `default`.
    #[test]
    fn the_stamped_org_is_the_binding_else_the_deployment_default() {
        assert_eq!(Config::default().stamped_org(), DEFAULT_ORG_ID);
        assert_eq!(DEFAULT_ORG_ID, "default");
        for (yaml, org) in [
            ("org_id: acme\n", "acme"),
            ("org_id: ~\n", "default"),
            ("org_id: ''\n", "default"),
            ("org_id: ''\ndefault_org_id: house\n", "house"),
            ("default_org_id: house\n", "house"),
            ("org_id: acme\ndefault_org_id: house\n", "acme"),
        ] {
            let (config, unknown) = Config::parse_yaml(yaml, "fetcher.yaml").expect("config");
            assert!(unknown.is_empty(), "{yaml}: {unknown:?}");
            assert_eq!(config.stamped_org(), org, "{yaml}");
        }
    }

    /// An empty `default_org_id` would stamp records with no tenant, so it is
    /// refused at load.
    #[test]
    fn an_empty_default_org_id_is_refused() {
        let (config, _) =
            Config::parse_yaml("default_org_id: ''\n", "fetcher.yaml").expect("config");
        let err = config.validate().expect_err("an empty default is refused");
        assert!(err.to_string().contains("default_org_id"), "{err}");
    }

    #[test]
    fn test_env_override_metrics_address() {
        with_env(&[("DFE_FETCHER_METRICS_ADDRESS", "0.0.0.0:8888")], || {
            let mut config = Config::default();
            config.apply_flat_env("DFE_FETCHER");
            assert_eq!(config.metrics.address, "0.0.0.0:8888");
        });
    }

    #[test]
    fn test_valid_filter_expression() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.sources.aws.filter = Some(r#"eventName != "ConsoleLogin""#.to_string());
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_invalid_filter_expression() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.sources.aws.filter = Some("invalid @@@ expression".to_string());
        let result = config.validate();
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("sources.aws.filter invalid"),
            "Error should mention aws filter: {err_msg}"
        );
    }

    /// The registry must list every typed block that has a `filter` field,
    /// since `filters()` is read off it: a block missing from the registry
    /// has its filter accepted at startup, unvalidated, and never applied --
    /// the operator's exclusions ship downstream silently.
    ///
    /// The expected set comes from the derived JSON Schema rather than a
    /// hand-written list, so adding a block with a `filter` field fails this
    /// test until the registry gains its entry.
    #[test]
    fn test_filter_table_covers_every_source() {
        let schema = serde_json::to_value(schemars::schema_for!(SourcesConfig))
            .expect("SourcesConfig schema serialises");
        let defs = schema
            .get("$defs")
            .and_then(serde_json::Value::as_object)
            .expect("schema has $defs");
        let properties = schema
            .get("properties")
            .and_then(serde_json::Value::as_object)
            .expect("SourcesConfig schema has properties");

        let mut with_filter_field: Vec<&str> = properties
            .iter()
            .filter(|(_, prop)| {
                // Each source property is a `$ref` into `$defs`; the filter
                // field lives on the referenced type, not the reference.
                prop.get("$ref")
                    .and_then(serde_json::Value::as_str)
                    .and_then(|r| r.rsplit('/').next())
                    .and_then(|name| defs.get(name))
                    .and_then(|def| def.get("properties"))
                    .and_then(serde_json::Value::as_object)
                    .is_some_and(|fields| fields.contains_key("filter"))
            })
            .map(|(name, _)| name.as_str())
            .collect();
        with_filter_field.sort_unstable();
        assert!(
            !with_filter_field.is_empty(),
            "found no source with a filter field -- the schema walk is broken, \
             not the table"
        );

        let sources = SourcesConfig::default();
        let mut tabled: Vec<&str> = sources.filters().into_iter().map(|(n, _)| n).collect();
        tabled.sort_unstable();
        let mut registered: Vec<&str> = REGISTRY.iter().map(|b| b.name).collect();
        registered.sort_unstable();

        assert_eq!(
            registered, with_filter_field,
            "the registry is out of step with the blocks that have a filter \
             field; add the missing block so its filter is both validated and \
             applied"
        );
        assert_eq!(tabled, registered, "filters() is read off the registry");
    }

    /// The idle gate reads `enabled_flags()`, `validate` reads the connection
    /// ids and the catalog reads the capabilities, all off the registry, so
    /// every registry entry must name a shipped profile and describe itself
    /// under that same name.
    #[test]
    fn test_enabled_table_matches_the_filter_table() {
        let sources = SourcesConfig::default();
        let enabled: Vec<&str> = sources
            .enabled_flags()
            .into_iter()
            .map(|(n, _)| n)
            .collect();
        let filtered: Vec<&str> = sources.filters().into_iter().map(|(n, _)| n).collect();
        let registered: Vec<&str> = REGISTRY.iter().map(|b| b.name).collect();
        assert_eq!(
            enabled, registered,
            "enabled_flags() is read off the registry"
        );
        assert_eq!(filtered, registered, "filters() is read off the registry");
        for block in &REGISTRY {
            assert!(
                crate::profiles::shipped().contains_key(block.name),
                "registry block `{}` names no shipped profile",
                block.name
            );
            assert_eq!(
                block.capability().name,
                block.name,
                "the catalog entry must carry the block's own name"
            );
            assert_eq!(
                block.connection_ids(&sources),
                vec![block.name],
                "with no connections the block resolves to its own name"
            );
            assert!(
                !block.enabled(&sources) && block.filter(&sources).is_none(),
                "a default block is off and unfiltered"
            );
        }
    }

    #[test]
    fn test_no_source_enabled_by_default() {
        assert!(
            !SourcesConfig::default().any_enabled(),
            "a fetcher with a default config has no work, and must idle rather than run"
        );
    }

    /// Every listener that can receive a record counts as work on its own.
    ///
    /// A deployment may run one of these and no sources at all; if the gate
    /// misses it, the fetcher reports itself idle while records arrive on a
    /// port it opened.
    #[test]
    fn each_receiving_listener_is_work_without_a_source() {
        assert!(!Config::default().has_work(), "an empty config idles");

        let mut vector = Config::default();
        vector.extractors.vector.enabled = true;
        assert!(
            vector.has_work(),
            "the vector gRPC receiver is work on its own"
        );

        let mut ingest = Config::default();
        ingest.ingest.enabled = true;
        assert!(ingest.has_work(), "the ingest listener is work on its own");

        let mut signed_files = Config::default();
        signed_files.signed_files.enabled = true;
        assert!(
            signed_files.has_work(),
            "the signed files reader is work on its own"
        );
    }

    /// A connection id resolves to its block's filter through the registry:
    /// the block's own name for the implicit connection, each
    /// `connections[].id` otherwise, and never a name that merely shares a
    /// prefix.
    #[test]
    fn test_filter_for_source_resolves_the_connection_id_through_the_registry() {
        let mut sources = SourcesConfig::default();
        sources.crates_io.filter = Some("crates_filter".to_string());
        sources.gcp.filter = Some("gcp_only".to_string());
        assert_eq!(
            sources.filter_for_source("crates_io"),
            Some("crates_filter")
        );
        assert_eq!(sources.filter_for_source("crates"), None);
        assert_eq!(sources.filter_for_source("crates_io.metadata"), None);
        assert_eq!(sources.filter_for_source("gcp"), Some("gcp_only"));
        assert_eq!(
            sources.filter_for_source("gcp_pubsub"),
            None,
            "the gcp filter must not apply to gcp_pubsub records"
        );
        assert_eq!(sources.filter_for_source("unknown"), None);

        sources.github.filter = Some("action != \"git.clone\"".to_string());
        sources.github.connections = vec![GithubConnection {
            id: "gh-acme".into(),
            org: Some("acme".into()),
            ..GithubConnection::default()
        }];
        assert_eq!(
            sources.filter_for_source("gh-acme"),
            Some("action != \"git.clone\"")
        );
        assert_eq!(
            sources.filter_for_source("github"),
            None,
            "no implicit connection once connections are listed"
        );
    }

    /// A filter on any typed block reaches its driver: every registry entry
    /// resolves its own name to the filter set on it.
    #[test]
    fn test_filter_for_source_reaches_every_registry_block() {
        let mut sources = SourcesConfig::default();
        let expr = r#"action == "x""#.to_string();
        sources.github.filter = Some(expr.clone());
        sources.okta.filter = Some(expr.clone());
        sources.slack.filter = Some(expr.clone());
        sources.object_store.filter = Some(expr.clone());
        sources.salesforce.filter = Some(expr.clone());
        sources.google_workspace.filter = Some(expr.clone());
        for name in [
            "github",
            "okta",
            "slack",
            "object_store",
            "salesforce",
            "google_workspace",
        ] {
            assert_eq!(
                sources.filter_for_source(name),
                Some(expr.as_str()),
                "no filter routed for {name}, so its records ship unfiltered"
            );
        }
        let filtered: Vec<&str> = sources
            .filters()
            .into_iter()
            .filter_map(|(n, f)| f.map(|_| n))
            .collect();
        assert_eq!(
            filtered,
            [
                "github",
                "okta",
                "slack",
                "google_workspace",
                "object_store",
                "salesforce",
            ],
            "filters() lists the set filters in registry order"
        );
    }

    #[test]
    fn test_env_override_no_vars_set() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut config = Config::default();
        let original = config.clone();
        config.apply_flat_env("DFE_FETCHER");
        assert_eq!(config.kafka.brokers, original.kafka.brokers);
        assert_eq!(
            config.scheduler.default_interval_secs,
            original.scheduler.default_interval_secs
        );
        assert_eq!(config.config_reload_secs, original.config_reload_secs);
    }

    // =========================================================================
    // Helper: build a valid baseline config (kafka brokers populated)
    // =========================================================================

    fn valid_config() -> Config {
        let mut cfg = Config::default();
        cfg.kafka.brokers = vec!["localhost:9092".to_string()];
        cfg
    }

    // =========================================================================
    // 1. Config validation edge cases (expected failures)
    // =========================================================================

    /// The credential-spec refusal reaches every TYPED block, not just
    /// `sources.rest`: `validate_builtin_instances` maps each enabled block
    /// onto an instance of its shipped profile and validates that.
    #[test]
    fn a_typed_block_credential_spec_the_resolver_cannot_read_is_refused_at_load() {
        let mut cfg = valid_config();
        cfg.sources.okta.enabled = true;
        cfg.sources.okta.tenant_url = Some("https://example.okta.com".to_string());
        cfg.sources.okta.services = vec![OktaService {
            name: "system_log".to_string(),
            config: HashMap::new(),
        }];
        cfg.sources.okta.token = Some("vault:kv/data/okta:token".into());
        cfg.validate().expect("a well-formed vault spec loads");

        cfg.sources.okta.token = Some("file:/run/secrets/token".into());
        cfg.validate().expect("a file spec loads");

        cfg.sources.okta.token = Some("aws:prod/okta:token".into());
        let err = cfg.validate().unwrap_err().to_string();
        // Okta defaults to the SSWS header, so its token maps onto the
        // `api_key` mode and the refusal names `auth.key` rather than
        // `auth.token`.
        assert!(
            err.contains("sources.okta")
                && err.contains("auth.key")
                && err.contains("`secrets-aws`"),
            "{err}"
        );
        assert!(
            !err.contains("prod/okta"),
            "the refusal names the prefix and never echoes the spec: {err}"
        );
    }

    /// A typed block runs its profile's own validation at load, as
    /// `sources.rest` does, so a profile-level mistake fails here and not at
    /// the first tick.
    #[test]
    fn a_typed_block_whose_profile_fails_its_own_validation_is_refused_at_load() {
        let mut cfg = valid_config();
        cfg.sources.okta.enabled = true;
        cfg.sources.okta.tenant_url = Some("https://example.okta.com".to_string());
        cfg.sources.okta.services = vec![OktaService {
            name: "system_log".to_string(),
            config: HashMap::new(),
        }];
        cfg.sources.okta.token = Some("vault:kv/data/okta:token".into());

        let shipped = crate::profiles::shipped();
        cfg.validate_builtin_instances_against(shipped)
            .expect("the shipped okta profile validates");

        let mut broken = shipped.clone();
        let okta = broken.get_mut("okta").expect("a shipped okta profile");
        okta.base_url = "ftp://example.okta.com".to_string();
        assert!(
            !okta.validate().is_empty(),
            "the doctored profile must fail its own validation"
        );
        let err = cfg
            .validate_builtin_instances_against(&broken)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("sources.okta") && err.contains("base_url"),
            "{err}"
        );
    }

    /// A misspelt `services[].name` is refused with the block's own name and
    /// the units its shipped profile declares, so the operator can correct
    /// the typo without opening the profile file.
    #[test]
    fn a_typed_block_service_the_profile_has_no_unit_for_is_refused_naming_the_accepted_names() {
        let mut cfg = valid_config();
        cfg.sources.aws.enabled = true;
        cfg.sources.aws.credential_secret = Some("vault:kv/data/aws:credentials".into());
        cfg.sources.aws.services = vec![AwsService {
            name: "cloudtrial".to_string(),
            config: HashMap::new(),
        }];

        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("sources.aws"), "names the block: {err}");
        assert!(err.contains("cloudtrial"), "names the typo: {err}");
        assert!(
            err.contains("cloudtrail") && err.contains("guardduty"),
            "lists the units the profile declares: {err}"
        );

        cfg.sources.aws.services[0].name = "cloudtrail".to_string();
        cfg.validate().expect("a declared unit name loads");
    }

    /// A service setting nothing reads is refused by its path, in a disabled
    /// block too, and a setting the service reads loads.
    #[test]
    fn a_misspelt_service_setting_is_refused_by_its_path() {
        for (block, service, typo, setting) in [
            ("m365", "audit_log", "content_type", "content_types"),
            ("gcp", "cloud_logging", "filters", "filter"),
            ("onepassword", "signin_attempts", "limits", "limit"),
            ("aws", "cloudtrail", "limit", ""),
        ] {
            let load = |setting: &str| {
                from_yaml(&format!(
                    "sources: {{ {block}: {{ services: [{{ name: {service}, config: {{ {setting}: [x] }} }}] }} }}"
                ))
                .validate()
            };
            let err = load(typo).expect_err(typo).to_string();
            let path = format!("sources.{block}.services.{service}.config.{typo}");
            assert!(err.contains(&path) && err.contains(setting), "{err}");
            if !setting.is_empty() {
                load(setting).expect(setting);
            }
        }
    }

    /// An empty secret reference leaves the literal credential in force.
    #[test]
    fn an_empty_credential_secret_is_an_unset_one() {
        let cfg = from_yaml(
            "sources:\n  github: { token: t, credential_secret: '' }\n  \
             aws: { credential_secret: '' }\n  salesforce: { private_key_secret: '' }\n",
        );
        assert_eq!(cfg.sources.github.credential_secret, None);
        assert_eq!(cfg.sources.aws.credential_secret, None);
        assert_eq!(cfg.sources.salesforce.private_key_secret, None);
    }

    #[test]
    fn test_validate_grpc_output_without_endpoint() {
        let mut cfg = valid_config();
        // The transport checks only fire on a config with work to send.
        cfg.sources.aws.enabled = true;
        cfg.output.output_type = OutputType::Grpc;
        cfg.output.grpc = None;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("grpc.endpoint required"),
            "Expected 'grpc.endpoint required', got: {err}"
        );
    }

    #[test]
    fn a_dlq_with_no_backend_to_write_to_is_refused() {
        use scalo::dlq::DlqMode;

        let mut cfg = valid_config();
        cfg.output.output_type = OutputType::Grpc;
        cfg.output.grpc = Some(
            serde_json::from_value(serde_json::json!({"endpoint": "http://127.0.0.1:6000"}))
                .unwrap(),
        );
        cfg.validate().expect("the file backend takes dead letters");

        for (mode, file) in [
            (DlqMode::Cascade, false),
            (DlqMode::FanOut, false),
            (DlqMode::FileOnly, false),
            (DlqMode::KafkaOnly, true),
        ] {
            cfg.dlq.mode = mode;
            cfg.dlq.file.enabled = file;
            let err = cfg.validate().unwrap_err().to_string();
            assert!(err.contains("dlq:"), "{mode:?}: {err}");
        }

        cfg.dlq.enabled = false;
        cfg.validate().expect("a DLQ switched off needs no backend");
    }

    #[test]
    fn a_dlq_block_written_in_part_keeps_the_fetchers_own_values() {
        use scalo::dlq::DlqRouting;

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("fetcher.yaml");
        let grpc = "output:\n  type: grpc\n  grpc:\n    endpoint: http://127.0.0.1:6000\n";
        let own = ("/var/spool/dfe/dlq", DlqRouting::Common, "dfe_fetcher_dlq");
        for (block, path, routing, topic) in [
            ("dlq:\n  enabled: true\n", own.0, own.1, own.2),
            (
                "dlq:\n  file:\n    max_files: 3\n  kafka:\n    enabled: true\n",
                own.0,
                own.1,
                own.2,
            ),
            (
                "dlq:\n  file:\n    path: /data/dlq\n  kafka:\n    routing: per_table\n    common_topic: mine\n",
                "/data/dlq",
                DlqRouting::PerTable,
                "mine",
            ),
        ] {
            std::fs::write(&file, format!("{grpc}{block}")).unwrap();
            let cfg = Config::load_from_file(file.to_str().unwrap()).expect(block);
            assert_eq!(cfg.dlq.file.path, std::path::Path::new(path), "{block}");
            assert_eq!(cfg.dlq.kafka.routing, routing, "{block}");
            assert_eq!(
                cfg.dlq.kafka.common_topic.as_deref(),
                Some(topic),
                "{block}"
            );
        }
    }

    #[test]
    fn test_validate_both_output_kafka_ok_grpc_missing() {
        let mut cfg = valid_config();
        cfg.sources.aws.enabled = true;
        cfg.output.output_type = OutputType::Both;
        // kafka brokers are set via valid_config(), but no grpc endpoint
        cfg.output.grpc = None;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("grpc.endpoint required"),
            "Expected grpc endpoint error, got: {err}"
        );
    }

    /// The shape a fetcher is deployed in before an operator writes a source:
    /// the default output is the bus and no broker is named anywhere. It is
    /// valid but empty of work, which the idle gate holds -- so validate must
    /// not refuse it.
    #[test]
    fn test_validate_accepts_the_default_config_with_no_broker() {
        let cfg = Config::default();
        assert!(cfg.kafka.brokers.is_empty(), "the default names no broker");
        assert!(!cfg.has_work(), "the default config has nothing to send");
        cfg.validate()
            .expect("a valid-but-empty config idles, it is not refused");
    }

    #[test]
    fn a_window_longer_than_the_limit_is_refused() {
        let mut cfg = Config::default();
        cfg.cursor.default_window_hours = 876_000;
        cfg.validate().expect("the limit itself is taken");
        for hours in [876_001, u64::MAX] {
            cfg.cursor.default_window_hours = hours;
            let err = cfg.validate().unwrap_err().to_string();
            assert!(
                err.contains("cursor.default_window_hours") && err.contains("876000"),
                "{hours}: {err}"
            );
        }
    }

    /// The first enabled source turns the broker requirement back on: something
    /// would now produce records, and there is nowhere to put them.
    #[test]
    fn test_validate_refuses_an_enabled_source_with_no_broker() {
        let mut cfg = Config::default();
        cfg.sources.aws.enabled = true;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("kafka brokers required"),
            "Expected kafka brokers error, got: {err}"
        );
    }

    /// The ingest listener is a producer too, so turning it on demands the same
    /// broker an enabled source would.
    #[test]
    fn test_validate_refuses_an_enabled_ingest_listener_with_no_broker() {
        let mut cfg = Config::default();
        cfg.ingest.enabled = true;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("kafka brokers required"),
            "Expected kafka brokers error, got: {err}"
        );
    }

    #[test]
    fn test_validate_duplicate_container_extractor_names() {
        let mut cfg = valid_config();
        let container = ContainerExtractorConfig {
            name: "dup-name".to_string(),
            image: "img:latest".to_string(),
            runtime: None,
            mode: ContainerMode::Scheduled,
            communication: Communication::Stdout,
            topic: "topic-a".to_string(),
            interval_secs: None,
            env: BTreeMap::new(),
            volumes: vec![],
            network: None,
            memory_limit: None,
            cpu_limit: None,
            command: None,
            timeout_secs: None,
            pull_policy: PullPolicy::IfNotPresent,
            max_restart_attempts: 0,
            max_restart_backoff_secs: 60,
            stable_after_secs: 300,
        };
        cfg.extractors.containers = vec![container.clone(), container];
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("duplicate container extractor name"),
            "Expected duplicate name error, got: {err}"
        );
    }

    /// An extractor env value is handed to the container verbatim, so a spec
    /// the resolver cannot read would reach the tool as literal text and fail
    /// as that tool's auth error rather than as a credential-configuration
    /// error of ours.
    #[test]
    fn a_container_env_spec_the_resolver_cannot_read_is_refused_at_load() {
        let container = |value: &str| ContainerExtractorConfig {
            name: "env-spec-test".to_string(),
            image: "img:latest".to_string(),
            runtime: None,
            mode: ContainerMode::Scheduled,
            communication: Communication::Stdout,
            topic: "t".to_string(),
            interval_secs: None,
            env: BTreeMap::from([("AWS_SECRET_ACCESS_KEY".to_string(), value.to_string())]),
            volumes: vec![],
            network: None,
            memory_limit: None,
            cpu_limit: None,
            command: None,
            timeout_secs: None,
            pull_policy: PullPolicy::IfNotPresent,
            max_restart_attempts: 0,
            max_restart_backoff_secs: 60,
            stable_after_secs: 300,
        };

        // What the resolver handles, and a plain value, both pass through.
        for value in [
            "vault:kv/data/aws:secret_key",
            "bao:kv/data/aws:secret_key",
            "openbao:kv/data/aws:secret_key",
            "file:/run/secrets/aws_secret_key",
            "env:AWS_SECRET",
            "AKIAEXAMPLE",
        ] {
            let mut cfg = valid_config();
            cfg.extractors.containers = vec![container(value)];
            cfg.validate()
                .unwrap_or_else(|e| panic!("{value} should load: {e}"));
        }

        let mut cfg = valid_config();
        cfg.extractors.containers = vec![container("aws:prod/aws:secret_key")];
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("env-spec-test")
                && err.contains("AWS_SECRET_ACCESS_KEY")
                && err.contains("`secrets-aws`"),
            "{err}"
        );
        assert!(
            !err.contains("prod/aws"),
            "the refusal names the prefix and never echoes the path: {err}"
        );
    }

    /// An `env` name the launcher's `Command::env` call also sets on the
    /// docker/podman CLI process (not only the container) is refused at load,
    /// so the config never reaches a running fetcher where it silently
    /// retargets the CLI's own PATH, HOME, runtime socket, or daemon.
    #[test]
    fn a_container_env_name_that_also_sets_the_cli_process_is_refused_at_load() {
        let container = |key: &str| ContainerExtractorConfig {
            name: "env-name-test".to_string(),
            image: "img:latest".to_string(),
            runtime: None,
            mode: ContainerMode::Scheduled,
            communication: Communication::Stdout,
            topic: "t".to_string(),
            interval_secs: None,
            env: BTreeMap::from([(key.to_string(), "value".to_string())]),
            volumes: vec![],
            network: None,
            memory_limit: None,
            cpu_limit: None,
            command: None,
            timeout_secs: None,
            pull_policy: PullPolicy::IfNotPresent,
            max_restart_attempts: 0,
            max_restart_backoff_secs: 60,
            stable_after_secs: 300,
        };

        for key in [
            "PATH",
            "HOME",
            "XDG_RUNTIME_DIR",
            "CONTAINER_HOST",
            "DOCKER_HOST",
            "DOCKER_CONFIG",
            "DOCKER_TLS_VERIFY",
        ] {
            let mut cfg = valid_config();
            cfg.extractors.containers = vec![container(key)];
            let err = cfg.validate().unwrap_err().to_string();
            assert!(
                err.contains("env-name-test") && err.contains(key),
                "{key}: {err}"
            );
        }

        // An ordinary name still loads.
        let mut cfg = valid_config();
        cfg.extractors.containers = vec![container("API_TOKEN")];
        cfg.validate()
            .unwrap_or_else(|e| panic!("API_TOKEN should load: {e}"));
    }

    #[test]
    fn test_validate_container_extractor_empty_topic() {
        let mut cfg = valid_config();
        cfg.extractors.containers = vec![ContainerExtractorConfig {
            name: "empty-topic-test".to_string(),
            image: "img:latest".to_string(),
            runtime: None,
            mode: ContainerMode::Scheduled,
            communication: Communication::Stdout,
            topic: String::new(), // empty
            interval_secs: None,
            env: BTreeMap::new(),
            volumes: vec![],
            network: None,
            memory_limit: None,
            cpu_limit: None,
            command: None,
            timeout_secs: None,
            pull_policy: PullPolicy::IfNotPresent,
            max_restart_attempts: 0,
            max_restart_backoff_secs: 60,
            stable_after_secs: 300,
        }];
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("empty topic"),
            "Expected empty topic error, got: {err}"
        );
    }

    /// An enabled ingest listener with no token is refused at load unless the
    /// config opts in to running it open.
    #[test]
    fn an_enabled_ingest_listener_with_no_token_is_refused_unless_opted_in() {
        let mut cfg = valid_config();
        cfg.ingest.enabled = true;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("allow_unauthenticated"), "got: {err}");

        cfg.ingest.auth_token = Some(SensitiveString::from(String::new()));
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("allow_unauthenticated"),
            "empty token, got: {err}"
        );

        cfg.ingest.auth_token = Some(SensitiveString::from("env:DFE_FETCHER_INGEST_TOKEN"));
        cfg.validate()
            .unwrap_or_else(|e| panic!("a token spec should load: {e}"));

        cfg.ingest.auth_token = None;
        cfg.ingest.allow_unauthenticated = true;
        cfg.validate()
            .unwrap_or_else(|e| panic!("the opt-in should load: {e}"));
    }

    #[test]
    fn test_validate_invalid_ingest_bind_address() {
        let mut cfg = valid_config();
        cfg.ingest.enabled = true;
        cfg.ingest.bind_address = "not-an-address".to_string();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("invalid ingest bind address"),
            "Expected invalid ingest bind address error, got: {err}"
        );
    }

    #[test]
    fn test_validate_invalid_azure_filter() {
        let mut cfg = valid_config();
        cfg.sources.azure.filter = Some("invalid @@@ expression".to_string());
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("filter invalid"),
            "Expected azure filter invalid error, got: {err}"
        );
    }

    #[test]
    fn test_validate_invalid_m365_filter() {
        let mut cfg = valid_config();
        cfg.sources.m365.filter = Some("((( broken".to_string());
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("filter invalid"),
            "Expected m365 filter invalid error, got: {err}"
        );
    }

    #[test]
    fn test_validate_invalid_gcp_filter() {
        let mut cfg = valid_config();
        cfg.sources.gcp.filter = Some("not_a_valid @@".to_string());
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("filter invalid"),
            "Expected gcp filter invalid error, got: {err}"
        );
    }

    #[test]
    fn test_validate_invalid_vector_grpc_bind_address() {
        let mut cfg = valid_config();
        cfg.extractors.vector.enabled = true;
        cfg.extractors.vector.grpc_bind_address = "not-valid".to_string();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("invalid vector gRPC bind address"),
            "Expected invalid vector gRPC bind address error, got: {err}"
        );
    }

    /// A sidecar Vector instance whose topic is its name, on its own listener
    /// when it has an address.
    fn vector_instance(name: &str, address: Option<&str>) -> VectorInstance {
        VectorInstance {
            name: name.into(),
            mode: VectorMode::Sidecar,
            image: None,
            vector_config: None,
            vector_config_path: None,
            topic: name.into(),
            grpc_bind_address: address.map(str::to_owned),
        }
    }

    /// Two instances on the shared listener carry nothing that tells their
    /// pushes apart, so the config is refused at load, naming both.
    #[test]
    fn two_vector_instances_on_the_shared_listener_are_refused_at_load() {
        let mut cfg = valid_config();
        cfg.extractors.vector.enabled = true;
        cfg.extractors.vector.instances = vec![
            vector_instance("syslog", None),
            vector_instance("firewall", None),
        ];
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("syslog, firewall"), "{err}");

        cfg.extractors.vector.instances[1] = vector_instance("syslog", Some("127.0.0.1:6001"));
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("duplicate Vector instance name: 'syslog'"),
            "{err}"
        );
        cfg.extractors.vector.instances[1] = vector_instance("firewall", None);

        // The shared address named outright is the same clash.
        cfg.extractors.vector.instances[1].grpc_bind_address = Some("0.0.0.0:6000".into());
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("two listeners bind 0.0.0.0:6000"), "{err}");

        cfg.extractors.vector.instances[1].grpc_bind_address = Some("127.0.0.1:6001".into());
        cfg.validate()
            .expect("one shared instance and one on its own listener load");
        assert_eq!(
            cfg.extractors.vector.listeners().unwrap(),
            vec![
                VectorListener {
                    bind_address: "0.0.0.0:6000".into(),
                    topic: "syslog".into(),
                },
                VectorListener {
                    bind_address: "127.0.0.1:6001".into(),
                    topic: "firewall".into(),
                },
            ]
        );
    }

    /// The config refuses exactly the Vector listeners scalo refuses to bind,
    /// so `config-check` and a reload find out before anything is stopped.
    #[tokio::test]
    async fn a_plaintext_vector_listener_is_refused_at_load_where_scalo_refuses_it() {
        use scalo::transport::GrpcTransport;

        for app_env in ["development", "production"] {
            // SAFETY: nextest gives each test a process.
            unsafe { std::env::set_var("APP_ENV", app_env) };
            for address in ["127.0.0.1:0", "[::1]:0", "0.0.0.0:0"] {
                for allow in [false, true] {
                    let mut cfg = valid_config();
                    cfg.extractors.vector = serde_json::from_value(serde_json::json!({
                        "enabled": true,
                        "grpc_bind_address": address,
                        "allow_insecure_transport": allow,
                    }))
                    .unwrap();
                    let grpc = scalo::transport::GrpcConfig {
                        allow_insecure_transport: allow,
                        ..scalo::transport::GrpcConfig::server(address)
                    };
                    // A host without IPv6 fails the bind for a reason of its own.
                    let refused = GrpcTransport::builder(&grpc)
                        .start()
                        .await
                        .is_err_and(|e| e.to_string().contains("listen_tls"));
                    let loaded = cfg.validate();
                    assert_eq!(
                        loaded.is_err(),
                        refused,
                        "{app_env} {address} allow {allow}: {loaded:?}"
                    );
                }
            }
        }
        let own = |tls: serde_json::Value| {
            let mut cfg = valid_config();
            cfg.extractors.vector = serde_json::from_value(serde_json::json!({
                "enabled": true,
                "grpc_bind_address": "127.0.0.1:0",
                "listen_tls": tls,
                "instances": [
                    {"name": "a", "topic": "a", "mode": "sidecar", "grpc_bind_address": "0.0.0.0:6001"}
                ],
            }))
            .unwrap();
            cfg.validate()
        };
        let err = own(serde_json::Value::Null).unwrap_err().to_string();
        assert!(
            err.contains("0.0.0.0:6001") && err.contains("listen_tls"),
            "{err}"
        );
        own(serde_json::json!({"cert_file": "/tls.crt", "key_file": "/tls.key"}))
            .expect("TLS serves any address");
    }

    /// An instance's own listener address is checked like the shared one.
    #[test]
    fn an_invalid_vector_instance_address_is_refused_at_load() {
        let mut cfg = valid_config();
        cfg.extractors.vector.enabled = true;
        cfg.extractors.vector.instances = vec![vector_instance("syslog", Some("nowhere"))];
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("'nowhere'"), "{err}");
    }

    /// A container instance runs its own image, else the shared one, and is
    /// refused at load when neither is set. A sidecar needs none.
    #[test]
    fn a_container_vector_instance_resolves_its_image_or_is_refused_at_load() {
        const SHARED: &str = "timberio/vector:9.9.9-alpine@sha256:aa";
        const OWN: &str = "timberio/vector:1.1.1-alpine@sha256:bb";
        let container = |name: &str, image: Option<&str>| VectorInstance {
            mode: VectorMode::Container,
            image: image.map(str::to_owned),
            ..vector_instance(name, Some("127.0.0.1:6001"))
        };

        let mut cfg = valid_config();
        cfg.extractors.vector.enabled = true;
        cfg.extractors.vector.instances = vec![
            container("syslog", None),
            vector_instance("sidecar", Some("127.0.0.1:6002")),
        ];
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("'syslog'") && err.contains("DFE_FETCHER_EXTRACTORS__VECTOR__IMAGE"),
            "{err}"
        );

        cfg.extractors.vector.image = Some("  ".into());
        assert!(
            cfg.validate().is_err(),
            "a blank shared image names nothing"
        );

        cfg.extractors.vector.image = Some(SHARED.into());
        cfg.validate()
            .expect("the shared image serves the instance");
        let vector = &cfg.extractors.vector;
        assert_eq!(vector.image_for(&vector.instances[0]).unwrap(), SHARED);

        cfg.extractors.vector.instances[0] = container("syslog", Some(OWN));
        let vector = &cfg.extractors.vector;
        assert_eq!(vector.image_for(&vector.instances[0]).unwrap(), OWN);

        cfg.extractors.containers = vec![
            serde_json::from_value(serde_json::json!({
                "name": "vector-syslog",
                "image": "img:1",
                "topic": "t",
            }))
            .unwrap(),
        ];
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("'vector-syslog' and Vector instance 'syslog'"),
            "{err}"
        );
    }

    // =========================================================================
    // 2. Config YAML loading
    // =========================================================================

    #[test]
    fn test_load_from_valid_yaml_file() {
        // load_from_file applies DFE_FETCHER_* env overrides, so serialise
        // against the env-override tests via ENV_LOCK -- otherwise a parallel
        // test's DFE_FETCHER_KAFKA_CLIENT_ID (etc.) bleeds into this file load.
        let _env_guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let yaml = r#"
scheduler:
  default_interval_secs: 120
  max_concurrent_fetches: 5
  jitter_percent: 20
kafka:
  brokers:
    - "broker1:9092"
  client_id: "test-client"
  topic_suffix: "_raw"
"#;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test-config.yaml");
        std::fs::write(&path, yaml).unwrap();

        let cfg = Config::load_from_file(path.to_str().unwrap()).unwrap();
        assert_eq!(cfg.scheduler.default_interval_secs, 120);
        assert_eq!(cfg.scheduler.max_concurrent_fetches, 5);
        assert_eq!(cfg.scheduler.jitter_percent, 20);
        assert_eq!(cfg.kafka.brokers, vec!["broker1:9092"]);
        assert_eq!(cfg.kafka.client_id, "test-client");
        assert_eq!(cfg.kafka.topic_suffix, "_raw");
        assert!(cfg.config_path.is_some());
    }

    /// A misspelt key is reported by its dotted path, at the top level and
    /// nested, while the keys it sits beside still load.
    #[test]
    fn a_misspelt_config_key_is_reported_by_path() {
        let yaml = "scheduler:\n  default_interval_secs: 120\n  intervals_secs: 300\n\
                    ingest:\n  enabeld: true\nsourcess: {}\n";
        let (cfg, unknown) = Config::parse_yaml(yaml, "config.yaml").unwrap();
        assert_eq!(cfg.scheduler.default_interval_secs, 120);
        assert!(!cfg.ingest.enabled);
        for key in ["scheduler.intervals_secs", "ingest.enabeld", "sourcess"] {
            assert!(unknown.iter().any(|k| k == key), "{key} not in {unknown:?}");
        }
        assert_eq!(unknown.len(), 3, "{unknown:?}");
    }

    /// A key nothing reads inside a section refuses the load by its path,
    /// whichever section it is in.
    #[test]
    fn a_misspelt_key_inside_a_section_refuses_the_load() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        let path_text = path.to_str().unwrap();
        for (yaml, key) in [
            (
                "sources:\n  okta:\n    enabeld: true\n",
                "sources.okta.enabeld",
            ),
            (
                "scheduler:\n  intervals_secs: 3\n",
                "scheduler.intervals_secs",
            ),
            ("metrics:\n  adress: x\n", "metrics.adress"),
            (
                "metrics:\n  otel:\n    endpont: x\n",
                "metrics.otel.endpont",
            ),
            ("scaling:\n  enabeld: true\n", "scaling.enabeld"),
            (
                "output:\n  kafka:\n    brokerz: []\n",
                "output.kafka.brokerz",
            ),
            ("kafka:\n  tls:\n    enabeld: true\n", "kafka.tls.enabeld"),
            ("dlq:\n  file:\n    max_filez: 3\n", "dlq.file.max_filez"),
            (
                "sources:\n  object_store:\n    backends:\n      - provider: s3\n        \
                 region: r\n        regoin: r\n        buckets: []\n",
                "regoin",
            ),
            (
                "sources:\n  object_store:\n    backends:\n      - provider: s3\n        \
                 region: r\n        buckets:\n          - bucket: b\n            \
                 prefixes: []\n            prefxes: []\n",
                "prefxes",
            ),
            (
                "sources:\n  object_store:\n    backends:\n      - provider: s3\n        \
                 region: r\n        buckets:\n          - bucket: b\n            \
                 prefixes:\n              - format: jsonl\n                \
                 source_tag: s\n                topik: t\n",
                "topik",
            ),
        ] {
            std::fs::write(&path, yaml).unwrap();
            with_env(&[], || {
                let error = Config::load_from_file(path_text)
                    .expect_err(key)
                    .to_string();
                assert!(error.contains(&format!("`{key}`")), "{key}: {error}");
            });
        }
    }

    /// scalo reads the same file, so its own keys load and are not reported.
    #[test]
    fn scalos_keys_load_without_a_report() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        std::fs::write(
            &path,
            "metrics:\n  address: 0.0.0.0:9090\n  namespace: probe\n  \
             otel:\n    enabled: true\n    endpoint: http://collector:4318\n  \
             update_interval_secs: 5\n\
             logger:\n  level: info\nmemory: {}\nversion_check:\n  enabled: false\n\
             kafka:\n  tls:\n    enabled: true\n    trust: platform\n\
             dlq:\n  file:\n    max_files: 3\n    rotation: daily\n",
        )
        .unwrap();
        with_env(&[], || {
            let config = Config::load_from_file(path.to_str().unwrap()).unwrap();
            assert_eq!(config.unknown_keys, [] as [String; 0]);
        });
    }

    /// The loader keeps a misspelt section on the config for
    /// `report_unknown_keys`, with or without an env override, which round-trips
    /// the config through serde and drops every `#[serde(skip)]` field.
    #[test]
    fn the_loader_keeps_a_misspelt_section_through_the_env_merge() {
        let cases: &[(&str, &[(&str, &str)])] = &[
            ("no env", &[]),
            (
                "nested env override",
                &[("DFE_FETCHER_SCHEDULER__JITTER_PERCENT", "10")],
            ),
            ("flat env override", &[("DFE_FETCHER_KAFKA_CLIENT_ID", "c")]),
        ];
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        std::fs::write(&path, "schedular:\n  default_interval_secs: 60\n").unwrap();
        let path = path.to_str().unwrap();
        for (label, env) in cases {
            with_env(env, || {
                let cfg = Config::load_from_file(path).unwrap();
                assert_eq!(cfg.unknown_keys, ["schedular"], "{label}");
                assert_eq!(cfg.config_path.as_deref(), Some(path), "{label}");
            });
        }
    }

    /// A nested variable no field takes is named as it was set, and never its
    /// value. One the fetcher or scalo reads isn't, nor is a flat one.
    #[test]
    fn a_nested_env_var_nothing_reads_is_named_without_its_value() {
        let cases: &[(&str, &[&str])] = &[
            (
                "DFE_FETCHER_SOURCES__AWS__ACCES_KEY_ID",
                &["DFE_FETCHER_SOURCES__AWS__ACCES_KEY_ID"],
            ),
            (
                "DFE_FETCHER__SOURCES__OKTA__TOKN",
                &["DFE_FETCHER__SOURCES__OKTA__TOKN"],
            ),
            (
                "DFE_FETCHER_SORCES__AWS__REGION",
                &["DFE_FETCHER_SORCES__AWS__REGION"],
            ),
            (
                "DFE_FETCHER_METRICS__ADRESS",
                &["DFE_FETCHER_METRICS__ADRESS"],
            ),
            ("DFE_FETCHER_SOURCES__AWS__ACCESS_KEY_ID", &[]),
            ("DFE_FETCHER_METRICS__NAMESPACE", &[]),
            ("DFE_FETCHER_LOGGER__LEVEL", &[]),
            ("DFE_FETCHER_SERVICE_HOST", &[]),
        ];
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        std::fs::write(&path, "org_id: acme\n").unwrap();
        // A map in one variable sets every key in it.
        let map = "DFE_FETCHER_SOURCES__AWS";
        let maps = [("{regoin=\"x\"}", &[map][..]), ("{region=\"x\"}", &[])];
        let one = cases.iter().map(|(var, want)| (*var, "123456", *want));
        for (var, value, want) in one.chain(maps.map(|(value, want)| (map, value, want))) {
            with_env(&[(var, value)], || {
                let config = Config::load_from_file(path.to_str().unwrap()).unwrap();
                assert_eq!(config.unknown_variables, want, "{var}={value}");
                assert_eq!(config.unknown_keys, [] as [String; 0], "{var}");
            });
        }
    }

    /// `autowash` is a file spelling: an environment override has to say
    /// AUTOPARSE, because the env merge lays the override over the config
    /// written back under `autoparse`. A load that sets both names both.
    #[test]
    fn autowash_is_a_file_spelling_and_setting_both_names_both() {
        const SOURCE: &str = "sources:\n  file:\n    fw:\n      topic: fw\n      \
                              units: [{ unit: a, dump: { paths: [x] } }]\n";
        // A file block, its env override, and enabled once loaded or the error it fails with.
        type Case<'a> = (
            &'a str,
            &'a [(&'a str, &'a str)],
            std::result::Result<bool, &'a str>,
        );
        let cases: [Case; 5] = [
            ("autowash: { enabled: true }", &[], Ok(true)),
            ("autoparse: { enabled: false }", &[], Ok(false)),
            (
                "autowash: { enabled: false }",
                &[("DFE_FETCHER_SOURCES__FILE__FW__AUTOPARSE__ENABLED", "true")],
                Ok(true),
            ),
            (
                "autoparse: { enabled: false }",
                &[("DFE_FETCHER_SOURCES__FILE__FW__AUTOWASH__ENABLED", "true")],
                Err("duplicate field `autoparse`"),
            ),
            (
                "autoparse: { enabled: true }\n      autowash: { enabled: true }",
                &[],
                Err("duplicate field `autoparse`"),
            ),
        ];
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        let path_text = path.to_str().unwrap();
        for (block, env, want) in cases {
            std::fs::write(&path, format!("{SOURCE}      {block}\n")).unwrap();
            with_env(env, || match (Config::load_from_file(path_text), want) {
                (Ok(cfg), Ok(enabled)) => {
                    assert_eq!(cfg.sources.file["fw"].autoparse.enabled, enabled, "{block}");
                }
                (Err(e), Err(text)) => {
                    let message = e.to_string();
                    assert!(message.contains(text), "{block}: {message}");
                    assert!(
                        message.contains("`autowash`") && message.contains("AUTOPARSE"),
                        "{block}: {message}"
                    );
                }
                (got, want) => panic!("{block} {env:?}: got {got:?}, want {want:?}"),
            });
        }
    }

    /// The shipped example config and every config the suite generates for the
    /// fetcher load, with nothing in them unread.
    #[test]
    fn no_shipped_or_generated_config_has_an_unread_key() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        for name in [
            "../../config.example.yaml",
            "tests/fixtures/deployed/engine-compiled.yaml",
            "tests/fixtures/deployed/engine-default.yaml",
            "tests/fixtures/deployed/engine-production.yaml",
            "tests/fixtures/deployed/chart-render.yaml",
        ] {
            let path = root.join(name);
            with_env(&[], || {
                let config = Config::load_from_file(path.to_str().unwrap())
                    .unwrap_or_else(|e| panic!("{name}: {e}"));
                assert_eq!(config.unknown_keys, [] as [String; 0], "{name}");
            });
        }
    }

    #[test]
    fn test_load_from_nonexistent_path() {
        let result = Config::load_from_file("/nonexistent/path/config.yaml");
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("failed to read config file"),
            "Expected file read error, got: {err}"
        );
    }

    #[test]
    fn test_load_from_invalid_yaml() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad.yaml");
        std::fs::write(&path, "{{{{not valid yaml!!!!").unwrap();

        let result = Config::load_from_file(path.to_str().unwrap());
        assert!(result.is_err());
    }

    /// The cascade path (`Config::load(None)` -- no `--config`) must not swallow
    /// a deserialise failure.
    ///
    /// One mistyped value in `settings.yaml` / `defaults.yaml` /
    /// `/config/*.yaml` / a `DFE_FETCHER_*` env var is enough to fail the
    /// unmarshal. Substituting defaults there is undetectable downstream:
    /// `apply_flat_env` runs after the unmarshal, so env-supplied brokers land
    /// on the defaulted config, `validate()` passes, and `config-check` reports
    /// "configuration is valid" for a file it never read.
    ///
    /// Needs one process per test (`cargo nextest`), because `config::setup()`
    /// writes a `OnceCell`.
    #[test]
    fn test_cascade_load_surfaces_deserialise_failure() {
        with_env(
            &[
                // Reaches the config via apply_flat_env even when the unmarshal
                // fails, which is what lets validate() pass on defaults.
                ("DFE_FETCHER_KAFKA_BROKERS", "broker1:9092"),
                // u64 field, so the figment extract cannot coerce it.
                ("DFE_FETCHER_CONFIG_RELOAD_SECS", "not-a-number"),
            ],
            || {
                // An already-initialised global was set up from another test's
                // environment, so the unmarshal would not see this one.
                assert!(
                    config::try_get().is_none(),
                    "the scalo config global is already initialised in this \
                     process, so Config::load(None) cannot read this test's \
                     environment. Run under `cargo nextest` (one process per \
                     test), not `cargo test`."
                );
                config::setup(config::ConfigOptions {
                    env_prefix: ENV_PREFIX.to_string(),
                    ..Default::default()
                })
                .expect("cascade sets up");

                let err = Config::load(None)
                    .err()
                    .map(|e| e.to_string())
                    .unwrap_or_default();
                assert!(
                    err.contains("failed to parse configuration"),
                    "a mistyped config value must fail the load, not silently \
                     become Config::default(); got: {err:?}"
                );
            },
        );
    }

    #[test]
    fn test_load_yaml_with_all_sources_and_services() {
        let yaml = r#"
scheduler:
  default_interval_secs: 60
kafka:
  brokers: ["localhost:9092"]
sources:
  aws:
    enabled: true
    region: ap-southeast-2
    services:
      - name: cloudtrail
      - name: guardduty
  azure:
    enabled: true
    tenant_id: "tenant-1"
    services:
      - name: activity_log
      - name: defender
  m365:
    enabled: true
    tenant_id: "m365-tenant"
    services:
      - name: audit_log
  gcp:
    enabled: true
    project_id: "my-project"
    services:
      - name: audit_logs
      - name: scc
"#;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("full.yaml");
        std::fs::write(&path, yaml).unwrap();

        let cfg = Config::load_from_file(path.to_str().unwrap()).unwrap();
        assert!(cfg.sources.aws.enabled);
        assert_eq!(cfg.sources.aws.region, "ap-southeast-2");
        assert_eq!(cfg.sources.aws.services.len(), 2);
        assert!(cfg.sources.azure.enabled);
        assert_eq!(cfg.sources.azure.services.len(), 2);
        assert!(cfg.sources.m365.enabled);
        assert_eq!(cfg.sources.m365.services.len(), 1);
        assert!(cfg.sources.gcp.enabled);
        assert_eq!(cfg.sources.gcp.services.len(), 2);
    }

    // =========================================================================
    // 3. Instance ID derivation
    // =========================================================================

    #[test]
    fn test_instance_id_explicit_lowercased() {
        let mut cfg = Config::default();
        cfg.instance_id = Some("My-Custom-ID".to_string());
        assert_eq!(derive_instance_id(&cfg), "my-custom-id");
    }

    #[test]
    fn test_instance_id_aws_enabled() {
        let mut cfg = Config::default();
        cfg.sources.aws.enabled = true;
        cfg.sources.aws.region = "us-west-2".to_string();
        cfg.sources.aws.access_key_id = Some("AKIATEST".to_string());
        let id = derive_instance_id(&cfg);
        assert!(id.starts_with("aws-"), "Expected aws- prefix, got: {id}");
        assert_eq!(id.len(), "aws-".len() + 8); // 4 bytes = 8 hex chars
    }

    #[test]
    fn test_instance_id_azure_enabled() {
        let mut cfg = Config::default();
        cfg.sources.azure.enabled = true;
        cfg.sources.azure.tenant_id = Some("tenant-abc".to_string());
        cfg.sources.azure.subscription_id = Some("sub-123".to_string());
        let id = derive_instance_id(&cfg);
        assert!(
            id.starts_with("azure-"),
            "Expected azure- prefix, got: {id}"
        );
        assert_eq!(id.len(), "azure-".len() + 8);
    }

    #[test]
    fn test_instance_id_m365_enabled() {
        let mut cfg = Config::default();
        cfg.sources.m365.enabled = true;
        cfg.sources.m365.tenant_id = Some("m365-tenant".to_string());
        let id = derive_instance_id(&cfg);
        assert!(id.starts_with("m365-"), "Expected m365- prefix, got: {id}");
        assert_eq!(id.len(), "m365-".len() + 8);
    }

    #[test]
    fn test_instance_id_gcp_enabled() {
        let mut cfg = Config::default();
        cfg.sources.gcp.enabled = true;
        cfg.sources.gcp.project_id = Some("gcp-project-42".to_string());
        let id = derive_instance_id(&cfg);
        assert!(id.starts_with("gcp-"), "Expected gcp- prefix, got: {id}");
        assert_eq!(id.len(), "gcp-".len() + 8);
    }

    #[test]
    fn test_instance_id_no_sources_enabled() {
        let cfg = Config::default();
        assert_eq!(derive_instance_id(&cfg), "dfe-fetcher");
    }

    #[test]
    fn unset_instance_id_warning_names_the_shared_fallback() {
        let mut explicit = Config::default();
        explicit.instance_id = Some("pod-a".to_string());
        let mut derived = Config::default();
        derived.sources.aws.enabled = true;

        let cases: Vec<(&str, Config, Option<&[&str]>)> = vec![
            ("explicit id", explicit, None),
            (
                "fallback id",
                Config::default(),
                Some(&["dfe-fetcher", "shares", "collide", "instance_id"]),
            ),
            (
                "derived id",
                derived,
                Some(&["auto-derived", "instance_id"]),
            ),
        ];
        for (label, cfg, expect) in cases {
            let warning = unset_instance_id_warning(&cfg);
            match (warning, expect) {
                (None, None) => {}
                (Some(w), Some(words)) => {
                    for word in words {
                        assert!(w.contains(word), "{label}: '{word}' missing from: {w}");
                    }
                }
                (got, _) => panic!("{label}: unexpected warning {got:?}"),
            }
        }
    }

    #[test]
    fn test_instance_id_priority_aws_wins_over_azure() {
        let mut cfg = Config::default();
        cfg.sources.aws.enabled = true;
        cfg.sources.azure.enabled = true;
        cfg.sources.m365.enabled = true;
        cfg.sources.gcp.enabled = true;
        let id = derive_instance_id(&cfg);
        assert!(id.starts_with("aws-"), "AWS should win priority, got: {id}");
    }

    #[test]
    fn test_instance_id_priority_azure_when_aws_disabled() {
        let mut cfg = Config::default();
        cfg.sources.azure.enabled = true;
        cfg.sources.m365.enabled = true;
        cfg.sources.gcp.enabled = true;
        let id = derive_instance_id(&cfg);
        assert!(
            id.starts_with("azure-"),
            "Azure should win when AWS disabled, got: {id}"
        );
    }

    #[test]
    fn test_instance_id_deterministic() {
        let mut cfg = Config::default();
        cfg.sources.aws.enabled = true;
        cfg.sources.aws.region = "eu-west-1".to_string();
        cfg.sources.aws.access_key_id = Some("AKIAEXAMPLE".to_string());
        let id1 = derive_instance_id(&cfg);
        let id2 = derive_instance_id(&cfg);
        assert_eq!(id1, id2, "Same config must produce same instance ID");
    }

    /// One generic source, the standalone shape: no `instance_id` and none
    /// derivable, and it still loads.
    const ONE_GENERIC_SOURCE: &str = r#"
kafka:
  brokers: ["localhost:9092"]
sources:
  file:
    exports:
      topic: exports
      units:
        - unit: assets
          dump: { paths: ["/data/exports/assets-*.jsonl"] }
"#;

    /// The same config with a second generic source, which is the composed
    /// deployment the derivation never covered.
    const TWO_GENERIC_SOURCES: &str = r#"
kafka:
  brokers: ["localhost:9092"]
sources:
  file:
    exports:
      topic: exports
      units:
        - unit: assets
          dump: { paths: ["/data/exports/assets-*.jsonl"] }
    inventory:
      topic: inventory
      units:
        - unit: hosts
          dump: { paths: ["/data/inventory/hosts-*.jsonl"] }
"#;

    fn from_yaml(yaml: &str) -> Config {
        scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config)
            .expect("the config parses")
    }

    #[test]
    fn one_generic_source_without_an_instance_id_still_loads() {
        let cfg = from_yaml(ONE_GENERIC_SOURCE);
        assert!(cfg.instance_id.is_none());
        assert_eq!(derive_instance_id(&cfg), FALLBACK_INSTANCE_ID);
        cfg.validate().expect("the standalone shape is not refused");
    }

    #[test]
    fn two_generic_sources_without_an_instance_id_are_refused_naming_the_field() {
        let cfg = from_yaml(TWO_GENERIC_SOURCES);
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("instance_id"), "names the fix: {err}");
        assert!(
            err.contains("exports") && err.contains("inventory"),
            "names the sources it counted: {err}"
        );
    }

    #[test]
    fn two_generic_sources_with_an_instance_id_load() {
        let mut cfg = from_yaml(TWO_GENERIC_SOURCES);
        cfg.instance_id = Some("exports-pod".to_string());
        cfg.validate().expect("an explicit id is the fix");
        assert_eq!(derive_instance_id(&cfg), "exports-pod");
    }

    /// A typed block the derivation reads produces a distinct id, so the
    /// refusal never fires however many generic sources run beside it.
    #[test]
    fn a_derived_typed_block_id_is_not_refused_alongside_generic_sources() {
        let mut cfg = from_yaml(TWO_GENERIC_SOURCES);
        cfg.sources.aws.enabled = true;
        cfg.sources.aws.credential_secret = Some("vault:kv/data/aws:credentials".into());
        cfg.sources.aws.services = vec![AwsService {
            name: "cloudtrail".to_string(),
            config: HashMap::new(),
        }];
        assert!(cfg.instance_id.is_none());
        assert!(derive_instance_id(&cfg).starts_with("aws-"));
        cfg.validate().expect("a derived id distinguishes the pod");
    }

    #[test]
    fn test_instance_id_different_config_different_hash() {
        let mut cfg1 = Config::default();
        cfg1.sources.aws.enabled = true;
        cfg1.sources.aws.region = "us-east-1".to_string();
        cfg1.sources.aws.access_key_id = Some("AKIAONE".to_string());

        let mut cfg2 = Config::default();
        cfg2.sources.aws.enabled = true;
        cfg2.sources.aws.region = "eu-west-1".to_string();
        cfg2.sources.aws.access_key_id = Some("AKIATWO".to_string());

        let id1 = derive_instance_id(&cfg1);
        let id2 = derive_instance_id(&cfg2);
        assert_ne!(id1, id2, "Different configs must produce different IDs");
    }

    // =========================================================================
    // 4. Env var overrides (SASL, TLS, config_reload, DLQ, pressure)
    // =========================================================================

    #[test]
    fn test_env_override_sasl_mechanism_username_password() {
        with_env(
            &[
                ("DFE_FETCHER_KAFKA_SASL_MECHANISM", "scram_sha_256"),
                ("DFE_FETCHER_KAFKA_SASL_USER", "admin"),
                ("DFE_FETCHER_KAFKA_SASL_PASSWORD", "s3cret"),
            ],
            || {
                let mut cfg = Config::default();
                cfg.apply_flat_env("DFE_FETCHER");
                let sasl = cfg.kafka.sasl.as_ref().expect("SASL should be set");
                assert!(sasl.enabled);
                assert_eq!(sasl.mechanism, "scram_sha_256");
                assert_eq!(sasl.username, "admin");
                assert_eq!(sasl.password.expose(), "s3cret");
            },
        );
    }

    #[test]
    fn test_env_override_security_protocol_ssl_enables_tls() {
        with_env(
            &[("DFE_FETCHER_KAFKA_SECURITY_PROTOCOL", "SASL_SSL")],
            || {
                let mut cfg = Config::default();
                assert!(!cfg.kafka.tls.is_enabled());
                cfg.apply_flat_env("DFE_FETCHER");
                assert!(
                    cfg.kafka.tls.is_enabled(),
                    "TLS should be enabled when protocol contains SSL"
                );
            },
        );
    }

    #[test]
    fn test_env_override_security_protocol_plaintext_no_tls() {
        with_env(
            &[("DFE_FETCHER_KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")],
            || {
                let mut cfg = Config::default();
                cfg.apply_flat_env("DFE_FETCHER");
                assert!(
                    !cfg.kafka.tls.is_enabled(),
                    "TLS should remain disabled for PLAINTEXT"
                );
            },
        );
    }

    #[test]
    fn test_env_override_kafka_allow_insecure_transport() {
        assert!(!Config::default().kafka.allow_insecure_transport);
        with_env(
            &[("DFE_FETCHER_KAFKA_ALLOW_INSECURE_TRANSPORT", "true")],
            || {
                let mut cfg = Config::default();
                cfg.apply_flat_env("DFE_FETCHER");
                assert!(cfg.kafka.allow_insecure_transport);
            },
        );
    }

    #[test]
    fn test_env_override_config_reload_secs() {
        with_env(&[("DFE_FETCHER_CONFIG_RELOAD_SECS", "30")], || {
            let mut cfg = Config::default();
            assert_eq!(cfg.config_reload_secs, 0);
            cfg.apply_flat_env("DFE_FETCHER");
            assert_eq!(cfg.config_reload_secs, 30);
        });
    }

    #[test]
    fn test_env_override_dlq_enabled_and_path() {
        with_env(
            &[
                ("DFE_FETCHER_DLQ_ENABLED", "true"),
                ("DFE_FETCHER_DLQ_PATH", "/data/dlq"),
            ],
            || {
                let mut cfg = Config::default();
                cfg.apply_flat_env("DFE_FETCHER");
                assert!(cfg.dlq.enabled);
                assert_eq!(cfg.dlq.file.path.to_str().unwrap(), "/data/dlq");
            },
        );
    }

    #[test]
    fn test_default_dlq_routes_common_to_standard_topic() {
        let cfg = Config::default();
        assert_eq!(cfg.dlq.kafka.routing, scalo::dlq::DlqRouting::Common);
        assert_eq!(
            cfg.dlq.kafka.common_topic.as_deref(),
            Some("dfe_fetcher_dlq")
        );
        assert_eq!(
            cfg.dlq.file.path,
            std::path::Path::new("/var/spool/dfe/dlq")
        );
    }

    /// A config file with no `dlq:` key takes the fleet standard, as
    /// `Config::default()` does, not scalo's per-table defaults.
    #[test]
    fn test_file_without_dlq_key_takes_the_fleet_dlq_standard() {
        let cfg: Config = scalo::yaml::from_str(
            "config_reload_secs: 0\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .expect("parses");
        assert_eq!(cfg.dlq.kafka.routing, scalo::dlq::DlqRouting::Common);
        assert_eq!(
            cfg.dlq.kafka.common_topic.as_deref(),
            Some("dfe_fetcher_dlq")
        );
        assert_eq!(
            cfg.dlq.file.path,
            std::path::Path::new("/var/spool/dfe/dlq")
        );
    }

    #[test]
    fn test_env_override_dlq_unknown_mode_falls_back_to_cascade() {
        with_env(&[("DFE_FETCHER_DLQ_MODE", "kafka-only")], || {
            let mut cfg = Config::default();
            cfg.apply_flat_env("DFE_FETCHER");
            assert_eq!(cfg.dlq.mode, scalo::dlq::DlqMode::Cascade);
        });
    }

    #[test]
    fn test_env_override_dlq_topic_and_mode() {
        with_env(
            &[
                ("DFE_FETCHER_DLQ_TOPIC", "dfe_fetcher_dlq"),
                ("DFE_FETCHER_DLQ_MODE", "kafka_only"),
            ],
            || {
                let mut cfg = Config::default();
                cfg.apply_flat_env("DFE_FETCHER");
                assert_eq!(
                    cfg.dlq.kafka.common_topic.as_deref(),
                    Some("dfe_fetcher_dlq")
                );
                assert_eq!(cfg.dlq.kafka.routing, scalo::dlq::DlqRouting::Common);
                assert_eq!(cfg.dlq.mode, scalo::dlq::DlqMode::KafkaOnly);
            },
        );
    }

    #[test]
    fn test_env_override_multiple_vars_simultaneously() {
        with_env(
            &[
                ("DFE_FETCHER_KAFKA_BROKERS", "b1:9092,b2:9092"),
                ("DFE_FETCHER_DEFAULT_INTERVAL_SECS", "45"),
                ("DFE_FETCHER_METRICS_ADDRESS", "127.0.0.1:9999"),
                ("DFE_FETCHER_CONFIG_RELOAD_SECS", "15"),
                ("DFE_FETCHER_TOPIC_SUFFIX", "_ingest"),
            ],
            || {
                let mut cfg = Config::default();
                cfg.apply_flat_env("DFE_FETCHER");
                assert_eq!(cfg.kafka.brokers, vec!["b1:9092", "b2:9092"]);
                assert_eq!(cfg.scheduler.default_interval_secs, 45);
                assert_eq!(cfg.metrics.address, "127.0.0.1:9999");
                assert_eq!(cfg.config_reload_secs, 15);
                assert_eq!(cfg.kafka.topic_suffix, "_ingest");
            },
        );
    }

    // =========================================================================
    // 5. OutputConfig methods
    // =========================================================================

    #[test]
    fn test_output_config_includes_kafka() {
        let mut oc = OutputConfig::default();
        oc.output_type = OutputType::Kafka;
        assert!(oc.includes_kafka());
        assert!(!oc.includes_grpc());

        oc.output_type = OutputType::Grpc;
        assert!(!oc.includes_kafka());
        assert!(oc.includes_grpc());

        oc.output_type = OutputType::Both;
        assert!(oc.includes_kafka());
        assert!(oc.includes_grpc());
    }

    /// A value that names no transport would build no output and drop every
    /// record, so the config does not load.
    #[test]
    fn an_output_type_that_names_no_transport_is_refused_naming_the_accepted_values() {
        for bad in ["file", "kafak", "Kafka", "\"\""] {
            let err = Config::parse_yaml(&format!("output:\n  type: {bad}\n"), "test")
                .expect_err(bad)
                .to_string();
            assert!(
                err.contains("kafka") && err.contains("grpc") && err.contains("both"),
                "{bad}: {err}"
            );
        }
        for good in ["kafka", "grpc", "both"] {
            Config::parse_yaml(&format!("output:\n  type: {good}\n"), "test").expect(good);
        }
    }

    #[test]
    fn an_output_type_set_by_env_that_names_no_transport_is_refused() {
        with_env(&[("DFE_FETCHER_OUTPUT__TYPE", "file")], || {
            let mut config = Config::default();
            let err = apply_nested_env(&mut config, None).expect_err("file is no transport");
            let err = err.to_string();
            assert!(err.contains("output.type") && err.contains("grpc"), "{err}");
        });
    }

    // =========================================================================
    // 6. Config serialization roundtrip
    // =========================================================================

    #[test]
    fn test_config_yaml_roundtrip() {
        let mut cfg = valid_config();
        cfg.scheduler.default_interval_secs = 180;
        cfg.scheduler.jitter_percent = 15;
        cfg.scheduler.max_concurrent_fetches = 8;
        cfg.kafka.client_id = "roundtrip-test".to_string();
        cfg.kafka.topic_suffix = "_test".to_string();
        cfg.sources.aws.enabled = true;
        cfg.sources.aws.region = "ap-southeast-2".to_string();
        cfg.cursor.default_window_hours = 4;
        cfg.config_reload_secs = 60;

        let yaml = scalo::yaml::to_string(&cfg).expect("serialize to YAML");
        let restored: Config =
            scalo::yaml::from_str(&yaml, "config.yaml", scalo::yaml::Profile::Config)
                .expect("deserialize from YAML");

        assert_eq!(
            restored.scheduler.default_interval_secs,
            cfg.scheduler.default_interval_secs
        );
        assert_eq!(
            restored.scheduler.jitter_percent,
            cfg.scheduler.jitter_percent
        );
        assert_eq!(
            restored.scheduler.max_concurrent_fetches,
            cfg.scheduler.max_concurrent_fetches
        );
        assert_eq!(restored.kafka.client_id, cfg.kafka.client_id);
        assert_eq!(restored.kafka.topic_suffix, cfg.kafka.topic_suffix);
        assert_eq!(restored.kafka.brokers, cfg.kafka.brokers);
        assert_eq!(restored.sources.aws.enabled, cfg.sources.aws.enabled);
        assert_eq!(restored.sources.aws.region, cfg.sources.aws.region);
        assert_eq!(
            restored.cursor.default_window_hours,
            cfg.cursor.default_window_hours
        );
        assert_eq!(restored.config_reload_secs, cfg.config_reload_secs);
    }

    #[test]
    fn test_config_roundtrip_preserves_output_type() {
        let mut cfg = valid_config();
        cfg.output.output_type = OutputType::Grpc;
        cfg.output.grpc = Some(scalo::transport::GrpcConfig {
            endpoint: Some("http://receiver:6000".to_string()),
            ..Default::default()
        });

        let yaml = scalo::yaml::to_string(&cfg).expect("serialize");
        let restored: Config =
            scalo::yaml::from_str(&yaml, "config.yaml", scalo::yaml::Profile::Config)
                .expect("deserialize");
        assert_eq!(restored.output.output_type, OutputType::Grpc);
        assert!(restored.output.includes_grpc());
        assert!(!restored.output.includes_kafka());
    }

    // =========================================================================
    // Multi-endpoint (GA 2.2) connection model
    // =========================================================================

    #[test]
    fn test_resolved_no_connections_is_single_implicit() {
        let mut cfg = AwsSourceConfig::default();
        cfg.region = "sa-east-1".to_string();
        cfg.interval_secs = Some(120);

        let resolved = cfg.resolved("aws");
        assert_eq!(
            resolved.len(),
            1,
            "no connections => one implicit connection"
        );
        assert_eq!(
            resolved[0].id, "aws",
            "implicit id defaults to the type name"
        );
        assert_eq!(resolved[0].config.region, "sa-east-1");
        assert_eq!(resolved[0].interval_secs, Some(120));
        assert!(resolved[0].config.connections.is_empty());
    }

    #[test]
    fn test_resolved_multi_overlays_connection_fields() {
        let mut cfg = AwsSourceConfig::default();
        cfg.enabled = true;
        cfg.region = "us-east-1".to_string();
        cfg.topic = "aws".to_string();
        cfg.services = vec![AwsService {
            name: "cloudtrail".to_string(),
            config: HashMap::new(),
        }];
        cfg.connections = vec![
            AwsConnection {
                id: "acct-a".to_string(),
                region: Some("eu-west-1".to_string()),
                credential_secret: Some("vault:kv/data/a:creds".into()),
                ..Default::default()
            },
            AwsConnection {
                id: "acct-b".to_string(),
                region: Some("ap-southeast-2".to_string()),
                interval_secs: Some(60),
                ..Default::default()
            },
        ];

        let resolved = cfg.resolved("aws");
        assert_eq!(resolved.len(), 2);

        // Connection A: id + per-connection region/credential overlaid.
        assert_eq!(resolved[0].id, "acct-a");
        assert_eq!(resolved[0].config.region, "eu-west-1");
        assert_eq!(
            resolved[0].config.credential_secret,
            Some("vault:kv/data/a:creds".into())
        );
        // Shared type-level fields are preserved on every connection.
        assert_eq!(resolved[0].config.topic, "aws");
        assert_eq!(resolved[0].config.services.len(), 1);
        // The runtime config never re-reads the connections list.
        assert!(resolved[0].config.connections.is_empty());

        // Connection B: region overlaid, credential inherits (None), interval set.
        assert_eq!(resolved[1].id, "acct-b");
        assert_eq!(resolved[1].config.region, "ap-southeast-2");
        assert_eq!(resolved[1].config.credential_secret, None);
        assert_eq!(resolved[1].interval_secs, Some(60));
    }

    #[test]
    fn test_resolved_interval_precedence() {
        let mut cfg = AwsSourceConfig::default();
        cfg.interval_secs = Some(300);
        cfg.connections = vec![
            AwsConnection {
                id: "a".to_string(),
                interval_secs: Some(60),
                ..Default::default()
            },
            AwsConnection {
                id: "b".to_string(),
                interval_secs: None,
                ..Default::default()
            },
        ];

        let resolved = cfg.resolved("aws");
        assert_eq!(resolved[0].interval_secs, Some(60), "per-connection wins");
        assert_eq!(
            resolved[1].interval_secs,
            Some(300),
            "unset connection inherits the type-level interval"
        );
    }

    #[test]
    fn test_resolved_okta_use_ssws_bool_override() {
        let mut cfg = OktaSourceConfig::default(); // use_ssws_header default true
        cfg.connections = vec![
            OktaConnection {
                id: "t1".to_string(),
                tenant_url: Some("https://a.okta.com".to_string()),
                use_ssws_header: Some(false),
                ..Default::default()
            },
            OktaConnection {
                id: "t2".to_string(),
                ..Default::default()
            },
        ];

        let resolved = cfg.resolved("okta");
        assert!(
            !resolved[0].config.use_ssws_header,
            "explicit false overlaid"
        );
        assert_eq!(
            resolved[0].config.tenant_url.as_deref(),
            Some("https://a.okta.com")
        );
        assert!(
            resolved[1].config.use_ssws_header,
            "unset connection inherits the type-level default (true)"
        );
    }

    #[test]
    fn test_validate_rejects_empty_connection_id() {
        let mut cfg = valid_config();
        cfg.sources.aws.enabled = true;
        cfg.sources.aws.connections = vec![AwsConnection {
            id: String::new(),
            ..Default::default()
        }];
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("non-empty 'id'"), "{err}");
    }

    #[test]
    fn test_validate_rejects_duplicate_connection_id() {
        let mut cfg = valid_config();
        cfg.sources.aws.enabled = true;
        cfg.sources.aws.connections = vec![
            AwsConnection {
                id: "dup".to_string(),
                ..Default::default()
            },
            AwsConnection {
                id: "dup".to_string(),
                ..Default::default()
            },
        ];
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("duplicate connection id"), "{err}");
    }

    /// A connection id is the middle of every cursor key it owns
    /// (`<instance>.<id>` and `<instance>.<id>.<unit>`), and the store
    /// compares keys without case. Two sources whose ids meet there would
    /// read and advance each other's windows, so the ids are checked across
    /// every source: the same id in two types, two ids differing only in
    /// case, and an id that is another's dotted prefix are refused.
    #[test]
    fn connection_ids_are_unique_across_every_source_as_cursor_keys() {
        fn with(aws: &[&str], okta: &[&str]) -> Config {
            let mut cfg = valid_config();
            cfg.sources.aws.enabled = !aws.is_empty();
            cfg.sources.aws.connections = aws
                .iter()
                .map(|id| AwsConnection {
                    id: (*id).to_owned(),
                    credential_secret: Some(format!("vault:kv/data/{id}:credentials").into()),
                    ..Default::default()
                })
                .collect();
            cfg.sources.okta.enabled = !okta.is_empty();
            cfg.sources.okta.tenant_url = Some("https://example.okta.com".to_string());
            cfg.sources.okta.services = vec![OktaService {
                name: "system_log".to_string(),
                config: HashMap::new(),
            }];
            cfg.sources.okta.token = Some("vault:kv/data/okta:token".into());
            cfg.sources.okta.connections = okta
                .iter()
                .map(|id| OktaConnection {
                    id: (*id).to_owned(),
                    ..Default::default()
                })
                .collect();
            cfg.instance_id = Some("inst".into());
            cfg
        }
        for (aws, okta, refused) in [
            (&["acme"][..], &["acme"][..], Some("acme")),
            (&["Acme", "acme"][..], &[][..], Some("acme")),
            (&["acme"][..], &["ACME"][..], Some("acme")),
            (&["acme", "acme.events"][..], &[][..], Some("acme.events")),
            (&["acme.events"][..], &["acme"][..], Some("acme.events")),
            (&["acme-a", "acme.b"][..], &["acme-b"][..], None),
        ] {
            let result = with(aws, okta).validate();
            match refused {
                None => assert!(result.is_ok(), "{aws:?} {okta:?}: {result:?}"),
                Some(id) => {
                    let err = result
                        .expect_err(&format!("{aws:?} {okta:?} share a cursor key"))
                        .to_string();
                    assert!(err.contains(id) && err.contains("cursor key"), "{err}");
                }
            }
        }
    }

    #[test]
    fn test_validate_accepts_unique_connection_ids() {
        let mut cfg = valid_config();
        cfg.sources.aws.enabled = true;
        cfg.sources.aws.connections = vec![
            AwsConnection {
                id: "acct-a".to_string(),
                credential_secret: Some("vault:kv/data/aws-a:credentials".into()),
                ..Default::default()
            },
            AwsConnection {
                id: "acct-b".to_string(),
                credential_secret: Some("vault:kv/data/aws-b:credentials".into()),
                ..Default::default()
            },
        ];
        assert!(cfg.validate().is_ok(), "{:?}", cfg.validate());
    }

    #[test]
    fn test_validate_ignores_disabled_type_connection_ids() {
        let mut cfg = valid_config();
        cfg.sources.okta.enabled = false;
        cfg.sources.okta.connections = vec![
            OktaConnection {
                id: "dup".to_string(),
                ..Default::default()
            },
            OktaConnection {
                id: "dup".to_string(),
                ..Default::default()
            },
        ];
        assert!(
            cfg.validate().is_ok(),
            "a disabled type never spawns, so its connection ids are not validated"
        );
    }

    #[test]
    fn test_connections_yaml_roundtrip() {
        let yaml = r#"
sources:
  aws:
    enabled: true
    topic: aws
    services:
      - name: cloudtrail
    connections:
      - id: acct-123
        region: us-east-1
        credential_secret: "vault:kv/data/aws-123:creds"
      - id: acct-456
        region: eu-west-1
        credential_secret: "vault:kv/data/aws-456:creds"
"#;
        let cfg: Config = scalo::yaml::from_str(yaml, "config.yaml", scalo::yaml::Profile::Config)
            .expect("parse connections");
        assert_eq!(cfg.sources.aws.connections.len(), 2);
        assert_eq!(cfg.sources.aws.connections[0].id, "acct-123");
        assert_eq!(
            cfg.sources.aws.connections[0].region.as_deref(),
            Some("us-east-1")
        );

        let resolved = cfg.sources.aws.resolved("aws");
        assert_eq!(resolved.len(), 2);
        assert_eq!(resolved[1].config.region, "eu-west-1");
        // All connections of a group share the one type-level topic (C2).
        assert_eq!(resolved[0].config.topic, "aws");
        assert_eq!(resolved[1].config.topic, "aws");
    }

    /// Every `credential_secret` and `private_key_secret` takes a secret
    /// reference. Anything else in one is refused on a disabled block too, by
    /// the key's path and never its value, and neither `Debug` nor `Serialize`
    /// prints what the key holds.
    #[test]
    fn a_literal_in_a_secret_reference_key_is_refused_by_its_path() {
        const LITERAL: &str = "hunter2-literal";
        let block = |name: &str, key: &str| {
            (
                format!("sources.{name}.{key}"),
                format!("sources:\n  {name}:\n    {key}: SPEC\n"),
            )
        };
        let connection = |name: &str, key: &str| {
            (
                format!("sources.{name}.connections[1].{key}"),
                format!(
                    "sources:\n  {name}:\n    connections:\n      - id: a\n      - id: b\n        {key}: SPEC\n"
                ),
            )
        };
        let mut cases = vec![
            block("gcp_pubsub", "credential_secret"),
            block("salesforce", "private_key_secret"),
            connection("salesforce", "private_key_secret"),
            (
                "sources.object_store.backends[0].credential_secret".to_owned(),
                "sources:\n  object_store:\n    backends:\n      - provider: s3\n        region: ap-southeast-2\n        buckets: []\n        credential_secret: SPEC\n"
                    .to_owned(),
            ),
        ];
        for name in [
            "aws",
            "azure",
            "m365",
            "gcp",
            "github",
            "okta",
            "cloudflare",
            "onepassword",
            "crowdstrike",
            "slack",
            "bitwarden",
            "duo",
            "google_workspace",
            "salesforce",
        ] {
            cases.push(block(name, "credential_secret"));
            cases.push(connection(name, "credential_secret"));
        }

        for (path, yaml) in cases {
            for allowed in [
                "env:FETCHER_KEY",
                "vault:kv/data/a:key",
                "file:/run/key",
                "\"\"",
            ] {
                from_yaml(&yaml.replace("SPEC", allowed))
                    .validate()
                    .unwrap_or_else(|e| panic!("{path}: {allowed}: {e}"));
            }
            for refused in [LITERAL, "Vault:kv/data/a:hunter2-literal"] {
                let cfg = from_yaml(&yaml.replace("SPEC", refused));
                let err = cfg.validate().expect_err(&path).to_string();
                assert!(err.contains(&format!("{path}: ")), "{path}: {err}");
                assert!(!err.contains(LITERAL), "{path}: {err}");
                assert!(!format!("{cfg:?}").contains(LITERAL), "{path}: Debug");
                assert!(
                    !serde_json::to_string(&cfg).unwrap().contains(LITERAL),
                    "{path}: Serialize"
                );
            }
        }
    }

    /// A CA, client certificate or pin under `kafka.tls` with `enabled` left out
    /// is refused, naming both settings, unless `output.kafka` replaces the section.
    #[test]
    fn kafka_tls_material_with_enabled_left_out_is_refused() {
        let validate = |yaml: &str| from_yaml(yaml).validate().map_err(|e| e.to_string());
        for (field, value) in [
            ("ca_paths", "[/certs/ca.pem]"),
            ("client_cert_path", "/certs/tls.crt"),
            ("client_key_path", "/certs/tls.key"),
            (
                "pin_sha256",
                "[AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=]",
            ),
        ] {
            let yaml = format!("kafka: {{ tls: {{ {field}: {value} }} }}");
            let err = validate(&yaml).expect_err(&yaml);
            assert!(
                err.contains(&format!("kafka.tls.{field}")) && err.contains("kafka.tls.enabled"),
                "{yaml}: {err}"
            );
            for said in [true, false] {
                let yaml = format!("kafka: {{ tls: {{ enabled: {said}, {field}: {value} }} }}");
                assert_eq!(validate(&yaml), Ok(()), "{yaml}");
            }
        }
        for unused in [
            "kafka: { tls: { trust: bundle } }",
            "{ kafka: { tls: { ca_paths: [/certs/ca.pem] } }, output: { kafka: { brokers: [b:9092] } } }",
        ] {
            assert_eq!(validate(unused), Ok(()), "{unused}");
        }
    }

    /// A key pasted where a path belongs fails the load in every client TLS
    /// section, a disabled store's included, and the error never prints it.
    #[test]
    fn pem_text_in_a_tls_path_field_fails_the_load_without_its_value() {
        let key = r#"{ client_key_path: "-----BEGIN PRIVATE KEY-----\nMIIsecret\n" }"#;
        for (yaml, want) in [
            (format!("rest_client: {{ tls: {key} }}"), "rest_client.tls"),
            (format!("kafka: {{ tls: {key} }}"), "kafka.tls"),
            (
                format!("output: {{ kafka: {{ tls: {key} }} }}"),
                "output.kafka.tls",
            ),
            (
                format!("output: {{ grpc: {{ tls: {key} }} }}"),
                "output.grpc.tls",
            ),
            (
                format!("output: {{ destinations: {{ a: {{ grpc: {{ tls: {key} }} }} }} }}"),
                "output.destinations.a.grpc.tls",
            ),
            (
                format!(
                    "output: {{ destinations: {{ a: {{ kafka: {{ config: {{ tls: {key} }} }} }} }} }}"
                ),
                "output.destinations.a.kafka.config.tls",
            ),
            (
                format!(
                    "sources: {{ db: {{ ch: {{ enabled: false, engine: clickhouse, \
                     connection_string: 'https://ch.example', topic: t, tls: {key} }} }} }}"
                ),
                "sources.db.ch.tls",
            ),
            (
                format!(
                    "extractors: {{ vector: {{ listen_tls: {} }} }}",
                    key.replace("client_key_path", "key_file")
                ),
                "extractors.vector.listen_tls",
            ),
        ] {
            let err = Config::parse_yaml(&yaml, "config.yaml")
                .expect_err(want)
                .to_string();
            assert!(err.contains("it takes a file path"), "{want}: {err}");
            assert!(
                !err.contains("MIIsecret"),
                "{want}: the value is printed: {err}"
            );
        }
    }
}

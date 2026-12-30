// Project:   dfe-fetcher
// File:      crates/fetcher/src/metrics/mod.rs
// Purpose:   Prometheus metrics for fetch operations
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Prometheus metrics for dfe-fetcher.
//!
//! Exposes counters and gauges for monitoring fetch operations,
//! source health, and delivery to Kafka.
//!
//! Every series is emitted through the `metrics` crate, so scalo's
//! [`MetricsManager`] renders it. The few atomics in [`Metrics`] are the running
//! counts a derived gauge or a rate window computes from: the fetch pressure,
//! the throttle ratio and the two per-second rates.
//!
//! [`Metrics::with_dfe()`] describes the fetcher's series and registers scalo
//! [`ServiceMetrics`], through which the standard DFE series are emitted.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use dfe_fetcher_core::metric_names as fw;
use scalo::metrics::{MetricsManager, ServiceMetrics};
use scalo::scaling::RateWindow;

use crate::signed_files::series;

/// What became of extractor records that were not delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExtractorFailure {
    /// The sender was answered to re-send them.
    Retry,
    /// Nothing can re-send them: they are lost.
    Dropped,
}

impl ExtractorFailure {
    /// The `outcome` label value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Retry => "retry",
            Self::Dropped => "dropped",
        }
    }
}

/// Why a dead letter was dropped: the `reason` label of
/// `pipeline_dead_letters_dropped_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DroppedDeadLetter {
    /// An output refused the record itself (its size or format, or an
    /// outbound `dlq` filter) and would refuse it again.
    TransportRefused,
    /// The row is over `max_record_bytes`, scalo's `too_large`.
    TooLarge,
    /// The row holds JSON the fetcher could not stamp with its org, for the
    /// reason its [`dfe_fetcher_core::batch::Refusal`] gives.
    Unstampable,
}

impl DroppedDeadLetter {
    /// The `reason` label value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TransportRefused => "transport_refused",
            Self::TooLarge => "too_large",
            Self::Unstampable => "unstampable",
        }
    }
}

/// The kind of each framework series, for registration and for the test that
/// keeps this list equal to the core's name list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Counter,
    Gauge,
    Histogram,
}

/// Every framework metric, its kind and its help text.
const FRAMEWORK_METRICS: &[(&str, Kind, &str)] = &[
    (
        fw::API_DURATION_SECONDS,
        Kind::Histogram,
        "Per-API-call latency by source",
    ),
    (
        fw::API_ERRORS_TOTAL,
        Kind::Counter,
        "API errors by source and typed code",
    ),
    (
        fw::PAGES_FETCHED_TOTAL,
        Kind::Counter,
        "Pages requested by source",
    ),
    (
        fw::PAGES_TRUNCATED_TOTAL,
        Kind::Counter,
        "Reads cut at max_pages or max_items with more to fetch, by source and unit",
    ),
    (
        fw::MANIFEST_ITEMS_SKIPPED_TOTAL,
        Kind::Counter,
        "Manifest items past max_items that were not fetched, by source and unit",
    ),
    (
        fw::LOOKUPS_REFUSED_TOTAL,
        Kind::Counter,
        "Lookups passed over because the provider refused them, by source and unit",
    ),
    (
        fw::OBJECT_KEYS_REFUSED_TOTAL,
        Kind::Counter,
        "Listed object keys not read because of a . or .. segment, by source and unit",
    ),
    (
        fw::WINDOWS_NARROWED_TOTAL,
        Kind::Counter,
        "Event windows split in two because a unit hit max_pages or max_items inside them, by source and unit",
    ),
    (
        fw::WINDOW_EXPIRED_SECONDS,
        Kind::Histogram,
        "Span a unit skipped because its provider no longer serves records that old, by source and unit",
    ),
    (
        fw::TAIL_PAGES_FULL_TOTAL,
        Kind::Counter,
        "Database tail pages that came back full, by source and unit",
    ),
    (
        fw::RECORDS_FETCHED_TOTAL,
        Kind::Counter,
        "Rows yielded by the shape before the filter, by source",
    ),
    (
        fw::BYTES_FETCHED_TOTAL,
        Kind::Counter,
        "Response body bytes read by source",
    ),
    (
        fw::RECORDS_FILTERED_TOTAL,
        Kind::Counter,
        "Rows the compiled filter dropped, by source",
    ),
    (
        fw::ACCUMULATE_FLUSHES_TOTAL,
        Kind::Counter,
        "Batch flushes by source and trigger",
    ),
    (
        fw::ACCUMULATE_BATCH_ROWS,
        Kind::Histogram,
        "Rows per flushed batch by source",
    ),
    (
        fw::ACCUMULATE_BATCH_BYTES,
        Kind::Histogram,
        "Bytes per flushed batch by source",
    ),
    (
        fw::ACCUMULATE_PENDING_BYTES,
        Kind::Gauge,
        "Bytes buffered and leased right now, by source",
    ),
    (
        fw::SNAPSHOT_ROWS_TOTAL,
        Kind::Counter,
        "Dump rows emitted by store",
    ),
    (
        fw::SNAPSHOT_ROWS_OVERSIZE_TOTAL,
        Kind::Counter,
        "Dump rows replaced by an oversize stub, by store",
    ),
    (
        fw::SNAPSHOTS_TOTAL,
        Kind::Counter,
        "Dumps by store and status",
    ),
    (
        fw::AUTOPARSE_HITS_TOTAL,
        Kind::Counter,
        "Lines autoparse turned into fields, by source and format",
    ),
    (
        fw::AUTOPARSE_MISSES_TOTAL,
        Kind::Counter,
        "Lines autoparse left as they came, by source",
    ),
];

/// Describe every framework series with the global recorder.
fn describe_framework_metrics() {
    for (name, kind, help) in FRAMEWORK_METRICS {
        match kind {
            Kind::Counter => metrics::describe_counter!(*name, *help),
            Kind::Gauge => metrics::describe_gauge!(*name, *help),
            Kind::Histogram => metrics::describe_histogram!(*name, *help),
        }
    }
}

/// Metrics collector for dfe-fetcher.
///
/// Emits through the `metrics` macros, and through scalo [`ServiceMetrics`]
/// for the standard DFE series once [`Metrics::with_dfe`] has registered it.
pub struct Metrics {
    /// scalo's standard series, present once registered.
    dfe: Option<ServiceMetrics>,

    /// In-flight fetches, the numerator of `fetch_pressure_ratio`.
    active_fetches: AtomicU64,
    /// Configured concurrent-fetch cap (the scheduler semaphore size), the
    /// denominator of `fetch_pressure_ratio`. 0 = unset (signal contributes 0).
    concurrency_cap: AtomicU64,
    /// Cumulative throttle/rate-limit API errors (HTTP 429 + AWS SlowDown).
    throttle_errors_total: AtomicU64,
    /// Cumulative attempted fetch cycles (success + error): the throttle-ratio
    /// denominator and the counter the fetch rate window reads.
    fetch_attempts_total: AtomicU64,
    /// Cumulative records fetched: the counter the records-per-second window reads.
    records_fetched: AtomicU64,

    /// Fetch cycles per second (scalo `RateWindow` has an internal `RwLock`).
    rate_window: RateWindow,
    /// Records-per-second rate window (EPS -- events per second).
    records_rate_window: RateWindow,
}

impl Metrics {
    /// Create a metrics collector without scalo [`ServiceMetrics`].
    ///
    /// Series the fetcher emits itself still go through the `metrics` macros,
    /// and reach whichever recorder is installed (none, in most tests).
    pub fn new() -> Self {
        Self {
            dfe: None,
            active_fetches: AtomicU64::new(0),
            concurrency_cap: AtomicU64::new(0),
            throttle_errors_total: AtomicU64::new(0),
            fetch_attempts_total: AtomicU64::new(0),
            records_fetched: AtomicU64::new(0),
            rate_window: RateWindow::new(Duration::from_mins(1)),
            records_rate_window: RateWindow::new(Duration::from_mins(1)),
        }
    }

    /// Create a metrics collector with scalo [`ServiceMetrics`] registered.
    ///
    /// Registers standard DFE metric descriptions **and** fetcher-specific
    /// metric descriptions with the global `metrics` recorder. Use in
    /// production where [`MetricsManager`]
    /// is (or will be) installed.
    pub fn with_dfe(manager: &MetricsManager) -> Self {
        // Register fetcher-specific metrics with the global recorder.
        // These are NOT part of ServiceMetrics (which covers standard DFE metrics
        // shared across receiver/loader/engine) -- they are fetcher-only.
        metrics::describe_counter!(
            "dfe_fetcher_fetches_total",
            "Fetch operations by source and status"
        );
        metrics::describe_counter!("dfe_fetcher_bytes_received_total", "Total bytes received");
        metrics::describe_gauge!(
            "dfe_fetcher_fetch_pressure_ratio",
            "Self-normalised fetch backlog: active_fetches / concurrency_cap (0-1)"
        );
        metrics::describe_gauge!(
            "dfe_fetcher_throttle_ratio",
            "Self-normalised upstream throttle rate: throttle_errors / fetch_attempts (0-1)"
        );
        metrics::describe_counter!(
            "dfe_fetcher_extractor_runs_total",
            "Extractor runs by name and status (success or error)"
        );
        metrics::describe_counter!(
            "dfe_fetcher_extractor_forced_kills_total",
            "Container clients killed before they exited, by name"
        );
        metrics::describe_counter!(
            "dfe_fetcher_extractor_records_total",
            "Total records from extractors"
        );
        metrics::describe_counter!(
            "dfe_fetcher_extractor_restart_exhausted_total",
            "Extractor restart retries exhausted"
        );
        metrics::describe_counter!("dfe_fetcher_cursor_writes_total", "Cursor state writes");
        metrics::describe_counter!(
            "dfe_fetcher_reserved_key_rewrites_total",
            "Records rebuilt because they carried a key the fetcher writes"
        );
        metrics::describe_counter!(
            "dfe_fetcher_cursor_write_failures_total",
            "Cursor state write failures"
        );
        metrics::describe_counter!(
            "dfe_fetcher_cursor_cold_start_total",
            "Ticks that found no cursor stored, or no cursor store, by source"
        );
        metrics::describe_counter!(
            "dfe_fetcher_cursor_read_failures_total",
            "Failed reads of a cursor or a unit checkpoint, by source"
        );
        metrics::describe_counter!(
            "dfe_fetcher_extractor_records_failed_total",
            "Extractor records not delivered, by extractor and outcome (retry or dropped)"
        );
        metrics::describe_gauge!(
            "dfe_fetcher_active_fetches",
            "Current active fetch operations"
        );
        metrics::describe_gauge!("dfe_fetcher_memory_used_bytes", "Current memory usage");
        metrics::describe_gauge!("dfe_fetcher_memory_limit_bytes", "Memory limit");
        metrics::describe_gauge!("dfe_fetcher_fetch_rate", "Current fetch rate");
        metrics::describe_histogram!(
            "dfe_fetcher_fetch_duration_seconds",
            metrics::Unit::Seconds,
            "Time per fetch cycle"
        );
        metrics::describe_gauge!(
            "dfe_fetcher_cursor_age_seconds",
            "Seconds since the point the source's furthest-behind unit has read to"
        );
        metrics::describe_counter!(
            "dfe_fetcher_ingest_requests_total",
            "Ingest HTTP requests by status"
        );
        metrics::describe_histogram!(
            "dfe_fetcher_ingest_duration_seconds",
            metrics::Unit::Seconds,
            "Ingest request processing latency"
        );
        metrics::describe_histogram!(
            "dfe_fetcher_transport_send_duration_seconds",
            metrics::Unit::Seconds,
            "Per-transport send latency (Kafka, gRPC)"
        );
        metrics::describe_gauge!(
            "dfe_fetcher_events_per_second",
            "Current records-per-second throughput (EPS)"
        );
        metrics::describe_counter!(
            crate::emit::USAGE_INGESTED_BYTES_TOTAL,
            metrics::Unit::Bytes,
            "Bytes of the records the outputs accepted, as fetched before the fetcher stamped them, by org_id. The records of a site's signed file count again when the file is read again"
        );
        metrics::describe_counter!(
            "rules_hits_total",
            "Records each output route matched, by rule_set (output.routes) and rule (route-<n>)"
        );
        metrics::describe_counter!(
            series::DELIVERED,
            "Records of a site's signed files delivered, by site. A file read again counts again"
        );
        metrics::describe_counter!(
            series::DEAD_LETTERED,
            "Records of a site's signed files in the dead-letter queue, by site and reason. A file read again counts again"
        );
        metrics::describe_gauge!(
            series::LAST_FINISHED,
            metrics::Unit::Seconds,
            "When a site's last signed file was finished, by site. A site that sends only files never contacts dfe-receiver, so an alert on such a site reads this. 0 after a restart until a file is finished, NaN once the site is out of the config"
        );
        describe_framework_metrics();

        Self {
            dfe: Some(ServiceMetrics::register(manager)),
            ..Self::new()
        }
    }

    // ==========================================================================
    // Fetch counters
    // ==========================================================================

    /// Count a successful fetch for a named source.
    ///
    /// Emits `dfe_fetcher_fetches_total{source="..",status="success"}` and feeds
    /// the fetch rate window.
    #[inline]
    pub fn inc_fetches_success_for(&self, source: &str) {
        let attempts = self.fetch_attempts_total.fetch_add(1, Ordering::Relaxed) + 1;
        self.rate_window.record(attempts);
        metrics::counter!(
            "dfe_fetcher_fetches_total",
            "source" => source.to_string(),
            "status" => "success"
        )
        .increment(1);
    }

    /// Count a failed fetch for a named source.
    ///
    /// Emits `dfe_fetcher_fetches_total{source="..",status="error"}`.
    #[inline]
    pub fn inc_fetches_error_for(&self, source: &str) {
        self.fetch_attempts_total.fetch_add(1, Ordering::Relaxed);
        metrics::counter!(
            "dfe_fetcher_fetches_total",
            "source" => source.to_string(),
            "status" => "error"
        )
        .increment(1);
    }

    /// Count a failed tick toward the `throttle_ratio` scaling signal when its
    /// `code` is "throttle" (HTTP 429, AWS SlowDown, a declared rate limit).
    ///
    /// Throttling is the signal to scale OUT on, spreading the upstream quota
    /// over more pods, so it is kept apart from a client error like a 401. The
    /// `dfe_fetcher_api_errors_total` series is counted by the driver, once per
    /// failed unit.
    #[inline]
    pub fn count_failed_tick(&self, code: &str) {
        if code == "throttle" {
            self.throttle_errors_total.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Set the configured concurrent-fetch cap (scheduler semaphore size).
    /// Denominator of the self-normalised `fetch_pressure` scaling signal.
    #[inline]
    pub fn set_concurrency_cap(&self, cap: usize) {
        self.concurrency_cap.store(cap as u64, Ordering::Relaxed);
    }

    /// Self-normalised fetch-pressure signal in `[0, 1]`: in-flight fetches over
    /// the concurrency cap. Needs NO per-env target -- 1.0 means the fetch
    /// semaphore is saturated (pod is fetch-bound, scale out helps). Returns 0
    /// when the cap is unset.
    #[must_use]
    pub fn fetch_pressure_ratio(&self) -> f64 {
        let cap = self.concurrency_cap.load(Ordering::Relaxed);
        if cap == 0 {
            return 0.0;
        }
        let active = self.active_fetches.load(Ordering::Relaxed);
        (active as f64 / cap as f64).min(1.0)
    }

    /// Self-normalised throttle signal in `[0, 1]`: cumulative throttle/429
    /// errors over cumulative fetch attempts. Needs NO per-env target -- 1.0
    /// means every fetch is being rate-limited upstream (spread the quota over
    /// more pods). Returns 0 before any fetch attempt.
    #[must_use]
    pub fn throttle_ratio(&self) -> f64 {
        let attempts = self.fetch_attempts_total.load(Ordering::Relaxed);
        if attempts == 0 {
            return 0.0;
        }
        let throttled = self.throttle_errors_total.load(Ordering::Relaxed);
        (throttled as f64 / attempts as f64).min(1.0)
    }

    /// Add records fetched. Also updates the records-per-second rate window (EPS).
    #[inline]
    pub fn add_records_fetched(&self, count: u64) {
        let total = self.records_fetched.fetch_add(count, Ordering::Relaxed) + count;
        self.records_rate_window.record(total);
        if let Some(ref dfe) = self.dfe {
            dfe.records_received(count);
        }
    }

    /// Get the current events per second (records/sec) rate.
    pub fn events_per_second(&self) -> f64 {
        self.records_rate_window.rate_per_second()
    }

    /// Add bytes fetched.
    #[inline]
    pub fn add_bytes_fetched(&self, bytes: u64) {
        metrics::counter!("dfe_fetcher_bytes_received_total").increment(bytes);
    }

    // ==========================================================================
    // Delivery counters
    // ==========================================================================

    /// Increment DLQ messages counter.
    #[inline]
    pub fn inc_messages_dlq(&self) {
        if let Some(ref dfe) = self.dfe {
            dfe.records_dlq(1);
        }
    }

    // ==========================================================================
    // Extractor counters
    // ==========================================================================

    /// Add records from extractors.
    #[inline]
    pub fn add_extractor_records(&self, count: u64) {
        metrics::counter!("dfe_fetcher_extractor_records_total").increment(count);
    }

    /// Count one extractor run under its name and status (`success` or `error`).
    ///
    /// Emits `dfe_fetcher_extractor_runs_total{name="..",status=".."}`.
    #[inline]
    pub fn inc_extractor_run_for(&self, name: &str, status: &str) {
        metrics::counter!(
            "dfe_fetcher_extractor_runs_total",
            "name" => name.to_string(),
            "status" => status.to_string()
        )
        .increment(1);
    }

    /// Count one container client killed before it exited.
    #[inline]
    pub fn inc_extractor_forced_kill(&self, name: &str) {
        metrics::counter!("dfe_fetcher_extractor_forced_kills_total", "name" => name.to_string())
            .increment(1);
    }

    // ==========================================================================
    // Ingest metrics
    // ==========================================================================

    /// Increment ingest request counter with a status label.
    #[inline]
    pub fn inc_ingest_request(&self, status: &str) {
        metrics::counter!(
            "dfe_fetcher_ingest_requests_total",
            "status" => status.to_string()
        )
        .increment(1);
    }

    /// Record ingest request processing latency.
    #[inline]
    pub fn record_ingest_duration(&self, duration: std::time::Duration) {
        metrics::histogram!("dfe_fetcher_ingest_duration_seconds").record(duration.as_secs_f64());
    }

    // ==========================================================================
    // Backpressure / transport health
    // ==========================================================================

    /// Increment transport backpressure events.
    #[inline]
    pub fn inc_transport_backpressured(&self) {
        if let Some(ref dfe) = self.dfe {
            dfe.transport_backpressured("output", 1);
        }
    }

    /// Set the transport health gauge: 1 when every default output transport
    /// is healthy, 0 when any is down.
    #[inline]
    pub fn set_transport_healthy(&self, healthy: bool) {
        if let Some(ref dfe) = self.dfe {
            dfe.transport_healthy("output", healthy);
        }
    }

    // ==========================================================================
    // Filtering / extractor lifecycle
    // ==========================================================================

    /// Increment records filtered counter.
    #[inline]
    pub fn inc_records_filtered(&self) {
        if let Some(ref dfe) = self.dfe {
            dfe.records_filtered(1);
        }
    }

    /// Increment extractor restart exhausted counter.
    #[inline]
    pub fn inc_extractor_restart_exhausted(&self) {
        metrics::counter!("dfe_fetcher_extractor_restart_exhausted_total").increment(1);
    }

    /// Increment cursor writes counter.
    #[inline]
    pub fn inc_cursor_writes(&self) {
        metrics::counter!("dfe_fetcher_cursor_writes_total").increment(1);
    }

    /// Increment cursor write failures counter.
    #[inline]
    pub fn inc_cursor_write_failures(&self) {
        metrics::counter!("dfe_fetcher_cursor_write_failures_total").increment(1);
    }

    /// Count a tick that found no cursor stored, or no store at all.
    ///
    /// Emits `dfe_fetcher_cursor_cold_start_total{source}` on every miss: an
    /// empty store cannot tell a new source from a lost cursor, so an alert
    /// on a source that has run before is how a lost cursor is noticed.
    #[inline]
    pub fn inc_cursor_cold_start(&self, source: &str) {
        metrics::counter!(
            "dfe_fetcher_cursor_cold_start_total",
            "source" => source.to_string()
        )
        .increment(1);
    }

    /// Count a failed read of a source's cursor or of a unit's checkpoint.
    ///
    /// Emits `dfe_fetcher_cursor_read_failures_total{source}`: the store
    /// failed while the process runs, so unlike a cold start it is a fault.
    #[inline]
    pub fn inc_cursor_read_failure(&self, source: &str) {
        metrics::counter!(
            "dfe_fetcher_cursor_read_failures_total",
            "source" => source.to_string()
        )
        .increment(1);
    }

    /// Count records an extractor took in but could not deliver.
    ///
    /// Emits `dfe_fetcher_extractor_records_failed_total{extractor, outcome}`:
    /// `retry` when the sender was answered to re-send them, `dropped` when
    /// nothing can re-send them (a container's stdout).
    #[inline]
    pub fn add_extractor_records_failed(
        &self,
        extractor: &'static str,
        outcome: ExtractorFailure,
        count: u64,
    ) {
        metrics::counter!(
            "dfe_fetcher_extractor_records_failed_total",
            "extractor" => extractor,
            "outcome" => outcome.as_str()
        )
        .increment(count);
    }

    /// Count dead letters dropped with nowhere to go: no DLQ, or a disabled
    /// one.
    ///
    /// Emits `pipeline_dead_letters_dropped_total{reason}`, the series scalo's
    /// run loops count their own dropped dead letters in. `reason` is a
    /// [`DroppedDeadLetter`] label, or scalo's own for a refusal it named.
    #[inline]
    pub fn add_dead_letters_dropped(&self, reason: &'static str, count: u64) {
        metrics::counter!("pipeline_dead_letters_dropped_total", "reason" => reason)
            .increment(count);
    }

    // ==========================================================================
    // Pipeline / delivery
    // ==========================================================================

    /// Increment records delivered counter.
    #[inline]
    pub fn inc_records_delivered(&self) {
        if let Some(ref dfe) = self.dfe {
            dfe.records_delivered(1);
        }
    }

    /// Add records that made it through processing (enrichment) and went on to the output.
    ///
    /// ServiceMetrics has no processed counter, so this counts the bare
    /// `records_processed_total` series scalo registers.
    #[inline]
    pub fn add_records_processed(&self, count: u64) {
        metrics::counter!("records_processed_total").increment(count);
    }

    // ==========================================================================
    // Gauges
    // ==========================================================================

    /// Increment active fetches.
    #[inline]
    pub fn inc_active_fetches(&self) {
        let val = self.active_fetches.fetch_add(1, Ordering::Relaxed) + 1;
        metrics::gauge!("dfe_fetcher_active_fetches").set(val as f64);
    }

    /// Decrement active fetches (saturating -- never wraps below zero).
    #[inline]
    pub fn dec_active_fetches(&self) {
        let _ = self
            .active_fetches
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                Some(v.saturating_sub(1))
            });
        let val = self.active_fetches.load(Ordering::Relaxed);
        metrics::gauge!("dfe_fetcher_active_fetches").set(val as f64);
    }

    /// Set memory usage.
    #[inline]
    pub fn set_memory_usage(&self, used: u64, limit: u64) {
        metrics::gauge!("dfe_fetcher_memory_used_bytes").set(used as f64);
        metrics::gauge!("dfe_fetcher_memory_limit_bytes").set(limit as f64);
    }

    /// Get fetch rate per second.
    pub fn fetch_rate(&self) -> f64 {
        self.rate_window.rate_per_second()
    }

    /// Update the rate and ratio gauges in the metrics recorder.
    ///
    /// Call this periodically (e.g. from the metrics server tick) to keep
    /// `dfe_fetcher_fetch_rate` and the other derived gauges current.
    pub fn update_rate_gauge(&self) {
        metrics::gauge!("dfe_fetcher_fetch_rate").set(self.fetch_rate());
        metrics::gauge!("dfe_fetcher_events_per_second").set(self.events_per_second());
        metrics::gauge!("dfe_fetcher_fetch_pressure_ratio").set(self.fetch_pressure_ratio());
        metrics::gauge!("dfe_fetcher_throttle_ratio").set(self.throttle_ratio());
    }

    /// Record fetch cycle duration.
    #[inline]
    pub fn record_fetch_duration(&self, source: &str, duration: Duration) {
        metrics::histogram!(
            "dfe_fetcher_fetch_duration_seconds",
            "source" => source.to_string()
        )
        .record(duration.as_secs_f64());
    }

    /// Set cursor age for a source.
    #[inline]
    pub fn set_cursor_age(&self, source: &str, age_seconds: f64) {
        metrics::gauge!(
            "dfe_fetcher_cursor_age_seconds",
            "source" => source.to_string()
        )
        .set(age_seconds);
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

/// A recorder one test reads the `metrics` series from.
///
/// It is the test thread's own default recorder, never the global one, so it
/// cannot collide with a test that installs a `MetricsManager`, and no test
/// sees another's series. A `#[tokio::test]` runs on one thread, so what it
/// awaits records here too.
#[cfg(test)]
pub(crate) mod recorded {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    /// A collector with scalo's standard series registered, over an offline
    /// manager that installs no recorder of its own.
    pub(crate) fn observed() -> super::Metrics {
        super::Metrics::with_dfe(&scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline(""),
        ))
    }

    /// Whether `labels` carries every pair in `wanted`.
    pub(crate) fn carries(labels: &[(String, String)], wanted: &[(&str, &str)]) -> bool {
        wanted
            .iter()
            .all(|(k, v)| labels.iter().any(|(lk, lv)| lk == k && lv == v))
    }

    /// One recorded series: its name, its labels, then its value.
    type Series = (String, Vec<(String, String)>, DebugValue);

    /// The recorder a test sets for its thread with [`Recorder::install`].
    pub(crate) struct Recorder(DebuggingRecorder);

    impl Recorder {
        pub(crate) fn new() -> Self {
            Self(DebuggingRecorder::new())
        }

        /// Record this thread's series here until the guard drops.
        pub(crate) fn install(&self) -> metrics::LocalRecorderGuard<'_> {
            metrics::set_default_local_recorder(&self.0)
        }

        /// Every series in one snapshot, which drains what it reads.
        pub(crate) fn snapshot(&self) -> Vec<Series> {
            self.0
                .snapshotter()
                .snapshot()
                .into_vec()
                .into_iter()
                .map(|(key, _, _, value)| {
                    let labels = key
                        .key()
                        .labels()
                        .map(|l| (l.key().to_owned(), l.value().to_owned()))
                        .collect();
                    (key.key().name().to_owned(), labels, value)
                })
                .collect()
        }

        /// Every series named `name` in one snapshot: its labels, then its value.
        fn series(&self, name: &str) -> Vec<(Vec<(String, String)>, DebugValue)> {
            self.snapshot()
                .into_iter()
                .filter(|(found, _, _)| found == name)
                .map(|(_, labels, value)| (labels, value))
                .collect()
        }

        /// Each counter `wanted` names, as [`Recorder::counter`] reads it,
        /// all from one snapshot so reading the first does not drain the rest.
        pub(crate) fn counters(&self, wanted: &[(&str, &[(&str, &str)])]) -> Vec<Option<u64>> {
            let all = self.snapshot();
            wanted
                .iter()
                .map(|(name, labels)| {
                    all.iter().find_map(|(found, carried, value)| match value {
                        DebugValue::Counter(n) if found == name && carries(carried, labels) => {
                            Some(*n)
                        }
                        _ => None,
                    })
                })
                .collect()
        }

        /// The labels of every gauge named `name` set above zero.
        pub(crate) fn raised_gauges(&self, name: &str) -> Vec<Vec<(String, String)>> {
            self.series(name)
                .into_iter()
                .filter_map(|(labels, value)| match value {
                    DebugValue::Gauge(g) if g.0 > 0.0 => Some(labels),
                    _ => None,
                })
                .collect()
        }

        /// Each gauge `wanted` names as it stands, `None` when nothing set it,
        /// all from one snapshot so reading the first does not drain the rest.
        pub(crate) fn gauges(&self, wanted: &[(&str, &[(&str, &str)])]) -> Vec<Option<f64>> {
            let all = self.snapshot();
            wanted
                .iter()
                .map(|(name, labels)| {
                    all.iter().find_map(|(found, carried, value)| match value {
                        DebugValue::Gauge(g) if found == name && carries(carried, labels) => {
                            Some(g.0)
                        }
                        _ => None,
                    })
                })
                .collect()
        }

        /// Whether each histogram named holds a sample, from one snapshot.
        pub(crate) fn histograms(&self, names: &[&str]) -> Vec<bool> {
            let all = self.snapshot();
            names
                .iter()
                .map(|name| {
                    all.iter().any(|(found, _, value)| {
                        found == name
                            && matches!(value, DebugValue::Histogram(samples) if !samples.is_empty())
                    })
                })
                .collect()
        }

        /// The count of counter `name` carrying every pair in `labels` since
        /// the last read, or `None` when nothing recorded it.
        pub(crate) fn counter(&self, name: &str, labels: &[(&str, &str)]) -> Option<u64> {
            self.series(name)
                .into_iter()
                .find_map(|(found, value)| match value {
                    DebugValue::Counter(n) if carries(&found, labels) => Some(n),
                    _ => None,
                })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::recorded::{Recorder, observed};
    use super::*;

    /// A counter's name, its labels and the count it should hold.
    type Expected<'a> = (&'a str, &'a [(&'a str, &'a str)], u64);

    /// Read every `(name, labels)` counter in one snapshot and compare each to
    /// its expected count.
    fn assert_counters(recorder: &Recorder, expected: &[Expected<'_>]) {
        let wanted: Vec<(&str, &[(&str, &str)])> = expected
            .iter()
            .map(|(name, labels, _)| (*name, *labels))
            .collect();
        let read = recorder.counters(&wanted);
        for ((name, labels, count), got) in expected.iter().zip(read) {
            assert_eq!(got, Some(*count), "{name} {labels:?}");
        }
    }

    /// The app describes exactly the series the framework emits: a name added
    /// to the core list without a description here, or described here without
    /// the core emitting it, fails.
    #[test]
    fn framework_metrics_are_described_one_for_one_with_the_core_list() {
        let described: std::collections::BTreeSet<&str> =
            FRAMEWORK_METRICS.iter().map(|(n, _, _)| *n).collect();
        let emitted: std::collections::BTreeSet<&str> = fw::ALL.iter().copied().collect();
        assert_eq!(described, emitted);
        for (name, kind, _) in FRAMEWORK_METRICS {
            let is_counter = name.ends_with("_total");
            assert_eq!(
                *kind == Kind::Counter,
                is_counter,
                "{name}: counters end in _total"
            );
        }
        describe_framework_metrics();
    }

    /// Every counter the fetcher emits itself reaches the recorder under its
    /// name and labels, with no scalo `ServiceMetrics` registered.
    #[test]
    fn the_fetchers_own_counters_reach_the_recorder() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let metrics = Metrics::new();

        metrics.inc_fetches_success_for("aws");
        metrics.inc_fetches_success_for("aws");
        metrics.inc_fetches_error_for("azure");
        metrics.add_bytes_fetched(5000);
        metrics.add_extractor_records(42);
        metrics.inc_extractor_run_for("my-tool", "success");
        metrics.inc_extractor_run_for("my-tool", "success");
        metrics.inc_extractor_run_for("my-tool", "error");
        metrics.inc_extractor_restart_exhausted();
        metrics.inc_ingest_request("success");
        metrics.inc_cursor_writes();
        metrics.inc_cursor_writes();
        metrics.inc_cursor_write_failures();
        metrics.inc_cursor_cold_start("aws.cloudtrail");
        metrics.inc_cursor_read_failure("aws.cloudtrail");
        metrics.add_extractor_records_failed("container", ExtractorFailure::Dropped, 3);
        metrics.add_dead_letters_dropped(DroppedDeadLetter::TransportRefused.as_str(), 2);
        metrics.add_records_processed(3);
        metrics.add_records_processed(2);

        assert_counters(
            &recorder,
            &[
                (
                    "dfe_fetcher_fetches_total",
                    &[("source", "aws"), ("status", "success")],
                    2,
                ),
                (
                    "dfe_fetcher_fetches_total",
                    &[("source", "azure"), ("status", "error")],
                    1,
                ),
                ("dfe_fetcher_bytes_received_total", &[], 5000),
                ("dfe_fetcher_extractor_records_total", &[], 42),
                (
                    "dfe_fetcher_extractor_runs_total",
                    &[("name", "my-tool"), ("status", "success")],
                    2,
                ),
                (
                    "dfe_fetcher_extractor_runs_total",
                    &[("name", "my-tool"), ("status", "error")],
                    1,
                ),
                ("dfe_fetcher_extractor_restart_exhausted_total", &[], 1),
                (
                    "dfe_fetcher_ingest_requests_total",
                    &[("status", "success")],
                    1,
                ),
                ("dfe_fetcher_cursor_writes_total", &[], 2),
                ("dfe_fetcher_cursor_write_failures_total", &[], 1),
                (
                    "dfe_fetcher_cursor_cold_start_total",
                    &[("source", "aws.cloudtrail")],
                    1,
                ),
                (
                    "dfe_fetcher_cursor_read_failures_total",
                    &[("source", "aws.cloudtrail")],
                    1,
                ),
                (
                    "dfe_fetcher_extractor_records_failed_total",
                    &[("extractor", "container"), ("outcome", "dropped")],
                    3,
                ),
                (
                    "pipeline_dead_letters_dropped_total",
                    &[("reason", "transport_refused")],
                    2,
                ),
                ("records_processed_total", &[], 5),
            ],
        );
    }

    /// The standard series go through scalo's `ServiceMetrics`, so they appear
    /// once it is registered.
    #[test]
    fn the_standard_counters_reach_the_recorder_through_service_metrics() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let metrics = observed();

        metrics.add_records_fetched(100);
        for _ in 0..4 {
            metrics.inc_messages_dlq();
        }
        for _ in 0..7 {
            metrics.inc_records_delivered();
        }
        for _ in 0..10 {
            metrics.inc_records_filtered();
        }
        metrics.inc_transport_backpressured();
        metrics.inc_transport_backpressured();

        assert_counters(
            &recorder,
            &[
                ("records_received_total", &[], 100),
                ("records_dlq_total", &[], 4),
                ("records_delivered_total", &[], 7),
                ("records_filtered_total", &[], 10),
                (
                    "transport_backpressured_total",
                    &[("transport", "output")],
                    2,
                ),
            ],
        );
    }

    /// Without `ServiceMetrics` a standard series is not emitted at all.
    #[test]
    fn a_collector_without_service_metrics_emits_no_standard_series() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let metrics = Metrics::new();

        metrics.add_records_fetched(100);
        metrics.inc_records_delivered();
        metrics.inc_records_filtered();

        assert_eq!(
            recorder.counters(&[
                ("records_received_total", &[]),
                ("records_delivered_total", &[]),
                ("records_filtered_total", &[]),
            ]),
            [None, None, None]
        );
    }

    #[test]
    fn the_gauges_reach_the_recorder() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let metrics = observed();

        metrics.inc_active_fetches();
        metrics.inc_active_fetches();
        metrics.inc_active_fetches();
        metrics.dec_active_fetches();
        metrics.set_memory_usage(123_456, 789_012);
        metrics.set_transport_healthy(false);
        metrics.set_cursor_age("aws", 3600.0);
        metrics.set_concurrency_cap(4);
        metrics.update_rate_gauge();

        let [
            active,
            used,
            limit,
            healthy,
            age,
            pressure,
            rate,
            eps,
            throttle,
        ] = recorder
            .gauges(&[
                ("dfe_fetcher_active_fetches", &[]),
                ("dfe_fetcher_memory_used_bytes", &[]),
                ("dfe_fetcher_memory_limit_bytes", &[]),
                ("transport_healthy", &[("transport", "output")]),
                ("dfe_fetcher_cursor_age_seconds", &[("source", "aws")]),
                ("dfe_fetcher_fetch_pressure_ratio", &[]),
                ("dfe_fetcher_fetch_rate", &[]),
                ("dfe_fetcher_events_per_second", &[]),
                ("dfe_fetcher_throttle_ratio", &[]),
            ])
            .try_into()
            .expect("nine gauges asked for");
        assert_eq!(active, Some(2.0));
        assert_eq!(used, Some(123_456.0));
        assert_eq!(limit, Some(789_012.0));
        assert_eq!(healthy, Some(0.0));
        assert_eq!(age, Some(3600.0));
        assert_eq!(pressure, Some(0.5), "2 active over a cap of 4");
        assert!(
            rate.is_some() && eps.is_some() && throttle.is_some(),
            "{rate:?} {eps:?} {throttle:?}"
        );
    }

    #[test]
    fn the_duration_histograms_reach_the_recorder() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let metrics = Metrics::new();

        metrics.record_fetch_duration("aws", Duration::from_millis(250));
        metrics.record_ingest_duration(Duration::from_millis(5));

        assert_eq!(
            recorder.histograms(&[
                "dfe_fetcher_fetch_duration_seconds",
                "dfe_fetcher_ingest_duration_seconds"
            ]),
            [true, true]
        );
    }

    #[test]
    fn active_fetches_never_wrap_below_zero() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let metrics = Metrics::new();

        metrics.dec_active_fetches();
        metrics.dec_active_fetches();

        assert_eq!(
            recorder.gauges(&[("dfe_fetcher_active_fetches", &[])]),
            [Some(0.0)]
        );
    }

    #[test]
    fn the_rates_start_at_zero() {
        let metrics = Metrics::new();
        assert!(metrics.fetch_rate().abs() < f64::EPSILON);
        assert!(metrics.events_per_second().abs() < f64::EPSILON);
    }

    #[test]
    fn events_per_second_after_many_records_is_finite_and_not_negative() {
        let metrics = Metrics::new();
        for _ in 0..100 {
            metrics.add_records_fetched(1_000);
        }
        let eps = metrics.events_per_second();
        assert!(eps.is_finite(), "got {eps}");
        assert!(eps >= 0.0, "got {eps}");
    }

    #[test]
    fn test_fetch_pressure_ratio_zero_when_cap_unset() {
        let metrics = Metrics::new();
        metrics.inc_active_fetches();
        // No concurrency cap seeded -> signal contributes 0.
        assert!(metrics.fetch_pressure_ratio().abs() < f64::EPSILON);
    }

    #[test]
    fn test_fetch_pressure_ratio_self_normalised() {
        let metrics = Metrics::new();
        metrics.set_concurrency_cap(4);
        metrics.inc_active_fetches();
        metrics.inc_active_fetches();
        // 2 active / cap 4 = 0.5.
        assert!((metrics.fetch_pressure_ratio() - 0.5).abs() < f64::EPSILON);
    }

    #[test]
    fn test_fetch_pressure_ratio_saturates_at_one() {
        let metrics = Metrics::new();
        metrics.set_concurrency_cap(2);
        metrics.inc_active_fetches();
        metrics.inc_active_fetches();
        metrics.inc_active_fetches();
        // 3 active / cap 2 clamps to 1.0 (semaphore saturated).
        assert!((metrics.fetch_pressure_ratio() - 1.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_throttle_ratio_zero_before_attempts() {
        let metrics = Metrics::new();
        assert!(metrics.throttle_ratio().abs() < f64::EPSILON);
    }

    #[test]
    fn test_throttle_ratio_counts_only_throttle_code() {
        let metrics = Metrics::new();
        // Four attempts (two success, two error), one classified as throttle.
        metrics.inc_fetches_success_for("aws");
        metrics.inc_fetches_success_for("aws");
        metrics.inc_fetches_error_for("aws");
        metrics.inc_fetches_error_for("aws");
        metrics.count_failed_tick("throttle");
        metrics.count_failed_tick("4xx"); // NOT a throttle -> not counted.
        // 1 throttle / 4 attempts = 0.25.
        assert!((metrics.throttle_ratio() - 0.25).abs() < f64::EPSILON);
    }
}

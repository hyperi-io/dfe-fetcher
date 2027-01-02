// Project:   dfe-fetcher
// File:      crates/fetcher/src/driver.rs
// Purpose:   The one generic loop every framework shape runs through: the tick the scheduler runs
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The driver.
//!
//! One [`Driver`] per connection wraps a [`RowSource`] and is what the scheduler
//! ticks. A tick runs every unit of the shape through one loop: admission
//! gate, lazily pulled rows, the deployment's nested-JSON unwrap, the
//! snapshot envelope for a dump, oversize stubs, the compiled rules (filter,
//! routes, added fields), enrichment, the batcher, and one emit per flush.
//! The checkpoint is committed only after the last emit is acknowledged; a
//! tick that fails commits nothing more and re-fetches next time. A row the
//! filter drops or the oversize policy replaces with nothing is still
//! CONSUMED: its mark rides the batch that follows so the checkpoint (and a
//! queue's acknowledgement) passes it, otherwise a run of filtered rows would
//! be re-fetched every tick.
//!
//! A dump scoped per tick opens its snapshot before the first row and closes
//! it when the stream ends. A dump scoped per item (a directory of files)
//! opens a snapshot at each item's first row and closes it -- `end` marker,
//! flush, checkpoint -- when the item key changes or a LATER item fails, so a
//! tick with no rows publishes nothing and an item that fails leaves the ones
//! before it complete and committed.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::{Stream, StreamExt};
use scalo::governor::{
    Admit, GateActuator, Hysteresis, InboundGate, MemoryPressureSource, NoopActuator,
    ObservingActuator, PressureSource, UnifiedPressure,
};
use scalo::memory::MemoryGuard;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use chrono::{DateTime, Utc};
use dfe_fetcher_core::batch::{AccumulateConfig, Batcher, Lease, Tenancy, Trigger};
use dfe_fetcher_core::checkpoint::{Checkpoint, CheckpointValue, CursorStore};
use dfe_fetcher_core::envelope::{OversizePolicy, Snapshot};
use dfe_fetcher_core::metric_names;
use dfe_fetcher_core::rules::{Routed, RowRules, Verdict};
use dfe_fetcher_core::{
    FetchWindow, Mark, Row, RowContent, RowSource, SourceMaturity, TickCtx, TickReport, UnitSpec,
};
use dfe_fetcher_rest::{ExchangeClients, HttpClient, RestShape};

use crate::config::{Config, SharedConfig};
use crate::emit::{EmitReport, Emitter};
use crate::error::{Error, Result};
use crate::json_unwrap::unwrap_nested_json;
use crate::metrics::{DroppedDeadLetter, Metrics};
use crate::pipeline::{DeadLetter, DeadLettered, Enriched, Stamp, holds_json};

/// How long the driver waits between admission checks while held.
pub(crate) const HOLD_POLL: Duration = Duration::from_millis(250);

/// Least time between two warnings of a window halved under a page ceiling.
const NARROWED_WARN_EVERY_MS: u64 = 10_000;
/// When a window halved under a page ceiling was last warned of.
static NARROWED_WARNED_AT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Most bytes of a dropped row's name in the log.
const ROW_NAME_MAX: usize = 256;

/// Least time between two errors logged for rows dropped over `max_record_bytes`.
const OVERSIZE_LOG_EVERY_MS: u64 = 10_000;

/// Log and count the span from `from` to `to` that `unit` skipped because its
/// provider no longer serves it.
pub(crate) fn report_expired(source: &str, unit: &str, from: DateTime<Utc>, to: DateTime<Utc>) {
    let skipped_secs = (to - from).num_seconds();
    metrics::histogram!(metric_names::WINDOW_EXPIRED_SECONDS, "source" => source.to_owned(), "unit" => unit.to_owned())
        .record(skipped_secs as f64);
    warn!(
        source,
        unit,
        skipped_from = %from,
        skipped_to = %to,
        skipped_secs,
        "Records skipped: the provider no longer serves them. \
         Counted in dfe_fetcher_window_expired_seconds"
    );
}

/// `window` split at a whole second into its earlier and later halves, or
/// `None` when a half would be under one second.
fn halve(window: &FetchWindow) -> Option<(FetchWindow, FetchWindow)> {
    let half = chrono::Duration::seconds((window.end - window.start).num_seconds() / 2);
    if half < chrono::Duration::seconds(1) {
        return None;
    }
    let mid = window.start + half;
    Some((
        FetchWindow {
            start: window.start,
            end: mid,
        },
        FetchWindow {
            start: mid,
            end: window.end,
        },
    ))
}

/// The shape a REST instance runs on: the queue shape when its profile
/// declares a queue unit, the REST shape otherwise.
///
/// # Errors
///
/// Returns [`dfe_fetcher_core::Error::Config`] with the field for anything the
/// profile or the instance gets wrong.
pub fn rest_source(
    profile: &dfe_fetcher_rest::profile::RestProfile,
    instance: &dfe_fetcher_rest::profile::RestInstance,
    connection_id: &str,
    client: HttpClient,
    exchange: &Arc<ExchangeClients>,
) -> dfe_fetcher_core::Result<Box<dyn RowSource>> {
    let rest = RestShape::from_instance(profile, instance, connection_id, client, exchange)?;
    if profile.is_queue() {
        let queue = dfe_fetcher_rest::shape::queue::QueueShape::new(rest)?;
        return Ok(Box::new(queue));
    }
    Ok(Box::new(rest))
}

/// The memory guard as the batcher's lease.
pub struct GuardLease(pub Arc<MemoryGuard>);

impl Lease for GuardLease {
    fn add(&self, bytes: u64) {
        self.0.add_bytes(bytes);
    }

    fn release(&self, bytes: u64) {
        self.0.release(bytes);
    }
}

/// An admission gate on `pressure` that reports its pauses under `source`.
fn gate_over(source: &'static str, pressure: Arc<UnifiedPressure>) -> InboundGate {
    let actuator: Box<dyn GateActuator> =
        Box::new(ObservingActuator::new(source, Box::new(NoopActuator)));
    InboundGate::new(pressure, actuator)
}

/// `id` as a `'static` label, one copy for each distinct id however often its
/// driver is rebuilt.
fn interned(id: &str) -> &'static str {
    static IDS: parking_lot::Mutex<BTreeSet<&'static str>> =
        parking_lot::Mutex::new(BTreeSet::new());
    let mut ids = IDS.lock();
    if let Some(known) = ids.get(id) {
        return known;
    }
    let label: &'static str = Box::leak(Box::from(id));
    ids.insert(label);
    label
}

/// Everything a driver is built from.
pub struct DriverParts {
    /// The shape.
    pub shape: Box<dyn RowSource>,
    /// Connection id: cursor key, metric label, `_source_fetcher` prefix.
    pub connection_id: String,
    /// The fetcher instance, the first half of every cursor key.
    pub instance_id: String,
    /// Live config, read each tick for the filter, routes, topic suffix,
    /// batch bounds, oversize policy and pressure brake.
    pub shared_config: SharedConfig,
    /// The emit path; its in-flight bound is reset from the config each tick.
    pub emitter: Emitter,
    /// The shared pressure latch, when self-regulation is on at startup. A
    /// reload that changes the band builds the driver a latch of its own.
    pub pressure: Option<Arc<UnifiedPressure>>,
    /// The memory guard buffered bytes are leased on.
    pub memory_guard: Arc<MemoryGuard>,
    /// Where unit checkpoints are committed.
    pub checkpoints: Option<Arc<dyn CursorStore>>,
    /// The app's metrics.
    pub metrics: Arc<Metrics>,
    /// Cancelled on shutdown; a tick stops at the next row.
    pub shutdown: CancellationToken,
}

struct RulesCache {
    version: Option<u64>,
    rules: Arc<RowRules>,
}

/// The pressure brake and the self-regulation band it was built for.
struct Brake {
    band: Option<(f64, f64)>,
    gate: Option<Arc<InboundGate>>,
}

/// What one tick takes from the live config: read once per tick so a reload
/// mid-tick cannot change the rules between two rows.
struct TickSettings {
    rules: Arc<RowRules>,
    topic_suffix: String,
    /// The org every record of the tick is stamped and counted under.
    org: Arc<str>,
    /// The deployment's `unwrap_nested_json`: string fields holding
    /// serialised JSON are replaced by the parsed value before the rules run.
    unwrap_nested_json: bool,
    /// The longest the admission gate may hold the unit before it polls on.
    max_hold: Duration,
    /// The admission gate, when the brake is on.
    gate: Option<Arc<InboundGate>>,
    /// The batch bounds of this source.
    accumulate: AccumulateConfig,
    /// When a row is replaced by an oversize stub.
    oversize: OversizePolicy,
    /// The longest a flush is held with no record of it taken, `None` for no limit.
    hold_for: Option<Duration>,
}

/// The state of one unit's tick that every step of the loop touches: the
/// buffer, the marks folded from what was flushed, and the counters.
struct UnitRun {
    batch: Batcher,
    pending: Checkpoint,
    report: TickReport,
    /// The org the unit's records carry, which their flush is counted under.
    org: Arc<str>,
    /// The emit path at this tick's in-flight bound.
    emitter: Emitter,
}

/// What one unit stamps on its records: its own source, or the source a
/// route names.
struct UnitStamps<'a> {
    /// The unit's `_source_fetcher`.
    source: Arc<str>,
    own: Stamp<'a>,
    /// One per route, in declared order: `Some` where the route names a source.
    routed: Vec<Option<Stamp<'a>>>,
}

impl<'a> UnitStamps<'a> {
    /// Every stamp carries the tick's one org: a route sets `_source` only, so
    /// it cannot move a record into another org.
    fn new(rules: &'a RowRules, topic: &'a str, source_fetcher: &'a str, org: &'a str) -> Self {
        Self {
            source: Arc::from(source_fetcher),
            own: Stamp::new(topic, source_fetcher, org),
            routed: rules
                .routes()
                .iter()
                .map(|route| {
                    route
                        .source
                        .as_deref()
                        .map(|source| Stamp::new(source, source_fetcher, org))
                })
                .collect(),
        }
    }

    /// The stamp for a row `route` matched, or the unit's own.
    fn for_route(&self, route: Option<&Routed>) -> &Stamp<'a> {
        route
            .and_then(|r| self.routed.get(r.index)?.as_ref())
            .unwrap_or(&self.own)
    }
}

/// What one tick did, a unit at a time.
#[derive(Debug, Default)]
pub struct TickOutcome {
    /// What the units that succeeded emitted.
    pub report: TickReport,
    /// The units whose window was read whole and whose rows are all
    /// acknowledged, so their positions may pass it.
    pub read: Vec<Arc<str>>,
    /// The units that failed.
    pub failed: Vec<Arc<str>>,
    /// The first failure, or [`Error::Shutdown`] when the tick was stopped.
    pub error: Option<Error>,
}

/// One connection of one source, as the scheduler ticks it.
pub struct Driver {
    shape: Box<dyn RowSource>,
    connection_id: String,
    name: &'static str,
    instance_id: String,
    shared_config: SharedConfig,
    rules: parking_lot::Mutex<RulesCache>,
    emitter: Emitter,
    brake: parking_lot::Mutex<Brake>,
    memory_guard: Arc<MemoryGuard>,
    lease: Arc<dyn Lease>,
    checkpoints: Option<Arc<dyn CursorStore>>,
    metrics: Arc<Metrics>,
    /// When rows dropped over `max_record_bytes` were last logged.
    oversize_logged_at: std::sync::atomic::AtomicU64,
    shutdown: CancellationToken,
}

impl Driver {
    /// Build a driver. The connection id is interned once so the gate's
    /// metric label and [`Driver::name`] can be `'static`.
    #[must_use]
    pub fn new(parts: DriverParts) -> Self {
        let name: &'static str = interned(&parts.connection_id);
        let band = parts
            .shared_config
            .with(|c| c.self_regulation.hysteresis().ok().flatten())
            .map(|h| (h.pause_above, h.resume_below));
        let gate = parts
            .pressure
            .map(|pressure| Arc::new(gate_over(name, pressure)));
        Self {
            shape: parts.shape,
            connection_id: parts.connection_id,
            name,
            instance_id: parts.instance_id,
            shared_config: parts.shared_config,
            rules: parking_lot::Mutex::new(RulesCache {
                version: None,
                rules: Arc::new(RowRules::empty()),
            }),
            emitter: parts.emitter,
            brake: parking_lot::Mutex::new(Brake { band, gate }),
            lease: Arc::new(GuardLease(Arc::clone(&parts.memory_guard))),
            memory_guard: parts.memory_guard,
            checkpoints: parts.checkpoints,
            metrics: parts.metrics,
            oversize_logged_at: std::sync::atomic::AtomicU64::new(0),
            shutdown: parts.shutdown,
        }
    }

    /// The connection id as the scheduler's `'static` log and metric label.
    #[must_use]
    pub fn name(&self) -> &'static str {
        self.name
    }

    /// The maturity the shape declares; the orchestrator warns at startup
    /// for every enabled non-stable source.
    #[must_use]
    pub fn maturity(&self) -> SourceMaturity {
        self.shape.maturity()
    }

    /// The shape's units.
    #[must_use]
    pub fn units(&self) -> &[UnitSpec] {
        self.shape.units()
    }

    /// How far behind the clock the shape's provider publishes records. The
    /// scheduler ends every window at least this long before now.
    #[must_use]
    pub fn window_delay(&self) -> Duration {
        self.shape.window_delay()
    }

    /// Whether `unit` reads the window it is given.
    #[must_use]
    pub fn reads_window(&self, unit: &UnitSpec) -> bool {
        self.shape.reads_window(unit)
    }

    /// The oldest time the last read of `unit` can have left a record behind.
    #[must_use]
    pub fn held_from(&self, unit: &UnitSpec) -> Option<DateTime<Utc>> {
        self.shape.held_from(unit)
    }

    /// How far back a window of `unit` may start, or `None` where the provider
    /// sets no limit. The overlap read before every window counts against it.
    #[must_use]
    pub fn window_retention(&self, unit: &UnitSpec) -> Option<Duration> {
        let overlap = self.shape.window_overlap();
        self.shape
            .window_retention(unit)
            .map(|retention| retention.saturating_sub(overlap))
    }

    /// Stop what the shape runs in the background and wait for it to finish.
    ///
    /// A file tailer writes its final checkpoint, including the last
    /// acknowledged tick, which only the driver's checkpoint store holds. Safe
    /// to call again.
    pub async fn stop(&self) {
        let mut committed = HashMap::new();
        for unit in self.shape.units() {
            match self.load_checkpoint(unit).await {
                Ok(Some(checkpoint)) => {
                    committed.insert(unit.name.to_string(), checkpoint);
                }
                Ok(None) => {}
                Err(e) => {
                    warn!(source = self.name, unit = %unit.name, error = %e, "checkpoint read failed; the unit stops without its last tick in it");
                }
            }
        }
        self.shape.stop(&committed).await;
    }

    /// The connection id.
    #[must_use]
    pub fn connection_id(&self) -> &str {
        &self.connection_id
    }

    /// The live config and the version it is at least as new as. The version
    /// is read first: a reload writes the config before it bumps the version,
    /// so the config read after can be newer than the version, never older.
    fn config_snapshot(&self) -> (u64, Config) {
        let version = self.shared_config.version();
        (version, self.shared_config.get())
    }

    /// The instance's filter and the deployment's routes, compiled once per
    /// config version and reused until a reload changes it. `version` is the
    /// one [`Driver::config_snapshot`] read with `config`, so stale rules are
    /// never cached under a newer version.
    fn rules_for(&self, version: u64, config: &Config) -> Result<Arc<RowRules>> {
        let mut cache = self.rules.lock();
        if cache.version == Some(version) {
            return Ok(Arc::clone(&cache.rules));
        }
        let filter = config.sources.filter_for_source(&self.connection_id);
        let rules = Arc::new(RowRules::compile(filter, config.output.rule_routes())?);
        cache.version = Some(version);
        cache.rules = Arc::clone(&rules);
        Ok(rules)
    }

    /// The admission gate for the band the live config sets, rebuilt over the
    /// memory guard when a reload changed it. A band the config cannot state
    /// was refused at load, so it keeps the gate in force.
    fn gate_for(&self, config: &Config) -> Option<Arc<InboundGate>> {
        let Ok(hysteresis) = config.self_regulation.hysteresis() else {
            return self.brake.lock().gate.clone();
        };
        let band = hysteresis.map(|h| (h.pause_above, h.resume_below));
        let mut brake = self.brake.lock();
        if brake.band != band {
            brake.gate = hysteresis.map(|h| Arc::new(self.memory_gate(h)));
            brake.band = band;
        }
        brake.gate.clone()
    }

    /// A gate over a latch of the driver's own on the memory guard.
    fn memory_gate(&self, band: Hysteresis) -> InboundGate {
        let sources: Vec<Arc<dyn PressureSource>> = vec![Arc::new(MemoryPressureSource::new(
            Arc::clone(&self.memory_guard),
        ))];
        gate_over(self.name, Arc::new(UnifiedPressure::new(sources, band)))
    }

    /// The unit's checkpoint key: `{instance}.{connection}.{unit}`.
    fn unit_key(&self, unit: &UnitSpec) -> String {
        crate::cursor::unit_cursor_key(&self.instance_id, &self.connection_id, &unit.name)
    }

    /// The unit's committed checkpoint, or `None` when it never stored one.
    ///
    /// # Errors
    ///
    /// Returns the store's error, or the decoder's, counted in
    /// `dfe_fetcher_cursor_read_failures_total`.
    async fn load_checkpoint(&self, unit: &UnitSpec) -> Result<Option<CheckpointValue>> {
        let Some(store) = &self.checkpoints else {
            return Ok(None);
        };
        store
            .get(&self.unit_key(unit))
            .await
            .and_then(|cursor| cursor.map_or(Ok(None), |cursor| cursor.checkpoint()))
            .map_err(|e| {
                self.metrics.inc_cursor_read_failure(&self.connection_id);
                Error::Framework(e)
            })
    }

    /// Wait until the admission gate opens, flushing what is buffered first so
    /// held memory drains while the source is not polled. A hold longer than
    /// `max_hold` ends anyway: memory the pause cannot release (a pumped
    /// cursor, a file chunk, an open row) would otherwise hold the unit for
    /// ever with only the paused gauge to say so.
    async fn admit(
        &self,
        unit: &UnitSpec,
        run: &mut UnitRun,
        gate: Option<&InboundGate>,
        max_hold: Duration,
    ) -> Result<()> {
        let Some(gate) = gate else {
            return Ok(());
        };
        if gate.evaluate() == Admit::Yes {
            return Ok(());
        }
        if !run.batch.is_empty() {
            self.flush(unit, run, Trigger::Hold).await?;
        }
        let held_since = tokio::time::Instant::now();
        loop {
            tokio::select! {
                biased;
                () = self.shutdown.cancelled() => return Err(Error::Shutdown),
                () = tokio::time::sleep(HOLD_POLL) => {}
            }
            if gate.evaluate() == Admit::Yes {
                return Ok(());
            }
            if held_since.elapsed() >= max_hold {
                warn!(
                    source = self.name,
                    unit = %unit.name,
                    held_secs = held_since.elapsed().as_secs(),
                    "memory pressure did not clear within self_regulation.max_hold_secs; polling on"
                );
                return Ok(());
            }
        }
    }

    /// Emit the batch, count it, and hand the shape the ack ids its rows
    /// carried once the transport has taken them, so a queue message is
    /// acknowledged only after it is delivered. A batch holding only the
    /// marks of consumed rows emits nothing and still folds and acks them.
    async fn flush(&self, unit: &UnitSpec, run: &mut UnitRun, trigger: Trigger) -> Result<()> {
        if run.batch.is_settled() {
            return Ok(());
        }
        let taken = run.batch.take();
        let rows = taken.rows.len() as u64;
        let bytes = taken.bytes as u64;
        for mark in taken.marks.iter().cloned() {
            run.pending.fold(mark);
        }
        let emitted = if rows == 0 {
            EmitReport::default()
        } else {
            run.emitter.emit_for_org(taken, &run.org).await?
        };
        let acks = run.pending.take_acks();
        if !acks.is_empty() {
            self.shape.ack(unit, acks).await?;
        }
        if rows == 0 {
            return Ok(());
        }
        run.report.flushes += 1;
        run.report.bytes += bytes;
        let source = self.name;
        metrics::counter!(metric_names::ACCUMULATE_FLUSHES_TOTAL, "source" => source, "trigger" => trigger.as_str())
            .increment(1);
        metrics::histogram!(metric_names::ACCUMULATE_BATCH_ROWS, "source" => source)
            .record(rows as f64);
        metrics::histogram!(metric_names::ACCUMULATE_BATCH_BYTES, "source" => source)
            .record(bytes as f64);
        metrics::gauge!(metric_names::ACCUMULATE_PENDING_BYTES, "source" => source).set(0.0);
        debug!(
            source,
            rows,
            bytes,
            sent = emitted.sent,
            dead_lettered = emitted.dead_lettered,
            trigger = trigger.as_str(),
            "batch flushed"
        );
        Ok(())
    }

    /// Hold the mark of a row consumed without being buffered, flushing once
    /// held marks reach the batch bound so their acknowledgements go out.
    async fn consume(&self, unit: &UnitSpec, run: &mut UnitRun, mark: Option<Mark>) -> Result<()> {
        run.batch.consume(mark);
        if run.batch.full() {
            self.flush(unit, run, Trigger::Rows).await?;
        }
        Ok(())
    }

    /// Enrich one framed payload for the transport. A route that names one
    /// destination stamps it as the row's `_source`, so the row lands in that
    /// source's table. A row enrichment refuses still travels with its mark,
    /// and the emitter dead-letters it unsent.
    fn enrich(&self, payload: Bytes, route: Option<&Routed>, stamps: &UnitStamps<'_>) -> Enriched {
        self.emitter
            .state()
            .enrich_record_with(payload, stamps.for_route(route))
    }

    /// Buffer a frame of the fetcher's own, a snapshot marker, which ingests
    /// nothing and carries no mark.
    fn push_frame(&self, frame: Bytes, run: &mut UnitRun, stamps: &UnitStamps<'_>, topic: &str) {
        let rows = self
            .enrich(frame, None, stamps)
            .into_rows(topic, &stamps.source, 0, None);
        for out in rows {
            run.batch.push(out, None);
        }
    }

    /// Start a snapshot of `store` and buffer its `begin` marker.
    fn open_snapshot(
        &self,
        store: &str,
        run: &mut UnitRun,
        stamps: &UnitStamps<'_>,
        topic: &str,
    ) -> Snapshot {
        let snap = Snapshot::start(store);
        self.push_frame(snap.begin(None), run, stamps, topic);
        snap
    }

    /// Close a snapshot: buffer its `end` marker carrying the rows it
    /// emitted, flush, count it complete, and commit the marks folded so far
    /// now that every row of it is acknowledged.
    async fn close_snapshot(
        &self,
        snap: &Snapshot,
        unit: &UnitSpec,
        run: &mut UnitRun,
        stamps: &UnitStamps<'_>,
        topic: &str,
    ) -> Result<()> {
        self.push_frame(snap.end(snap.seq()), run, stamps, topic);
        self.flush(unit, run, Trigger::End).await?;
        metrics::counter!(metric_names::SNAPSHOTS_TOTAL, "store" => snap.store().to_owned(), "status" => "complete").increment(1);
        self.commit(run).await
    }

    /// Commit the folded checkpoint, when the unit has a store and a mark was
    /// folded; called only after the flush carrying those marks is
    /// acknowledged.
    async fn commit(&self, run: &UnitRun) -> Result<()> {
        // Two kinds of mark means the second was dropped on the way in, so the
        // folded value is a position the unit never reached.
        if run.pending.is_inconsistent() {
            return Err(Error::Framework(dfe_fetcher_core::Error::Cursor(format!(
                "unit `{}` folded marks of more than one kind; nothing is committed",
                run.pending.unit_key()
            ))));
        }
        if let (Some(store), Some(cursor)) = (
            &self.checkpoints,
            run.pending.cursor(Utc::now(), run.report.rows),
        ) {
            store.set(&cursor.cursor_key, &cursor).await?;
            self.metrics.inc_cursor_writes();
        }
        Ok(())
    }

    /// Count an oversize row and put it on the dead-letter queue; the caller
    /// decides what, if anything, stands in for the row.
    ///
    /// With no queue the row is gone for good: it can never be sent, and
    /// holding the checkpoint for it would stall the unit for ever. That loss
    /// is counted in `pipeline_dead_letters_dropped_total{reason="too_large"}`
    /// and logged as an error that names the row, debounced.
    ///
    /// # Errors
    ///
    /// A DLQ that refuses or cannot confirm the copy aborts the unit, so its
    /// checkpoint never passes a row nothing holds.
    async fn dead_letter_oversize(
        &self,
        unit: &UnitSpec,
        topic: &str,
        raw: &Bytes,
        mark: Option<&Mark>,
        oversize: &OversizePolicy,
        run: &mut UnitRun,
    ) -> Result<()> {
        let nth =
            run.report.rows + run.report.filtered + run.report.oversize + run.report.refused + 1;
        run.report.oversize += 1;
        let letter = DeadLetter {
            topic: Arc::from(topic),
            source: Arc::from(unit.store(&self.connection_id)),
            stamped: false,
            payload: raw.clone(),
            reason: format!(
                "row exceeds max_record_bytes ({} > {})",
                raw.len(),
                oversize.max_record_bytes
            ),
        };
        match self.emitter.state().dead_letter(vec![letter]).await? {
            DeadLettered::Held { .. } => {}
            DeadLettered::NoQueue => {
                self.metrics
                    .add_dead_letters_dropped(DroppedDeadLetter::TooLarge.as_str(), 1);
                if scalo::logger::log_debounced(&self.oversize_logged_at, OVERSIZE_LOG_EVERY_MS) {
                    error!(
                        source = self.name,
                        unit = %unit.name,
                        topic,
                        row = %row_identity(unit, raw, mark, nth),
                        bytes = raw.len(),
                        max_record_bytes = oversize.max_record_bytes,
                        "Row over max_record_bytes dropped: no dead-letter queue is configured. \
                         Counted in pipeline_dead_letters_dropped_total"
                    );
                }
            }
        }
        Ok(())
    }

    /// Run one unit's rows through the loop. Cancel-safe at every await: the
    /// row stream keeps its own state between polls and the flush sits outside
    /// the `select!`.
    ///
    /// SHORTCUT: fetch and emit do not overlap; while a flush awaits its
    /// delivery reports the row stream is not polled. Lift (one batch in
    /// flight) when a unit's dump time exceeds half its interval with both page
    /// and emit latency above ~100 ms.
    ///
    /// SHORTCUT: one virtual `poll_next` per row through the boxed stream and
    /// one allocation per enveloped row; monomorphise the driver over the
    /// shape only if a profile ever measures it.
    ///
    /// # Errors
    ///
    /// The first shape, rules, emit or checkpoint error aborts the unit; the
    /// caller commits nothing further for it.
    async fn run_rows<S>(
        &self,
        mut rows: S,
        unit: &UnitSpec,
        settings: &TickSettings,
    ) -> Result<TickReport>
    where
        S: Stream<Item = dfe_fetcher_core::Result<Row>> + Unpin,
    {
        let rules = &*settings.rules;
        let source_fetcher = format!("{}.{}", self.connection_id, unit.name);
        let stamps = UnitStamps::new(rules, &unit.topic, &source_fetcher, &settings.org);
        let topic = format!("{}{}", unit.topic, settings.topic_suffix);
        let store = unit.store(&self.connection_id);
        let per_item = unit.snapshots_per_item();
        let binary = unit.is_binary();
        let mut run = UnitRun {
            batch: Batcher::new(settings.accumulate, Arc::clone(&self.lease)),
            pending: Checkpoint::new(self.unit_key(unit)),
            report: TickReport::default(),
            org: Arc::clone(&settings.org),
            emitter: self.emitter.for_source(
                settings.accumulate.in_flight,
                self.shutdown.clone(),
                settings.hold_for,
            ),
        };
        let source = self.name;
        let mut snap = (unit.is_dump() && !per_item)
            .then(|| self.open_snapshot(&store, &mut run, &stamps, &topic));
        let mut item: Option<Box<str>> = None;

        loop {
            self.admit(unit, &mut run, settings.gate.as_deref(), settings.max_hold)
                .await?;
            // A held flush gave the tick's permit up, and asking the provider for more needs one.
            if crate::permit::given_up() {
                tokio::select! {
                    biased;
                    () = self.shutdown.cancelled() => return Err(Error::Shutdown),
                    () = crate::permit::take_back() => {}
                }
            }
            let next = match run.batch.window_deadline() {
                Some(deadline) => tokio::select! {
                    biased;
                    () = self.shutdown.cancelled() => return Err(Error::Shutdown),
                    r = rows.next() => r,
                    () = tokio::time::sleep_until(deadline) => {
                        self.flush(unit, &mut run, Trigger::Window).await?;
                        continue;
                    }
                },
                None => tokio::select! {
                    biased;
                    () = self.shutdown.cancelled() => return Err(Error::Shutdown),
                    r = rows.next() => r,
                },
            };
            let Some(row) = next else { break };
            let row = match row {
                Ok(row) => row,
                Err(e) => {
                    // A later item failing means the open one completed: it
                    // is closed and committed before the failure propagates.
                    if let (Some(open), Some(current), dfe_fetcher_core::Error::Item { key, .. }) =
                        (&snap, &item, &e)
                        && per_item
                        && **key != **current
                    {
                        self.close_snapshot(open, unit, &mut run, &stamps, &topic)
                            .await?;
                    }
                    // A lookup's ceiling comes after its last row, and the next tick starts it over.
                    let ceiling = matches!(
                        e,
                        dfe_fetcher_core::Error::PageCeiling {
                            windowed: false,
                            ..
                        }
                    );
                    if ceiling && snap.is_none() && !run.batch.holds_marks() {
                        self.flush(unit, &mut run, Trigger::End).await?;
                    }
                    return Err(e.into());
                }
            };
            if row.mark == Some(Mark::Capped) {
                run.report.capped = true;
                continue;
            }
            if row.is_mark_only() {
                self.consume(unit, &mut run, row.mark).await?;
                continue;
            }
            let Row { payload: raw, mark } = row;
            // Usage counts the row as the shape fetched it, the measure the receiver counts.
            let ingested = raw.len() as u64;
            let fetched = raw.clone();
            if per_item {
                let Some(Mark::Item { key, .. }) = &mark else {
                    return Err(Error::Framework(dfe_fetcher_core::Error::Source(format!(
                        "unit `{}`: a per-item dump row carries no item mark; the shape must name every row's item",
                        unit.name
                    ))));
                };
                if item.as_deref() != Some(&**key) {
                    if let Some(open) = &snap {
                        self.close_snapshot(open, unit, &mut run, &stamps, &topic)
                            .await?;
                    }
                    snap = Some(self.open_snapshot(&store, &mut run, &stamps, &topic));
                    item = Some(key.clone());
                }
            }
            let raw = if settings.unwrap_nested_json && unit.content == RowContent::Json {
                unwrap_nested_json(&raw)
            } else {
                raw
            };
            let oversize = settings.oversize.is_oversize(&raw);
            let (payload, stub) = match &mut snap {
                Some(s) if oversize => {
                    let key = unit.row_key.as_deref().and_then(|p| row_key_at(&raw, p));
                    let stub = s.oversize(key.as_deref(), raw.len());
                    metrics::counter!(metric_names::SNAPSHOT_ROWS_OVERSIZE_TOTAL, "store" => store.clone()).increment(1);
                    self.dead_letter_oversize(
                        unit,
                        &topic,
                        &raw,
                        mark.as_ref(),
                        &settings.oversize,
                        &mut run,
                    )
                    .await?;
                    (stub, true)
                }
                Some(s) => (s.row(&raw), false),
                None if oversize => {
                    self.dead_letter_oversize(
                        unit,
                        &topic,
                        &raw,
                        mark.as_ref(),
                        &settings.oversize,
                        &mut run,
                    )
                    .await?;
                    self.consume(unit, &mut run, mark).await?;
                    continue;
                }
                None => (raw, false),
            };
            // A binary row is opaque bytes the rules cannot read, so it goes out
            // verbatim with no `_org_id`, unless it holds JSON, which is stamped
            // or refused like any other. A stub is the envelope's own frame, like
            // the markers: it lands whatever the filter says of `record.*`, and the
            // row it stands in for was dead-lettered, so it ingests nothing.
            let (enriched, ingested, route) = if binary {
                let enriched = if holds_json(&payload) {
                    self.enrich(payload, None, &stamps)
                } else {
                    Enriched::One(payload, Tenancy::Unstamped)
                };
                (enriched, ingested, None)
            } else if stub {
                (self.enrich(payload, None, &stamps), 0, None)
            } else {
                let (payload, route) = match rules.apply(payload, &unit.add_fields) {
                    Verdict::Drop => {
                        run.report.filtered += 1;
                        self.metrics.inc_records_filtered();
                        metrics::counter!(metric_names::RECORDS_FILTERED_TOTAL, "source" => source)
                            .increment(1);
                        if let Some(s) = &mut snap {
                            s.retract();
                        }
                        self.consume(unit, &mut run, mark).await?;
                        continue;
                    }
                    Verdict::Keep { payload, route } => (payload, route),
                };
                let enriched = self.enrich(payload, route.as_ref(), &stamps);
                (enriched, ingested, route.map(|r| r.destinations))
            };
            // A refused row is dead-lettered as fetched, and in a dump a stub
            // takes its `seq`, so the snapshot still completes.
            let refused = match enriched {
                Enriched::One(_, tenancy @ Tenancy::Refused(_)) => Some(tenancy),
                _ => None,
            };
            let (enriched, ingested, route) = match (refused, &mut snap) {
                (None, _) => (enriched, ingested, route),
                (Some(tenancy), None) => (Enriched::One(fetched, tenancy), ingested, route),
                (Some(tenancy), Some(s)) => {
                    s.retract();
                    let key = unit.row_key.as_deref();
                    let key = key.and_then(|p| row_key_at(&fetched, p));
                    let stub = s.oversize(key.as_deref(), fetched.len());
                    for out in Enriched::One(fetched, tenancy).into_rows(
                        &topic,
                        &stamps.source,
                        ingested,
                        None,
                    ) {
                        run.batch.push(out, None);
                    }
                    run.report.refused += 1;
                    (self.enrich(stub, None, &stamps), 0, None)
                }
            };
            let mut rows = enriched
                .into_rows(&topic, &stamps.source, ingested, route)
                .peekable();
            if rows.peek().is_none() {
                self.consume(unit, &mut run, mark).await?;
                continue;
            }
            let mut mark = mark;
            while let Some(out) = rows.next() {
                // The row's mark rides its last element, so neither the
                // checkpoint nor a queue ack passes the row early.
                let last = if rows.peek().is_none() {
                    mark.take()
                } else {
                    None
                };
                if !run.batch.fits(out.payload.len()) {
                    self.flush(unit, &mut run, Trigger::Bytes).await?;
                }
                metrics::gauge!(metric_names::ACCUMULATE_PENDING_BYTES, "source" => source)
                    .set((run.batch.bytes() + out.payload.len()) as f64);
                let refused = matches!(out.tenancy, Tenancy::Refused(_));
                run.batch.push(out, last);
                if refused {
                    run.report.refused += 1;
                } else {
                    run.report.rows += 1;
                }
                if snap.is_some() {
                    metrics::counter!(metric_names::SNAPSHOT_ROWS_TOTAL, "store" => store.clone())
                        .increment(1);
                }
                if run.batch.full() {
                    self.flush(unit, &mut run, Trigger::Rows).await?;
                }
            }
        }
        match &snap {
            Some(s) => {
                self.close_snapshot(s, unit, &mut run, &stamps, &topic)
                    .await?;
            }
            None => {
                self.flush(unit, &mut run, Trigger::End).await?;
                self.commit(&run).await?;
            }
        }
        Ok(run.report)
    }
}

/// What names a row in the log without quoting it: the key its unit declares,
/// else the item, tail key or message it was read under, else its place in the
/// run.
fn row_identity(unit: &UnitSpec, raw: &Bytes, mark: Option<&Mark>, nth: u64) -> String {
    let declared = unit.row_key.as_deref().and_then(|p| row_key_at(raw, p));
    let mut name = declared.unwrap_or_else(|| match mark {
        Some(Mark::Item { key, .. }) => key.to_string(),
        Some(Mark::Keyset(values)) => serde_json::json!(values.as_slice()).to_string(),
        Some(Mark::Line { end_offset, .. }) => format!("line ending at byte {end_offset}"),
        Some(Mark::Ack(id)) => id.to_string(),
        Some(Mark::Capped) | None => format!("row {nth} of the run"),
    });
    name.truncate(name.floor_char_boundary(ROW_NAME_MAX));
    name
}

/// The string or number at a JSON pointer in a raw row, for the oversize stub.
fn row_key_at(payload: &[u8], pointer: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_slice(payload).ok()?;
    match value.pointer(pointer)? {
        serde_json::Value::String(s) => Some(s.clone()),
        other @ (serde_json::Value::Number(_) | serde_json::Value::Bool(_)) => {
            Some(other.to_string())
        }
        _ => None,
    }
}

impl Driver {
    /// [`run_units`](Self::run_units) with every unit over the one `window`.
    ///
    /// # Errors
    ///
    /// The first unit's error, once the rest have run, or [`Error::Shutdown`]
    /// at once.
    pub async fn run_tick(&self, window: Option<&FetchWindow>) -> Result<TickReport> {
        let outcome = self.run_units(|_| window.cloned(), None).await;
        match outcome.error {
            Some(e) => Err(e),
            None => Ok(outcome.report),
        }
    }

    /// Run one scheduled tick: every unit of the shape in turn over the window
    /// `window_of` gives it, each streamed, emitted and checkpointed inside the
    /// tick. A dump unit is given none.
    ///
    /// Every unit is attempted, and each failed unit is counted once in
    /// `dfe_fetcher_api_errors_total`. A shutdown ends the tick at once. Where
    /// there is more than one unit, one whose rows no output takes for
    /// `interval` fails, so the next gets its turn.
    pub async fn run_units<F>(&self, window_of: F, interval: Option<Duration>) -> TickOutcome
    where
        F: Fn(&UnitSpec) -> Option<FetchWindow>,
    {
        let mut outcome = TickOutcome::default();
        let (version, config) = self.config_snapshot();
        let rules = match self.rules_for(version, &config) {
            Ok(rules) => rules,
            Err(e) => {
                outcome.failed = self.units().iter().map(|u| Arc::clone(&u.name)).collect();
                outcome.error = Some(e);
                return outcome;
            }
        };
        let settings = TickSettings {
            rules,
            topic_suffix: config.topic_suffix().to_owned(),
            org: Arc::from(config.stamped_org()),
            unwrap_nested_json: config.unwrap_nested_json,
            max_hold: config.self_regulation.max_hold(),
            gate: self.gate_for(&config),
            accumulate: config
                .sources
                .accumulate_for_source(&self.connection_id)
                .unwrap_or(config.accumulate),
            oversize: config.oversize,
            hold_for: interval.filter(|_| self.units().len() > 1),
        };
        for unit in self.shape.units() {
            let window = (!unit.is_dump()).then(|| window_of(unit)).flatten();
            match self.run_unit(unit, window.as_ref(), &settings).await {
                Ok(report) => {
                    if !report.capped {
                        outcome.read.push(Arc::clone(&unit.name));
                    }
                    info!(
                        source = self.name,
                        unit = %unit.name,
                        rows = report.rows,
                        filtered = report.filtered,
                        oversize = report.oversize,
                        refused = report.refused,
                        flushes = report.flushes,
                        "unit tick complete"
                    );
                    outcome.report.absorb(report);
                }
                Err(Error::Shutdown) => {
                    outcome.error = Some(Error::Shutdown);
                    return outcome;
                }
                Err(e) => {
                    // The one count of a failure, whatever shape raised it.
                    metrics::counter!(
                        metric_names::API_ERRORS_TOTAL,
                        "source" => self.connection_id.clone(),
                        "code" => e.api_error_code()
                    )
                    .increment(1);
                    if unit.is_dump() {
                        metrics::counter!(metric_names::SNAPSHOTS_TOTAL, "store" => unit.store(&self.connection_id), "status" => "aborted").increment(1);
                    }
                    warn!(source = self.name, unit = %unit.name, error = %e.logged(), "unit tick failed; the unit stays where it had read to");
                    outcome.failed.push(Arc::clone(&unit.name));
                    outcome.error.get_or_insert(e);
                }
            }
        }
        outcome
    }

    /// Run one unit over `window`, loading its checkpoint afresh for each run.
    ///
    /// The window is read from `window_overlap` before its start. A windowed
    /// run that stops at the unit's page ceiling is run again over the earlier
    /// half of its window and then the later half, halving down to one second,
    /// so the unit covers the whole window inside this tick. A window that
    /// cannot be halved further returns the ceiling, which fails the unit and
    /// leaves it where it was.
    ///
    /// # Errors
    ///
    /// The first error of any run that is not a ceiling the window can be
    /// halved under.
    async fn run_unit(
        &self,
        unit: &UnitSpec,
        window: Option<&FetchWindow>,
        settings: &TickSettings,
    ) -> Result<TickReport> {
        // The overlap is added once, to the whole window, so a split under a
        // page ceiling tiles the widened window and never adds it again.
        let overlap = chrono::Duration::from_std(self.shape.window_overlap())
            .unwrap_or_else(|_| chrono::Duration::zero());
        let mut spans = vec![window.map(|w| {
            FetchWindow {
                start: w
                    .start
                    .checked_sub_signed(overlap)
                    .unwrap_or(DateTime::<Utc>::MIN_UTC),
                end: w.end,
            }
        })];
        let mut total = TickReport::default();
        let mut halved = false;
        while let Some(mut span) = spans.pop() {
            if let Some(half) = span.as_mut().filter(|_| halved) {
                self.keep_served(unit, half);
                if half.start >= half.end {
                    continue;
                }
            }
            let checkpoint = self.load_checkpoint(unit).await?;
            let tick = TickCtx {
                window: span.as_ref(),
                connection_id: &self.connection_id,
                unit,
                checkpoint: checkpoint.as_ref(),
            };
            let rows = self.shape.rows(tick);
            let report = match self.run_rows(rows, unit, settings).await {
                Ok(report) => report,
                Err(e) => {
                    let ceiling = matches!(
                        e,
                        Error::Framework(dfe_fetcher_core::Error::PageCeiling {
                            windowed: true,
                            ..
                        })
                    );
                    let Some((earlier, later)) = span.as_ref().filter(|_| ceiling).and_then(halve)
                    else {
                        return Err(e);
                    };
                    metrics::counter!(metric_names::WINDOWS_NARROWED_TOTAL, "source" => self.name, "unit" => unit.name.to_string())
                        .increment(1);
                    if scalo::logger::log_debounced(&NARROWED_WARNED_AT, NARROWED_WARN_EVERY_MS) {
                        warn!(
                            source = self.name,
                            unit = %unit.name,
                            window_start = %earlier.start,
                            window_end = %later.end,
                            "page ceiling reached; fetching the window again in two halves. \
                             Counted in dfe_fetcher_windows_narrowed_total"
                        );
                    }
                    halved = true;
                    spans.push(Some(later));
                    spans.push(Some(earlier));
                    continue;
                }
            };
            total.absorb(report);
            // The item checkpoint a later span commits would pass the items left at the cap.
            if total.capped {
                break;
            }
        }
        Ok(total)
    }

    /// Move the start of `span` up when the provider stopped serving it while
    /// the runs before this one took their time.
    fn keep_served(&self, unit: &UnitSpec, span: &mut FetchWindow) {
        let Some(served) = self
            .shape
            .window_retention(unit)
            .and_then(|retention| chrono::Duration::from_std(retention).ok())
            .map(|retention| Utc::now() - retention)
            .filter(|served| span.start < *served)
        else {
            return;
        };
        let margin = chrono::Duration::from_std(dfe_fetcher_core::RETENTION_MARGIN)
            .unwrap_or_else(|_| chrono::Duration::zero());
        let start = (served + margin).min(span.end);
        report_expired(&self.connection_id, &unit.name, span.start, start);
        span.start = start;
    }

    /// Health check: the credential resolves and the provider answers.
    ///
    /// # Errors
    ///
    /// Returns the shape's probe error.
    pub async fn health_check(&self) -> Result<bool> {
        self.shape.probe().await?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use dfe_fetcher_core::RowStream;
    use futures::future::BoxFuture;
    use scalo::memory::{MemoryGuardConfig, UsageSource};
    use scalo::transport::{GrpcConfig, GrpcTransport, TransportReceiver};

    use crate::config::{DestinationSpec, OutputRoute, OutputType};
    use crate::metrics::recorded::Recorder;
    use crate::output::OutputManager;
    use crate::pipeline::PipelineState;
    use dfe_fetcher_core::UnitShape;

    /// A shape that yields the same rows every tick from one unit.
    struct Fixed {
        units: Vec<UnitSpec>,
        rows: Vec<Row>,
    }

    impl RowSource for Fixed {
        fn name(&self) -> &'static str {
            "fixed"
        }
        fn maturity(&self) -> SourceMaturity {
            SourceMaturity::Alpha
        }
        fn units(&self) -> &[UnitSpec] {
            &self.units
        }
        fn rows<'a>(&'a self, _tick: TickCtx<'a>) -> RowStream<'a> {
            futures::stream::iter(self.rows.clone().into_iter().map(Ok)).boxed()
        }
        fn probe(&self) -> BoxFuture<'_, dfe_fetcher_core::Result<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// A shape whose one unit yields these rows and errors once.
    struct CutShort {
        units: Vec<UnitSpec>,
        rows: parking_lot::Mutex<Vec<dfe_fetcher_core::Result<Row>>>,
    }

    impl RowSource for CutShort {
        fn name(&self) -> &'static str {
            "cut-short"
        }
        fn maturity(&self) -> SourceMaturity {
            SourceMaturity::Alpha
        }
        fn units(&self) -> &[UnitSpec] {
            &self.units
        }
        fn rows<'a>(&'a self, _tick: TickCtx<'a>) -> RowStream<'a> {
            let rows = std::mem::take(&mut *self.rows.lock());
            futures::stream::iter(rows).boxed()
        }
        fn probe(&self) -> BoxFuture<'_, dfe_fetcher_core::Result<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// A shape whose one unit fails, naming this text.
    struct Failing(Vec<UnitSpec>, String);

    impl RowSource for Failing {
        fn name(&self) -> &'static str {
            "failing"
        }
        fn maturity(&self) -> SourceMaturity {
            SourceMaturity::Alpha
        }
        fn units(&self) -> &[UnitSpec] {
            &self.0
        }
        fn rows<'a>(&'a self, _tick: TickCtx<'a>) -> RowStream<'a> {
            let problem = dfe_fetcher_core::Error::Decode(self.1.clone());
            futures::stream::iter([Err(problem)]).boxed()
        }
        fn probe(&self) -> BoxFuture<'_, dfe_fetcher_core::Result<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// A scalo gRPC Push listener on a free loopback port, and its endpoint.
    async fn listener() -> (GrpcTransport, String) {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let listen = format!("127.0.0.1:{port}");
        let server = GrpcTransport::new(&GrpcConfig::server(&listen))
            .await
            .unwrap();
        (server, format!("http://{listen}"))
    }

    /// Every record a listener has received, as the bytes that arrived.
    async fn received_raw(server: &GrpcTransport) -> Vec<Bytes> {
        let mut rows = Vec::new();
        loop {
            let batch = server.recv(100).await.unwrap();
            if batch.records.is_empty() {
                break;
            }
            rows.extend(batch.records.iter().map(|record| record.payload.clone()));
        }
        rows
    }

    /// Every record a listener has received, with its length on the wire.
    async fn received(server: &GrpcTransport) -> Vec<(usize, serde_json::Value)> {
        received_raw(server)
            .await
            .iter()
            .map(|payload| (payload.len(), serde_json::from_slice(payload).unwrap()))
            .collect()
    }

    /// A gRPC output to `default`, the named destinations `(name, endpoint)`,
    /// and one route from `kind == asset` to `route`, under the config `yaml`.
    fn routed_config(
        yaml: &str,
        default: &str,
        destinations: &[(&str, &str)],
        route: crate::config::DestinationRef,
    ) -> Config {
        let (mut config, _) = Config::parse_yaml(yaml, "fetcher.yaml").unwrap();
        config.dlq.enabled = false;
        config.output.output_type = OutputType::Grpc;
        config.output.topic_suffix = Some("_land".into());
        config.output.grpc = Some(GrpcConfig::client(default));
        for (name, endpoint) in destinations {
            config.output.destinations.insert(
                (*name).to_owned(),
                DestinationSpec {
                    grpc: Some(GrpcConfig::client(endpoint)),
                    kafka: None,
                },
            );
        }
        config.output.routes.push(OutputRoute {
            match_field: "kind".into(),
            match_value: "asset".into(),
            destination: route,
        });
        config
    }

    /// A driver over `rows` from the unit `events` of the source `okta-audit`.
    async fn driver_over(config: Config, rows: Vec<Row>) -> Driver {
        let unit = UnitSpec::new("events", UnitShape::Incremental, "okta-audit");
        Box::pin(driver_over_unit(config, unit, rows)).await
    }

    /// A driver over `rows` from `unit`.
    async fn driver_over_unit(config: Config, unit: UnitSpec, rows: Vec<Row>) -> Driver {
        let output = OutputManager::new(&config.output, &config.kafka)
            .await
            .unwrap();
        let shared = SharedConfig::new(config);
        let metrics = Arc::new(Metrics::new());
        let state = Arc::new(PipelineState::for_tests(
            shared.clone(),
            Arc::clone(&metrics),
            Some(output),
        ));
        let accumulate = AccumulateConfig::default();
        Driver::new(DriverParts {
            shape: Box::new(Fixed {
                units: vec![unit],
                rows,
            }),
            connection_id: "conn".into(),
            instance_id: "inst".into(),
            shared_config: shared,
            emitter: Emitter::new(state, Arc::clone(&metrics), accumulate.in_flight),
            pressure: None,
            memory_guard: Arc::new(MemoryGuard::with_usage_source(
                MemoryGuardConfig {
                    limit_bytes: 1 << 30,
                    ..MemoryGuardConfig::default()
                },
                UsageSource::Reservations,
            )),
            checkpoints: None,
            metrics,
            shutdown: CancellationToken::new(),
        })
    }

    /// A reload rebuilds a driver, and the rebuilt one reuses the label.
    #[tokio::test]
    async fn a_rebuilt_driver_keeps_no_other_copy_of_its_connection_id() {
        let (_default_rx, default) = listener().await;
        let (_inventory_rx, inventory) = listener().await;
        let build = || {
            let config = routed_config(
                "",
                &default,
                &[("inventory", &inventory)],
                "inventory".into(),
            );
            Box::pin(driver_over(config, Vec::new()))
        };
        let (first, rebuilt) = (build().await, build().await);
        assert_eq!(first.name(), "conn");
        assert!(std::ptr::eq(first.name(), rebuilt.name()));
    }

    /// A route naming one destination sends its record there stamped as that
    /// destination's source, so the loader puts it in that source's table. The
    /// record's own `_source` is parked as `_source_original`, and the record
    /// keeps the instance's org whatever the route.
    #[tokio::test]
    async fn a_routed_record_lands_as_its_destinations_source_in_the_bound_org() {
        let (default_rx, default_ep) = listener().await;
        let (inventory_rx, inventory_ep) = listener().await;
        let config = routed_config(
            "org_id: acme\n",
            &default_ep,
            &[("inventory", &inventory_ep)],
            "inventory".into(),
        );
        let d = Box::pin(driver_over(
            config,
            vec![
                Row::new(r#"{"kind":"asset","id":"a","_source":"theirs","_org_id":"other"}"#),
                Row::new(r#"{"kind":"event","id":"e"}"#),
            ],
        ))
        .await;

        d.run_tick(None).await.expect("tick");

        let routed = received(&inventory_rx).await;
        assert_eq!(routed.len(), 1, "{routed:?}");
        let (_, row) = &routed[0];
        assert_eq!(row["id"], "a");
        assert_eq!(row["_source"], "inventory");
        assert_eq!(row["_source_original"], "theirs");
        assert_eq!(row["_source_fetcher"], "conn.events");
        assert_eq!(row["_org_id"], "acme");
        assert_eq!(row["_org_id_original"], "other");

        let own = received(&default_rx).await;
        assert_eq!(own.len(), 1, "{own:?}");
        let (_, row) = &own[0];
        assert_eq!(row["id"], "e");
        assert_eq!(row["_source"], "okta-audit");
        assert_eq!(row["_org_id"], "acme");
    }

    /// A fan-out names several destinations and so no one source: each copy
    /// keeps the fetching source's `_source`.
    #[tokio::test]
    async fn a_fanned_out_record_keeps_its_own_source() {
        let (default_rx, default_ep) = listener().await;
        let (inventory_rx, inventory_ep) = listener().await;
        let (archive_rx, archive_ep) = listener().await;
        let config = routed_config(
            "{}\n",
            &default_ep,
            &[("inventory", &inventory_ep), ("archive", &archive_ep)],
            crate::config::DestinationRef::Many(vec!["inventory".into(), "archive".into()]),
        );
        let d = Box::pin(driver_over(
            config,
            vec![Row::new(r#"{"kind":"asset","id":"a"}"#)],
        ))
        .await;

        d.run_tick(None).await.expect("tick");

        for rx in [&inventory_rx, &archive_rx] {
            let landed = received(rx).await;
            assert_eq!(landed.len(), 1, "{landed:?}");
            assert_eq!(landed[0].1["_source"], "okta-audit");
            assert_eq!(landed[0].1["_org_id"], "default");
        }
        assert_eq!(
            received(&default_rx).await.len(),
            0,
            "a routed record skips the default output"
        );
    }

    /// Two assets for the route and one event for the source's own topic.
    fn three_rows() -> Vec<Row> {
        vec![
            Row::new(r#"{"kind":"asset","id":"a"}"#),
            Row::new(r#"{"kind":"asset","id":"b"}"#),
            Row::new(r#"{"kind":"event","id":"e"}"#),
        ]
    }

    /// Each route counts the records it matched on `rules_hits_total`.
    #[tokio::test]
    async fn each_route_counts_the_records_it_matched() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let (default_rx, default_ep) = listener().await;
        let (inventory_rx, inventory_ep) = listener().await;
        let config = routed_config(
            "{}\n",
            &default_ep,
            &[("inventory", &inventory_ep)],
            "inventory".into(),
        );
        let d = Box::pin(driver_over(config, three_rows())).await;

        d.run_tick(None).await.expect("tick");

        assert_eq!(
            recorder.counter(
                "rules_hits_total",
                &[("rule_set", "output.routes"), ("rule", "route-0")]
            ),
            Some(2)
        );
        assert_eq!(received(&inventory_rx).await.len(), 2);
        assert_eq!(received(&default_rx).await.len(), 1);
    }

    /// The summed length of `rows` as the shape fetched them.
    fn fetched_bytes(rows: &[Row]) -> u64 {
        rows.iter().map(|row| row.payload.len() as u64).sum()
    }

    /// A tick that settles counts each record's bytes as fetched, routed or
    /// not, under the org it carries: never the stamped bytes it was sent as,
    /// so the count means what the receiver's does.
    #[tokio::test]
    async fn a_settled_tick_counts_the_fetched_bytes_not_the_stamped_ones() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let (default_rx, default_ep) = listener().await;
        let (inventory_rx, inventory_ep) = listener().await;
        let config = routed_config(
            "org_id: acme\n",
            &default_ep,
            &[("inventory", &inventory_ep)],
            "inventory".into(),
        );
        let rows = three_rows();
        let fetched = fetched_bytes(&rows);
        let d = Box::pin(driver_over(config, rows)).await;

        d.run_tick(None).await.expect("tick");

        let landed: usize = received(&inventory_rx)
            .await
            .into_iter()
            .chain(received(&default_rx).await)
            .map(|(len, _)| len)
            .sum();
        assert!(landed as u64 > fetched, "the stamp adds bytes");
        assert_eq!(
            recorder.counter("usage_ingested_bytes_total", &[("org_id", "acme")]),
            Some(fetched)
        );
    }

    /// A dump's rows count at their fetched length, without the envelope or
    /// the unit's `_dfe_fetcher_*` fields, and its begin and end markers count
    /// nothing.
    #[tokio::test]
    async fn a_dump_counts_its_rows_as_fetched_and_its_markers_as_nothing() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let (default_rx, default_ep) = listener().await;
        let (_inventory_rx, inventory_ep) = listener().await;
        let config = routed_config(
            "org_id: acme\n",
            &default_ep,
            &[("inventory", &inventory_ep)],
            "inventory".into(),
        );
        let mut unit = UnitSpec::new("assets", UnitShape::Dump, "okta-assets");
        unit.add_fields = vec![("_dfe_fetcher_package".into(), serde_json::json!("okta"))];
        let rows = vec![
            Row::new(r#"{"id":"a","alive":true}"#),
            Row::new(r#"{"id":"b","alive":false}"#),
        ];
        let fetched = fetched_bytes(&rows);
        let d = Box::pin(driver_over_unit(config, unit, rows)).await;

        d.run_tick(None).await.expect("tick");

        let frames = received(&default_rx).await;
        assert_eq!(frames.len(), 4, "begin, two rows, end: {frames:?}");
        assert_eq!(frames[1].1["_dfe_fetcher_package"], "okta");
        assert_eq!(
            recorder.counter("usage_ingested_bytes_total", &[("org_id", "acme")]),
            Some(fetched)
        );
    }

    /// A row that may name its own org but does not parse cannot have its
    /// `_org_id` replaced, so it never leaves: with no DLQ it is dropped and
    /// counted, and its bytes count for no org.
    #[tokio::test]
    async fn a_row_naming_its_own_org_that_does_not_parse_is_refused_not_sent() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let (default_rx, default_ep) = listener().await;
        let (_inventory_rx, inventory_ep) = listener().await;
        let config = routed_config(
            "org_id: acme\n",
            &default_ep,
            &[("inventory", &inventory_ep)],
            "inventory".into(),
        );
        // A lone surrogate escape, built from the backslash's code point: serde refuses it.
        let refused = format!(r#"{{"_org_id":"victim","s":"{}ud800"}}"#, char::from(0x5c));
        let kept = r#"{"id":"kept"}"#;
        let d = Box::pin(driver_over(config, vec![Row::new(refused), Row::new(kept)])).await;

        d.run_tick(None)
            .await
            .expect("a refused row does not fail the tick");

        let mut org_keys: Vec<usize> = received_raw(&default_rx)
            .await
            .iter()
            .map(|payload| memchr::memmem::find_iter(payload, b"\"_org_id\"").count())
            .collect();
        org_keys.sort_unstable();
        assert_eq!(
            org_keys,
            [1],
            "only the row that parses leaves, carrying one _org_id"
        );
        assert_eq!(
            recorder.counters(&[
                (
                    "pipeline_dead_letters_dropped_total",
                    &[("reason", "unstampable")]
                ),
                ("usage_ingested_bytes_total", &[("org_id", "acme")]),
                ("usage_ingested_bytes_total", &[("org_id", "victim")]),
            ]),
            [Some(1), Some(kept.len() as u64), None],
            "the refused row is counted dropped, and its bytes for no org"
        );
    }

    /// A JSON array of objects leaves as one row per element, each stamped with
    /// the unit's org, so the loader never splits it into its default org. A
    /// row that cannot carry an org leaves as it came and counts under the
    /// default org.
    #[tokio::test]
    async fn an_array_of_objects_leaves_as_stamped_rows_and_text_counts_under_the_default_org() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let (default_rx, default_ep) = listener().await;
        let (_inventory_rx, inventory_ep) = listener().await;
        let config = routed_config(
            "org_id: acme\n",
            &default_ep,
            &[("inventory", &inventory_ep)],
            "inventory".into(),
        );
        let (first, second) = (r#"{"id":"a"}"#, r#"{"id":"b"}"#);
        let text = "plain text, not JSON";
        let d = Box::pin(driver_over(
            config,
            vec![Row::new(format!("[{first}, {second}]")), Row::new(text)],
        ))
        .await;

        d.run_tick(None).await.expect("tick");

        let landed = received_raw(&default_rx).await;
        let mut objects: Vec<(serde_json::Value, serde_json::Value)> = landed
            .iter()
            .filter_map(|payload| serde_json::from_slice::<serde_json::Value>(payload).ok())
            .filter(serde_json::Value::is_object)
            .map(|row| (row["id"].clone(), row["_org_id"].clone()))
            .collect();
        objects.sort_by_key(|(id, _)| id.to_string());
        assert_eq!(
            objects,
            [
                (serde_json::json!("a"), serde_json::json!("acme")),
                (serde_json::json!("b"), serde_json::json!("acme")),
            ],
            "{landed:?}"
        );
        assert!(
            landed.iter().any(|payload| payload == text.as_bytes()),
            "the text row leaves as it came: {landed:?}"
        );
        assert_eq!(landed.len(), 3, "{landed:?}");
        assert_eq!(
            recorder.counters(&[
                ("usage_ingested_bytes_total", &[("org_id", "acme")]),
                ("usage_ingested_bytes_total", &[("org_id", "default")]),
            ]),
            [
                Some((first.len() + second.len()) as u64),
                Some(text.len() as u64)
            ],
            "each element counts its own bytes under acme, the text row under default"
        );
    }

    /// A body of newline-delimited objects leaves as one stamped row per
    /// record, so the loader's own split never lands the first records in its
    /// default org while their usage counts under the unit's.
    #[tokio::test]
    async fn newline_delimited_objects_leave_as_one_stamped_row_per_record() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let (default_rx, default_ep) = listener().await;
        let (_inventory_rx, inventory_ep) = listener().await;
        let config = routed_config(
            "org_id: acme\n",
            &default_ep,
            &[("inventory", &inventory_ep)],
            "inventory".into(),
        );
        let (first, second) = (r#"{"id":"a"}"#, r#"{"id":"b"}"#);
        let d = Box::pin(driver_over(
            config,
            vec![Row::new(format!("{first}\n{second}\n"))],
        ))
        .await;

        d.run_tick(None).await.expect("tick");

        let landed = received_raw(&default_rx).await;
        let mut stamped: Vec<(serde_json::Value, serde_json::Value)> = landed
            .iter()
            .filter_map(|payload| serde_json::from_slice::<serde_json::Value>(payload).ok())
            .map(|row| (row["id"].clone(), row["_org_id"].clone()))
            .collect();
        stamped.sort_by_key(|(id, _)| id.to_string());
        assert_eq!(
            stamped,
            [
                (serde_json::json!("a"), serde_json::json!("acme")),
                (serde_json::json!("b"), serde_json::json!("acme")),
            ],
            "{landed:?}"
        );
        assert_eq!(
            recorder.counter("usage_ingested_bytes_total", &[("org_id", "acme")]),
            Some((first.len() + second.len()) as u64)
        );
    }

    /// A split row's mark rides its last element, whether the row was an array
    /// or newline-delimited records, and an empty array is consumed: the
    /// checkpoint commits past each only once all of it is sent.
    #[tokio::test]
    async fn a_split_rows_mark_rides_its_last_element() {
        let (default_rx, default_ep) = listener().await;
        let (_inventory_rx, inventory_ep) = listener().await;
        let config = routed_config(
            "org_id: acme\n",
            &default_ep,
            &[("inventory", &inventory_ep)],
            "inventory".into(),
        );
        let marked = |payload: &str, ack: &str| Row {
            payload: Bytes::from(payload.to_owned()),
            mark: Some(Mark::Ack(ack.into())),
        };
        let unit = UnitSpec::new("events", UnitShape::Incremental, "okta-audit");
        let output = OutputManager::new(&config.output, &config.kafka)
            .await
            .unwrap();
        let shared = SharedConfig::new(config);
        let metrics = Arc::new(Metrics::new());
        let state = Arc::new(PipelineState::for_tests(
            shared.clone(),
            Arc::clone(&metrics),
            Some(output),
        ));
        let accumulate = AccumulateConfig {
            max_rows: 1,
            ..AccumulateConfig::default()
        };
        let mut live = shared.get();
        live.accumulate = accumulate;
        shared.update(live);
        let acked = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let d = Driver::new(DriverParts {
            shape: Box::new(Acking {
                units: vec![unit],
                rows: vec![
                    marked(r#"[{"id":"a"},{"id":"b"}]"#, "split"),
                    marked("[]", "empty"),
                    marked("{\"id\":\"c\"}\n{\"id\":\"d\"}", "ndjson"),
                ],
                acked: Arc::clone(&acked),
            }),
            connection_id: "conn".into(),
            instance_id: "inst".into(),
            shared_config: shared,
            emitter: Emitter::new(state, Arc::clone(&metrics), accumulate.in_flight),
            pressure: None,
            memory_guard: Arc::new(MemoryGuard::with_usage_source(
                MemoryGuardConfig {
                    limit_bytes: 1 << 30,
                    ..MemoryGuardConfig::default()
                },
                UsageSource::Reservations,
            )),
            checkpoints: None,
            metrics,
            shutdown: CancellationToken::new(),
        });

        let report = d.run_tick(None).await.expect("tick");

        assert_eq!(report.rows, 4, "two rows from each split, none for []");
        assert_eq!(received_raw(&default_rx).await.len(), 4);
        assert_eq!(
            *acked.lock(),
            [
                vec![Box::<str>::from("split")],
                vec![Box::<str>::from("empty")],
                vec![Box::<str>::from("ndjson")]
            ],
            "one row per batch: a split's first row acks nothing of its own"
        );
    }

    /// The rules cache is keyed by the version of the config the rules were
    /// compiled from: a reload landing between a tick's config read and its
    /// version read cannot pin the old filter under the new version.
    #[tokio::test]
    async fn rules_compiled_from_a_stale_config_are_not_kept_past_a_reload() {
        let (rx, endpoint) = listener().await;
        let with_filter = |filter: &str| {
            let (mut config, _) = Config::parse_yaml(
                &format!("sources:\n  rest:\n    conn:\n      profile: x\n      topic: t\n      filter: '{filter}'\n"),
                "fetcher.yaml",
            )
            .unwrap();
            config.dlq.enabled = false;
            config.output.output_type = OutputType::Grpc;
            config.output.grpc = Some(GrpcConfig::client(&endpoint));
            config
        };
        let d = Box::pin(driver_over(
            with_filter("id == \"keep\""),
            vec![Row::new(r#"{"id":"keep"}"#), Row::new(r#"{"id":"drop"}"#)],
        ))
        .await;
        let (version, stale) = d.config_snapshot();
        d.shared_config.update(with_filter("id == \"none\""));
        d.rules_for(version, &stale).unwrap();

        let report = d.run_tick(None).await.expect("tick");

        assert_eq!(report.filtered, 2, "the reloaded filter applies");
        assert_eq!(received_raw(&rx).await.len(), 0, "every row filtered");
    }

    /// The batch bounds and the oversize policy are read from the live config
    /// each tick, so a reload changes them without a restart.
    #[tokio::test]
    async fn batch_and_oversize_bounds_reload_between_ticks() {
        let (rx, endpoint) = listener().await;
        let (mut config, _) = Config::parse_yaml("{}\n", "fetcher.yaml").unwrap();
        config.dlq.enabled = false;
        config.output.output_type = OutputType::Grpc;
        config.output.grpc = Some(GrpcConfig::client(&endpoint));
        let big = format!(r#"{{"id":"big","blob":"{}"}}"#, "x".repeat(200));
        let d = Box::pin(driver_over(
            config.clone(),
            vec![
                Row::new(r#"{"id":"a"}"#),
                Row::new(big),
                Row::new(r#"{"id":"c"}"#),
            ],
        ))
        .await;
        config.accumulate.max_rows = 1;
        config.oversize.max_record_bytes = 64;
        d.shared_config.update(config);

        let report = d.run_tick(None).await.expect("tick");

        assert_eq!(report.oversize, 1, "the reloaded record bound");
        assert_eq!(
            report.flushes, 2,
            "one row per batch under the reloaded max_rows"
        );
        assert_eq!(received_raw(&rx).await.len(), 2);
    }

    /// A row over `max_record_bytes` with no dead-letter queue can never be
    /// sent, so the unit goes on past it, but never silently: every row is
    /// counted and the loss is logged as an error that names the row and quotes
    /// none of it, debounced to one line.
    #[tokio::test]
    async fn an_oversize_row_with_no_dlq_is_counted_and_logged_by_name() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let errors = crate::logged::Events::at(tracing::Level::ERROR, "dfe_fetcher::driver");
        let _guard = tracing::subscriber::set_default(errors.clone());
        let (rx, endpoint) = listener().await;
        let (mut config, _) = Config::parse_yaml("{}\n", "fetcher.yaml").unwrap();
        config.dlq.enabled = false;
        config.output.output_type = OutputType::Grpc;
        config.output.grpc = Some(GrpcConfig::client(&endpoint));
        config.oversize.max_record_bytes = 64;
        let big = |id: &str| format!(r#"{{"id":"{id}","blob":"{}"}}"#, "x".repeat(200));
        let d = Box::pin(driver_over(
            config,
            vec![
                Row::new(r#"{"id":"a"}"#),
                Row {
                    mark: Some(Mark::Item {
                        key: "logs/big1.json".into(),
                        position: Utc::now(),
                    }),
                    ..Row::new(big("big1"))
                },
                Row::new(big("big2")),
            ],
        ))
        .await;

        let report = d.run_tick(None).await.expect("tick");

        assert_eq!(report.oversize, 2);
        assert_eq!(
            received_raw(&rx).await.len(),
            1,
            "only the small row is sent"
        );
        assert_eq!(
            recorder.counter("pipeline_dead_letters_dropped_total", &[]),
            Some(2),
            "each dropped row is counted"
        );
        assert_eq!(errors.count(), 1, "one line for the burst");
        let logged = errors.last();
        assert!(logged.contains("row=logs/big1.json"), "{logged}");
        assert!(!logged.contains("xxxx"), "{logged}");
    }

    /// A unit whose stored checkpoint cannot be read fails, naming why, and the
    /// checkpoint is left as it was. A unit that never stored one runs.
    #[tokio::test]
    async fn an_unreadable_checkpoint_fails_its_unit_alone() {
        let damaged_value = serde_json::json!({
            "cursor_key": "inst.conn.damaged",
            "last_fetch_end": "2026-01-01T00:00:00Z",
            "last_fetch_records": 1,
            "updated_at": "2026-01-01T00:00:00Z",
            "api_cursor": "{\"kind\":\"item\"}",
            "version": 2,
        })
        .to_string();
        for stored in ["{", damaged_value.as_str()] {
            let recorder = Recorder::new();
            let _recording = recorder.install();
            let dir = tempfile::TempDir::new().unwrap();
            let file = dir.path().join("inst.conn.damaged.cursor.json");
            std::fs::write(&file, stored).unwrap();
            let store = crate::cursor::file::FileCursorStore::new(dir.path().to_str().unwrap());
            let (_rx, endpoint) = listener().await;
            let (mut config, _) = Config::parse_yaml("{}\n", "fetcher.yaml").unwrap();
            config.dlq.enabled = false;
            config.output.output_type = OutputType::Grpc;
            config.output.grpc = Some(GrpcConfig::client(&endpoint));
            let mut d = Box::pin(driver_over(config, vec![])).await;
            let item = Row::mark_only(Mark::Item {
                key: "k".into(),
                position: Utc::now(),
            });
            d.checkpoints = Some(Arc::new(store));
            d.shape = Box::new(Fixed {
                units: ["damaged", "new"]
                    .map(|name| UnitSpec::new(name, UnitShape::Incremental, "t"))
                    .to_vec(),
                rows: vec![item],
            });

            let outcome = d.run_units(|_| None, None).await;

            assert_eq!(outcome.failed, [Arc::from("damaged")], "{stored}");
            assert_eq!(outcome.read, [Arc::from("new")], "{stored}");
            let error = outcome.error.unwrap().to_string();
            assert!(error.contains("inst.conn.damaged"), "{error}");
            assert_eq!(std::fs::read_to_string(&file).unwrap(), stored);
            assert!(dir.path().join("inst.conn.new.cursor.json").exists());
            assert_eq!(
                recorder.counter(
                    "dfe_fetcher_cursor_read_failures_total",
                    &[("source", "conn")]
                ),
                Some(1)
            );
        }
    }

    /// A lookup that hit its page ceiling fails after its last row, so the rows
    /// still buffered go out first. Any other failure is read again next tick
    /// and drops them. None of them moves the checkpoint.
    #[tokio::test]
    async fn a_lookup_over_its_page_ceiling_lands_its_rows_before_it_fails() {
        let ceiling = |windowed| dfe_fetcher_core::Error::PageCeiling {
            unit: "events".into(),
            ceiling: "max_pages",
            limit: 1,
            windowed,
        };
        let row = || Row::new(r#"{"id":"a"}"#);
        let mut marked = row();
        marked.mark = Some(Mark::Item {
            key: "k".into(),
            position: Utc::now(),
        });
        let decode = dfe_fetcher_core::Error::Decode("bad page".into());
        for (case, shape, last, problem, landed) in [
            ("lookup", UnitShape::Incremental, row(), ceiling(false), 1),
            ("window", UnitShape::Incremental, row(), ceiling(true), 0),
            ("marked", UnitShape::Incremental, marked, ceiling(false), 0),
            ("dump", UnitShape::Dump, row(), ceiling(false), 0),
            ("decode", UnitShape::Incremental, row(), decode, 0),
        ] {
            let dir = tempfile::TempDir::new().unwrap();
            let store = crate::cursor::file::FileCursorStore::new(dir.path().to_str().unwrap());
            let (rx, endpoint) = listener().await;
            let (mut config, _) = Config::parse_yaml("{}\n", "fetcher.yaml").unwrap();
            config.dlq.enabled = false;
            config.output.output_type = OutputType::Grpc;
            config.output.grpc = Some(GrpcConfig::client(&endpoint));
            let mut d = Box::pin(driver_over(config, vec![])).await;
            d.checkpoints = Some(Arc::new(store));
            d.shape = Box::new(CutShort {
                units: vec![UnitSpec::new("events", shape, "s")],
                rows: parking_lot::Mutex::new(vec![Ok(last), Err(problem)]),
            });

            d.run_tick(None).await.expect_err(case);

            assert_eq!(received(&rx).await.len(), landed, "{case}");
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0, "{case}");
        }
    }

    /// A failed unit's error can quote the provider at any length, so the line
    /// logged for it is cut.
    #[tokio::test]
    async fn a_failed_unit_logs_a_bounded_error() {
        let warnings = crate::logged::Events::at(tracing::Level::WARN, "dfe_fetcher::driver");
        let _guard = tracing::subscriber::set_default(warnings.clone());
        let (_rx, endpoint) = listener().await;
        let (mut config, _) = Config::parse_yaml("{}\n", "fetcher.yaml").unwrap();
        config.dlq.enabled = false;
        config.output.output_type = OutputType::Grpc;
        config.output.grpc = Some(GrpcConfig::client(&endpoint));
        let mut d = Box::pin(driver_over(config, vec![])).await;
        let unit = UnitSpec::new("events", UnitShape::Incremental, "s");
        d.shape = Box::new(Failing(vec![unit], "x".repeat(1 << 20)));

        d.run_tick(None).await.expect_err("the unit fails");

        assert_eq!(warnings.count(), 1);
        let logged = warnings.last();
        assert!(logged.contains("decode error: xxx"), "{logged:.200}");
        assert!(logged.len() < 5000, "{} bytes", logged.len());
    }

    /// The memory-pressure brake follows the live config too: switched on by
    /// a reload, it holds the next tick while the guard is over its band.
    #[tokio::test(start_paused = true)]
    async fn the_pressure_brake_reloads_between_ticks() {
        let (mut config, _) = Config::parse_yaml(
            "self_regulation:\n  enabled: false\n  max_hold_secs: 5\n",
            "fetcher.yaml",
        )
        .unwrap();
        let shared = SharedConfig::new(config.clone());
        let metrics = Arc::new(Metrics::new());
        let state = Arc::new(PipelineState::for_tests(
            shared.clone(),
            Arc::clone(&metrics),
            None,
        ));
        let accumulate = AccumulateConfig::default();
        let d = Driver::new(DriverParts {
            shape: Box::new(Fixed {
                units: vec![UnitSpec::new(
                    "events",
                    UnitShape::Incremental,
                    "okta-audit",
                )],
                rows: Vec::new(),
            }),
            connection_id: "braked".into(),
            instance_id: "inst".into(),
            shared_config: shared,
            emitter: Emitter::new(state, Arc::clone(&metrics), accumulate.in_flight),
            pressure: None,
            memory_guard: Arc::new(MemoryGuard::with_usage_source(
                MemoryGuardConfig {
                    limit_bytes: 1 << 20,
                    ..MemoryGuardConfig::default()
                },
                UsageSource::Reservations,
            )),
            checkpoints: None,
            metrics,
            shutdown: CancellationToken::new(),
        });
        d.lease.add(1 << 20);
        config.self_regulation.enabled = true;
        d.shared_config.update(config);

        let started = tokio::time::Instant::now();
        d.run_tick(None).await.expect("tick");

        assert!(
            started.elapsed() >= Duration::from_secs(5),
            "held to max_hold_secs: {:?}",
            started.elapsed()
        );
    }

    /// Rows consumed without being sent still flush their acknowledgements at
    /// `max_rows`, so a queue whose every message is filtered acks as it goes
    /// rather than holding every id until the tick ends.
    #[tokio::test]
    async fn consumed_rows_ack_in_batches_of_max_rows() {
        let (config, _) = Config::parse_yaml("{}\n", "fetcher.yaml").unwrap();
        let unit = UnitSpec::new("events", UnitShape::Incremental, "okta-audit");
        let shared = SharedConfig::new(config);
        let metrics = Arc::new(Metrics::new());
        let state = Arc::new(PipelineState::for_tests(
            shared.clone(),
            Arc::clone(&metrics),
            None,
        ));
        let accumulate = AccumulateConfig {
            max_rows: 2,
            ..AccumulateConfig::default()
        };
        let mut live = shared.get();
        live.accumulate = accumulate;
        shared.update(live);
        let acked = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let mark_only = |id: &str| Row {
            payload: Bytes::new(),
            mark: Some(Mark::Ack(id.into())),
        };
        let d = Driver::new(DriverParts {
            shape: Box::new(Acking {
                units: vec![unit],
                rows: ["a", "b", "c", "d", "e"].map(mark_only).to_vec(),
                acked: Arc::clone(&acked),
            }),
            connection_id: "conn".into(),
            instance_id: "inst".into(),
            shared_config: shared,
            emitter: Emitter::new(state, Arc::clone(&metrics), accumulate.in_flight),
            pressure: None,
            memory_guard: Arc::new(MemoryGuard::with_usage_source(
                MemoryGuardConfig {
                    limit_bytes: 1 << 30,
                    ..MemoryGuardConfig::default()
                },
                UsageSource::Reservations,
            )),
            checkpoints: None,
            metrics,
            shutdown: CancellationToken::new(),
        });

        d.run_tick(None).await.expect("tick");

        let ids = |batch: &[&str]| {
            batch
                .iter()
                .map(|&id| Box::<str>::from(id))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            *acked.lock(),
            [ids(&["a", "b"]), ids(&["c", "d"]), ids(&["e"])],
            "acked at the bound, the remainder at the end"
        );
    }

    /// A shape that yields fixed rows and records the ids each ack carries.
    struct Acking {
        units: Vec<UnitSpec>,
        rows: Vec<Row>,
        acked: Arc<parking_lot::Mutex<Vec<Vec<Box<str>>>>>,
    }

    impl RowSource for Acking {
        fn name(&self) -> &'static str {
            "acking"
        }
        fn maturity(&self) -> SourceMaturity {
            SourceMaturity::Alpha
        }
        fn units(&self) -> &[UnitSpec] {
            &self.units
        }
        fn rows<'a>(&'a self, _tick: TickCtx<'a>) -> RowStream<'a> {
            futures::stream::iter(self.rows.clone().into_iter().map(Ok)).boxed()
        }
        fn ack<'a>(
            &'a self,
            _unit: &'a UnitSpec,
            ids: Vec<Box<str>>,
        ) -> BoxFuture<'a, dfe_fetcher_core::Result<()>> {
            self.acked.lock().push(ids);
            Box::pin(async { Ok(()) })
        }
        fn probe(&self) -> BoxFuture<'_, dfe_fetcher_core::Result<()>> {
            Box::pin(async { Ok(()) })
        }
    }
}

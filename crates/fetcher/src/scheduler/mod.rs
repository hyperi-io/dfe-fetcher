// Project:   dfe-fetcher
// File:      crates/fetcher/src/scheduler/mod.rs
// Purpose:   Fetch scheduling with jitter and concurrency control
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Fetch scheduler module.
//!
//! Manages the timing and concurrency of fetch operations across every
//! connection's [`Driver`]. Supports:
//!
//! - Configurable intervals per source (hot-reloaded from shared config)
//! - Jitter to avoid thundering herd (hot-reloaded)
//! - Concurrency limiting across all sources
//! - Graceful shutdown with in-flight fetch completion

mod positions;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{debug, error, info, warn};

use crate::config::resolve::resolve_source_specs;
use crate::config::{Config, MissingCursor, SchedulerConfig, SharedConfig};
use crate::cursor::{CursorStore, CursorValue};
use crate::driver::{Driver, report_expired};
use crate::error::Error;
use crate::metrics::Metrics;
use crate::permit::TickPermit;
use dfe_fetcher_core::{SourceMaturity, UnitSpec};
use scalo::secrets::CredentialError;

use self::positions::{Bounds, UnitWindow};

/// How long a driver gets to stop what it runs: at shutdown, and before a
/// rebuilt source's new driver starts, so a file tailer's last checkpoint is
/// written first.
pub const DRIVER_STOP_TIMEOUT: Duration = Duration::from_secs(10);

/// How soon a sync that did not settle is tried again: a spec that did not
/// resolve, or a generation not yet confirmed stopped.
const SYNC_RETRY: Duration = Duration::from_secs(30);

/// The pipeline readiness a fetch task polls before each tick.
pub type ReadyFn = Arc<dyn Fn() -> bool + Send + Sync>;

/// One connection a config schedules, before its driver is built.
pub struct Planned<S> {
    /// The connection id: the cursor key and the metric and log label.
    pub id: String,
    /// A digest of everything the driver is built from, so a reload that
    /// changes any of it rebuilds the source.
    pub fingerprint: u64,
    /// The per-source interval override.
    pub interval_secs: Option<u64>,
    /// What the factory builds the driver from.
    pub spec: S,
}

/// The digest [`Planned::fingerprint`] holds: `value` serialised with its
/// secrets exposed, so a changed secret spec counts as a change, then hashed
/// so no plaintext outlives the call.
///
/// # Errors
///
/// Returns the serialiser's error.
pub fn fingerprint<T: serde::Serialize>(value: &T) -> serde_json::Result<u64> {
    use std::hash::{Hash, Hasher};
    let bytes = scalo::expose_during(|| serde_json::to_vec(value))?;
    let mut hasher = std::hash::DefaultHasher::new();
    bytes.hash(&mut hasher);
    Ok(hasher.finish())
}

/// Expands a config into the connections it schedules, and builds each
/// one's driver.
pub trait SourceFactory: Send + Sync + 'static {
    /// What one connection's driver is built from.
    type Spec: Send;

    /// Every connection `config` schedules.
    ///
    /// # Errors
    ///
    /// Returns an error when the config's sources do not expand.
    fn plan(&self, config: &Config) -> anyhow::Result<Vec<Planned<Self::Spec>>>;

    /// Build the driver of connection `id`, which shuts down on `cancel`.
    ///
    /// # Errors
    ///
    /// Returns an error when the connection's settings do not build.
    fn build(
        &self,
        id: &str,
        spec: Self::Spec,
        cancel: CancellationToken,
    ) -> anyhow::Result<Driver>;
}

/// One built source, and its fetch task once launched.
struct Running {
    driver: Arc<Driver>,
    fingerprint: u64,
    interval_secs: Option<u64>,
    /// A child of the global shutdown token, held by both the driver and the
    /// fetch task, so stopping one source leaves the rest running.
    cancel: CancellationToken,
    task: Option<tokio::task::JoinHandle<()>>,
}

/// A cancelled generation whose driver is not yet confirmed stopped. No
/// other generation of its source starts until it is.
struct Stopping {
    driver: Arc<Driver>,
    /// `None` once the task has been joined, or while a settle awaits it.
    task: Option<tokio::task::JoinHandle<()>>,
}

/// Every generation of every source, keyed on connection id.
#[derive(Default)]
struct Generations {
    running: HashMap<String, Running>,
    stopping: HashMap<String, Stopping>,
}

/// The sources [`Scheduler::start_sources`] keeps equal to the live config,
/// and the generations still stopping, which shutdown waits for too.
#[derive(Clone)]
pub struct RunningSources {
    generations: Arc<parking_lot::Mutex<Generations>>,
    tasks: TaskTracker,
}

impl RunningSources {
    /// The driver of every running and stopping generation.
    #[must_use]
    pub fn drivers(&self) -> Vec<Arc<Driver>> {
        let generations = self.generations.lock();
        generations
            .running
            .values()
            .map(|r| Arc::clone(&r.driver))
            .chain(generations.stopping.values().map(|s| Arc::clone(&s.driver)))
            .collect()
    }

    /// Wait for every fetch task to end, then stop every driver still held,
    /// both within one [`DRIVER_STOP_TIMEOUT`]. Call once the shutdown token
    /// is cancelled.
    pub async fn shutdown(&self) {
        let deadline = tokio::time::Instant::now() + DRIVER_STOP_TIMEOUT;
        self.tasks.close();
        if tokio::time::timeout_at(deadline, self.tasks.wait())
            .await
            .is_err()
        {
            warn!("a fetch task did not end in time for shutdown");
        }
        // All at once, or the ones that hang keep the rest from being told to stop.
        let drivers = self.drivers();
        let stops = futures::future::join_all(drivers.iter().map(|d| d.stop()));
        if tokio::time::timeout_at(deadline, stops).await.is_err() {
            warn!(
                "a source driver did not stop in time, so its tailer's last checkpoint may be missing"
            );
        }
    }
}

/// Fetch scheduler that coordinates timing and concurrency.
///
/// The scheduler reads `default_interval_secs`, `jitter_percent`, and
/// `default_window_hours` from `SharedConfig` on every tick so that
/// config hot-reloads take effect without a pod restart.
///
/// A tick's window is never wider than `default_window_hours`, or than the
/// time from one tick to the next where that is longer, and a tick that fails
/// is retried over the width that failed, so a source catching up after an
/// outage drains in bounded steps instead of asking for everything at once.
#[derive(Clone)]
pub struct Scheduler {
    shared_config: SharedConfig,
    concurrency_semaphore: Arc<Semaphore>,
    cursor_store: Option<Arc<dyn CursorStore>>,
    instance_id: String,
    tasks: TaskTracker,
}

impl Scheduler {
    /// Create a new scheduler from configuration.
    pub fn new(
        config: &SchedulerConfig,
        shared_config: SharedConfig,
        cursor_store: Option<Arc<dyn CursorStore>>,
        instance_id: String,
    ) -> Self {
        let semaphore = Arc::new(Semaphore::new(config.max_concurrent_fetches));

        Self {
            shared_config,
            concurrency_semaphore: semaphore,
            cursor_store,
            instance_id,
            tasks: TaskTracker::new(),
        }
    }

    /// Spawn a recurring fetch task for one connection's driver.
    ///
    /// The interval and jitter are re-read from `SharedConfig` on each tick
    /// so that config hot-reloads take effect without a restart. The
    /// `source_interval` override (per-source) is baked at spawn time.
    ///
    /// The `is_ready` callback is polled before each fetch. When it returns
    /// `false` (e.g. output transports are backpressured or unhealthy), the
    /// task stalls with a 5-second poll interval instead of fetching and
    /// routing everything to DLQ.
    ///
    /// When a cursor store is configured, the scheduler reads the last fetch
    /// position before each fetch to compute a `FetchWindow`, and writes the
    /// cursor back once the tick has awaited every acknowledgement.
    ///
    /// The task stops the driver before it ends, so joining the returned
    /// handle waits for the driver's last checkpoint.
    pub fn spawn_source_task(
        &self,
        driver: Arc<Driver>,
        source_interval: Option<u64>,
        metrics: Arc<Metrics>,
        shutdown: CancellationToken,
        is_ready: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> tokio::task::JoinHandle<()> {
        let semaphore = Arc::clone(&self.concurrency_semaphore);
        let cursor_store = self.cursor_store.clone();
        let instance_id = self.instance_id.clone();
        let shared_config = self.shared_config.clone();

        let stopping = Arc::clone(&driver);
        let fetch = async move {
            // The cursor key and the per-source metric and log labels are keyed
            // on the CONNECTION id, not the type name, so each account or
            // tenant of a type checkpoints and reports independently; a
            // single implicit connection's id is the type name, so its cursor
            // key and labels are unchanged.
            let label = driver.name();
            let cursor_key = format!("{instance_id}.{label}");
            let source_log = SourceLog::new(label);

            // Initial sleep before first fetch (let startup complete).
            // Read interval from current config so even the first tick is dynamic.
            {
                let config = shared_config.get();
                let base_secs = source_interval.unwrap_or(config.scheduler.default_interval_secs);
                let jitter = calculate_jitter(base_secs, config.scheduler.jitter_percent);
                let sleep_duration = Duration::from_secs(base_secs + jitter);
                tokio::select! {
                    biased;
                    () = shutdown.cancelled() => {
                        info!(source = label, "Scheduler shutting down during initial wait");
                        return;
                    }
                    () = tokio::time::sleep(sleep_duration) => {}
                }
            }

            // The window of each unit that failed on the last tick. A reload
            // respawns only a source whose settings changed, so a frozen window
            // survives one.
            let mut failed: BTreeMap<Arc<str>, UnitWindow> = BTreeMap::new();
            let mut last_began: Option<tokio::time::Instant> = None;

            loop {
                // Compute interval from CURRENT config (hot-reloaded)
                let config = shared_config.get();
                let base_secs = source_interval.unwrap_or(config.scheduler.default_interval_secs);
                let jitter = calculate_jitter(base_secs, config.scheduler.jitter_percent);

                // Wait for pipeline readiness (backpressure stall)
                while !is_ready() {
                    {
                        use std::sync::atomic::AtomicU64;
                        static BACKPRESSURE_DEBOUNCE: AtomicU64 = AtomicU64::new(0);
                        if scalo::logger::log_debounced(&BACKPRESSURE_DEBOUNCE, REPEAT_LOG_EVERY_MS)
                        {
                            warn!(source = label, "Pipeline not ready (backpressure), waiting");
                        }
                    }
                    debug!(source = label, "Backpressure stall -- delaying fetch");
                    metrics.inc_transport_backpressured();
                    tokio::select! {
                        biased;
                        () = shutdown.cancelled() => {
                            info!(source = label, "Scheduler shutting down during backpressure wait");
                            return;
                        }
                        () = tokio::time::sleep(Duration::from_secs(5)) => {}
                    }
                }

                let Some(permit) =
                    TickPermit::acquire(Arc::clone(&semaphore), Arc::clone(&metrics)).await
                else {
                    warn!(source = label, "Semaphore closed, stopping");
                    break;
                };
                let next_tick = Duration::from_secs(base_secs + jitter);
                let interval = Duration::from_secs(base_secs);
                let began = tokio::time::Instant::now();
                let cadence = last_began.map_or(interval, |last| interval.max(began - last));
                let max_span = max_window_span(config.cursor.default_window_hours, cadence);

                // Read the cursor to compute each unit's window. Lowering
                // `default_window_hours` mid-freeze narrows a retry -- raising
                // it does not widen it.
                let units = || driver.units().iter().filter(|unit| !unit.is_dump());
                let Ok(mut cursor) = read_cursor(
                    cursor_store.as_deref(),
                    &cursor_key,
                    units().map(|unit| &*unit.name),
                    max_span,
                    config.cursor.on_missing_cursor,
                    &metrics,
                    &source_log,
                )
                .await
                else {
                    // Logged, debounced by cause, where it is refused.
                    metrics.inc_fetches_error_for(label);
                    drop(permit);
                    if wait_for_next_tick(&shutdown, next_tick, label).await {
                        break;
                    }
                    continue;
                };
                last_began = Some(began);
                let bounds = Bounds {
                    now: Utc::now(),
                    max_span,
                    delay: driver.window_delay(),
                };
                if cursor.is_none() && cursor_store.is_some() {
                    // Stored before the first fetch, so a restart or a failed
                    // unit does not move where the source started.
                    let starts = units()
                        .map(|unit| {
                            let failed = failed.get(&unit.name);
                            let planned = bounds.plan(None, &unit.name, None, failed);
                            (unit.name.to_string(), planned.position)
                        })
                        .collect();
                    if let Some((start, ahead)) = positions::split(starts) {
                        let first = window_cursor(&cursor_key, start, ahead, 0);
                        write_cursor(cursor_store.as_deref(), &first, &metrics).await;
                        cursor = Some(first);
                    }
                }
                let plan = |unit: &UnitSpec, bounds: Bounds| {
                    let retention = driver.window_retention(unit);
                    let planned = bounds.plan(
                        cursor.as_ref(),
                        &unit.name,
                        retention,
                        failed.get(&unit.name),
                    );
                    if driver.reads_window(unit) {
                        return planned;
                    }
                    // Its position says when it last succeeded, not what it has
                    // read, so a unit that lost its checkpoint can't start there.
                    planned.reaching_back(bounds.max_span, bounds.now)
                };
                let windows: BTreeMap<Arc<str>, UnitWindow> = units()
                    .map(|unit| (Arc::clone(&unit.name), plan(unit, bounds)))
                    .collect();

                debug!(
                    source = label,
                    cursor_key,
                    window_start = ?windows.values().map(|w| w.window.start).min(),
                    window_end = ?windows.values().map(|w| w.window.end).max(),
                    retrying = failed.len(),
                    "Fetch started"
                );

                let fetch_start = tokio::time::Instant::now();
                let windows = parking_lot::Mutex::new(windows);
                let window_of = |unit: &UnitSpec| {
                    let mut windows = windows.lock();
                    let planned = windows.get_mut(&unit.name)?;
                    if driver.window_retention(unit).is_some() {
                        // The provider measures its limit from the request, and
                        // the units before this one can take hours.
                        let now = Utc::now();
                        *planned = plan(unit, Bounds { now, ..bounds });
                    }
                    Some(planned.window.clone())
                };
                let outcome = permit
                    .run(Box::pin(driver.run_units(window_of, Some(interval))))
                    .await;
                let windows = windows.into_inner();
                let report = &outcome.report;
                match &outcome.error {
                    None => {
                        let fetch_duration = fetch_start.elapsed();
                        let fetch_duration_ms = fetch_duration.as_millis();
                        metrics.record_fetch_duration(label, fetch_duration);

                        let total_records = report.rows;
                        metrics.inc_fetches_success_for(label);
                        metrics.add_records_fetched(total_records);
                        metrics.add_bytes_fetched(report.bytes);

                        if total_records > 0 {
                            info!(
                                source = label,
                                records = total_records,
                                bytes = report.bytes,
                                duration_ms = fetch_duration_ms,
                                "Fetch completed with records"
                            );
                        } else {
                            debug!(
                                source = label,
                                duration_ms = fetch_duration_ms,
                                "Fetch completed -- no new records in window"
                            );
                        }
                    }
                    // Shutdown is not a fetch failure; counting it as a
                    // network error would alert on every rollout.
                    Some(Error::Shutdown) => {
                        metrics.record_fetch_duration(label, fetch_start.elapsed());
                        info!(source = label, "Fetch stopped for shutdown");
                    }
                    Some(e) => {
                        let fetch_duration = fetch_start.elapsed();
                        metrics.record_fetch_duration(label, fetch_duration);

                        // Per tick, because the throttle ratio's denominator is ticks.
                        let code = e.api_error_code();
                        metrics.count_failed_tick(code);

                        metrics.inc_fetches_error_for(label);
                        error!(
                            source = label,
                            error = %e.logged(),
                            error_code = code,
                            duration_ms = fetch_duration.as_millis(),
                            "Fetch failed"
                        );
                    }
                }

                // A unit's rows are all acknowledged by the time the driver calls
                // it read, so its position may pass its window. A unit that failed,
                // was stopped or left items at its cap stays where it was.
                let mut positions: BTreeMap<String, DateTime<Utc>> = windows
                    .iter()
                    .map(|(unit, planned)| (unit.to_string(), planned.position))
                    .collect();
                let mut moved = false;
                for unit in &outcome.read {
                    let Some(planned) = windows.get(unit) else {
                        continue;
                    };
                    moved = true;
                    let spec = units().find(|spec| spec.name == *unit);
                    let end = match spec {
                        Some(spec) if !driver.reads_window(spec) => bounds.now,
                        _ => planned.window.end,
                    };
                    let read_to = spec
                        .and_then(|spec| driver.held_from(spec))
                        .map_or(end, |held| held.min(end));
                    positions.insert(unit.to_string(), read_to);
                    // Said once the unit has read past it, so a unit refused for
                    // weeks says so once.
                    if planned.expired() > chrono::Duration::zero() {
                        report_expired(label, unit, planned.position, planned.window.start);
                    }
                }
                let (end, ahead) = positions::split(positions).unwrap_or_else(|| {
                    // A source of dumps alone has no window to hold it back.
                    let tick = bounds.plan(cursor.as_ref(), "", None, None);
                    (tick.window.end, BTreeMap::new())
                });
                if moved || outcome.error.is_none() {
                    let read_to = window_cursor(&cursor_key, end, ahead, report.rows);
                    write_cursor(cursor_store.as_deref(), &read_to, &metrics).await;
                }
                failed = windows;
                failed.retain(|unit, _| outcome.failed.contains(unit));

                drop(permit);

                // Sleep until next fetch cycle (interval re-computed per tick)
                if wait_for_next_tick(&shutdown, next_tick, label).await {
                    break;
                }
            }
        };
        self.tasks.spawn(async move {
            Box::pin(fetch).await;
            // However the loop ended, the tailer has stopped before the task
            // does, so a caller that joins the task waits for its last checkpoint.
            stopping.stop().await;
        })
    }

    /// Start a fetch task for every connection `config` schedules, then keep
    /// the running set equal to the live config's on every reload, as a
    /// restart would: an added source starts, a removed one stops, and one
    /// whose settings changed is rebuilt from the new settings.
    ///
    /// `config` is the startup config with its specs resolved. Each reload's
    /// specs are resolved the same way before anything is built from it.
    ///
    /// # Errors
    ///
    /// Returns the first connection that does not plan or build: at startup
    /// a source that cannot run refuses the process.
    pub fn start_sources<F: SourceFactory>(
        &self,
        factory: F,
        config: &Config,
        metrics: Arc<Metrics>,
        is_ready: ReadyFn,
        shutdown: CancellationToken,
    ) -> anyhow::Result<RunningSources> {
        let set = SourceSet {
            scheduler: self.clone(),
            factory,
            metrics,
            is_ready,
            shutdown,
            running: RunningSources {
                generations: Arc::default(),
                tasks: self.tasks.clone(),
            },
        };
        // The receiver reports every update since the config was created, so
        // a reload that landed before this call is synced first.
        let versions = self.shared_config.subscribe();
        let built: anyhow::Result<Vec<(String, Running)>> = set
            .factory
            .plan(config)?
            .into_iter()
            .map(|planned| set.build(planned))
            .collect();
        for running in built? {
            set.launch(running);
        }
        let running = set.running.clone();
        tokio::spawn(set.watch(versions));
        Ok(running)
    }

    /// Calculate the effective interval for a source (for logging at startup).
    ///
    /// This reads the current shared config. In the spawn loop, the interval
    /// is re-computed on each tick so hot-reloaded values take effect.
    pub fn effective_interval(&self, source_interval: Option<u64>) -> Duration {
        let config = self.shared_config.get();
        let base_secs = source_interval.unwrap_or(config.scheduler.default_interval_secs);
        let jitter_secs = calculate_jitter(base_secs, config.scheduler.jitter_percent);
        Duration::from_secs(base_secs + jitter_secs)
    }
}

/// The fetch tasks of every scheduled source, and what they are built with.
struct SourceSet<F: SourceFactory> {
    scheduler: Scheduler,
    factory: F,
    metrics: Arc<Metrics>,
    is_ready: ReadyFn,
    shutdown: CancellationToken,
    running: RunningSources,
}

impl<F: SourceFactory> SourceSet<F> {
    /// Build `planned`'s driver over a fresh child of the shutdown token.
    fn build(&self, planned: Planned<F::Spec>) -> anyhow::Result<(String, Running)> {
        let cancel = self.shutdown.child_token();
        let driver = self
            .factory
            .build(&planned.id, planned.spec, cancel.clone())?;
        let running = Running {
            driver: Arc::new(driver),
            fingerprint: planned.fingerprint,
            interval_secs: planned.interval_secs,
            cancel,
            task: None,
        };
        Ok((planned.id, running))
    }

    /// Start a built source's fetch task and record it as running.
    fn launch(&self, (id, mut running): (String, Running)) {
        let driver = Arc::clone(&running.driver);
        // Not stable means code-complete but not production-validated.
        let maturity = driver.maturity();
        if maturity != SourceMaturity::Stable {
            warn!(
                source = driver.name(),
                maturity = %maturity,
                "source is {maturity} maturity - not production-validated; \
                 behaviour and config may change. See docs/cloud-setup/{}.md",
                driver.name(),
            );
        }
        info!(
            source = driver.name(),
            interval_secs = self
                .scheduler
                .effective_interval(running.interval_secs)
                .as_secs(),
            "Starting fetch schedule (interval is hot-reloaded)"
        );
        running.task = Some(self.scheduler.spawn_source_task(
            driver,
            running.interval_secs,
            Arc::clone(&self.metrics),
            running.cancel.clone(),
            Arc::clone(&self.is_ready),
        ));
        self.running.generations.lock().running.insert(id, running);
    }

    /// Cancel `id`'s running generation and move it to `stopping`, where
    /// shutdown still sees it, then settle it. Returns `false` while it is
    /// not confirmed stopped.
    async fn retire(&self, id: &str) -> bool {
        {
            let mut generations = self.running.generations.lock();
            let Some(running) = generations.running.remove(id) else {
                return true;
            };
            // Cancelling the child token stops the task at its next select and
            // aborts an in-flight tick through the driver's non-alerting path.
            running.cancel.cancel();
            let stopping = Stopping {
                driver: running.driver,
                task: running.task,
            };
            generations.stopping.insert(id.to_owned(), stopping);
        }
        self.settle(id).await
    }

    /// Confirm `id`'s stopping generation is down: its task ended, then its
    /// driver stopped, each within [`DRIVER_STOP_TIMEOUT`]. Anything not
    /// confirmed keeps the generation in `stopping` for a later sync.
    async fn settle(&self, id: &str) -> bool {
        let task = match self.running.generations.lock().stopping.get_mut(id) {
            None => return true,
            Some(stopping) => stopping.task.take(),
        };
        if let Some(mut task) = task {
            match tokio::time::timeout(DRIVER_STOP_TIMEOUT, &mut task).await {
                Err(_) => {
                    warn!(source = %id, "the previous fetch task did not end in time, so the source stays stopped until it does");
                    if let Some(stopping) = self.running.generations.lock().stopping.get_mut(id) {
                        stopping.task = Some(task);
                    }
                    return false;
                }
                // A task that panicked never stopped its driver, which the
                // stop below does instead.
                Ok(Err(e)) => warn!(source = %id, error = %e, "the previous fetch task failed"),
                Ok(Ok(())) => {}
            }
        }
        let driver = self
            .running
            .generations
            .lock()
            .stopping
            .get(id)
            .map(|stopping| Arc::clone(&stopping.driver));
        let Some(driver) = driver else {
            return true;
        };
        if tokio::time::timeout(DRIVER_STOP_TIMEOUT, driver.stop())
            .await
            .is_err()
        {
            warn!(source = %id, "the previous driver did not stop in time, so the source stays stopped until it does");
            return false;
        }
        self.running.generations.lock().stopping.remove(id);
        true
    }

    /// Whether no earlier generation of `id` is still stopping. One whose
    /// task has ended is settled here.
    async fn settled(&self, id: &str) -> bool {
        let ending = match self.running.generations.lock().stopping.get(id) {
            None => return true,
            Some(stopping) => stopping.task.as_ref().is_some_and(|t| !t.is_finished()),
        };
        !ending && self.settle(id).await
    }

    /// Bring the running set to `planned`, one generation of a source at a
    /// time: a replaced or removed generation is confirmed stopped before
    /// another starts. A source whose driver does not build is logged and
    /// left as it was.
    async fn reconcile(&self, planned: Vec<Planned<F::Spec>>) {
        let stopping: Vec<String> = {
            let generations = self.running.generations.lock();
            generations.stopping.keys().cloned().collect()
        };
        for id in stopping {
            self.settled(&id).await;
        }

        let desired: BTreeSet<&str> = planned.iter().map(|p| p.id.as_str()).collect();
        let removed: Vec<String> = self
            .running
            .generations
            .lock()
            .running
            .keys()
            .filter(|id| !desired.contains(id.as_str()))
            .cloned()
            .collect();
        for id in removed {
            info!(source = %id, "source removed from the config, stopping its fetch schedule");
            self.retire(&id).await;
        }

        for planned in planned {
            let previous = self
                .running
                .generations
                .lock()
                .running
                .get(&planned.id)
                .map(|r| r.fingerprint);
            let change = match previous {
                Some(fingerprint) if fingerprint == planned.fingerprint => continue,
                Some(_) => "changed",
                None => "added",
            };
            let id = planned.id.clone();
            if !self.settled(&id).await {
                warn!(source = %id, "source {change} in the config, but its previous generation is still stopping, so it is not started yet");
                continue;
            }
            let built = match self.build(planned) {
                Ok(built) => built,
                Err(e) => {
                    error!(
                        source = %id,
                        error = %e,
                        "source {change} in the config does not build, so the running set keeps its previous state"
                    );
                    continue;
                }
            };
            if !self.retire(&id).await {
                continue;
            }
            info!(source = %id, "source {change} in the config, starting it from the new settings");
            self.launch(built);
        }
    }

    /// Bring the running set to the live config's sources, resolved as at
    /// startup.
    async fn sync(&self) -> Result<(), CredentialError> {
        let mut config = self.scheduler.shared_config.get();
        resolve_source_specs(&mut config).await?;
        match self.factory.plan(&config) {
            Ok(planned) => self.reconcile(planned).await,
            Err(e) => {
                error!(error = %e, "the reloaded sources do not expand, so the running set is unchanged");
            }
        }
        Ok(())
    }

    /// Sync on every reload until shutdown. A spec that does not resolve (a
    /// secrets backend outage), or a generation still stopping, is retried
    /// without waiting for a reload.
    async fn watch(self, mut versions: tokio::sync::watch::Receiver<u64>) {
        let mut retry = false;
        loop {
            tokio::select! {
                biased;
                () = self.shutdown.cancelled() => return,
                changed = versions.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
                () = tokio::time::sleep(SYNC_RETRY), if retry => {}
            }
            let synced = self.sync().await;
            retry = synced.is_err() || !self.running.generations.lock().stopping.is_empty();
            if let Err(e) = synced {
                error!(
                    error = %e,
                    retry_secs = SYNC_RETRY.as_secs(),
                    "a reloaded source spec does not resolve, so the running set is unchanged"
                );
            }
        }
    }
}

/// Sleep until the next tick is due, returning `true` when shutdown came first.
async fn wait_for_next_tick(shutdown: &CancellationToken, wait: Duration, label: &str) -> bool {
    tokio::select! {
        biased;
        () = shutdown.cancelled() => {
            info!(source = label, "Scheduler shutting down");
            true
        }
        () = tokio::time::sleep(wait) => false,
    }
}

/// Calculate jitter amount based on configured percentage.
fn calculate_jitter(base_secs: u64, jitter_percent: u8) -> u64 {
    if jitter_percent == 0 {
        return 0;
    }

    let max_jitter = base_secs * u64::from(jitter_percent) / 100;
    if max_jitter == 0 {
        return 0;
    }

    fastrand::u64(0..max_jitter)
}

/// The widest span one tick may fetch, floored at `cadence`, the time since the
/// last tick began: an interval longer than the window, or a tick one slow unit
/// holds for hours, would otherwise advance the cursor by less than the time
/// that passes and leave every unit permanently behind.
fn max_window_span(window_hours: u64, cadence: Duration) -> chrono::Duration {
    let hours = i64::try_from(window_hours).unwrap_or(i64::MAX);
    chrono::Duration::try_hours(hours)
        .unwrap_or(chrono::Duration::MAX)
        .max(chrono::Duration::from_std(cadence).unwrap_or(chrono::Duration::MAX))
}

/// Least time between two logs of a fault that repeats every tick.
const REPEAT_LOG_EVERY_MS: u64 = 10_000;

/// What one source's fetch task has logged about its cursor, so a condition
/// that holds every tick is not logged every tick. It lives as long as the
/// task, one per source per process.
struct SourceLog<'a> {
    /// The source's label.
    name: &'a str,
    /// Set once the source's first cold start is logged at WARN.
    cold_start_warned: std::sync::atomic::AtomicBool,
    /// When a fetch refused for a failed cursor read was last logged, for
    /// `log_debounced`.
    read_failure_logged_at: std::sync::atomic::AtomicU64,
    /// When a fetch refused for a cold start was last logged.
    refused_cold_start_logged_at: std::sync::atomic::AtomicU64,
}

impl<'a> SourceLog<'a> {
    fn new(name: &'a str) -> Self {
        Self {
            name,
            cold_start_warned: std::sync::atomic::AtomicBool::new(false),
            read_failure_logged_at: std::sync::atomic::AtomicU64::new(0),
            refused_cold_start_logged_at: std::sync::atomic::AtomicU64::new(0),
        }
    }
}

/// Why a tick has no cursor to resume from.
enum NoCursor {
    /// No store, or nothing stored for the key: a new source, or a cursor lost
    /// before this process started. With no store it is every tick.
    ColdStart(&'static str),
    /// The store could not be read: a fault while the process runs.
    ReadFailed(String),
}

/// The cursor a source resumes from, or `None` for a cold start that looks
/// back `max_span`, as `on_missing` allows.
///
/// A missing cursor is told apart by why. None stored, or no store at all, is
/// a cold start: counted in `dfe_fetcher_cursor_cold_start_total{source}` and
/// logged at WARN the first time per source, since with no store every tick is
/// one. A failed read is a fault, not a missing cursor: the cursor may still be
/// stored further back, so the tick is refused under either setting and the
/// next tick reads again. It is counted in
/// `dfe_fetcher_cursor_read_failures_total{source}` and logged at ERROR,
/// debounced to one log per `REPEAT_LOG_EVERY_MS`.
///
/// When a cursor is found, records the age of the oldest position among
/// `units`, the windowed ones the source has now, as
/// `dfe_fetcher_cursor_age_seconds` for staleness monitoring.
///
/// # Errors
///
/// Returns [`Error::Cursor`], logged at ERROR at most once per
/// `REPEAT_LOG_EVERY_MS` for each cause, when the cursor read fails, or when
/// there is no cursor and `on_missing` is [`MissingCursor::Refuse`].
async fn read_cursor(
    store: Option<&dyn CursorStore>,
    cursor_key: &str,
    units: impl Iterator<Item = &str>,
    max_span: chrono::Duration,
    on_missing: MissingCursor,
    metrics: &Metrics,
    source: &SourceLog<'_>,
) -> Result<Option<CursorValue>, Error> {
    let source_prefix = source.name;

    let missing = match store {
        None => NoCursor::ColdStart("no cursor store is available"),
        Some(store) => match store.get(cursor_key).await {
            Ok(Some(cursor)) => {
                let oldest = positions::oldest(&cursor, units);
                let age_secs = (Utc::now() - oldest).num_seconds().max(0) as f64;
                debug!(
                    cursor_key,
                    last_end = %cursor.last_fetch_end,
                    age_secs,
                    last_records = cursor.last_fetch_records,
                    "Cursor found, resuming from last position"
                );
                tracing::trace!(
                    cursor_key,
                    last_end = %cursor.last_fetch_end,
                    updated_at = %cursor.updated_at,
                    api_cursor = cursor.api_cursor.as_deref().unwrap_or("none"),
                    version = cursor.version,
                    "Cursor details"
                );
                metrics.set_cursor_age(source_prefix, age_secs);
                return Ok(Some(cursor));
            }
            Ok(None) => NoCursor::ColdStart("no cursor is stored"),
            Err(e) => NoCursor::ReadFailed(e.to_string()),
        },
    };

    // Refused ticks repeat until the cause clears, each one counted in
    // dfe_fetcher_fetches_total, so each cause is logged on its own debounce: a
    // new cause is not held back behind an old one.
    let cause = match missing {
        NoCursor::ColdStart(cause) => cause,
        NoCursor::ReadFailed(error) => {
            metrics.inc_cursor_read_failure(source_prefix);
            let refused = Error::Cursor(format!(
                "the cursor read failed for {cursor_key}: {error}. Nothing is fetched until \
                 the cursor reads again, so the window stays where the stored cursor left it"
            ));
            if scalo::logger::log_debounced(&source.read_failure_logged_at, REPEAT_LOG_EVERY_MS) {
                error!(source = source_prefix, error = %refused, "Fetch refused");
            }
            return Err(refused);
        }
    };

    metrics.inc_cursor_cold_start(source_prefix);
    match on_missing {
        MissingCursor::Lookback => {
            // Taken only under lookback, so a reload from refuse still warns.
            let first = !source
                .cold_start_warned
                .swap(true, std::sync::atomic::Ordering::Relaxed);
            if first {
                warn!(
                    source = source_prefix,
                    cursor_key,
                    cause,
                    lookback_secs = max_span.num_seconds(),
                    "Cursor cold start: fetching the default lookback window. A new source \
                     starts this way; for an existing one, anything before the window is \
                     skipped. Later cold starts of this source log at DEBUG and count in \
                     dfe_fetcher_cursor_cold_start_total"
                );
            } else {
                debug!(
                    source = source_prefix,
                    cursor_key, cause, "Cursor cold start: fetching the default lookback window"
                );
            }
            Ok(None)
        }
        MissingCursor::Refuse => {
            let refused = Error::Cursor(format!(
                "{cause} for {cursor_key} and cursor.on_missing_cursor is refuse: nothing is \
                 fetched until a cursor exists or the setting is lookback"
            ));
            if scalo::logger::log_debounced(
                &source.refused_cold_start_logged_at,
                REPEAT_LOG_EVERY_MS,
            ) {
                error!(source = source_prefix, error = %refused, "Fetch refused");
            }
            Err(refused)
        }
    }
}

/// The cursor that says where a source's units have read to: `end`, the oldest
/// of them, and `units`, the ones past it.
fn window_cursor(
    cursor_key: &str,
    end: DateTime<Utc>,
    units: BTreeMap<String, DateTime<Utc>>,
    records: u64,
) -> CursorValue {
    CursorValue {
        cursor_key: cursor_key.to_string(),
        last_fetch_end: end,
        last_fetch_records: records,
        updated_at: Utc::now(),
        api_cursor: None,
        units,
        version: 1,
    }
}

/// Store `cursor`. Logs warning on failure but does not propagate the error --
/// cursor failures must not block the pipeline.
async fn write_cursor(store: Option<&dyn CursorStore>, cursor: &CursorValue, metrics: &Metrics) {
    let Some(store) = store else { return };

    match store.set(&cursor.cursor_key, cursor).await {
        Ok(()) => {
            metrics.inc_cursor_writes();
            debug!(
                cursor_key = cursor.cursor_key,
                end = %cursor.last_fetch_end,
                units_ahead = cursor.units.len(),
                records = cursor.last_fetch_records,
                "Cursor position written"
            );
        }
        Err(e) => {
            metrics.inc_cursor_write_failures();
            warn!(cursor_key = cursor.cursor_key, error = %e, end = %cursor.last_fetch_end, "Cursor write failed -- position not persisted");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    use futures::StreamExt;
    use futures::future::BoxFuture;

    use crate::driver::{DriverParts, rest_source};
    use crate::emit::Emitter;
    use crate::metrics::recorded::Recorder;
    use crate::pipeline::PipelineState;
    use dfe_fetcher_core::checkpoint::CheckpointValue;
    use dfe_fetcher_core::{
        FetchWindow, RowSource, RowStream, SourceMaturity, TickCtx, UnitShape, UnitSpec,
    };

    /// Build a test config with zero jitter for deterministic assertions.
    pub(super) fn test_config_no_jitter() -> crate::config::Config {
        let mut cfg = crate::config::Config::default();
        cfg.scheduler.jitter_percent = 0;
        cfg
    }

    /// A shape that counts how often its rows are asked for and yields none,
    /// so the scheduler's cadence is observable without a transport.
    struct Counting {
        units: Vec<UnitSpec>,
        ticks: Arc<AtomicU64>,
    }

    impl RowSource for Counting {
        fn name(&self) -> &'static str {
            "counting"
        }
        fn maturity(&self) -> SourceMaturity {
            SourceMaturity::Alpha
        }
        fn units(&self) -> &[UnitSpec] {
            &self.units
        }
        fn rows<'a>(&'a self, _tick: TickCtx<'a>) -> RowStream<'a> {
            self.ticks.fetch_add(1, Ordering::Relaxed);
            futures::stream::empty().boxed()
        }
        fn probe(&self) -> BoxFuture<'_, dfe_fetcher_core::Result<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// A shape that records the window of every tick and fails the first
    /// `fail_ticks` of them, so the window the scheduler retries over is
    /// observable.
    struct Recording {
        units: Vec<UnitSpec>,
        seen: Arc<Mutex<Vec<FetchWindow>>>,
        ticks: Arc<AtomicU64>,
        fail_ticks: u64,
        delay: Duration,
        takes: Duration,
    }

    impl RowSource for Recording {
        fn name(&self) -> &'static str {
            "recording"
        }
        fn maturity(&self) -> SourceMaturity {
            SourceMaturity::Alpha
        }
        fn units(&self) -> &[UnitSpec] {
            &self.units
        }
        fn window_delay(&self) -> Duration {
            self.delay
        }
        fn rows<'a>(&'a self, tick: TickCtx<'a>) -> RowStream<'a> {
            if let Some(window) = tick.window {
                self.seen.lock().unwrap().push(window.clone());
            }
            if self.ticks.fetch_add(1, Ordering::Relaxed) < self.fail_ticks {
                return futures::stream::once(async {
                    let body = "x".repeat(1 << 20);
                    Err(dfe_fetcher_core::Error::Source(format!(
                        "recording: {body}"
                    )))
                })
                .boxed();
            }
            let slow = tokio::time::sleep(self.takes);
            futures::stream::once(slow)
                .filter_map(|()| async { None })
                .boxed()
        }
        fn probe(&self) -> BoxFuture<'_, dfe_fetcher_core::Result<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// A shape with a dense unit whose window holds more rows than its page
    /// ceiling allows whenever the window is wider than `fits`, and a sibling
    /// unit that only counts how often it is asked for the window.
    struct OverCeiling {
        units: Vec<UnitSpec>,
        fits: chrono::Duration,
        overlap: std::time::Duration,
        retention: Option<std::time::Duration>,
        /// Whether the dense unit stops at its item cap in a window that fits.
        capped: bool,
        seen_by_dense: Arc<Mutex<Vec<FetchWindow>>>,
        seen_by_sibling: Arc<Mutex<Vec<FetchWindow>>>,
    }

    impl RowSource for OverCeiling {
        fn name(&self) -> &'static str {
            "dense"
        }
        fn maturity(&self) -> SourceMaturity {
            SourceMaturity::Alpha
        }
        fn units(&self) -> &[UnitSpec] {
            &self.units
        }
        fn window_overlap(&self) -> std::time::Duration {
            self.overlap
        }
        fn window_retention(&self, _: &UnitSpec) -> Option<std::time::Duration> {
            self.retention
        }
        fn rows<'a>(&'a self, tick: TickCtx<'a>) -> RowStream<'a> {
            let Some(window) = tick.window.cloned() else {
                return futures::stream::empty().boxed();
            };
            if &*tick.unit.name == "sibling" {
                self.seen_by_sibling.lock().unwrap().push(window);
                return futures::stream::empty().boxed();
            }
            self.seen_by_dense.lock().unwrap().push(window.clone());
            if window.end - window.start > self.fits {
                return futures::stream::once(async {
                    Err(dfe_fetcher_core::Error::PageCeiling {
                        unit: "dense".into(),
                        ceiling: "max_pages",
                        limit: 200,
                        windowed: true,
                    })
                })
                .boxed();
            }
            let cap = self.capped.then(|| {
                Ok(dfe_fetcher_core::Row::mark_only(
                    dfe_fetcher_core::Mark::Capped,
                ))
            });
            futures::stream::iter(cap).boxed()
        }
        fn probe(&self) -> BoxFuture<'_, dfe_fetcher_core::Result<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// The windows an [`OverCeiling`] shape's dense and sibling units were
    /// asked for.
    type DenseSeen = (Arc<Mutex<Vec<FetchWindow>>>, Arc<Mutex<Vec<FetchWindow>>>);

    /// A driver over an [`OverCeiling`] shape whose dense unit fits a window no wider
    /// than `fits`.
    fn dense_driver(
        shared: &SharedConfig,
        metrics: &Arc<Metrics>,
        fits: chrono::Duration,
    ) -> (Arc<Driver>, DenseSeen) {
        dense_driver_with(shared, metrics, fits, std::time::Duration::ZERO, None)
    }

    /// `dense_driver` over a shape that reads `overlap` before every window and
    /// serves `retention` back.
    fn dense_driver_with(
        shared: &SharedConfig,
        metrics: &Arc<Metrics>,
        fits: chrono::Duration,
        overlap: std::time::Duration,
        retention: Option<std::time::Duration>,
    ) -> (Arc<Driver>, DenseSeen) {
        let dense_seen = Arc::new(Mutex::new(Vec::new()));
        let sibling_seen = Arc::new(Mutex::new(Vec::new()));
        let driver = driver_over(
            shared,
            metrics,
            "dense",
            Box::new(OverCeiling {
                units: vec![
                    UnitSpec::new("dense", UnitShape::Incremental, "t"),
                    UnitSpec::new("sibling", UnitShape::Incremental, "t"),
                ],
                fits,
                overlap,
                retention,
                capped: false,
                seen_by_dense: Arc::clone(&dense_seen),
                seen_by_sibling: Arc::clone(&sibling_seen),
            }),
        );
        (driver, (dense_seen, sibling_seen))
    }

    /// A driver over `source` under `connection_id`, emitting through a
    /// pipeline with no output (nothing is ever emitted).
    fn driver_over(
        shared: &SharedConfig,
        metrics: &Arc<Metrics>,
        connection_id: &str,
        source: Box<dyn RowSource>,
    ) -> Arc<Driver> {
        Arc::new(driver_with(
            shared,
            metrics,
            connection_id,
            source,
            CancellationToken::new(),
        ))
    }

    /// [`driver_over`] shutting down on `cancel`.
    fn driver_with(
        shared: &SharedConfig,
        metrics: &Arc<Metrics>,
        connection_id: &str,
        source: Box<dyn RowSource>,
        cancel: CancellationToken,
    ) -> Driver {
        let state = Arc::new(PipelineState::for_tests(
            shared.clone(),
            Arc::clone(metrics),
            None,
        ));
        Driver::new(DriverParts {
            shape: source,
            connection_id: connection_id.to_owned(),
            instance_id: "inst".into(),
            shared_config: shared.clone(),
            emitter: Emitter::new(Arc::clone(&state), Arc::clone(metrics), 4),
            pressure: None,
            memory_guard: Arc::clone(state.memory_guard()),
            checkpoints: None,
            metrics: Arc::clone(metrics),
            shutdown: cancel,
        })
    }

    /// A driver over [`Counting`] under `connection_id`.
    fn counting_driver(
        shared: &SharedConfig,
        metrics: &Arc<Metrics>,
        connection_id: &str,
        ticks: Arc<AtomicU64>,
    ) -> Arc<Driver> {
        driver_over(
            shared,
            metrics,
            connection_id,
            Box::new(Counting {
                units: vec![UnitSpec::new("unit", UnitShape::Incremental, "t")],
                ticks,
            }),
        )
    }

    /// A driver over [`Recording`] under `connection_id`, failing its first
    /// `fail_ticks` ticks, its provider publishing `delay` behind the clock.
    fn recording_driver(
        shared: &SharedConfig,
        metrics: &Arc<Metrics>,
        connection_id: &str,
        seen: &Arc<Mutex<Vec<FetchWindow>>>,
        fail_ticks: u64,
        delay: Duration,
    ) -> Arc<Driver> {
        driver_over(
            shared,
            metrics,
            connection_id,
            Box::new(Recording {
                units: vec![UnitSpec::new("unit", UnitShape::Incremental, "t")],
                seen: Arc::clone(seen),
                ticks: Arc::new(AtomicU64::new(0)),
                fail_ticks,
                delay,
                takes: Duration::ZERO,
            }),
        )
    }

    #[test]
    fn test_effective_interval_default() {
        let config = SchedulerConfig {
            default_interval_secs: 300,
            max_concurrent_fetches: 10,
            jitter_percent: 0,
        };
        let shared = SharedConfig::new(test_config_no_jitter());
        let scheduler = Scheduler::new(&config, shared, None, "test".into());

        let interval = scheduler.effective_interval(None);
        assert_eq!(interval.as_secs(), 300);
    }

    #[test]
    fn test_effective_interval_override() {
        let config = SchedulerConfig {
            default_interval_secs: 300,
            max_concurrent_fetches: 10,
            jitter_percent: 0,
        };
        let shared = SharedConfig::new(test_config_no_jitter());
        let scheduler = Scheduler::new(&config, shared, None, "test".into());

        let interval = scheduler.effective_interval(Some(60));
        assert_eq!(interval.as_secs(), 60);
    }

    #[test]
    fn test_jitter_bounded() {
        let config = SchedulerConfig {
            default_interval_secs: 300,
            max_concurrent_fetches: 10,
            jitter_percent: 10,
        };
        let jitter = calculate_jitter(300, config.jitter_percent);
        assert!(jitter <= 30); // 10% of 300 = 30
    }

    #[test]
    fn test_jitter_zero_percent() {
        assert_eq!(calculate_jitter(300, 0), 0);
    }

    #[test]
    fn test_jitter_zero_base() {
        assert_eq!(calculate_jitter(0, 10), 0);
    }

    /// The last failed attempt of the one unit [`build_fetch_window`] plans for.
    struct Retry {
        start: chrono::DateTime<Utc>,
        span: chrono::Duration,
    }

    /// The window a tick of a one-unit source is asked for.
    async fn build_fetch_window(
        store: Option<&dyn CursorStore>,
        cursor_key: &str,
        max_span: chrono::Duration,
        retry: Option<Retry>,
        on_missing: MissingCursor,
        metrics: &Metrics,
        source: &SourceLog<'_>,
    ) -> Result<FetchWindow, Error> {
        let units = std::iter::once("unit");
        let cursor = read_cursor(
            store, cursor_key, units, max_span, on_missing, metrics, source,
        )
        .await?;
        let failed = retry.map(|r| UnitWindow {
            position: r.start,
            window: FetchWindow {
                start: r.start,
                end: r.start + r.span,
            },
        });
        let bounds = Bounds {
            now: Utc::now(),
            max_span,
            delay: Duration::ZERO,
        };
        Ok(bounds
            .plan(cursor.as_ref(), "unit", None, failed.as_ref())
            .window)
    }

    /// The window a tick builds under the default `lookback` cold start.
    async fn lookback_window(
        store: Option<&dyn CursorStore>,
        cursor_key: &str,
        max_span: chrono::Duration,
        retry: Option<Retry>,
        metrics: &Metrics,
        source_prefix: &str,
    ) -> FetchWindow {
        build_fetch_window(
            store,
            cursor_key,
            max_span,
            retry,
            MissingCursor::Lookback,
            metrics,
            &SourceLog::new(source_prefix),
        )
        .await
        .expect("lookback never refuses a tick")
    }

    /// One `lookback` tick of the source `log` belongs to, over a one-hour
    /// window.
    async fn logged_tick(
        store: Option<&dyn CursorStore>,
        metrics: &Metrics,
        log: &SourceLog<'_>,
    ) -> FetchWindow {
        build_fetch_window(
            store,
            &format!("inst.{}", log.name),
            chrono::Duration::hours(1),
            None,
            MissingCursor::Lookback,
            metrics,
            log,
        )
        .await
        .expect("lookback never refuses a tick")
    }

    /// The cold starts `recorder` counted for `source`, or `None` when it has
    /// none.
    fn cold_starts(recorder: &Recorder, source: &str) -> Option<u64> {
        recorder.counter("dfe_fetcher_cursor_cold_start_total", &[("source", source)])
    }

    /// A source with no cursor is a cold start every time: it counts, and the
    /// default still fetches the lookback window so a new source starts.
    #[tokio::test]
    async fn a_missing_cursor_counts_a_cold_start_and_looks_back() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let dir = tempfile::TempDir::new().unwrap();
        let store = crate::cursor::file::FileCursorStore::new(dir.path().to_str().unwrap());
        let metrics = Metrics::new();

        let window = lookback_window(
            Some(&store),
            "inst.fresh",
            chrono::Duration::hours(2),
            None,
            &metrics,
            "fresh",
        )
        .await;
        assert!(
            (window.start - (Utc::now() - chrono::Duration::hours(2)))
                .num_seconds()
                .abs()
                < 2,
            "the default fetches the lookback window"
        );

        lookback_window(
            Some(&store),
            "inst.fresh",
            chrono::Duration::hours(2),
            None,
            &metrics,
            "fresh",
        )
        .await;
        assert_eq!(
            cold_starts(&recorder, "fresh"),
            Some(2),
            "every miss counts"
        );
    }

    /// `refuse` fetches nothing without a cursor, so a lost cursor cannot skip
    /// data, and the miss is still counted.
    #[tokio::test]
    async fn refuse_fails_a_tick_with_no_cursor() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let dir = tempfile::TempDir::new().unwrap();
        let store = crate::cursor::file::FileCursorStore::new(dir.path().to_str().unwrap());
        let metrics = Metrics::new();

        let err = build_fetch_window(
            Some(&store),
            "inst.lost",
            chrono::Duration::hours(1),
            None,
            MissingCursor::Refuse,
            &metrics,
            &SourceLog::new("lost"),
        )
        .await
        .expect_err("refuse fetches nothing without a cursor");

        assert!(matches!(err, Error::Cursor(_)), "{err:?}");
        assert!(err.to_string().contains("on_missing_cursor"), "{err}");
        assert_eq!(cold_starts(&recorder, "lost"), Some(1));
    }

    /// No store at all is a cold start too, refused under `refuse`.
    #[tokio::test]
    async fn refuse_fails_a_tick_with_no_cursor_store() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let metrics = Metrics::new();

        let err = build_fetch_window(
            None,
            "inst.storeless",
            chrono::Duration::hours(1),
            None,
            MissingCursor::Refuse,
            &metrics,
            &SourceLog::new("storeless"),
        )
        .await
        .expect_err("refuse fetches nothing without a store");

        assert!(err.to_string().contains("no cursor store"), "{err}");
        assert_eq!(cold_starts(&recorder, "storeless"), Some(1));
    }

    /// Counts the events at `level` the scheduler logs.
    fn scheduler_events(level: tracing::Level) -> crate::logged::Events {
        crate::logged::Events::at(level, "dfe_fetcher::scheduler")
    }

    /// With no cursor store every tick is a cold start: each one counts, and
    /// the WARN is logged once per source, not once a tick.
    #[tokio::test]
    async fn a_storeless_source_warns_of_its_cold_start_once() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let warnings = scheduler_events(tracing::Level::WARN);
        let _guard = tracing::subscriber::set_default(warnings.clone());
        let metrics = Metrics::new();
        let nostore = SourceLog::new("nostore");

        for _ in 0..3 {
            logged_tick(None, &metrics, &nostore).await;
        }
        assert_eq!(warnings.count(), 1, "one WARN a source");
        assert_eq!(
            cold_starts(&recorder, "nostore"),
            Some(3),
            "every tick still counts"
        );

        logged_tick(None, &metrics, &SourceLog::new("nostore-other")).await;
        assert_eq!(warnings.count(), 2, "another source warns of its own");
    }

    /// A store that holds no cursor, and whose reads fail once `failing` is set.
    #[derive(Default)]
    struct FlakyReads {
        failing: AtomicBool,
    }

    impl CursorStore for FlakyReads {
        fn get<'a>(
            &'a self,
            _: &'a str,
        ) -> BoxFuture<'a, dfe_fetcher_core::error::Result<Option<CursorValue>>> {
            Box::pin(std::future::ready(
                if self.failing.load(Ordering::Relaxed) {
                    Err(dfe_fetcher_core::Error::Cursor(
                        "the store is unreachable".into(),
                    ))
                } else {
                    Ok(None)
                },
            ))
        }
        fn set<'a>(
            &'a self,
            _: &'a str,
            _: &'a CursorValue,
        ) -> BoxFuture<'a, dfe_fetcher_core::error::Result<()>> {
            Box::pin(std::future::ready(Ok(())))
        }
        fn delete<'a>(&'a self, _: &'a str) -> BoxFuture<'a, dfe_fetcher_core::error::Result<()>> {
            Box::pin(std::future::ready(Ok(())))
        }
    }

    /// A failed read refuses the tick even under `lookback` and after a cold
    /// start, because the cursor may still be stored further back than the
    /// lookback window. The refusal logs at ERROR, counts in its own series and
    /// not as a cold start, and a failure that repeats at once is debounced.
    #[tokio::test]
    async fn a_read_failure_refuses_the_tick_even_under_lookback() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let errors = scheduler_events(tracing::Level::ERROR);
        let _guard = tracing::subscriber::set_default(errors.clone());
        let metrics = Metrics::new();
        let store = FlakyReads::default();
        let flaky = SourceLog::new("flaky");

        logged_tick(Some(&store), &metrics, &flaky).await;

        store.failing.store(true, Ordering::Relaxed);
        let tick = || {
            build_fetch_window(
                Some(&store),
                "inst.flaky",
                chrono::Duration::hours(1),
                None,
                MissingCursor::Lookback,
                &metrics,
                &flaky,
            )
        };
        let err = tick()
            .await
            .expect_err("a failed read is refused, not looked back over");
        assert!(matches!(err, Error::Cursor(_)), "{err:?}");
        assert!(err.to_string().contains("the cursor read failed"), "{err}");
        assert_eq!(errors.count(), 1, "the refusal logs at ERROR");
        tick()
            .await
            .expect_err("refused while the read keeps failing");
        assert_eq!(errors.count(), 1, "a repeat within the window is debounced");
        assert_eq!(
            recorder.counters(&[
                (
                    "dfe_fetcher_cursor_read_failures_total",
                    &[("source", "flaky")]
                ),
                (
                    "dfe_fetcher_cursor_cold_start_total",
                    &[("source", "flaky")]
                ),
            ]),
            [Some(2), Some(1)],
            "every failed read counts, and none as a cold start (the one is the first tick)"
        );
    }

    /// A store holding one cursor whose next read fails while `fail_next` is set.
    struct FailsOneRead {
        cursor: Mutex<CursorValue>,
        fail_next: AtomicBool,
    }

    impl CursorStore for FailsOneRead {
        fn get<'a>(
            &'a self,
            _: &'a str,
        ) -> BoxFuture<'a, dfe_fetcher_core::error::Result<Option<CursorValue>>> {
            Box::pin(std::future::ready(
                if self.fail_next.swap(false, Ordering::Relaxed) {
                    Err(dfe_fetcher_core::Error::Cursor(
                        "the cursor volume did not answer".into(),
                    ))
                } else {
                    Ok(Some(self.cursor.lock().unwrap().clone()))
                },
            ))
        }
        fn set<'a>(
            &'a self,
            _: &'a str,
            value: &'a CursorValue,
        ) -> BoxFuture<'a, dfe_fetcher_core::error::Result<()>> {
            *self.cursor.lock().unwrap() = value.clone();
            Box::pin(std::future::ready(Ok(())))
        }
        fn delete<'a>(&'a self, _: &'a str) -> BoxFuture<'a, dfe_fetcher_core::error::Result<()>> {
            Box::pin(std::future::ready(Ok(())))
        }
    }

    /// One failed cursor read fetches nothing on that tick, and the next tick
    /// resumes from the stored cursor, so the window stays where the cursor
    /// left it rather than sliding forward to the default lookback.
    #[tokio::test]
    async fn a_failed_cursor_read_leaves_the_window_at_the_stored_cursor() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        tokio::time::pause();

        let mut cfg = test_config_no_jitter();
        cfg.scheduler.default_interval_secs = 1;
        cfg.cursor.default_window_hours = 1;
        let shared = SharedConfig::new(cfg);
        let last_end = Utc::now() - chrono::Duration::hours(6);
        let store = Arc::new(FailsOneRead {
            cursor: Mutex::new(CursorValue {
                cursor_key: "test.recording".to_string(),
                last_fetch_end: last_end,
                last_fetch_records: 0,
                updated_at: Utc::now(),
                api_cursor: None,
                units: std::collections::BTreeMap::new(),
                version: 1,
            }),
            fail_next: AtomicBool::new(true),
        });
        let scheduler = Scheduler::new(
            &SchedulerConfig {
                default_interval_secs: 1,
                max_concurrent_fetches: 10,
                jitter_percent: 0,
            },
            shared.clone(),
            Some(Arc::clone(&store) as Arc<dyn CursorStore>),
            "test".into(),
        );

        let metrics = Arc::new(Metrics::new());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let driver = recording_driver(&shared, &metrics, "recording", &seen, 0, Duration::ZERO);
        let shutdown = CancellationToken::new();
        scheduler.spawn_source_task(
            driver,
            Some(1),
            Arc::clone(&metrics),
            shutdown.clone(),
            Arc::new(|| true),
        );
        for _ in 0..10 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }
        shutdown.cancel();
        tokio::task::yield_now().await;

        assert_eq!(
            recorder.counters(&[
                ("dfe_fetcher_cursor_read_failures_total", &[]),
                ("dfe_fetcher_cursor_cold_start_total", &[]),
            ]),
            [Some(1), None],
            "the one read failed and was not a cold start"
        );
        let seen = seen.lock().unwrap().clone();
        let first = seen
            .first()
            .expect("the source ticked once the read recovered");
        assert_eq!(
            first.start, last_end,
            "the first window fetched starts at the stored cursor"
        );
        assert_eq!(first.end, last_end + chrono::Duration::hours(1));
    }

    /// A source whose cursor file is damaged fetches nothing, says which file
    /// and leaves it as it was, while the other sources run. Deleting the file
    /// starts the source cold.
    #[tokio::test(start_paused = true)]
    async fn a_damaged_cursor_file_stops_its_own_source_alone() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let errors = scheduler_events(tracing::Level::ERROR);
        let _guard = tracing::subscriber::set_default(errors.clone());
        let dir = tempfile::TempDir::new().unwrap();
        let file = dir.path().join("test.damaged.cursor.json");
        std::fs::write(&file, "{").unwrap();
        let store = Arc::new(crate::cursor::file::FileCursorStore::new(
            dir.path().to_str().unwrap(),
        ));
        let cfg = test_config_no_jitter();
        let shared = SharedConfig::new(cfg.clone());
        let cursors = Arc::clone(&store) as Arc<dyn CursorStore>;
        let scheduler =
            Scheduler::new(&cfg.scheduler, shared.clone(), Some(cursors), "test".into());
        let metrics = Arc::new(Metrics::new());
        let shutdown = CancellationToken::new();
        let ticks = ["damaged", "fine"].map(|id| {
            let ticks = Arc::new(AtomicU64::new(0));
            scheduler.spawn_source_task(
                counting_driver(&shared, &metrics, id, Arc::clone(&ticks)),
                Some(1),
                Arc::clone(&metrics),
                shutdown.clone(),
                Arc::new(|| true),
            );
            ticks
        });
        let run = async |seconds: usize| {
            for _ in 0..seconds {
                tokio::time::advance(Duration::from_secs(1)).await;
                settle(&store).await;
            }
        };

        settle(&store).await;
        run(5).await;
        assert_eq!(ticks[0].load(Ordering::Relaxed), 0);
        assert!(ticks[1].load(Ordering::Relaxed) >= 3);
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "{");
        assert!(errors.last().contains("test.damaged.cursor.json"));
        let failures = "dfe_fetcher_cursor_read_failures_total";
        let counted = recorder.counter(failures, &[("source", "damaged")]);
        assert!(counted.is_some_and(|n| n >= 3), "{counted:?}");
        assert_eq!(recorder.counter(failures, &[("source", "fine")]), None);

        std::fs::remove_file(&file).unwrap();
        run(3).await;
        assert!(ticks[0].load(Ordering::Relaxed) >= 1);
        shutdown.cancel();
    }

    /// Under refuse each cause of a refused tick is logged on its own
    /// debounce: a repeat of one cause is held back, a new cause is not.
    #[tokio::test]
    async fn a_refused_tick_is_logged_once_per_cause_in_its_window() {
        let errors = scheduler_events(tracing::Level::ERROR);
        let _guard = tracing::subscriber::set_default(errors.clone());
        let metrics = Metrics::new();
        let store = FlakyReads::default();
        let refused = SourceLog::new("refused-causes");
        let tick = || {
            build_fetch_window(
                Some(&store),
                "inst.refused-causes",
                chrono::Duration::hours(1),
                None,
                MissingCursor::Refuse,
                &metrics,
                &refused,
            )
        };

        tick().await.expect_err("refused: none stored");
        tick().await.expect_err("refused: none stored");
        assert_eq!(errors.count(), 1, "the repeat is held back");

        store.failing.store(true, Ordering::Relaxed);
        let err = tick().await.expect_err("refused: the read failed");
        assert!(err.to_string().contains("the cursor read failed"), "{err}");
        assert_eq!(errors.count(), 2, "a new cause logs at once");
    }

    /// A stored cursor is resumed under either setting and is no cold start.
    #[tokio::test]
    async fn a_stored_cursor_is_resumed_even_under_refuse() {
        use crate::cursor::file::FileCursorStore;

        let recorder = Recorder::new();
        let _recording = recorder.install();
        let dir = tempfile::TempDir::new().unwrap();
        let store = FileCursorStore::new(dir.path().to_str().unwrap());
        let last_end = Utc::now() - chrono::Duration::minutes(10);
        seed_cursor(&store, "inst.kept", last_end).await;
        let metrics = Metrics::new();

        let window = build_fetch_window(
            Some(&store),
            "inst.kept",
            chrono::Duration::hours(1),
            None,
            MissingCursor::Refuse,
            &metrics,
            &SourceLog::new("kept"),
        )
        .await
        .expect("a stored cursor is resumed");

        assert_eq!(window.start, last_end);
        assert_eq!(cold_starts(&recorder, "kept"), None);
    }

    #[tokio::test]
    async fn test_build_fetch_window_no_store() {
        let metrics = Metrics::new();
        let window = lookback_window(
            None,
            "test.key",
            chrono::Duration::hours(2),
            None,
            &metrics,
            "test",
        )
        .await;
        let expected_start = Utc::now() - chrono::Duration::hours(2);
        // Allow 1 second tolerance
        assert!((window.start - expected_start).num_seconds().abs() < 2);
        assert!((window.end - Utc::now()).num_seconds().abs() < 2);
    }

    #[tokio::test]
    async fn test_build_fetch_window_with_cursor() {
        use crate::cursor::file::FileCursorStore;
        use crate::cursor::{CursorStore, CursorValue};

        let dir = tempfile::TempDir::new().unwrap();
        let store = FileCursorStore::new(dir.path().to_str().unwrap());

        let last_end = Utc::now() - chrono::Duration::minutes(10);
        let cursor = CursorValue {
            cursor_key: "test.key".to_string(),
            last_fetch_end: last_end,
            last_fetch_records: 50,
            updated_at: Utc::now(),
            api_cursor: None,
            units: std::collections::BTreeMap::new(),
            version: 1,
        };
        store.set("test.key", &cursor).await.unwrap();

        let metrics = Metrics::new();
        let window = lookback_window(
            Some(&store),
            "test.key",
            chrono::Duration::hours(2),
            None,
            &metrics,
            "test",
        )
        .await;

        // Window should start from cursor, not default lookback
        assert!(
            (window.start - last_end).num_seconds().abs() < 2,
            "window.start should match cursor.last_fetch_end"
        );
        assert!(window.end > window.start);
    }

    /// Seed a cursor store with a position, so a window can be built from a
    /// known `last_fetch_end`.
    pub(super) async fn seed_cursor(
        store: &crate::cursor::file::FileCursorStore,
        key: &str,
        last_end: chrono::DateTime<Utc>,
    ) {
        let cursor = CursorValue {
            cursor_key: key.to_string(),
            last_fetch_end: last_end,
            last_fetch_records: 0,
            updated_at: Utc::now(),
            api_cursor: None,
            units: std::collections::BTreeMap::new(),
            version: 1,
        };
        store.set(key, &cursor).await.unwrap();
    }

    /// The retry of a failed tick is no wider than the window that failed:
    /// the page ceiling makes a wider window a certain failure, so widening
    /// one that already failed is a permanent stall.
    #[tokio::test]
    async fn a_failed_window_is_retried_no_wider_than_it_failed() {
        use crate::cursor::file::FileCursorStore;

        let dir = tempfile::TempDir::new().unwrap();
        let store = FileCursorStore::new(dir.path().to_str().unwrap());
        let last_end = Utc::now() - chrono::Duration::minutes(30);
        seed_cursor(&store, "test.key", last_end).await;

        let metrics = Metrics::new();
        let window = lookback_window(
            Some(&store),
            "test.key",
            chrono::Duration::hours(1),
            Some(Retry {
                start: last_end,
                span: chrono::Duration::minutes(5),
            }),
            &metrics,
            "test",
        )
        .await;

        assert_eq!(window.start, last_end, "the retry starts at the cursor");
        assert_eq!(
            window.end,
            last_end + chrono::Duration::minutes(5),
            "the retry ends where the failed attempt ended, not at now"
        );
    }

    /// A window is capped at the configured span, so a source that has been
    /// down for hours asks for one span at a time.
    #[tokio::test]
    async fn a_window_never_exceeds_the_configured_span() {
        use crate::cursor::file::FileCursorStore;

        let dir = tempfile::TempDir::new().unwrap();
        let store = FileCursorStore::new(dir.path().to_str().unwrap());
        let last_end = Utc::now() - chrono::Duration::hours(6);
        seed_cursor(&store, "test.key", last_end).await;

        let metrics = Metrics::new();
        let window = lookback_window(
            Some(&store),
            "test.key",
            chrono::Duration::hours(1),
            None,
            &metrics,
            "test",
        )
        .await;

        assert_eq!(
            window.end,
            last_end + chrono::Duration::hours(1),
            "six hours behind, the window still spans one hour"
        );
        assert!(
            window.end < Utc::now() - chrono::Duration::hours(4),
            "the window ends well short of now"
        );
    }

    /// A degenerate span cannot pin a source at its cursor.
    #[tokio::test]
    async fn a_zero_width_failed_window_does_not_freeze_the_source() {
        use crate::cursor::file::FileCursorStore;

        let dir = tempfile::TempDir::new().unwrap();
        let store = FileCursorStore::new(dir.path().to_str().unwrap());
        let last_end = Utc::now() - chrono::Duration::minutes(30);
        seed_cursor(&store, "test.key", last_end).await;

        let metrics = Metrics::new();
        let window = lookback_window(
            Some(&store),
            "test.key",
            chrono::Duration::hours(1),
            Some(Retry {
                start: last_end,
                span: chrono::Duration::zero(),
            }),
            &metrics,
            "test",
        )
        .await;

        assert_eq!(
            window.end,
            window.start + chrono::Duration::seconds(1),
            "a zero span is floored at one second, so the source keeps moving"
        );
    }

    /// A cursor ahead of the clock -- a clock step, a cursor file copied from
    /// another host -- gives an empty window, never an inverted one.
    #[tokio::test]
    async fn a_future_cursor_yields_an_empty_window_not_an_inverted_one() {
        use crate::cursor::file::FileCursorStore;

        let dir = tempfile::TempDir::new().unwrap();
        let store = FileCursorStore::new(dir.path().to_str().unwrap());
        let last_end = Utc::now() + chrono::Duration::hours(1);
        seed_cursor(&store, "test.key", last_end).await;

        let metrics = Metrics::new();
        let window = lookback_window(
            Some(&store),
            "test.key",
            chrono::Duration::hours(1),
            None,
            &metrics,
            "test",
        )
        .await;

        assert_eq!(window.start, last_end);
        assert_eq!(
            window.end, last_end,
            "the window stays empty until the clock catches up"
        );
    }

    /// Test that the scheduler stalls when is_ready returns false,
    /// and resumes when it returns true. Uses tokio::time::pause()
    /// to control time without real delays.
    #[tokio::test]
    async fn test_scheduler_stalls_on_backpressure() {
        tokio::time::pause();

        // Very short interval so the test runs fast with paused time
        let mut cfg = crate::config::Config::default();
        cfg.scheduler.default_interval_secs = 1;
        cfg.scheduler.jitter_percent = 0;
        let shared = SharedConfig::new(cfg);

        let scheduler_config = SchedulerConfig {
            default_interval_secs: 1,
            max_concurrent_fetches: 10,
            jitter_percent: 0,
        };

        let scheduler = Scheduler::new(&scheduler_config, shared.clone(), None, "test".into());

        let metrics = Arc::new(Metrics::new());
        let ticks = Arc::new(AtomicU64::new(0));
        let driver = counting_driver(&shared, &metrics, "counting", Arc::clone(&ticks));
        let shutdown = CancellationToken::new();

        // Start with is_ready = false (backpressured)
        let ready = Arc::new(AtomicBool::new(false));
        let ready_clone = ready.clone();
        let is_ready = Arc::new(move || ready_clone.load(Ordering::Relaxed));

        scheduler.spawn_source_task(driver, Some(1), metrics.clone(), shutdown.clone(), is_ready);

        // Advance time past the initial sleep + several backpressure poll intervals
        // (step in 1s increments to let spawned task run)
        for _ in 0..20 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }

        // No fetches should have happened -- pipeline was not ready
        let fetches_while_stalled = ticks.load(Ordering::Relaxed);
        assert_eq!(
            fetches_while_stalled, 0,
            "scheduler should NOT fetch while backpressured"
        );

        // Mark pipeline as ready
        ready.store(true, Ordering::Relaxed);

        // Advance time for the stall poll to detect readiness + one fetch cycle
        for _ in 0..15 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }

        let fetches_after_ready = ticks.load(Ordering::Relaxed);
        assert!(
            fetches_after_ready >= 1,
            "scheduler should fetch after pipeline becomes ready, got {fetches_after_ready}"
        );

        shutdown.cancel();
    }

    /// Test that changing SharedConfig interval is picked up by the scheduler
    /// on the next tick (hot-reload).
    #[tokio::test]
    async fn test_scheduler_hot_reload_interval() {
        tokio::time::pause();

        let mut cfg = crate::config::Config::default();
        cfg.scheduler.default_interval_secs = 2;
        cfg.scheduler.jitter_percent = 0;
        let shared = SharedConfig::new(cfg);

        let scheduler_config = SchedulerConfig {
            default_interval_secs: 2,
            max_concurrent_fetches: 10,
            jitter_percent: 0,
        };
        let scheduler = Scheduler::new(&scheduler_config, shared.clone(), None, "test".into());

        let metrics = Arc::new(Metrics::new());
        let ticks = Arc::new(AtomicU64::new(0));
        let driver = counting_driver(&shared, &metrics, "counting", Arc::clone(&ticks));
        let shutdown = CancellationToken::new();
        let is_ready = Arc::new(|| true);

        scheduler.spawn_source_task(
            driver,
            None, // use config default
            metrics,
            shutdown.clone(),
            is_ready,
        );

        // Advance past initial sleep (2s) in small steps to let spawned task run
        for _ in 0..10 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }

        let count_before = ticks.load(Ordering::Relaxed);
        assert!(
            count_before >= 1,
            "should have at least 1 fetch after 10s with 2s interval, got {count_before}"
        );

        // Hot-reload: change interval to 100s (effectively stop fetching)
        let mut new_cfg = crate::config::Config::default();
        new_cfg.scheduler.default_interval_secs = 100;
        new_cfg.scheduler.jitter_percent = 0;
        shared.update(new_cfg);

        // Advance 10s in steps -- should NOT trigger many more fetches (interval is now 100s)
        let count_snapshot = ticks.load(Ordering::Relaxed);
        for _ in 0..10 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }

        let count_after = ticks.load(Ordering::Relaxed);
        // At most 1 more fetch could sneak in from the previous cycle
        assert!(
            count_after <= count_snapshot + 1,
            "hot-reload should slow fetches: before={count_snapshot}, after={count_after}"
        );

        shutdown.cancel();
    }

    /// One build a [`CountingFactory`] made: the connection id and its ticks.
    type Build = (String, Arc<AtomicU64>);

    /// Where every [`Generation`] logs its ticks and its completed stops. A
    /// stop waits for a permit while `hold` is set.
    struct StopGate {
        hold: AtomicBool,
        gate: tokio::sync::Semaphore,
        log: Mutex<Vec<String>>,
    }

    impl Default for StopGate {
        fn default() -> Self {
            Self {
                hold: AtomicBool::new(false),
                gate: tokio::sync::Semaphore::new(0),
                log: Mutex::default(),
            }
        }
    }

    impl StopGate {
        /// Let the held stop finish, holding none after it.
        fn release(&self) {
            self.hold.store(false, Ordering::SeqCst);
            self.gate.add_permits(1);
        }

        fn position(&self, entry: &str) -> Option<usize> {
            self.log.lock().unwrap().iter().position(|e| e == entry)
        }
    }

    /// A shape that counts its ticks and logs them, and its stops, to a
    /// [`StopGate`] as build number `build`.
    struct Generation {
        units: Vec<UnitSpec>,
        ticks: Arc<AtomicU64>,
        build: usize,
        stops: Arc<StopGate>,
    }

    impl RowSource for Generation {
        fn name(&self) -> &'static str {
            "generation"
        }
        fn maturity(&self) -> SourceMaturity {
            SourceMaturity::Alpha
        }
        fn units(&self) -> &[UnitSpec] {
            &self.units
        }
        fn rows<'a>(&'a self, _tick: TickCtx<'a>) -> RowStream<'a> {
            self.ticks.fetch_add(1, Ordering::Relaxed);
            let entry = format!("tick {}", self.build);
            self.stops.log.lock().unwrap().push(entry);
            futures::stream::empty().boxed()
        }
        fn probe(&self) -> BoxFuture<'_, dfe_fetcher_core::Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn stop<'a>(
            &'a self,
            _committed: &'a HashMap<String, CheckpointValue>,
        ) -> BoxFuture<'a, ()> {
            Box::pin(async move {
                if self.stops.hold.load(Ordering::SeqCst) {
                    self.stops.gate.acquire().await.unwrap().forget();
                }
                let entry = format!("stopped {}", self.build);
                self.stops.log.lock().unwrap().push(entry);
            })
        }
    }

    /// A factory whose connections are the enabled `sources.rest` entries,
    /// each a [`Generation`] driver. It records each build's id and tick
    /// count, and the AWS region every plan was handed.
    #[derive(Clone)]
    struct CountingFactory {
        shared: SharedConfig,
        metrics: Arc<Metrics>,
        builds: Arc<Mutex<Vec<Build>>>,
        regions: Arc<Mutex<Vec<String>>>,
        stops: Arc<StopGate>,
    }

    impl SourceFactory for CountingFactory {
        type Spec = ();

        fn plan(&self, config: &Config) -> anyhow::Result<Vec<Planned<()>>> {
            let region = config.sources.aws.region.clone();
            self.regions.lock().unwrap().push(region);
            config
                .sources
                .rest
                .iter()
                .filter(|(_, instance)| instance.enabled)
                .map(|(id, instance)| {
                    Ok(Planned {
                        id: id.clone(),
                        fingerprint: fingerprint(instance)?,
                        interval_secs: instance.interval_secs,
                        spec: (),
                    })
                })
                .collect()
        }

        fn build(&self, id: &str, (): (), cancel: CancellationToken) -> anyhow::Result<Driver> {
            let ticks = Arc::new(AtomicU64::new(0));
            let mut builds = self.builds.lock().unwrap();
            builds.push((id.to_owned(), Arc::clone(&ticks)));
            let source = Box::new(Generation {
                units: vec![UnitSpec::new("unit", UnitShape::Incremental, "t")],
                ticks,
                build: builds.len() - 1,
                stops: Arc::clone(&self.stops),
            });
            Ok(driver_with(&self.shared, &self.metrics, id, source, cancel))
        }
    }

    /// Advance the paused clock `secs` seconds, a second at a time, letting
    /// every task run between steps.
    async fn run_for(secs: u64) {
        for _ in 0..secs {
            tokio::time::advance(Duration::from_secs(1)).await;
            for _ in 0..4 {
                tokio::task::yield_now().await;
            }
        }
    }

    /// A reload has the effect a restart on the reloaded config would: an
    /// added source starts, a removed one stops and frees its driver, a
    /// changed one is rebuilt from its new settings, and an unchanged one
    /// keeps its task. Every reload is planned from its specs resolved, and an
    /// ingest token that does not resolve holds up no source.
    #[tokio::test]
    #[allow(unsafe_code)]
    async fn a_reload_starts_stops_and_rebuilds_sources_as_a_restart_would() {
        tokio::time::pause();
        // SAFETY: test-only; a var name no other test sets.
        unsafe { std::env::set_var("DFE_FETCHER_TEST_RELOAD_REGION", "eu-west-1") };

        let source = dfe_fetcher_rest::RestInstance::default();
        let changed = dfe_fetcher_rest::RestInstance {
            interval_secs: Some(3),
            ..Default::default()
        };
        // (row, before, after, builds, whether the first driver survives)
        let rows = [
            ("added", None, Some(&source), 1, true),
            ("removed", Some(&source), None, 1, false),
            ("changed", Some(&source), Some(&changed), 2, false),
            ("unchanged", Some(&source), Some(&source), 1, true),
        ];

        for (row, before, after, want_builds, first_survives) in rows {
            let config_with = |instance: Option<&dfe_fetcher_rest::RestInstance>| {
                let mut cfg = test_config_no_jitter();
                cfg.scheduler.default_interval_secs = 2;
                if let Some(instance) = instance {
                    cfg.sources.rest.insert("counting".into(), instance.clone());
                }
                cfg
            };
            let startup = config_with(before);
            let shared = SharedConfig::new(startup.clone());
            let scheduler = Scheduler::new(&startup.scheduler, shared.clone(), None, "test".into());
            let metrics = Arc::new(Metrics::new());
            let factory = CountingFactory {
                shared: shared.clone(),
                metrics: Arc::clone(&metrics),
                builds: Arc::default(),
                regions: Arc::default(),
                stops: Arc::default(),
            };
            let shutdown = CancellationToken::new();
            let running = scheduler
                .start_sources(
                    factory.clone(),
                    &startup,
                    Arc::clone(&metrics),
                    Arc::new(|| true),
                    shutdown.clone(),
                )
                .expect("startup builds");

            run_for(5).await;
            let first: Vec<std::sync::Weak<Driver>> =
                running.drivers().iter().map(Arc::downgrade).collect();
            let first_ticks: Vec<u64> = factory
                .builds
                .lock()
                .unwrap()
                .iter()
                .map(|(_, ticks)| ticks.load(Ordering::Relaxed))
                .collect();
            assert!(
                first_ticks.iter().all(|&ticks| ticks >= 1),
                "{row}: a configured source ticks, got {first_ticks:?}"
            );

            // An unrelated edit with a spec in it, which the plan must see resolved.
            let mut reloaded = config_with(after);
            reloaded.sources.aws.enabled = true;
            reloaded.sources.aws.region = "env:DFE_FETCHER_TEST_RELOAD_REGION".into();
            reloaded.ingest.enabled = true;
            reloaded.ingest.auth_token =
                Some("env:DFE_FETCHER_TEST_NO_SUCH_TOKEN".to_owned().into());
            shared.update(reloaded);
            run_for(10).await;

            let builds = factory.builds.lock().unwrap();
            assert_eq!(builds.len(), want_builds, "{row}: builds");
            let want_ids: BTreeSet<String> =
                after.map(|_| "counting".to_string()).into_iter().collect();
            let ids: BTreeSet<String> =
                running.generations.lock().running.keys().cloned().collect();
            assert_eq!(ids, want_ids, "{row}: running sources");
            if after.is_some() {
                let (_, live) = builds.last().expect("a build");
                assert!(
                    live.load(Ordering::Relaxed) >= 1,
                    "{row}: the source the reload leaves configured ticks"
                );
            }
            for ((_, ticks), before_reload) in builds.iter().zip(&first_ticks) {
                if !first_survives {
                    assert_eq!(
                        ticks.load(Ordering::Relaxed),
                        *before_reload,
                        "{row}: a stopped driver must not tick again"
                    );
                }
            }
            assert_eq!(
                first.iter().all(|driver| driver.upgrade().is_some()),
                first_survives,
                "{row}: whether the startup driver is still held"
            );
            assert_eq!(
                factory.regions.lock().unwrap().last().map(String::as_str),
                Some("eu-west-1"),
                "{row}: the reload is planned from its resolved specs"
            );
            assert!(
                !shutdown.is_cancelled(),
                "{row}: a reload never shuts the process down"
            );
            shutdown.cancel();
        }

        // SAFETY: test-only, as above.
        unsafe { std::env::remove_var("DFE_FETCHER_TEST_RELOAD_REGION") };
    }

    /// A cursor store that records the end of every cursor written, and holds
    /// a write at its start while `hold` is set, until a permit is added.
    struct GatedStore {
        hold: AtomicBool,
        gate: tokio::sync::Semaphore,
        held: AtomicU64,
        ends: Mutex<Vec<chrono::DateTime<Utc>>>,
        cursor: Mutex<Option<CursorValue>>,
    }

    impl GatedStore {
        /// Let the held write finish, holding none after it.
        fn release(&self) {
            self.hold.store(false, Ordering::SeqCst);
            self.gate.add_permits(1);
        }

        fn held(&self) -> u64 {
            self.held.load(Ordering::SeqCst)
        }
    }

    impl CursorStore for GatedStore {
        fn get<'a>(
            &'a self,
            _: &'a str,
        ) -> BoxFuture<'a, dfe_fetcher_core::error::Result<Option<CursorValue>>> {
            Box::pin(std::future::ready(Ok(self.cursor.lock().unwrap().clone())))
        }
        fn set<'a>(
            &'a self,
            _: &'a str,
            value: &'a CursorValue,
        ) -> BoxFuture<'a, dfe_fetcher_core::error::Result<()>> {
            Box::pin(async move {
                if self.hold.load(Ordering::SeqCst) {
                    self.held.fetch_add(1, Ordering::SeqCst);
                    self.gate.acquire().await.unwrap().forget();
                    self.held.fetch_sub(1, Ordering::SeqCst);
                }
                self.ends.lock().unwrap().push(value.last_fetch_end);
                *self.cursor.lock().unwrap() = Some(value.clone());
                Ok(())
            })
        }
        fn delete<'a>(&'a self, _: &'a str) -> BoxFuture<'a, dfe_fetcher_core::error::Result<()>> {
            Box::pin(std::future::ready(Ok(())))
        }
    }

    /// A source runs one generation at a time. A generation caught committing
    /// its cursor, outside any cancellation select, or stopping its driver, is
    /// confirmed stopped before another starts: on a change, on a remove
    /// followed by a re-add, and past the join timeout, where the retry timer
    /// starts the source once the old one is down. The cursor never goes
    /// backwards, and shutdown waits for the last driver to stop.
    #[tokio::test]
    async fn a_source_runs_one_generation_at_a_time_across_reloads() {
        tokio::time::pause();
        let config_with = |interval_secs: Option<Option<u64>>| {
            let mut cfg = test_config_no_jitter();
            cfg.scheduler.default_interval_secs = 2;
            if let Some(interval_secs) = interval_secs {
                let instance = dfe_fetcher_rest::RestInstance {
                    interval_secs,
                    ..Default::default()
                };
                cfg.sources.rest.insert("counting".into(), instance);
            }
            cfg
        };
        let startup = config_with(Some(None));
        let shared = SharedConfig::new(startup.clone());
        let store = Arc::new(GatedStore {
            hold: AtomicBool::new(true),
            gate: tokio::sync::Semaphore::new(0),
            held: AtomicU64::new(0),
            ends: Mutex::default(),
            cursor: Mutex::default(),
        });
        let cursors: Arc<dyn CursorStore> = Arc::clone(&store) as Arc<dyn CursorStore>;
        let scheduler = Scheduler::new(
            &startup.scheduler,
            shared.clone(),
            Some(cursors),
            "test".into(),
        );
        let metrics = Arc::new(Metrics::new());
        let factory = CountingFactory {
            shared: shared.clone(),
            metrics: Arc::clone(&metrics),
            builds: Arc::default(),
            regions: Arc::default(),
            stops: Arc::default(),
        };
        let shutdown = CancellationToken::new();
        let running = scheduler
            .start_sources(
                factory.clone(),
                &startup,
                metrics,
                Arc::new(|| true),
                shutdown.clone(),
            )
            .expect("startup builds");
        let ticks = |build: usize| {
            factory.builds.lock().unwrap()[build]
                .1
                .load(Ordering::Relaxed)
        };
        let builds = || factory.builds.lock().unwrap().len();
        let ids = || {
            let ids: Vec<String> = running.generations.lock().running.keys().cloned().collect();
            ids
        };
        let hold_next_write = || async {
            store.hold.store(true, Ordering::SeqCst);
            for _ in 0..30 {
                if store.held() == 1 {
                    return;
                }
                run_for(1).await;
            }
            panic!("no write was held");
        };

        // A change while the first generation is committing its cursor.
        hold_next_write().await;
        shared.update(config_with(Some(Some(3))));
        run_for(5).await;
        assert_eq!(builds(), 2, "the new generation is built");
        assert_eq!(ticks(1), 0, "and does not run while the old one commits");
        store.release();
        run_for(10).await;
        assert!(ticks(1) >= 1, "it runs once the old generation has ended");

        // A remove, then a re-add, while the second generation commits.
        hold_next_write().await;
        shared.update(config_with(None));
        run_for(3).await;
        shared.update(config_with(Some(Some(3))));
        run_for(3).await;
        assert_eq!(builds(), 2, "the re-add waits for the removed generation");
        store.release();
        run_for(10).await;
        assert_eq!(builds(), 3, "then starts a third");
        assert!(ticks(2) >= 1, "which runs");

        // A change whose old generation outlives the join timeout.
        hold_next_write().await;
        shared.update(config_with(Some(Some(4))));
        run_for(DRIVER_STOP_TIMEOUT.as_secs() + 2).await;
        assert_eq!(builds(), 4, "the replacement is built");
        assert_eq!(ticks(3), 0, "but never started beside the old generation");
        assert!(ids().is_empty(), "so the source is stopped");
        store.release();
        run_for(3).await;
        assert!(ids().is_empty(), "until the next retry");
        run_for(SYNC_RETRY.as_secs() + 10).await;
        assert_eq!(ids(), ["counting"], "which starts it with no reload");
        assert_eq!(builds(), 5);
        assert!(ticks(4) >= 1, "and it runs");

        // A change whose old generation is held stopping its driver.
        factory.stops.hold.store(true, Ordering::SeqCst);
        shared.update(config_with(Some(Some(5))));
        run_for(5).await;
        assert_eq!(builds(), 6, "the replacement is built");
        assert_eq!(ticks(5), 0, "and waits for the old driver to stop");
        assert_eq!(factory.stops.position("stopped 4"), None);
        factory.stops.release();
        run_for(10).await;
        let stopped = factory
            .stops
            .position("stopped 4")
            .expect("the old driver stopped");
        let started = factory
            .stops
            .position("tick 5")
            .expect("the replacement ticks");
        assert!(
            stopped < started,
            "the old driver stopped before the replacement ran"
        );

        let ends = store.ends.lock().unwrap().clone();
        assert!(ends.len() >= 4, "every generation committed, got {ends:?}");
        assert!(
            ends.windows(2).all(|w| w[0] <= w[1]),
            "the cursor never goes backwards: {ends:?}"
        );
        assert!(!shutdown.is_cancelled());

        // Shutdown waits for a removed generation still stopping its driver.
        factory.stops.hold.store(true, Ordering::SeqCst);
        shared.update(config_with(None));
        run_for(DRIVER_STOP_TIMEOUT.as_secs() + 2).await;
        assert!(ids().is_empty(), "the source is removed");
        shutdown.cancel();
        let drained = tokio::spawn({
            let running = running.clone();
            async move { running.shutdown().await }
        });
        run_for(3).await;
        assert!(!drained.is_finished(), "shutdown waits for the held stop");
        factory.stops.release();
        run_for(2).await;
        assert!(drained.is_finished(), "and ends once it completes");
        assert!(factory.stops.position("stopped 5").is_some());
    }

    /// Shutdown tells every driver to stop, however many of them hang.
    #[tokio::test(start_paused = true)]
    async fn shutdown_stops_every_driver_past_the_ones_that_hang() {
        let shared = SharedConfig::new(test_config_no_jitter());
        let metrics = Arc::new(Metrics::new());
        let [hung, live] = [true, false].map(|hold| {
            let gate = StopGate::default();
            gate.hold.store(hold, Ordering::SeqCst);
            Arc::new(gate)
        });
        let mut generations = Generations::default();
        for build in 0..80 {
            let source = Box::new(Generation {
                units: vec![UnitSpec::new("unit", UnitShape::Incremental, "t")],
                ticks: Arc::default(),
                build,
                stops: Arc::clone(if build % 2 == 0 { &hung } else { &live }),
            });
            let id = format!("s{build}");
            let driver = driver_over(&shared, &metrics, &id, source);
            generations
                .stopping
                .insert(id, Stopping { driver, task: None });
        }
        let running = RunningSources {
            generations: Arc::new(parking_lot::Mutex::new(generations)),
            tasks: TaskTracker::new(),
        };
        running.shutdown().await;
        assert_eq!(live.log.lock().unwrap().len(), 40);
        assert!(hung.log.lock().unwrap().is_empty());
    }

    /// Let the paused clock's due ticks run to their next sleep: a cursor
    /// write finishes on the blocking pool in real time, so the source task
    /// is yielded to until the store has nothing pending.
    pub(super) async fn settle(store: &crate::cursor::file::FileCursorStore) {
        // Bounded so a write that never lands fails the test instead of hanging it.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            if store.pending_io() == 0 {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "a cursor read or write did not end"
            );
            std::thread::yield_now();
        }
    }

    /// Spawn a paced source over a cursor store seeded at `last_end` (empty
    /// when `None`), whose shape records each window and fails its first
    /// `fail_ticks` ticks and whose provider publishes `delay` behind the
    /// clock. Returns the windows the shape saw and the store, after
    /// `intervals` one-second ticks.
    async fn run_recorded_ticks(
        last_end: Option<chrono::DateTime<Utc>>,
        fail_ticks: u64,
        delay: Duration,
        intervals: usize,
    ) -> (Vec<FetchWindow>, Arc<crate::cursor::file::FileCursorStore>) {
        let mut cfg = test_config_no_jitter();
        cfg.scheduler.default_interval_secs = 1;
        cfg.cursor.default_window_hours = 1;
        let shared = SharedConfig::new(cfg);

        let dir = tempfile::TempDir::new().unwrap();
        let store = Arc::new(crate::cursor::file::FileCursorStore::new(
            dir.path().to_str().unwrap(),
        ));
        if let Some(last_end) = last_end {
            seed_cursor(&store, "test.recording", last_end).await;
        }

        let scheduler_config = SchedulerConfig {
            default_interval_secs: 1,
            max_concurrent_fetches: 10,
            jitter_percent: 0,
        };
        let scheduler = Scheduler::new(
            &scheduler_config,
            shared.clone(),
            Some(Arc::clone(&store) as Arc<dyn CursorStore>),
            "test".into(),
        );

        let metrics = Arc::new(Metrics::new());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let driver = recording_driver(&shared, &metrics, "recording", &seen, fail_ticks, delay);
        let shutdown = CancellationToken::new();
        scheduler.spawn_source_task(
            driver,
            Some(1),
            Arc::clone(&metrics),
            shutdown.clone(),
            Arc::new(|| true),
        );

        for _ in 0..intervals {
            tokio::time::advance(Duration::from_secs(1)).await;
            settle(&store).await;
        }
        shutdown.cancel();
        tokio::task::yield_now().await;

        let windows = seen.lock().unwrap().clone();
        (windows, store)
    }

    /// Each window past the first is as wide as the time since the last tick
    /// began, waits included, so a source never falls further behind the clock.
    #[tokio::test(start_paused = true)]
    async fn a_window_covers_the_time_since_the_last_tick_began() {
        for (interval, takes, ticks) in [
            (1, Duration::from_hours(3), 2),
            (3600, Duration::from_mins(30), 4),
        ] {
            let mut cfg = test_config_no_jitter();
            cfg.cursor.default_window_hours = 1;
            let shared = SharedConfig::new(cfg.clone());
            let dir = tempfile::TempDir::new().unwrap();
            let store = Arc::new(crate::cursor::file::FileCursorStore::new(
                dir.path().to_str().unwrap(),
            ));
            let behind = Utc::now() - chrono::Duration::hours(12);
            seed_cursor(&store, "test.recording", behind).await;
            let scheduler = Scheduler::new(
                &cfg.scheduler,
                shared.clone(),
                Some(Arc::clone(&store) as Arc<dyn CursorStore>),
                "test".into(),
            );
            let metrics = Arc::new(Metrics::new());
            let seen = Arc::new(Mutex::new(Vec::new()));
            let driver = driver_over(
                &shared,
                &metrics,
                "recording",
                Box::new(Recording {
                    units: vec![UnitSpec::new("unit", UnitShape::Incremental, "t")],
                    seen: Arc::clone(&seen),
                    ticks: Arc::new(AtomicU64::new(0)),
                    fail_ticks: 0,
                    delay: Duration::ZERO,
                    takes,
                }),
            );
            let shutdown = CancellationToken::new();
            let began = Arc::new(Mutex::new(Vec::new()));
            // The pipeline is busy the first time each tick asks.
            let asked = AtomicU64::new(0);
            let ready: ReadyFn = Arc::new({
                let began = Arc::clone(&began);
                move || {
                    let ready = asked.fetch_add(1, Ordering::Relaxed) % 2 == 1;
                    if ready {
                        began.lock().unwrap().push(tokio::time::Instant::now());
                    }
                    ready
                }
            });
            scheduler.spawn_source_task(driver, Some(interval), metrics, shutdown.clone(), ready);
            while seen.lock().unwrap().len() < ticks {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
            shutdown.cancel();

            let seen = seen.lock().unwrap().clone();
            let began = began.lock().unwrap().clone();
            assert_eq!((seen[0].end - seen[0].start).num_seconds(), 3600);
            for (window, ticks) in seen[1..].iter().zip(began.windows(2)) {
                let span = (window.end - window.start).to_std().unwrap();
                let passed = ticks[1] - ticks[0];
                assert!(
                    span.abs_diff(passed) < Duration::from_secs(1),
                    "every {interval} s: {span:?} read in {passed:?}"
                );
            }
        }
    }

    /// A failed tick's error can quote the provider at any length, so the line
    /// logged for it is cut.
    #[tokio::test(start_paused = true)]
    async fn a_failed_tick_logs_a_bounded_error() {
        let errors = scheduler_events(tracing::Level::ERROR);
        let _guard = tracing::subscriber::set_default(errors.clone());
        let last_end = Utc::now() - chrono::Duration::minutes(30);

        run_recorded_ticks(Some(last_end), 1, Duration::ZERO, 2).await;

        assert_eq!(errors.count(), 1);
        let logged = errors.last();
        assert!(logged.contains("recording: xxx"), "{logged:.200}");
        assert!(logged.len() < 5000, "{} bytes", logged.len());
    }

    /// A unit that lists five items, two a tick, from its item checkpoint or
    /// the window, beside a unit that only counts its windows.
    struct Backlog {
        units: Vec<UnitSpec>,
        first: chrono::DateTime<Utc>,
        listed: Arc<Mutex<Vec<String>>>,
        seen_by_sibling: Arc<Mutex<Vec<FetchWindow>>>,
    }

    impl RowSource for Backlog {
        fn name(&self) -> &'static str {
            "backlog"
        }
        fn maturity(&self) -> SourceMaturity {
            SourceMaturity::Alpha
        }
        fn units(&self) -> &[UnitSpec] {
            &self.units
        }
        fn rows<'a>(&'a self, tick: TickCtx<'a>) -> RowStream<'a> {
            use dfe_fetcher_core::{Mark, Row};
            let window = tick.window.expect("a windowed unit");
            if &*tick.unit.name == "sibling" {
                self.seen_by_sibling.lock().unwrap().push(window.clone());
                return futures::stream::empty().boxed();
            }
            let left = (0..5)
                .map(|n| {
                    (
                        self.first + chrono::Duration::minutes(n),
                        format!("item{n}"),
                    )
                })
                .filter(|(position, _)| match tick.checkpoint {
                    Some(CheckpointValue::Item { position: read, .. }) => position > read,
                    _ => *position >= window.start,
                })
                .filter(|(position, _)| *position < window.end)
                .collect::<Vec<_>>();
            let capped = (left.len() > 2).then(|| Ok(Row::mark_only(Mark::Capped)));
            let mut listed = self.listed.lock().unwrap();
            let rows = left.into_iter().take(2).map(|(position, key)| {
                listed.push(key.clone());
                let key = key.into_boxed_str();
                Ok(Row::mark_only(Mark::Item { key, position }))
            });
            futures::stream::iter(rows.chain(capped).collect::<Vec<_>>()).boxed()
        }
        fn probe(&self) -> BoxFuture<'_, dfe_fetcher_core::Result<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// A window with items left past a unit's cap is not committed, so losing
    /// that unit's item checkpoint reads items twice and passes none over. The
    /// unit beside it reads each part of the window once.
    #[tokio::test(start_paused = true)]
    async fn a_checkpoint_lost_during_a_capped_backlog_skips_no_item() {
        let mut cfg = test_config_no_jitter();
        cfg.scheduler.default_interval_secs = 1;
        cfg.cursor.default_window_hours = 1;
        let shared = SharedConfig::new(cfg.clone());
        let metrics = Arc::new(Metrics::new());
        let dir = tempfile::TempDir::new().unwrap();
        let store = Arc::new(crate::cursor::file::FileCursorStore::new(
            dir.path().to_str().unwrap(),
        ));
        let cursors: Arc<dyn CursorStore> = Arc::clone(&store) as _;
        let listed = Arc::new(Mutex::new(Vec::new()));
        let seen_by_sibling = Arc::new(Mutex::new(Vec::new()));
        let state = Arc::new(PipelineState::for_tests(
            shared.clone(),
            Arc::clone(&metrics),
            None,
        ));
        let driver = Arc::new(Driver::new(DriverParts {
            shape: Box::new(Backlog {
                units: ["items", "sibling"]
                    .map(|unit| UnitSpec::new(unit, UnitShape::Incremental, "t"))
                    .to_vec(),
                first: Utc::now() - chrono::Duration::minutes(30),
                listed: Arc::clone(&listed),
                seen_by_sibling: Arc::clone(&seen_by_sibling),
            }),
            connection_id: "backlog".into(),
            instance_id: "test".into(),
            shared_config: shared.clone(),
            emitter: Emitter::new(Arc::clone(&state), Arc::clone(&metrics), 4),
            pressure: None,
            memory_guard: Arc::clone(state.memory_guard()),
            checkpoints: Some(Arc::clone(&cursors)),
            metrics: Arc::clone(&metrics),
            shutdown: CancellationToken::new(),
        }));
        let scheduler = Scheduler::new(&cfg.scheduler, shared, Some(cursors), "test".into());
        let shutdown = CancellationToken::new();
        scheduler.spawn_source_task(
            driver,
            Some(1),
            metrics,
            shutdown.clone(),
            Arc::new(|| true),
        );

        let item_checkpoint = "test.backlog.items";
        let mut lost = false;
        for _ in 0..8 {
            tokio::time::advance(Duration::from_secs(1)).await;
            settle(&store).await;
            if !lost && store.get(item_checkpoint).await.unwrap().is_some() {
                store.delete(item_checkpoint).await.unwrap();
                lost = true;
            }
        }
        shutdown.cancel();
        assert!(lost, "the first tick commits the item checkpoint");

        assert_eq!(
            *listed.lock().unwrap(),
            [
                "item0", "item1", "item0", "item1", "item2", "item3", "item4"
            ]
        );
        let windows = seen_by_sibling.lock().unwrap().clone();
        assert!(windows.len() >= 4, "{windows:?}");
        assert!(
            windows.windows(2).all(|w| w[0].end == w[1].start),
            "the sibling reads nothing twice: {windows:?}"
        );
    }

    /// One scheduled tick of a REST source whose two units both answer 500,
    /// with the service metrics attached as they are in production, counts one
    /// API error per failed unit: two, labelled `5xx`.
    #[tokio::test]
    async fn each_failed_unit_is_counted_once_in_api_errors() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .respond_with(wiremock::ResponseTemplate::new(500))
            .mount(&server)
            .await;

        let profile: dfe_fetcher_rest::profile::RestProfile = scalo::yaml::from_str("profile: counted\nbase_url: \"{{ vars.base_url }}\"\nauth:\n  accepts: [api_key]\n  api_key: { header: X-Api-Key }\nretry: { max_retries: 0 }\nendpoints:\n  - { unit: a, path: /a, rows: { decoder: json_array } }\n  - { unit: b, path: /b, rows: { decoder: json_array } }\n", "profile.yaml", scalo::yaml::Profile::Config)
        .expect("profile");
        let instance: dfe_fetcher_rest::profile::RestInstance = scalo::yaml::from_str(&format!(
            "profile: counted\ntopic: t\nauth: {{ mode: api_key, key: the-key }}\nvars: {{ base_url: \"{}\" }}\n",
            server.uri()
        ), "profile.yaml", scalo::yaml::Profile::Config)
        .expect("instance");
        let shape = rest_source(
            &profile,
            &instance,
            "counted",
            dfe_fetcher_rest::request::http_client(&scalo::tls::ClientTlsConfig::default())
                .expect("client"),
            &dfe_fetcher_rest::request::exchange_clients(&scalo::tls::ClientTlsConfig::default())
                .expect("exchange client"),
        )
        .expect("shape");

        let manager = scalo::metrics::MetricsManager::new("dfe_fetcher_test_api_errors");
        let metrics = Arc::new(Metrics::with_dfe(&manager));
        let shared = SharedConfig::new(test_config_no_jitter());
        let driver = driver_over(&shared, &metrics, "counted", shape);
        let scheduler = Scheduler::new(
            &SchedulerConfig {
                default_interval_secs: 1,
                max_concurrent_fetches: 10,
                jitter_percent: 0,
            },
            shared.clone(),
            None,
            "test".into(),
        );
        let shutdown = CancellationToken::new();
        scheduler.spawn_source_task(
            driver,
            Some(1),
            Arc::clone(&metrics),
            shutdown.clone(),
            Arc::new(|| true),
        );

        // Cancelled as soon as the first tick is recorded failed, a second away.
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        // Each read drains the recorder, so the API errors are summed across reads.
        let mut api_errors = 0;
        loop {
            let [failed_ticks, failed_units] = recorder
                .counters(&[
                    ("dfe_fetcher_fetches_total", &[("status", "error")]),
                    (
                        "dfe_fetcher_api_errors_total",
                        &[("source", "counted"), ("code", "5xx")],
                    ),
                ])
                .try_into()
                .expect("two counters asked for");
            api_errors += failed_units.unwrap_or(0);
            if failed_ticks.is_some_and(|ticks| ticks > 0) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the tick never failed"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        shutdown.cancel();

        assert_eq!(
            api_errors, 2,
            "one per failed unit, not one per unit plus one per tick"
        );
    }

    /// A tick that fails is retried over the window that failed. The cursor
    /// does not move on failure, so the end has to be pinned or the retry is
    /// wider than the attempt that already failed.
    #[tokio::test]
    async fn a_failed_tick_is_retried_over_the_same_window() {
        tokio::time::pause();

        let last_end = Utc::now() - chrono::Duration::hours(6);
        let (seen, _store) = run_recorded_ticks(Some(last_end), u64::MAX, Duration::ZERO, 10).await;

        assert!(
            seen.len() >= 2,
            "the source should have ticked at least twice, got {}",
            seen.len()
        );
        assert_eq!(seen[1], seen[0], "the retry repeats the window that failed");
        assert_eq!(
            seen[0].end - seen[0].start,
            chrono::Duration::hours(1),
            "six hours behind, the first window still spans one hour"
        );
    }

    /// A provider that publishes records two minutes behind the clock is
    /// never asked past now minus two minutes, from a cold start or from a
    /// cursor, so the cursor never passes a record not yet published.
    #[tokio::test]
    async fn a_window_ends_the_providers_delay_before_now() {
        tokio::time::pause();
        let delay = chrono::Duration::minutes(2);

        for last_end in [None, Some(Utc::now() - chrono::Duration::minutes(30))] {
            let (seen, _store) = run_recorded_ticks(last_end, 0, delay.to_std().unwrap(), 10).await;
            assert!(seen.len() >= 2, "{last_end:?}: ticked {}", seen.len());
            for window in &seen {
                assert!(
                    window.end <= Utc::now() - delay,
                    "{last_end:?}: {window:?} ends inside the provider's delay"
                );
                assert!(window.end >= window.start, "{window:?}");
            }
            assert_eq!(
                seen[1].start, seen[0].end,
                "the next window starts where the settled one ended"
            );
        }
    }

    /// A cold start that fails is retried over the window that failed, not a
    /// lookback that has slid on with the clock: the records at the start of
    /// the first window were never delivered, and a sliding retry would leave
    /// them behind once it succeeds. The success then writes the cursor at
    /// that window's end, so the source walks forward from there.
    #[tokio::test]
    async fn a_failed_cold_start_is_retried_over_the_window_that_failed() {
        tokio::time::pause();

        let (seen, store) = run_recorded_ticks(None, 2, Duration::ZERO, 10).await;

        assert!(
            seen.len() >= 4,
            "the source should have ticked at least four times, got {}",
            seen.len()
        );
        assert_eq!(
            seen[1], seen[0],
            "the first retry repeats the failed window"
        );
        assert_eq!(seen[2], seen[0], "and so does the retry that succeeds");
        assert_eq!(
            seen[3].start, seen[0].end,
            "the next window runs on from the cursor the success wrote"
        );
        let cursor = store
            .get("test.recording")
            .await
            .unwrap()
            .expect("the success wrote a cursor");
        assert!(cursor.last_fetch_end >= seen[0].end);
    }

    /// A window holding more rows than the page ceiling allows is fetched in
    /// halves inside the one tick: the tick succeeds, the halves that fit tile
    /// the whole window with no gap and no overlap, the split is counted, and
    /// the sibling unit is asked for the window once.
    #[tokio::test]
    async fn a_window_over_the_page_ceiling_is_fetched_in_halves_within_the_tick() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let shared = SharedConfig::new(test_config_no_jitter());
        let metrics = Arc::new(Metrics::new());
        let fits = chrono::Duration::minutes(10);
        let (driver, (dense_seen, sibling_seen)) = dense_driver(&shared, &metrics, fits);
        let start = Utc::now() - chrono::Duration::hours(6);
        let window = FetchWindow {
            start,
            end: start + chrono::Duration::hours(1),
        };

        driver
            .run_tick(Some(&window))
            .await
            .expect("the tick covers the window in halves");

        let mut fetched: Vec<FetchWindow> = dense_seen
            .lock()
            .unwrap()
            .iter()
            .filter(|w| w.end - w.start <= fits)
            .cloned()
            .collect();
        fetched.sort_by_key(|w| w.start);
        assert_eq!(fetched.first().map(|w| w.start), Some(window.start));
        assert_eq!(fetched.last().map(|w| w.end), Some(window.end));
        for pair in fetched.windows(2) {
            assert_eq!(pair[0].end, pair[1].start, "no gap and no overlap");
        }
        assert_eq!(
            *sibling_seen.lock().unwrap(),
            std::slice::from_ref(&window),
            "the sibling unit fetches the window once"
        );
        assert_eq!(
            recorder.counter(
                "dfe_fetcher_windows_narrowed_total",
                &[("source", "dense"), ("unit", "dense")]
            ),
            Some(7),
            "one hour down to 7.5-minute halves is seven splits"
        );
    }

    /// A half that stops at the item cap ends the unit's tick: the later half
    /// would commit an item checkpoint past the items the cap left unread.
    #[tokio::test]
    async fn a_capped_half_is_the_last_one_asked_for() {
        let shared = SharedConfig::new(test_config_no_jitter());
        let metrics = Arc::new(Metrics::new());
        let asked = Arc::new(Mutex::new(Vec::new()));
        let source = OverCeiling {
            units: vec![UnitSpec::new("dense", UnitShape::Incremental, "t")],
            fits: chrono::Duration::minutes(30),
            overlap: std::time::Duration::ZERO,
            retention: None,
            capped: true,
            seen_by_dense: Arc::clone(&asked),
            seen_by_sibling: Arc::default(),
        };
        let driver = driver_over(&shared, &metrics, "dense", Box::new(source));
        let start = Utc::now() - chrono::Duration::hours(6);
        let to = |minutes| FetchWindow {
            start,
            end: start + chrono::Duration::minutes(minutes),
        };

        let report = driver
            .run_tick(Some(&to(60)))
            .await
            .expect("a cap is no failure");
        assert!(report.capped, "the unit keeps its window");
        assert_eq!(*asked.lock().unwrap(), [to(60), to(30)]);
    }

    /// The overlap widens the scheduler's window once. The halves tile the
    /// widened window and none of them adds the overlap again, so an overlap
    /// wider than a window that fits cannot keep a busy window from splitting.
    #[tokio::test]
    async fn an_overlap_is_added_once_before_the_window_is_split() {
        let shared = SharedConfig::new(test_config_no_jitter());
        let metrics = Arc::new(Metrics::new());
        let fits = chrono::Duration::minutes(10);
        let overlap = chrono::Duration::minutes(30);
        let (driver, (dense_seen, sibling_seen)) = dense_driver_with(
            &shared,
            &metrics,
            fits,
            overlap.to_std().expect("a positive overlap"),
            None,
        );
        let start = Utc::now() - chrono::Duration::hours(6);
        let window = FetchWindow {
            start,
            end: start + chrono::Duration::hours(1),
        };

        driver
            .run_tick(Some(&window))
            .await
            .expect("an overlap wider than a window that fits still splits");

        let mut fetched: Vec<FetchWindow> = dense_seen
            .lock()
            .unwrap()
            .iter()
            .filter(|w| w.end - w.start <= fits)
            .cloned()
            .collect();
        fetched.sort_by_key(|w| w.start);
        assert_eq!(
            fetched.first().map(|w| w.start),
            Some(window.start - overlap)
        );
        assert_eq!(fetched.last().map(|w| w.end), Some(window.end));
        for pair in fetched.windows(2) {
            assert_eq!(pair[0].end, pair[1].start, "no gap and no second overlap");
        }
        assert_eq!(
            sibling_seen.lock().unwrap()[0].start,
            window.start - overlap,
            "every unit reads from the widened start"
        );
    }

    /// A half asked for after the provider stopped serving its start moves up to
    /// what is still served, and one it no longer serves at all is not asked for.
    #[tokio::test]
    async fn a_half_the_provider_stopped_serving_moves_up() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let shared = SharedConfig::new(test_config_no_jitter());
        let metrics = Arc::new(Metrics::new());
        let (driver, (dense_seen, _)) = dense_driver_with(
            &shared,
            &metrics,
            chrono::Duration::minutes(20),
            std::time::Duration::ZERO,
            Some(std::time::Duration::from_hours(4)),
        );
        let limit = Utc::now() - chrono::Duration::hours(4);
        let window = FetchWindow {
            start: limit - chrono::Duration::minutes(45),
            end: limit + chrono::Duration::minutes(15),
        };

        driver
            .run_tick(Some(&window))
            .await
            .expect("the tick reads on");

        let asked = dense_seen.lock().unwrap().clone();
        assert_eq!(asked[0], window, "the first run is asked as planned");
        assert_eq!(asked.len(), 2, "{asked:?}");
        assert!(asked[1].start >= limit + chrono::Duration::minutes(1));
        assert_eq!(asked[1].end, window.end);
    }

    /// A window that is still over the ceiling at one second cannot be split
    /// further, so the tick fails and the cursor stays put rather than skip it.
    #[tokio::test]
    async fn a_ceiling_at_the_narrowest_window_fails_the_tick() {
        let shared = SharedConfig::new(test_config_no_jitter());
        let metrics = Arc::new(Metrics::new());
        let (driver, (dense_seen, _)) =
            dense_driver(&shared, &metrics, chrono::Duration::milliseconds(500));
        let start = Utc::now() - chrono::Duration::hours(1);
        let window = FetchWindow {
            start,
            end: start + chrono::Duration::seconds(8),
        };

        let err = driver
            .run_tick(Some(&window))
            .await
            .expect_err("a one-second window over the ceiling fails");

        assert!(
            matches!(
                err,
                Error::Framework(dfe_fetcher_core::Error::PageCeiling { .. })
            ),
            "{err:?}"
        );
        assert!(
            dense_seen
                .lock()
                .unwrap()
                .iter()
                .all(|w| w.end - w.start >= chrono::Duration::seconds(1)),
            "no window narrower than one second is asked for"
        );
    }

    /// A source whose window holds more rows than the page ceiling allows
    /// still advances its cursor, a whole window per tick, instead of failing
    /// the same window for ever.
    #[tokio::test]
    async fn a_source_whose_window_exceeds_the_page_ceiling_still_advances() {
        tokio::time::pause();

        let mut cfg = test_config_no_jitter();
        cfg.scheduler.default_interval_secs = 1;
        cfg.cursor.default_window_hours = 1;
        let shared = SharedConfig::new(cfg);
        let dir = tempfile::TempDir::new().unwrap();
        let store = Arc::new(crate::cursor::file::FileCursorStore::new(
            dir.path().to_str().unwrap(),
        ));
        let last_end = Utc::now() - chrono::Duration::hours(30);
        seed_cursor(&store, "test.dense", last_end).await;
        let scheduler = Scheduler::new(
            &SchedulerConfig {
                default_interval_secs: 1,
                max_concurrent_fetches: 10,
                jitter_percent: 0,
            },
            shared.clone(),
            Some(Arc::clone(&store) as Arc<dyn CursorStore>),
            "test".into(),
        );
        let metrics = Arc::new(Metrics::new());
        let (driver, _) = dense_driver(&shared, &metrics, chrono::Duration::minutes(10));
        let shutdown = CancellationToken::new();
        scheduler.spawn_source_task(
            driver,
            Some(1),
            Arc::clone(&metrics),
            shutdown.clone(),
            Arc::new(|| true),
        );

        for _ in 0..10 {
            tokio::time::advance(Duration::from_secs(1)).await;
            settle(&store).await;
        }
        shutdown.cancel();

        let cursor = store
            .get("test.dense")
            .await
            .unwrap()
            .expect("a cursor is stored");
        assert!(
            cursor.last_fetch_end - last_end >= chrono::Duration::hours(2),
            "the cursor advanced whole windows, got {}",
            cursor.last_fetch_end - last_end
        );
    }

    /// A source catching up after a long outage drains in bounded steps: no
    /// window is wider than the configured span, each one either advances to
    /// the last end or retries the same start, and the cursor walks forward a
    /// span at a time instead of jumping to now.
    #[tokio::test]
    async fn a_long_outage_drains_in_bounded_steps() {
        tokio::time::pause();

        let span = chrono::Duration::hours(1);
        let last_end = Utc::now() - chrono::Duration::hours(30);
        let (seen, store) = run_recorded_ticks(Some(last_end), 1, Duration::ZERO, 20).await;

        assert!(
            seen.len() >= 3,
            "the source should have ticked at least three times, got {}",
            seen.len()
        );
        for pair in seen.windows(2) {
            let (prev, next) = (&pair[0], &pair[1]);
            assert!(
                next.start == prev.end || next.start == prev.start,
                "a window advances to the last end or retries the same start: {prev:?} then {next:?}"
            );
            assert!(
                next.end - next.start <= span,
                "no window is wider than the configured span: {next:?}"
            );
        }

        let cursor = store
            .get("test.recording")
            .await
            .unwrap()
            .expect("the successful ticks wrote a cursor");
        let advanced = cursor.last_fetch_end - last_end;
        assert_eq!(
            advanced.num_seconds() % span.num_seconds(),
            0,
            "the cursor advances a whole span at a time, got {advanced}"
        );
        assert!(
            advanced >= span * 2,
            "several spans should have drained, got {advanced}"
        );
        assert!(
            cursor.last_fetch_end < Utc::now() - chrono::Duration::hours(10),
            "the cursor walked forward rather than jumping to now"
        );
    }

    // -- write_cursor tests --

    #[tokio::test]
    async fn test_write_cursor_no_store_is_noop() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let metrics = Metrics::new();
        let window = FetchWindow {
            start: Utc::now() - chrono::Duration::hours(1),
            end: Utc::now(),
        };
        // Must not panic, must not touch metrics
        let cursor = window_cursor("some.key", window.end, BTreeMap::new(), 42);
        write_cursor(None, &cursor, &metrics).await;

        assert_eq!(
            recorder.counters(&[
                ("dfe_fetcher_cursor_writes_total", &[]),
                ("dfe_fetcher_cursor_write_failures_total", &[]),
            ]),
            [None, None],
            "a write with no store counts neither a success nor a failure"
        );
    }

    #[tokio::test]
    async fn test_write_cursor_with_store_increments_metric() {
        use crate::cursor::file::FileCursorStore;

        let recorder = Recorder::new();
        let _recording = recorder.install();
        let dir = tempfile::TempDir::new().unwrap();
        let store = FileCursorStore::new(dir.path().to_str().unwrap());
        let metrics = Metrics::new();
        let window = FetchWindow {
            start: Utc::now() - chrono::Duration::hours(1),
            end: Utc::now(),
        };
        let cursor = window_cursor("source.test", window.end, BTreeMap::new(), 7);
        write_cursor(Some(&store), &cursor, &metrics).await;

        assert_eq!(
            recorder.counter("dfe_fetcher_cursor_writes_total", &[]),
            Some(1),
            "a successful write counts"
        );

        // And the cursor is readable back with the written values
        let stored = store
            .get("source.test")
            .await
            .unwrap()
            .expect("cursor persisted");
        assert_eq!(stored.last_fetch_records, 7);
    }

    /// The cursor moves the window on every tick: the next window starts
    /// where the written one ended, so a source that needs several ticks to
    /// drain a busy window never re-reads what it has already landed.
    #[tokio::test]
    async fn test_the_next_window_starts_where_the_written_cursor_ended() {
        use crate::cursor::file::FileCursorStore;

        let dir = tempfile::TempDir::new().unwrap();
        let store = FileCursorStore::new(dir.path().to_str().unwrap());
        let metrics = Metrics::new();

        let span = chrono::Duration::hours(1);
        let first =
            lookback_window(Some(&store), "source.paced", span, None, &metrics, "test").await;
        let cursor = window_cursor("source.paced", first.end, BTreeMap::new(), 10_000);
        write_cursor(Some(&store), &cursor, &metrics).await;
        let second =
            lookback_window(Some(&store), "source.paced", span, None, &metrics, "test").await;

        assert_eq!(
            second.start, first.end,
            "the second window starts at the first window's end"
        );
        assert!(second.end > second.start);
        assert!(
            second.start > first.start,
            "the window moved rather than being re-read from the lookback"
        );
    }

    // -- effective_interval with source override --

    #[test]
    fn test_effective_interval_source_override_60_seconds() {
        let config = SchedulerConfig {
            default_interval_secs: 300,
            max_concurrent_fetches: 10,
            jitter_percent: 0,
        };
        let shared = SharedConfig::new(test_config_no_jitter());
        let scheduler = Scheduler::new(&config, shared, None, "test".into());

        let interval = scheduler.effective_interval(Some(60));
        assert_eq!(
            interval.as_secs(),
            60,
            "source override should take precedence over default"
        );
    }

    // -- calculate_jitter edge cases --

    #[test]
    fn test_calculate_jitter_100_percent_bounded() {
        // 100% jitter on base=100 => max_jitter=100, fastrand in [0, 100)
        let j = calculate_jitter(100, 100);
        assert!(j < 100, "100% jitter on 100 should be < 100, got {j}");
    }

    #[test]
    fn test_calculate_jitter_rounds_down_to_zero() {
        // base=10, jitter_percent=1 => 10 * 1 / 100 = 0 (integer division)
        // max_jitter==0 path returns 0
        let j = calculate_jitter(10, 1);
        assert_eq!(
            j, 0,
            "tiny jitter that rounds to 0 must return 0, not panic"
        );
    }

    #[test]
    fn test_calculate_jitter_large_values_no_overflow() {
        // Large base with 50% jitter must compute without panicking on overflow.
        // u64::MAX / 200 * 50 / 100 fits easily in u64.
        let base = u64::MAX / 200;
        let j = calculate_jitter(base, 50);
        let expected_max = base * 50 / 100;
        assert!(
            j < expected_max,
            "jitter {j} must be < expected max {expected_max}"
        );
    }

    #[test]
    fn test_calculate_jitter_repeated_within_bound() {
        // Call many times to get coverage of the fastrand path, all must be in range.
        for _ in 0..50 {
            let j = calculate_jitter(1000, 25);
            assert!(j < 250, "25% of 1000 must yield < 250, got {j}");
        }
    }

    // -- Scheduler concurrency configuration --

    #[test]
    fn test_scheduler_with_max_concurrent_one() {
        // Semaphore is constructed internally -- verify the scheduler still
        // reports a sensible effective interval when configured for
        // single-flight concurrency.
        let config = SchedulerConfig {
            default_interval_secs: 120,
            max_concurrent_fetches: 1,
            jitter_percent: 0,
        };
        let shared = SharedConfig::new(test_config_no_jitter());
        let scheduler = Scheduler::new(&config, shared, None, "singleton".into());

        let interval = scheduler.effective_interval(None);
        assert_eq!(
            interval.as_secs(),
            300,
            "effective_interval reads from shared config default (300s), not SchedulerConfig"
        );

        // A source-level override is still honoured
        let overridden = scheduler.effective_interval(Some(45));
        assert_eq!(overridden.as_secs(), 45);
    }

    /// Under `refuse`, a source with no cursor is never fetched, each tick is
    /// counted a failure, and the schedule keeps running for a cursor to
    /// appear.
    #[tokio::test]
    async fn refuse_never_fetches_a_source_with_no_cursor() {
        use crate::cursor::file::FileCursorStore;

        let recorder = Recorder::new();
        let _recording = recorder.install();
        let errors = scheduler_events(tracing::Level::ERROR);
        let _guard = tracing::subscriber::set_default(errors.clone());
        tokio::time::pause();

        let dir = tempfile::TempDir::new().unwrap();
        let store = Arc::new(FileCursorStore::new(dir.path().to_str().unwrap()));
        let mut cfg = test_config_no_jitter();
        cfg.scheduler.default_interval_secs = 1;
        cfg.cursor.on_missing_cursor = MissingCursor::Refuse;
        let shared = SharedConfig::new(cfg);
        let scheduler = Scheduler::new(
            &SchedulerConfig {
                default_interval_secs: 1,
                max_concurrent_fetches: 10,
                jitter_percent: 0,
            },
            shared.clone(),
            Some(Arc::clone(&store) as Arc<dyn CursorStore>),
            "inst".into(),
        );

        let metrics = Arc::new(Metrics::new());
        let ticks = Arc::new(AtomicU64::new(0));
        let driver = counting_driver(&shared, &metrics, "refused", Arc::clone(&ticks));
        let shutdown = CancellationToken::new();
        scheduler.spawn_source_task(
            driver,
            Some(1),
            Arc::clone(&metrics),
            shutdown.clone(),
            Arc::new(|| true),
        );

        for _ in 0..10 {
            tokio::time::advance(Duration::from_secs(1)).await;
            settle(&store).await;
        }
        shutdown.cancel();

        assert_eq!(ticks.load(Ordering::Relaxed), 0, "nothing is fetched");
        assert_eq!(
            errors.count(),
            1,
            "the refusal is logged once in its window, not once a tick"
        );
        let [cold_starts, failed_fetches] = recorder
            .counters(&[
                ("dfe_fetcher_cursor_cold_start_total", &[]),
                ("dfe_fetcher_fetches_total", &[("status", "error")]),
            ])
            .try_into()
            .expect("two counters asked for");
        assert!(
            cold_starts.is_some_and(|n| n >= 2),
            "every refused tick is a counted cold start, got {cold_starts:?}"
        );
        assert!(
            failed_fetches.is_some_and(|n| n >= 1),
            "a refused tick counts as a failed fetch, got {failed_fetches:?}"
        );
    }

    /// Two drivers over the SAME shape but DIFFERENT connection ids must
    /// checkpoint under DIFFERENT cursor keys (cursor key = connection id),
    /// so accounts of one type do not collide.
    #[tokio::test]
    async fn test_per_connection_cursor_keys() {
        use crate::cursor::file::FileCursorStore;

        tokio::time::pause();

        let dir = tempfile::TempDir::new().unwrap();
        let store = Arc::new(FileCursorStore::new(dir.path().to_str().unwrap()));

        let mut cfg = crate::config::Config::default();
        cfg.scheduler.default_interval_secs = 1;
        cfg.scheduler.jitter_percent = 0;
        let shared = SharedConfig::new(cfg);
        let sched_cfg = SchedulerConfig {
            default_interval_secs: 1,
            max_concurrent_fetches: 10,
            jitter_percent: 0,
        };
        let scheduler = Scheduler::new(
            &sched_cfg,
            shared.clone(),
            Some(Arc::clone(&store) as Arc<dyn CursorStore>),
            "inst".into(),
        );

        let metrics = Arc::new(Metrics::new());
        let shutdown = CancellationToken::new();
        let is_ready = Arc::new(|| true);

        for conn in ["acct-a", "acct-b"] {
            let driver = counting_driver(&shared, &metrics, conn, Arc::default());
            scheduler.spawn_source_task(
                driver,
                Some(1),
                metrics.clone(),
                shutdown.clone(),
                is_ready.clone(),
            );
        }

        // Advance past the initial sleep, one fetch, and the cursor write.
        for _ in 0..10 {
            tokio::time::advance(Duration::from_secs(1)).await;
            settle(&store).await;
        }

        // Each connection has its OWN cursor key ({instance}.{connection_id}),
        // NOT the shared shape name ("inst.counting").
        assert!(
            store.get("inst.acct-a").await.unwrap().is_some(),
            "connection acct-a must checkpoint under its own cursor key"
        );
        assert!(
            store.get("inst.acct-b").await.unwrap().is_some(),
            "connection acct-b must checkpoint under its own cursor key"
        );
        assert!(
            store.get("inst.counting").await.unwrap().is_none(),
            "cursor must NOT be keyed on the shape name"
        );

        shutdown.cancel();
    }

    // --- Error::api_error_code tests ---

    #[test]
    fn test_classify_timed_out() {
        let err = Error::Source("request timed out".to_string());
        assert_eq!(Error::api_error_code(&err), "timeout");
    }

    #[test]
    fn test_classify_timeout_keyword() {
        let err = Error::Source("connection timeout reached".to_string());
        assert_eq!(Error::api_error_code(&err), "timeout");
    }

    #[test]
    fn test_classify_connection_refused() {
        let err = Error::Source("connection refused".to_string());
        assert_eq!(Error::api_error_code(&err), "network");
    }

    #[test]
    fn test_classify_dns_failure() {
        let err = Error::Source("DNS resolution failed".to_string());
        assert_eq!(Error::api_error_code(&err), "network");
    }

    #[test]
    fn test_classify_empty_message() {
        let err = Error::Source(String::new());
        assert_eq!(Error::api_error_code(&err), "network");
    }

    fn api(status: u16, text: &str) -> Error {
        Error::Framework(dfe_fetcher_core::Error::Api {
            status,
            text: text.to_owned(),
            throttled: false,
        })
    }

    /// An HTTP answer classifies from its typed status alone: a 429 is a
    /// throttle whatever the body says, a 4xx a client error, a 5xx an
    /// upstream one, S3's SlowDown a throttle, and a 408 a timeout.
    #[test]
    fn test_classify_http_answers_by_typed_status() {
        assert_eq!(Error::api_error_code(&api(429, "")), "throttle");
        assert_eq!(
            Error::api_error_code(&api(429, "500 mentioned")),
            "throttle"
        );
        for status in [400, 401, 403, 404, 422] {
            assert_eq!(
                Error::api_error_code(&api(status, "429")),
                "4xx",
                "{status}"
            );
        }
        for status in [500, 502, 503, 504] {
            assert_eq!(
                Error::api_error_code(&api(status, "throttled")),
                "5xx",
                "{status}"
            );
        }
        assert_eq!(
            Error::api_error_code(&api(503, "<Code>SlowDown</Code>")),
            "throttle"
        );
        assert_eq!(Error::api_error_code(&api(408, "")), "timeout");
    }

    /// An error that is not an HTTP answer never reads as one: a transport
    /// or checkpoint failure whose text carries a status number is still a
    /// network failure, and a framework page overflow keeps its own code.
    #[test]
    fn test_classify_non_http_errors_never_read_a_status_off_the_text() {
        assert_eq!(
            Error::api_error_code(&Error::Transport("broker said 429".into())),
            "network"
        );
        assert_eq!(
            Error::api_error_code(&Error::Cursor("status: 503 writing".into())),
            "network"
        );
        assert_eq!(
            Error::api_error_code(&Error::Backpressured("kafka timed out".into())),
            "timeout"
        );
        assert_eq!(
            Error::api_error_code(&Error::Framework(dfe_fetcher_core::Error::Source(
                "AWS SlowDown: reduce request rate".into()
            ))),
            "network"
        );
        assert_eq!(
            Error::api_error_code(&Error::Framework(dfe_fetcher_core::Error::OversizePage {
                max: 1,
            })),
            "oversize_page"
        );
    }

    /// A unit that yields one row, then a unit that counts when it is asked
    /// for more.
    struct OneRowThenMore {
        units: Vec<UnitSpec>,
        asked_again: Arc<AtomicU64>,
    }

    impl RowSource for OneRowThenMore {
        fn name(&self) -> &'static str {
            "held"
        }
        fn maturity(&self) -> SourceMaturity {
            SourceMaturity::Alpha
        }
        fn units(&self) -> &[UnitSpec] {
            &self.units
        }
        fn rows<'a>(&'a self, tick: TickCtx<'a>) -> RowStream<'a> {
            if &*tick.unit.name == "first" {
                let row = dfe_fetcher_core::Row {
                    payload: bytes::Bytes::from_static(b"{}"),
                    mark: None,
                };
                return futures::stream::iter([Ok(row)]).boxed();
            }
            futures::stream::once(async {
                self.asked_again.fetch_add(1, Ordering::SeqCst);
            })
            .filter_map(|()| async { None })
            .boxed()
        }
        fn probe(&self) -> BoxFuture<'_, dfe_fetcher_core::Result<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// A unit whose fetch lasts until the test lets it go.
    struct Gated {
        units: Vec<UnitSpec>,
        started: Arc<AtomicU64>,
        gate: Arc<tokio::sync::Semaphore>,
    }

    impl RowSource for Gated {
        fn name(&self) -> &'static str {
            "gated"
        }
        fn maturity(&self) -> SourceMaturity {
            SourceMaturity::Alpha
        }
        fn units(&self) -> &[UnitSpec] {
            &self.units
        }
        fn rows<'a>(&'a self, _tick: TickCtx<'a>) -> RowStream<'a> {
            futures::stream::once(async {
                self.started.fetch_add(1, Ordering::SeqCst);
                self.gate.acquire().await.unwrap().forget();
            })
            .filter_map(|()| async { None })
            .boxed()
        }
        fn probe(&self) -> BoxFuture<'_, dfe_fetcher_core::Result<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// A tick whose output holds its batch gives its concurrency permit to the
    /// next source, and takes one back before it asks its provider for more.
    #[tokio::test(start_paused = true)]
    async fn a_held_flush_gives_its_permit_up_until_it_fetches_again() {
        use crate::output::OutputManager;
        use scalo::transport::{
            MemoryConfig, MemoryTransport, SendResult, TransportReceiver, TransportSender,
        };

        let recorder = Recorder::new();
        let _recording = recorder.install();
        let active = || recorder.gauges(&[("dfe_fetcher_active_fetches", &[])]);
        let mut cfg = test_config_no_jitter();
        cfg.scheduler.default_interval_secs = 3600;
        let shared = SharedConfig::new(cfg);
        let metrics = Arc::new(Metrics::new());
        let full = Arc::new(
            MemoryTransport::new(&MemoryConfig {
                buffer_size: 1,
                ..MemoryConfig::default()
            })
            .expect("memory transport"),
        );
        let filled = full.send("filler", bytes::Bytes::from_static(b"{}")).await;
        assert!(matches!(filled, SendResult::Ok), "{filled:?}");
        let state = Arc::new(PipelineState::for_tests(
            shared.clone(),
            Arc::clone(&metrics),
            Some(OutputManager::memory(Arc::clone(&full))),
        ));
        let asked_again = Arc::new(AtomicU64::new(0));
        let held = Arc::new(Driver::new(DriverParts {
            shape: Box::new(OneRowThenMore {
                units: vec![
                    UnitSpec::new("first", UnitShape::Incremental, "t"),
                    UnitSpec::new("second", UnitShape::Incremental, "t"),
                ],
                asked_again: Arc::clone(&asked_again),
            }),
            connection_id: "held".into(),
            instance_id: "inst".into(),
            shared_config: shared.clone(),
            emitter: Emitter::new(Arc::clone(&state), Arc::clone(&metrics), 4),
            pressure: None,
            memory_guard: Arc::clone(state.memory_guard()),
            checkpoints: None,
            metrics: Arc::clone(&metrics),
            shutdown: CancellationToken::new(),
        }));
        let started = Arc::new(AtomicU64::new(0));
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let other = driver_over(
            &shared,
            &metrics,
            "gated",
            Box::new(Gated {
                units: vec![UnitSpec::new("unit", UnitShape::Incremental, "t")],
                started: Arc::clone(&started),
                gate: Arc::clone(&gate),
            }),
        );
        let scheduler = Scheduler::new(
            &SchedulerConfig {
                default_interval_secs: 3600,
                max_concurrent_fetches: 1,
                jitter_percent: 0,
            },
            shared.clone(),
            None,
            "inst".into(),
        );
        let shutdown = CancellationToken::new();
        let ready: ReadyFn = Arc::new(|| true);
        let spawn = |driver, interval| {
            scheduler.spawn_source_task(
                driver,
                Some(interval),
                Arc::clone(&metrics),
                shutdown.clone(),
                Arc::clone(&ready),
            )
        };

        // A flush is held for one interval at most, so the interval outlasts the check.
        let _held = spawn(held, 120);
        let _other = spawn(other, 121);
        tokio::time::sleep(Duration::from_secs(180)).await;
        assert_eq!(
            started.load(Ordering::SeqCst),
            1,
            "the other source fetches while the first is held"
        );
        assert_eq!(active(), [Some(1.0)], "one of the two holds a permit");

        let mut landed = 0;
        tokio::time::timeout(Duration::from_secs(60), async {
            while landed < 2 {
                landed += full.recv(10).await.expect("recv").records.len();
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the held row lands once the output drains");
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(
            asked_again.load(Ordering::SeqCst),
            0,
            "no more is asked of the provider while the permit is taken"
        );

        gate.add_permits(1);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(asked_again.load(Ordering::SeqCst), 1);
        assert_eq!(active(), [Some(0.0)], "both ticks are over");
        shutdown.cancel();
    }
}

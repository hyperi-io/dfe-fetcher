// Project:   dfe-fetcher
// File:      crates/fetcher/src/scheduler/positions.rs
// Purpose:   Where each unit of a source has read to, and the window it is asked for next
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A position for each windowed unit of one source.
//!
//! A unit moves only when its own window was read and acknowledged, so one the
//! provider keeps refusing holds nothing but itself.

use std::collections::BTreeMap;

use chrono::{DateTime, Duration, Utc};
use dfe_fetcher_core::{FetchWindow, RETENTION_MARGIN};

use crate::cursor::CursorValue;

/// Where each unit has read to, by unit name.
pub(super) type Positions = BTreeMap<String, DateTime<Utc>>;

/// What bounds every window of a tick.
#[derive(Debug, Clone, Copy)]
pub(super) struct Bounds {
    pub(super) now: DateTime<Utc>,
    /// The widest window one tick fetches.
    pub(super) max_span: Duration,
    /// How far behind `now` the provider publishes.
    pub(super) delay: std::time::Duration,
}

/// One unit's window for one tick.
#[derive(Debug, Clone)]
pub(super) struct UnitWindow {
    /// Where the unit had read to.
    pub(super) position: DateTime<Utc>,
    /// What the unit is asked for. It starts after `position` when the provider
    /// no longer serves records from there.
    pub(super) window: FetchWindow,
}

impl UnitWindow {
    /// How much of the unit's backlog the provider no longer serves.
    pub(super) fn expired(&self) -> Duration {
        self.window.start - self.position
    }
}

impl Bounds {
    /// The window of `unit`, resuming from `cursor`. With no cursor it is the
    /// lookback. `retention` is how far back the provider still serves the unit,
    /// when it documents a limit: a position inside it is asked for as it is, and
    /// one past it moves up to [`RETENTION_MARGIN`] inside. `failed` is the unit's
    /// window on the last tick when it failed: the retry is no wider, and with no
    /// cursor it starts where that one did.
    pub(super) fn plan(
        &self,
        cursor: Option<&CursorValue>,
        unit: &str,
        retention: Option<std::time::Duration>,
        failed: Option<&UnitWindow>,
    ) -> UnitWindow {
        let position = match (cursor, failed) {
            (Some(cursor), _) => position(cursor, unit),
            (None, Some(failed)) => failed.position,
            (None, None) => before(self.now, self.max_span),
        };
        let span = failed.map_or(self.max_span, |f| {
            (f.window.end - f.window.start).min(self.max_span)
        });
        let served = retention
            .and_then(|r| Duration::from_std(r).ok())
            .and_then(|r| self.now.checked_sub_signed(r));
        let start = match served {
            Some(oldest) if position < oldest => {
                oldest + Duration::from_std(RETENTION_MARGIN).unwrap_or_else(|_| Duration::zero())
            }
            _ => position,
        };
        UnitWindow {
            position,
            window: settled(&window_from(start, span, self.now), self.now, self.delay),
        }
    }
}

impl UnitWindow {
    /// The same window, reaching back over at least `lookback` before `now`.
    pub(super) fn reaching_back(mut self, lookback: Duration, now: DateTime<Utc>) -> Self {
        self.window.start = self.window.start.min(before(now, lookback));
        self
    }
}

/// `span` before `at`, or the earliest time there is.
fn before(at: DateTime<Utc>, span: Duration) -> DateTime<Utc> {
    at.checked_sub_signed(span)
        .unwrap_or(DateTime::<Utc>::MIN_UTC)
}

/// Where `unit` has read to. A unit the cursor does not name is at its oldest
/// position, `last_fetch_end`.
fn position(cursor: &CursorValue, unit: &str) -> DateTime<Utc> {
    cursor
        .units
        .get(unit)
        .copied()
        .unwrap_or(cursor.last_fetch_end)
}

/// The oldest position among `units`, the ones the source has now.
pub(super) fn oldest<'a>(
    cursor: &CursorValue,
    units: impl IntoIterator<Item = &'a str>,
) -> DateTime<Utc> {
    units
        .into_iter()
        .map(|unit| position(cursor, unit))
        .min()
        .unwrap_or(cursor.last_fetch_end)
}

/// `positions` as a cursor stores them: the oldest, and the units past it.
pub(super) fn split(mut positions: Positions) -> Option<(DateTime<Utc>, Positions)> {
    let oldest = positions.values().min().copied()?;
    positions.retain(|_, at| *at > oldest);
    Some((oldest, positions))
}

/// The window from `start` at most `span` wide and ending no later than `now`.
///
/// The one-second floor stops a degenerate span pinning the window at its
/// start for good. A start ahead of the clock -- a clock step, a cursor file
/// copied from another host -- gives an empty window, not an inverted one.
fn window_from(start: DateTime<Utc>, span: Duration, now: DateTime<Utc>) -> FetchWindow {
    let end = start
        .checked_add_signed(span.max(Duration::seconds(1)))
        .unwrap_or(DateTime::<Utc>::MAX_UTC)
        .min(now)
        .max(start);
    FetchWindow { start, end }
}

/// `window` ending no later than `now - delay`, the newest moment the
/// provider has published everything up to. Empty rather than inverted when
/// it starts after that moment.
fn settled(window: &FetchWindow, now: DateTime<Utc>, delay: std::time::Duration) -> FetchWindow {
    let end = Duration::from_std(delay)
        .map_or(window.start, |delay| window.end.min(before(now, delay)))
        .max(window.start);
    FetchWindow {
        start: window.start,
        end,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::{Arc, Mutex};
    use std::time::Duration as StdDuration;

    use dfe_fetcher_core::{RowSource, RowStream, SourceMaturity, TickCtx, UnitShape, UnitSpec};
    use futures::StreamExt;
    use futures::future::BoxFuture;
    use scalo::transport::{MemoryConfig, MemoryTransport};
    use tokio_util::sync::CancellationToken;

    use super::super::tests::{seed_cursor, settle, test_config_no_jitter};
    use super::super::{DRIVER_STOP_TIMEOUT, Scheduler};
    use super::*;
    use crate::config::{SchedulerConfig, SharedConfig};
    use crate::cursor::CursorStore;
    use crate::cursor::file::FileCursorStore;
    use crate::driver::{Driver, DriverParts};
    use crate::emit::Emitter;
    use crate::metrics::Metrics;
    use crate::metrics::recorded::Recorder;
    use crate::output::OutputManager;
    use crate::pipeline::PipelineState;

    const AGE: &str = "dfe_fetcher_cursor_age_seconds";
    const EXPIRED: &str = "dfe_fetcher_window_expired_seconds";

    /// The windows each unit was asked for, in order.
    type Asked = Arc<Mutex<Vec<(Arc<str>, FetchWindow)>>>;

    /// A provider that refuses some units and answers the others.
    struct Provider {
        units: Vec<UnitSpec>,
        refused: Arc<Mutex<BTreeSet<&'static str>>>,
        asked: Asked,
        /// Whether an answer holds a row.
        rows: bool,
        retention: Option<StdDuration>,
        /// How long the provider takes to answer, in real time.
        takes: StdDuration,
        /// The units that answer with their current state, whatever the window.
        windowless: &'static [&'static str],
        /// The oldest record an answer leaves for a later one.
        held: Option<DateTime<Utc>>,
    }

    impl RowSource for Provider {
        fn name(&self) -> &'static str {
            "provider"
        }
        fn maturity(&self) -> SourceMaturity {
            SourceMaturity::Alpha
        }
        fn units(&self) -> &[UnitSpec] {
            &self.units
        }
        fn reads_window(&self, unit: &UnitSpec) -> bool {
            !self.windowless.contains(&&*unit.name)
        }
        fn held_from(&self, _unit: &UnitSpec) -> Option<DateTime<Utc>> {
            self.held
        }
        fn window_retention(&self, _unit: &UnitSpec) -> Option<StdDuration> {
            self.retention
        }
        fn rows<'a>(&'a self, tick: TickCtx<'a>) -> RowStream<'a> {
            let window = tick.window.expect("every unit is windowed").clone();
            std::thread::sleep(self.takes);
            let unit = &tick.unit.name;
            self.asked.lock().unwrap().push((Arc::clone(unit), window));
            let answer = if self.refused.lock().unwrap().contains(&**unit) {
                Some(Err(dfe_fetcher_core::Error::Source("refused".into())))
            } else {
                self.rows
                    .then(|| Ok(dfe_fetcher_core::Row::new(&b"{}"[..])))
            };
            futures::stream::iter(answer).boxed()
        }
        fn probe(&self) -> BoxFuture<'_, dfe_fetcher_core::Result<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// An output that takes one row and is full from then on.
    fn one_row_output() -> Arc<MemoryTransport> {
        let config = MemoryConfig {
            buffer_size: 1,
            ..MemoryConfig::default()
        };
        Arc::new(MemoryTransport::new(&config).unwrap())
    }

    /// One connection's cursor store and provider, across restarts.
    struct Source {
        store: Arc<FileCursorStore>,
        refused: Arc<Mutex<BTreeSet<&'static str>>>,
        asked: Asked,
        output: Option<Arc<MemoryTransport>>,
        retention: Option<StdDuration>,
        takes: StdDuration,
        windowless: &'static [&'static str],
        held: Option<DateTime<Utc>>,
        _dir: tempfile::TempDir,
    }

    impl Source {
        /// A source with every unit's position at `last_end`.
        async fn at(last_end: DateTime<Utc>) -> Self {
            let source = Self::new();
            seed_cursor(&source.store, "test.provider", last_end).await;
            source
        }

        /// A source that has never run.
        fn new() -> Self {
            let dir = tempfile::TempDir::new().unwrap();
            let store = Arc::new(FileCursorStore::new(dir.path().to_str().unwrap()));
            Self {
                store,
                refused: Arc::default(),
                asked: Arc::default(),
                output: None,
                retention: None,
                takes: StdDuration::ZERO,
                windowless: &[],
                held: None,
                _dir: dir,
            }
        }

        fn refuse(&self, units: &[&'static str]) {
            *self.refused.lock().unwrap() = units.iter().copied().collect();
        }

        /// Start a process with `units` configured, tick it `ticks` times over
        /// one-hour windows, and stop it.
        async fn run(&self, units: &[&str], ticks: usize) {
            let mut config = test_config_no_jitter();
            config.scheduler = SchedulerConfig {
                default_interval_secs: 1,
                max_concurrent_fetches: 1,
                jitter_percent: 0,
            };
            config.cursor.default_window_hours = 1;
            let shared = SharedConfig::new(config.clone());
            let metrics = Arc::new(Metrics::new());
            let state = Arc::new(PipelineState::for_tests(
                shared.clone(),
                Arc::clone(&metrics),
                self.output.clone().map(OutputManager::memory),
            ));
            let shutdown = CancellationToken::new();
            let driver = Arc::new(Driver::new(DriverParts {
                shape: Box::new(Provider {
                    units: units
                        .iter()
                        .map(|unit| UnitSpec::new(unit, UnitShape::Incremental, "t"))
                        .collect(),
                    refused: Arc::clone(&self.refused),
                    asked: Arc::clone(&self.asked),
                    rows: self.output.is_some(),
                    retention: self.retention,
                    takes: self.takes,
                    windowless: self.windowless,
                    held: self.held,
                }),
                connection_id: "provider".into(),
                instance_id: "test".into(),
                shared_config: shared.clone(),
                emitter: Emitter::new(Arc::clone(&state), Arc::clone(&metrics), 4),
                pressure: None,
                memory_guard: Arc::clone(state.memory_guard()),
                checkpoints: None,
                metrics: Arc::clone(&metrics),
                shutdown: shutdown.clone(),
            }));
            let cursors = Arc::clone(&self.store) as Arc<dyn CursorStore>;
            let scheduler = Scheduler::new(&config.scheduler, shared, Some(cursors), "test".into());
            let task = scheduler.spawn_source_task(
                driver,
                Some(1),
                metrics,
                shutdown.clone(),
                Arc::new(|| true),
            );
            settle(&self.store).await;
            for _ in 0..ticks {
                tokio::time::advance(StdDuration::from_secs(1)).await;
                settle(&self.store).await;
            }
            // A reload cancels the source's token alone.
            shutdown.cancel();
            let stopped = tokio::time::timeout(DRIVER_STOP_TIMEOUT, task).await;
            state.shutdown().cancel();
            stopped.expect("stopped in time").expect("source task");
        }

        /// The windows `unit` was asked for so far, as hours past `from`.
        fn asked(&self, unit: &str, from: DateTime<Utc>) -> Vec<(i64, i64)> {
            let hours = |at: DateTime<Utc>| (at - from).num_minutes().div_euclid(60);
            let asked = self.asked.lock().unwrap();
            asked
                .iter()
                .filter(|(asked, _)| &**asked == unit)
                .map(|(_, w)| (hours(w.start), hours(w.end)))
                .collect()
        }

        /// The stored cursor, as hours past `from`.
        async fn stored(&self, from: DateTime<Utc>) -> (i64, Vec<(String, i64)>) {
            let hours = |at: DateTime<Utc>| (at - from).num_minutes().div_euclid(60);
            let stored = self.store.get("test.provider").await.unwrap().unwrap();
            let units = stored.units.into_iter();
            (
                hours(stored.last_fetch_end),
                units.map(|(unit, at)| (unit, hours(at))).collect(),
            )
        }
    }

    /// A refused unit stays where it had read to while the other moves, across
    /// a restart, and reads on from there once it is allowed.
    #[tokio::test(start_paused = true)]
    async fn a_restart_moves_no_unit_and_a_refused_one_resumes_where_it_was() {
        let from = Utc::now() - Duration::hours(10);
        let source = Source::at(from).await;

        source.refuse(&["b"]);
        source.run(&["a", "b"], 3).await;
        assert_eq!(source.stored(from).await, (0, vec![("a".into(), 3)]));

        source.refuse(&[]);
        source.run(&["a", "b"], 2).await;
        assert_eq!(source.stored(from).await, (2, vec![("a".into(), 5)]));
        assert_eq!(
            source.asked("a", from),
            [(0, 1), (1, 2), (2, 3), (3, 4), (4, 5)]
        );
        assert_eq!(
            source.asked("b", from),
            [(0, 1), (0, 1), (0, 1), (0, 1), (1, 2)]
        );
    }

    /// A new source keeps the start of its first window until each unit has
    /// read from it, whether that tick failed or was stopped half way.
    #[tokio::test(start_paused = true)]
    async fn a_restart_keeps_the_first_start_of_a_unit_that_has_not_read() {
        let starts = |source: &Source, unit: &str| {
            let asked = source.asked.lock().unwrap();
            asked
                .iter()
                .filter(|(asked, _)| &**asked == unit)
                .map(|(_, window)| window.start)
                .collect::<Vec<_>>()
        };
        for stopped in [false, true] {
            let mut source = Source::new();
            if stopped {
                source.output = Some(one_row_output());
            } else {
                source.refuse(&["a", "b"]);
            }
            source.run(&["a", "b"], 1).await;
            let first = starts(&source, "b");

            source.output = None;
            source.refuse(&[]);
            source.run(&["a", "b"], 1).await;
            let after = starts(&source, "b");
            assert_eq!(after.len(), 2, "stopped: {stopped}");
            assert_eq!(after[1], first[0], "stopped: {stopped}");
        }
    }

    /// A unit that leaves the source leaves its cursor, so neither the stored
    /// position nor the age metric waits for it.
    #[tokio::test(start_paused = true)]
    async fn a_removed_unit_no_longer_holds_the_cursor_or_its_age() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let from = Utc::now() - Duration::hours(10);
        let source = Source::at(from).await;
        let age_hours = || {
            let gauge = recorder.gauges(&[(AGE, &[("source", "provider")])])[0];
            (gauge.expect("age recorded") / 3600.0).round()
        };

        source.refuse(&["gone"]);
        source.run(&["a", "gone"], 3).await;
        assert_eq!(source.stored(from).await, (0, vec![("a".into(), 3)]));
        assert!((age_hours() - 10.0).abs() < f64::EPSILON);

        source.run(&["a"], 1).await;
        assert_eq!(source.stored(from).await, (4, vec![]));
        assert!((age_hours() - 7.0).abs() < f64::EPSILON);
    }

    /// A unit that reads no window is current as soon as it succeeds, so it
    /// stops holding the source's oldest position on the tick it recovers.
    #[tokio::test(start_paused = true)]
    async fn a_unit_with_no_window_is_current_once_it_succeeds() {
        let from = Utc::now() - Duration::hours(10);
        let mut source = Source::at(from).await;
        source.windowless = &["state"];
        source.refuse(&["state"]);
        source.run(&["events", "state"], 2).await;
        assert_eq!(source.stored(from).await, (0, vec![("events".into(), 2)]));

        source.refuse(&[]);
        source.run(&["events", "state"], 1).await;
        assert_eq!(source.stored(from).await, (3, vec![("state".into(), 10)]));
    }

    /// A unit that reads no window starts from the window only when it has no
    /// checkpoint, so its window reaches back over the lookback however recent
    /// its position is, and never starts after that position or after a record
    /// the last read left behind. A held unit that reads the window stops its
    /// position there too.
    #[tokio::test(start_paused = true)]
    async fn a_unit_with_no_window_is_always_offered_its_lookback() {
        for (behind, held, windowless, want) in [
            (0, false, true, &[(-1, 0)][..]),
            (10, false, true, &[(0, 1)]),
            (10, true, true, &[(0, 1), (0, 1)]),
            (10, true, false, &[(0, 1), (0, 1)]),
        ] {
            let from = Utc::now() - Duration::hours(behind);
            let mut source = Source::at(from).await;
            source.windowless = if windowless { &["state"] } else { &[] };
            source.held = held.then_some(from);
            source.run(&["state"], want.len()).await;
            let asked = source.asked("state", from);
            assert_eq!(
                asked, want,
                "{behind} hours behind, held: {held}, windowless: {windowless}"
            );
        }
    }

    /// A unit added to a source starts at its oldest position, whether or not
    /// another unit is behind, and moves nothing else.
    #[tokio::test(start_paused = true)]
    async fn an_added_unit_starts_at_the_oldest_position() {
        for (refused, start) in [(&["b"][..], 0), (&[][..], 2)] {
            let from = Utc::now() - Duration::hours(10);
            let source = Source::at(from).await;
            source.refuse(refused);
            source.run(&["a", "b"], 2).await;

            source.run(&["a", "b", "added"], 1).await;
            assert_eq!(source.asked("added", from), [(start, start + 1)]);
            assert_eq!(source.asked("a", from), [(0, 1), (1, 2), (2, 3)]);
        }
    }

    /// A stop after a unit's row was fetched and before the output took it
    /// leaves that unit where it was, and keeps the unit whose row landed.
    #[tokio::test(start_paused = true)]
    async fn a_stop_before_the_acknowledgement_records_no_position_past_it() {
        let from = Utc::now() - Duration::hours(10);
        let mut source = Source::at(from).await;
        source.output = Some(one_row_output());

        source.run(&["landed", "held"], 1).await;
        assert_eq!(source.asked("held", from), [(0, 1)], "its row was fetched");
        assert_eq!(source.stored(from).await, (0, vec![("landed".into(), 1)]));
    }

    /// A unit whose rows no output takes gives its turn up after one interval
    /// and keeps its position. A source's only unit has nothing to give way to,
    /// so it holds its rows and is not asked for them again.
    #[tokio::test(start_paused = true)]
    async fn a_held_unit_gives_the_next_one_its_turn() {
        let from = Utc::now() - Duration::hours(10);
        let mut source = Source::at(from).await;
        source.output = Some(one_row_output());
        source.run(&["landed", "held", "after"], 6).await;
        for (unit, times) in [("held", 2), ("after", 1)] {
            let asked = source.asked(unit, from);
            assert!(asked.len() >= times, "{unit}: {asked:?}");
            assert!(asked.iter().all(|w| *w == (0, 1)), "{unit}: {asked:?}");
        }
        assert_eq!(source.stored(from).await, (0, vec![("landed".into(), 1)]));

        let mut alone = Source::at(from).await;
        alone.output = Some(one_row_output());
        alone.run(&["landed"], 6).await;
        assert_eq!(alone.asked("landed", from), [(0, 1), (1, 2)]);
    }

    /// A unit's limit is read when its turn comes, not when the tick is
    /// planned: the units before it can take hours.
    #[tokio::test(start_paused = true)]
    async fn a_unit_behind_the_retention_is_planned_when_its_turn_comes() {
        let from = Utc::now() - Duration::hours(10);
        let mut source = Source::at(from).await;
        source.retention = Some(StdDuration::from_hours(4));
        source.takes = StdDuration::from_millis(1500);

        source.run(&["a", "b"], 1).await;
        let asked = source.asked.lock().unwrap().clone();
        let [(_, first), (_, second)] = &asked[..2] else {
            panic!("two units asked: {asked:?}");
        };
        assert!(
            second.start - first.start >= Duration::seconds(1),
            "{asked:?}"
        );
    }

    /// The span past the retention is reported once, on the tick the unit is
    /// next read, however many ticks refused it first.
    #[tokio::test(start_paused = true)]
    async fn a_span_past_the_retention_is_reported_once() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let warnings = crate::logged::Events::at(tracing::Level::WARN, "dfe_fetcher::driver");
        let _guard = tracing::subscriber::set_default(warnings.clone());
        let from = Utc::now() - Duration::hours(10);
        let mut source = Source::at(from).await;
        source.retention = Some(StdDuration::from_hours(4));

        source.refuse(&["a"]);
        source.run(&["a"], 3).await;
        assert_eq!(
            recorder.histograms(&[EXPIRED]),
            [false],
            "nothing is skipped while refused"
        );
        let refused = warnings.count();
        assert_eq!(source.stored(from).await, (0, vec![]));

        source.refuse(&[]);
        source.run(&["a"], 3).await;
        assert_eq!(warnings.count() - refused, 1);
        assert!(warnings.last().contains("skipped_secs="));
        assert_eq!(recorder.histograms(&[EXPIRED]), [true]);
        assert_eq!(
            source.asked("a", from)[3..],
            [(6, 7), (7, 8), (8, 9)],
            "read from the oldest record still served"
        );
    }

    fn cursor(last: DateTime<Utc>, units: &[(&str, DateTime<Utc>)]) -> CursorValue {
        CursorValue {
            cursor_key: "k".into(),
            last_fetch_end: last,
            last_fetch_records: 0,
            updated_at: last,
            api_cursor: None,
            units: units
                .iter()
                .map(|(unit, at)| ((*unit).to_owned(), *at))
                .collect(),
            version: 1,
        }
    }

    /// Only the units past the oldest one are named, so a source whose units
    /// move together, or that has one unit, stores no per-unit positions.
    #[test]
    fn a_cursor_names_only_the_units_past_the_oldest() {
        let now = Utc::now();
        let old = now - Duration::hours(3);
        let at = |unit: &str, at| (unit.to_owned(), at);
        for (positions, want) in [
            (vec![], None),
            (vec![at("a", now)], Some((now, vec![]))),
            (vec![at("a", now), at("b", now)], Some((now, vec![]))),
            (
                vec![at("a", now), at("b", old)],
                Some((old, vec![at("a", now)])),
            ),
        ] {
            let got = split(positions.into_iter().collect());
            assert_eq!(got, want.map(|(o, u)| (o, u.into_iter().collect())));
        }
    }

    /// A unit the source no longer has counts for nothing, and one it has gained
    /// starts at the oldest position.
    #[test]
    fn the_oldest_position_is_among_the_units_the_source_has() {
        let now = Utc::now();
        let old = now - Duration::hours(3);
        let cursor = cursor(old, &[("a", now)]);
        for (units, want) in [
            (vec!["a"], now),
            (vec!["a", "refused"], old),
            (vec!["a", "added"], old),
            (vec![], old),
        ] {
            assert_eq!(oldest(&cursor, units.iter().copied()), want, "{units:?}");
        }
    }

    /// An `interval_secs` has no upper limit, so the span it gives a tick can
    /// reach back past the earliest time.
    #[test]
    fn a_span_past_the_earliest_time_starts_there() {
        let now = Utc::now();
        let bounds = Bounds {
            now,
            max_span: Duration::MAX,
            delay: StdDuration::ZERO,
        };
        let planned = bounds.plan(None, "unit", None, None);
        assert_eq!(planned.window.start, DateTime::<Utc>::MIN_UTC);
        assert_eq!(
            planned.reaching_back(Duration::MAX, now).window.start,
            DateTime::<Utc>::MIN_UTC
        );
    }

    /// A start the provider no longer serves moves up to a minute inside its
    /// limit and the position says how much is gone. One inside the limit is
    /// untouched, however close: the provider still serves it.
    #[test]
    fn a_start_past_the_retention_moves_up_to_it() {
        let now = Utc::now();
        let bounds = Bounds {
            now,
            max_span: Duration::hours(1),
            delay: std::time::Duration::ZERO,
        };
        let retention = Some(std::time::Duration::from_hours(168));
        let limit = Duration::days(7);
        for (age, expired) in [
            (Duration::days(10), Duration::days(3) + Duration::minutes(1)),
            (limit + Duration::seconds(1), Duration::seconds(61)),
            (limit, Duration::zero()),
            (limit - Duration::seconds(30), Duration::zero()),
            (Duration::days(1), Duration::zero()),
        ] {
            let position = now - age;
            let planned = bounds.plan(Some(&cursor(position, &[])), "u", retention, None);
            assert_eq!(planned.position, position);
            assert_eq!(planned.expired(), expired);
            assert_eq!(
                planned.window.end - planned.window.start,
                Duration::hours(1)
            );
        }
    }
}

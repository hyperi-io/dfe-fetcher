// Project:   dfe-fetcher
// File:      crates/fetcher/src/emit.rs
// Purpose:   One flush to the transport: concurrent sends, per-record dead-lettering, held retry
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The emitter.
//!
//! One call per batch flush. Where every default output takes a block in one
//! go, a flush's unrouted rows go as blocks of `in_flight` rows, so librdkafka
//! has a whole block queued before the first delivery report is awaited. Other
//! rows are sent one at a time, `in_flight` of them concurrently. Either way
//! every record gets a terminal outcome: sent,
//! dead-lettered whole (the transport refused THAT record and would again, and
//! the DLQ confirmed it holds the record -- a refused or unconfirmed dead-letter
//! write aborts the tick like a transport failure), dropped (refused the same
//! way with no DLQ configured, counted in
//! `pipeline_dead_letters_dropped_total{reason="transport_refused"}`, so a
//! record the transport always refuses cannot hold its source back for good),
//! or backpressured -- the backpressured subset is held and re-sent to the
//! outputs that have not taken it, the wait doubling up to a few seconds,
//! until they take it, so a slow output never makes the tick fetch its window
//! again. A timed-out delivery, a lost broker or a missing topic is
//! backpressure too. Once shutdown is signalled, or the batch's source is
//! stopped, it is re-sent for 6 s more, since an intake record has no upstream
//! copy, and then given up. A source of several units gives it up after one
//! interval in which no output took a record. The batch
//! keeps its memory lease while held, so the memory brake stops new fetches,
//! and each pass that leaves records held counts one in
//! `transport_backpressured_total{transport="output"}`. A batch still held
//! after a few seconds gives up its tick's place under
//! `scheduler.max_concurrent_fetches`. An intake that answers a waiting client
//! sends once instead ([`Emitter::emit_once`]). A row enrichment refused, for
//! the reason its [`Refusal`](dfe_fetcher_core::batch::Refusal) gives, is
//! never sent: it is dead-lettered the same way, or dropped and counted under
//! `{reason="unstampable"}`. A failure the transport reports for every record
//! alike and that waiting does not clear (closed, authorisation refused) is
//! not a dead-letter case: the tick aborts with no checkpoint and the rows
//! are re-fetched, which is the at-least-once side of the contract. The
//! batch's memory lease is released when the batch drops, after every
//! outcome is known.
//!
//! A flush that settles adds the fetched bytes of the records it sent to
//! `usage_ingested_bytes_total{org_id}`: each record's length before the
//! fetcher framed or stamped it, the measure the receiver counts too. A
//! record counts under the org it was stamped with, and one that carries no
//! `_org_id` under `default_org_id`: usage measures ingest into the platform,
//! so it counts such a record though the loader refuses it. A dead-lettered
//! or dropped record is not counted, and nor is any record of a flush that
//! aborts, because the re-fetch sends it again.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use scalo::backoff::Backoff;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

use dfe_fetcher_core::batch::{Batch, Outbound, Tenancy};

use crate::error::{Error, Result};
use crate::metrics::{DroppedDeadLetter, Metrics};
use crate::output::Taken;
use crate::permit;
use crate::pipeline::{DeadLetter, DeadLettered, PipelineState};

/// The wait before a held subset is re-sent: 200 ms doubling to 5 s, spread by scalo's jitter.
pub(crate) const BACKPRESSURE_BACKOFF: Backoff =
    Backoff::new(Duration::from_millis(200), Duration::from_secs(5));
/// How long a batch is held before its tick gives up its concurrency permit.
const PERMIT_KEPT_FOR: Duration = Duration::from_secs(5);
/// How long a held subset is still re-sent once shutdown is signalled or its source stopped.
pub(crate) const SHUTDOWN_RESEND_FOR: Duration = Duration::from_secs(6);
/// How long a batch is held before it is warned of, and the least time between two such warnings.
const HELD_WARN_EVERY_MS: u64 = 30_000;
/// Least time between two errors logged for refused records dropped.
const DROPPED_LOG_EVERY_MS: u64 = 10_000;
/// When refused records dropped were last logged.
static DROPPED_LOGGED_AT: AtomicU64 = AtomicU64::new(0);
/// When a held batch was last warned of.
static HELD_WARNED_AT: AtomicU64 = AtomicU64::new(0);

/// What a flush does with records the output pushes back on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Hold {
    /// Refuse them after one pass, for an intake that answers a waiting client.
    Once,
    /// Re-send them until the output takes them, a stop ends the hold or the emitter's limit passes.
    UntilTaken,
}

/// Fetched bytes of the records the outputs accepted, before the fetcher
/// stamped them, by the org each record was stamped with, or `default_org_id`
/// for a record that carries none.
pub const USAGE_INGESTED_BYTES_TOTAL: &str = "usage_ingested_bytes_total";

/// What one pass leaves to do: the rows to re-send and the rows to dead-letter.
#[derive(Default)]
struct Round {
    held: Vec<(Outbound, Taken)>,
    refused: Vec<DeadLetter>,
}

/// The ingested bytes a flush sent, by the org each row counts under.
#[derive(Debug, Default)]
struct Usage {
    /// Rows that carry the org they were stamped with.
    stamped: u64,
    /// Rows that carry no `_org_id`, which count under `default_org_id`.
    unstamped: u64,
}

impl Usage {
    /// Count one row the outputs accepted.
    fn add(&mut self, row: &Outbound) {
        match row.tenancy {
            Tenancy::Stamped => self.stamped += row.ingested_bytes,
            Tenancy::Unstamped => self.unstamped += row.ingested_bytes,
            // Never sent, so it has no usage.
            Tenancy::Refused(_) => {}
        }
    }
}

/// What one flush did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EmitReport {
    /// Records the transport accepted.
    pub sent: u64,
    /// Records that went to the dead-letter queue instead.
    pub dead_lettered: u64,
    /// Records the transport refused that no dead-letter queue could take.
    pub dropped: u64,
}

impl std::ops::AddAssign for EmitReport {
    fn add_assign(&mut self, other: Self) {
        self.sent += other.sent;
        self.dead_lettered += other.dead_lettered;
        self.dropped += other.dropped;
    }
}

/// Sends batches through the pipeline's output.
#[derive(Clone)]
pub struct Emitter {
    state: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    in_flight: usize,
    /// Ends a hold as the process's shutdown does.
    stop: CancellationToken,
    /// The longest a batch is held with no record of it taken, `None` for no limit.
    hold_for: Option<Duration>,
}

impl Emitter {
    /// An emitter over the pipeline's output transports.
    #[must_use]
    pub fn new(state: Arc<PipelineState>, metrics: Arc<Metrics>, in_flight: usize) -> Self {
        Self {
            stop: state.shutdown().clone(),
            state,
            metrics,
            in_flight: in_flight.max(1),
            hold_for: None,
        }
    }

    /// The same emitter for one source: `in_flight` concurrent sends per flush,
    /// and a hold that ends 6 s after `stop` or once `hold_for` passes with no
    /// record taken.
    #[must_use]
    pub fn for_source(
        &self,
        in_flight: usize,
        stop: CancellationToken,
        hold_for: Option<Duration>,
    ) -> Self {
        Self {
            in_flight: in_flight.max(1),
            stop,
            hold_for,
            ..self.clone()
        }
    }

    /// The pipeline state the emitter sends through.
    #[must_use]
    pub fn state(&self) -> &Arc<PipelineState> {
        &self.state
    }

    /// Send every row of `batch`, returning once each has a terminal outcome;
    /// a backpressured subset is held and re-sent until the output takes it.
    /// What it sends is counted under the pipeline's org, read now, and a row
    /// that carries no `_org_id` under `default_org_id`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Shutdown`] when a held subset is still refused
    /// 6 s after shutdown is signalled or the source is stopped,
    /// [`Error::Backpressured`] when a source's limit on a hold passes,
    /// [`Error::Config`] when no output is configured, and
    /// [`Error::Transport`] when the transport fails for every record or a
    /// refused record cannot be dead-lettered.
    pub async fn emit(&self, batch: Batch) -> Result<EmitReport> {
        let org = self.state.org_id();
        self.run(batch, Hold::UntilTaken, &org).await
    }

    /// [`Emitter::emit`] for a batch whose records were stamped with `org`,
    /// so the usage count names the org the records carry.
    ///
    /// # Errors
    ///
    /// As [`Emitter::emit`].
    pub async fn emit_for_org(&self, batch: Batch, org: &str) -> Result<EmitReport> {
        self.run(batch, Hold::UntilTaken, org).await
    }

    /// Send every row of `batch` once: a backpressured subset is refused at
    /// once, for an intake that answers a waiting client rather than holding
    /// its request.
    ///
    /// # Errors
    ///
    /// As [`Emitter::emit`], with [`Error::Backpressured`] after the one pass.
    pub async fn emit_once(&self, batch: Batch) -> Result<EmitReport> {
        let org = self.state.org_id();
        self.run(batch, Hold::Once, &org).await
    }

    async fn run(&self, mut batch: Batch, hold: Hold, org: &str) -> Result<EmitReport> {
        let mut report = EmitReport::default();
        let mut usage = Usage::default();
        // The rows move out; the batch stays alive to the end so its memory
        // lease is released only once every outcome is known.
        let mut pending: Vec<(Outbound, Taken)> = std::mem::take(&mut batch.rows)
            .into_iter()
            .map(|row| (row, Taken::default()))
            .collect();
        let total = pending.len();
        // A refused row failed enrichment, so only the rest were processed.
        let processed = pending
            .iter()
            .filter(|(row, _)| !matches!(row.tenancy, Tenancy::Refused(_)))
            .count();
        let shutdown = self.state.shutdown();
        let held_since = tokio::time::Instant::now();
        let mut last_taken = held_since;
        let mut failures: u32 = 0;
        let mut attempts: u32 = 0;
        let mut give_up_at: Option<tokio::time::Instant> = None;
        while !pending.is_empty() {
            let before = pending.len();
            pending = self
                .send_round(pending, hold, &mut report, &mut usage)
                .await?;
            attempts += 1;
            if pending.is_empty() {
                break;
            }
            // An output that took part of the subset is draining, so the next pass comes soon.
            if pending.len() < before {
                failures = 0;
                last_taken = tokio::time::Instant::now();
            }
            failures = failures.saturating_add(1);
            let backoff = BACKPRESSURE_BACKOFF.delay(failures);
            self.metrics.inc_transport_backpressured();
            if hold == Hold::Once {
                return Err(Error::Backpressured(format!(
                    "{} of {total} records refused",
                    pending.len(),
                )));
            }
            if held_since.elapsed() >= PERMIT_KEPT_FOR {
                permit::give_up();
            }
            if held_since.elapsed() >= Duration::from_millis(HELD_WARN_EVERY_MS)
                && scalo::logger::log_debounced(&HELD_WARNED_AT, HELD_WARN_EVERY_MS)
            {
                warn!(
                    held = pending.len(),
                    of = total,
                    attempts,
                    held_secs = held_since.elapsed().as_secs(),
                    "The outputs keep refusing a batch: holding it, and its memory, until they take it"
                );
            }
            debug!(
                attempts,
                held = pending.len(),
                retry_in_ms = backoff.as_millis(),
                "re-sending the backpressured subset of a batch"
            );
            if shutdown.is_cancelled() || self.stop.is_cancelled() {
                let now = tokio::time::Instant::now();
                let deadline = *give_up_at.get_or_insert(now + SHUTDOWN_RESEND_FOR);
                if now >= deadline {
                    return Err(Error::Shutdown);
                }
                tokio::time::sleep(backoff.min(deadline - now)).await;
            } else {
                let left = self
                    .hold_for
                    .map(|limit| limit.saturating_sub(last_taken.elapsed()));
                if left.is_some_and(|left| left.is_zero()) {
                    return Err(Error::Backpressured(format!(
                        "{} of {total} records held, and no output took one for {} s",
                        pending.len(),
                        last_taken.elapsed().as_secs(),
                    )));
                }
                let wait = left.map_or(backoff, |left| backoff.min(left));
                tokio::select! {
                    biased;
                    () = shutdown.cancelled() => {}
                    () = self.stop.cancelled() => {}
                    () = tokio::time::sleep(wait) => {}
                }
            }
        }
        drop(batch);
        // Counted only once the batch is through, so an aborted tick counts its rows on the re-fetch alone, as received does
        self.metrics.add_records_processed(processed as u64);
        if usage.stamped > 0 {
            metrics::counter!(USAGE_INGESTED_BYTES_TOTAL, "org_id" => org.to_owned())
                .increment(usage.stamped);
        }
        if usage.unstamped > 0 {
            metrics::counter!(USAGE_INGESTED_BYTES_TOTAL, "org_id" => self.state.default_org_id())
                .increment(usage.unstamped);
        }
        Ok(report)
    }

    /// One concurrent pass over `rows`: returns the backpressured ones, each
    /// with the outputs that took it marked, and adds the ingested bytes of
    /// the rows sent to `usage`. A row enrichment refused is dead-lettered
    /// without being sent.
    async fn send_round(
        &self,
        rows: Vec<(Outbound, Taken)>,
        hold: Hold,
        report: &mut EmitReport,
        usage: &mut Usage,
    ) -> Result<Vec<(Outbound, Taken)>> {
        let mut round = Round::default();
        let mut unstampable = Vec::new();
        let blocks = self.state.sends_blocks();
        // Nearly every row takes one of the two, so that one is sized for them all.
        let (mut block, mut singles) = if blocks {
            (Vec::with_capacity(rows.len()), Vec::new())
        } else {
            (Vec::new(), Vec::with_capacity(rows.len()))
        };
        for (row, taken) in rows {
            match row.tenancy {
                Tenancy::Stamped | Tenancy::Unstamped if blocks && row.route.is_none() => {
                    block.push((row, taken));
                }
                Tenancy::Stamped | Tenancy::Unstamped => singles.push((row, taken)),
                Tenancy::Refused(refusal) => unstampable.push(DeadLetter {
                    topic: row.topic,
                    source: row.source,
                    stamped: false,
                    payload: row.payload,
                    reason: refusal.reason().to_owned(),
                }),
            }
        }

        let mut block = block.into_iter();
        loop {
            let chunk: Vec<(Outbound, Taken)> = block.by_ref().take(self.in_flight).collect();
            if chunk.is_empty() {
                break;
            }
            let records: Vec<_> = chunk
                .iter()
                .map(|(row, _)| (Arc::clone(&row.topic), row.payload.clone()))
                .collect();
            let mut taken: Vec<Taken> = chunk.iter().map(|(_, taken)| *taken).collect();
            let outcomes = self.state.send_block(&records, &mut taken).await;
            for (((row, _), taken), outcome) in chunk.into_iter().zip(taken).zip(outcomes) {
                self.settle(row, taken, outcome, &mut round, report, usage)?;
            }
        }

        let mut in_flight = FuturesUnordered::new();
        let mut singles = singles.into_iter();
        loop {
            while in_flight.len() < self.in_flight
                && let Some((row, taken)) = singles.next()
            {
                in_flight.push(self.send_one(row, taken));
            }
            let Some((row, taken, outcome)) = in_flight.next().await else {
                break;
            };
            self.settle(row, taken, outcome, &mut round, report, usage)?;
        }
        let Round { held, refused } = round;
        self.dead_letter(refused, DroppedDeadLetter::TransportRefused, hold, report)
            .await?;
        self.dead_letter(unstampable, DroppedDeadLetter::Unstampable, hold, report)
            .await?;
        Ok(held)
    }

    /// Act on one row's `outcome`.
    ///
    /// # Errors
    ///
    /// The transport's own failure: no record is dead-lettered for it and the
    /// tick aborts with no checkpoint.
    fn settle(
        &self,
        row: Outbound,
        taken: Taken,
        outcome: Result<()>,
        round: &mut Round,
        report: &mut EmitReport,
        usage: &mut Usage,
    ) -> Result<()> {
        match outcome {
            Ok(()) => {
                report.sent += 1;
                usage.add(&row);
                self.metrics.inc_records_delivered();
            }
            Err(Error::Backpressured(_)) => round.held.push((row, taken)),
            // The record itself is refused: it goes to the DLQ whole and the
            // batch goes on.
            Err(Error::TransportRecord(e)) => round.refused.push(DeadLetter {
                topic: row.topic,
                source: row.source,
                stamped: row.tenancy == Tenancy::Stamped,
                payload: row.payload,
                reason: format!("transport refused the record: {e}"),
            }),
            Err(e) => return Err(e),
        }
        Ok(())
    }

    /// Dead-letter the round's refused records in one confirmed write, so a
    /// record counts as handled only once the DLQ holds it. A refusal is
    /// permanent, so a record with nowhere to go -- no DLQ configured, or one
    /// no DLQ backend can hold -- is dropped and counted under `why` rather
    /// than refetched for ever.
    async fn dead_letter(
        &self,
        refused: Vec<DeadLetter>,
        why: DroppedDeadLetter,
        hold: Hold,
        report: &mut EmitReport,
    ) -> Result<()> {
        if refused.is_empty() {
            return Ok(());
        }
        let count = refused.len() as u64;
        let first = refused[0].clone();
        let written = match hold {
            Hold::Once => self.state.dead_letter_once(refused).await,
            Hold::UntilTaken => self.state.dead_letter(refused).await,
        };
        match written {
            Ok(DeadLettered::Held { dropped }) => {
                report.dead_lettered += count - dropped;
                report.dropped += dropped;
                Ok(())
            }
            Ok(DeadLettered::NoQueue) => {
                report.dropped += count;
                self.metrics.add_dead_letters_dropped(why.as_str(), count);
                if scalo::logger::log_debounced(&DROPPED_LOGGED_AT, DROPPED_LOG_EVERY_MS) {
                    error!(
                        records = count,
                        source = %first.source,
                        topic = %first.topic,
                        fetched_at = first.fetched_at(),
                        bytes = first.payload.len(),
                        reason = %first.reason,
                        "Refused records were dropped, the first of them named here: no \
                         dead-letter queue is configured. \
                         Counted in pipeline_dead_letters_dropped_total"
                    );
                }
                Ok(())
            }
            Err(e) => Err(Error::Transport(format!(
                "{count} record(s) to {} refused and could not be dead-lettered: {e}",
                first.topic
            ))),
        }
    }

    /// Send `row` to the outputs `taken` does not mark, marking each that takes it.
    async fn send_one(&self, row: Outbound, mut taken: Taken) -> (Outbound, Taken, Result<()>) {
        let outcome = match &row.route {
            Some(names) => {
                let names: Vec<&str> = names.iter().map(|n| &**n).collect();
                self.state
                    .send_to(&names, &row.topic, row.payload.clone(), &mut taken)
                    .await
            }
            None => {
                self.state
                    .send_all(&row.topic, row.payload.clone(), &mut taken)
                    .await
            }
        };
        (row, taken, outcome)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use dfe_fetcher_core::batch::{AccumulateConfig, Batcher, NoLease, Refusal};
    use scalo::transport::filter::{FilterAction, FilterRule};
    use scalo::transport::{MemoryConfig, MemoryTransport};

    use crate::config::{Config, SharedConfig};
    use crate::metrics::recorded::{Recorder, observed};
    use crate::output::OutputManager;

    /// An emitter over an in-process transport built from `memory`, with no
    /// DLQ, under the config `yaml`.
    fn emitter_over(yaml: &str, memory: &MemoryConfig) -> Emitter {
        emitter_on(
            yaml,
            Arc::new(MemoryTransport::new(memory).expect("memory transport")),
        )
    }

    /// An emitter over `transport`, with no DLQ, under the config `yaml`.
    fn emitter_on(yaml: &str, transport: Arc<MemoryTransport>) -> Emitter {
        emitter_counting(yaml, transport, Arc::new(Metrics::new()))
    }

    /// [`emitter_on`] reporting through `metrics`.
    fn emitter_counting(
        yaml: &str,
        transport: Arc<MemoryTransport>,
        metrics: Arc<Metrics>,
    ) -> Emitter {
        let (config, _) = Config::parse_yaml(yaml, "fetcher.yaml").expect("config");
        let state = Arc::new(PipelineState::for_tests(
            SharedConfig::new(config),
            Arc::clone(&metrics),
            Some(OutputManager::memory(transport)),
        ));
        Emitter::new(state, metrics, 4)
    }

    fn batch(rows: &[&str]) -> Batch {
        let mut batcher = Batcher::new(AccumulateConfig::default(), Arc::new(NoLease));
        for row in rows {
            batcher.push(Outbound::new("fixture_land", (*row).to_owned()), None);
        }
        batcher.take()
    }

    /// The bytes of every record a settled flush sent count once, under the
    /// org the config binds.
    #[tokio::test]
    async fn a_settled_flush_counts_the_bytes_it_sent_under_the_bound_org() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let emitter = emitter_over("org_id: acme\n", &MemoryConfig::default());

        let report = emitter
            .emit(batch(&[r#"{"a":1}"#, r#"{"bb":22}"#]))
            .await
            .expect("sent");

        assert_eq!(report.sent, 2);
        assert_eq!(
            recorder.counter("usage_ingested_bytes_total", &[("org_id", "acme")]),
            Some(16),
            "7 + 9 payload bytes"
        );
    }

    /// A stamped row counts the bytes it was fetched at, not the bytes it is
    /// sent at.
    #[tokio::test]
    async fn a_stamped_row_counts_its_ingested_bytes_not_its_payload() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let emitter = emitter_over("org_id: acme\n", &MemoryConfig::default());
        let mut batcher = Batcher::new(AccumulateConfig::default(), Arc::new(NoLease));
        batcher.push(
            Outbound::new("fixture_land", r#"{"a":1,"_source":"fixture"}"#).with_ingested_bytes(7),
            None,
        );

        emitter.emit(batcher.take()).await.expect("sent");

        assert_eq!(
            recorder.counter("usage_ingested_bytes_total", &[("org_id", "acme")]),
            Some(7)
        );
    }

    /// The driver names the org it stamped, so the count follows the records
    /// rather than a config read later.
    #[tokio::test]
    async fn emit_for_org_counts_under_the_org_it_is_given() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let emitter = emitter_over("org_id: acme\n", &MemoryConfig::default());

        emitter
            .emit_for_org(batch(&[r#"{"a":1}"#]), "beta")
            .await
            .expect("sent");

        assert_eq!(
            recorder.counter("usage_ingested_bytes_total", &[("org_id", "beta")]),
            Some(7)
        );
        assert_eq!(
            recorder.counter("usage_ingested_bytes_total", &[("org_id", "acme")]),
            None
        );
    }

    /// A record the transport refuses is not ingested, so only the record it
    /// took is counted, under the built-in default org when none is bound.
    #[tokio::test]
    async fn a_refused_record_is_not_counted() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let memory = MemoryConfig {
            filters_out: vec![FilterRule {
                expression: r#"id == "poison""#.into(),
                action: FilterAction::Dlq,
            }],
            ..MemoryConfig::default()
        };
        let emitter = emitter_over("{}\n", &memory);

        let report = emitter
            .emit(batch(&[r#"{"id":"poison"}"#, r#"{"id":"clean"}"#]))
            .await
            .expect("a refusal does not fail the batch");

        assert_eq!((report.sent, report.dropped), (1, 1));
        assert_eq!(
            recorder.counter("usage_ingested_bytes_total", &[("org_id", "default")]),
            Some(14)
        );
    }

    /// A row that carries no `_org_id` counts under the default org, not the
    /// org the pipeline is bound to.
    #[tokio::test]
    async fn an_unstamped_row_counts_under_the_default_org() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let emitter = emitter_over("org_id: acme\n", &MemoryConfig::default());
        let mut batcher = Batcher::new(AccumulateConfig::default(), Arc::new(NoLease));
        batcher.push(
            Outbound::new("fixture_land", "plain text").with_tenancy(Tenancy::Unstamped),
            None,
        );
        batcher.push(Outbound::new("fixture_land", r#"{"a":1}"#), None);

        let report = emitter.emit(batcher.take()).await.expect("sent");

        assert_eq!(report.sent, 2);
        assert_eq!(
            recorder.counters(&[
                ("usage_ingested_bytes_total", &[("org_id", "acme")]),
                ("usage_ingested_bytes_total", &[("org_id", "default")]),
            ]),
            [Some(7), Some(10)]
        );
    }

    /// A row enrichment refused is never sent: with no DLQ it is dropped and
    /// counted under its own reason, and only the row sent counts for usage.
    #[tokio::test]
    async fn a_refused_row_is_dropped_unsent_and_not_counted() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let errors = crate::logged::Events::at(tracing::Level::ERROR, "dfe_fetcher::emit");
        let _guard = tracing::subscriber::set_default(errors.clone());
        let emitter = emitter_over("org_id: acme\n", &MemoryConfig::default());
        let mut batcher = Batcher::new(AccumulateConfig::default(), Arc::new(NoLease));
        batcher.push(
            Outbound::new(
                "fixture_land",
                r#"{"_org_id":"victim","_source_fetcher":"forged"}"#,
            )
            .with_source("conn.unit".into())
            .with_tenancy(Tenancy::Refused(Refusal::Object)),
            None,
        );
        batcher.push(Outbound::new("fixture_land", r#"{"a":1}"#), None);

        let report = emitter
            .emit(batcher.take())
            .await
            .expect("a refusal does not fail the batch");

        assert_eq!((report.sent, report.dropped), (1, 1));
        let logged = errors.last();
        assert!(logged.contains("source=conn.unit"), "{logged}");
        assert!(!logged.contains("forged"), "{logged}");
        assert_eq!(
            recorder.counters(&[
                (
                    "pipeline_dead_letters_dropped_total",
                    &[("reason", "unstampable")]
                ),
                ("usage_ingested_bytes_total", &[("org_id", "acme")]),
            ]),
            [Some(1), Some(7)],
            "dropped under its own reason, and only the row sent counts"
        );
    }

    /// With a DLQ, a refused row is held there with the reason it was refused. A
    /// client that waits hears at once when it can't be.
    #[tokio::test]
    async fn a_refused_row_is_dead_lettered_with_its_reason() {
        let dir = tempfile::tempdir().unwrap();
        let mut dlq_config = Config::default().dlq;
        dlq_config.enabled = true;
        dlq_config.mode = scalo::dlq::DlqMode::FileOnly;
        dlq_config.file.path = dir.path().to_path_buf();
        let dlq = scalo::dlq::Dlq::spawn(
            &dlq_config,
            "dfe-fetcher",
            None,
            tokio_util::sync::CancellationToken::new(),
        )
        .expect("dlq");
        let transport =
            Arc::new(MemoryTransport::new(&MemoryConfig::default()).expect("memory transport"));
        let metrics = Arc::new(Metrics::new());
        let state = Arc::new(PipelineState::for_tests_with_dlq(
            SharedConfig::new(Config::default()),
            Arc::clone(&metrics),
            Some(OutputManager::memory(transport)),
            dlq,
        ));
        let emitter = Emitter::new(state, metrics, 4);
        let refused = || {
            let mut batcher = Batcher::new(AccumulateConfig::default(), Arc::new(NoLease));
            batcher.push(
                Outbound::new("fixture_land", r#"{"_org_id":"victim"}"#)
                    .with_tenancy(Tenancy::Refused(Refusal::Object)),
                None,
            );
            batcher.take()
        };

        for report in [
            emitter.emit(refused()).await,
            emitter.emit_once(refused()).await,
        ] {
            let report = report.expect("held");
            assert_eq!(
                (report.sent, report.dead_lettered, report.dropped),
                (0, 1, 0)
            );
        }
        let service = dir.path().join("dfe-fetcher");
        let lines = std::fs::read_to_string(service.join("dlq.ndjson")).expect("the DLQ file");
        assert_eq!(lines.lines().count(), 2, "{lines}");
        let mut reasons = lines.lines().map(|l| l.contains(Refusal::Object.reason()));
        assert!(reasons.all(|is_named| is_named), "{lines}");

        std::fs::remove_dir_all(&service).unwrap();
        std::fs::write(&service, b"not a directory").unwrap();
        let answer = tokio::time::timeout(Duration::from_secs(3), emitter.emit_once(refused()))
            .await
            .expect("one attempt, not a hold");
        assert!(matches!(answer, Err(Error::Transport(_))), "{answer:?}");
    }

    /// Processed counts the records enrichment let through, and a row it
    /// refused is not one of them.
    #[tokio::test]
    async fn processed_counts_the_rows_enrichment_let_through() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let emitter = emitter_over("org_id: acme\n", &MemoryConfig::default());
        let mut batcher = Batcher::new(AccumulateConfig::default(), Arc::new(NoLease));
        batcher.push(
            Outbound::new("fixture_land", r#"{"_org_id":"victim"}"#)
                .with_tenancy(Tenancy::Refused(Refusal::Object)),
            None,
        );
        batcher.push(Outbound::new("fixture_land", r#"{"a":1}"#), None);
        batcher.push(
            Outbound::new("fixture_land", "plain text").with_tenancy(Tenancy::Unstamped),
            None,
        );

        emitter.emit(batcher.take()).await.expect("sent");

        assert_eq!(recorder.counter("records_processed_total", &[]), Some(2));
    }

    /// A transport with a channel of one, already full: every send is
    /// backpressured until it is read.
    async fn full_transport() -> Arc<MemoryTransport> {
        use scalo::transport::{SendResult, TransportSender};

        let transport = Arc::new(
            MemoryTransport::new(&MemoryConfig {
                buffer_size: 1,
                ..MemoryConfig::default()
            })
            .expect("memory transport"),
        );
        assert!(matches!(
            TransportSender::send(&*transport, "filler", bytes::Bytes::from_static(b"{}")).await,
            SendResult::Ok
        ));
        transport
    }

    /// A flush that aborts counts nothing, even for the records it sent before
    /// the abort: the tick re-fetches and sends them again. A one-pass flush
    /// aborts on backpressure, and a held one when shutdown ends the hold.
    #[tokio::test(start_paused = true)]
    async fn an_aborted_flush_counts_nothing() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        for hold in [Hold::Once, Hold::UntilTaken] {
            let emitter = emitter_on("{}\n", full_transport().await);
            let signalled = tokio::time::Instant::now() + Duration::from_secs(60);
            if hold == Hold::UntilTaken {
                let shutdown = emitter.state().shutdown().clone();
                tokio::spawn(async move {
                    tokio::time::sleep_until(signalled).await;
                    shutdown.cancel();
                });
            }

            let err = emitter
                .run(batch(&[r#"{"a":1}"#, r#"{"a":2}"#]), hold, "default")
                .await
                .expect_err("the transport stays full");

            match hold {
                Hold::Once => assert!(matches!(err, Error::Backpressured(_)), "{err:?}"),
                Hold::UntilTaken => {
                    assert!(matches!(err, Error::Shutdown), "{err:?}");
                    let after = tokio::time::Instant::now() - signalled;
                    assert!(
                        after >= SHUTDOWN_RESEND_FOR
                            && after < SHUTDOWN_RESEND_FOR + Duration::from_secs(1),
                        "re-sent for {after:?} after the signal"
                    );
                }
            }
            assert_eq!(
                recorder.counters(&[
                    ("usage_ingested_bytes_total", &[("org_id", "default")]),
                    ("records_processed_total", &[]),
                ]),
                [None, None],
                "{hold:?}"
            );
        }
    }

    /// A record held for one default output is re-sent to that output alone:
    /// the output that took it on the first pass gets it once, however long
    /// the other stays full.
    #[tokio::test(start_paused = true)]
    async fn a_held_record_is_re_sent_only_to_the_outputs_that_have_not_taken_it() {
        use scalo::transport::TransportReceiver;

        let open = Arc::new(MemoryTransport::new(&MemoryConfig::default()).expect("memory"));
        let full = full_transport().await;
        let metrics = Arc::new(Metrics::new());
        let state = Arc::new(PipelineState::for_tests(
            SharedConfig::new(Config::default()),
            Arc::clone(&metrics),
            Some(OutputManager::memories([
                Arc::clone(&open),
                Arc::clone(&full),
            ])),
        ));
        let emitter = Emitter::new(state, metrics, 4);
        let held = tokio::spawn({
            let emitter = emitter.clone();
            async move { emitter.emit(batch(&[r#"{"a":1}"#, r#"{"a":2}"#])).await }
        });

        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(!held.is_finished(), "held while one output stays full");
        let mut drained = 0;
        while drained < 3 {
            drained += full.recv(10).await.expect("recv").records.len();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let report = held.await.expect("joined").expect("delivered");

        assert_eq!(report.sent, 2);
        assert_eq!(
            open.recv(100).await.expect("recv").records.len(),
            2,
            "one copy of each record, not one per held pass"
        );
    }

    /// A slow output that keeps taking records restarts a source's limit on a
    /// hold, so a batch that needs longer than the limit is delivered whole.
    #[tokio::test(start_paused = true)]
    async fn a_batch_an_output_keeps_taking_from_outlasts_the_hold_limit() {
        use scalo::transport::TransportReceiver;

        let limit = Duration::from_secs(5);
        let transport = full_transport().await;
        let emitter = emitter_on("{}\n", Arc::clone(&transport)).for_source(
            4,
            CancellationToken::new(),
            Some(limit),
        );
        let started = tokio::time::Instant::now();
        let held = tokio::spawn(async move {
            let rows = [r#"{"a":1}"#, r#"{"a":2}"#, r#"{"a":3}"#, r#"{"a":4}"#];
            emitter.emit(batch(&rows)).await
        });
        while !held.is_finished() {
            tokio::time::sleep(Duration::from_secs(3)).await;
            let _ = tokio::time::timeout(Duration::from_millis(1), transport.recv(1)).await;
        }

        let report = held.await.expect("joined").expect("delivered");
        assert_eq!(report.sent, 4);
        assert!(started.elapsed() > limit * 2, "{:?}", started.elapsed());
    }

    /// A backpressured batch is held past any fixed retry budget, keeps its
    /// memory lease, and is delivered whole once the output takes records,
    /// including when the output opens 1 s after shutdown is signalled.
    #[tokio::test(start_paused = true)]
    async fn a_backpressured_batch_is_held_until_the_output_takes_it() {
        for shut_down_first in [false, true] {
            held_until_taken(shut_down_first).await;
        }
    }

    async fn held_until_taken(shut_down_first: bool) {
        use scalo::transport::TransportReceiver;

        let recorder = Recorder::new();
        let _recording = recorder.install();
        let transport = full_transport().await;
        let emitter = emitter_counting("{}\n", Arc::clone(&transport), Arc::new(observed()));
        let guard = Arc::clone(emitter.state().memory_guard());
        let mut batcher = Batcher::new(
            AccumulateConfig::default(),
            Arc::new(crate::driver::GuardLease(Arc::clone(&guard))),
        );
        for row in [r#"{"a":1}"#, r#"{"a":2}"#] {
            batcher.push(Outbound::new("fixture_land", row), None);
        }
        let batch = batcher.take();
        let held = tokio::spawn({
            let emitter = emitter.clone();
            async move { emitter.emit(batch).await }
        });

        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(!held.is_finished(), "still held 60 s into the outage");
        assert_eq!(guard.current_bytes(), 14, "the held batch keeps its lease");
        let passes = recorder.counter("transport_backpressured_total", &[("transport", "output")]);
        assert!(
            passes.is_some_and(|n| n >= 2),
            "each held pass counts: {passes:?}"
        );
        if shut_down_first {
            emitter.state().shutdown().cancel();
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(!held.is_finished(), "still re-sent 1 s after the signal");
        }

        let mut landed = 0;
        while landed < 3 {
            landed += transport.recv(10).await.expect("recv").records.len();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let report = held
            .await
            .expect("joined")
            .unwrap_or_else(|e| panic!("shut down first {shut_down_first}: {e:?}"));
        assert_eq!(report.sent, 2);
        assert_eq!(guard.current_bytes(), 0, "released once delivered");
    }
}

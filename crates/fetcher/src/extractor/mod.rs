// Project:   dfe-fetcher
// File:      crates/fetcher/src/extractor/mod.rs
// Purpose:   External data extractor management (containers, vector) and their delivery path
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! External extractor management.
//!
//! Manages non-native data extractors that run outside the core fetcher:
//!
//! ## Extraction Modes
//!
//! 1. **Container extractors** (`container/`) -- Isolated containers (Docker/podman)
//!    running third-party tools. Managed as child processes. Each container
//!    outputs JSON lines to stdout or posts to the fetcher's ingest endpoint.
//!    Example: `yet-another-cloudwatch-exporter` for CloudWatch metrics.
//!
//! 2. **Vector extractors** (`vector/`) -- Vector.dev instances configured as
//!    sources that send data to the fetcher via native gRPC (Vector sink protocol).
//!    Tightly coupled via scalo's gRPC support.
//!
//! ## Design Philosophy
//!
//! - If the API is REST-shaped -> a profile under `profiles/` on the framework
//! - If a great OSS tool exists in another language -> wrap in container
//! - One container per source + config (no horizontal scaling needed)
//! - Multiple instances of same type with different configs (e.g., 10 M365 orgs)
//!
//! ## Container Communication
//!
//! Containers communicate with the fetcher via:
//! - **stdout** -- JSON lines protocol (container writes, fetcher reads)
//! - **HTTP POST** -- Container posts to fetcher's `/ingest` endpoint
//! - **gRPC** -- Vector protocol for Vector-based extractors
//!
//! Whichever way a record arrives, it leaves through [`ExtractorSink`]: the
//! pipeline's enrichment, then the same batcher and [`Emitter`] a framework
//! driver flushes through, so an extractor record is leased, dead-lettered
//! and held under backpressure exactly as a fetched row is.

pub mod container;
mod lines;
mod runtime;
pub mod vector;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;

use dfe_fetcher_core::batch::{AccumulateConfig, Batcher, Lease, Outbound};
use scalo::backoff::Backoff;
use scalo::memory::MemoryLease;
use tracing::warn;

use crate::driver::{GuardLease, HOLD_POLL};
use crate::emit::{EmitReport, Emitter};
use crate::error::{Error, Result};
use crate::metrics::Metrics;
use crate::pipeline::{PipelineState, Stamp};

/// The pause before a held record is sent again: 1 s doubling to 30 s, spread
/// by scalo's jitter.
pub(crate) const HOLD_BACKOFF: Backoff =
    Backoff::new(Duration::from_secs(1), Duration::from_secs(30));

/// One record as an extractor handed it over.
#[derive(Debug, Clone)]
pub struct Arrival<'a> {
    /// The DFE source name the loader routes on.
    pub source: &'a str,
    /// The extractor that produced it.
    pub fetcher_source: &'a str,
    /// The topic it goes to.
    pub topic: &'a str,
    /// The record's bytes.
    pub payload: Bytes,
}

/// Enriched rows ready to send, with the memory their splits took leased until
/// they are sent.
#[derive(Debug, Default)]
pub struct Prepared {
    rows: Vec<Outbound>,
    charges: Vec<MemoryLease>,
}

impl From<Vec<Outbound>> for Prepared {
    fn from(rows: Vec<Outbound>) -> Self {
        Self {
            rows,
            charges: Vec::new(),
        }
    }
}

/// Where an extractor's records go: enriched by the pipeline, buffered on
/// the memory guard, and emitted through the driver's own emit path.
#[derive(Clone)]
pub struct ExtractorSink {
    emitter: Emitter,
    lease: Arc<dyn Lease>,
    accumulate: AccumulateConfig,
    /// Whether a backpressured record is refused at once rather than held
    /// until the output takes it.
    immediate: bool,
}

impl ExtractorSink {
    /// A sink over the pipeline's outputs, with the deployment's batch
    /// bounds and oversize policy; a backpressured record is held and
    /// re-sent as a driver's row is.
    #[must_use]
    pub fn new(state: Arc<PipelineState>, metrics: Arc<Metrics>) -> Self {
        let config = state.config();
        let lease: Arc<dyn Lease> = Arc::new(GuardLease(Arc::clone(state.memory_guard())));
        Self {
            emitter: Emitter::new(state, metrics, config.accumulate.in_flight),
            lease,
            accumulate: config.accumulate,
            immediate: false,
        }
    }

    /// The same sink for an intake that answers a waiting client: a
    /// backpressured record is refused at once with [`crate::Error::Backpressured`]
    /// so the client can back off, never held until the output takes it.
    #[must_use]
    pub fn immediate(state: Arc<PipelineState>, metrics: Arc<Metrics>) -> Self {
        Self {
            immediate: true,
            ..Self::new(state, metrics)
        }
    }

    /// The pipeline state the sink sends through.
    #[must_use]
    pub fn state(&self) -> &Arc<PipelineState> {
        self.emitter.state()
    }

    /// The most memory one record's split may take: 5/8 of the limit, which an
    /// idle fetcher always has free.
    fn ceiling(&self) -> u64 {
        self.state().memory_guard().limit_bytes() / 8 * 5
    }

    /// Lease `bytes`, waiting up to `self_regulation.max_hold_secs` for room,
    /// or not at all with `self_regulation` off.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Shutdown`] when shutdown ends the wait.
    async fn lease_when_room(&self, bytes: u64) -> Result<MemoryLease> {
        let state = self.state();
        let guard = state.memory_guard();
        let hold = state.shared_config().with(|c| {
            c.self_regulation
                .enabled
                .then(|| c.self_regulation.max_hold())
        });
        let shutdown = state.shutdown();
        let since = tokio::time::Instant::now();
        loop {
            if let Some(lease) = guard.lease_ahead(bytes) {
                return Ok(lease);
            }
            if hold.is_none_or(|hold| since.elapsed() >= hold) {
                break;
            }
            tokio::select! {
                biased;
                () = shutdown.cancelled() => return Err(Error::Shutdown),
                () = tokio::time::sleep(HOLD_POLL) => {}
            }
        }
        if hold.is_some() {
            warn!(
                bytes,
                held_secs = since.elapsed().as_secs(),
                "memory pressure did not clear within self_regulation.max_hold_secs; splitting the record"
            );
        }
        Ok(guard.lease_unchecked(bytes))
    }

    /// Enrich `arrival` into `ready`, leasing the memory its split takes
    /// before the split. With no room, `ready` is sent first, because its rows
    /// may be what fills the limit.
    async fn prepare_into(
        &self,
        ready: &mut Prepared,
        report: &mut EmitReport,
        arrival: Arrival<'_>,
    ) -> Result<()> {
        let state = self.state();
        let guard = state.memory_guard();
        let org = state.org_id();
        let stamp = Stamp::new(arrival.source, arrival.fetcher_source, &org);
        let ingested = arrival.payload.len() as u64;
        let enriched = match state.enrich_whole(arrival.payload, &stamp) {
            Ok(one) => one,
            Err(unsplit) => {
                let bytes = unsplit.split_bytes(&stamp);
                if bytes == 0 {
                    state.enrich_split(unsplit, &stamp)
                } else if bytes <= self.ceiling() {
                    let lease = match guard.lease_ahead(bytes) {
                        Some(lease) => lease,
                        None if self.immediate => {
                            return Err(Error::Backpressured(
                                "no room in the memory limit to split the record".into(),
                            ));
                        }
                        None => {
                            *report += self.emit(std::mem::take(ready)).await?;
                            self.lease_when_room(bytes).await?
                        }
                    };
                    ready.charges.push(lease);
                    state.enrich_split(unsplit, &stamp)
                } else if self.immediate {
                    return Err(Error::OverBudget {
                        limit: guard.limit_bytes(),
                    });
                } else {
                    unsplit.over_budget(arrival.fetcher_source)
                }
            }
        };
        ready.rows.extend(enriched.into_rows(
            arrival.topic,
            &arrival.fetcher_source.into(),
            ingested,
            None,
        ));
        Ok(())
    }

    /// The rows `arrival` goes out as, counted for usage at its length as it
    /// arrived. A JSON array of objects goes out as one row per element. A
    /// record enrichment refuses is dead-lettered unsent by
    /// [`ExtractorSink::emit`].
    ///
    /// # Errors
    ///
    /// An [`ExtractorSink::immediate`] sink returns [`Error::OverBudget`] for a
    /// record whose split the memory limit can never hold, and
    /// [`Error::Backpressured`] when there is no room for it now. Any other sink
    /// dead-letters the first whole and holds the second, and returns
    /// [`Error::Shutdown`] when shutdown ends the hold.
    pub async fn prepare(&self, arrival: Arrival<'_>) -> Result<Prepared> {
        let mut ready = Prepared::default();
        self.prepare_into(&mut ready, &mut EmitReport::default(), arrival)
            .await?;
        Ok(ready)
    }

    /// Emit records as one batch; every record gets a terminal outcome
    /// before this returns.
    ///
    /// # Errors
    ///
    /// As [`Emitter::emit`]: [`Error::Shutdown`] when shutdown ends
    /// the hold, [`Error::Backpressured`] when the output refuses an
    /// [`ExtractorSink::immediate`] sink's pass, [`Error::Config`] when
    /// no output is configured, [`Error::Transport`] when the transport
    /// fails or a refused record cannot be dead-lettered.
    pub async fn emit(&self, prepared: impl Into<Prepared>) -> Result<EmitReport> {
        let Prepared { rows, mut charges } = prepared.into();
        if rows.is_empty() {
            return Ok(EmitReport::default());
        }
        let mut batch = Batcher::new(self.accumulate, Arc::clone(&self.lease));
        for row in rows {
            batch.push(row, None);
        }
        // The lists the batch builds are part of what was leased.
        charges.iter_mut().for_each(MemoryLease::mark_allocated);
        if self.immediate {
            self.emitter.emit_once(batch.take()).await
        } else {
            self.emitter.emit(batch.take()).await
        }
    }

    /// Enrich and emit `arrivals`, as one batch when their splits fit in the
    /// memory limit together.
    ///
    /// # Errors
    ///
    /// As [`ExtractorSink::prepare`] and [`ExtractorSink::emit`].
    pub async fn deliver<'a>(
        &self,
        arrivals: impl IntoIterator<Item = Arrival<'a>>,
    ) -> Result<EmitReport> {
        let mut report = EmitReport::default();
        let mut ready = Prepared::default();
        for arrival in arrivals {
            self.prepare_into(&mut ready, &mut report, arrival).await?;
        }
        report += self.emit(ready).await?;
        Ok(report)
    }
}

/// A container runtime stand-in the extractor tests run.
#[cfg(test)]
pub(crate) mod fake_runtime {
    use std::path::Path;

    /// `ETXTBSY`: a file still open for writing cannot be executed.
    const TEXT_FILE_BUSY: i32 = 26;

    /// Answers for a leftover container: the file `left.<name>` beside the
    /// script holds its label, and with no such file the name is free.
    const LEFTOVERS: &str = r#"for name; do :; done
left="$(dirname "$0")/left.$name"
case "$1" in
  container) cat "$left" 2>/dev/null; exit ;;
  rm) rm "$left"; exit ;;
esac
"#;

    /// Write the shell script `body` to `dir/runtime`, make it executable,
    /// and return its path. The script must do nothing for the command
    /// `probe`, and never sees `container` or `rm`.
    ///
    /// A child another test thread forks while the script is being written
    /// keeps it open for writing until that child execs, and executing it
    /// then fails with "Text file busy". The script is probed until it
    /// starts, so the caller's first run cannot hit that.
    pub(crate) fn write(dir: &Path, body: &str) -> String {
        use std::os::unix::fs::PermissionsExt;

        let path = dir.join("runtime");
        std::fs::write(&path, format!("#!/bin/sh\n{LEFTOVERS}{body}")).expect("write the runtime");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
            .expect("make it executable");
        for _ in 0..200 {
            match std::process::Command::new(&path).arg("probe").status() {
                Err(e) if e.raw_os_error() == Some(TEXT_FILE_BUSY) => {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                Err(e) => panic!("the runtime does not start: {e}"),
                Ok(_) => break,
            }
        }
        path.display().to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::task::{Context, Waker};

    use crate::config::{Config, SharedConfig};
    use dfe_fetcher_core::batch::{Refusal, Tenancy};

    fn sink() -> ExtractorSink {
        let shared = SharedConfig::new(Config::default());
        let metrics = Arc::new(Metrics::new());
        let state = Arc::new(PipelineState::for_tests(shared, Arc::clone(&metrics), None));
        ExtractorSink::new(state, metrics)
    }

    /// Pipeline state over an in-process output, under the config `yaml`.
    fn state_over_memory(yaml: &str, metrics: &Arc<Metrics>) -> PipelineState {
        let (config, _) = Config::parse_yaml(yaml, "fetcher.yaml").expect("config");
        let transport = Arc::new(
            scalo::transport::MemoryTransport::new(&scalo::transport::MemoryConfig::default())
                .expect("memory transport"),
        );
        PipelineState::for_tests(
            SharedConfig::new(config),
            Arc::clone(metrics),
            Some(crate::output::OutputManager::memory(transport)),
        )
    }

    /// A sink over an in-process output, under the config `yaml`.
    fn sink_over_memory(yaml: &str) -> ExtractorSink {
        let metrics = Arc::new(Metrics::new());
        let state = Arc::new(state_over_memory(yaml, &metrics));
        ExtractorSink::new(state, metrics)
    }

    /// Twenty small objects in one array.
    const SEVERAL: usize = 20;

    fn several() -> Arrival<'static> {
        Arrival {
            source: "tool",
            fetcher_source: "test",
            topic: "tool_land",
            payload: Bytes::from(format!("[{}{{}}]", "{},".repeat(SEVERAL - 1))),
        }
    }

    /// A sink under the smallest memory limit [`several`] is split in, less
    /// `short` bytes.
    fn limited_sink(short: u64) -> ExtractorSink {
        let one = several();
        let metrics = Arc::new(Metrics::new());
        let state = state_over_memory("org_id: acme\n", &metrics);
        let limit = state.limit_to_split(one.source, one.fetcher_source, &one.payload);
        ExtractorSink::new(Arc::new(state.limited_to(limit - short)), metrics)
    }

    /// A record whose split takes more than its share of the memory limit is
    /// refused to a sender that waits for its answer, and dead-lettered whole
    /// from a source that can't send it again.
    #[tokio::test]
    async fn a_record_past_its_share_of_the_memory_limit_is_never_split() {
        let fits = limited_sink(0).prepare(several()).await.expect("split");
        assert_eq!(fits.rows.len(), SEVERAL);

        let past = limited_sink(8);
        let answering =
            ExtractorSink::immediate(Arc::clone(past.state()), Arc::new(Metrics::new()));
        let refused = answering.prepare(several()).await;
        assert!(
            matches!(refused, Err(Error::OverBudget { .. })),
            "{refused:?}"
        );
        let whole = past.prepare(several()).await.expect("dead-lettered");
        let [row] = whole.rows.as_slice() else {
            panic!("one row, got {}", whole.rows.len());
        };
        assert_eq!(row.payload, several().payload);
        assert_eq!(row.tenancy, Tenancy::Refused(Refusal::Budget));
        let report = past.emit(whole).await.expect("handled");
        assert_eq!((report.sent, report.dropped), (0, 1));
    }

    /// Records of one push that don't fit in the memory limit together go out
    /// in turn: the first is sent and its memory freed before the second is
    /// split.
    #[tokio::test(start_paused = true)]
    async fn records_that_do_not_fit_together_are_sent_in_turn() {
        let sink = limited_sink(0);
        let since = tokio::time::Instant::now();
        let report = sink.deliver([several(), several()]).await.expect("sent");
        assert_eq!(report.sent, 2 * SEVERAL as u64);
        assert!(since.elapsed() < HOLD_POLL, "waited {:?}", since.elapsed());
        assert_eq!(sink.state().memory_guard().current_bytes(), 0);
    }

    /// A record with no room waits until there is some, or goes on after
    /// `self_regulation.max_hold_secs`.
    #[tokio::test(start_paused = true)]
    async fn a_record_with_no_room_waits_for_it_up_to_the_hold() {
        let hold = Config::default().self_regulation.max_hold();
        let soon = Duration::from_secs(1);
        for (freed_after, want) in [(soon, soon), (2 * hold, hold)] {
            let sink = limited_sink(0);
            let guard = Arc::clone(sink.state().memory_guard());
            let other = guard
                .lease(guard.limit_bytes() / 2)
                .expect("half the limit");
            tokio::spawn(async move {
                tokio::time::sleep(freed_after).await;
                drop(other);
            });
            let since = tokio::time::Instant::now();
            let report = sink.deliver([several()]).await.expect("sent");
            assert_eq!(report.sent, SEVERAL as u64);
            let waited = since.elapsed();
            assert!(
                waited >= want && waited <= want + 2 * HOLD_POLL,
                "waited {waited:?}, not {want:?}"
            );
        }
    }

    /// An extractor record counts for usage at its length as it arrived, not
    /// at the stamped length it was sent at.
    #[tokio::test]
    async fn an_extractor_record_counts_its_bytes_as_it_arrived() {
        let recorder = crate::metrics::recorded::Recorder::new();
        let _recording = recorder.install();
        let sink = sink_over_memory("org_id: acme\n");
        let payload = Bytes::from(r#"{"event":"test"}"#);
        let arrived = payload.len() as u64;
        let ready = sink
            .prepare(Arrival {
                source: "container-tool",
                fetcher_source: "container.my-tool",
                topic: "container-tool_land",
                payload,
            })
            .await
            .expect("enriched");
        assert_eq!(ready.rows.len(), 1);
        assert!(
            ready.rows[0].payload.len() as u64 > arrived,
            "the stamp adds bytes"
        );

        sink.emit(ready).await.expect("sent");

        assert_eq!(
            recorder.counter("usage_ingested_bytes_total", &[("org_id", "acme")]),
            Some(arrived)
        );
    }

    /// A JSON array of objects arriving as one record goes out as one stamped
    /// row per element, each counted at its own length under the bound org.
    #[tokio::test]
    async fn an_arriving_array_of_objects_goes_out_as_one_stamped_row_per_element() {
        let recorder = crate::metrics::recorded::Recorder::new();
        let _recording = recorder.install();
        let sink = sink_over_memory("org_id: acme\n");
        let (first, second) = (r#"{"id":"a"}"#, r#"{"id":"b"}"#);
        let ready = sink
            .prepare(Arrival {
                source: "ingest-tool",
                fetcher_source: "ingest",
                topic: "ingest-tool_land",
                payload: Bytes::from(format!("[{first},{second}]")),
            })
            .await
            .expect("enriched");
        let stamped: Vec<(serde_json::Value, serde_json::Value)> = ready
            .rows
            .iter()
            .map(|row| {
                let parsed: serde_json::Value = serde_json::from_slice(&row.payload).unwrap();
                (parsed["id"].clone(), parsed["_org_id"].clone())
            })
            .collect();
        assert_eq!(
            stamped,
            [
                (serde_json::json!("a"), serde_json::json!("acme")),
                (serde_json::json!("b"), serde_json::json!("acme")),
            ]
        );

        sink.emit(ready).await.expect("sent");

        assert_eq!(
            recorder.counter("usage_ingested_bytes_total", &[("org_id", "acme")]),
            Some((first.len() + second.len()) as u64)
        );
    }

    #[tokio::test]
    async fn a_record_is_enriched_for_its_topic() {
        let sink = sink();
        let Prepared { rows, .. } = sink
            .prepare(Arrival {
                source: "container-tool",
                fetcher_source: "container.my-tool",
                topic: "container-tool_land",
                payload: Bytes::from(r#"{"event":"test"}"#),
            })
            .await
            .expect("enriched");
        let [out] = rows.as_slice() else {
            panic!("one row, got {rows:?}");
        };
        assert_eq!(&*out.topic, "container-tool_land");
        assert!(out.route.is_none());
        let parsed: serde_json::Value = serde_json::from_slice(&out.payload).unwrap();
        assert_eq!(parsed["event"], "test");
        assert_eq!(parsed["_source"], "container-tool");
        assert_eq!(parsed["_source_fetcher"], "container.my-tool");
        assert!(parsed["_timestamp_fetcher"].is_number());
    }

    /// With no output the record has nowhere to go, and the caller hears the
    /// configuration gap rather than the record vanishing into a DLQ.
    #[tokio::test]
    async fn delivery_without_an_output_fails_and_holds_no_memory() {
        let sink = sink();
        let before = sink.state().memory_guard().current_bytes();
        let err = sink
            .deliver([Arrival {
                source: "any",
                fetcher_source: "test",
                topic: "any_land",
                payload: Bytes::from(r#"{"key":"val"}"#),
            }])
            .await
            .expect_err("no output configured");
        assert!(
            matches!(err, Error::Config(_)),
            "the failure names the missing output, got {err:?}"
        );
        assert!(
            err.to_string().contains("Output transport not configured"),
            "{err}"
        );
        assert_eq!(
            sink.state().memory_guard().current_bytes(),
            before,
            "the batch's lease is released once every outcome is known"
        );
        sink.emit(Vec::new())
            .await
            .expect("an empty batch sends nothing");
    }

    /// Bytes stay leased across a pending emit and come back when the future
    /// is dropped there, so an ingest client that disconnects mid-send cannot
    /// leave the guard high. `Box::pin` owns the future, so the scope exit
    /// drops it.
    #[test]
    fn a_dropped_in_flight_batch_releases_its_lease() {
        let sink = sink();
        let guard = Arc::clone(sink.state().memory_guard());
        let before = guard.current_bytes();
        let mut cx = Context::from_waker(Waker::noop());

        {
            let mut in_flight = std::pin::pin!(async {
                let mut batch = Batcher::new(sink.accumulate, Arc::clone(&sink.lease));
                batch.push(Outbound::new("t", vec![b'x'; 4096]), None);
                let _taken = batch.take();
                std::future::pending::<()>().await;
            });
            assert!(
                in_flight.as_mut().poll(&mut cx).is_pending(),
                "the send must still be in flight for this to test anything"
            );
            assert_eq!(
                guard.current_bytes(),
                before + 4096,
                "bytes must stay tracked while the send is in flight"
            );
        }

        assert_eq!(
            guard.current_bytes(),
            before,
            "cancelling the send must return the tracked bytes"
        );
    }
}

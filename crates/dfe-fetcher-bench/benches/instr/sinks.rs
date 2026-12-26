// Project:   dfe-fetcher
// File:      crates/dfe-fetcher-bench/benches/instr/sinks.rs
// Purpose:   The pipeline state, page builder and steps every workload's arms share
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A fetched page as the fetcher takes it: framed into rows by the source's decoder, stamped
//! with the DFE source, the fetcher source, the org and the two timestamps, wrapped as outbound
//! rows and buffered by the batcher. The batch is dropped at the end of the step, as the
//! emitter drops it once every row has an outcome. The transports are outside every arm.
//!
//! Each step returns the bytes and the records it made, so teardown's sum is N times the bytes of
//! one step. The stamp's two timestamps are 13 digits until the year 2286, so a stamped record's
//! length never moves with the clock. Setup checks the records themselves on the warm-up step,
//! with both timestamps masked.

use std::sync::Arc;

use bench_harness::{Arm, BatchIteration, select_all};
use bytes::Bytes;
use dfe_fetcher::config::{Config, SharedConfig};
use dfe_fetcher::metrics::Metrics;
use dfe_fetcher::pipeline::{Enriched, PipelineState, Stamp};
use dfe_fetcher_core::batch::{AccumulateConfig, Batcher, NoLease};
use dfe_fetcher_rest::decode::Decoder;
use tokio_util::sync::CancellationToken;

/// The org every stamped record lands in.
pub const ORG: &str = "acme";

/// The topic the outbound rows are bound for.
const TOPIC: &str = "events";

/// One step through an arm's work, returning the bytes and the records it made.
pub type Step = fn(&mut Page) -> (u64, u64);

/// What a step's records are checked against, and so what one step's bytes are.
#[derive(Clone, Copy)]
#[allow(
    dead_code,
    reason = "the digest test reads the file of a Bytes arm, and cargo bench compiles it out"
)]
pub enum Expect {
    /// A hand-checked file, one record a line, checked record for record.
    Records(&'static str),
    /// A hand-checked file whose bytes are the digest, with the count checked alone.
    Bytes(&'static str),
}

impl Expect {
    /// The file the arm's records or digest come from.
    #[allow(
        dead_code,
        reason = "the digest test calls it, and cargo bench compiles it out"
    )]
    pub const fn file(self) -> &'static str {
        match self {
            Self::Records(file) | Self::Bytes(file) => file,
        }
    }
}

/// One arm: its name, path label, step, check and committed digest.
pub type ArmSpec = (&'static str, &'static str, Step, Expect, u64);

/// A workload: the page a source fetches and the names its records are stamped with.
pub struct Workload {
    /// The records the decoder frames out of the page, one a line, as the control copies them.
    pub framed: &'static str,
    /// The same records stamped, with both timestamps zeroed.
    pub stamped: &'static str,
    /// The DFE source name, the value of `_source`.
    pub dfe_source: &'static str,
    /// The fetcher source name, the value of `_source_fetcher`.
    pub source: &'static str,
    /// The decoder the source's profile selects.
    pub decoder: fn() -> Decoder,
    /// The page body of `b` records, from the fixtures.
    pub page: fn(b: usize) -> Vec<u8>,
}

/// The ladder every workload's arms follow: the control, then each stage added to the one before.
pub fn ladder(work: &Workload, decode: &'static str, digests: [u64; 2]) -> [ArmSpec; 5] {
    let [framed, stamped] = digests;
    [
        (
            "control_copy_batch_b100",
            "control",
            copy_step,
            Expect::Records(work.framed),
            framed,
        ),
        (
            "frame_batch_b100",
            decode,
            frame_step,
            Expect::Records(work.framed),
            framed,
        ),
        (
            "stamp_batch_b100",
            "stamped",
            stamp_step,
            Expect::Records(work.stamped),
            stamped,
        ),
        (
            "outbound_batch_b100",
            "stamped, outbound",
            outbound_step,
            Expect::Records(work.stamped),
            stamped,
        ),
        (
            "batch_batch_b100",
            "stamped, outbound, batched",
            batch_step,
            Expect::Bytes(work.stamped),
            stamped,
        ),
    ]
}

/// The workload's arms, `n` batches each. `digests` are the bytes one step makes at the frame arm
/// and at the stamp arm, committed from the fixtures.
pub fn arms(
    work: &'static Workload,
    decode: &'static str,
    digests: [u64; 2],
    n: usize,
    b: usize,
) -> Vec<Arm> {
    ladder(work, decode, digests)
        .into_iter()
        .enumerate()
        .map(|(at, (name, path, step, expect, digest))| {
            let arm = Arm::batch(name, n, b, move || build(work, name, step, expect, b))
                .path(path)
                .expect(digest);
            if at == 0 { arm.control() } else { arm }
        })
        .collect()
}

/// Read the fixtures, build the fetcher's parts and the arm's state, then warm one step and check
/// what it made.
fn build(work: &Workload, name: &str, step: Step, expect: Expect, b: usize) -> BatchIteration {
    let copies = records(work.framed, b);
    select_all(&copies);
    let mut page = Page::new(
        (work.decoder)(),
        Bytes::from((work.page)(b)),
        &copies,
        work.dfe_source,
        work.source,
    );
    // perf direct mode counts one cold call, so lazy statics and first-call work warm here.
    step(&mut page);
    if let Expect::Records(file) = expect {
        check(name, &page.out, &records(file, b));
    }
    Box::new(move |_| step(&mut page))
}

/// A fetched page and the fetcher's parts, built once outside the count.
pub struct Page {
    pub body: Bytes,
    pub copies: Vec<Bytes>,
    pub out: Vec<Bytes>,
    decoder: Decoder,
    state: PipelineState,
    stamp: Stamp<'static>,
    batcher: Batcher,
}

impl Page {
    /// The fetcher's pipeline state with no output and no dead-letter queue, over `body`.
    ///
    /// # Panics
    ///
    /// When the pipeline state can't be built.
    pub fn new(
        decoder: Decoder,
        body: Bytes,
        records: &[Vec<u8>],
        dfe_source: &'static str,
        source: &'static str,
    ) -> Self {
        let mut config = Config::default();
        // No dead-letter queue: its default spool is the container's mount.
        config.dlq.enabled = false;
        let state = match PipelineState::new(
            SharedConfig::new(config),
            Arc::new(Metrics::new()),
            None,
            CancellationToken::new(),
        ) {
            Ok(state) => state,
            Err(e) => panic!("pipeline state: {e}"),
        };
        Self {
            body,
            copies: records.iter().cloned().map(Bytes::from).collect(),
            out: Vec::with_capacity(records.len()),
            decoder,
            state,
            stamp: Stamp::new(dfe_source, source, ORG),
            batcher: Batcher::new(AccumulateConfig::default(), Arc::new(NoLease)),
        }
    }

    /// The rows the decoder frames out of the page.
    fn frame(&self) -> Vec<Bytes> {
        match self.decoder.frame_page(&self.body) {
            Ok(rows) => rows,
            Err(e) => panic!("frame: {e}"),
        }
    }
}

/// `count` lines of the fixture at `relative`, cycled in order, each without its LF.
pub fn records(relative: &str, count: usize) -> Vec<Vec<u8>> {
    let bytes = bench_harness::fixture(relative);
    let lines: Vec<&[u8]> = bytes
        .split(|&byte| byte == b'\n')
        .filter(|line| !line.is_empty())
        .collect();
    lines
        .iter()
        .cycle()
        .take(count)
        .map(|line| line.to_vec())
        .collect()
}

/// What a step made, as its iteration returns it: the bytes, then the records.
pub fn made(out: &[Bytes]) -> (u64, u64) {
    let bytes = out.iter().map(|record| record.len() as u64).sum();
    (bytes, out.len() as u64)
}

/// The sum teardown expects of `n` steps that each make `records`.
#[allow(
    dead_code,
    reason = "the unit tests call it, and cargo bench compiles them out"
)]
pub fn total(records: &[Vec<u8>], n: usize) -> u64 {
    let bytes: u64 = records.iter().map(|record| record.len() as u64).sum();
    bytes * n as u64
}

/// The copy each arm opens with, which no fetcher change touches.
pub fn copy_step(page: &mut Page) -> (u64, u64) {
    page.out.clear();
    for copy in &page.copies {
        page.out.push(Bytes::copy_from_slice(copy));
    }
    made(&page.out)
}

/// The page framed into rows.
pub fn frame_step(page: &mut Page) -> (u64, u64) {
    page.out = page.frame();
    made(&page.out)
}

/// The rows framed and stamped.
pub fn stamp_step(page: &mut Page) -> (u64, u64) {
    let mut out = std::mem::take(&mut page.out);
    out.clear();
    for row in page.frame() {
        match page.state.enrich_record_with(row, &page.stamp) {
            Enriched::One(payload, _) => out.push(payload),
            Enriched::Split(parts) => out.extend(parts.into_iter().map(|(payload, _)| payload)),
        }
    }
    page.out = out;
    made(&page.out)
}

/// The stamped rows wrapped as outbound rows for a topic.
pub fn outbound_step(page: &mut Page) -> (u64, u64) {
    let source: Arc<str> = Arc::from(TOPIC);
    let mut out = std::mem::take(&mut page.out);
    out.clear();
    for row in page.frame() {
        let enriched = page.state.enrich_record_with(row, &page.stamp);
        out.extend(
            enriched
                .into_rows(TOPIC, &source, 0, None)
                .map(|row| row.payload),
        );
    }
    page.out = out;
    made(&page.out)
}

/// The outbound rows buffered by the batcher and the batch taken, as one flush takes it.
pub fn batch_step(page: &mut Page) -> (u64, u64) {
    let source: Arc<str> = Arc::from(TOPIC);
    for row in page.frame() {
        let enriched = page.state.enrich_record_with(row, &page.stamp);
        for outbound in enriched.into_rows(TOPIC, &source, 0, None) {
            page.batcher.push(outbound, None);
        }
    }
    let batch = page.batcher.take();
    (batch.bytes as u64, batch.rows.len() as u64)
}

/// Replace the 13 digits after each timestamp key with zeros, so a stamped record compares with a
/// fixture written with none.
pub fn mask_timestamps(record: &[u8]) -> Vec<u8> {
    let mut masked = record.to_vec();
    for key in [
        &b"\"_timestamp_fetcher\":"[..],
        &b"\"_timestamp_received\":"[..],
    ] {
        if let Some(at) = masked.windows(key.len()).position(|window| window == key) {
            let start = at + key.len();
            for byte in masked.iter_mut().skip(start).take(13) {
                *byte = b'0';
            }
        }
    }
    masked
}

/// Check the warm-up step of `arm` made `expected`, record for record, with timestamps masked.
///
/// # Panics
///
/// When it made other records, so the run never counts a wrong result.
pub fn check(arm: &str, out: &[Bytes], expected: &[Vec<u8>]) {
    let same = out.len() == expected.len()
        && out.iter().zip(expected).all(|(made, want)| {
            let made = mask_timestamps(made);
            made == *want || json_eq(&made, want)
        });
    assert!(
        same,
        "{arm}: the warm-up made {} records that differ from the {} expected",
        out.len(),
        expected.len()
    );
}

/// Hold each arm's committed digest to its fixtures: one step's bytes.
///
/// # Panics
///
/// When a fixture change moves an arm's bytes, naming the digest to commit.
#[cfg(test)]
#[allow(
    dead_code,
    reason = "the workload tests call it, and a bench build has none"
)]
pub fn holds_digests(work: &Workload, digests: [u64; 2], b: usize) {
    // A unit test has no config() to hand the counted process its fixtures.
    let corpus = concat!(env!("CARGO_MANIFEST_DIR"), "/benches/instr/fixtures");
    temp_env::with_var("BENCH_FIXTURES", Some(corpus), || {
        for (name, _, _, expect, digest) in ladder(work, "decode", digests) {
            let bytes = total(&records(expect.file(), b), 1);
            assert_eq!(
                bytes, digest,
                "{name}: the fixtures make {bytes} bytes a step, so commit {bytes} in DIGESTS"
            );
        }
    });
}

/// Whether two records are equal as JSON, whatever the order of their keys, which a rewrite that
/// parks values writes differently from the oracle. The masked timestamps read as `0`.
fn json_eq(made: &[u8], want: &[u8]) -> bool {
    let read = |bytes: &[u8]| {
        let text = String::from_utf8_lossy(bytes).replace(":0000000000000", ":0");
        serde_json::from_str::<serde_json::Value>(&text).ok()
    };
    matches!((read(made), read(want)), (Some(made), Some(want)) if made == want)
}

// Project:   dfe-fetcher
// File:      crates/file/src/tail.rs
// Purpose:   The file tail shape: growing files followed by the vendored tailer, lines committed after ack
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The file tail shape.
//!
//! The tailer's own options are surfaced as-is: fingerprinting decides how a
//! rotated file is recognised, `max_line_bytes` bounds one line, and the
//! checkpoint file lives under `data_dir`. A line is committed there only after
//! the batch carrying it is acknowledged.
//!
//! The tailer (behind the `tail` feature) is Vector's `file-source`, vendored
//! under `third-party/`. It runs as one background task per unit for the life
//! of the shape and hands the tick one read pass at a time over a bounded
//! channel, so an unpolled tick stalls the tailer at its send. A tick yields
//! lines until the tailer reports a pass that read nothing since the tick
//! began, or `max_tick_secs` elapse; each line carries
//! `Mark::Line { file_id, end_offset }`, the driver folds those and commits
//! them after the acks, and the NEXT tick hands the committed positions back
//! to the tailer's checkpoint view -- so `checkpoints.json` only ever holds
//! acknowledged offsets and a restart re-reads at most what was in flight.
//! The tailer's own read position runs ahead of that view, so a tick that
//! fails after lines were handed out would leave the next tick starting past
//! them: the shape remembers what each tick handed out and, when the
//! checkpoint handed back does not cover it, restarts the tailer from the
//! view, which re-reads from the acknowledged offsets.

use serde::{Deserialize, Serialize};

use dfe_fetcher_core::error::{Error, Result};

/// Where a freshly discovered file is read from.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ReadFrom {
    /// The first byte.
    #[default]
    Beginning,
    /// The current end; only new lines are read.
    End,
}

/// How a file is recognised across renames.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FingerprintStrategy {
    /// A checksum of the file's first line(s).
    Checksum,
    /// The device and inode.
    DeviceAndInode,
}

/// Fingerprint options.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Fingerprint {
    /// The strategy.
    pub strategy: FingerprintStrategy,
    /// Bytes hashed for the checksum strategy.
    pub bytes: usize,
    /// Leading bytes skipped before hashing.
    pub ignored_header_bytes: usize,
    /// Lines hashed for the checksum strategy.
    pub lines: usize,
}

impl Default for Fingerprint {
    fn default() -> Self {
        Self {
            strategy: FingerprintStrategy::Checksum,
            bytes: 256,
            ignored_header_bytes: 0,
            lines: 1,
        }
    }
}

/// How a tailed line becomes a row.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum TailDecoder {
    /// Each line is one JSON object, passed through as is.
    #[default]
    Ndjson,
    /// Each line is text, wrapped as `{"line": "..."}`.
    Line,
}

/// A tailed set of files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct TailSpec {
    /// Globs of the files to follow. Symbolic links are followed wherever they
    /// lead, as `/var/log/containers` needs.
    pub include: Vec<String>,
    /// Globs excluded from `include`.
    pub exclude: Vec<String>,
    /// Where a new file is read from.
    pub read_from: ReadFrom,
    /// How a line becomes a row.
    pub decoder: TailDecoder,
    /// Longest line accepted; longer lines are dropped with a count.
    pub max_line_bytes: usize,
    /// Minimum interval between glob scans.
    pub glob_minimum_cooldown_ms: u64,
    /// How long a rotated file keeps being read after it disappears from the glob.
    pub rotate_wait_secs: u64,
    /// Longest a tick runs before it ends so its lines can be committed,
    /// even if the files keep growing.
    pub max_tick_secs: u64,
    /// How files are recognised across renames.
    pub fingerprint: Fingerprint,
    /// Directory the checkpoint file lives in; must be on durable storage.
    /// Left empty, dfe-fetcher uses a directory of its own for this unit under
    /// `cursor.directory`.
    pub data_dir: String,
}

impl Default for TailSpec {
    fn default() -> Self {
        Self {
            include: Vec::new(),
            exclude: Vec::new(),
            read_from: ReadFrom::Beginning,
            decoder: TailDecoder::Ndjson,
            max_line_bytes: 102_400,
            glob_minimum_cooldown_ms: 1000,
            rotate_wait_secs: 30,
            max_tick_secs: 30,
            fingerprint: Fingerprint::default(),
            data_dir: String::new(),
        }
    }
}

impl TailSpec {
    /// Reject a tail with nothing to follow, a glob that does not parse, or a
    /// fingerprint that cannot tell files apart. An empty `data_dir` passes:
    /// the host fills in a default before it builds the tail, and
    /// [`FileTail::new`] refuses one it was not given.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] naming the field.
    pub fn validate(&self) -> Result<()> {
        if self.include.iter().all(|p| p.trim().is_empty()) {
            return Err(Error::Config(
                "file tail `include` must name at least one glob".into(),
            ));
        }
        for pattern in self.include.iter().chain(&self.exclude) {
            glob::Pattern::new(pattern)
                .map_err(|e| Error::Config(format!("file tail glob `{pattern}`: {e}")))?;
        }
        if self.max_line_bytes == 0 {
            return Err(Error::Config(
                "file tail `max_line_bytes` must be > 0".into(),
            ));
        }
        if self.max_tick_secs == 0 {
            return Err(Error::Config(
                "file tail `max_tick_secs` must be > 0".into(),
            ));
        }
        if self.fingerprint.strategy == FingerprintStrategy::Checksum
            && (self.fingerprint.bytes == 0 || self.fingerprint.lines == 0)
        {
            return Err(Error::Config(
                "file tail `fingerprint.bytes` and `fingerprint.lines` must be > 0 for checksum"
                    .into(),
            ));
        }
        Ok(())
    }
}

#[cfg(feature = "tail")]
pub use tailer::FileTail;

#[cfg(feature = "tail")]
mod tailer {
    //! The tailer behind the `tail` feature: Vector's `FileServer` driven as
    //! one background task per unit, its passes handed to the tick.

    use std::collections::{HashMap, VecDeque};
    use std::path::PathBuf;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, PoisonError};
    use std::task::{Context, Poll};
    use std::time::Duration;

    use bytes::Bytes;
    use futures::channel::mpsc;
    use futures::future::{BoxFuture, Shared};
    use futures::{FutureExt, Sink, StreamExt};
    use tokio::sync::{Mutex, MutexGuard};
    use tokio::time::Instant;
    use tokio_util::sync::CancellationToken;
    use tracing::{debug, error, info, warn};

    use file_source::file_server::{FileServer, Line};
    use file_source::paths_provider::{Glob, MatchOptions};
    use file_source_common::checkpointer::{Checkpointer, CheckpointsView};
    use file_source_common::{FileFingerprint, FileSourceInternalEvents, Fingerprinter};

    use dfe_fetcher_core::autoparse::{Autoparser, Autoparsers, Lines};
    use dfe_fetcher_core::batch::Lease;
    use dfe_fetcher_core::checkpoint::CheckpointValue;
    use dfe_fetcher_core::error::{Error, Result};
    use dfe_fetcher_core::frame::scan::trim_range;
    use dfe_fetcher_core::frame::wrap_line;
    use dfe_fetcher_core::{Mark, Row, RowStream};

    use super::{FingerprintStrategy, ReadFrom, TailDecoder, TailSpec};
    use crate::FileSource;
    use crate::dump::glob_base;

    /// Bytes the tailer reads from one file per pass (Vector's default).
    ///
    /// SHORTCUT: one pass sits between the tailer and the tick and a pass
    /// carries at most this much per file, so a unit's throughput is bounded
    /// by passes per second x files x 2 KiB. Lift (a larger read per pass and
    /// a deeper channel, both leased the same way) when a tailed file grows
    /// faster than that sustained; nothing in the tick changes.
    const MAX_READ_BYTES: usize = 2048;
    /// Passes the tick may hold ahead of the driver before the tailer parks
    /// at its send.
    const PASS_CAPACITY: usize = 1;

    /// The `u64` a fingerprint travels as in `Mark::Line`: the checksum
    /// itself, or a fixed mix of device and inode. The checksum inverts; a
    /// device/inode id is mapped back only while the process that saw the
    /// file is alive.
    fn id_of(fingerprint: FileFingerprint) -> u64 {
        match fingerprint {
            FileFingerprint::FirstLinesChecksum(sum) => sum,
            FileFingerprint::DevInode(dev, ino) => dev.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ ino,
        }
    }

    /// The id the lines of one generation of a file carry. A file truncated in
    /// place keeps its fingerprint and starts its offsets again, so each
    /// generation needs an id of its own: under one id the driver's fold keeps
    /// the old generation's higher offset and commits it over the new one.
    fn generation_id(fingerprint: FileFingerprint, generation: u32) -> u64 {
        match generation {
            0 => id_of(fingerprint),
            n => id_of(fingerprint) ^ u64::from(n).wrapping_mul(0xD6E8_FEB8_6659_FD93),
        }
    }

    /// One file's generation as this run of the tailer has seen it.
    #[derive(Debug, Clone, Copy, Default)]
    struct Generation {
        number: u32,
        /// The furthest offset handed out in this generation.
        last_end: u64,
    }

    /// The fingerprint and generation behind each id this run handed out,
    /// and each file's current generation.
    #[derive(Debug, Clone, Default)]
    struct Files {
        ids: HashMap<u64, (FileFingerprint, u32)>,
        generations: HashMap<FileFingerprint, Generation>,
    }

    impl Files {
        /// The id for a line of `fingerprint` ending at `end_offset`. An
        /// offset no further than the last one handed out starts a new
        /// generation, and `true` says the file was truncated.
        fn id_for(&mut self, fingerprint: FileFingerprint, end_offset: u64) -> (u64, bool) {
            let generation = self.generations.entry(fingerprint).or_default();
            let truncated = generation.last_end > 0 && end_offset <= generation.last_end;
            if truncated {
                generation.number += 1;
            }
            generation.last_end = end_offset;
            let id = generation_id(fingerprint, generation.number);
            self.ids.insert(id, (fingerprint, generation.number));
            (id, truncated)
        }

        /// Whether `id` is an older generation of its file than the current one.
        fn is_stale(&self, id: u64) -> bool {
            self.ids.get(&id).is_some_and(|(fingerprint, number)| {
                self.generations
                    .get(fingerprint)
                    .is_some_and(|current| current.number > *number)
            })
        }
    }

    /// One read pass as the tailer sent it, its bytes leased until dropped.
    struct Pass {
        at: Instant,
        lines: Vec<Line>,
        bytes: u64,
        lease: Arc<dyn Lease>,
    }

    impl Drop for Pass {
        fn drop(&mut self) {
            self.lease.release(self.bytes);
        }
    }

    /// The tailer's sink: stamps each pass with the time it was sent, leases
    /// its bytes, and forwards it over the bounded channel.
    struct PassSink {
        tx: mpsc::Sender<Pass>,
        lease: Arc<dyn Lease>,
    }

    impl Sink<Vec<Line>> for PassSink {
        type Error = mpsc::SendError;

        fn poll_ready(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::result::Result<(), Self::Error>> {
            Pin::new(&mut self.tx).poll_ready(cx)
        }

        fn start_send(
            mut self: Pin<&mut Self>,
            lines: Vec<Line>,
        ) -> std::result::Result<(), Self::Error> {
            let bytes = lines.iter().map(|l| l.text.len() as u64).sum();
            self.lease.add(bytes);
            let pass = Pass {
                at: Instant::now(),
                lines,
                bytes,
                lease: Arc::clone(&self.lease),
            };
            Pin::new(&mut self.tx).start_send(pass)
        }

        fn poll_flush(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::result::Result<(), Self::Error>> {
            Pin::new(&mut self.tx).poll_flush(cx)
        }

        fn poll_close(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::result::Result<(), Self::Error>> {
            Pin::new(&mut self.tx).poll_close(cx)
        }
    }

    /// How many of a repeating tailer event are logged: the first, then every
    /// thousandth. A log file of over-length lines, or a directory the process
    /// cannot read, would otherwise write one warning per line or per pass.
    const LOG_EVERY: u64 = 1000;

    /// The tailer's event hooks, as log lines tagged with the unit.
    #[derive(Clone)]
    struct Events {
        unit: Arc<str>,
        /// Lines refused for length so far, so the warning is sampled.
        long_lines: Arc<AtomicU64>,
        /// Glob entries that could not be read, likewise.
        unreadable: Arc<AtomicU64>,
    }

    impl FileSourceInternalEvents for Events {
        fn emit_file_added(&self, path: &std::path::Path) {
            info!(unit = %self.unit, path = %path.display(), "file tail: following");
        }
        fn emit_file_resumed(&self, path: &std::path::Path, file_position: u64) {
            info!(unit = %self.unit, path = %path.display(), offset = file_position, "file tail: resumed");
        }
        fn emit_file_watch_error(&self, path: &std::path::Path, error: std::io::Error) {
            warn!(unit = %self.unit, path = %path.display(), %error, "file tail: cannot watch");
        }
        fn emit_file_unwatched(&self, path: &std::path::Path, reached_eof: bool) {
            info!(unit = %self.unit, path = %path.display(), reached_eof, "file tail: stopped following");
        }
        fn emit_file_deleted(&self, path: &std::path::Path) {
            debug!(unit = %self.unit, path = %path.display(), "file tail: deleted");
        }
        fn emit_file_delete_error(&self, path: &std::path::Path, error: std::io::Error) {
            warn!(unit = %self.unit, path = %path.display(), %error, "file tail: cannot delete");
        }
        fn emit_file_fingerprint_read_error(&self, path: &std::path::Path, error: std::io::Error) {
            warn!(unit = %self.unit, path = %path.display(), %error, "file tail: cannot fingerprint");
        }
        fn emit_file_checkpointed(&self, count: usize, duration: Duration) {
            debug!(unit = %self.unit, count, elapsed_ms = duration.as_millis() as u64, "file tail: checkpoints written");
        }
        fn emit_file_checksum_failed(&self, path: &std::path::Path) {
            debug!(unit = %self.unit, path = %path.display(), "file tail: too small to fingerprint yet");
        }
        fn emit_file_checkpoint_write_error(&self, error: std::io::Error) {
            error!(unit = %self.unit, %error, "file tail: checkpoint write failed");
        }
        fn emit_files_open(&self, count: usize) {
            debug!(unit = %self.unit, count, "file tail: files open");
        }
        fn emit_path_globbing_failed(&self, path: &std::path::Path, error: &std::io::Error) {
            if scalo::logger::log_sampled(&self.unreadable, LOG_EVERY) {
                let total = self.unreadable.load(Ordering::Relaxed);
                warn!(unit = %self.unit, path = %path.display(), %error, total, "file tail: glob entry unreadable (1 in 1000 logged)");
            }
        }
        fn emit_file_line_too_long(
            &self,
            _truncated: &bytes::BytesMut,
            configured_limit: usize,
            encountered_size_so_far: usize,
        ) {
            if scalo::logger::log_sampled(&self.long_lines, LOG_EVERY) {
                let total = self.long_lines.load(Ordering::Relaxed);
                warn!(unit = %self.unit, limit = configured_limit, seen = encountered_size_so_far, total, "file tail: line over max_line_bytes dropped (1 in 1000 logged)");
            }
        }
    }

    /// The tailer while it runs.
    struct Running {
        rx: mpsc::Receiver<Pass>,
        view: Arc<CheckpointsView>,
        /// `true` once the tailer ended through its shutdown path.
        task: tokio::task::JoinHandle<bool>,
        /// Stops this run of the tailer without ending the shape. Cancelled
        /// only by [`Running::stop`] and [`FileTail`]'s drop, never by the
        /// shape's `shutdown`: the tailer writes its final checkpoint the
        /// moment it sees this, so it must not see it before `stop_at` has
        /// handed the view the committed positions.
        stop: CancellationToken,
        /// Fingerprints and generations seen this run, by the id their marks carry.
        files: Files,
        /// The furthest offset handed out per file since the last tick whose
        /// checkpoint covered everything handed before it.
        handed: HashMap<u64, u64>,
    }

    impl Running {
        /// Whether every offset handed out is covered by `committed`.
        fn covered_by(&self, committed: &[(u64, u64)]) -> bool {
            self.handed.iter().all(|(id, handed)| {
                committed
                    .iter()
                    .any(|(cid, offset)| cid == id && offset >= handed)
            })
        }

        /// Stop this run on a task of its own, which ends with the tailer's
        /// final checkpoint write joined, and give back its files. The task
        /// outlives a caller that drops the future this returns.
        fn stop(self, unit: Arc<str>) -> Stopping {
            let Self {
                mut rx,
                task,
                stop,
                files,
                ..
            } = self;
            stop.cancel();
            let ended = tokio::spawn(async move {
                // Drained until the tailer ends, never dropped: a send onto a
                // closed channel ends it before it joins its checkpoint
                // writer, and that writer then races the next run's on the
                // same temp file.
                let drain = async { while rx.next().await.is_some() {} };
                let graceful = match tokio::join!(drain, task).1 {
                    Ok(true) => true,
                    Ok(false) => {
                        warn!(unit = %unit, "file tail: the tailer ended outside its shutdown path; its final checkpoint was not written");
                        false
                    }
                    Err(e) => {
                        warn!(unit = %unit, error = %e, "file tail: tailer task ended badly");
                        false
                    }
                };
                Stopped { files, graceful }
            });
            async move { ended.await.unwrap_or_default() }
                .boxed()
                .shared()
        }
    }

    /// What a stopped run leaves: its files, and whether the tailer ended
    /// through its shutdown path (which joins its checkpoint writer).
    #[derive(Debug, Clone, Default)]
    struct Stopped {
        files: Files,
        /// Read only by the test that proves a stop joins the writer.
        #[cfg_attr(not(test), expect(dead_code))]
        graceful: bool,
    }

    /// A run being stopped, resolving once its checkpoint writer is joined.
    type Stopping = Shared<BoxFuture<'static, Stopped>>;

    /// One tail unit over the vendored tailer.
    ///
    /// [`stop`](FileTail::stop) or [`stop_at`](FileTail::stop_at) must be
    /// awaited before the tail is dropped. A drop cancels the tailer but cannot
    /// wait for its checkpoint writer, which may still be writing when a
    /// replacement tailer starts on the same `data_dir`.
    pub struct FileTail {
        spec: TailSpec,
        unit: Arc<str>,
        lease: Arc<dyn Lease>,
        autoparse: Option<Arc<Autoparser>>,
        running: Mutex<Option<Running>>,
        /// Runs being stopped. A tick dropped while its restart stops the old
        /// run leaves it here, and `start` and `stop_at` wait for it so no
        /// old writer is left to race the next one on the same temp file.
        stopping: std::sync::Mutex<Vec<Stopping>>,
        /// Held across the whole of `stop_at`, so two stops never settle and
        /// seed the same checkpoint file at once.
        lifecycle: Mutex<()>,
        /// The files of the last stopped run, while no stop has written the
        /// committed positions for it. A later `stop_at` that has them still can.
        unseeded: std::sync::Mutex<Option<Files>>,
        /// How many stops wrote committed positions for a run left stopping.
        #[cfg(test)]
        stop_seeds: std::sync::atomic::AtomicUsize,
        shutdown: CancellationToken,
    }

    impl std::fmt::Debug for FileTail {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("FileTail")
                .field("unit", &self.unit)
                .field("spec", &self.spec)
                .finish_non_exhaustive()
        }
    }

    impl Drop for FileTail {
        fn drop(&mut self) {
            self.shutdown.cancel();
            if let Some(running) = self.running.get_mut() {
                warn!(unit = %self.unit, "file tail: dropped without stop; its checkpoint writer is not joined");
                running.stop.cancel();
            }
        }
    }

    impl FileTail {
        /// A tail over `spec`, leasing every pass it holds on `lease`. The
        /// tailer starts at the first tick.
        ///
        /// # Errors
        ///
        /// Returns [`Error::Config`] when the spec does not validate or has no
        /// `data_dir` to checkpoint in.
        pub fn new(unit: &str, spec: TailSpec, lease: Arc<dyn Lease>) -> Result<Self> {
            spec.validate()?;
            if spec.data_dir.trim().is_empty() {
                return Err(Error::Config(format!(
                    "file tail `{unit}`: `data_dir` is empty, so there is nowhere to keep the checkpoint file"
                )));
            }
            Ok(Self {
                spec,
                unit: Arc::from(unit),
                lease,
                autoparse: None,
                running: Mutex::new(None),
                stopping: std::sync::Mutex::new(Vec::new()),
                lifecycle: Mutex::new(()),
                unseeded: std::sync::Mutex::new(None),
                #[cfg(test)]
                stop_seeds: std::sync::atomic::AtomicUsize::new(0),
                shutdown: CancellationToken::new(),
            })
        }

        /// Stop the tailer and wait for its final checkpoint write. Terminal:
        /// a later tick reports the tailer as stopped.
        pub async fn stop(&self) {
            self.stop_at(None).await;
        }

        /// [`stop`](Self::stop), first handing the tailer the positions the
        /// driver last committed.
        ///
        /// The tailer's checkpoint view only takes committed positions at the
        /// start of the NEXT tick, so a tailer stopped without them writes a
        /// final checkpoint that leaves out the last acknowledged tick, and a
        /// restart reads those lines again.
        pub async fn stop_at(&self, committed: Option<&CheckpointValue>) {
            // Ends an in-flight tick, which holds `running`, before the wait
            // for the lifecycle lock.
            self.shutdown.cancel();
            let _lifecycle = self.lifecycle.lock().await;
            let lines = match committed_lines(committed) {
                Ok(lines) => lines,
                Err(e) => {
                    warn!(unit = %self.unit, error = %e, "file tail: the committed checkpoint is not a tail's; stopping without it");
                    Vec::new()
                }
            };
            // Registered before the first await that follows, so a caller
            // dropped from here on does not lose the run.
            let running = self.running.lock().await.take().map(|running| {
                self.apply(&running.view, &running.files, &lines);
                self.stop_run(running)
            });
            let stopped = self.settle().await;
            let files = stopped.last().map(|last| last.files.clone());
            let to_seed = {
                let mut unseeded = self.unseeded.lock().unwrap_or_else(PoisonError::into_inner);
                if lines.is_empty() {
                    // Nothing to write now. Keep the mapping for a later stop.
                    if files.is_some() {
                        *unseeded = files;
                    }
                    return;
                }
                if running.is_some() {
                    // `apply` handed the run its final checkpoint's positions.
                    *unseeded = None;
                    return;
                }
                // A run left stopping, or one an earlier stop had no positions
                // for, wrote its final checkpoint without them, and nothing is
                // running to take them.
                files.or_else(|| unseeded.take())
            };
            if let Some(files) = to_seed {
                #[cfg(test)]
                self.stop_seeds.fetch_add(1, Ordering::Relaxed);
                if let Err(e) = self.seed(&lines, &files).await {
                    warn!(unit = %self.unit, error = %e, "file tail: cannot write the committed positions after a stop");
                    *self.unseeded.lock().unwrap_or_else(PoisonError::into_inner) = Some(files);
                }
            }
        }

        /// Stop `running`, recording it so a caller that drops the wait does
        /// not lose it.
        fn stop_run(&self, running: Running) -> Stopping {
            let stopping = running.stop(Arc::clone(&self.unit));
            self.stopping
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(stopping.clone());
            stopping
        }

        /// How many stops wrote committed positions for a run left stopping.
        #[cfg(test)]
        pub(super) fn stop_seeds(&self) -> usize {
            self.stop_seeds.load(Ordering::Relaxed)
        }

        /// How many runs are still being stopped.
        #[cfg(test)]
        pub(super) fn stopping_runs(&self) -> usize {
            self.stopping
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len()
        }

        /// Wait for every run being stopped, and give back what each left.
        async fn settle(&self) -> Vec<Stopped> {
            let pending = self
                .stopping
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            let stopped = futures::future::join_all(pending).await;
            self.stopping
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .retain(|stopping| stopping.peek().is_none());
            stopped
        }

        fn fingerprint_of(&self, files: &Files, id: u64) -> Option<FileFingerprint> {
            files.ids.get(&id).map(|(fingerprint, _)| *fingerprint).or(
                match self.spec.fingerprint.strategy {
                    FingerprintStrategy::Checksum => Some(FileFingerprint::FirstLinesChecksum(id)),
                    FingerprintStrategy::DeviceAndInode => None,
                },
            )
        }

        /// Hand the driver's committed positions to the tailer's view; only
        /// ever forward, only for fingerprints that can be named, and never
        /// for a generation of a file older than the one being read.
        fn apply(&self, view: &CheckpointsView, files: &Files, committed: &[(u64, u64)]) {
            for &(id, offset) in committed {
                if files.is_stale(id) {
                    debug!(unit = %self.unit, id, offset, "file tail: committed offset of a truncated generation");
                    continue;
                }
                let Some(fingerprint) = self.fingerprint_of(files, id) else {
                    debug!(unit = %self.unit, id, offset, "file tail: committed offset for a file this process has not seen");
                    continue;
                };
                if view.get(fingerprint).is_none_or(|have| have < offset) {
                    view.update(fingerprint, offset);
                }
            }
        }

        /// Load the checkpoint file, fold the committed positions in and
        /// persist it. No tailer of this unit may still be writing.
        async fn seed(&self, committed: &[(u64, u64)], files: &Files) -> Result<Checkpointer> {
            let data_dir = PathBuf::from(&self.spec.data_dir);
            tokio::fs::create_dir_all(&data_dir).await.map_err(|e| {
                Error::Cursor(format!(
                    "file tail: cannot create data_dir {}: {e}",
                    data_dir.display()
                ))
            })?;
            let mut checkpointer = Checkpointer::new(&data_dir);
            checkpointer.read_checkpoints(None).await;
            self.apply(&checkpointer.view(), files, committed);
            checkpointer.write_checkpoints().await.map_err(|e| {
                Error::Cursor(format!(
                    "file tail: cannot write checkpoints under {}: {e}",
                    data_dir.display()
                ))
            })?;
            Ok(checkpointer)
        }

        /// Start the tailer: seed its checkpoint file, then run.
        async fn start(&self, committed: &[(u64, u64)]) -> Result<Running> {
            if self.shutdown.is_cancelled() {
                return Err(Error::Source(format!(
                    "file tail `{}`: the tailer was stopped",
                    self.unit
                )));
            }
            self.settle().await;
            let files = Files::default();
            let checkpointer = self.seed(committed, &files).await?;
            let view = checkpointer.view();
            let data_dir = PathBuf::from(&self.spec.data_dir);

            let emitter = Events {
                unit: Arc::clone(&self.unit),
                long_lines: Arc::new(AtomicU64::new(0)),
                unreadable: Arc::new(AtomicU64::new(0)),
            };
            let include: Vec<PathBuf> = self.spec.include.iter().map(PathBuf::from).collect();
            let exclude: Vec<PathBuf> = self.spec.exclude.iter().map(PathBuf::from).collect();
            let paths = Glob::new(&include, &exclude, MatchOptions::default(), emitter.clone())
                .ok_or_else(|| {
                    Error::Config("file tail: include/exclude globs do not parse".into())
                })?;
            let strategy = match self.spec.fingerprint.strategy {
                FingerprintStrategy::Checksum => {
                    file_source_common::FingerprintStrategy::FirstLinesChecksum {
                        ignored_header_bytes: self.spec.fingerprint.ignored_header_bytes,
                        lines: self.spec.fingerprint.lines,
                    }
                }
                FingerprintStrategy::DeviceAndInode => {
                    file_source_common::FingerprintStrategy::DevInode
                }
            };
            let server = FileServer {
                paths_provider: paths,
                max_read_bytes: MAX_READ_BYTES,
                ignore_checkpoints: false,
                read_from: match self.spec.read_from {
                    ReadFrom::Beginning => file_source_common::ReadFrom::Beginning,
                    ReadFrom::End => file_source_common::ReadFrom::End,
                },
                ignore_before: None,
                max_line_bytes: self.spec.max_line_bytes,
                line_delimiter: Bytes::from_static(b"\n"),
                data_dir,
                glob_minimum_cooldown: Duration::from_millis(self.spec.glob_minimum_cooldown_ms),
                fingerprinter: Fingerprinter::new(strategy, self.spec.fingerprint.bytes, true),
                oldest_first: false,
                remove_after: None,
                emitter,
                rotate_wait: Duration::from_secs(self.spec.rotate_wait_secs),
            };
            let (tx, rx) = mpsc::channel::<Pass>(PASS_CAPACITY);
            let sink = PassSink {
                tx,
                lease: Arc::clone(&self.lease),
            };
            let stop = CancellationToken::new();
            let stop_reading = stop.clone().cancelled_owned().boxed();
            let stop_writer = stop.clone().cancelled_owned().boxed();
            let unit = Arc::clone(&self.unit);
            let task = tokio::spawn(async move {
                match server
                    .run(sink, stop_reading, stop_writer, checkpointer)
                    .await
                {
                    Ok(_) => {
                        info!(unit = %unit, "file tail: tailer stopped");
                        true
                    }
                    Err(e) => {
                        warn!(unit = %unit, error = %e, "file tail: tailer ended; the tick side went away");
                        false
                    }
                }
            });
            info!(unit = %self.unit, include = ?self.spec.include, "file tail: tailer started");
            Ok(Running {
                rx,
                view,
                task,
                stop,
                files,
                handed: HashMap::new(),
            })
        }

        /// The tailer for this tick: the running one when the checkpoint
        /// handed back covers everything it handed out, else a fresh one
        /// started from the committed offsets, so lines a failed tick handed
        /// out are read again.
        async fn resume(
            &self,
            guard: &mut MutexGuard<'_, Option<Running>>,
            committed: &[(u64, u64)],
        ) -> Result<()> {
            if let Some(running) = guard.as_mut() {
                if running.covered_by(committed) {
                    self.apply(&running.view, &running.files, committed);
                    running.handed.clear();
                    return Ok(());
                }
                warn!(
                    unit = %self.unit,
                    files = running.handed.len(),
                    "file tail: the last tick handed out lines its checkpoint does not cover; restarting the tailer from the committed offsets"
                );
                if let Some(running) = guard.take() {
                    self.stop_run(running).await;
                }
            }
            **guard = Some(self.start(committed).await?);
            Ok(())
        }

        /// Parse each line with `autoparse`'s parser for this tail's decoder.
        #[must_use]
        pub fn autoparsed(mut self, autoparse: &Autoparsers) -> Self {
            let lines = match self.spec.decoder {
                TailDecoder::Ndjson => Lines::Ndjson,
                TailDecoder::Line => Lines::Text,
            };
            self.autoparse = autoparse.of(lines).cloned();
            self
        }

        /// A line as a row: its fields when autoparse takes it, else trimmed
        /// NDJSON or wrapped text. A blank line is no row.
        fn decode(&self, text: &Bytes) -> Option<Bytes> {
            let (start, end) = trim_range(text);
            if start == end {
                return None;
            }
            if let Some(row) = self
                .autoparse
                .as_ref()
                .and_then(|parser| parser.parse(&text[start..end]))
            {
                return Some(row);
            }
            Some(match self.spec.decoder {
                TailDecoder::Ndjson => text.slice(start..end),
                TailDecoder::Line => wrap_line(&text[start..end]),
            })
        }
    }

    /// The committed positions, if the checkpoint is a file tail's.
    fn committed_lines(checkpoint: Option<&CheckpointValue>) -> Result<Vec<(u64, u64)>> {
        match checkpoint {
            None => Ok(Vec::new()),
            Some(CheckpointValue::Lines(files)) => Ok(files.clone()),
            Some(other) => Err(Error::Cursor(format!(
                "file tail has a {} checkpoint where line offsets were expected",
                match other {
                    CheckpointValue::Keyset(_) => "keyset",
                    CheckpointValue::Item { .. } => "file marker",
                    CheckpointValue::Lines(_) => "line",
                }
            ))),
        }
    }

    /// One tick's state: the running tailer (locked for the tick), the pass
    /// being drained, and the clock that bounds the tick.
    struct Tick<'a> {
        tail: &'a FileTail,
        guard: MutexGuard<'a, Option<Running>>,
        started: Instant,
        deadline: Instant,
        pending: VecDeque<Row>,
        current: Option<Pass>,
        done: bool,
    }

    impl Tick<'_> {
        async fn next(&mut self) -> Option<Result<Row>> {
            loop {
                if let Some(row) = self.pending.pop_front() {
                    if self.pending.is_empty() {
                        self.current = None;
                    }
                    return Some(Ok(row));
                }
                if self.done {
                    return None;
                }
                if Instant::now() >= self.deadline {
                    debug!(unit = %self.tail.unit, "file tail: tick ended at max_tick_secs");
                    self.done = true;
                    return None;
                }
                let Some(running) = self.guard.as_mut() else {
                    self.done = true;
                    return Some(Err(Error::Source(
                        "file tail: the tailer is not running".into(),
                    )));
                };
                let next = tokio::select! {
                    biased;
                    () = self.tail.shutdown.cancelled() => {
                        self.done = true;
                        return None;
                    }
                    pass = running.rx.next() => pass,
                    () = tokio::time::sleep_until(self.deadline) => continue,
                };
                let Some(mut pass) = next else {
                    self.done = true;
                    *self.guard = None;
                    return Some(Err(Error::Source(format!(
                        "file tail `{}`: the tailer stopped; it restarts at the next tick",
                        self.tail.unit
                    ))));
                };
                if pass.lines.is_empty() {
                    if pass.at >= self.started {
                        self.done = true;
                        return None;
                    }
                    continue;
                }
                for line in pass.lines.drain(..) {
                    let (id, truncated) = running.files.id_for(line.file_id, line.end_offset);
                    if truncated {
                        // The tailer reads the new generation from its first
                        // byte, so a restart must too until it is committed.
                        info!(unit = %self.tail.unit, "file tail: a file was truncated in place; reading it again from its start");
                        running.view.update(line.file_id, 0);
                    }
                    if let Some(payload) = self.tail.decode(&line.text) {
                        // Without a position here, a restart under `read_from: end` skips lines whose delivery failed.
                        if running.view.get(line.file_id).is_none() {
                            running.view.update(line.file_id, line.start_offset);
                        }
                        running
                            .handed
                            .entry(id)
                            .and_modify(|offset| *offset = (*offset).max(line.end_offset))
                            .or_insert(line.end_offset);
                        self.pending.push_back(Row {
                            payload,
                            mark: Some(Mark::Line {
                                file_id: id,
                                end_offset: line.end_offset,
                            }),
                        });
                    }
                }
                if !self.pending.is_empty() {
                    self.current = Some(pass);
                }
            }
        }
    }

    impl FileSource for FileTail {
        fn rows<'a>(&'a self, checkpoint: Option<&'a CheckpointValue>) -> RowStream<'a> {
            let committed = match committed_lines(checkpoint) {
                Ok(c) => c,
                Err(e) => return futures::stream::once(async move { Err(e) }).boxed(),
            };
            let open = async move {
                let mut guard = self.running.lock().await;
                self.resume(&mut guard, &committed).await?;
                let started = Instant::now();
                Ok::<_, Error>(Tick {
                    tail: self,
                    guard,
                    started,
                    deadline: started + Duration::from_secs(self.spec.max_tick_secs),
                    pending: VecDeque::new(),
                    current: None,
                    done: false,
                })
            };
            futures::stream::once(open)
                .map(|tick| match tick {
                    Ok(tick) => futures::stream::unfold(tick, |mut t| async move {
                        t.next().await.map(|row| (row, t))
                    })
                    .boxed(),
                    Err(e) => futures::stream::once(async move { Err(e) }).boxed(),
                })
                .flatten()
                .boxed()
        }

        fn probe(&self) -> BoxFuture<'_, Result<()>> {
            async move {
                let data_dir = PathBuf::from(&self.spec.data_dir);
                tokio::fs::create_dir_all(&data_dir).await.map_err(|e| {
                    Error::Cursor(format!(
                        "file tail: cannot create data_dir {}: {e}",
                        data_dir.display()
                    ))
                })?;
                for pattern in &self.spec.include {
                    let base = glob_base(pattern);
                    if !base.is_dir() {
                        return Err(Error::Source(format!(
                            "file tail: base directory of `{pattern}` does not exist"
                        )));
                    }
                }
                Ok(())
            }
            .boxed()
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use dfe_fetcher_core::batch::NoLease;

        /// A tailer stopped mid-read, while its file grows and its passes are
        /// drained, still ends through its shutdown path, which joins its
        /// checkpoint writer, so no write of the old run is left to race the
        /// next run's on the same temp file.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_stopped_tailer_always_joins_its_checkpoint_writer() {
            use std::io::Write as _;
            use std::sync::atomic::AtomicBool;

            let dir = tempfile::TempDir::new().unwrap();
            std::fs::create_dir_all(dir.path().join("logs")).unwrap();
            let log = dir.path().join("logs").join("app.log");
            std::fs::write(&log, "{\"n\":0}\n").unwrap();
            let spec = TailSpec {
                include: vec![format!("{}/logs/*.log", dir.path().display())],
                data_dir: dir.path().join("state").display().to_string(),
                glob_minimum_cooldown_ms: 1,
                rotate_wait_secs: 1,
                max_tick_secs: 5,
                ..TailSpec::default()
            };
            let tail = FileTail::new("logs", spec, Arc::new(NoLease)).unwrap();
            // The file keeps growing, so the tailer has a read to be in the middle of.
            let growing = Arc::new(AtomicBool::new(true));
            let appender = {
                let growing = Arc::clone(&growing);
                std::thread::spawn(move || {
                    let mut f = std::fs::OpenOptions::new().append(true).open(log).unwrap();
                    while growing.load(Ordering::Relaxed) {
                        writeln!(f, "{{\"n\":1}}").unwrap();
                        std::thread::sleep(Duration::from_micros(200));
                    }
                })
            };

            let mut ended = Vec::new();
            for offset in 0..50 {
                let mut running = tail.start(&[]).await.expect("the tailer starts");
                // A moved offset gives the run's checkpoint writer something to write.
                tail.apply(&running.view, &running.files, &[(1, offset)]);
                let drained = tokio::time::Instant::now() + Duration::from_millis(5);
                while tokio::time::timeout_at(drained, running.rx.next())
                    .await
                    .is_ok_and(|pass| pass.is_some())
                {}
                ended.push(running.stop(Arc::clone(&tail.unit)).await.graceful);
            }
            growing.store(false, Ordering::Relaxed);
            appender.join().unwrap();

            assert!(
                ended.iter().all(|graceful| *graceful),
                "a tailer ended on a failed send, before joining its checkpoint writer: {ended:?}"
            );
        }

        /// Each stop here ends only once every other one is being waited on.
        #[tokio::test]
        async fn every_run_left_stopping_is_waited_on_at_once() {
            const RUNS: usize = 100;
            let dir = tempfile::TempDir::new().unwrap();
            let spec = TailSpec {
                include: vec![format!("{}/*.log", dir.path().display())],
                data_dir: dir.path().join("state").display().to_string(),
                ..TailSpec::default()
            };
            let tail = FileTail::new("logs", spec, Arc::new(NoLease)).unwrap();
            let all = Arc::new(tokio::sync::Barrier::new(RUNS));
            for _ in 0..RUNS {
                let all = Arc::clone(&all);
                let stopping = async move {
                    all.wait().await;
                    Stopped::default()
                };
                tail.stopping
                    .lock()
                    .unwrap()
                    .push(stopping.boxed().shared());
            }

            let stopped = tokio::time::timeout(Duration::from_secs(5), tail.settle())
                .await
                .expect("a stop waited behind another");
            assert_eq!(stopped.len(), RUNS);
            assert_eq!(tail.stopping_runs(), 0);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tail_needs_globs_and_a_usable_fingerprint_and_leaves_data_dir_to_the_host() {
        assert!(TailSpec::default().validate().is_err());
        let spec: TailSpec = serde_json::from_str(
            r#"{"include": ["/var/log/app/*.log"], "data_dir": "/var/lib/dfe/tail"}"#,
        )
        .unwrap();
        spec.validate().unwrap();
        assert_eq!(spec.fingerprint.bytes, 256);
        assert_eq!(spec.decoder, TailDecoder::Ndjson);
        assert_eq!(spec.max_tick_secs, 30);
        let mut zero = spec.clone();
        zero.fingerprint.bytes = 0;
        assert!(zero.validate().is_err());
        let mut no_dir = spec.clone();
        no_dir.data_dir.clear();
        no_dir
            .validate()
            .expect("an empty data_dir is the host's to fill");
        let mut bad_glob = spec.clone();
        bad_glob.exclude.push("[".into());
        assert!(
            bad_glob
                .validate()
                .unwrap_err()
                .to_string()
                .contains("glob `[`")
        );
        let mut no_tick = spec;
        no_tick.max_tick_secs = 0;
        assert!(no_tick.validate().is_err());
    }
}

#[cfg(all(test, feature = "tail"))]
mod tailer_tests {
    use super::*;
    use dfe_fetcher_core::batch::{Lease, NoLease};
    use dfe_fetcher_core::checkpoint::{Checkpoint, CheckpointValue};
    use dfe_fetcher_core::{Mark, Row};
    use futures::StreamExt;
    use std::io::Write as _;
    use std::sync::Arc;

    use crate::FileSource;

    fn no_lease() -> Arc<dyn Lease> {
        Arc::new(NoLease)
    }

    fn spec(dir: &tempfile::TempDir) -> TailSpec {
        TailSpec {
            include: vec![format!("{}/logs/*.log", dir.path().display())],
            data_dir: dir.path().join("state").display().to_string(),
            glob_minimum_cooldown_ms: 50,
            rotate_wait_secs: 1,
            max_tick_secs: 5,
            ..TailSpec::default()
        }
    }

    #[test]
    fn a_tail_without_a_data_dir_is_not_built() {
        let dir = tempfile::TempDir::new().unwrap();
        for blank in ["", "  "] {
            let err = FileTail::new(
                "logs",
                TailSpec {
                    data_dir: blank.into(),
                    ..spec(&dir)
                },
                no_lease(),
            )
            .unwrap_err()
            .to_string();
            assert!(
                err.contains("file tail `logs`: `data_dir` is empty"),
                "{err}"
            );
        }
    }

    fn append(path: &std::path::Path, lines: &[&str]) {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        for line in lines {
            writeln!(f, "{line}").unwrap();
        }
        f.flush().unwrap();
    }

    /// One tick: its rows, and the checkpoint the driver would commit.
    async fn tick(
        tail: &FileTail,
        cp: Option<&CheckpointValue>,
    ) -> (Vec<Row>, Option<CheckpointValue>) {
        let rows: Vec<Row> = tail.rows(cp).map(|r| r.expect("tick row")).collect().await;
        let mut folded = Checkpoint::new("k");
        for row in &rows {
            folded.fold(row.mark.clone().expect("a tail row carries its mark"));
        }
        (rows, folded.value().cloned())
    }

    /// Tick until the read from `cp` yields `want` rows.
    ///
    /// A pass is stamped when the tailer sends it, after its read, so a pass
    /// read just before an append can end the next tick with nothing. A new
    /// file also waits for the next glob after `glob_minimum_cooldown_ms`.
    /// Each tick is a complete read from `cp` rather than a continuation, so
    /// the tick that sees the appended lines sees all of them and nothing is
    /// counted twice.
    async fn tick_until(
        tail: &FileTail,
        cp: Option<&CheckpointValue>,
        want: usize,
    ) -> (Vec<Row>, Option<CheckpointValue>) {
        for _ in 0..100 {
            let got = tick(tail, cp).await;
            if got.0.len() >= want {
                return got;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        panic!("the tailer never yielded {want} row(s) from this checkpoint");
    }

    fn texts(rows: &[Row]) -> Vec<String> {
        rows.iter()
            .map(|r| String::from_utf8(r.payload.to_vec()).unwrap())
            .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn appended_lines_arrive_in_order_with_their_offsets_and_a_tick_ends_when_caught_up() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::create_dir_all(dir.path().join("logs")).unwrap();
        let log = dir.path().join("logs").join("app.log");
        append(&log, &["{\"n\":1}", "{\"n\":2}"]);
        let tail = FileTail::new("logs", spec(&dir), no_lease()).unwrap();

        let (rows, cp) = tick(&tail, None).await;
        assert_eq!(texts(&rows), ["{\"n\":1}", "{\"n\":2}"]);
        let Some(Mark::Line {
            file_id,
            end_offset,
        }) = rows[1].mark.clone()
        else {
            panic!("line mark");
        };
        assert_eq!(end_offset, 16, "byte offset just past the second line");
        assert_eq!(cp, Some(CheckpointValue::Lines(vec![(file_id, 16)])));

        append(&log, &["{\"n\":3}"]);
        let (rows, cp2) = tick_until(&tail, cp.as_ref(), 1).await;
        assert_eq!(texts(&rows), ["{\"n\":3}"], "only the new line");
        assert_eq!(cp2, Some(CheckpointValue::Lines(vec![(file_id, 24)])));

        let (rows, cp3) = tick(&tail, cp2.as_ref()).await;
        assert!(rows.is_empty(), "nothing new");
        assert!(cp3.is_none());
        tail.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rotated_file_is_read_to_its_end_and_the_new_file_from_its_start() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::create_dir_all(dir.path().join("logs")).unwrap();
        let log = dir.path().join("logs").join("app.log");
        append(&log, &["{\"n\":1}"]);
        let tail = FileTail::new("logs", spec(&dir), no_lease()).unwrap();
        let (rows, cp) = tick(&tail, None).await;
        assert_eq!(texts(&rows), ["{\"n\":1}"]);

        // Rotate: rename the live file away (still matched by nothing), append
        // to the renamed one (the tailer keeps its handle), start a new file.
        append(&log, &["{\"n\":2}"]);
        std::fs::rename(&log, dir.path().join("logs").join("app.log.1")).unwrap();
        append(&dir.path().join("logs").join("app.log.1"), &["{\"n\":3}"]);
        append(&log, &["{\"m\":1}"]);
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        let (rows, cp2) = tick(&tail, cp.as_ref()).await;
        let mut got = texts(&rows);
        got.sort();
        assert_eq!(got, ["{\"m\":1}", "{\"n\":2}", "{\"n\":3}"]);
        let Some(CheckpointValue::Lines(files)) = cp2 else {
            panic!("line checkpoint");
        };
        assert_eq!(files.len(), 2, "two fingerprints: {files:?}");
        tail.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_truncated_and_rewritten_file_is_read_from_its_new_start() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::create_dir_all(dir.path().join("logs")).unwrap();
        let log = dir.path().join("logs").join("app.log");
        append(&log, &["{\"gen\":1,\"n\":1}", "{\"gen\":1,\"n\":2}"]);
        let tail = FileTail::new("logs", spec(&dir), no_lease()).unwrap();
        let (rows, cp) = tick(&tail, None).await;
        assert_eq!(rows.len(), 2);

        std::fs::write(&log, "{\"gen\":2,\"n\":1}\n").unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let (rows, cp2) = tick(&tail, cp.as_ref()).await;
        assert_eq!(
            texts(&rows),
            ["{\"gen\":2,\"n\":1}"],
            "a new first line is a new file"
        );
        let Some(CheckpointValue::Lines(files)) = cp2 else {
            panic!("line checkpoint");
        };
        assert_eq!(files[0].1, 16, "offset just past the rewritten first line");
        tail.stop().await;
    }

    /// A glob that reaches a file through a directory whose name is not UTF-8
    /// is read like any other. The release profile aborts on a panic, so the
    /// vendored tailer must not convert such a path with `expect` or `unwrap`.
    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_path_that_is_not_utf8_is_tailed_and_does_not_end_the_process() {
        use std::os::unix::ffi::OsStrExt;

        for with_exclude in [false, true] {
            let dir = tempfile::TempDir::new().unwrap();
            let logs = dir.path().join("logs");
            let odd = logs.join(std::ffi::OsStr::from_bytes(b"host-\xff"));
            std::fs::create_dir_all(&odd).unwrap();
            append(&odd.join("app.log"), &["{\"n\":1}"]);
            let mut s = spec(&dir);
            s.include = vec![format!("{}/**/app.log", logs.display())];
            if with_exclude {
                s.exclude = vec![format!("{}/**/*.tmp", logs.display())];
            }
            let tail = FileTail::new("logs", s, no_lease()).unwrap();
            let (rows, _) = tick_until(&tail, None, 1).await;
            assert_eq!(texts(&rows), ["{\"n\":1}"], "exclude={with_exclude}");
            tail.stop().await;
        }
    }

    /// Truncate a file in place, keeping its inode, and write `lines`.
    fn truncate_and_write(path: &std::path::Path, lines: &[&str]) {
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(path)
            .unwrap();
        for line in lines {
            writeln!(f, "{line}").unwrap();
        }
        f.flush().unwrap();
    }

    /// A copy-truncate rotation that leaves the fingerprint as it was -- the
    /// same inode, or the same first line under the checksum -- is a new
    /// generation of the file: it is read from its first byte, while the
    /// tailer runs and across a restart from a checkpoint past its new end.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_file_truncated_under_the_same_fingerprint_is_read_from_its_new_start() {
        const OLD: [&str; 3] = [
            r#"{"h":1}"#,
            r#"{"n":1,"pad":"xxxxxxxx"}"#,
            r#"{"n":2,"pad":"xxxxxxxx"}"#,
        ];
        const NEW: [&str; 2] = [r#"{"h":1}"#, r#"{"n":9}"#];
        for strategy in [
            FingerprintStrategy::Checksum,
            FingerprintStrategy::DeviceAndInode,
        ] {
            for restart in [false, true] {
                let dir = tempfile::TempDir::new().unwrap();
                std::fs::create_dir_all(dir.path().join("logs")).unwrap();
                let log = dir.path().join("logs").join("app.log");
                append(&log, &OLD);
                let mut s = spec(&dir);
                s.fingerprint.strategy = strategy;
                let tail = FileTail::new("logs", s.clone(), no_lease()).unwrap();
                let (rows, cp) = tick(&tail, None).await;
                assert_eq!(rows.len(), 3, "{strategy:?}");

                let tail = if restart {
                    tail.stop_at(cp.as_ref()).await;
                    truncate_and_write(&log, &NEW);
                    FileTail::new("logs", s, no_lease()).unwrap()
                } else {
                    truncate_and_write(&log, &NEW);
                    tail
                };
                let (rows, cp) = tick_until(&tail, cp.as_ref(), 2).await;
                assert_eq!(texts(&rows), NEW, "{strategy:?} restart={restart}");
                assert_eq!(
                    cp,
                    rows[1].mark.clone().map(|m| match m {
                        Mark::Line {
                            file_id,
                            end_offset,
                        } => {
                            CheckpointValue::Lines(vec![(file_id, end_offset)])
                        }
                        other => panic!("{other:?}"),
                    }),
                    "the checkpoint is the new generation's offset"
                );
                append(&log, &[r#"{"n":10}"#]);
                let (rows, _) = tick_until(&tail, cp.as_ref(), 1).await;
                assert_eq!(
                    texts(&rows),
                    [r#"{"n":10}"#],
                    "{strategy:?} restart={restart}: only the appended line"
                );
                tail.stop().await;
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restart_resumes_from_the_committed_offset_not_the_read_one() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::create_dir_all(dir.path().join("logs")).unwrap();
        let log = dir.path().join("logs").join("app.log");
        append(&log, &["{\"n\":1}", "{\"n\":2}"]);
        let tail = FileTail::new("logs", spec(&dir), no_lease()).unwrap();
        let (rows, committed) = tick(&tail, None).await;
        assert_eq!(rows.len(), 2);
        // A second tick reads a line the driver never acknowledges (the tick
        // is lost: no checkpoint handed back).
        append(&log, &["{\"n\":3}"]);
        let (rows, _lost) = tick_until(&tail, committed.as_ref(), 1).await;
        assert_eq!(texts(&rows), ["{\"n\":3}"]);
        tail.stop().await;

        // Restart: the tailer's own file holds only acknowledged offsets, and
        // the driver hands the last committed checkpoint to the first tick.
        let again = FileTail::new("logs", spec(&dir), no_lease()).unwrap();
        append(&log, &["{\"n\":4}"]);
        let (rows, cp) = tick_until(&again, committed.as_ref(), 2).await;
        assert_eq!(
            texts(&rows),
            ["{\"n\":3}", "{\"n\":4}"],
            "the unacknowledged line is read again, the acknowledged ones are not"
        );
        let (rows, _) = tick(&again, cp.as_ref()).await;
        assert_eq!(rows, [] as [dfe_fetcher_core::Row; 0]);
        again.stop().await;

        // The checkpoint file is the tailer's own format.
        let state =
            std::fs::read_to_string(dir.path().join("state").join("checkpoints.json")).unwrap();
        assert!(state.contains("\"version\":\"1\""), "{state}");
    }

    /// The final checkpoint of a stopped tailer holds the last acknowledged
    /// tick. The tailer only takes committed positions at the start of the
    /// next tick, so a stop that is not handed them writes a checkpoint
    /// without the lines the last tick delivered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stopped_tailer_writes_the_last_committed_tick_to_its_final_checkpoint() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::create_dir_all(dir.path().join("logs")).unwrap();
        append(
            &dir.path().join("logs").join("app.log"),
            &["{\"n\":1}", "{\"n\":2}"],
        );
        let state = dir.path().join("state").join("checkpoints.json");

        let tail = FileTail::new("logs", spec(&dir), no_lease()).unwrap();
        let (rows, committed) = tick(&tail, None).await;
        assert_eq!(rows.len(), 2);
        tail.stop().await;
        let without = std::fs::read_to_string(&state).unwrap();
        assert!(
            !without.contains("\"position\":16"),
            "a stop given no committed positions already holds the tick: {without}"
        );

        let tail = FileTail::new("logs", spec(&dir), no_lease()).unwrap();
        let (rows, committed_again) = tick(&tail, None).await;
        assert_eq!(rows.len(), 2);
        assert_eq!(committed, committed_again);
        tail.stop_at(committed.as_ref()).await;
        let with = std::fs::read_to_string(&state).unwrap();
        assert!(with.contains("\"position\":16"), "{with}");
    }

    /// A tick the driver drops while its restart is stopping the old run
    /// (the shutdown `select!` abandons the row stream) leaves that run to
    /// finish on its own. `stop_at` still waits for it, joins its checkpoint
    /// writer and writes the committed positions.
    #[tokio::test(flavor = "current_thread")]
    async fn a_restart_dropped_mid_stop_still_leaves_the_committed_checkpoint() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::create_dir_all(dir.path().join("logs")).unwrap();
        append(
            &dir.path().join("logs").join("app.log"),
            &["{\"n\":1}", "{\"n\":2}"],
        );
        let tail = FileTail::new("logs", spec(&dir), no_lease()).unwrap();
        let (rows, committed) = tick(&tail, None).await;
        assert_eq!(rows.len(), 2);

        // No checkpoint handed back, so the lines of the first tick are
        // uncovered and the tick restarts the tailer. One poll runs it as far
        // as the pending stop of the old run, and the drop abandons it there.
        let mut stream = tail.rows(None);
        assert!(futures::poll!(stream.next()).is_pending());
        drop(stream);

        tail.stop_at(committed.as_ref()).await;
        let state_dir = dir.path().join("state");
        let state = std::fs::read_to_string(state_dir.join("checkpoints.json")).unwrap();
        assert!(state.contains("\"position\":16"), "{state}");
        assert!(!state_dir.join("checkpoints.new.json").exists());
        assert_eq!(tail.stopping_runs(), 0, "a run is still stopping");
    }

    /// Two stops at once (a dropped scheduler task's and an explicit one)
    /// leave one valid checkpoint file with the committed positions and no
    /// writer behind them.
    #[tokio::test(flavor = "current_thread")]
    async fn two_concurrent_stops_write_one_valid_checkpoint() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::create_dir_all(dir.path().join("logs")).unwrap();
        append(
            &dir.path().join("logs").join("app.log"),
            &["{\"n\":1}", "{\"n\":2}"],
        );
        let tail = FileTail::new("logs", spec(&dir), no_lease()).unwrap();
        let (rows, committed) = tick(&tail, None).await;
        assert_eq!(rows.len(), 2);
        let mut stream = tail.rows(None);
        assert!(futures::poll!(stream.next()).is_pending());
        drop(stream);

        tokio::join!(
            tail.stop_at(committed.as_ref()),
            tail.stop_at(committed.as_ref())
        );
        let state_dir = dir.path().join("state");
        let state = std::fs::read_to_string(state_dir.join("checkpoints.json")).unwrap();
        assert!(state.contains("\"position\":16"), "{state}");
        assert!(!state_dir.join("checkpoints.new.json").exists());
        assert_eq!(tail.stopping_runs(), 0, "a run is still stopping");
        assert_eq!(tail.stop_seeds(), 1, "one stop takes the stopped run");
    }

    /// A stop that could not load the committed checkpoint leaves a final
    /// checkpoint without it. A later stop that can still writes it.
    #[tokio::test(flavor = "current_thread")]
    async fn a_later_stop_writes_the_positions_an_earlier_stop_did_not_have() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::create_dir_all(dir.path().join("logs")).unwrap();
        append(
            &dir.path().join("logs").join("app.log"),
            &["{\"n\":1}", "{\"n\":2}"],
        );
        let tail = FileTail::new("logs", spec(&dir), no_lease()).unwrap();
        let (rows, committed) = tick(&tail, None).await;
        assert_eq!(rows.len(), 2);

        tail.stop_at(None).await;
        let state = dir.path().join("state").join("checkpoints.json");
        let without = std::fs::read_to_string(&state).unwrap();
        assert!(!without.contains("\"position\":16"), "{without}");

        tail.stop_at(committed.as_ref()).await;
        let with = std::fs::read_to_string(&state).unwrap();
        assert!(with.contains("\"position\":16"), "{with}");
        assert_eq!(tail.stopping_runs(), 0, "a run is still stopping");
    }

    /// A tick whose lines the driver never commits (a failed flush) is
    /// followed, on the SAME tailer, by a tick handed the older checkpoint:
    /// the lines of the failed tick come again, with whatever was appended
    /// since, and nothing is skipped.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_tick_is_re_read_by_the_next_tick_on_the_same_tailer() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::create_dir_all(dir.path().join("logs")).unwrap();
        let log = dir.path().join("logs").join("app.log");
        append(&log, &["{\"n\":1}", "{\"n\":2}"]);
        let tail = FileTail::new("logs", spec(&dir), no_lease()).unwrap();
        let (rows, committed) = tick(&tail, None).await;
        assert_eq!(rows.len(), 2);

        append(&log, &["{\"n\":3}"]);
        let (rows, _lost) = tick_until(&tail, committed.as_ref(), 1).await;
        assert_eq!(texts(&rows), ["{\"n\":3}"], "handed out, never committed");

        append(&log, &["{\"n\":4}"]);
        let (rows, cp) = tick_until(&tail, committed.as_ref(), 2).await;
        assert_eq!(
            texts(&rows),
            ["{\"n\":3}", "{\"n\":4}"],
            "the failed tick's line comes again, then the new one"
        );
        let (rows, _) = tick(&tail, cp.as_ref()).await;
        assert!(rows.is_empty(), "once committed, nothing is re-read");
        tail.stop().await;
    }

    /// With `read_from: end`, a file that appears while the tail runs is read
    /// from its start, and its first lines come again when the tick that handed
    /// them out was never committed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_new_files_first_lines_come_again_when_the_tail_reads_from_the_end() {
        let dir = tempfile::TempDir::new().unwrap();
        let logs = dir.path().join("logs");
        std::fs::create_dir_all(&logs).unwrap();
        append(&logs.join("old.log"), &["{\"old\":1}"]);
        let from_end = TailSpec {
            read_from: ReadFrom::End,
            ..spec(&dir)
        };
        let tail = FileTail::new("logs", from_end.clone(), no_lease()).unwrap();
        let (rows, _) = tick(&tail, None).await;
        assert!(rows.is_empty(), "the lines already there are passed over");

        append(&logs.join("new.log"), &["{\"n\":1}", "{\"n\":2}"]);
        let (rows, _lost) = tick_until(&tail, None, 2).await;
        assert_eq!(texts(&rows), ["{\"n\":1}", "{\"n\":2}"]);
        let (rows, _lost) = tick(&tail, None).await;
        assert_eq!(
            texts(&rows),
            ["{\"n\":1}", "{\"n\":2}"],
            "handed out, never committed"
        );

        tail.stop().await;
        let restarted = FileTail::new("logs", from_end, no_lease()).unwrap();
        let (rows, cp) = tick(&restarted, None).await;
        assert_eq!(texts(&rows), ["{\"n\":1}", "{\"n\":2}"], "after a restart");
        let (rows, _) = tick(&restarted, cp.as_ref()).await;
        assert!(rows.is_empty(), "once committed, nothing is re-read");
        restarted.stop().await;
    }

    /// A file that always has another line ready still ends its tick at
    /// `max_tick_secs`, and the next tick carries on from there.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_file_with_lines_always_ready_ends_its_tick_at_the_deadline() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::create_dir_all(dir.path().join("logs")).unwrap();
        // At a millisecond a line, more than the 10 seconds allowed below.
        let lines: Vec<String> = (0..20_000).map(|n| format!("{{\"n\":{n}}}")).collect();
        let lines: Vec<&str> = lines.iter().map(String::as_str).collect();
        append(&dir.path().join("logs").join("busy.log"), &lines);
        let tail = FileTail::new(
            "logs",
            TailSpec {
                max_tick_secs: 1,
                ..spec(&dir)
            },
            no_lease(),
        )
        .unwrap();
        let mut committed = None;
        let mut taken = Vec::new();
        for _ in 0..2 {
            let slowly = async {
                let mut folded = Checkpoint::new("k");
                let mut rows = tail.rows(committed.as_ref());
                while let Some(row) = rows.next().await {
                    let row = row.expect("tick row");
                    folded.fold(row.mark.clone().expect("a tail row carries its mark"));
                    taken.push(row);
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
                folded.value().cloned()
            };
            let ended = tokio::time::timeout(std::time::Duration::from_secs(10), slowly).await;
            let ended = ended.expect("the tick ends at its deadline");
            assert!(ended.is_some(), "the tick took lines before it ended");
            committed = ended;
        }
        assert!(taken.len() < lines.len(), "neither tick reached the end");
        assert_eq!(texts(&taken), lines[..taken.len()], "in order, none twice");
        tail.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_line_decoder_wraps_text_and_blank_lines_are_skipped() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::create_dir_all(dir.path().join("logs")).unwrap();
        let log = dir.path().join("logs").join("app.log");
        append(&log, &["hello \"there\"", "", "world"]);
        let mut s = spec(&dir);
        s.decoder = TailDecoder::Line;
        let tail = FileTail::new("logs", s, no_lease()).unwrap();
        let (rows, _) = tick(&tail, None).await;
        assert_eq!(
            texts(&rows),
            [r#"{"line":"hello \"there\""}"#, r#"{"line":"world"}"#]
        );
        tail.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pass_is_leased_while_held_and_a_wrong_checkpoint_kind_is_refused() {
        use std::sync::atomic::{AtomicI64, Ordering};
        struct Counting(AtomicI64, AtomicI64);
        impl Lease for Counting {
            fn add(&self, bytes: u64) {
                let now =
                    self.0.fetch_add(bytes.cast_signed(), Ordering::SeqCst) + bytes.cast_signed();
                self.1.fetch_max(now, Ordering::SeqCst);
            }
            fn release(&self, bytes: u64) {
                self.0.fetch_sub(bytes.cast_signed(), Ordering::SeqCst);
            }
        }
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::create_dir_all(dir.path().join("logs")).unwrap();
        append(
            &dir.path().join("logs").join("app.log"),
            &["{\"n\":1}", "{\"n\":2}"],
        );
        let counting = Arc::new(Counting(AtomicI64::new(0), AtomicI64::new(0)));
        let lease: Arc<dyn Lease> = counting.clone();
        let tail = FileTail::new("logs", spec(&dir), lease).unwrap();
        let (rows, _) = tick(&tail, None).await;
        assert_eq!(rows.len(), 2);
        assert!(
            counting.1.load(Ordering::SeqCst) >= 14,
            "the pass was leased"
        );
        assert_eq!(
            counting.0.load(Ordering::SeqCst),
            0,
            "released once its lines are out"
        );
        let wrong = CheckpointValue::Keyset(vec![serde_json::json!(1)]);
        let err = tail.rows(Some(&wrong)).next().await.unwrap().unwrap_err();
        assert!(matches!(err, Error::Cursor(_)), "{err}");
        tail.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn probe_creates_the_data_dir_and_needs_the_include_base() {
        let dir = tempfile::TempDir::new().unwrap();
        let tail = FileTail::new("logs", spec(&dir), no_lease()).unwrap();
        assert!(tail.probe().await.is_err(), "logs/ does not exist yet");
        std::fs::create_dir_all(dir.path().join("logs")).unwrap();
        tail.probe().await.unwrap();
        assert!(dir.path().join("state").is_dir());
        tail.stop().await;
    }
}

// Project:   dfe-fetcher
// File:      crates/fetcher/src/signed_files/intake.rs
// Purpose:   Deliver the records of the sites' signed files
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Reads the sites' signed files and delivers each record. A file is finished
//! once every record in it is delivered or in the dead-letter queue. Each site has
//! a reader of its own, so a site whose records can't be sent holds up no other.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use scalo::backoff::Backoff;
use scalo::governor::UnifiedPressure;
use scalo::health::{HealthRegistry, HealthStatus};
use scalo::memory::MemoryLease;
use scalo::transport::signed_files::SignedFilesListenConfig;
use scalo::transport::{
    RecvLimits, SignedFileReceiver, SignedFileToken, TransportBase, TransportReceiver, WorkBatch,
};
use tokio::sync::Mutex;
use tokio::task::{JoinError, JoinHandle, JoinSet};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::config::{Config, SignedSite, write_keys};
use crate::emit::{BACKPRESSURE_BACKOFF, SHUTDOWN_RESEND_FOR, USAGE_INGESTED_BYTES_TOTAL};
use crate::error::{Error, Result};
use crate::metrics::Metrics;
use crate::output::Taken;
use crate::pipeline::{DeadLetter, PipelineState, unix_now_ms};
use crate::scheduler::fingerprint;
use crate::signed_files::gaps::{Gaps, Reported};
use crate::signed_files::record::{Fault, Refused, Site};
use crate::signed_files::series;

/// The most records and payload bytes sent together.
const GROUP_RECORDS: usize = 1024;
const GROUP_BYTES: u64 = 1024 * 1024;
/// The sites together hold the memory limit divided by this.
const SHARE: u64 = 4;
/// How long a site has nothing taken before the log says that it waits.
const STUCK_AFTER: Duration = Duration::from_secs(5);
/// How often a site that takes no records looks again.
const LOOK_AGAIN: Duration = Duration::from_millis(100);
/// Sends at once to an output that takes no blocks.
const SENDS_AT_ONCE: usize = 64;
/// Records checked before other tasks get a turn.
const CHECKS_IN_A_TURN: usize = 32;
/// Least time between two warnings of a site that waits.
const WAIT_WARN_EVERY_MS: u64 = 30_000;

/// Opening is tried again after half a second, doubling to a minute.
const OPEN_BACKOFF: Backoff = Backoff::new(Duration::from_millis(500), Duration::from_secs(60));

/// What every site's reader shares.
struct Common {
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    pressure: Option<Arc<UnifiedPressure>>,
    reported: Mutex<Reported>,
    /// The bytes a site holds at most, which its last record can run past.
    share: AtomicU64,
}

/// The reader of each site, in a task of its own.
pub struct Readers {
    common: Arc<Common>,
    shutdown: CancellationToken,
    slots: BTreeMap<String, Slot>,
}

struct Slot {
    digest: u64,
    stop: CancellationToken,
    task: JoinHandle<anyhow::Result<()>>,
}

impl Readers {
    /// Nothing is read until [`Readers::apply`].
    #[must_use]
    pub fn new(
        pipeline: Arc<PipelineState>,
        metrics: Arc<Metrics>,
        pressure: Option<Arc<UnifiedPressure>>,
        shutdown: CancellationToken,
    ) -> Self {
        let common = Common {
            pipeline,
            metrics,
            pressure,
            reported: Mutex::default(),
            share: AtomicU64::new(0),
        };
        Self {
            common: Arc::new(common),
            shutdown,
            slots: BTreeMap::new(),
        }
    }

    /// Read the sites `config` names. A site whose settings, keys and topic suffix
    /// are the same reads on. One that can't be opened is tried again in its own
    /// task.
    ///
    /// # Errors
    ///
    /// Returns an error, with every reader left as it was, when the dead-letter
    /// queue would cut a record or a site's keys can't be read.
    pub async fn apply(&mut self, config: &Config) -> anyhow::Result<()> {
        let wanted = self.wanted(config)?;
        let is_moved = |name: &String, slot: &mut Slot| {
            wanted
                .get(name)
                .is_none_or(|(digest, _)| *digest != slot.digest)
        };
        let moved = self.slots.extract_if(.., is_moved).collect();
        if let Err(e) = end(moved).await {
            warn!(
                error = format!("{e:#}"),
                "A replaced signed files reader did not stop cleanly"
            );
        }
        self.common
            .reported
            .lock()
            .await
            .serve(&config.signed_files);
        let count = u64::try_from(wanted.len()).unwrap_or(u64::MAX).max(1);
        let limit = self.common.pipeline.memory_guard().limit_bytes();
        self.common
            .share
            .store(limit / SHARE / count, Ordering::Relaxed);
        for (name, (digest, site)) in wanted {
            if self.slots.contains_key(&name) {
                continue;
            }
            let stop = self.shutdown.child_token();
            let reading = site.read(Arc::clone(&self.common), stop.clone());
            let task = self.common.pipeline.intake().spawn(reading);
            self.slots.insert(name, Slot { digest, stop, task });
        }
        Ok(())
    }

    /// Each site of `config` with its digest, none while the section is off.
    fn wanted(&self, config: &Config) -> anyhow::Result<BTreeMap<String, (u64, Settings)>> {
        let section = &config.signed_files;
        if !section.enabled {
            return Ok(BTreeMap::new());
        }
        // The queue is built once, at the start.
        if self.common.pipeline.dlq_keeps() < section.largest_letter() {
            anyhow::bail!(
                "the dead-letter queue was started with settings that can't keep a signed file's \
                 records whole, or its folder can't be written, so restart dfe-fetcher to read signed files"
            );
        }
        let mut keys = section.read_keys()?;
        let mut wanted = BTreeMap::new();
        for (name, entry) in &section.sites {
            let site = Settings {
                name: name.clone(),
                listen: section.listen(&config.cursor.directory, name)?,
                pem: keys.remove(name).unwrap_or_default(),
                entry: entry.clone(),
                topic_suffix: config.topic_suffix().to_owned(),
            };
            wanted.insert(name.clone(), (fingerprint(&site)?, site));
        }
        Ok(wanted)
    }

    /// Resolve when a site's reader ends by itself, with the site's name.
    pub async fn ended(&mut self) -> (String, std::result::Result<anyhow::Result<()>, JoinError>) {
        if self.slots.is_empty() {
            return std::future::pending().await;
        }
        let tasks = self.slots.values_mut().map(|slot| &mut slot.task);
        let (ended, at, _) = futures::future::select_all(tasks).await;
        let name = self.slots.keys().nth(at).cloned().unwrap_or_default();
        // A finished task can't be awaited again.
        self.slots.remove(&name);
        (name, ended)
    }

    /// Stop every reader and wait for its last group.
    ///
    /// # Errors
    ///
    /// Returns the first error a reader ended with.
    pub async fn close(&mut self) -> anyhow::Result<()> {
        end(std::mem::take(&mut self.slots)).await
    }
}

/// Stop the readers of `slots` together. Answers the first error.
async fn end(slots: BTreeMap<String, Slot>) -> anyhow::Result<()> {
    for slot in slots.values() {
        slot.stop.cancel();
    }
    let mut first = Ok(());
    for (name, slot) in slots {
        if let Err(e) = slot.task.await.map_err(anyhow::Error::from).flatten() {
            if first.is_ok() {
                first = Err(e.context(format!("the signed files reader of site `{name}`")));
            } else {
                error!(
                    site = %name,
                    error = format!("{e:#}"),
                    "A signed files reader ended with an error"
                );
            }
        }
    }
    first
}

/// One site as the config has it, which its reader keeps until it ends.
#[derive(serde::Serialize)]
struct Settings {
    name: String,
    listen: SignedFilesListenConfig,
    pem: Vec<u8>,
    entry: SignedSite,
    topic_suffix: String,
}

impl Settings {
    /// Open the site's reader, for as long as that takes, and read until `stop`.
    async fn read(self, common: Arc<Common>, stop: CancellationToken) -> anyhow::Result<()> {
        let site = self.name.as_str();
        let opened = Arc::new(OnceLock::<Arc<SignedFileReceiver>>::new());
        let shown = Arc::clone(&opened);
        // scalo's readiness fails on Unhealthy alone.
        let _health = HealthRegistry::register_scoped(format!("signed_files:{site}"), move || {
            if shown.get().is_some_and(|receiver| receiver.is_healthy()) {
                HealthStatus::Healthy
            } else {
                HealthStatus::Degraded
            }
        });
        let (mut failures, mut said) = (0_u32, String::new());
        let reader = loop {
            let why = match SiteReader::open(&self, &common).await {
                Ok(reader) => break reader,
                Err(e) => format!("{e:#}"),
            };
            failures = failures.saturating_add(1);
            if why != said {
                error!(
                    site,
                    error = %why,
                    "A site's signed files can't be opened, so they wait and it's tried again"
                );
                said = why;
            }
            tokio::select! {
                () = stop.cancelled() => return Ok(()),
                () = tokio::time::sleep(OPEN_BACKOFF.delay(failures)) => {}
            }
        };
        opened.get_or_init(|| Arc::clone(&reader.receiver));
        info!(site, path = %self.listen.path.display(), "Reading a site's signed files");
        reader.run(stop).await
    }
}

fn rules(name: &str, site: &SignedSite) -> Site {
    let pairs = site.writes.iter().flat_map(|writes| {
        let org = writes.org.as_str();
        writes.sources.iter().map(move |s| (org, s.as_str()))
    });
    Site::new(name, pairs)
}

/// Records of a site that are sent together.
struct Group {
    rows: Vec<Row>,
    bytes: u64,
    lease: MemoryLease,
}

/// One record as its file has it.
struct Row {
    token: SignedFileToken,
    payload: Bytes,
}

/// What came of a group.
struct Sent {
    bytes: u64,
    done: Vec<SignedFileToken>,
}

/// Reads one site: a group is out, and at most one waits behind it. The rest of a
/// file stays on disk.
struct SiteReader {
    receiver: Arc<SignedFileReceiver>,
    sending: Arc<Sending>,
    gaps: Arc<Gaps>,
    common: Arc<Common>,
    /// Holds one task at most.
    out: JoinSet<Sent>,
    waiting: Option<Group>,
    /// Payload bytes of the group out and of the one waiting.
    bytes: u64,
    /// A delivered record of each file that memory pressure keeps unfinished.
    unfinished: Vec<SignedFileToken>,
}

impl SiteReader {
    /// Open the reader of `site`. Nothing stays open on an error.
    async fn open(site: &Settings, common: &Arc<Common>) -> anyhow::Result<Self> {
        let (listen, pem) = (site.listen.clone(), site.pem.clone());
        let of_site = format!("{}.", site.name);
        // scalo makes the state of the files it finds as soon as it opens.
        let has_no_state = tokio::task::spawn_blocking(move || {
            write_keys(&listen, &pem)?;
            let is_there = |folder: &Path| has_entry(folder, &of_site);
            Ok::<_, Error>(!is_there(&listen.state_path) && is_there(&listen.path))
        })
        .await??;
        let receiver = Arc::new(SignedFileReceiver::open(&site.listen).await?);
        let held = Arc::clone(&receiver);
        series::held(&site.name).set(0.0);
        let gaps = match Gaps::new(
            held,
            &site.name,
            &site.entry,
            &common.reported,
            has_no_state,
        )
        .await
        {
            Ok(gaps) => Arc::new(gaps),
            Err(e) => {
                receiver.close().await?;
                return Err(e.into());
            }
        };
        let pipeline = &common.pipeline;
        pipeline.publish_guarantee("signed_files", receiver.ack_control());
        let sending = Sending {
            pipeline: Arc::clone(pipeline),
            metrics: Arc::clone(&common.metrics),
            site: rules(&site.name, &site.entry),
            topic_suffix: site.topic_suffix.clone(),
            gaps: Arc::clone(&gaps),
            unplaced: parking_lot::Mutex::default(),
            wait_warned_at: AtomicU64::new(0),
        };
        Ok(Self {
            receiver,
            sending: Arc::new(sending),
            gaps,
            common: Arc::clone(common),
            out: JoinSet::new(),
            waiting: None,
            bytes: 0,
            unfinished: Vec::new(),
        })
    }

    /// Read until `stop`.
    async fn run(mut self, stop: CancellationToken) -> anyhow::Result<()> {
        let gaps = Arc::clone(&self.gaps);
        let read = tokio::select! {
            read = self.read(&stop) => read,
            never = gaps.watch() => match never {},
        };
        self.drain().await;
        let closed = self.receiver.close().await;
        read?;
        Ok(closed?)
    }

    /// The bytes this site holds at most, which moves with the number of sites.
    fn share(&self) -> u64 {
        self.common.share.load(Ordering::Relaxed)
    }

    fn limits(&self) -> RecvLimits {
        RecvLimits {
            max_records: GROUP_RECORDS,
            max_bytes: self.share().clamp(1, GROUP_BYTES),
        }
    }

    async fn read(&mut self, stop: &CancellationToken) -> anyhow::Result<()> {
        let receiver = Arc::clone(&self.receiver);
        loop {
            if !self.unfinished.is_empty() {
                self.commit(Vec::new()).await?;
            }
            let (has_room, limits) = (self.has_room(), self.limits());
            let arriving = async {
                if has_room {
                    return receiver.recv_limited(limits).await.map(Some);
                }
                tokio::time::sleep(LOOK_AGAIN).await;
                Ok(None)
            };
            tokio::select! {
                biased;
                () = stop.cancelled() => return Ok(()),
                Some(sent) = self.out.join_next() => self.finish(sent).await?,
                batch = arriving => {
                    if let Some(batch) = batch? {
                        self.take(batch);
                    }
                }
            }
        }
    }

    /// Whether memory is short. The outputs' health is left out, since one site's
    /// missing topic makes an output unhealthy for all of them.
    fn is_pressed(&self) -> bool {
        let pressure = self.common.pressure.as_ref();
        !self.sending.pipeline.probe_ready() || pressure.is_some_and(|p| p.should_hold())
    }

    /// Whether another group stays under the share. A site that holds nothing
    /// always has room for one. Memory pressure doesn't count, since what is
    /// read ahead is in memory until it's taken.
    fn has_room(&self) -> bool {
        let with_another = self.bytes.saturating_add(self.limits().max_bytes);
        self.waiting.is_none() && (self.bytes == 0 || with_another <= self.share())
    }

    fn take(&mut self, batch: WorkBatch<SignedFileToken>) {
        if batch.records.is_empty() {
            return;
        }
        let sending = &self.sending;
        sending
            .metrics
            .add_records_fetched(batch.records.len() as u64);
        let rows: Vec<Row> = batch
            .records
            .into_iter()
            .zip(batch.commit_tokens)
            .map(|(record, token)| Row {
                token,
                payload: record.payload,
            })
            .collect();
        let bytes = rows.iter().map(|row| row.payload.len() as u64).sum();
        let lease = sending.pipeline.memory_guard().lease_unchecked(bytes);
        self.bytes += bytes;
        self.waiting = Some(Group { rows, bytes, lease });
        self.start();
    }

    /// Send the group that waits, where none is out.
    fn start(&mut self) {
        if !self.out.is_empty() {
            return;
        }
        let Some(Group { rows, bytes, lease }) = self.waiting.take() else {
            return;
        };
        let sending = Arc::clone(&self.sending);
        self.out.spawn(async move {
            let done = sending.deliver(rows).await;
            drop(lease);
            Sent { bytes, done }
        });
    }

    /// Commit a group and send the next one.
    async fn finish(&mut self, sent: std::result::Result<Sent, JoinError>) -> anyhow::Result<()> {
        let Sent { bytes, done } = sent?;
        self.bytes = self.bytes.saturating_sub(bytes);
        self.start();
        self.commit(done).await
    }

    /// Commit `done`. Under memory pressure a record of each file is kept back,
    /// since scalo opens another file only once one is finished.
    async fn commit(&mut self, mut done: Vec<SignedFileToken>) -> anyhow::Result<()> {
        if self.is_pressed() {
            let mut files = HashSet::new();
            let kept = done.extract_if(.., |token| files.insert(file_of(*token)));
            self.unfinished.extend(kept);
        } else {
            done.append(&mut self.unfinished);
        }
        Ok(self.receiver.commit(&done).await?)
    }

    /// Give the group that is out a last chance. What is left is read again at the
    /// next start.
    async fn drain(&mut self) {
        self.waiting = None;
        let deadline = Instant::now() + SHUTDOWN_RESEND_FOR;
        while let Ok(Some(sent)) = tokio::time::timeout_at(deadline, self.out.join_next()).await {
            if let Err(e) = self.finish(sent).await {
                error!(
                    site = self.sending.site.name(),
                    error = %e,
                    "signed files: a group of records did not finish"
                );
            }
        }
        self.out.shutdown().await;
        if let Err(e) = self.receiver.commit(&self.unfinished).await {
            error!(
                site = self.sending.site.name(),
                error = %e,
                "signed files: the files delivered under memory pressure did not finish"
            );
        }
    }
}

/// Whether the name of anything in `folder` starts with `start`.
fn has_entry(folder: &Path, start: &str) -> bool {
    let is_it = |name: std::ffi::OsString| name.to_string_lossy().starts_with(start);
    std::fs::read_dir(folder)
        .is_ok_and(|entries| entries.flatten().any(|entry| is_it(entry.file_name())))
}

/// What the tokens of one reading of a file share: scalo writes a token as
/// `signed-file:<reading>:<line>`.
fn file_of(token: SignedFileToken) -> String {
    let mut text = token.to_string();
    text.truncate(text.rfind(':').unwrap_or(text.len()));
    text
}

/// A dead letter, with its token and the fault it counts under.
type Letter = (DeadLetter, (SignedFileToken, Fault));

/// A checked record on its way out.
struct Outgoing<'s> {
    token: SignedFileToken,
    org: &'s str,
    topic: Arc<str>,
    payload: Bytes,
    /// Its size as the site sent it.
    ingested: u64,
    taken: Taken,
}

/// Delivers the groups of one site.
struct Sending {
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    site: Site,
    topic_suffix: String,
    gaps: Arc<Gaps>,
    unplaced: parking_lot::Mutex<Unplaced>,
    wait_warned_at: AtomicU64,
}

/// The dead letters of a site that the queue has no place for.
#[derive(Default)]
struct Unplaced {
    /// Set once one is left out, which lasts until the site is opened again.
    is_left_out: bool,
    /// The reason and the files the log last gave.
    said: Option<(&'static str, String)>,
}

impl Sending {
    /// Deliver or dead-letter each of `rows`, for as long as that takes, and
    /// answer the tokens to commit. The token of a record that neither an output
    /// nor the dead-letter queue can hold is left out.
    async fn deliver(&self, rows: Vec<Row>) -> Vec<SignedFileToken> {
        let mut done = Vec::with_capacity(rows.len());
        let mut usage: HashMap<&str, u64> = HashMap::new();
        let mut delivered = 0;
        let counted = series::delivered(self.site.name());
        let (mut outgoing, mut letters) = self.check(rows).await;
        let mut failures: u32 = 0;
        let mut moved = Instant::now();
        loop {
            let before = done.len();
            let mut why = None;
            if !outgoing.is_empty() {
                let answers = self.send(&mut outgoing).await;
                let mut held = Vec::new();
                for (row, answer) in outgoing.into_iter().zip(answers) {
                    match answer {
                        Ok(()) => {
                            *usage.entry(row.org).or_default() += row.ingested;
                            delivered += 1;
                            self.metrics.inc_records_delivered();
                            counted.increment(1);
                            done.push(row.token);
                        }
                        Err(Error::TransportRecord(why)) => {
                            let letter = self.site.refused(row.topic, row.payload, &why);
                            letters.push((letter, (row.token, Fault::Destination)));
                        }
                        Err(e) => {
                            why.get_or_insert(e);
                            held.push(row);
                        }
                    }
                }
                outgoing = held;
            }
            if outgoing.is_empty() {
                break;
            }
            if done.len() > before {
                failures = 0;
                moved = Instant::now();
            }
            failures = failures.saturating_add(1);
            self.metrics.inc_transport_backpressured();
            if let Some(why) = why {
                self.warn_of_wait(&outgoing, moved.elapsed(), &why);
            }
            tokio::time::sleep(BACKPRESSURE_BACKOFF.delay(failures)).await;
        }
        if !letters.is_empty() {
            for (token, fault) in self.place(letters).await {
                series::dead_lettered(self.site.name(), fault).increment(1);
                done.push(token);
            }
        }
        self.metrics.add_records_processed(delivered);
        for (org, bytes) in usage {
            metrics::counter!(USAGE_INGESTED_BYTES_TOTAL, "org_id" => org.to_owned())
                .increment(bytes);
        }
        done
    }

    /// Dead-letter each of `letters`, and answer the tags of those that have a
    /// place.
    async fn place(&self, letters: Vec<Letter>) -> Vec<(SignedFileToken, Fault)> {
        let count = letters.len();
        let mut placing = std::pin::pin!(self.pipeline.dead_letter_whole(letters));
        let placed = match tokio::time::timeout(STUCK_AFTER, &mut placing).await {
            Ok(placed) => placed,
            Err(_) => {
                self.hold("the dead-letter queue takes nothing now").await;
                placing.await
            }
        };
        if placed.len() < count {
            self.unplaced.lock().is_left_out = true;
            self.hold(self.pipeline.why_unplaced()).await;
            return placed;
        }
        let mut unplaced = self.unplaced.lock();
        if !unplaced.is_left_out && unplaced.said.take().is_some() {
            series::held(self.site.name()).set(0.0);
        }
        placed
    }

    /// Show that a dead letter has no place, and log it where the reason or the
    /// files that wait are new.
    async fn hold(&self, why: &'static str) {
        let site = self.site.name();
        series::held(site).set(1.0);
        let files = self.gaps.waiting().await;
        let files = files.unwrap_or_else(|e| format!("can't be read: {e}"));
        let now = Some((why, files));
        let mut unplaced = self.unplaced.lock();
        if unplaced.said == now {
            return;
        }
        unplaced.said = now;
        if let Some((why, files)) = &unplaced.said {
            error!(
                site,
                error = why,
                %files,
                "A dead letter of a site has no place in the queue, so its file waits"
            );
        }
    }

    /// Hold each of `rows` to the site's rules: those to send, and those to
    /// dead-letter.
    async fn check(&self, rows: Vec<Row>) -> (Vec<Outgoing<'_>>, Vec<Letter>) {
        let now_ms = unix_now_ms();
        let mut outgoing: Vec<Outgoing<'_>> = Vec::with_capacity(rows.len());
        let mut letters = Vec::new();
        for (at, Row { token, payload }) in rows.into_iter().enumerate() {
            if at % CHECKS_IN_A_TURN == 0 {
                tokio::task::yield_now().await;
            }
            match self.site.check(&payload, now_ms, &self.topic_suffix) {
                Ok(checked) => {
                    let topic = match outgoing.last() {
                        Some(last) if *last.topic == *checked.topic => Arc::clone(&last.topic),
                        _ => checked.topic.into(),
                    };
                    outgoing.push(Outgoing {
                        token,
                        org: checked.org,
                        topic,
                        payload: checked.payload,
                        ingested: payload.len() as u64,
                        taken: Taken::default(),
                    });
                }
                Err(Refused { fault, letter }) => letters.push((letter, (token, fault))),
            }
        }
        (outgoing, letters)
    }

    /// Send each of `rows` to the outputs that have not taken it. The answers
    /// are in the order of `rows`.
    async fn send(&self, rows: &mut [Outgoing<'_>]) -> Vec<Result<()>> {
        if self.pipeline.sends_blocks() {
            let records: Vec<(Arc<str>, Bytes)> = rows
                .iter()
                .map(|row| (Arc::clone(&row.topic), row.payload.clone()))
                .collect();
            let mut taken: Vec<Taken> = rows.iter().map(|row| row.taken).collect();
            let answers = self.pipeline.send_block(&records, &mut taken).await;
            for (row, taken) in rows.iter_mut().zip(taken) {
                row.taken = taken;
            }
            return answers;
        }
        let sends: Vec<_> = rows
            .iter_mut()
            .map(|row| {
                self.pipeline
                    .send_all(&row.topic, row.payload.clone(), &mut row.taken)
            })
            .collect();
        futures::stream::iter(sends)
            .buffered(SENDS_AT_ONCE)
            .collect()
            .await
    }

    fn warn_of_wait(&self, held: &[Outgoing<'_>], waited: Duration, why: &Error) {
        if waited >= STUCK_AFTER
            && let Some(first) = held.first()
            && scalo::logger::log_debounced(&self.wait_warned_at, WAIT_WARN_EVERY_MS)
        {
            warn!(
                site = self.site.name(),
                topic = %first.topic,
                held = held.len(),
                waited_secs = waited.as_secs(),
                error = %why,
                "The outputs take none of a site's records, so the site waits"
            );
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use metrics_util::debugging::DebugValue;
    use scalo::dlq::{Dlq, DlqConfig, DlqMode};
    use scalo::transport::filter::{FilterAction, FilterRule};
    use scalo::transport::{
        MemoryConfig, MemoryTransport, PayloadFormat, Record, RecordMeta, SendResult,
        SignedFileSender, TransportSender,
    };
    use tempfile::TempDir;

    use super::*;
    use crate::config::{ClosedGap, SharedConfig, SignedFilesConfig, SignedSiteWrites};
    use crate::metrics::recorded::{Recorder, carries};
    use crate::output::OutputManager;

    /// The target of the reader's log lines.
    const READER: &str = "dfe_fetcher::signed_files::intake";
    const SLOTS: usize = 1000;
    /// Over two groups, so some of a file stays on disk while two are held.
    const RECORDS: u64 = 3000;

    /// An output that refuses every record until it is read.
    async fn full_output() -> Arc<MemoryTransport> {
        let output = MemoryTransport::new(&MemoryConfig {
            buffer_size: SLOTS,
            ..MemoryConfig::default()
        })
        .expect("memory transport");
        for _ in 0..SLOTS {
            let filled = output.send("filler", Bytes::from_static(b"{}")).await;
            assert!(matches!(filled, SendResult::Ok));
        }
        Arc::new(output)
    }

    /// A pipeline to `output` with a memory limit of `limit` bytes.
    fn pipeline_to(output: &Arc<MemoryTransport>, limit: u64) -> Arc<PipelineState> {
        let pipeline = PipelineState::for_tests(
            SharedConfig::new(Config::default()),
            Arc::new(Metrics::new()),
            Some(OutputManager::memory(Arc::clone(output))),
        );
        Arc::new(pipeline.limited_to(limit))
    }

    /// A pipeline to `output` with a dead-letter queue of files under `dir`,
    /// its settings changed by `change`.
    fn pipeline_with_queue(
        dir: &Path,
        output: MemoryTransport,
        change: impl FnOnce(&mut DlqConfig),
    ) -> Arc<PipelineState> {
        let mut queue = Config::default().dlq;
        queue.enabled = true;
        queue.mode = DlqMode::FileOnly;
        queue.file.path = dir.join("dlq");
        change(&mut queue);
        let queue = Dlq::spawn(&queue, "dfe-fetcher", None, CancellationToken::new());
        Arc::new(PipelineState::for_tests_with_dlq(
            SharedConfig::new(Config::default()),
            Arc::new(Metrics::new()),
            Some(OutputManager::memory(Arc::new(output))),
            queue.unwrap(),
        ))
    }

    /// A folder for signed files, and the config that reads it for the sites `names`.
    fn folder(names: &[&str]) -> (TempDir, SignedFilesConfig) {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("incoming")).unwrap();
        let config = SignedFilesConfig {
            enabled: true,
            path: dir.path().join("incoming"),
            state_path: Some(dir.path().join("state")),
            sites: names
                .iter()
                .map(|name| ((*name).to_owned(), site(dir.path(), name)))
                .collect(),
            ..SignedFilesConfig::default()
        };
        (dir, config)
    }

    /// Make the key of `name`, and answer the site's entry in the config.
    fn site(dir: &Path, name: &str) -> SignedSite {
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ML_DSA_87).unwrap();
        std::fs::write(dir.join(format!("{name}.key")), key.serialize_pem()).unwrap();
        SignedSite {
            public_keys: vec![key.public_key_pem()],
            writes: vec![SignedSiteWrites {
                org: "acme".into(),
                sources: vec![name.into()],
            }],
            ..SignedSite::default()
        }
    }

    /// Put one file of `records` records from `name` in the folder, and answer
    /// their bytes.
    async fn arrive(dir: &Path, name: &str, records: u64) -> u64 {
        let payloads: Vec<String> = (0..records)
            .map(|n| format!(r#"{{"_org_id":"acme","_source":"{name}","n":{n}}}"#))
            .collect();
        let bytes = payloads.iter().map(|payload| payload.len() as u64).sum();
        arrive_with(dir, name, payloads).await;
        bytes
    }

    /// Put one file of `payloads` from `name` in the folder.
    async fn arrive_with(dir: &Path, name: &str, payloads: impl IntoIterator<Item = String>) {
        let mut config = scalo::transport::SignedFilesConfig::default();
        config.path = dir.join(name);
        config.site = name.into();
        config.signing_key_file = dir.join(format!("{name}.key"));
        config.pickup_path = Some(dir.join("incoming"));
        config.max_unpacked_bytes = 4 * 1024 * 1024;
        let sender = SignedFileSender::open(&config).await.unwrap();
        let records: Vec<Record> = payloads
            .into_iter()
            .map(|payload| Record {
                payload: payload.into(),
                key: None,
                headers: Vec::new(),
                metadata: RecordMeta {
                    timestamp_ms: None,
                    format: PayloadFormat::Auto,
                },
            })
            .collect();
        let before = files(dir);
        let sent = sender.send_batch(&records).await;
        assert!(matches!(sent, SendResult::Ok), "{sent:?}");
        sender.close().await.unwrap();
        assert_eq!(files(dir), before + 1, "the sender cuts at its own limit");
    }

    /// How many files are in the folder.
    fn files(dir: &Path) -> usize {
        std::fs::read_dir(dir.join("incoming"))
            .unwrap()
            .filter(|entry| {
                let name = entry.as_ref().unwrap().file_name();
                name.to_string_lossy().ends_with(".ndjson.zst")
            })
            .count()
    }

    /// Readers of the sites of `config` that deliver to `pipeline`.
    async fn reading(config: &Config, pipeline: &Arc<PipelineState>) -> Readers {
        let (metrics, shutdown) = (Arc::new(Metrics::new()), CancellationToken::new());
        let mut readers = Readers::new(Arc::clone(pipeline), metrics, None, shutdown);
        readers.apply(config).await.unwrap();
        readers
    }

    /// A config of `section` alone.
    fn whole(section: &SignedFilesConfig) -> Config {
        Config {
            signed_files: section.clone(),
            ..Config::default()
        }
    }

    /// The runs of the files of `name` that are finished, once its reader is
    /// closed.
    async fn finished(config: &SignedFilesConfig, name: &str) -> Vec<(u64, u64)> {
        let listen = config.listen("", name).unwrap();
        let receiver = SignedFileReceiver::open(&listen).await.unwrap();
        let mut finished = Vec::new();
        for start in receiver.sites().await.unwrap() {
            finished.extend(receiver.finished(name, start.generation).await.unwrap());
        }
        receiver.close().await.unwrap();
        finished
    }

    /// Wait for the pipeline to hold more than `least` bytes.
    async fn holds_over(pipeline: &PipelineState, least: u64) {
        tokio::time::timeout(Duration::from_secs(30), async {
            while pipeline.memory_guard().current_bytes() <= least {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the sites' records are held");
    }

    /// Read a few records at a time until there are `most` of the sites', and
    /// answer the numbers of each site's in the order they came.
    async fn read_slowly(output: &MemoryTransport, most: u64) -> BTreeMap<String, Vec<u64>> {
        let mut seen: BTreeMap<String, Vec<u64>> = BTreeMap::new();
        let mut left = most;
        let reading = async {
            while left > 0 {
                for record in output.recv(20).await.unwrap().records {
                    let row: serde_json::Value = serde_json::from_slice(&record.payload).unwrap();
                    if let (Some(source), Some(n)) = (row["_source"].as_str(), row["n"].as_u64()) {
                        seen.entry(source.to_owned()).or_default().push(n);
                        left = left.saturating_sub(1);
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let read = tokio::time::timeout(Duration::from_secs(120), reading).await;
        assert!(read.is_ok(), "{left} of {most} records never came");
        seen
    }

    /// One thread, so the output takes records only between two sends of a group.
    #[tokio::test]
    async fn a_file_over_its_sites_share_arrives_once_in_order_on_a_slow_output() {
        let names = ["keys", "north-1"];
        let longest = 50;
        let group = GROUP_RECORDS as u64;
        // The memory limit, then the bytes both sites hold: over the first, up to
        // the second. The first limit leaves a site room for one group of its
        // share, the other for a second group.
        for (limit, least, most) in [
            (64 * 1024, 8 * 1024, 2 * (8 * 1024 + longest)),
            (1024 * 1024 * 1024, 3 * group * 40, 4 * group * longest),
        ] {
            let (dir, config) = folder(&names);
            for name in names {
                let bytes = arrive(dir.path(), name, RECORDS).await;
                assert!(bytes > most / 2, "{bytes} in a file");
            }
            let output = full_output().await;
            let pipeline = pipeline_to(&output, limit);
            let mut readers = reading(&whole(&config), &pipeline).await;

            holds_over(&pipeline, least).await;
            tokio::time::sleep(Duration::from_secs(2)).await;
            let held = pipeline.memory_guard().current_bytes();
            assert!(held > least && held <= most, "{held} held under {limit}");

            let seen = read_slowly(&output, 2 * RECORDS).await;
            for name in names {
                let is_in_order = seen[name].iter().copied().eq(0..RECORDS);
                assert!(is_in_order, "{name} under {limit}: {:?}", seen[name]);
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
            let more = output.recv(SLOTS).await.unwrap().records.len();
            assert_eq!(more, 0, "no record comes twice");
            readers.close().await.unwrap();
            for name in names {
                assert_eq!(finished(&config, name).await, [(1, 1)], "{name}");
            }
        }
    }

    /// The files read ahead come out, and the next one waits. A stop finishes
    /// those that are delivered.
    #[tokio::test]
    async fn under_pressure_a_site_delivers_what_is_read_ahead_and_opens_no_other_file() {
        let limit = 1024 * 1024 * 1024;
        for is_stopped in [false, true] {
            let (dir, config) = folder(&["north-1"]);
            for records in [RECORDS, 10, 20] {
                arrive(dir.path(), "north-1", records).await;
            }
            let output = Arc::new(MemoryTransport::new(&MemoryConfig::default()).unwrap());
            let pipeline = pipeline_to(&output, limit);
            let pressing = pipeline.memory_guard().lease_unchecked(limit);
            assert!(!pipeline.probe_ready());
            let mut readers = reading(&whole(&config), &pipeline).await;

            let seen = read_slowly(&output, RECORDS + 10).await;
            assert_eq!(seen["north-1"].len() as u64, RECORDS + 10);
            tokio::time::sleep(Duration::from_secs(3)).await;
            let more = output.recv(SLOTS).await.unwrap().records.len();
            assert_eq!(more, 0, "a third file is open");

            if !is_stopped {
                drop(pressing);
                let seen = read_slowly(&output, 20).await;
                assert!(seen["north-1"].iter().copied().eq(0..20));
                // The last group is committed after the output has it.
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            readers.close().await.unwrap();
            let all = if is_stopped { (1, 2) } else { (1, 3) };
            assert_eq!(finished(&config, "north-1").await, [all]);
        }
    }

    /// Either way the records out are sent for as long as one site's would be.
    #[tokio::test]
    async fn a_stop_or_one_sites_error_ends_every_site() {
        let names = ["north-1", "south-1", "west-1"];
        for (is_error, is_read) in [(true, true), (false, true), (false, false)] {
            let case = format!("error: {is_error}, read: {is_read}");
            let (dir, section) = folder(&names);
            let mut bytes = 0;
            for name in names {
                bytes += arrive(dir.path(), name, 100).await;
            }
            let output = full_output().await;
            let pipeline = pipeline_to(&output, 1024 * 1024 * 1024);
            let mut readers = reading(&whole(&section), &pipeline).await;
            holds_over(&pipeline, bytes - 1).await;

            if is_error {
                readers.slots["north-1"].task.abort();
                let ended = tokio::time::timeout(Duration::from_secs(5), readers.ended());
                let (site, ended) = ended.await.expect("the end is seen");
                assert_eq!((site.as_str(), ended.is_err()), ("north-1", true), "{case}");
            }
            let ending = tokio::time::timeout(
                SHUTDOWN_RESEND_FOR + Duration::from_secs(3),
                readers.close(),
            );
            let left = names.len() - usize::from(is_error);
            let emptying = async {
                if is_read {
                    let seen = read_slowly(&output, 100 * left as u64).await;
                    assert!(seen.values().all(|of| of.len() == 100), "{case}");
                }
            };
            let (ended, ()) = tokio::join!(ending, emptying);
            let ended = ended.unwrap_or_else(|_| panic!("{case}: every site ends in time"));
            ended.unwrap();
            let wanted: &[(u64, u64)] = if is_read { &[(1, 1)] } else { &[] };
            for name in &names[usize::from(is_error)..] {
                assert_eq!(finished(&section, name).await, wanted, "{case}: {name}");
            }
        }
    }

    /// The health of the process shows the site, and stays ready.
    #[tokio::test]
    async fn a_site_that_cannot_open_is_tried_again_while_the_others_read() {
        let errors = crate::logged::Events::at(tracing::Level::ERROR, READER);
        let _logging = tracing::subscriber::set_default(errors.clone());
        let (dir, section) = folder(&["north-1", "south-1"]);
        for name in ["north-1", "south-1"] {
            arrive(dir.path(), name, 10).await;
        }
        let state = dir.path().join("state/sites/north-1");
        std::fs::create_dir_all(state.parent().unwrap()).unwrap();
        std::fs::write(&state, "a file where the state goes").unwrap();
        let output = Arc::new(MemoryTransport::new(&MemoryConfig::default()).unwrap());
        let pipeline = pipeline_to(&output, 1024 * 1024 * 1024);
        let mut readers = reading(&whole(&section), &pipeline).await;
        let health = || {
            let all = HealthRegistry::components();
            let of = |name| all.iter().find(|(n, _)| n == name).map(|(_, at)| *at);
            assert!(HealthRegistry::is_ready());
            (of("signed_files:north-1"), of("signed_files:south-1"))
        };

        let seen = read_slowly(&output, 10).await;
        assert!(seen.keys().eq(["south-1"]), "{seen:?}");
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(errors.count(), 1, "said once: {}", errors.last());
        assert!(errors.last().contains("north-1"), "{}", errors.last());
        let opened = Some(HealthStatus::Healthy);
        assert_eq!(health(), (Some(HealthStatus::Degraded), opened));

        // Another reader's lock on its state stays through the move to the site's.
        let mut listen = section.listen("", "north-1").unwrap();
        listen.state_path = dir.path().join("aside");
        let key_file = dir.path().join("north-1.pub");
        std::fs::write(&key_file, &section.sites["north-1"].public_keys[0]).unwrap();
        listen.sites = [("north-1".into(), key_file)].into();
        let other = SignedFileReceiver::open(&listen).await.unwrap();
        std::fs::remove_file(&state).unwrap();
        std::fs::rename(&listen.state_path, &state).unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            while errors.count() < 2 {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("a new reason is said");
        other.close().await.unwrap();
        // scalo counts a closed receiver as unhealthy until it's dropped.
        drop(other);
        let seen = read_slowly(&output, 10).await;
        assert!(seen.keys().eq(["north-1"]), "{seen:?}");
        assert_eq!(health(), (opened, opened));
        assert_eq!(errors.count(), 2, "{}", errors.last());
        readers.close().await.unwrap();
        assert_eq!(health(), (None, None));

        assert!(OPEN_BACKOFF.delay(1) < Duration::from_secs(2));
        assert!((1..100).all(|n| OPEN_BACKOFF.delay(n) <= Duration::from_secs(60)));
    }

    /// Each step is a start of the process on what the one before it left.
    #[tokio::test]
    async fn a_start_with_files_and_no_state_is_warned_of_once() {
        let target = "dfe_fetcher::signed_files::gaps";
        let warned = crate::logged::Events::at(tracing::Level::WARN, target);
        let _logging = tracing::subscriber::set_default(warned.clone());
        let (dir, section) = folder(&["north-1", "south-1"]);
        let output = Arc::new(MemoryTransport::new(&MemoryConfig::default()).unwrap());
        let pipeline = pipeline_to(&output, 1024 * 1024 * 1024);
        for (case, is_sent, is_lost, lines) in [
            ("an empty folder", false, false, 0),
            ("the state is there", true, false, 0),
            ("the state is gone", false, true, 1),
            ("the state is new", false, false, 1),
        ] {
            if is_lost {
                std::fs::remove_dir_all(dir.path().join("state")).unwrap();
            }
            let mut readers = reading(&whole(&section), &pipeline).await;
            if is_sent {
                arrive(dir.path(), "north-1", 10).await;
            }
            if is_sent || is_lost {
                read_slowly(&output, 10).await;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            readers.close().await.unwrap();
            assert_eq!(warned.count(), lines, "{case}: {}", warned.last());
        }
        assert!(warned.last().contains("north-1"), "{}", warned.last());
    }

    #[tokio::test]
    async fn a_reload_reopens_the_sites_it_changed_and_no_other() {
        type Change = fn(&mut Config, &Path);
        fn north(config: &mut Config) -> &mut SignedSite {
            config.signed_files.sites.get_mut("north-1").unwrap()
        }
        fn new_key(dir: &Path) {
            let key = &site(dir, "north-1").public_keys[0];
            std::fs::write(dir.join("north-1.pub"), key).unwrap();
        }
        let north_alone: &[&str] = &["north-1"];
        let all: &[&str] = &["north-1", "south-1"];
        // Each on the config the one before it left.
        let cases: [(&str, Change, &[&str]); 10] = [
            ("nothing", |_, _| {}, &[]),
            (
                "writes",
                |c, _| north(c).writes[0].sources.push("dns".into()),
                north_alone,
            ),
            (
                "a gap",
                |c, _| north(c).closed_gaps.push(ClosedGap::default()),
                north_alone,
            ),
            (
                "a key file",
                |c, dir| {
                    new_key(dir);
                    north(c).public_keys.clear();
                    north(c).public_keys_file = dir.join("north-1.pub");
                },
                north_alone,
            ),
            (
                "the text of the key file",
                |_, dir| new_key(dir),
                north_alone,
            ),
            (
                "a site more",
                |c, dir| {
                    c.signed_files
                        .sites
                        .insert("west-1".into(), site(dir, "west-1"));
                },
                &[],
            ),
            (
                "a site less",
                |c, _| {
                    c.signed_files.sites.remove("west-1");
                },
                &[],
            ),
            (
                "the suffix",
                |c, _| c.kafka.topic_suffix = "_raw".into(),
                all,
            ),
            ("a limit", |c, _| c.signed_files.settle_ms += 1, all),
            ("off", |c, _| c.signed_files.enabled = false, all),
        ];
        let (dir, section) = folder(&["north-1", "south-1"]);
        let output = Arc::new(MemoryTransport::new(&MemoryConfig::default()).unwrap());
        let pipeline = pipeline_to(&output, 1024 * 1024 * 1024);
        let mut config = whole(&section);
        let mut readers = reading(&config, &pipeline).await;
        let tasks = |readers: &Readers| -> BTreeMap<String, tokio::task::Id> {
            let id = |(name, slot): (&String, &Slot)| (name.clone(), slot.task.id());
            readers.slots.iter().map(id).collect()
        };
        for (case, change, reopened) in cases {
            let before = tasks(&readers);
            change(&mut config, dir.path());
            readers.apply(&config).await.unwrap();
            let after = tasks(&readers);
            for name in all {
                let is_reopened = after.get(*name) != before.get(*name);
                assert_eq!(is_reopened, reopened.contains(name), "{case}: {name}");
            }
            let count = after.len().max(1) as u64;
            let share = readers.common.share.load(Ordering::Relaxed);
            assert_eq!(share, 1024 * 1024 * 1024 / SHARE / count, "{case}");
        }

        config.signed_files.enabled = true;
        readers.apply(&config).await.unwrap();
        let before = tasks(&readers);
        north(&mut config).public_keys_file = dir.path().join("none.pub");
        config.signed_files.sites.remove("south-1");
        assert!(readers.apply(&config).await.is_err());
        assert_eq!(tasks(&readers), before, "a key file that can't be read");
        readers.close().await.unwrap();
    }

    /// The live config moves before the readers do.
    #[tokio::test]
    async fn a_site_writes_to_its_old_topic_until_it_is_reopened() {
        let (dir, section) = folder(&["north-1"]);
        let output = Arc::new(MemoryTransport::new(&MemoryConfig::default()).unwrap());
        let pipeline = pipeline_to(&output, 1024 * 1024 * 1024);
        let mut config = whole(&section);
        let mut readers = reading(&config, &pipeline).await;
        config.kafka.topic_suffix = "_raw".into();
        pipeline.shared_config().update(config.clone());
        for (is_reopened, wanted) in [(false, "north-1_land"), (true, "north-1_raw")] {
            if is_reopened {
                readers.apply(&config).await.unwrap();
            }
            arrive(dir.path(), "north-1", 1).await;
            let taken = tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    if let Some(first) = output.recv(1).await.unwrap().records.pop() {
                        return first.key;
                    }
                }
            });
            assert_eq!(taken.await.unwrap().as_deref(), Some(wanted));
        }
        readers.close().await.unwrap();
    }

    /// A letter the queue doesn't hold isn't counted as dead-lettered. A record
    /// an output's filter drops counts as delivered too.
    #[tokio::test]
    async fn a_sites_records_are_counted_by_what_came_of_them() {
        let bodies: [(usize, &str, &str); 8] = [
            (3, r#"{"_org_id":"acme","_source":"north-1"}"#, "delivered"),
            (2, "plain text", "invalid"),
            (
                1,
                r#"{"_org_id":"acme","_source":"north-1","_source":"x"}"#,
                "repeated_key",
            ),
            (4, r#"{"_source":"north-1"}"#, "org_missing"),
            (5, r#"{"_org_id":"acme"}"#, "source_missing"),
            (
                6,
                r#"{"_org_id":"beta","_source":"north-1"}"#,
                "not_allowed",
            ),
            (
                7,
                r#"{"_org_id":"acme","_source":"north-1","id":"r"}"#,
                "destination",
            ),
            (
                8,
                r#"{"_org_id":"acme","_source":"north-1","_dead_letter":"why"}"#,
                "site",
            ),
        ];
        let north = [("site", "north-1")];
        let labels = bodies.map(|(_, _, reason)| [("site", "north-1"), ("reason", reason)]);
        let dropped = r#"{"_org_id":"acme","_source":"north-1","id":"d"}"#;
        let drops = [("direction", "out"), ("action", "drop")];
        let mut wanted: Vec<(&str, &[(&str, &str)])> = vec![
            (series::DELIVERED, &north),
            ("transport_filtered_total", &drops),
        ];
        wanted.extend(labels[1..].iter().map(|l| (series::DEAD_LETTERED, &l[..])));

        for is_queue_on in [true, false] {
            let recorder = Recorder::new();
            let _recording = recorder.install();
            let errors = crate::logged::Events::at(tracing::Level::ERROR, READER);
            let _logging = tracing::subscriber::set_default(errors.clone());
            let (dir, config) = folder(&["north-1"]);
            let payloads = bodies
                .iter()
                .map(|(count, body, _)| (*count, *body))
                .chain([(9, dropped)])
                .flat_map(|(count, body)| std::iter::repeat_n(body.to_owned(), count));
            arrive_with(dir.path(), "north-1", payloads).await;

            let output = MemoryTransport::new(&MemoryConfig {
                filters_out: [("r", FilterAction::Dlq), ("d", FilterAction::Drop)]
                    .map(|(id, action)| FilterRule {
                        expression: format!(r#"id == "{id}""#),
                        action,
                    })
                    .into(),
                ..MemoryConfig::default()
            })
            .unwrap();
            let pipeline =
                pipeline_with_queue(dir.path(), output, |queue| queue.enabled = is_queue_on);
            let mut readers = reading(&whole(&config), &pipeline).await;

            let mut counts = vec![0; wanted.len()];
            let (mut last_finished, mut held) = (0.0_f64, 0.0_f64);
            // Whether the file is through. A read sets every series to 0.
            let mut read = || {
                for (name, carried, value) in recorder.snapshot() {
                    let is_it =
                        |(of, labels): &(&str, &[_])| *of == name && carries(&carried, labels);
                    match value {
                        DebugValue::Counter(more) => {
                            if let Some(at) = wanted.iter().position(is_it) {
                                counts[at] += more;
                            }
                        }
                        DebugValue::Gauge(at) if name == series::LAST_FINISHED => {
                            last_finished = last_finished.max(at.0);
                        }
                        DebugValue::Gauge(at) if name == series::HELD => held = held.max(at.0),
                        _ => {}
                    }
                }
                if is_queue_on {
                    last_finished > 0.0
                } else {
                    counts[0] > 0
                }
            };
            tokio::time::timeout(Duration::from_secs(30), async {
                while !read() {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("the file is read");
            readers.close().await.unwrap();
            read();

            let mut expected = vec![3 + 9, 9];
            expected.extend(
                bodies[1..]
                    .iter()
                    .map(|(count, ..)| if is_queue_on { *count as u64 } else { 0 }),
            );
            assert_eq!(counts, expected, "queue on: {is_queue_on}, of {wanted:?}");
            assert_eq!(last_finished > 0.0, is_queue_on);
            let (gauge, lines) = if is_queue_on { (0.0, 0) } else { (1.0, 1) };
            let line = errors.last();
            assert_eq!((held, errors.count()), (gauge, lines), "{line}");
            if !is_queue_on {
                for part in ["north-1", "the dead-letter queue is off", "files=1 of "] {
                    assert!(line.contains(part), "{part}: {line}");
                }
            }
        }
    }

    /// The gauge is read once, at the end, as a read sets it to 0.
    #[tokio::test]
    async fn a_site_is_held_until_its_letters_have_a_place_and_for_good_after_one_left_out() {
        let short = "not JSON".to_owned();
        // More bytes than a group has, so letters of one file are left out twice.
        let long = std::iter::repeat_n("x".repeat(4096), 300);
        let two_groups: Vec<String> = [short.clone()].into_iter().chain(long).collect();
        for (first, held, lines) in [(vec![short.clone()], 0.0, 1), (two_groups, 1.0, 2)] {
            let bytes: u64 = first.iter().map(|payload| payload.len() as u64).sum();
            let recorder = Recorder::new();
            let _recording = recorder.install();
            let errors = crate::logged::Events::at(tracing::Level::ERROR, READER);
            let _logging = tracing::subscriber::set_default(errors.clone());
            let (dir, config) = folder(&["north-1"]);
            let output = MemoryTransport::new(&MemoryConfig::default()).unwrap();
            let pipeline = pipeline_with_queue(dir.path(), output, |queue| {
                queue.max_payload_bytes = Some(2048);
            });
            let service = dir.path().join("dlq/dfe-fetcher");
            let aside = dir.path().join("aside");
            std::fs::rename(&service, &aside).unwrap();
            std::fs::write(&service, "a file for the folder").unwrap();

            arrive_with(dir.path(), "north-1", first).await;
            let mut readers = reading(&whole(&config), &pipeline).await;
            let wait = async |what: &str, is_met: &dyn Fn() -> bool| {
                let waiting = tokio::time::timeout(Duration::from_secs(30), async {
                    while !is_met() {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                });
                assert!(waiting.await.is_ok(), "{what}: {}", errors.last());
            };
            let filed = || {
                let text = std::fs::read_to_string(service.join("dlq.ndjson"));
                text.unwrap_or_default().lines().count()
            };
            wait("the log line", &|| errors.count() > 0).await;
            let line = errors.last();
            assert!(line.contains("takes nothing now"), "{line}");
            // Both groups, as the second is read while the first waits.
            let is_held = |bytes| pipeline.memory_guard().current_bytes() == bytes;
            wait("the whole first file", &|| is_held(bytes)).await;

            std::fs::remove_file(&service).unwrap();
            std::fs::rename(&aside, &service).unwrap();
            wait("the first file's letter", &|| filed() == 1 && is_held(0)).await;
            arrive_with(dir.path(), "north-1", [short.clone()]).await;
            wait("the second file's letter", &|| filed() == 2).await;
            readers.close().await.unwrap();

            let gauges = recorder.gauges(&[(series::HELD, &[("site", "north-1")])]);
            assert_eq!(gauges, [Some(held)], "{}", errors.last());
            assert_eq!(errors.count(), lines, "{}", errors.last());
        }
    }
}

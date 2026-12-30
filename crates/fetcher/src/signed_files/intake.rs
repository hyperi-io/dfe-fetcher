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

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use scalo::governor::UnifiedPressure;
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

use crate::config::{SignedFilesConfig, SignedSite, SiteKeys};
use crate::emit::{BACKPRESSURE_BACKOFF, SHUTDOWN_RESEND_FOR, USAGE_INGESTED_BYTES_TOTAL};
use crate::error::{Error, Result};
use crate::metrics::Metrics;
use crate::output::Taken;
use crate::pipeline::{DeadLetter, PipelineState, unix_now_ms};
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

/// Open a reader for each site and deliver their records until `stop`.
///
/// # Errors
///
/// Returns an error when the dead-letter queue would cut a record, a key can't
/// be written or read, or scalo refuses the settings or a site's state.
#[allow(
    clippy::too_many_arguments,
    reason = "each is a handle the reader shares"
)]
pub async fn spawn(
    config: &SignedFilesConfig,
    keys: SiteKeys,
    cursor_directory: &str,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    pressure: Option<Arc<UnifiedPressure>>,
    reported: Arc<Mutex<Reported>>,
    stop: CancellationToken,
) -> anyhow::Result<JoinHandle<anyhow::Result<()>>> {
    // The queue is built once, at the start.
    if pipeline.dlq_keeps() < config.largest_letter() {
        anyhow::bail!(
            "the dead-letter queue was started with settings that can't keep a signed file's \
             records whole, or its folder can't be written, so restart dfe-fetcher to read signed files"
        );
    }
    let sites = open(
        config,
        keys,
        cursor_directory,
        &pipeline,
        &metrics,
        pressure,
        &reported,
    )
    .await?;
    // Every site's reader acknowledges alike.
    if let Some(first) = sites.first() {
        pipeline.publish_guarantee("signed_files", first.receiver.ack_control());
    }
    info!(sites = sites.len(), path = %config.path.display(), "Reading signed files");
    Ok(pipeline.intake().spawn(run(sites, stop.child_token())))
}

/// Write the keys and open the reader of each site.
async fn open(
    config: &SignedFilesConfig,
    keys: SiteKeys,
    cursor_directory: &str,
    pipeline: &Arc<PipelineState>,
    metrics: &Arc<Metrics>,
    pressure: Option<Arc<UnifiedPressure>>,
    reported: &Mutex<Reported>,
) -> anyhow::Result<Vec<SiteReader>> {
    let (section, directory) = (config.clone(), cursor_directory.to_owned());
    tokio::task::spawn_blocking(move || section.write_keys(&directory, &keys)).await??;
    let count = u64::try_from(config.sites.len()).unwrap_or(u64::MAX).max(1);
    let share = pipeline.memory_guard().limit_bytes() / SHARE / count;
    let mut sites = Vec::with_capacity(config.sites.len());
    for (name, site) in &config.sites {
        let listen = config.listen(cursor_directory, name)?;
        let sending = Sending {
            pipeline: Arc::clone(pipeline),
            metrics: Arc::clone(metrics),
            site: rules(name, site),
            wait_warned_at: AtomicU64::new(0),
        };
        let pressure = pressure.clone();
        match SiteReader::open(&listen, sending, site, share, pressure, reported).await {
            Ok(reader) => sites.push(reader),
            Err(e) => {
                // Lets go of the state of each, for the next try.
                for reader in sites {
                    reader.receiver.close().await?;
                }
                return Err(e);
            }
        }
    }
    Ok(sites)
}

fn rules(name: &str, site: &SignedSite) -> Site {
    let pairs = site.writes.iter().flat_map(|writes| {
        let org = writes.org.as_str();
        writes.sources.iter().map(move |s| (org, s.as_str()))
    });
    Site::new(name, pairs)
}

/// Run every site until `stop`, or until one ends, which cancels `stop`. Answers
/// the first error.
async fn run(sites: Vec<SiteReader>, stop: CancellationToken) -> anyhow::Result<()> {
    let mut running = JoinSet::new();
    for site in sites {
        running.spawn(site.run(stop.clone()));
    }
    let mut first = Ok(());
    while let Some(ended) = running.join_next().await {
        if let Err(e) = ended.map_err(anyhow::Error::from).flatten() {
            if first.is_ok() {
                first = Err(e);
            } else {
                error!(error = %e, "signed files: another site's reader ended with an error");
            }
        }
    }
    first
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
    pressure: Option<Arc<UnifiedPressure>>,
    /// Holds one task at most.
    out: JoinSet<Sent>,
    waiting: Option<Group>,
    /// Payload bytes of the group out and of the one waiting.
    bytes: u64,
    /// The bytes the site holds at most, which its last record can run past.
    share: u64,
    limits: RecvLimits,
}

impl SiteReader {
    /// Open the reader of `site`, which holds up to `share` bytes.
    async fn open(
        listen: &SignedFilesListenConfig,
        sending: Sending,
        site: &SignedSite,
        share: u64,
        pressure: Option<Arc<UnifiedPressure>>,
        reported: &Mutex<Reported>,
    ) -> anyhow::Result<Self> {
        let receiver = Arc::new(SignedFileReceiver::open(listen).await?);
        let name = sending.site.name();
        let gaps = Gaps::new(Arc::clone(&receiver), name, site, reported).await?;
        Ok(Self {
            receiver,
            sending: Arc::new(sending),
            gaps: Arc::new(gaps),
            pressure,
            out: JoinSet::new(),
            waiting: None,
            bytes: 0,
            share,
            limits: RecvLimits {
                max_records: GROUP_RECORDS,
                max_bytes: share.clamp(1, GROUP_BYTES),
            },
        })
    }

    /// Read until `stop`, which the end of this loop cancels too.
    async fn run(mut self, stop: CancellationToken) -> anyhow::Result<()> {
        let gaps = Arc::clone(&self.gaps);
        let read = {
            let _others = stop.clone().drop_guard();
            tokio::select! {
                read = self.read(&stop) => read,
                never = gaps.watch() => match never {},
            }
        };
        self.drain().await;
        let closed = self.receiver.close().await;
        read?;
        Ok(closed?)
    }

    async fn read(&mut self, stop: &CancellationToken) -> anyhow::Result<()> {
        let receiver = Arc::clone(&self.receiver);
        let limits = self.limits;
        loop {
            let is_open = self.is_open();
            let arriving = async {
                if is_open {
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

    /// Whether to take more records. The outputs' health is left out, since one
    /// site's missing topic makes an output unhealthy for all of them.
    fn is_open(&self) -> bool {
        self.has_room()
            && self.sending.pipeline.probe_ready()
            && !self.pressure.as_ref().is_some_and(|p| p.should_hold())
    }

    /// Whether another group stays under the share. A site that holds nothing
    /// always has room for one.
    fn has_room(&self) -> bool {
        let with_another = self.bytes.saturating_add(self.limits.max_bytes);
        self.waiting.is_none() && (self.bytes == 0 || with_another <= self.share)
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
    }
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
    wait_warned_at: AtomicU64,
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
            for (token, fault) in self.pipeline.dead_letter_whole(letters).await {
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

    /// Hold each of `rows` to the site's rules: those to send, and those to
    /// dead-letter.
    async fn check(&self, rows: Vec<Row>) -> (Vec<Outgoing<'_>>, Vec<Letter>) {
        let (now_ms, suffix) = (unix_now_ms(), self.pipeline.topic_suffix());
        let mut outgoing: Vec<Outgoing<'_>> = Vec::with_capacity(rows.len());
        let mut letters = Vec::new();
        for (at, Row { token, payload }) in rows.into_iter().enumerate() {
            if at % CHECKS_IN_A_TURN == 0 {
                tokio::task::yield_now().await;
            }
            match self.site.check(&payload, now_ms, &suffix) {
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
    use std::collections::BTreeMap;
    use std::path::Path;

    use metrics_util::debugging::DebugValue;
    use scalo::transport::filter::{FilterAction, FilterRule};
    use scalo::transport::{
        MemoryConfig, MemoryTransport, PayloadFormat, Record, RecordMeta, SendResult,
        SignedFileSender, TransportSender,
    };
    use tempfile::TempDir;

    use super::*;
    use crate::config::{Config, SharedConfig, SignedSiteWrites};
    use crate::metrics::recorded::{Recorder, carries};
    use crate::output::OutputManager;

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
        config.max_unpacked_bytes = 1024 * 1024;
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
        let sent = sender.send_batch(&records).await;
        assert!(matches!(sent, SendResult::Ok), "{sent:?}");
        sender.close().await.unwrap();
    }

    async fn opened(config: &SignedFilesConfig, pipeline: &Arc<PipelineState>) -> Vec<SiteReader> {
        let (metrics, reported) = (Arc::new(Metrics::new()), Mutex::default());
        let keys = config.read_keys().unwrap();
        open(config, keys, "", pipeline, &metrics, None, &reported)
            .await
            .unwrap()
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
            let stop = CancellationToken::new();
            let running = tokio::spawn(run(opened(&config, &pipeline).await, stop.clone()));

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
            stop.cancel();
            running.await.unwrap().unwrap();
            for name in names {
                assert_eq!(finished(&config, name).await, [(1, 1)], "{name}");
            }
        }
    }

    /// Either way the records out are sent for as long as one site's would be.
    #[tokio::test]
    async fn a_stop_or_one_sites_error_ends_every_site() {
        let names = ["north-1", "south-1", "west-1"];
        for (is_error, is_read) in [(true, true), (false, true), (false, false)] {
            let case = format!("error: {is_error}, read: {is_read}");
            let (dir, config) = folder(&names);
            let mut bytes = 0;
            for name in names {
                bytes += arrive(dir.path(), name, 100).await;
            }
            let output = full_output().await;
            let pipeline = pipeline_to(&output, 1024 * 1024 * 1024);
            let stop = CancellationToken::new();
            let sites = opened(&config, &pipeline).await;
            let first = Arc::clone(&sites[0].receiver);
            let running = tokio::spawn(run(sites, stop.clone()));
            holds_over(&pipeline, bytes - 1).await;

            if is_error {
                first.close().await.unwrap();
            } else {
                stop.cancel();
            }
            let ending =
                tokio::time::timeout(SHUTDOWN_RESEND_FOR + Duration::from_secs(3), running);
            let reading = async {
                if is_read {
                    let seen = read_slowly(&output, 300).await;
                    assert!(seen.values().all(|of| of.len() == 100), "{case}");
                }
            };
            let (ended, ()) = tokio::join!(ending, reading);
            let ended = ended.unwrap_or_else(|_| panic!("{case}: every site ends in time"));
            assert_eq!(ended.unwrap().is_err(), is_error, "{case}");
            let wanted: &[(u64, u64)] = if is_read { &[(1, 1)] } else { &[] };
            for name in &names[usize::from(is_error)..] {
                assert_eq!(finished(&config, name).await, wanted, "{case}: {name}");
            }
        }
    }

    /// A letter the queue doesn't hold isn't counted as dead-lettered.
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
        let mut wanted: Vec<(&str, &[(&str, &str)])> = vec![(series::DELIVERED, &north)];
        wanted.extend(labels[1..].iter().map(|l| (series::DEAD_LETTERED, &l[..])));

        for is_queue_on in [true, false] {
            let recorder = Recorder::new();
            let _recording = recorder.install();
            let (dir, config) = folder(&["north-1"]);
            let payloads = bodies
                .iter()
                .flat_map(|(count, body, _)| std::iter::repeat_n((*body).to_owned(), *count));
            arrive_with(dir.path(), "north-1", payloads).await;

            let mut queue = Config::default().dlq;
            queue.enabled = is_queue_on;
            queue.mode = scalo::dlq::DlqMode::FileOnly;
            queue.file.path = dir.path().join("dlq");
            let queue =
                scalo::dlq::Dlq::spawn(&queue, "dfe-fetcher", None, CancellationToken::new())
                    .unwrap();
            let output = MemoryTransport::new(&MemoryConfig {
                filters_out: vec![FilterRule {
                    expression: r#"id == "r""#.into(),
                    action: FilterAction::Dlq,
                }],
                ..MemoryConfig::default()
            })
            .unwrap();
            let metrics = Arc::new(Metrics::new());
            let pipeline = Arc::new(PipelineState::for_tests_with_dlq(
                SharedConfig::new(Config::default()),
                Arc::clone(&metrics),
                Some(OutputManager::memory(Arc::new(output))),
                queue,
            ));
            let mut reported = Reported::default();
            reported.serve(&config);
            let stop = CancellationToken::new();
            let reported = Mutex::new(reported);
            let sites = open(
                &config,
                config.read_keys().unwrap(),
                "",
                &pipeline,
                &metrics,
                None,
                &reported,
            );
            let running = tokio::spawn(run(sites.await.unwrap(), stop.clone()));

            let mut counts = vec![0; wanted.len()];
            let mut last_finished = 0.0_f64;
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
            stop.cancel();
            running.await.unwrap().unwrap();
            read();

            let mut expected = vec![3];
            expected.extend(
                bodies[1..]
                    .iter()
                    .map(|(count, ..)| if is_queue_on { *count as u64 } else { 0 }),
            );
            assert_eq!(counts, expected, "queue on: {is_queue_on}, of {wanted:?}");
            assert_eq!(last_finished > 0.0, is_queue_on);
        }
    }
}

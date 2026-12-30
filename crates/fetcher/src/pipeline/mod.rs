// Project:   dfe-fetcher
// File:      crates/fetcher/src/pipeline/mod.rs
// Purpose:   The shared pipeline state: enrichment, the outputs, the DLQ, readiness
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Pipeline state and orchestration.
//!
//! [`PipelineState`] is what every producer of records shares: the one
//! enrichment implementation (`_source`, `_source_fetcher`, `_org_id`, the two
//! timestamps), the output transports, the dead-letter queue, the memory
//! guard and the readiness answer. Nothing here batches or retries: a
//! framework driver and an extractor both send through
//! [`crate::emit::Emitter`], which is the one delivery path. The data flow is
//! drawn in the README's architecture diagram.

use std::fmt::NumBuffer;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use bytes::Bytes;
use dfe_fetcher_core::batch::{Outbound, Refusal, Tenancy};
use dfe_fetcher_core::frame::{count_objects, split_array};
use scalo::dlq::{Dlq, DlqConfig, DlqEntry, DlqError, PlacementEnd, Screened};
use scalo::framing::{DecodeLimits, Framing, JsonConcat};
use scalo::grippo::json::{Edit, Members, Park, Spliced, Text, read_keys};
use scalo::logger::security;
use scalo::transport::KafkaConfig as ScaloKafkaConfig;
use scalo::transport::ack::EffectiveGuarantee;
use scalo::transport::{AckControl, AckKind, HeldAcks, SinkConfirmation};
use serde::Deserialize as _;
use serde::de::IgnoredAny;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{error, info, warn};

use crate::config::{Config, SharedConfig, largest_kept_whole};
use crate::error::{Error, Result};
use crate::metrics::{DroppedDeadLetter, Metrics};
use crate::output::{OutputManager, Taken};
use scalo::memory::{MemoryGuard, MemoryGuardConfig};

/// Metadata keys `enrich_record` stamps on every record.
///
/// They are reserved: a payload that already carries one has its value moved
/// aside rather than duplicated. Two top-level keys of the same name make the
/// loader's ClickHouse JSON column reject the whole record ("Duplicate path
/// found during parsing JSON object"), and a rejected record is not
/// dead-lettered -- it is lost. A fetched `_org_id` is moved aside the same
/// way, so a record cannot name its own tenant. A payload that may carry one
/// and does not parse cannot be rebuilt, so it is refused and never sent.
const RESERVED_KEYS: [&str; 5] = [
    "_timestamp_fetcher",
    "_timestamp_received",
    "_source",
    "_source_fetcher",
    "_org_id",
];

/// What [`is_plain_object`] searches for: how every reserved key opens, then
/// one prefix per reserved-key family.
static RESERVED_KEY_FINDERS: LazyLock<[memchr::memmem::Finder<'static>; 4]> = LazyLock::new(|| {
    [
        memchr::memmem::Finder::new(b"\"_"),
        memchr::memmem::Finder::new(b"\"_source"),
        memchr::memmem::Finder::new(b"\"_timestamp_"),
        memchr::memmem::Finder::new(b"\"_org_id"),
    ]
});

/// The UTF-8 byte-order mark some writers put before a JSON document.
const UTF8_BOM: &[u8] = b"\xEF\xBB\xBF";

/// Render a string as a quoted JSON string literal, escaping included.
///
/// The append path interpolates the source names into JSON text, so serde has
/// to own the escaping or a quote or backslash in a name breaks the record.
fn json_string_literal(s: &str) -> String {
    // Value's Display has no failure case, so nothing here can fall back to an
    // empty literal and blank `_source`, the field dfe-loader routes on.
    serde_json::Value::String(s.to_owned()).to_string()
}

/// The names and the org one enrich pass stamps, escaped once as JSON literals.
///
/// They are constant for a whole batch while [`PipelineState::enrich_record_with`]
/// runs per record, so the escaping is done here and the append path borrows
/// the result.
pub struct Stamp<'a> {
    /// The DFE source name, the value of `_source`.
    dfe_source: &'a str,
    /// The producing fetcher source, the value of `_source_fetcher`.
    source: &'a str,
    /// The org the record belongs to, the value of `_org_id`.
    org: &'a str,
    /// `dfe_source` as a quoted, escaped JSON string literal.
    dfe_source_literal: String,
    /// `source` as a quoted, escaped JSON string literal.
    source_literal: String,
    /// `org` as a quoted, escaped JSON string literal.
    org_literal: String,
}

impl<'a> Stamp<'a> {
    /// Escape the names and the org as JSON string literals, once for the batch.
    #[must_use]
    pub fn new(dfe_source: &'a str, source: &'a str, org: &'a str) -> Self {
        Self {
            dfe_source,
            source,
            org,
            dfe_source_literal: json_string_literal(dfe_source),
            source_literal: json_string_literal(source),
            org_literal: json_string_literal(org),
        }
    }

    /// The most bytes the stamp adds to one record.
    fn added_bytes(&self) -> usize {
        // 86 bytes of key text and two timestamps of at most 20 digits fit in 160.
        160 + self.dfe_source_literal.len() + self.source_literal.len() + self.org_literal.len()
    }
}

/// Rebuild the record behind `members`, which is checked and carries one or
/// more [`RESERVED_KEYS`].
///
/// Each reserved key takes the fetcher's value in place, and every value the
/// payload brought under it is parked as `<key>_original` (then `_2`, `_3`),
/// so each key appears once and nothing the record carried is lost. Every
/// other member keeps its bytes.
fn rewrite_reserved_keys(
    members: &mut Members<'_, '_>,
    now_ms: u64,
    stamp: &Stamp<'_>,
) -> Option<Vec<u8>> {
    metrics::counter!("dfe_fetcher_reserved_key_rewrites_total").increment(1);
    let mut digits = NumBuffer::new();
    let now = Text::json(now_ms.format_into(&mut digits)).ok()?;
    // In RESERVED_KEYS order.
    let values = [
        now,
        now,
        Text::string(stamp.dfe_source),
        Text::string(stamp.source),
        Text::string(stamp.org),
    ];
    let edits: [Edit<'_>; 5] =
        std::array::from_fn(|i| Edit::set(RESERVED_KEYS[i], values[i], Park::Always("_original")));
    let mut out = Vec::new();
    let unchanged = match members.splice(&edits, &mut out).ok()? {
        Spliced::Written(_) => None,
        Spliced::Unchanged(same) => Some(same),
    };
    Some(unchanged.map_or(out, <[u8]>::to_vec))
}

/// Whether `raw` is on one line, opens an object that its last byte closes and
/// names no reserved key.
///
/// It reads quotes and braces and checks no other syntax. `false` sends `raw`
/// to the full read, so a reserved name in a value costs only that read.
fn is_plain_object(raw: &[u8]) -> bool {
    let Some(inner) = raw.strip_prefix(b"{") else {
        return false;
    };
    // A key spelled with an escape matches none of the finders.
    matches!(inner.trim_ascii_start().first(), Some(b'"' | b'}'))
        && memchr::memchr3(b'\\', b'\n', b'\r', inner).is_none()
        && !may_name_reserved_key(inner)
        && object_end(raw) == Some(raw.len())
}

/// Whether a key or a string in `text`, which holds no escape, starts as a
/// reserved key does.
fn may_name_reserved_key(text: &[u8]) -> bool {
    let [underscore, families @ ..] = &*RESERVED_KEY_FINDERS;
    // Most records hold no name that opens with an underscore, so one search settles them.
    underscore.find(text).is_some_and(|at| {
        let text = &text[at..];
        families.iter().any(|family| family.find(text).is_some())
    })
}

/// Where the object `raw` opens ends, for a `raw` that holds no backslash.
fn object_end(raw: &[u8]) -> Option<usize> {
    let (mut depth, mut in_string, mut from) = (0_usize, false, 0);
    for at in memchr::memchr2_iter(b'{', b'}', raw) {
        in_string ^= odd_quotes(&raw[from..at]);
        from = at;
        if in_string {
            continue;
        }
        if raw[at] == b'{' {
            depth += 1;
        } else if depth <= 1 {
            return Some(at + 1);
        } else {
            depth -= 1;
        }
    }
    None
}

/// Whether `text` holds an odd number of quotes.
fn odd_quotes(text: &[u8]) -> bool {
    // A wrapped count keeps its parity, and a byte-wide one vectorises.
    let count = text
        .iter()
        .fold(0_u8, |n, &b| n.wrapping_add(u8::from(b == b'"')));
    count % 2 == 1
}

/// Stamp `raw`, one JSON object with nothing around it, on one line.
///
/// A line break in valid JSON sits between its tokens, so each becomes a space.
///
/// `None` when `raw` is anything but one object, or does not parse and is
/// `strict`, carries a reserved key or holds a line break.
fn stamp_object(raw: &[u8], now_ms: u64, stamp: &Stamp<'_>, strict: bool) -> Option<Bytes> {
    if !strict && is_plain_object(raw) {
        let empty = raw[1..raw.len() - 1].trim_ascii_start().is_empty();
        return Some(Bytes::from(append_stamp(raw, empty, now_ms, stamp)));
    }
    let broken = memchr::memchr2(b'\n', b'\r', raw).is_some();
    read_keys(raw, |mut members| {
        let reserved = members
            .iter()
            .any(|member| RESERVED_KEYS.contains(&&*member.name()));
        if strict || broken || reserved {
            members.check().ok()?;
        }
        let mut out = if reserved {
            rewrite_reserved_keys(&mut members, now_ms, stamp)?
        } else {
            append_stamp(raw, members.is_empty(), now_ms, stamp)
        };
        if broken {
            for byte in &mut out {
                if matches!(byte, b'\n' | b'\r') {
                    *byte = b' ';
                }
            }
        }
        Some(Bytes::from(out))
    })
    .ok()?
}

/// The object `raw`, `empty` or not, with the stamp's keys added before the
/// closing brace it ends in.
fn append_stamp(raw: &[u8], empty: bool, now_ms: u64, stamp: &Stamp<'_>) -> Vec<u8> {
    let insert_pos = raw.len() - 1;
    let mut buf = Vec::with_capacity(raw.len() + stamp.added_bytes());
    buf.extend_from_slice(&raw[..insert_pos]);
    if !empty {
        buf.push(b',');
    }
    // Written straight into the record buffer, so the fast path allocates
    // once: the literals are escaped per batch and the timestamp formats
    // into a stack buffer.
    let mut digits = NumBuffer::new();
    let now_str = now_ms.format_into(&mut digits);
    buf.extend_from_slice(b"\"_timestamp_fetcher\":");
    buf.extend_from_slice(now_str.as_bytes());
    buf.extend_from_slice(b",\"_timestamp_received\":");
    buf.extend_from_slice(now_str.as_bytes());
    buf.extend_from_slice(b",\"_source\":");
    buf.extend_from_slice(stamp.dfe_source_literal.as_bytes());
    buf.extend_from_slice(b",\"_source_fetcher\":");
    buf.extend_from_slice(stamp.source_literal.as_bytes());
    buf.extend_from_slice(b",\"_org_id\":");
    buf.extend_from_slice(stamp.org_literal.as_bytes());
    buf.extend_from_slice(&raw[insert_pos..]);
    buf
}

/// Whether `text` opens as a JSON object, by its brace and the quote or brace
/// that follows it, whether or not the rest parses.
fn opens_object(text: &[u8]) -> bool {
    text.strip_prefix(b"{")
        .is_some_and(|rest| matches!(rest.trim_ascii_start().first(), Some(b'"' | b'}')))
}

/// `text` without the whitespace and the UTF-8 byte-order mark ahead of it.
fn past_padding(text: &[u8]) -> &[u8] {
    let text = text.trim_ascii_start();
    text.strip_prefix(UTF8_BOM)
        .unwrap_or(text)
        .trim_ascii_start()
}

/// Whether `text` opens with a whole JSON object, an array holding one, or an
/// array alone on its line, and how many bytes it took to tell.
fn read_json(text: &[u8]) -> (bool, usize) {
    let Some(opener @ (b'{' | b'[')) = text.first() else {
        return (false, 0);
    };
    let mut unread = text;
    let mut value = serde_json::Deserializer::from_reader(&mut unread);
    let parsed = IgnoredAny::deserialize(&mut value).is_ok();
    let read = text.len() - unread.len();
    let alone = || {
        let after = unread.iter().find(|b| !matches!(b, b' ' | b'\t'));
        matches!(after, None | Some(b'\n' | b'\r'))
    };
    let json = parsed && (*opener == b'{' || holds_object(&text[..read]) || alone());
    (json, read)
}

/// Whether the valid `json` has an object in it, by a brace outside its strings.
fn holds_object(json: &[u8]) -> bool {
    let (mut in_string, mut escaped) = (false, false);
    json.iter().any(|byte| {
        if escaped {
            escaped = false;
            return false;
        }
        match byte {
            b'\\' => escaped = true,
            b'"' => in_string = !in_string,
            b'{' => return !in_string,
            _ => {}
        }
        false
    })
}

/// Whether a binary row is JSON: the row as a whole, trimmed, opens as it.
#[must_use]
pub fn holds_json(text: &[u8]) -> bool {
    read_json(past_padding(text)).0
}

/// Whether a line of `text` opens as [`holds_json`] reads it.
///
/// Log text that opens with a bracketed level or pid holds none.
fn holds_json_line(text: &[u8]) -> bool {
    let mut rest = text;
    // Nested openers can each read to the end, so text that takes more than
    // this many bytes to rule out counts as JSON.
    let mut budget = text.len().saturating_mul(4);
    loop {
        let line = past_padding(rest);
        let (json, read) = read_json(line);
        if json {
            return true;
        }
        let Some(left) = budget.checked_sub(read) else {
            return true;
        };
        budget = left;
        match memchr::memchr2(b'\n', b'\r', line) {
            Some(end) => rest = &line[end + 1..],
            None => return false,
        }
    }
}

/// What one split record holds beside its stamped bytes, from its frame to the
/// send.
const RECORD_BYTES: usize = 400;

/// A payload that is not one JSON object, its records counted and none framed.
#[derive(Debug)]
pub struct Unsplit {
    payload: Bytes,
    /// `None` when the payload goes out as one row.
    records: Option<usize>,
}

impl Unsplit {
    fn new(payload: Bytes) -> Self {
        let body = trimmed(&payload);
        let records = match body.first() {
            Some(b'[') => count_objects(body),
            Some(b'{') => count_objects(body).filter(|records| *records > 1),
            _ => None,
        };
        Self { payload, records }
    }

    /// The memory its records take once `stamp` is on each, 0 when it goes out
    /// as one row.
    #[must_use]
    pub fn split_bytes(&self, stamp: &Stamp<'_>) -> u64 {
        self.records.map_or(0, |records| {
            (self.payload.len() + records * (RECORD_BYTES + stamp.added_bytes())) as u64
        })
    }

    /// The payload whole, for the dead-letter queue, when its records do not
    /// fit in the memory limit.
    pub fn over_budget(self, source: &str) -> Enriched {
        refused(self.payload, source, Refusal::Budget)
    }
}

/// `raw` without the byte-order mark and the whitespace around it.
fn trimmed(raw: &[u8]) -> &[u8] {
    raw.strip_prefix(UTF8_BOM).unwrap_or(raw).trim_ascii()
}

pub(crate) fn unix_now_ms() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
    )
    .unwrap_or(u64::MAX)
}

/// The elements of the JSON array `body` when every one is an object, or
/// `None` when it is anything else.
fn split_objects(body: &Bytes) -> Option<Vec<Bytes>> {
    let elements = split_array(body, 0, body.len()).ok()?;
    elements
        .iter()
        .all(|element| element.first() == Some(&b'{') && element.last() == Some(&b'}'))
        .then_some(elements)
}

/// The records of `body` when it is two or more JSON objects back to back, on
/// one line or several, with only whitespace between them, or `None` when it
/// is anything else.
fn split_several(body: &Bytes) -> Option<Vec<Bytes>> {
    let decoded = JsonConcat.decode(body, &DecodeLimits::UNBOUNDED).ok()?;
    let records = decoded.records;
    if records.len() < 2
        || !decoded.malformed.is_empty()
        || records.iter().any(|record| record.first() != Some(&b'{'))
    {
        return None;
    }
    Some(
        records
            .into_iter()
            .map(|record| body.slice_ref(record))
            .collect(),
    )
}

/// One stamped object per record of a split body. A record that does not parse
/// refuses the body whole for `refusal`, so the dead letter holds it as fetched.
fn stamp_each(
    payload: Bytes,
    records: &[Bytes],
    now_ms: u64,
    stamp: &Stamp<'_>,
    refusal: Refusal,
) -> Enriched {
    let parts: Option<Vec<(Bytes, u64)>> = records
        .iter()
        .map(|record| {
            stamp_object(record, now_ms, stamp, true).map(|stamped| (stamped, record.len() as u64))
        })
        .collect();
    let Some(parts) = parts else {
        return refused(payload, stamp.source, refusal);
    };
    tracing::trace!(
        source = stamp.source,
        original_bytes = payload.len(),
        records = parts.len(),
        "Body split into stamped objects"
    );
    Enriched::Split(parts)
}

/// What enriching one record made of it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use]
pub enum Enriched {
    /// One row, and what became of its org stamp.
    One(Bytes, Tenancy),
    /// A JSON array whose every element is an object, or a body of two or
    /// more objects back to back, as one stamped object per record in order,
    /// each with its length before the stamp.
    Split(Vec<(Bytes, u64)>),
}

impl Enriched {
    /// The rows the record from `source` goes out as on `topic`, to `route`
    /// when one matched. One row counts `ingested`, the record's length as fetched,
    /// and each element of a split counts its own length before the stamp.
    pub fn into_rows(
        self,
        topic: &str,
        source: &Arc<str>,
        ingested: u64,
        route: Option<Arc<[Arc<str>]>>,
    ) -> impl Iterator<Item = Outbound> + use<> {
        let topic: Arc<str> = Arc::from(topic);
        let source = Arc::clone(source);
        let row = move |payload: Bytes, ingested_bytes: u64, tenancy: Tenancy| Outbound {
            topic: Arc::clone(&topic),
            source: Arc::clone(&source),
            payload,
            route: route.clone(),
            ingested_bytes,
            tenancy,
        };
        let (one, split) = match self {
            Enriched::One(payload, tenancy) => (Some(row(payload, ingested, tenancy)), Vec::new()),
            Enriched::Split(parts) => (None, parts),
        };
        one.into_iter().chain(
            split
                .into_iter()
                .map(move |(payload, len)| row(payload, len, Tenancy::Stamped)),
        )
    }
}

/// A record holding JSON the stamp cannot reach, which is never sent.
#[cold]
fn refused(payload: Bytes, source: &str, refusal: Refusal) -> Enriched {
    if scalo::logger::log_debounced(&REFUSED_WARNED_AT, DLQ_LOG_EVERY_MS) {
        warn!(
            source,
            payload_bytes = payload.len(),
            reason = refusal.reason(),
            "A record could not be stamped with its org, so it is dead-lettered, never sent \
             (debounced, max 1/5s)"
        );
    }
    Enriched::One(payload, Tenancy::Refused(refusal))
}

/// How long shutdown waits for the extractors to deliver what they hold before
/// the outputs close. After the runtime's 5 s pre-stop delay it fits the 45 s
/// termination grace the deployment contract sets (`termination_grace_seconds`)
/// with room for the final flush, and Kubernetes' 30 s default too.
pub const INTAKE_DRAIN_DEADLINE: Duration = Duration::from_secs(20);

/// How long the DLQ's Kafka backend can take over one write, past `send_timeout_ms`.
const DLQ_PURGE_WAIT: Duration = Duration::from_secs(5);
/// Least time between two logs of a DLQ fault that repeats every write.
const DLQ_LOG_EVERY_MS: u64 = 5_000;
/// When a dead letter no DLQ backend can hold was last logged.
static DLQ_REFUSED_WARNED_AT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// When a failed DLQ write was last logged.
static DLQ_WRITE_FAILED_AT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// When a record the stamp could not reach was last logged.
static REFUSED_WARNED_AT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// One record for the dead-letter queue.
#[derive(Debug, Clone)]
pub struct DeadLetter {
    /// The topic the record was bound for.
    pub topic: Arc<str>,
    /// The connection and unit, or the intake, it came from.
    pub source: Arc<str>,
    /// Whether the fetcher stamped it, so its stamps can be believed.
    pub stamped: bool,
    /// The record as it would have been sent.
    pub payload: Bytes,
    /// Why it was not sent.
    pub reason: String,
}

impl DeadLetter {
    /// The letter as the DLQ writes it, with a destination only where it has a
    /// topic.
    fn entry(&self) -> DlqEntry {
        let entry = DlqEntry::new("dfe-fetcher", &self.reason, self.payload.to_vec());
        if self.topic.is_empty() {
            return entry;
        }
        entry.with_destination(&*self.topic)
    }

    /// When a stamped record was fetched, for the log line of one that is
    /// dropped. Empty for one the fetcher did not stamp, because a field of
    /// that name is then the sender's.
    #[must_use]
    pub fn fetched_at(&self) -> String {
        if !self.stamped {
            return String::new();
        }
        serde_json::from_slice::<serde_json::Value>(&self.payload)
            .ok()
            .and_then(|record| record["_timestamp_fetcher"].as_i64())
            .and_then(chrono::DateTime::from_timestamp_millis)
            .map(|at| at.to_rfc3339())
            .unwrap_or_default()
    }
}

/// The writes to the DLQ now. scalo makes them one at a time.
struct DlqLine {
    /// How long one can take, from the settings the DLQ was started with.
    one: Duration,
    writes: AtomicU32,
}

/// A place in a [`DlqLine`], given up when dropped.
struct InLine<'l>(&'l AtomicU32);

impl Drop for InLine<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl DlqLine {
    fn new(dlq: &DlqConfig) -> Self {
        let send = Duration::from_millis(dlq.kafka.send_timeout_ms);
        Self {
            one: send.saturating_add(DLQ_PURGE_WAIT),
            writes: AtomicU32::new(0),
        }
    }

    /// Join the line. Answers how long this write can take after those ahead.
    fn join(&self) -> (InLine<'_>, Duration) {
        let ahead = self.writes.fetch_add(1, Ordering::Relaxed);
        let hold = self.one.saturating_mul(ahead.saturating_add(1));
        (InLine(&self.writes), hold)
    }
}

/// Whether a file can be written in `folder`, which is made where it's missing.
fn takes_files(folder: &std::path::Path) -> bool {
    std::fs::create_dir_all(folder)
        .and_then(|()| tempfile::tempfile_in(folder))
        .is_ok()
}

/// An intake's acknowledgement in the shape scalo's guarantee reads. Enabled,
/// it answers only once its records are delivered or held by the DLQ: a
/// scheduled source advances its cursor then (`Pull`), the ingest listener
/// answers then (`Push`).
#[derive(Debug, Clone, Copy)]
pub struct IntakeAcks {
    /// How the intake acknowledges.
    pub kind: AckKind,
    /// Whether it holds its acknowledgement until delivery.
    pub enabled: bool,
}

impl AckControl for IntakeAcks {
    fn enabled(&self) -> bool {
        self.enabled
    }

    fn arm(&self) {}

    fn is_armed(&self) -> bool {
        true
    }

    fn kind(&self) -> AckKind {
        self.kind
    }

    fn held(&self) -> HeldAcks {
        HeldAcks::default()
    }
}

/// Each letter beside its entry in `dlq`, which takes its payload. A letter keeps
/// a payload that the entry has only a part of.
fn with_entries(
    dlq: &Dlq,
    letters: Vec<DeadLetter>,
) -> impl Iterator<Item = (DlqEntry, DeadLetter)> {
    letters.into_iter().map(|mut letter| {
        let entry = dlq.cap(letter.entry());
        if entry.payload.len() == letter.payload.len() {
            letter.payload = Bytes::new();
        }
        (entry, letter)
    })
}

/// `letter` with the payload that its `entry` took.
fn whole_again(entry: DlqEntry, mut letter: DeadLetter) -> DeadLetter {
    if letter.payload.is_empty() {
        letter.payload = entry.payload.into();
    }
    letter
}

/// Log a write of `records` letters that failed, and answer its error.
fn write_failed(dlq_err: DlqError, records: usize) -> Error {
    if scalo::logger::log_debounced(&DLQ_WRITE_FAILED_AT, DLQ_LOG_EVERY_MS) {
        error!(
            error = %dlq_err,
            records,
            "The DLQ refused a dead-letter write, so its records stay undelivered (debounced, max 1/5s)"
        );
    }
    dlq_err.into()
}

/// Where a dead-letter write ended up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum DeadLettered {
    /// A DLQ backend confirmed it holds every record it could take. The
    /// `dropped` ones no backend can ever hold (over every ceiling) were left
    /// out and counted in `pipeline_dead_letters_dropped_total`.
    Held {
        /// Records no DLQ backend can hold.
        dropped: u64,
    },
    /// No DLQ is configured, so nothing holds them.
    NoQueue,
}

/// The scalo DLQ config, and the Kafka client config its Kafka backend is
/// built on.
///
/// When the output reaches the bus, the Kafka backend rides the SAME resolved
/// producer config as the output transport (`resolve_kafka_config`), so
/// dead-letters land on the broker the data uses. A gRPC-only fetcher has no
/// broker: its DLQ gets no Kafka backend and no client config, and dead
/// letters go to the file backend. A Kafka backend there queues every entry
/// for a broker nobody configured, and scalo's cascade never hands a queued
/// entry on to the file backend.
fn dlq_backends(config: &Config) -> (DlqConfig, Option<ScaloKafkaConfig>) {
    let dlq = config.runnable_dlq();
    if !config.output.uses_bus() {
        return (dlq, None);
    }
    (
        dlq,
        Some(crate::output::resolve_kafka_config(
            &config.output,
            &config.kafka,
        )),
    )
}

/// Shared pipeline state accessible from handlers and schedulers.
pub struct PipelineState {
    shared_config: SharedConfig,
    output: Option<Arc<OutputManager>>,
    memory_guard: Arc<MemoryGuard>,
    dlq: Option<Dlq>,
    /// The largest letter `dlq` keeps whole, 0 for none.
    dlq_keeps: usize,
    dlq_line: DlqLine,
    metrics: Arc<Metrics>,
    /// The extractor tasks shutdown waits for before the outputs close.
    intake: TaskTracker,
    /// Cancelled at shutdown, when a batch held for a backpressured output stops waiting.
    shutdown: CancellationToken,
}

impl PipelineState {
    /// Create new pipeline state.
    ///
    /// The `output` parameter is optional: pass `None` for tests or when
    /// output transports are not yet initialised. The [`Orchestrator`]
    /// creates the [`OutputManager`] asynchronously and injects it through
    /// this `output` parameter.
    ///
    /// # Errors
    ///
    /// Returns an error when the pipeline components cannot be built from the
    /// config, including [`Error::Dlq`] when the DLQ's config is refused or its
    /// only backend is a file that can't open.
    pub fn new(
        shared_config: SharedConfig,
        metrics: Arc<Metrics>,
        output: Option<OutputManager>,
        shutdown: CancellationToken,
    ) -> Result<Self> {
        let config = shared_config.get();
        let memory_guard = Arc::new(MemoryGuard::new(MemoryGuardConfig::default()));

        // A file that is the only backend and can't open stops the start, and any other backend
        // that can't start is left out.
        let mut dlq_keeps = 0;
        let dlq = if config.dlq.enabled {
            let (dlq_config, dlq_kafka) = dlq_backends(&config);
            if takes_files(&dlq_config.file.path) {
                dlq_keeps = largest_kept_whole(&dlq_config);
            }
            Some(Dlq::spawn(
                &dlq_config,
                "dfe-fetcher",
                dlq_kafka.as_ref(),
                shutdown.clone(),
            )?)
        } else {
            None
        };

        Ok(Self {
            shared_config,
            output: output.map(Arc::new),
            memory_guard,
            dlq,
            dlq_keeps,
            dlq_line: DlqLine::new(&config.dlq),
            metrics,
            intake: TaskTracker::new(),
            shutdown,
        })
    }

    /// Lease buffered bytes on `guard`, the runtime's own, in place of the
    /// auto-detected one.
    #[must_use]
    pub fn with_memory_guard(mut self, guard: Arc<MemoryGuard>) -> Self {
        self.memory_guard = guard;
        self
    }

    /// State whose memory guard counts only reserved bytes.
    ///
    /// `new` auto-detects usage from the cgroup, so a readiness assertion there
    /// measures the whole container rather than this pipeline.
    #[cfg(test)]
    pub(crate) fn for_tests(
        shared_config: SharedConfig,
        metrics: Arc<Metrics>,
        output: Option<OutputManager>,
    ) -> Self {
        Self {
            shared_config,
            output: output.map(Arc::new),
            memory_guard: Arc::new(MemoryGuard::with_usage_source(
                scalo::memory::MemoryGuardConfig {
                    limit_bytes: 1_073_741_824,
                    ..Default::default()
                },
                scalo::memory::UsageSource::Reservations,
            )),
            dlq: None,
            dlq_keeps: usize::MAX,
            dlq_line: DlqLine::new(&DlqConfig::default()),
            metrics,
            intake: TaskTracker::new(),
            shutdown: CancellationToken::new(),
        }
    }

    /// State as [`Self::for_tests`], with `dlq` as its dead-letter queue.
    #[cfg(test)]
    pub(crate) fn for_tests_with_dlq(
        shared_config: SharedConfig,
        metrics: Arc<Metrics>,
        output: Option<OutputManager>,
        dlq: Dlq,
    ) -> Self {
        Self {
            dlq: Some(dlq),
            ..Self::for_tests(shared_config, metrics, output)
        }
    }

    /// This state with a memory limit of `limit_bytes`, counting only reserved
    /// bytes.
    #[cfg(test)]
    pub(crate) fn limited_to(self, limit_bytes: u64) -> Self {
        self.with_memory_guard(Arc::new(MemoryGuard::with_usage_source(
            scalo::memory::MemoryGuardConfig {
                limit_bytes,
                ..Default::default()
            },
            scalo::memory::UsageSource::Reservations,
        )))
    }

    /// The smallest memory limit under which `payload`, posted for `source`
    /// from `fetcher_source`, is split.
    #[cfg(test)]
    pub(crate) fn limit_to_split(
        &self,
        source: &str,
        fetcher_source: &str,
        payload: &Bytes,
    ) -> u64 {
        let org = self.org_id();
        let stamp = Stamp::new(source, fetcher_source, &org);
        let unsplit = self
            .enrich_whole(payload.clone(), &stamp)
            .expect_err("a payload of several objects");
        unsplit.split_bytes(&stamp).div_ceil(5) * 8
    }

    /// The extractor tasks shutdown drains: a task spawned here keeps the
    /// outputs open until it finishes or [`INTAKE_DRAIN_DEADLINE`] passes.
    pub fn intake(&self) -> &TaskTracker {
        &self.intake
    }

    /// The token cancelled at shutdown.
    pub fn shutdown(&self) -> &CancellationToken {
        &self.shutdown
    }

    /// Get the current configuration.
    pub fn config(&self) -> Config {
        self.shared_config.get()
    }

    /// The configured topic suffix.
    ///
    /// Reads the one field under the lock: `config()` clones the whole `Config`,
    /// including every source block and destination, and the extractors call
    /// this per batch and per line.
    pub fn topic_suffix(&self) -> String {
        self.shared_config.with(|c| c.topic_suffix().to_owned())
    }

    /// Get the shared config handle.
    pub fn shared_config(&self) -> SharedConfig {
        self.shared_config.clone()
    }

    /// Whether the scheduler may fetch: the probe passes and every default
    /// transport is healthy, since a send needs each of them to take the record.
    pub fn is_ready(&self) -> bool {
        if !self.probe_ready() {
            return false;
        }

        if let Some(ref output) = self.output
            && !output.defaults_healthy()
        {
            return false;
        }

        true
    }

    /// The fetcher's own part of `/readyz`: memory pressure. scalo adds the
    /// components in its health registry, so `/readyz` is also 503 while
    /// `transport:kafka` is unhealthy, as it is until a broker answers.
    pub fn probe_ready(&self) -> bool {
        !self.memory_guard.under_pressure()
    }

    /// The org every record this instance emits belongs to: the configured
    /// `org_id`, else `default_org_id`.
    pub fn org_id(&self) -> String {
        self.shared_config.with(|c| c.stamped_org().to_owned())
    }

    /// The org a record that carries no `_org_id` counts for usage under:
    /// `default_org_id`. Usage measures ingest into the platform, so it counts
    /// such a record though the loader refuses it.
    pub fn default_org_id(&self) -> String {
        self.shared_config.with(|c| c.default_org_id.clone())
    }

    /// Enrich a record with fetcher metadata.
    ///
    /// `_source` is the DFE source name (the topic without its suffix), the field
    /// dfe-loader routes and filters on. `_source_fetcher` names the producer,
    /// and `_org_id` is [`Self::org_id`].
    ///
    /// The fetcher's value wins for every reserved metadata key -- the loader
    /// routes on `_source`, so the DFE source name must be the one that survives
    /// -- and whatever the payload carried under that name is kept as
    /// `<key>_original`, or the next free `<key>_original_<n>` when that name is
    /// taken too.
    ///
    /// This reads the org and escapes the names on every call. A batch that
    /// shares them builds a [`Stamp`] once and calls
    /// [`Self::enrich_record_with`].
    pub fn enrich_record(&self, payload: Bytes, dfe_source: &str, source: &str) -> Enriched {
        let org = self.org_id();
        self.enrich_record_with(payload, &Stamp::new(dfe_source, source, &org))
    }

    /// Enrich a record against a stamp already escaped for the whole batch.
    ///
    /// Same contract as [`Self::enrich_record`], minus the per-record escaping.
    ///
    /// A JSON array whose every element is an object, and a body of two or
    /// more objects and nothing else, on one line or several, come back
    /// [`Enriched::Split`], one stamped object per record.
    /// A scalar or plain text comes back [`Tenancy::Unstamped`] and unchanged.
    /// The loader refuses such a row, and its usage counts under
    /// `default_org_id`, since usage measures ingest into the platform rather
    /// than what the loader stores.
    /// Any other record that opens as an object or has a line of JSON comes back
    /// [`Tenancy::Refused`] and unchanged, for the reason its [`Refusal`] gives.
    /// A stamped row is one line, without the whitespace or the UTF-8
    /// byte-order mark that was around it.
    pub fn enrich_record_with(&self, payload: Bytes, stamp: &Stamp<'_>) -> Enriched {
        match self.enrich_whole(payload, stamp) {
            Ok(one) => one,
            Err(unsplit) => self.enrich_split(unsplit, stamp),
        }
    }

    /// [`Self::enrich_record_with`] for a payload that is one JSON object.
    ///
    /// # Errors
    ///
    /// Returns any other payload with its records counted, so a caller can
    /// charge [`Unsplit::split_bytes`] before [`Self::enrich_split`].
    pub fn enrich_whole(
        &self,
        payload: Bytes,
        stamp: &Stamp<'_>,
    ) -> std::result::Result<Enriched, Unsplit> {
        let body = trimmed(&payload);
        let now_ms = unix_now_ms();
        if body.first() == Some(&b'{')
            && let Some(enriched) = stamp_object(body, now_ms, stamp, false)
        {
            tracing::trace!(
                source = stamp.source,
                original_bytes = payload.len(),
                enriched_bytes = enriched.len(),
                timestamp_fetcher = now_ms,
                "Record enriched with fetcher metadata"
            );
            return Ok(Enriched::One(enriched, Tenancy::Stamped));
        }
        Err(Unsplit::new(payload))
    }

    /// The rest of [`Self::enrich_record_with`], for what
    /// [`Self::enrich_whole`] returned.
    pub fn enrich_split(&self, unsplit: Unsplit, stamp: &Stamp<'_>) -> Enriched {
        let source = stamp.source;
        let Unsplit { payload, records } = unsplit;
        let body = trimmed(&payload);
        let split = match body.first() {
            Some(b'{') if records.is_some() => {
                split_several(&payload.slice_ref(body)).map(|r| (r, Refusal::Object))
            }
            Some(b'[') if records.is_some() => {
                split_objects(&payload.slice_ref(body)).map(|r| (r, Refusal::Array))
            }
            _ => None,
        };
        if let Some((records, refusal)) = split {
            return stamp_each(payload, &records, unix_now_ms(), stamp, refusal);
        }
        if opens_object(body) {
            return refused(payload, source, Refusal::Object);
        }
        let first = body.strip_prefix(b"[").map(<[u8]>::trim_ascii_start);
        if first.is_some_and(opens_object) {
            return refused(payload, source, Refusal::Array);
        }
        if holds_json_line(body) {
            return refused(payload, source, Refusal::Text);
        }
        tracing::trace!(
            source,
            payload_bytes = payload.len(),
            "Enrich skipped -- payload is not a JSON object or an array of objects"
        );
        Enriched::One(payload, Tenancy::Unstamped)
    }

    /// Send one record to every default transport not yet marked in `taken`,
    /// with no dead-lettering and no memory lease: the emitter accounts for
    /// both itself.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] when no output is configured, otherwise the
    /// transport's own error.
    pub async fn send_all(&self, topic: &str, payload: Bytes, taken: &mut Taken) -> Result<()> {
        let Some(ref output) = self.output else {
            return Err(Error::Config("Output transport not configured".into()));
        };
        output.send_all_but(topic, payload, taken).await
    }

    /// Whether the default outputs take a block in one go.
    #[must_use]
    pub fn sends_blocks(&self) -> bool {
        self.output.as_ref().is_some_and(|o| o.sends_blocks())
    }

    /// Send a block to the default outputs, one answer a record, as
    /// [`OutputManager::send_block`] does.
    pub async fn send_block(
        &self,
        records: &[(Arc<str>, Bytes)],
        taken: &mut [Taken],
    ) -> Vec<Result<()>> {
        let Some(ref output) = self.output else {
            return records
                .iter()
                .map(|_| Err(Error::Config("Output transport not configured".into())))
                .collect();
        };
        output.send_block(records, taken).await
    }

    /// Send one record to named destinations, as [`Self::send_all`] does. A
    /// bus destination naming its own topic gets the suffix in force
    /// appended, as a source's topic does.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] when no output is configured, otherwise the
    /// destination's own error.
    pub async fn send_to(
        &self,
        destinations: &[&str],
        topic: &str,
        payload: Bytes,
        taken: &mut Taken,
    ) -> Result<()> {
        let Some(ref output) = self.output else {
            return Err(Error::Config("Output transport not configured".into()));
        };
        let suffix = self.topic_suffix();
        output
            .send_to(destinations, topic, &suffix, payload, taken)
            .await
    }

    /// Write `letters` to the dead-letter queue and wait until a backend holds
    /// every one, so a caller counts a record handled only once it is durable.
    ///
    /// A letter no backend can ever hold (over the Kafka DLQ's ceiling once
    /// encoded, or refused by its broker for its size) is dropped and counted,
    /// since no retry could land it and it would hold its source for good.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Dlq`] when no backend confirmed the write in the time
    /// one has for it. That can clear, so nothing in `letters` may then be
    /// counted as handled, and the caller holds and retries.
    pub async fn dead_letter(&self, letters: Vec<DeadLetter>) -> Result<DeadLettered> {
        let Some(dlq) = self.dlq.as_ref().filter(|d| d.is_enabled()) else {
            return Ok(DeadLettered::NoQueue);
        };
        let records = letters.len();
        let entries: Vec<(DlqEntry, DeadLetter)> = with_entries(dlq, letters).collect();
        let (_place, hold) = self.dlq_line.join();
        let give_up = Instant::now().checked_add(hold);
        let placement = dlq
            .place_confirmed(entries, give_up, std::future::pending())
            .await;
        if placement.end != PlacementEnd::Settled {
            let dlq_err = match placement.end {
                PlacementEnd::Closed => DlqError::Closed,
                _ => DlqError::AllBackendsFailed(format!("no write confirmed in {hold:?}")),
            };
            return Err(write_failed(dlq_err, records));
        }
        let placed = placement.placed.into_iter().map(|(_, letter)| letter);
        let dropped = placement.dropped.into_iter();
        let dropped = dropped.map(|dropped| whole_again(dropped.entry, dropped.tag));
        Ok(self.count_dead_letters(placed, dropped))
    }

    /// [`Self::dead_letter`] in one attempt, for an intake whose client waits
    /// on the answer.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Dlq`] when that attempt failed.
    pub async fn dead_letter_once(&self, letters: Vec<DeadLetter>) -> Result<DeadLettered> {
        let Some(dlq) = self.dlq.as_ref().filter(|d| d.is_enabled()) else {
            return Ok(DeadLettered::NoQueue);
        };
        let records = letters.len();
        let Screened {
            mut writable,
            refused,
        } = dlq.screen(with_entries(dlq, letters));
        let refused = refused.into_iter();
        let mut dropped: Vec<DeadLetter> = refused.map(|r| whole_again(r.entry, r.tag)).collect();
        if !writable.is_empty() {
            let _place = self.dlq_line.join();
            let entries = writable.iter().map(|(entry, _)| entry.clone()).collect();
            match dlq.write_confirmed(entries).await {
                Ok(()) => {}
                Err(DlqError::Refused(over)) => {
                    let (gone, kept): (Vec<_>, Vec<_>) = writable
                        .into_iter()
                        .partition(|(entry, _)| over.contains(entry));
                    let gone = gone.into_iter();
                    dropped.extend(gone.map(|(entry, letter)| whole_again(entry, letter)));
                    writable = kept;
                }
                Err(dlq_err) => return Err(write_failed(dlq_err, records)),
            }
        }
        let placed = writable.into_iter().map(|(_, letter)| letter);
        Ok(self.count_dead_letters(placed, dropped))
    }

    /// Count and log the letters a write `placed`, and those no backend can hold.
    fn count_dead_letters(
        &self,
        placed: impl IntoIterator<Item = DeadLetter>,
        dropped: impl IntoIterator<Item = DeadLetter>,
    ) -> DeadLettered {
        let mut lost = 0;
        for letter in dropped {
            lost += 1;
            self.metrics
                .add_dead_letters_dropped(DroppedDeadLetter::TooLarge.as_str(), 1);
            if scalo::logger::log_debounced(&DLQ_REFUSED_WARNED_AT, DLQ_LOG_EVERY_MS) {
                error!(
                    source = %letter.source,
                    topic = %letter.topic,
                    fetched_at = letter.fetched_at(),
                    bytes = letter.payload.len(),
                    reason = %letter.reason,
                    "A dead letter no DLQ backend can hold was dropped. Counted in \
                     pipeline_dead_letters_dropped_total"
                );
            }
        }
        {
            use std::sync::atomic::AtomicU64;
            static DLQ_SAMPLES: AtomicU64 = AtomicU64::new(0);
            for letter in placed {
                self.metrics.inc_messages_dlq();
                security::record_dlq("transport_failure", &letter.reason, Some(&letter.topic));
                if scalo::logger::log_sampled(&DLQ_SAMPLES, 100) {
                    warn!(
                        topic = %letter.topic,
                        reason = %letter.reason,
                        total = DLQ_SAMPLES.load(Ordering::Relaxed),
                        "Message routed to DLQ after transport failure (sampled 1/100)"
                    );
                }
            }
        }
        DeadLettered::Held { dropped: lost }
    }

    /// The largest letter the dead-letter queue, as it was built at the start,
    /// keeps whole, 0 for none.
    pub(crate) fn dlq_keeps(&self) -> usize {
        self.dlq_keeps
    }

    /// Why [`Self::dead_letter_whole`] leaves a letter out.
    pub(crate) fn why_unplaced(&self) -> &'static str {
        match self.dlq.as_ref() {
            Some(dlq) if dlq.is_enabled() => "it's over the most the dead-letter queue keeps whole",
            _ => "the dead-letter queue is off",
        }
    }

    /// Write `letters`, each with the caller's tag, to the dead-letter queue
    /// whole, for as long as it takes a backend to hold them. The answer is the
    /// tags of those it holds. A letter it can't hold whole, or any where there
    /// is no queue, has its tag left out.
    pub async fn dead_letter_whole<T>(&self, letters: Vec<(DeadLetter, T)>) -> Vec<T> {
        let dlq = self.dlq.as_ref().filter(|dlq| dlq.is_enabled());
        let mut entries = Vec::with_capacity(letters.len());
        for (letter, tag) in letters {
            let entry = dlq.map(|dlq| dlq.cap(letter.entry()));
            if let Some(entry) = entry.filter(|e| e.payload.len() == letter.payload.len()) {
                entries.push((entry, (letter.reason, tag)));
            }
        }
        let mut held = Vec::with_capacity(entries.len());
        if let Some(dlq) = dlq {
            let _place = self.dlq_line.join();
            let placement = dlq
                .place_confirmed(entries, None, std::future::pending())
                .await;
            for (_, (reason, tag)) in placement.placed {
                self.metrics.inc_messages_dlq();
                security::record_dlq("relayed_record", &reason, None);
                held.push(tag);
            }
        }
        held
    }

    /// Publish `pipeline_delivery_guarantee{listener, guarantee, reason}`
    /// through scalo's `EffectiveGuarantee::publish_for` for one intake, whose
    /// source acknowledgement is `source` (`None` for one that holds nothing,
    /// such as a container's stdout), against what the outputs confirm.
    pub fn publish_guarantee(
        &self,
        listener: &str,
        source: Option<&dyn AckControl>,
    ) -> EffectiveGuarantee {
        let sink = self
            .output
            .as_ref()
            .map_or(SinkConfirmation::None, |o| o.confirms_delivery());
        let effective = EffectiveGuarantee::of(source, sink);
        effective.publish_for(listener);
        effective
    }

    /// Get memory guard for external access (scaling pressure, metrics).
    pub fn memory_guard(&self) -> &Arc<MemoryGuard> {
        &self.memory_guard
    }

    /// Check if the output can deliver a record.
    ///
    /// Returns `true` if no output is configured (nothing to fail) or if
    /// every default transport reports healthy. Used by the scaling pressure
    /// circuit-breaker gate.
    pub fn output_healthy(&self) -> bool {
        match self.output {
            Some(ref output) => output.defaults_healthy(),
            None => true,
        }
    }

    /// Update metrics snapshot.
    pub async fn update_metrics(&self, metrics: &Metrics) {
        metrics.set_memory_usage(
            self.memory_guard.current_bytes(),
            self.memory_guard.limit_bytes(),
        );
    }
}

/// Main pipeline orchestrator.
pub struct Orchestrator {
    state: Arc<PipelineState>,
    shared_config: SharedConfig,
    metrics: Arc<Metrics>,
    shutdown: CancellationToken,
}

impl Orchestrator {
    /// Create a new orchestrator with output transports initialised.
    ///
    /// Async because output transport creation (Kafka, gRPC) requires
    /// network connections. Pass a config with no brokers to skip
    /// output transport initialisation (tests, config-check).
    ///
    /// # Errors
    ///
    /// Returns an error when an output transport or the pipeline cannot be created.
    pub async fn new(
        config: Config,
        metrics: Arc<Metrics>,
        memory_guard: Arc<MemoryGuard>,
        shutdown: CancellationToken,
    ) -> Result<Self> {
        let shared_config = SharedConfig::new(config);
        let cfg = shared_config.get();

        // Create output manager if any output transports are configured
        let has_output_kafka = cfg
            .output
            .kafka
            .as_ref()
            .is_some_and(|k| !k.brokers.is_empty());
        let has_legacy_kafka = !cfg.kafka.brokers.is_empty();
        let has_grpc = cfg
            .output
            .grpc
            .as_ref()
            .is_some_and(|g| g.endpoint.is_some());

        let output = if has_output_kafka || has_legacy_kafka || has_grpc {
            Some(OutputManager::new(&cfg.output, &cfg.kafka).await?)
        } else {
            info!("No output transports configured, delivery disabled");
            None
        };

        let state = PipelineState::new(
            shared_config.clone(),
            Arc::clone(&metrics),
            output,
            shutdown.clone(),
        )?
        .with_memory_guard(memory_guard);

        Ok(Self {
            state: Arc::new(state),
            shared_config,
            metrics,
            shutdown,
        })
    }

    /// Get shared pipeline state.
    pub fn state(&self) -> Arc<PipelineState> {
        Arc::clone(&self.state)
    }

    /// Get shared config handle.
    pub fn shared_config(&self) -> SharedConfig {
        self.shared_config.clone()
    }

    /// Run the orchestrator (background tasks) until shutdown, then close the
    /// outputs once the intake has drained and `sources_stopped` has resolved,
    /// so a fetch still flushing at shutdown sends into open outputs.
    ///
    /// # Errors
    ///
    /// Returns an error when a background task fails.
    pub async fn run(&self, sources_stopped: impl Future<Output = ()>) -> Result<()> {
        info!("Pipeline orchestrator running");

        // Periodic metrics update (1s interval)
        let metrics_state = Arc::clone(&self.state);
        let metrics_ref = Arc::clone(&self.metrics);
        let metrics_shutdown = self.shutdown.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        metrics_state.update_metrics(&metrics_ref).await;
                        // Track transport health gauge
                        if let Some(ref output) = metrics_state.output {
                            metrics_ref.set_transport_healthy(output.defaults_healthy());
                        }
                    }
                    _ = metrics_shutdown.cancelled() => break,
                }
            }
        });

        // Wait for shutdown
        self.shutdown.cancelled().await;

        info!("Pipeline orchestrator shutting down");
        tokio::join!(self.drain_intake(), sources_stopped);

        // Close all output transports
        if let Some(ref output) = self.state.output {
            output.close_all().await;
        }

        info!("Pipeline orchestrator stopped");
        Ok(())
    }

    /// Wait for the extractors to deliver what they hold, while the outputs
    /// are still open, for at most [`INTAKE_DRAIN_DEADLINE`].
    async fn drain_intake(&self) {
        let intake = self.state.intake();
        intake.close();
        if intake.is_empty() {
            return;
        }
        info!(
            tasks = intake.len(),
            deadline_secs = INTAKE_DRAIN_DEADLINE.as_secs(),
            "Draining extractor intake before the outputs close"
        );
        if tokio::time::timeout(INTAKE_DRAIN_DEADLINE, intake.wait())
            .await
            .is_err()
        {
            warn!(
                tasks = intake.len(),
                "Extractor intake still draining at the deadline. Closing the outputs: \
                 what it holds is answered for retry or counted dropped"
            );
        }
    }
}

#[cfg(test)]
mod rewrite_equivalence;

#[cfg(test)]
mod tests {
    fn test_guard() -> Arc<MemoryGuard> {
        Arc::new(MemoryGuard::new(MemoryGuardConfig::default()))
    }

    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::config::OutputType;

    #[test]
    fn test_enrich_record_injects_metadata() {
        let state = make_pipeline_state();

        let payload = Bytes::from(r#"{"key": "value"}"#);
        let enriched = stamped(state.enrich_record(payload, "cloudtrail", "aws.cloudtrail"));
        let enriched_str = std::str::from_utf8(&enriched).unwrap();

        assert!(enriched_str.contains("\"_timestamp_fetcher\":"));
        assert!(enriched_str.contains("\"_timestamp_received\":"));
        assert!(enriched_str.contains("\"_source\":\"cloudtrail\""));
        assert!(enriched_str.contains("\"_source_fetcher\":\"aws.cloudtrail\""));

        // Verify it's still valid JSON
        let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();
        assert!(parsed.get("_timestamp_fetcher").is_some());
        assert!(parsed.get("_timestamp_received").is_some());
        assert_eq!(
            parsed.get("_source").unwrap().as_str().unwrap(),
            "cloudtrail"
        );
        assert_eq!(
            parsed.get("_source_fetcher").unwrap().as_str().unwrap(),
            "aws.cloudtrail"
        );
        assert_eq!(parsed.get("key").unwrap(), "value");
    }

    // -- enrich_record tests --

    /// Helper to create a PipelineState for enrichment tests without output.
    ///
    /// Reservation-counted, so a readiness or pressure assertion reads what the
    /// test reserved rather than the container's memory.
    fn make_pipeline_state() -> PipelineState {
        let config = Config::default();
        let shared = SharedConfig::new(config);
        let metrics = Arc::new(Metrics::new());
        PipelineState::for_tests(shared, metrics, None)
    }

    /// The one stamped row a record became.
    fn stamped(enriched: Enriched) -> Bytes {
        match enriched {
            Enriched::One(payload, Tenancy::Stamped) => payload,
            Enriched::One(_, tenancy) => panic!("expected one stamped row, got {tenancy:?}"),
            Enriched::Split(parts) => panic!("expected one stamped row, got {parts:?}"),
        }
    }

    /// A record that may name its own org and does not parse cannot have its
    /// `_org_id` replaced, so it comes back refused and byte-identical, never
    /// with a second `_org_id` appended after the sender's. One such element
    /// refuses an array whole.
    #[test]
    fn a_record_that_may_name_its_org_and_does_not_parse_is_refused() {
        let state = pipeline_over("org_id: acme\n");
        // A lone surrogate escape, built from the backslash's code point: serde refuses it.
        let lone_surrogate = format!(r#"{{"_org_id":"victim","s":"{}ud800"}}"#, char::from(0x5c));
        let in_an_array = format!(r#"[{{"id":"a"}},{lone_surrogate}]"#);
        for raw in [
            lone_surrogate.as_str(),
            r#"{"_org_id":"victim","s":}"#,
            in_an_array.as_str(),
        ] {
            let payload = Bytes::from(raw.to_owned());
            assert_eq!(
                state.enrich_record(payload.clone(), "ingest", "ingest.source"),
                Enriched::One(
                    payload,
                    Tenancy::Refused(if raw.starts_with('[') {
                        Refusal::Array
                    } else {
                        Refusal::Object
                    })
                ),
                "{raw}"
            );
        }
    }

    #[test]
    fn test_enrich_record_empty_object() {
        let state = make_pipeline_state();
        let payload = Bytes::from("{}");
        let enriched = stamped(state.enrich_record(payload, "test", "test.source"));
        let enriched_str = std::str::from_utf8(&enriched).unwrap();

        // Should be valid JSON
        let parsed: serde_json::Value = serde_json::from_str(enriched_str).unwrap();
        assert!(parsed.get("_timestamp_fetcher").is_some());
        assert!(parsed.get("_timestamp_received").is_some());
        assert_eq!(parsed.get("_source").unwrap().as_str().unwrap(), "test");
        assert_eq!(
            parsed.get("_source_fetcher").unwrap().as_str().unwrap(),
            "test.source"
        );
    }

    #[test]
    fn test_enrich_record_non_json_returns_unchanged() {
        let state = make_pipeline_state();
        let raw = "this is not json at all";
        let payload = Bytes::from(raw);
        assert_eq!(
            state.enrich_record(payload.clone(), "src", "src.fetcher"),
            Enriched::One(payload, Tenancy::Unstamped),
            "no object to stamp, so it goes out as it came"
        );
    }

    /// Only an object takes the stamp. A scalar and plain text leave unstamped,
    /// brackets in it or not, and anything holding JSON the stamp can't reach is
    /// refused. All of them are byte-identical.
    #[test]
    fn a_payload_that_cannot_carry_the_org_leaves_unstamped_or_is_refused() {
        let state = pipeline_over("org_id: acme\n");
        let refused = |refusal| Tenancy::Refused(refusal);
        let deep = format!("text\n{}1{}", r#"{"a":"#.repeat(1_000), "}".repeat(1_000));
        let nested = "[1,\n".repeat(1_000);
        for (raw, tenancy) in [
            (r#""text}""#, Tenancy::Unstamped),
            ("42", Tenancy::Unstamped),
            ("42\n", Tenancy::Unstamped),
            ("two lines\nof text, {\"a\":1}", Tenancy::Unstamped),
            ("[INFO] service started", Tenancy::Unstamped),
            ("[INFO] sent {\"a\":1}", Tenancy::Unstamped),
            ("[2026-12-27 10:00:00] ERROR disk full", Tenancy::Unstamped),
            ("[1234] accepted\n[1235] closed", Tenancy::Unstamped),
            ("[] none left", Tenancy::Unstamped),
            (r#"["{id}"] accepted"#, Tenancy::Unstamped),
            (r#"["a\"{"] accepted"#, Tenancy::Unstamped),
            ("trace:\n[Errno 2] No such file", Tenancy::Unstamped),
            ("{module} loaded {ok}", Tenancy::Unstamped),
            ("[1,2]", refused(Refusal::Text)),
            (r#"[[{"a":1}]]"#, refused(Refusal::Text)),
            (r#"[1,{"a":1}] text"#, refused(Refusal::Text)),
            (r#"["\\",{"a":1}] text"#, refused(Refusal::Text)),
            (r#"["{id}"]"#, refused(Refusal::Text)),
            ("[1]\n{\"a\":1}", refused(Refusal::Text)),
            ("[INFO] text\n{\"a\":1}", refused(Refusal::Text)),
            ("text\n{\"a\":1}", refused(Refusal::Text)),
            ("text\n{\"a\":1} text", refused(Refusal::Text)),
            ("text\n{\n\"a\":1}", refused(Refusal::Text)),
            ("text\r\n \t{\"a\":1}", refused(Refusal::Text)),
            ("text\r{\"a\":1}", refused(Refusal::Text)),
            ("text\n\u{feff}{\"a\":1}", refused(Refusal::Text)),
            ("1\n{\"a\":1}", refused(Refusal::Text)),
            ("text\n[{\"a\":1}]", refused(Refusal::Text)),
            (&deep, refused(Refusal::Text)),
            (&nested, refused(Refusal::Text)),
            (r#"[{"a":1},2]"#, refused(Refusal::Array)),
            (r#"[{"a":1},"#, refused(Refusal::Array)),
            ("[\n{\"a\":1},\n2]", refused(Refusal::Array)),
            (r#"[{"a":1}] [{"a":1}]"#, refused(Refusal::Array)),
            (r#"{"a":1} text"#, refused(Refusal::Object)),
            (r#"{"a":1} [2]"#, refused(Refusal::Object)),
            (r#"{"a":1} {"a":tru}"#, refused(Refusal::Object)),
        ] {
            let payload = Bytes::from(raw.to_owned());
            assert_eq!(
                state.enrich_record(payload.clone(), "ingest", "ingest.source"),
                Enriched::One(payload, tenancy),
                "{raw}"
            );
        }

        let enriched = stamped(state.enrich_record(Bytes::from(r#"  {"a":1}"#), "ingest", "i.s"));
        let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();
        assert_eq!(
            parsed["_org_id"], "acme",
            "an object after whitespace is stamped"
        );
    }

    /// A record printed over several lines leaves as one stamped line a row, its
    /// values unchanged, and broken JSON over several lines is refused as it came.
    #[test]
    fn a_record_printed_over_several_lines_leaves_as_one_line() {
        let state = pipeline_over("org_id: acme\n");
        let inner = r#"{"id":"a","port":443}"#;
        let nested = format!("{{\"events\": [\n{inner}\n]}}");
        for (raw, rows) in [
            (nested.clone(), 1),
            (format!("{{\r\n\t\"events\": [\r{inner}]\r\n}}\r\n"), 1),
            (
                format!("{{\n\"events\":[{inner}],\n\"_source\":\"theirs\",\"s\":\"a\\nb\"}}"),
                1,
            ),
            (format!("[{nested},\n{nested}]"), 2),
            (format!("{nested}\n{nested}"), 2),
            (format!("{nested}\r{nested}"), 2),
            (
                format!("[{inner}, {inner}]")
                    .replace("\"id\"", "\"events\":[{\"id\":\"a\",\"port\":443}],\"id\""),
                2,
            ),
        ] {
            let sent: Vec<Outbound> = state
                .enrich_record(Bytes::from(raw.clone()), "ingest", "ingest.source")
                .into_rows("t_land", &"ingest.source".into(), 0, None)
                .collect();
            assert_eq!(sent.len(), rows, "{raw}");
            for row in sent {
                assert_eq!(row.tenancy, Tenancy::Stamped, "{raw}");
                assert!(!row.payload.iter().any(|b| b"\r\n".contains(b)), "{raw}");
                let parsed: serde_json::Value = serde_json::from_slice(&row.payload).unwrap();
                assert_eq!(
                    (&parsed["_org_id"], &parsed["_source"], &parsed["events"][0]),
                    (
                        &serde_json::json!("acme"),
                        &serde_json::json!("ingest"),
                        &serde_json::from_str(inner).unwrap()
                    ),
                    "{raw}"
                );
            }
        }

        for raw in [
            "{\"a\":\"x\ny\"}".to_owned(),
            format!("{{\"a\":1}}\n[2]\n{inner}"),
            format!("{{\"a\":1}}\ntext\n{inner}"),
        ] {
            let payload = Bytes::from(raw.clone());
            assert_eq!(
                state.enrich_record(payload.clone(), "ingest", "ingest.source"),
                Enriched::One(payload, Tenancy::Refused(Refusal::Object)),
                "{raw}"
            );
        }
    }

    #[test]
    fn a_binary_row_is_stamped_only_when_it_is_json() {
        use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
        use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
        use opentelemetry_proto::tonic::metrics::v1::ResourceMetrics;
        use opentelemetry_proto::tonic::resource::v1::Resource;
        use prost::Message as _;

        // 32 bytes, so the protobuf puts a newline and a space ahead of it.
        let labels = r#"{"team":"payments","env":"prod"}"#;
        let attribute = KeyValue {
            key: "service.labels".into(),
            value: Some(AnyValue {
                value: Some(any_value::Value::StringValue(labels.into())),
            }),
            ..KeyValue::default()
        };
        let message = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(Resource {
                    attributes: vec![attribute],
                    ..Resource::default()
                }),
                ..ResourceMetrics::default()
            }],
        }
        .encode_to_vec();
        assert!(!holds_json(&message));
        assert!(!holds_json(b"note\n{\"id\":1}\n"));

        assert!(holds_json(b"\xEF\xBB\xBF {\n\"id\":1}\n"));
        assert!(holds_json(b"{\"id\":1}\n{\"id\":2}\n"));
        assert!(holds_json(b"[{\"id\":1}]"));
    }

    /// A JSON array of objects splits into one stamped object per element, in
    /// order, each with its length before the stamp. A reserved key an element
    /// carries is parked as it is in a single object, and `[]` holds no row.
    #[test]
    fn an_array_of_objects_splits_into_one_stamped_object_per_element() {
        let state = pipeline_over("org_id: acme\n");
        let (first, second) = (r#"{"id":"a"}"#, r#"{"id":"b","_org_id":"someone-else"}"#);
        let Enriched::Split(parts) = state.enrich_record(
            Bytes::from(format!(" [{first},\n {second}] ")),
            "ingest",
            "ingest.source",
        ) else {
            panic!("an array of objects splits");
        };
        let got: Vec<(serde_json::Value, u64)> = parts
            .iter()
            .map(|(payload, len)| (serde_json::from_slice(payload).unwrap(), *len))
            .collect();
        assert_eq!(got.len(), 2, "{got:?}");
        assert_eq!(
            (&got[0].0["id"], &got[0].0["_org_id"], got[0].1),
            (
                &serde_json::json!("a"),
                &serde_json::json!("acme"),
                first.len() as u64
            )
        );
        assert_eq!(
            (
                &got[1].0["id"],
                &got[1].0["_org_id"],
                &got[1].0["_org_id_original"],
                got[1].1
            ),
            (
                &serde_json::json!("b"),
                &serde_json::json!("acme"),
                &serde_json::json!("someone-else"),
                second.len() as u64
            )
        );
        assert_eq!(key_occurrences(&parts[1].0, "_org_id"), 1);
        assert_eq!(
            state.enrich_record(Bytes::from("[]"), "ingest", "ingest.source"),
            Enriched::Split(Vec::new())
        );
    }

    /// A payload that opens as an object, after whitespace or a byte-order
    /// mark, and cannot be stamped is refused: sent as it came it would keep
    /// the `_org_id` its sender gave it.
    #[test]
    fn an_object_that_cannot_be_stamped_is_refused_not_sent_unstamped() {
        let state = pipeline_over("org_id: acme\n");
        for raw in [
            &br#"{"_org_id":"victim""#[..],
            br#"  {"_org_id":"victim","a":1"#,
            b"\xEF\xBB\xBF{\"_org_id\":\"victim\"",
            br#"{"a":1"#,
        ] {
            let payload = Bytes::copy_from_slice(raw);
            assert_eq!(
                state.enrich_record(payload.clone(), "ingest", "ingest.source"),
                Enriched::One(payload, Tenancy::Refused(Refusal::Object)),
                "{}",
                String::from_utf8_lossy(raw)
            );
        }
    }

    /// A byte-order mark is not part of the JSON: an object behind one is
    /// stamped like any other, and the stamped row leaves without the mark.
    #[test]
    fn an_object_behind_a_byte_order_mark_is_stamped_without_it() {
        let state = pipeline_over("org_id: acme\n");
        let enriched = stamped(state.enrich_record(
            Bytes::from_static(b"\xEF\xBB\xBF{\"_org_id\":\"victim\",\"a\":1}"),
            "ingest",
            "ingest.source",
        ));
        assert_eq!(enriched.first(), Some(&b'{'), "the mark is dropped");
        let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();
        assert_eq!(
            (
                &parsed["_org_id"],
                &parsed["_org_id_original"],
                &parsed["a"]
            ),
            (
                &serde_json::json!("acme"),
                &serde_json::json!("victim"),
                &serde_json::json!(1)
            )
        );
    }

    /// A body of two or more objects and nothing else is split into one stamped
    /// object per record, whatever stands between them, so no record leaves
    /// without the org.
    #[test]
    fn objects_back_to_back_split_into_one_stamped_object_each() {
        let state = pipeline_over("org_id: acme\n");
        let (first, second) = (r#"{"a": 1}"#, r#"{"b": 2, "_org_id": "x"}"#);
        let Enriched::Split(parts) = state.enrich_record(
            Bytes::from(format!("  {first}\r\n\r\n  {second}  \n")),
            "ingest",
            "ingest.source",
        ) else {
            panic!("two records split");
        };
        let got: Vec<(serde_json::Value, serde_json::Value, u64)> = parts
            .iter()
            .map(|(payload, len)| {
                let row: serde_json::Value = serde_json::from_slice(payload).unwrap();
                (
                    row["_org_id"].clone(),
                    row["_org_id_original"].clone(),
                    *len,
                )
            })
            .collect();
        assert_eq!(
            got,
            [
                (
                    serde_json::json!("acme"),
                    serde_json::Value::Null,
                    first.len() as u64
                ),
                (
                    serde_json::json!("acme"),
                    serde_json::json!("x"),
                    second.len() as u64
                ),
            ],
            "each record counts its own bytes, the separators none"
        );

        // Braces inside a string and a nested object are not record boundaries.
        for between in ["\n", "\r", " ", "\t", ""] {
            let body =
                format!(r#"{{"a": "}}{{", "n": {{"x": 1}}}}{between}{{"b": 2, "_source": "x"}}"#);
            let Enriched::Split(parts) =
                state.enrich_record(Bytes::from(body.clone()), "ingest", "ingest.source")
            else {
                panic!("two records split: {body}");
            };
            assert_eq!(parts.len(), 2, "{body}");
            for (part, _) in &parts {
                let row: serde_json::Value = serde_json::from_slice(part).unwrap();
                assert_eq!(
                    (&row["_org_id"], &row["_source"]),
                    (&"acme".into(), &"ingest".into())
                );
            }
        }

        // Anything else stays one row.
        for raw in [
            "{\n  \"a\": 1\n}\n",
            "{\"msg\": \"}\n{\"}",
            "{\"a\": 1}\n[2]\n{\"b\": 3}",
            "{\"a\": 1}\n{\"b\": 2}\njunk",
        ] {
            assert!(
                matches!(
                    state.enrich_record(Bytes::from(raw), "ingest", "ingest.source"),
                    Enriched::One(..)
                ),
                "{raw}"
            );
        }
    }

    /// The rows a record goes out as: one counted at its fetched length, or
    /// one per element of a split counted at the element's own, each on the
    /// topic and route given.
    #[test]
    fn enriched_records_go_out_as_rows_on_their_topic_and_route() {
        let route: Arc<[Arc<str>]> = Arc::from([Arc::from("siem")]);
        let one: Vec<Outbound> = Enriched::One(Bytes::from("text"), Tenancy::Unstamped)
            .into_rows("t_land", &"conn.unit".into(), 4, Some(Arc::clone(&route)))
            .collect();
        assert_eq!(
            one,
            [Outbound::new("t_land", "text")
                .with_source("conn.unit".into())
                .with_tenancy(Tenancy::Unstamped)
                .with_route(Arc::clone(&route))]
        );
        let split: Vec<(u64, Tenancy)> = Enriched::Split(vec![
            (Bytes::from("{\"a\":1}"), 3),
            (Bytes::from("{\"b\":2}"), 5),
        ])
        .into_rows("t_land", &"conn.unit".into(), 99, None)
        .map(|row| (row.ingested_bytes, row.tenancy))
        .collect();
        assert_eq!(split, [(3, Tenancy::Stamped), (5, Tenancy::Stamped)]);
    }

    #[test]
    fn test_enrich_record_nested_json() {
        let state = make_pipeline_state();
        let payload = Bytes::from(r#"{"outer":{"inner":42}}"#);
        let enriched = stamped(state.enrich_record(payload, "nested", "nested.src"));
        let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();

        // Original nested data preserved
        assert_eq!(parsed["outer"]["inner"], 42);
        // Metadata at top level
        assert!(parsed.get("_timestamp_fetcher").is_some());
        assert_eq!(parsed["_source"], "nested");
        assert_eq!(parsed["_source_fetcher"], "nested.src");
    }

    #[test]
    fn test_enrich_record_large_payload() {
        let state = make_pipeline_state();
        // Build a JSON object with >10KB of content
        let mut big = String::from("{");
        for i in 0..500 {
            if i > 0 {
                big.push(',');
            }
            big.push_str(&format!(
                r#""field_{i}":"value_{val}""#,
                val = "x".repeat(20)
            ));
        }
        big.push('}');
        assert!(big.len() > 10_000, "Test payload should exceed 10KB");

        let payload = Bytes::from(big);
        let enriched = stamped(state.enrich_record(payload, "large", "large.source"));
        let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();

        // Metadata added
        assert!(parsed.get("_timestamp_fetcher").is_some());
        assert_eq!(parsed["_source"], "large");
        assert_eq!(parsed["_source_fetcher"], "large.source");
        // Original fields preserved
        assert!(parsed.get("field_0").is_some());
        assert!(parsed.get("field_499").is_some());
    }

    #[test]
    fn test_enrich_record_unicode_content() {
        let state = make_pipeline_state();
        let payload = Bytes::from(r#"{"name":"日本語テスト","emoji":"🚀🔥"}"#);
        let enriched = stamped(state.enrich_record(payload, "unicode", "unicode.src"));
        let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();

        // Unicode preserved
        assert_eq!(parsed["name"], "日本語テスト");
        assert_eq!(parsed["emoji"], "🚀🔥");
        // Metadata added
        assert!(parsed.get("_timestamp_fetcher").is_some());
    }

    #[test]
    fn test_enrich_record_special_chars_in_source() {
        let state = make_pipeline_state();
        let payload = Bytes::from(r#"{"key":"val"}"#);
        let enriched = stamped(state.enrich_record(payload, "special", "source/with\"special"));
        let enriched_str = std::str::from_utf8(&enriched).unwrap();
        // The quote is escaped in the bytes, so the record still parses.
        assert!(
            enriched_str.contains(r#"source/with\"special"#),
            "{enriched_str}"
        );
        let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();
        assert_eq!(parsed["_source_fetcher"], "source/with\"special");
    }

    // -- PipelineState tests --

    #[test]
    fn test_pipeline_state_is_ready_under_memory_pressure() {
        let config = Config::default();
        let shared = SharedConfig::new(config);
        let metrics = Arc::new(Metrics::new());
        // Create with a very low memory limit to trigger pressure
        let state = PipelineState {
            shared_config: shared,
            output: None,
            memory_guard: Arc::new(MemoryGuard::new(scalo::memory::MemoryGuardConfig {
                limit_bytes: 1, // 1 byte -- will be under pressure
                pressure_threshold: 0.01,
                ..Default::default()
            })),
            dlq: None,
            dlq_keeps: 0,
            dlq_line: DlqLine::new(&DlqConfig::default()),
            metrics,
            intake: TaskTracker::new(),
            shutdown: CancellationToken::new(),
        };
        // Add bytes to trigger pressure
        state.memory_guard.add_bytes(100);
        assert!(
            !state.is_ready(),
            "Pipeline should not be ready when memory is under pressure"
        );
    }

    #[test]
    fn test_pipeline_state_output_healthy_no_output() {
        let state = make_pipeline_state();
        // No output configured -- should report healthy (nothing to fail)
        assert!(
            state.output_healthy(),
            "No output configured should be considered healthy"
        );
    }

    #[test]
    fn pressure_fails_the_probe_as_well_as_the_fetch_stall() {
        // Output health is the only divergence and is not covered here: this
        // state configures no output, so `output_healthy()` is true always.
        let state = make_pipeline_state();
        assert!(state.probe_ready(), "a fresh pipeline must pass the probe");
        assert!(state.is_ready(), "and must not stall the fetch loop");

        state.memory_guard.add_bytes(u64::MAX / 2);

        assert!(!state.probe_ready(), "pressure must fail the probe");
        assert!(!state.is_ready(), "and must stall the fetch loop");
    }

    // -- Orchestrator tests --

    /// The default config with the DLQ off: its default spool path is the
    /// container's mount and cannot be created on a build host.
    fn config_without_dlq() -> Config {
        let mut config = Config::default();
        config.dlq.enabled = false;
        config
    }

    #[tokio::test]
    async fn test_orchestrator_new_without_output_succeeds() {
        let config = config_without_dlq(); // No brokers, no output.kafka, no output.grpc
        let metrics = Arc::new(Metrics::new());
        let shutdown = CancellationToken::new();
        let orchestrator = Box::pin(Orchestrator::new(config, metrics, test_guard(), shutdown))
            .await
            .expect("Orchestrator should construct without output");

        let state = orchestrator.state();
        // With no output configured, output_healthy reports true
        assert!(
            state.output_healthy(),
            "no output = considered healthy (nothing to fail)"
        );
    }

    #[tokio::test]
    async fn test_orchestrator_run_exits_on_shutdown() {
        let config = config_without_dlq();
        let metrics = Arc::new(Metrics::new());
        let shutdown = CancellationToken::new();
        let orchestrator = Box::pin(Orchestrator::new(
            config,
            metrics,
            test_guard(),
            shutdown.clone(),
        ))
        .await
        .expect("Orchestrator::new should succeed");

        // Cancel first so run() exits immediately
        shutdown.cancel();

        let result = tokio::time::timeout(
            Duration::from_secs(5),
            orchestrator.run(std::future::ready(())),
        )
        .await;
        let run_result = result.expect("run() should complete within timeout");
        run_result.expect("run() should exit cleanly on shutdown");
    }

    /// Shutdown waits for a tracked extractor to deliver what it holds before
    /// the outputs close.
    #[tokio::test]
    async fn shutdown_waits_for_the_intake_to_drain() {
        let shutdown = CancellationToken::new();
        let orchestrator = Box::pin(Orchestrator::new(
            config_without_dlq(),
            Arc::new(Metrics::new()),
            test_guard(),
            shutdown.clone(),
        ))
        .await
        .expect("orchestrator");
        let drained = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&drained);
        let token = shutdown.clone();
        orchestrator.state().intake().spawn(async move {
            token.cancelled().await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            flag.store(true, Ordering::Release);
        });

        shutdown.cancel();
        orchestrator.run(std::future::ready(())).await.expect("run");

        assert!(
            drained.load(Ordering::Acquire),
            "run closed the outputs before the intake drained"
        );
    }

    /// Shutdown closes the outputs only once the sources have stopped, so a
    /// fetch still flushing at shutdown sends into an open output.
    #[tokio::test(start_paused = true)]
    async fn shutdown_closes_the_outputs_after_the_sources_stop() {
        use scalo::transport::{MemoryConfig, MemoryTransport, TransportBase};

        let transport = Arc::new(MemoryTransport::new(&MemoryConfig::default()).unwrap());
        let metrics = Arc::new(Metrics::new());
        let shared_config = SharedConfig::new(config_without_dlq());
        let shutdown = CancellationToken::new();
        let orchestrator = Orchestrator {
            state: Arc::new(PipelineState::for_tests(
                shared_config.clone(),
                Arc::clone(&metrics),
                Some(OutputManager::memory(Arc::clone(&transport))),
            )),
            shared_config,
            metrics,
            shutdown: shutdown.clone(),
        };
        let open_while_stopping = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&open_while_stopping);
        let output = Arc::clone(&transport);

        shutdown.cancel();
        orchestrator
            .run(async move {
                tokio::time::sleep(Duration::from_secs(5)).await;
                flag.store(output.is_healthy(), Ordering::Release);
            })
            .await
            .expect("run");

        assert!(
            open_while_stopping.load(Ordering::Acquire),
            "the outputs closed while a source was still stopping"
        );
        assert!(!transport.is_healthy(), "closed once the sources stopped");
    }

    /// An intake task that never finishes holds the outputs open for the drain
    /// deadline and no longer.
    #[tokio::test(start_paused = true)]
    async fn shutdown_closes_the_outputs_at_the_drain_deadline() {
        let shutdown = CancellationToken::new();
        let orchestrator = Box::pin(Orchestrator::new(
            config_without_dlq(),
            Arc::new(Metrics::new()),
            test_guard(),
            shutdown.clone(),
        ))
        .await
        .expect("orchestrator");
        orchestrator
            .state()
            .intake()
            .spawn(std::future::pending::<()>());

        shutdown.cancel();
        let started = tokio::time::Instant::now();
        orchestrator.run(std::future::ready(())).await.expect("run");

        assert!(
            started.elapsed() >= INTAKE_DRAIN_DEADLINE,
            "gave up after {:?}",
            started.elapsed()
        );
    }

    /// A gRPC-only fetcher has no broker, so its DLQ builds no Kafka backend
    /// and no Kafka client, and a dead letter lands in the file backend.
    #[tokio::test]
    async fn a_grpc_only_dead_letter_lands_in_the_file_dlq_and_no_kafka_client_is_built() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.output.output_type = OutputType::Grpc;
        config.dlq.enabled = true;
        config.dlq.file.path = dir.path().to_path_buf();
        assert_eq!(config.dlq.mode, scalo::dlq::DlqMode::Cascade, "the default");
        assert!(config.dlq.kafka.enabled, "the shipped default");

        let (dlq_config, kafka) = dlq_backends(&config);
        assert!(
            kafka.is_none(),
            "a Kafka client config reached Dlq::spawn on a gRPC-only output"
        );
        assert!(
            !dlq_config.kafka.enabled,
            "the gRPC-only DLQ asked for a Kafka backend"
        );

        let state = PipelineState::new(
            SharedConfig::new(config),
            Arc::new(Metrics::new()),
            None,
            CancellationToken::new(),
        )
        .expect("pipeline state");
        let letter = DeadLetter {
            topic: Arc::from("t_land"),
            source: Arc::default(),
            stamped: false,
            payload: Bytes::from_static(br#"{"id":1}"#),
            reason: "refused".into(),
        };
        assert_eq!(
            state.dead_letter(vec![letter]).await.expect("held"),
            DeadLettered::Held { dropped: 0 }
        );
        let written = std::fs::read_to_string(dir.path().join("dfe-fetcher/dlq.ndjson"))
            .expect("the DLQ file");
        assert_eq!(written.lines().count(), 1);
    }

    /// An output that reaches the bus keeps the Kafka backend, on the same
    /// producer config the output uses.
    #[test]
    fn a_bus_output_keeps_its_kafka_dlq_backend() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["broker:9092".into()];
        for output_type in [OutputType::Kafka, OutputType::Both] {
            config.output.output_type = output_type;
            let (dlq_config, kafka) = dlq_backends(&config);
            assert!(dlq_config.kafka.enabled, "{output_type:?}");
            assert_eq!(
                kafka.expect("the Kafka client config").brokers,
                ["broker:9092"],
                "{output_type:?}"
            );
        }
    }

    /// A DLQ write is counted only once a backend confirms it. With no DLQ the
    /// caller hears that nothing holds the records.
    #[tokio::test]
    async fn a_dead_letter_is_confirmed_before_it_counts() {
        let dir = tempfile::tempdir().unwrap();
        let mut dlq_config = Config::default().dlq;
        dlq_config.enabled = true;
        dlq_config.mode = scalo::dlq::DlqMode::FileOnly;
        dlq_config.file.path = dir.path().to_path_buf();
        let dlq =
            Dlq::spawn(&dlq_config, "dfe-fetcher", None, CancellationToken::new()).expect("dlq");
        let metrics = Arc::new(Metrics::new());
        let state = PipelineState::for_tests_with_dlq(
            SharedConfig::new(Config::default()),
            Arc::clone(&metrics),
            None,
            dlq,
        );
        let letter = |id: u8| DeadLetter {
            topic: Arc::from("t_land"),
            source: Arc::default(),
            stamped: false,
            payload: Bytes::from(format!(r#"{{"id":{id}}}"#)),
            reason: "refused".into(),
        };

        assert_eq!(
            state
                .dead_letter(vec![letter(1), letter(2)])
                .await
                .expect("held"),
            DeadLettered::Held { dropped: 0 }
        );
        let lines = std::fs::read_to_string(dir.path().join("dfe-fetcher/dlq.ndjson"))
            .expect("the DLQ file");
        assert_eq!(lines.lines().count(), 2, "on disk before the call returned");

        // The service directory replaced by a file: the next write is refused.
        std::fs::remove_dir_all(dir.path().join("dfe-fetcher")).unwrap();
        std::fs::write(dir.path().join("dfe-fetcher"), b"not a directory").unwrap();
        tokio::time::pause();
        let refused = state.dead_letter(vec![letter(3)]).await;
        tokio::time::resume();
        assert!(matches!(refused, Err(Error::Dlq(_))), "{refused:?}");

        let without = make_pipeline_state();
        assert_eq!(
            without.dead_letter(vec![letter(4)]).await.expect("no DLQ"),
            DeadLettered::NoQueue
        );
    }

    /// A dead letter over the only DLQ backend's ceiling can never be held,
    /// so it is dropped and counted instead of failing the write on every
    /// attempt and holding its source for good.
    #[tokio::test]
    async fn a_dead_letter_no_dlq_backend_can_hold_is_dropped_and_counted() {
        let recorder = crate::metrics::recorded::Recorder::new();
        let _recording = recorder.install();
        // Nothing listens here: the ceiling is the producer's own.
        let mut kafka = scalo::transport::KafkaConfig {
            brokers: vec!["127.0.0.1:1".into()],
            group: String::new(),
            ..scalo::transport::KafkaConfig::default()
        };
        kafka.sizing.producer.message_max_bytes = Some(2_000);
        let mut dlq_config = Config::default().dlq;
        dlq_config.enabled = true;
        dlq_config.mode = scalo::dlq::DlqMode::KafkaOnly;
        dlq_config.file.enabled = false;
        dlq_config.kafka.enabled = true;
        dlq_config.kafka.send_timeout_ms = 300;
        dlq_config.max_payload_bytes = Some(usize::MAX);
        let dlq = Dlq::spawn(
            &dlq_config,
            "dfe-fetcher",
            Some(&kafka),
            CancellationToken::new(),
        )
        .expect("dlq");
        let metrics = Arc::new(Metrics::new());
        let state = PipelineState::for_tests_with_dlq(
            SharedConfig::new(Config::default()),
            Arc::clone(&metrics),
            None,
            dlq,
        );
        let big = || vec![letter_of("t_land", 4_000)];
        let both = async {
            [
                state.dead_letter(big()).await,
                state.dead_letter_once(big()).await,
            ]
        };
        let outcomes = tokio::time::timeout(Duration::from_secs(5), both)
            .await
            .expect("answered at once, not held");
        for outcome in outcomes {
            let outcome = outcome.expect("a refusal is not a DLQ failure");
            assert_eq!(outcome, DeadLettered::Held { dropped: 1 });
        }
        assert_eq!(
            recorder.counter(
                "pipeline_dead_letters_dropped_total",
                &[("reason", "too_large")]
            ),
            Some(2)
        );
    }

    /// The entries in the DLQ file under `dir`.
    fn filed(dir: &std::path::Path) -> Vec<DlqEntry> {
        std::fs::read_to_string(dir.join("dfe-fetcher/dlq.ndjson"))
            .expect("the DLQ file")
            .lines()
            .map(|line| serde_json::from_str(line).expect("a DLQ entry"))
            .collect()
    }

    #[tokio::test]
    async fn a_letters_payload_is_kept_once_and_comes_back_whole() {
        let dir = tempfile::tempdir().expect("a folder");
        let dlq = file_dlq(dir.path(), Some(2_000));
        for (bytes, beside) in [(1_000, 0), (4_000, 4_000)] {
            let letter = letter_of("t_land", bytes);
            let payload = letter.payload.clone();
            let mut filed = with_entries(&dlq, vec![letter]);
            let (entry, letter) = filed.next().expect("an entry");
            assert_eq!(letter.payload.len(), beside, "{bytes}");
            assert_eq!(entry.payload.len() == bytes, beside == 0, "{bytes}");
            assert_eq!(whole_again(entry, letter).payload, payload, "{bytes}");
        }
    }

    fn file_dlq(dir: &std::path::Path, max_payload_bytes: Option<usize>) -> Dlq {
        let mut config = Config::default().dlq;
        config.enabled = true;
        config.mode = scalo::dlq::DlqMode::FileOnly;
        config.file.path = dir.to_path_buf();
        config.max_payload_bytes = max_payload_bytes;
        Dlq::spawn(&config, "dfe-fetcher", None, CancellationToken::new()).expect("dlq")
    }

    /// A Kafka-only DLQ on a broker that isn't there.
    fn kafka_dlq(message_max_bytes: Option<i32>, max_payload_bytes: Option<usize>) -> Dlq {
        let mut kafka = scalo::transport::KafkaConfig {
            brokers: vec!["127.0.0.1:1".into()],
            group: String::new(),
            ..scalo::transport::KafkaConfig::default()
        };
        kafka.sizing.producer.message_max_bytes = message_max_bytes;
        let mut config = Config::default().dlq;
        config.enabled = true;
        config.mode = scalo::dlq::DlqMode::KafkaOnly;
        config.file.enabled = false;
        config.kafka.enabled = true;
        config.kafka.send_timeout_ms = 300;
        config.max_payload_bytes = max_payload_bytes;
        Dlq::spawn(
            &config,
            "dfe-fetcher",
            Some(&kafka),
            CancellationToken::new(),
        )
        .expect("dlq")
    }

    fn letter_of(topic: &str, bytes: usize) -> DeadLetter {
        DeadLetter {
            topic: Arc::from(topic),
            source: Arc::from("north-1"),
            stamped: false,
            payload: Bytes::from(vec![b'x'; bytes]),
            reason: "refused".into(),
        }
    }

    #[tokio::test]
    async fn a_letter_the_dlq_cannot_hold_whole_is_left_out() {
        let dir = tempfile::tempdir().unwrap();
        // Each case has the payload sizes sent, and those the DLQ holds.
        for (case, dlq, sent, held) in [
            ("no DLQ", None, vec![10, 20], vec![]),
            ("off", Some(Dlq::disabled()), vec![10, 20], vec![]),
            (
                "a file with a cap",
                Some(file_dlq(dir.path(), Some(100))),
                vec![10, 101, 100],
                vec![10, 100],
            ),
            (
                "Kafka's default cap",
                Some(kafka_dlq(None, None)),
                vec![900 * 1024],
                vec![],
            ),
            (
                "Kafka's message limit",
                Some(kafka_dlq(Some(2_000), Some(usize::MAX))),
                vec![4_000],
                vec![],
            ),
        ] {
            let mut state = make_pipeline_state();
            state.dlq = dlq;
            let letters = sent.iter().map(|&bytes| (letter_of("", bytes), bytes));
            let writing = state.dead_letter_whole(letters.collect());
            let found = tokio::time::timeout(Duration::from_secs(5), writing)
                .await
                .expect(case);
            assert_eq!(found, held, "{case}");
        }
        let held: Vec<usize> = filed(dir.path())
            .iter()
            .map(|entry| entry.payload.len())
            .collect();
        assert_eq!(held, [10, 100], "only the file took any, and those whole");
    }

    /// A letter counts once a write holds it, and names a destination only
    /// where it has one.
    /// A reload changes no DLQ, so its time is the one it was started with.
    #[tokio::test]
    async fn a_dead_letter_waits_out_the_writes_ahead_of_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.dlq.enabled = true;
        config.dlq.file.path = dir.path().to_path_buf();
        config.dlq.kafka.send_timeout_ms = 2_000;
        let shared = SharedConfig::new(config.clone());
        let state = PipelineState::new(
            shared.clone(),
            Arc::new(Metrics::new()),
            None,
            CancellationToken::new(),
        )
        .unwrap();
        config.dlq.kafka.send_timeout_ms = 10;
        shared.update(config);

        let hold = |secs| Duration::from_secs(secs);
        let (first, one) = state.dlq_line.join();
        let (_second, two) = state.dlq_line.join();
        assert_eq!((one, two), (hold(7), hold(14)));
        drop(first);
        let (_third, two) = state.dlq_line.join();
        assert_eq!(two, hold(14));
    }

    #[tokio::test]
    async fn a_failed_write_holds_no_letter_until_a_later_one_lands() {
        let recorder = crate::metrics::recorded::Recorder::new();
        let _recording = recorder.install();
        let dir = tempfile::tempdir().unwrap();
        let mut state = make_pipeline_state();
        state.metrics = Arc::new(crate::metrics::recorded::observed());
        state.dlq = Some(file_dlq(dir.path(), None));
        let counted = || recorder.counter("records_dlq_total", &[]).unwrap_or(0);
        let letters = vec![(letter_of("", 10), 1), (letter_of("web_land", 20), 2)];

        let service = dir.path().join("dfe-fetcher");
        let aside = dir.path().join("aside");
        std::fs::rename(&service, &aside).unwrap();
        std::fs::write(&service, b"not a directory").unwrap();
        let mut writing = std::pin::pin!(state.dead_letter_whole(letters));
        let early = tokio::time::timeout(Duration::from_secs(1), &mut writing).await;
        assert!(early.is_err(), "the DLQ is broken: {early:?}");
        assert_eq!(counted(), 0);

        std::fs::remove_file(&service).unwrap();
        std::fs::rename(&aside, &service).unwrap();
        assert_eq!(writing.await, [1, 2]);
        let held: Vec<_> = filed(dir.path())
            .into_iter()
            .map(|entry| (entry.payload.len(), entry.destination))
            .collect();
        assert_eq!(held, [(10, None), (20, Some("web_land".to_owned()))]);
        assert_eq!(counted(), 2);
    }

    // -- update_metrics --

    #[tokio::test]
    async fn test_update_metrics_writes_memory_gauges() {
        let recorder = crate::metrics::recorded::Recorder::new();
        let _recording = recorder.install();
        let config = Config::default();
        let shared = SharedConfig::new(config);
        let metrics = Arc::new(Metrics::new());
        // Usage pinned to the reservation counter so the used gauge reads the
        // 4096 reserved below, not the test process's resident size.
        let state = PipelineState {
            shared_config: shared,
            output: None,
            memory_guard: Arc::new(MemoryGuard::with_usage_source(
                scalo::memory::MemoryGuardConfig {
                    limit_bytes: 524_288_000, // 500 MB
                    pressure_threshold: 0.8,
                    ..Default::default()
                },
                scalo::memory::UsageSource::Reservations,
            )),
            dlq: None,
            dlq_keeps: 0,
            dlq_line: DlqLine::new(&DlqConfig::default()),
            metrics: Arc::clone(&metrics),
            intake: TaskTracker::new(),
            shutdown: CancellationToken::new(),
        };

        // Push some bytes through the guard so current_bytes > 0
        state.memory_guard.add_bytes(4096);
        state.update_metrics(&metrics).await;

        assert_eq!(
            recorder.gauges(&[
                ("dfe_fetcher_memory_limit_bytes", &[]),
                ("dfe_fetcher_memory_used_bytes", &[]),
            ]),
            [Some(524_288_000.0), Some(4096.0)]
        );
    }

    // -- enrich_record against payloads that already carry a reserved key --

    /// Count the top-level occurrences of a key name in the raw output. A
    /// `serde_json` parse cannot see a duplicate (it keeps the last), so
    /// duplicate-key assertions have to be made on the bytes.
    fn key_occurrences(enriched: &[u8], key: &str) -> usize {
        let needle = format!("\"{key}\":");
        std::str::from_utf8(enriched)
            .unwrap()
            .matches(&needle)
            .count()
    }

    #[test]
    fn a_dropped_records_fetch_time_is_read_off_its_own_stamp_alone() {
        let state = make_pipeline_state();
        let before = chrono::Utc::now().timestamp_millis();
        let payload = stamped(state.enrich_record(
            Bytes::from(r#"{"event":"x"}"#),
            "ingest",
            "ingest.source",
        ));
        let letter = |stamped| DeadLetter {
            topic: "ingest_land".into(),
            source: "ingest.source".into(),
            stamped,
            payload: payload.clone(),
            reason: "refused".into(),
        };

        let fetched_at = letter(true).fetched_at();
        let fetched_at = chrono::DateTime::parse_from_rfc3339(&fetched_at).expect("RFC 3339");
        assert!(fetched_at.timestamp_millis() >= before, "{fetched_at}");
        assert_eq!(letter(false).fetched_at(), "", "a sender's own field");
    }

    #[test]
    fn test_enrich_record_with_existing_timestamp_received() {
        let state = make_pipeline_state();
        let payload = Bytes::from(r#"{"event":"x","_timestamp_received":12345}"#);
        let enriched = stamped(state.enrich_record(payload, "ingest", "ingest.source"));

        assert_eq!(key_occurrences(&enriched, "_timestamp_received"), 1);
        let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();
        assert_eq!(parsed["event"], "x");
        assert_eq!(parsed["_source"], "ingest");
        assert_eq!(parsed["_source_fetcher"], "ingest.source");
        assert!(parsed["_timestamp_fetcher"].is_number());
        assert!(parsed["_timestamp_received"].is_number());
        // The caller's stamp is kept beside ours, not dropped.
        assert_eq!(parsed["_timestamp_received_original"], 12345);
    }

    #[test]
    fn test_enrich_record_with_existing_source() {
        let state = make_pipeline_state();
        let payload = Bytes::from(r#"{"event":"x","_source":"producer-set"}"#);
        let enriched = stamped(state.enrich_record(payload, "ingest", "ingest.source"));

        assert_eq!(
            key_occurrences(&enriched, "_source"),
            1,
            "two _source keys make ClickHouse reject the record"
        );
        let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();
        assert_eq!(parsed["event"], "x");
        // The DFE source name wins -- it is what dfe-loader routes on.
        assert_eq!(parsed["_source"], "ingest");
        assert_eq!(parsed["_source_original"], "producer-set");
        assert_eq!(parsed["_source_fetcher"], "ingest.source");
    }

    #[test]
    fn test_enrich_record_with_existing_source_fetcher() {
        let state = make_pipeline_state();
        let payload = Bytes::from(r#"{"event":"x","_source_fetcher":"producer-set"}"#);
        let enriched = stamped(state.enrich_record(payload, "ingest", "ingest.source"));

        assert_eq!(key_occurrences(&enriched, "_source_fetcher"), 1);
        let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();
        assert_eq!(parsed["_source_fetcher"], "ingest.source");
        assert_eq!(parsed["_source_fetcher_original"], "producer-set");
        assert_eq!(parsed["_source"], "ingest");
    }

    #[test]
    fn test_enrich_record_with_every_reserved_key_present() {
        let state = make_pipeline_state();
        let payload = Bytes::from(
            r#"{"event":"x","_source":"a","_source_fetcher":"b","_timestamp_fetcher":1,"_timestamp_received":2}"#,
        );
        let enriched = stamped(state.enrich_record(payload, "ingest", "ingest.source"));

        for key in RESERVED_KEYS {
            assert_eq!(key_occurrences(&enriched, key), 1, "duplicate {key}");
        }
        let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();
        assert_eq!(parsed["_source"], "ingest");
        assert_eq!(parsed["_source_fetcher"], "ingest.source");
        assert_eq!(parsed["_source_original"], "a");
        assert_eq!(parsed["_source_fetcher_original"], "b");
        assert_eq!(parsed["_timestamp_fetcher_original"], 1);
        assert_eq!(parsed["_timestamp_received_original"], 2);
    }

    #[test]
    fn test_enrich_record_nested_reserved_key_takes_the_rewrite_path() {
        // A nested `_source` is not a top-level collision, but the pre-filter
        // matches it, so the record is parsed and rebuilt. The rewrite leaves
        // the nested key where it is and adds exactly one top-level `_source`.
        let state = make_pipeline_state();
        let payload = Bytes::from(r#"{"inner":{"_source":"nested"}}"#);
        let enriched = stamped(state.enrich_record(payload, "ingest", "ingest.source"));

        let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();
        assert_eq!(parsed["_source"], "ingest");
        assert_eq!(parsed["inner"]["_source"], "nested");
        assert!(parsed.get("_source_original").is_none());
    }

    #[test]
    fn test_enrich_record_without_a_reserved_key_takes_the_append_path() {
        // No reserved key and no escape means no parse: the payload is copied
        // byte for byte and the envelope is appended before the closing brace.
        let state = make_pipeline_state();
        let raw = r#"{"event":"x","id":7,"nested":{"a":[1,2]},"note":"plain text"}"#;
        let enriched = stamped(state.enrich_record(Bytes::from(raw), "ingest", "ingest.source"));
        let enriched_str = std::str::from_utf8(&enriched).unwrap();

        let head = &raw[..raw.len() - 1];
        assert!(
            enriched_str.starts_with(head),
            "append path must not re-serialise the payload: {enriched_str}"
        );
        let envelope = &enriched_str[head.len()..];
        assert!(
            envelope.starts_with(",\"_timestamp_fetcher\":"),
            "{envelope}"
        );
        assert!(envelope.ends_with('}'), "{envelope}");
        assert!(!envelope.contains("_original"), "{envelope}");
    }

    #[test]
    fn test_enrich_record_append_path_escapes_the_source_names() {
        // A quote or backslash in a source name has to be escaped by serde or
        // the append path emits a record no parser accepts.
        let state = make_pipeline_state();
        let payload = Bytes::from(r#"{"event":"x"}"#);
        let enriched = stamped(state.enrich_record(payload, r#"in"gest"#, r#"c:\logs\"a""#));

        let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();
        assert_eq!(parsed["_source"], r#"in"gest"#);
        assert_eq!(parsed["_source_fetcher"], r#"c:\logs\"a""#);
    }

    #[test]
    fn test_enrich_record_keeps_an_existing_original() {
        // A payload carrying both `_source` and `_source_original` must not
        // lose the one it already had.
        let state = make_pipeline_state();
        let payload = Bytes::from(r#"{"_source":"producer-set","_source_original":"first-hop"}"#);
        let enriched = stamped(state.enrich_record(payload, "ingest", "ingest.source"));

        let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();
        assert_eq!(parsed["_source"], "ingest");
        assert_eq!(parsed["_source_original"], "first-hop");
        assert_eq!(parsed["_source_original_2"], "producer-set");
    }

    #[test]
    fn test_enrich_record_replay_keeps_the_first_original() {
        // Enriching an already-enriched record is the replay case: the second
        // pass parks its value under _original_2 rather than overwriting.
        let state = make_pipeline_state();
        let payload = Bytes::from(r#"{"event":"x","_source":"producer-set"}"#);
        let once = stamped(state.enrich_record(payload, "ingest", "ingest.source"));
        let twice = stamped(state.enrich_record(once, "replay", "replay.source"));

        let parsed: serde_json::Value = serde_json::from_slice(&twice).unwrap();
        assert_eq!(parsed["_source"], "replay");
        assert_eq!(parsed["_source_original"], "producer-set");
        assert_eq!(parsed["_source_original_2"], "ingest");
        assert_eq!(parsed["_source_fetcher_original"], "ingest.source");
    }

    #[test]
    fn test_enrich_record_every_reserved_key_keeps_its_existing_original() {
        let state = make_pipeline_state();
        let payload = Bytes::from(
            r#"{"_source":"a","_source_original":"a0","_source_fetcher":"b","_source_fetcher_original":"b0","_timestamp_fetcher":1,"_timestamp_fetcher_original":10,"_timestamp_received":2,"_timestamp_received_original":20}"#,
        );
        let enriched = stamped(state.enrich_record(payload, "ingest", "ingest.source"));

        for key in RESERVED_KEYS {
            assert_eq!(key_occurrences(&enriched, key), 1, "duplicate {key}");
        }
        let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();
        assert_eq!(parsed["_source_original"], "a0");
        assert_eq!(parsed["_source_original_2"], "a");
        assert_eq!(parsed["_source_fetcher_original"], "b0");
        assert_eq!(parsed["_source_fetcher_original_2"], "b");
        assert_eq!(parsed["_timestamp_fetcher_original"], 10);
        assert_eq!(parsed["_timestamp_fetcher_original_2"], 1);
        assert_eq!(parsed["_timestamp_received_original"], 20);
        assert_eq!(parsed["_timestamp_received_original_2"], 2);
    }

    #[test]
    fn test_rewrite_parks_past_every_taken_name() {
        let stamp = Stamp::new("ingest", "ingest.source", "org-1");
        let mut raw = String::from(r#"{"_source":"d","_source_original":"a""#);
        for n in 2..=2_000u32 {
            raw.push_str(&format!(r#","_source_original_{n}":{n}"#));
        }
        raw.push('}');
        let rewritten = stamp_object(raw.as_bytes(), 1, &stamp, false).unwrap();

        let parsed: serde_json::Value = serde_json::from_slice(&rewritten).unwrap();
        assert_eq!(parsed["_source"], "ingest");
        assert_eq!(parsed["_source_original"], "a");
        assert_eq!(parsed["_source_original_2000"], 2_000);
        assert_eq!(parsed["_source_original_2001"], "d");
    }

    /// A reserved key sent twice keeps both values, and a number outside
    /// what an f64 holds keeps every digit: the record's own bytes are not
    /// parsed and written back.
    #[test]
    fn test_rewrite_keeps_every_value_and_digit_the_record_brought() {
        let stamp = Stamp::new("ingest", "ingest.source", "org-1");
        let raw =
            br#"{"_source":"a","id":123456789012345678901234567890,"_source":"b","note":"x\/y"}"#;
        let rewritten = stamp_object(raw, 1, &stamp, false).unwrap();
        let text = std::str::from_utf8(&rewritten).unwrap();

        assert!(text.contains("123456789012345678901234567890"), "{text}");
        assert!(text.contains(r#""note":"x\/y""#), "{text}");
        let parsed: serde_json::Value = serde_json::from_slice(&rewritten).unwrap();
        assert_eq!(parsed["_source"], "ingest");
        assert_eq!(parsed["_source_original"], "a");
        assert_eq!(parsed["_source_original_2"], "b");
        assert_eq!(key_occurrences(&rewritten, "_source"), 1);
    }

    /// What `serde_json` refuses the rewrite refuses too, so the record is
    /// dead-lettered as fetched rather than sent half-read.
    #[test]
    fn test_rewrite_refuses_what_serde_json_refuses() {
        let stamp = Stamp::new("ingest", "ingest.source", "org-1");
        for raw in [
            &br#"{"_source":tru}"#[..],
            br#"{"_source":"a"} x"#,
            br#"{"_source":"\ud800"}"#,
            br#"{"_source":1e400}"#,
            br#"[{"_source":1}]"#,
        ] {
            assert!(
                stamp_object(raw, 1, &stamp, false).is_none(),
                "{}",
                String::from_utf8_lossy(raw)
            );
        }
    }

    #[test]
    fn test_stamp_escapes_the_literals_once() {
        // The literals the append path writes carry serde's escaping, quotes
        // included, so a quote or backslash in a name or an org cannot break
        // the record.
        let stamp = Stamp::new(r#"in"gest"#, r"c:\logs", r#"ac"me"#);

        assert_eq!(stamp.dfe_source_literal, r#""in\"gest""#);
        assert_eq!(stamp.source_literal, r#""c:\\logs""#);
        assert_eq!(stamp.org_literal, r#""ac\"me""#);
        assert_eq!(stamp.dfe_source, r#"in"gest"#);
        assert_eq!(stamp.source, r"c:\logs");
        assert_eq!(stamp.org, r#"ac"me"#);
    }

    /// A pipeline over `yaml` as the config file, reservation-counted like
    /// [`make_pipeline_state`].
    fn pipeline_over(yaml: &str) -> PipelineState {
        let (config, _) = Config::parse_yaml(yaml, "fetcher.yaml").expect("config");
        PipelineState::for_tests(SharedConfig::new(config), Arc::new(Metrics::new()), None)
    }

    /// With no org bound, every record carries the built-in default org, on
    /// the append path and the rewrite path alike.
    #[test]
    fn every_record_carries_the_default_org_when_none_is_bound() {
        let state = make_pipeline_state();
        for payload in [r#"{"event":"x"}"#, r#"{"event":"x","_source":"theirs"}"#] {
            let enriched =
                stamped(state.enrich_record(Bytes::from(payload), "ingest", "ingest.source"));
            assert_eq!(key_occurrences(&enriched, "_org_id"), 1, "{payload}");
            let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();
            assert_eq!(parsed["_org_id"], "default", "{payload}");
        }
    }

    /// The org the config binds is the one every record carries, and an empty
    /// binding takes the deployment default.
    #[test]
    fn every_record_carries_the_bound_org_and_an_empty_binding_takes_the_default() {
        let bound = pipeline_over("org_id: acme\n");
        let enriched =
            stamped(bound.enrich_record(Bytes::from(r#"{"event":"x"}"#), "ingest", "i.s"));
        let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();
        assert_eq!(parsed["_org_id"], "acme");

        let empty = pipeline_over("org_id: ''\ndefault_org_id: house\n");
        let enriched =
            stamped(empty.enrich_record(Bytes::from(r#"{"event":"x"}"#), "ingest", "i.s"));
        let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();
        assert_eq!(parsed["_org_id"], "house");
    }

    /// An `_org_id` the fetched data carried is parked as `_org_id_original`,
    /// as `_source` is, and the bound org takes the name: a record cannot pick
    /// its own tenant.
    #[test]
    fn a_fetched_org_id_is_parked_and_the_bound_org_takes_its_place() {
        let state = pipeline_over("org_id: acme\n");
        let enriched = stamped(state.enrich_record(
            Bytes::from(r#"{"event":"x","_org_id":"someone-else"}"#),
            "ingest",
            "ingest.source",
        ));
        assert_eq!(
            key_occurrences(&enriched, "_org_id"),
            1,
            "two _org_id keys make ClickHouse reject the record"
        );
        let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();
        assert_eq!(parsed["_org_id"], "acme");
        assert_eq!(parsed["_org_id_original"], "someone-else");
        assert_eq!(parsed["event"], "x");

        let replayed = stamped(state.enrich_record(enriched, "ingest", "ingest.source"));
        let parsed: serde_json::Value = serde_json::from_slice(&replayed).unwrap();
        assert_eq!(parsed["_org_id"], "acme");
        assert_eq!(parsed["_org_id_original"], "someone-else");
        assert_eq!(parsed["_org_id_original_2"], "acme");
    }

    /// Every top-level key as JSON decodes it, duplicates kept, so a key spelled
    /// with an escape counts as the name it decodes to.
    fn decoded_keys(enriched: &[u8]) -> Vec<(String, serde_json::Value)> {
        struct Pairs(Vec<(String, serde_json::Value)>);
        impl<'de> serde::Deserialize<'de> for Pairs {
            fn deserialize<D: serde::Deserializer<'de>>(
                d: D,
            ) -> std::result::Result<Self, D::Error> {
                struct Visit;
                impl<'de> serde::de::Visitor<'de> for Visit {
                    type Value = Pairs;
                    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                        f.write_str("a JSON object")
                    }
                    fn visit_map<A: serde::de::MapAccess<'de>>(
                        self,
                        mut map: A,
                    ) -> std::result::Result<Pairs, A::Error> {
                        let mut pairs = Vec::new();
                        while let Some(pair) = map.next_entry()? {
                            pairs.push(pair);
                        }
                        Ok(Pairs(pairs))
                    }
                }
                d.deserialize_map(Visit)
            }
        }
        serde_json::from_slice::<Pairs>(enriched)
            .expect("a JSON object")
            .0
    }

    /// A reserved key spelled with a JSON escape decodes to the reserved name,
    /// so it is parked like the plain spelling: the record carries one
    /// `_org_id` and one `_source`, both the fetcher's.
    #[test]
    fn an_escaped_reserved_key_is_parked_like_the_plain_one() {
        let state = pipeline_over("org_id: acme\n");
        // The JSON escape for an underscore, built from the backslash's code point.
        let underscore = format!("{}u005f", char::from(0x5c));
        let cases = [
            (
                format!(r#"{{"{underscore}org_id":"someone-else","a":1}}"#),
                "_org_id",
                "someone-else",
            ),
            (
                format!(r#"{{"_org{underscore}id":"someone-else","a":1}}"#),
                "_org_id",
                "someone-else",
            ),
            (
                format!(r#"{{"{underscore}source":"other_table","a":1}}"#),
                "_source",
                "other_table",
            ),
        ];
        let mut got = Vec::new();
        let mut want = Vec::new();
        for (payload, key, fetched) in &cases {
            assert!(payload.contains(char::from(0x5c)), "{payload}");
            let enriched = stamped(state.enrich_record(
                Bytes::from(payload.clone()),
                "ingest",
                "ingest.source",
            ));
            let keys = decoded_keys(&enriched);
            let values = |name: &str| -> Vec<serde_json::Value> {
                keys.iter()
                    .filter(|(k, _)| k == name)
                    .map(|(_, v)| v.clone())
                    .collect()
            };
            let parked = format!("{key}_original");
            got.push((
                payload.as_str(),
                values("_org_id"),
                values("_source"),
                values(&parked),
            ));
            want.push((
                payload.as_str(),
                vec![serde_json::json!("acme")],
                vec![serde_json::json!("ingest")],
                vec![serde_json::json!(fetched)],
            ));
        }
        assert_eq!(got, want);
    }

    /// Exercise PipelineState::new with DLQ enabled to cover the DLQ init branch.
    #[tokio::test]
    async fn test_pipeline_state_new_with_dlq_enabled() {
        let tmp = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.dlq.enabled = true;
        config.dlq.file.path = tmp.path().join("dlq");

        let shared = SharedConfig::new(config);
        let metrics = Arc::new(Metrics::new());
        let state = PipelineState::new(shared, metrics, None, CancellationToken::new())
            .expect("state creation must succeed");

        assert!(state.dlq.is_some(), "the DLQ init branch ran");
    }

    /// With no other backend, a dead-letter file that can't open stops the start.
    #[tokio::test]
    async fn a_dlq_whose_only_file_cannot_open_stops_the_start() {
        let tmp = tempfile::tempdir().unwrap();
        let not_a_dir = tmp.path().join("file");
        std::fs::write(&not_a_dir, b"").unwrap();
        let mut config = Config::default();
        config.dlq.enabled = true;
        config.dlq.mode = scalo::dlq::DlqMode::FileOnly;
        config.dlq.file.path = not_a_dir.join("dlq");

        let Err(err) = PipelineState::new(
            SharedConfig::new(config),
            Arc::new(Metrics::new()),
            None,
            CancellationToken::new(),
        ) else {
            panic!("the start went on without a DLQ");
        };

        assert!(err.to_string().contains("DLQ"), "{err}");
    }

    /// Exercise shared_config() getter.
    #[test]
    fn test_shared_config_getter_returns_handle() {
        let state = make_pipeline_state();
        let shared = state.shared_config();
        let config = shared.get();
        assert_eq!(config.scheduler.default_interval_secs, 300);
    }
}

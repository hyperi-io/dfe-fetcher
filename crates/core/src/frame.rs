// Project:   dfe-fetcher
// File:      crates/core/src/frame.rs
// Purpose:   Framing byte blocks into rows: lines, JSON arrays and CSV, streaming and lease-aware
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Blocks into rows.
//!
//! Every shape hands the framework bytes in blocks: an HTTP body chunk, one
//! `arrow-json` buffer per fetched batch, a slice of a file. A [`Framer`]
//! turns a block sequence into rows without seeing the whole body, and
//! [`framed`] drives one over a block stream, holding each [`LeasedBlock`] --
//! and its memory lease -- only until the rows framed from it are out. The
//! framers here are the ones every shape needs: NDJSON or plain lines, a
//! top-level JSON array, CSV records as objects and XML records as objects
//! ([`xml`]).

pub mod scan;
pub mod xml;

use std::borrow::Cow;
use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::Bytes;
use futures_core::Stream;
use futures_core::stream::BoxStream;

use scalo::grippo::format::csv::{ColumnNames, CsvConfig, CsvReader, Quoting};
use scalo::grippo::framing::{
    Frame, FrameError, FrameState, FramingConfig, FramingPlan, StreamConfig, StreamSplit,
};
use scalo::grippo::number::NumberReading;
use scalo::grippo::parse::{Fields, ParseError};

use crate::autoparse::{Autoparser, Autoparsers, Lines};
use crate::batch::Lease;
use crate::error::{Error, Result};
use scan::{next_newline, trim_range};

/// A block of bytes accounted on the memory guard until dropped.
pub struct LeasedBlock {
    bytes: Bytes,
    lease: Option<Arc<dyn Lease>>,
}

impl LeasedBlock {
    /// Lease `bytes.len()` on `lease` for the life of the block.
    #[must_use]
    pub fn new(bytes: Bytes, lease: Arc<dyn Lease>) -> Self {
        lease.add(bytes.len() as u64);
        Self {
            bytes,
            lease: Some(lease),
        }
    }

    /// A block nothing accounts for: a body chunk the transport already
    /// bounds, or a test fixture.
    #[must_use]
    pub fn unleased(bytes: Bytes) -> Self {
        Self { bytes, lease: None }
    }

    /// The block's bytes.
    #[must_use]
    pub fn bytes(&self) -> &Bytes {
        &self.bytes
    }
}

impl Drop for LeasedBlock {
    fn drop(&mut self) {
        if let Some(lease) = &self.lease {
            lease.release(self.bytes.len() as u64);
        }
    }
}

/// Something that turns blocks into rows, one boundary scan per block.
///
/// A row wholly inside one block may be a slice of it; the driver keeps the
/// block alive until its rows are out, so that is safe.
///
/// # Errors
///
/// Both methods return [`Error::Decode`] when the bytes are not the format
/// the framer expects; the stream ends with that error.
pub trait Framer: Send {
    /// Frame `chunk`, appending each complete row to `out`.
    ///
    /// # Errors
    ///
    /// [`Error::Decode`] when the chunk breaks the format.
    fn feed(&mut self, chunk: &Bytes, out: &mut Vec<Bytes>) -> Result<()>;

    /// The rows still open once the blocks have ended.
    ///
    /// # Errors
    ///
    /// [`Error::Decode`] when the input ended mid-row.
    fn finish(&mut self, out: &mut Vec<Bytes>) -> Result<()>;
}

impl<F: Framer + ?Sized> Framer for Box<F> {
    fn feed(&mut self, chunk: &Bytes, out: &mut Vec<Bytes>) -> Result<()> {
        (**self).feed(chunk, out)
    }

    fn finish(&mut self, out: &mut Vec<Bytes>) -> Result<()> {
        (**self).finish(out)
    }
}

/// Wrap a text line as `{"line": "..."}`.
#[must_use]
pub fn wrap_line(line: &[u8]) -> Bytes {
    let text = String::from_utf8_lossy(line);
    let literal = serde_json::Value::String(text.into_owned()).to_string();
    let mut out = Vec::with_capacity(literal.len() + 10);
    out.extend_from_slice(b"{\"line\":");
    out.extend_from_slice(literal.as_bytes());
    out.push(b'}');
    Bytes::from(out)
}

/// What a framer's lines are, from whether it wraps them.
fn lines(wrap: bool) -> Lines {
    if wrap { Lines::Text } else { Lines::Ndjson }
}

/// One line as a row: its fields when autoparse takes it, else the trimmed
/// slice or the line wrapped as `{"line": ...}`. A blank line is no row.
fn line_row(line: &Bytes, wrap: bool, autoparse: Option<&Autoparser>) -> Option<Bytes> {
    let (start, end) = trim_range(line);
    if start == end {
        return None;
    }
    if let Some(row) = autoparse.and_then(|parser| parser.parse(&line[start..end])) {
        return Some(row);
    }
    Some(if wrap {
        wrap_line(&line[start..end])
    } else {
        line.slice(start..end)
    })
}

/// Records cut from a block sequence by a grippo stream plan, which holds one
/// cut across blocks and never more than `max` bytes of it. Each comes out as a
/// slice of the block that held it, or owned when it was joined across blocks.
#[derive(Debug)]
struct Split {
    plan: FramingPlan,
    state: FrameState,
    max: usize,
    lines: bool,
    /// Bytes of the blocks fed since one last ended a record.
    since_record: usize,
    /// The last byte fed that isn't whitespace, `0` before the first.
    last: u8,
}

impl Split {
    #[allow(
        clippy::expect_used,
        reason = "a plan refuses only a zero bound, clamped here, and binary splits"
    )]
    fn new(split: StreamSplit, max: usize) -> Self {
        let mut config = StreamConfig::default();
        config.split = split;
        config.max_bytes = max.max(1);
        // A line keeps its byte order mark, as `split_lines` does.
        config.strip_bom = split == StreamSplit::JsonArray;
        Self {
            plan: FramingPlan::new(FramingConfig::Stream(config))
                .expect("a UTF-8 stream split with a bound above zero builds"),
            state: FrameState::default(),
            max,
            lines: split == StreamSplit::Lf,
            since_record: 0,
            last: 0,
        }
    }

    /// Frame `chunk`, handing each record to `row`.
    ///
    /// The plan reports an oversize record only where it ends, so the blocks
    /// that end none are counted and one that never ends fails within a block
    /// of the bound.
    fn feed(&mut self, chunk: &Bytes, mut row: impl FnMut(Bytes)) -> Result<()> {
        let mut ended = false;
        self.plan
            .frame_each(chunk, &mut self.state, Instant::now(), |frame| {
                ended = true;
                row(match frame.bytes {
                    Cow::Borrowed(record) => chunk.slice_ref(record),
                    Cow::Owned(record) => Bytes::from(record),
                });
            })
            .map_err(|e| self.error(e))?;
        self.count(chunk, ended)
    }

    fn count(&mut self, chunk: &[u8], ended: bool) -> Result<()> {
        // Punctuation and space between two array elements are part of neither.
        let between = !self.lines
            && self.since_record == 0
            && matches!(self.last, 0 | b',' | b'[' | b']' | b'}')
            && chunk
                .iter()
                .all(|&b| b.is_ascii_whitespace() || matches!(b, b',' | b'[' | b']'));
        if let Some(&byte) = chunk.iter().rev().find(|b| !b.is_ascii_whitespace()) {
            self.last = byte;
        }
        // A blank line is no record to the plan, and ends one all the same.
        if ended || (self.lines && next_newline(chunk).is_some()) {
            self.since_record = 0;
        } else if !between {
            self.since_record = self.since_record.saturating_add(chunk.len());
        }
        if self.since_record > self.max {
            return Err(Error::OversizePage { max: self.max });
        }
        Ok(())
    }

    /// The records still held at the end of the blocks.
    fn finish(&mut self, mut row: impl FnMut(Bytes)) -> Result<()> {
        let mut frames = Vec::new();
        let ended = self.plan.finish(&mut self.state, &mut frames);
        for frame in frames {
            row(Bytes::from(frame.bytes.into_owned()));
        }
        ended.map_err(|e| self.error(e))
    }

    fn error(&self, error: FrameError) -> Error {
        match error {
            FrameError::TooLong { .. } => Error::OversizePage { max: self.max },
            FrameError::Truncated { len } if len > self.max as u64 => {
                Error::OversizePage { max: self.max }
            }
            FrameError::Truncated { .. } => {
                Error::Decode("json_array: the body ended before the closing `]`".into())
            }
            FrameError::Malformed { offset, reason } => {
                Error::Decode(format!("json_array: byte {offset}: {reason}"))
            }
            other => Error::Decode(format!("framing: {other}")),
        }
    }
}

/// `reader` inflated as a gzip stream of one member or several, such as the
/// concatenated members a log rotation or an export writes.
#[must_use]
pub fn gunzip_reader<R: tokio::io::AsyncBufRead>(
    reader: R,
) -> async_compression::tokio::bufread::GzipDecoder<R> {
    let mut decoder = async_compression::tokio::bufread::GzipDecoder::new(reader);
    decoder.multiple_members(true);
    decoder
}

/// The non-blank lines of a complete buffer, as slices of it, each parsed by
/// `autoparse`'s parser for its kind of line.
#[must_use]
pub fn split_lines(page: &Bytes, wrap: bool, autoparse: &Autoparsers) -> Vec<Bytes> {
    let parser = autoparse.of(lines(wrap)).map(Arc::as_ref);
    let mut rows = Vec::new();
    let mut pos = 0;
    while pos < page.len() {
        let end = next_newline(&page[pos..]).map_or(page.len(), |n| pos + n + 1);
        rows.extend(line_row(&page.slice(pos..end), wrap, parser));
        pos = end;
    }
    rows
}

/// Streams `\n`-terminated lines: those wholly inside a block are slices of
/// it, a line completed from a carried prefix is one allocation. With `wrap`
/// each line lands as `{"line": ...}`; without it the trimmed line is the row.
/// A line longer than [`LineFramer::bounded`] allows is never held and fails:
/// where it ends, or within a block of the bound when it doesn't, so a body
/// with no newline (an HTML error page under a 200, a `.json` export declared
/// `ndjson`) isn't read to its end.
#[derive(Debug)]
pub struct LineFramer {
    split: Split,
    wrap: bool,
    autoparse: Option<Arc<Autoparser>>,
}

impl Default for LineFramer {
    fn default() -> Self {
        Self::new(false)
    }
}

impl LineFramer {
    /// A framer; `wrap` decides between raw lines and `{"line": ...}` objects.
    #[must_use]
    pub fn new(wrap: bool) -> Self {
        Self {
            split: Split::new(StreamSplit::Lf, usize::MAX),
            wrap,
            autoparse: None,
        }
    }

    /// Parse each line with `autoparse`'s parser for this framer's lines.
    #[must_use]
    pub fn autoparsed(mut self, autoparse: &Autoparsers) -> Self {
        self.autoparse = autoparse.of(lines(self.wrap)).cloned();
        self
    }

    /// Refuse a line longer than `max` bytes, not counting its `\n`.
    #[must_use]
    pub fn bounded(mut self, max: usize) -> Self {
        self.split = Split::new(StreamSplit::Lf, max);
        self
    }
}

impl Framer for LineFramer {
    fn feed(&mut self, chunk: &Bytes, out: &mut Vec<Bytes>) -> Result<()> {
        let (wrap, parser) = (self.wrap, self.autoparse.as_deref());
        self.split
            .feed(chunk, |line| out.extend(line_row(&line, wrap, parser)))
    }

    fn finish(&mut self, out: &mut Vec<Bytes>) -> Result<()> {
        let (wrap, parser) = (self.wrap, self.autoparse.as_deref());
        self.split
            .finish(|line| out.extend(line_row(&line, wrap, parser)))
    }
}

/// Streams the elements of a top-level array, holding at most one open
/// element: one longer than [`ArrayFramer::bounded`] allows is never held and
/// fails where it ends, or within a block of the bound when it doesn't.
#[derive(Debug)]
pub struct ArrayFramer {
    split: Split,
}

impl Default for ArrayFramer {
    fn default() -> Self {
        Self {
            split: Split::new(StreamSplit::JsonArray, usize::MAX),
        }
    }
}

impl ArrayFramer {
    /// Refuse an element longer than `max` bytes.
    #[must_use]
    pub fn bounded(self, max: usize) -> Self {
        Self {
            split: Split::new(StreamSplit::JsonArray, max),
        }
    }
}

impl Framer for ArrayFramer {
    fn feed(&mut self, chunk: &Bytes, out: &mut Vec<Bytes>) -> Result<()> {
        self.split.feed(chunk, |element| out.push(element))
    }

    fn finish(&mut self, out: &mut Vec<Bytes>) -> Result<()> {
        if self.split.last == 0 {
            return Err(Error::Decode("json_array: the body is not an array".into()));
        }
        self.split.finish(|element| out.push(element))
    }
}

/// The elements of the array occupying `page[start..end]`, as slices of `page`.
///
/// # Errors
///
/// Returns [`Error::Decode`] when the range is not a complete JSON array.
pub fn split_array(page: &Bytes, start: usize, end: usize) -> Result<Vec<Bytes>> {
    let mut framer = ArrayFramer::default();
    let mut rows = Vec::new();
    framer.feed(&page.slice(start..end), &mut rows)?;
    framer.finish(&mut rows)?;
    Ok(rows)
}

/// The offset past the closing quote of the string whose text starts at `at`.
fn past_string(json: &[u8], mut at: usize) -> usize {
    while let Some(found) = json
        .get(at..)
        .and_then(|rest| memchr::memchr2(b'"', b'\\', rest))
    {
        at += found + 1;
        if json[at - 1] == b'"' {
            return at;
        }
        at += 1;
    }
    json.len()
}

/// How many objects `json` holds when it opens as an array of objects or as
/// objects back to back, or `None` at the first value that isn't an object.
///
/// Only the values are told apart, so a text it counts may still not parse.
#[must_use]
pub fn count_objects(json: &[u8]) -> Option<usize> {
    let array = json.first() == Some(&b'[');
    let top = usize::from(array);
    let mut at = top;
    let mut depth = top;
    let mut objects = 0;
    while let Some(&byte) = json.get(at) {
        at += 1;
        match byte {
            b'{' => {
                objects += usize::from(depth == top);
                depth += 1;
            }
            b'}' | b']' => {
                depth = depth.checked_sub(1)?;
                if array && depth == 0 {
                    break;
                }
            }
            b',' if array && depth == top => {}
            _ if depth == top && !byte.is_ascii_whitespace() => return None,
            b'"' => at = past_string(json, at),
            b'[' => depth += 1,
            _ => {}
        }
    }
    Some(objects)
}

/// Streams CSV records as JSON objects keyed by the header row (or `col_<n>`
/// without one), on grippo's CSV reader. Quoting, escaped quotes and newlines
/// inside quotes read as `csv-core` reads them, a byte order mark at the start
/// is dropped however the blocks split it, a record split across blocks is
/// held by the reader, and the open record is bounded by
/// [`CsvFramer::bounded`], so a quote that never closes fails at the bound.
///
/// A record is written as grippo writes its fields: a header that repeats is a
/// list, a header holding `.` stays one key, and bytes that are not UTF-8 read
/// as the replacement character.
pub struct CsvFramer {
    reader: CsvReader,
    header: bool,
    max: usize,
}

impl std::fmt::Debug for CsvFramer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CsvFramer")
            .field("header", &self.header)
            .field("max", &self.max)
            .finish_non_exhaustive()
    }
}

impl CsvFramer {
    /// A framer; with `header` the first record names the columns.
    #[must_use]
    pub fn new(header: bool) -> Self {
        Self::build(header, usize::MAX)
    }

    /// Refuse an open record longer than `max` bytes, its delimiters and
    /// quotes counted, so a record of empty fields is bounded too.
    #[must_use]
    pub fn bounded(self, max: usize) -> Self {
        Self::build(self.header, max)
    }

    fn build(header: bool, max: usize) -> Self {
        let mut config = CsvConfig::default();
        config.header_row = header;
        config.columns = ColumnNames::Col0;
        config.quoting = Quoting::Lenient;
        config.max_bytes = max.max(1);
        let reader = CsvReader::from_config(&config).unwrap_or_else(|e| {
            unreachable!(
                "invariant: a header row with no fixed header and a bound of 1 or more builds: {e}"
            )
        });
        Self {
            reader,
            header,
            max,
        }
    }

    /// Each record in `frames` as a JSON object row.
    fn rows(&self, frames: &[Frame<'_>], out: &mut Vec<Bytes>) -> Result<()> {
        let records: Vec<_> = frames
            .iter()
            .map(|frame| String::from_utf8_lossy(&frame.bytes))
            .collect();
        let mut fields = Fields::new();
        let mut json = String::new();
        for record in &records {
            fields.clear();
            self.reader
                .parse(record.as_bytes(), &mut fields)
                .map_err(|e| self.refused(e))?;
            json.clear();
            fields
                .write_json(NumberReading::Exact, &mut json)
                .map_err(|e| Error::Decode(format!("csv: {e}")))?;
            out.push(Bytes::copy_from_slice(json.as_bytes()));
        }
        Ok(())
    }

    /// The framework's error for a record the reader refused.
    fn refused(&self, error: ParseError) -> Error {
        match error {
            ParseError::Limit { .. } => Error::OversizePage { max: self.max },
            other => Error::Decode(format!("csv: {other}")),
        }
    }
}

impl Framer for CsvFramer {
    fn feed(&mut self, chunk: &Bytes, out: &mut Vec<Bytes>) -> Result<()> {
        let mut frames = Vec::new();
        let read = self.reader.frame(chunk, &mut frames);
        self.rows(&frames, out)?;
        read.map_err(|e| self.refused(e))
    }

    fn finish(&mut self, out: &mut Vec<Bytes>) -> Result<()> {
        let mut frames = Vec::new();
        let read = self.reader.finish(&mut frames);
        self.rows(&frames, out)?;
        read.map_err(|e| self.refused(e))
    }
}

/// CSV records of a complete buffer as JSON objects keyed by the header (or
/// `col_<n>` without one).
///
/// # Errors
///
/// Returns [`Error::Decode`] when the framer refuses the bytes.
pub fn csv_rows(page: &Bytes, header: bool) -> Result<Vec<Bytes>> {
    let mut framer = CsvFramer::new(header);
    let mut rows = Vec::new();
    framer.feed(page, &mut rows)?;
    framer.finish(&mut rows)?;
    Ok(rows)
}

/// A framer driven over a block stream: rows come out as their boundaries are
/// seen, each block stays leased until the rows framed from it are out, and
/// the first block or framer error ends the stream after the rows before it.
pub struct Framed<'a, F> {
    blocks: BoxStream<'a, Result<LeasedBlock>>,
    framer: F,
    pending: VecDeque<Bytes>,
    current: Option<LeasedBlock>,
    done: bool,
}

/// Drive `framer` over `blocks`.
#[must_use]
pub fn framed<F: Framer>(blocks: BoxStream<'_, Result<LeasedBlock>>, framer: F) -> Framed<'_, F> {
    Framed {
        blocks,
        framer,
        pending: VecDeque::new(),
        current: None,
        done: false,
    }
}

impl<F: Framer + Unpin> Stream for Framed<'_, F> {
    type Item = Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        loop {
            if let Some(row) = this.pending.pop_front() {
                if this.pending.is_empty() {
                    this.current = None;
                }
                return Poll::Ready(Some(Ok(row)));
            }
            if this.done {
                return Poll::Ready(None);
            }
            let mut out = Vec::new();
            match this.blocks.as_mut().poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(block))) => {
                    if let Err(e) = this.framer.feed(block.bytes(), &mut out) {
                        this.done = true;
                        return Poll::Ready(Some(Err(e)));
                    }
                    this.pending.extend(out);
                    this.current = Some(block);
                }
                Poll::Ready(Some(Err(e))) => {
                    this.done = true;
                    return Poll::Ready(Some(Err(e)));
                }
                Poll::Ready(None) => {
                    this.done = true;
                    if let Err(e) = this.framer.finish(&mut out) {
                        return Poll::Ready(Some(Err(e)));
                    }
                    this.pending.extend(out);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::{Lease, NoLease};
    use futures::StreamExt;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicI64, Ordering};

    /// A rotation or an export writes one gzip member after another, and the
    /// reader inflates all of them.
    #[tokio::test]
    async fn gunzip_reader_inflates_every_member() {
        use std::io::Write as _;
        use tokio::io::AsyncReadExt as _;

        let member = |text: &str| {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(text.as_bytes()).unwrap();
            encoder.finish().unwrap()
        };
        let mut both = member("one\n");
        both.extend(member("two\n"));

        let mut inflated = String::new();
        gunzip_reader(&both[..])
            .read_to_string(&mut inflated)
            .await
            .unwrap();

        assert_eq!(inflated, "one\ntwo\n");
    }

    fn blocks(parts: &[&[u8]]) -> futures::stream::BoxStream<'static, Result<LeasedBlock>> {
        let owned: Vec<Result<LeasedBlock>> = parts
            .iter()
            .map(|p| Ok(LeasedBlock::unleased(Bytes::copy_from_slice(p))))
            .collect();
        futures::stream::iter(owned).boxed()
    }

    async fn rows<F: Framer + Unpin + 'static>(framer: F, parts: &[&[u8]]) -> Result<Vec<String>> {
        let mut out = Vec::new();
        let mut stream = framed(blocks(parts), framer);
        while let Some(row) = stream.next().await {
            out.push(String::from_utf8(row?.to_vec()).unwrap());
        }
        Ok(out)
    }

    #[test]
    fn lines_inside_one_chunk_are_slices_and_blanks_are_skipped() {
        let mut framer = LineFramer::new(false);
        let mut out = Vec::new();
        let chunk = Bytes::from_static(b"{\"a\":1}\n\n{\"a\":2}\r\n  \n");
        framer.feed(&chunk, &mut out).unwrap();
        assert_eq!(
            out,
            vec![
                Bytes::from_static(b"{\"a\":1}"),
                Bytes::from_static(b"{\"a\":2}")
            ]
        );
        assert!(
            std::ptr::eq(chunk.as_ptr(), out[0].as_ptr()),
            "a slice of the chunk, not a copy"
        );
        let mut tail = Vec::new();
        framer.finish(&mut tail).unwrap();
        assert_eq!(tail, [] as [bytes::Bytes; 0]);
    }

    #[test]
    fn a_line_split_across_chunks_is_carried_and_the_tail_is_flushed_at_the_end() {
        let mut framer = LineFramer::new(false);
        let mut out = Vec::new();
        framer
            .feed(&Bytes::from_static(b"{\"a\":"), &mut out)
            .unwrap();
        assert_eq!(out, [] as [bytes::Bytes; 0]);
        framer
            .feed(&Bytes::from_static(b"1}\n{\"b\""), &mut out)
            .unwrap();
        assert_eq!(out, vec![Bytes::from_static(b"{\"a\":1}")]);
        framer.feed(&Bytes::from_static(b":2}"), &mut out).unwrap();
        assert_eq!(out.len(), 1);
        framer.finish(&mut out).unwrap();
        assert_eq!(out[1], Bytes::from_static(b"{\"b\":2}"));
    }

    #[tokio::test]
    async fn ndjson_tolerates_a_missing_trailing_newline_crlf_and_a_zero_byte_body() {
        assert_eq!(
            rows(LineFramer::new(false), &[b"{\"a\":1}\n{\"a\":2}"])
                .await
                .unwrap(),
            ["{\"a\":1}", "{\"a\":2}"]
        );
        assert_eq!(
            rows(LineFramer::new(false), &[b"{\"a\":1}\r\n\r\n{\"a\":2}\r\n"])
                .await
                .unwrap(),
            ["{\"a\":1}", "{\"a\":2}"]
        );
        assert_eq!(
            rows(LineFramer::new(false), &[b""]).await.unwrap(),
            [] as [std::string::String; 0]
        );
        assert_eq!(
            rows(LineFramer::new(false), &[]).await.unwrap(),
            [] as [std::string::String; 0]
        );
    }

    /// One case of a bound: its blocks, the rows framed before the failure,
    /// and the block that fails, `None` when none does.
    type BoundCase<'a> = (&'a str, Vec<&'a [u8]>, usize, Option<usize>);

    /// Feed each case's blocks one at a time into a fresh framer bounded at
    /// 64 bytes, and list every case whose rows or failing block differ.
    fn bound_mismatches<F: Framer>(new: impl Fn() -> F, cases: Vec<BoundCase<'_>>) -> Vec<String> {
        let mut bad = Vec::new();
        for (case, blocks, rows, fails) in cases {
            let mut framer = new();
            let mut out = Vec::new();
            let mut failed = None;
            for (at, block) in blocks.iter().enumerate() {
                if let Err(e) = framer.feed(&Bytes::copy_from_slice(block), &mut out) {
                    failed = Some((at, e));
                    break;
                }
            }
            let ok = match &failed {
                None => fails.is_none(),
                Some((at, Error::OversizePage { max: 64 })) => fails == Some(*at),
                Some(_) => false,
            };
            if !ok || out.len() != rows {
                bad.push(format!(
                    "{case}: {} rows and {failed:?}, want {rows} rows and a failure on block {fails:?}",
                    out.len()
                ));
            }
        }
        bad
    }

    /// Feed `blocks` then end the stream: the rows out, and where it failed --
    /// the block's index, or `blocks.len()` for the end.
    fn bounded_run(mut framer: impl Framer, blocks: &[&[u8]]) -> (usize, Option<usize>) {
        let mut out = Vec::new();
        for (at, block) in blocks.iter().enumerate() {
            if let Err(e) = framer.feed(&Bytes::copy_from_slice(block), &mut out) {
                assert!(matches!(e, Error::OversizePage { max: 64 }), "{e:?}");
                return (out.len(), Some(at));
            }
        }
        match framer.finish(&mut out) {
            Ok(()) => (out.len(), None),
            Err(e) => {
                assert!(matches!(e, Error::OversizePage { max: 64 }), "{e:?}");
                (out.len(), Some(blocks.len()))
            }
        }
    }

    /// Blocks, then the rows out and where it failed.
    type Bounded<'a> = (&'a [&'a [u8]], (usize, Option<usize>));

    /// A line past the bound fails after the rows before it: where it ends,
    /// and one that never ends on the block that takes the count past.
    #[test]
    fn a_line_longer_than_the_bound_fails_within_a_block_of_it() {
        let long = [b'x'; 200];
        let ended = [&long[..], b"\n"].concat();
        let thirty = &long[..30];
        let row = &b"{\"a\":1}\n"[..];
        let cases: [Bounded<'_>; 4] = [
            (&[row, &ended[..]], (1, Some(1))),
            (&[row, &long[..]], (1, Some(1))),
            (&[row, thirty, thirty, thirty, thirty], (1, Some(3))),
            (&[&long[..40], b"\n"], (1, None)),
        ];
        for (blocks, want) in cases {
            let framer = LineFramer::new(false).bounded(64);
            assert_eq!(bounded_run(framer, blocks), want, "{blocks:?}");
        }
    }

    #[test]
    fn an_array_element_longer_than_the_bound_fails_within_a_block_of_it() {
        let head = &b"[{\"a\":1},{\"blob\":\""[..];
        let blob = [b'x'; 200];
        let thirty = &blob[..30];
        let cases: [Bounded<'_>; 3] = [
            (&[head, &blob[..], b"\"}]"], (1, Some(1))),
            (&[head, thirty, thirty, thirty, thirty], (1, Some(3))),
            (&[b"[1,2,3]"], (3, None)),
        ];
        for (blocks, want) in cases {
            let framer = ArrayFramer::default().bounded(64);
            assert_eq!(bounded_run(framer, blocks), want, "{blocks:?}");
        }
    }

    /// Blank lines and the whitespace between elements are no part of a
    /// record, however many blocks of them arrive.
    #[test]
    fn blank_runs_past_the_bound_do_not_fail() {
        let newlines = &[b'\n'; 40][..];
        let spaced = &b"                    \r\n\n"[..];
        let lines = [
            b"a\n", newlines, newlines, newlines, spaced, spaced, spaced, b"b\n",
        ];
        let framer = LineFramer::new(false).bounded(64);
        assert_eq!(bounded_run(framer, &lines), (2, None));

        let blank = &[b' '; 40][..];
        for blocks in [
            [b"[1,", blank, blank, blank, b"2]"],
            [b"[", blank, blank, blank, b"1,2]"],
            [b"[1,2]", blank, blank, blank, b"\n"],
        ] {
            let framer = ArrayFramer::default().bounded(64);
            assert_eq!(bounded_run(framer, &blocks), (2, None), "{blocks:?}");
        }
    }

    #[tokio::test]
    async fn plain_lines_are_wrapped_as_json_with_escaping() {
        assert_eq!(
            rows(LineFramer::new(true), &[b"v1.0.0\nv1.1.0 \"quoted\"\n"])
                .await
                .unwrap(),
            [r#"{"line":"v1.0.0"}"#, r#"{"line":"v1.1.0 \"quoted\""}"#]
        );
    }

    /// Each framer, with autoparse on and off, over a CEF line carried across
    /// blocks, a plain line and a JSON line: on, the CEF line leaves as its
    /// fields and the rest as they would with it off.
    #[tokio::test]
    async fn an_autoparsed_framer_turns_the_lines_a_format_takes_into_fields() {
        use crate::autoparse::{AutoparseConfig, OFF};
        let on = Autoparsers::build(
            &AutoparseConfig {
                enabled: true,
                candidates: None,
            },
            "fw",
        )
        .unwrap();
        let blocks: [&[u8]; 2] = [
            b"CEF:0|Acme|Firewall|1.0|100|blo",
            b"cked|5|src=10.0.0.1\nplain text\n{\"a\":1}\n",
        ];
        let page = Bytes::from([blocks[0], blocks[1]].concat());
        let cef = r#"{"device_vendor":"Acme""#;
        // (wrap, autoparse, the rows with `cef` standing for the CEF line's fields)
        let cases: [(bool, &Autoparsers, [&str; 3]); 4] = [
            (
                true,
                &on,
                [cef, r#"{"line":"plain text"}"#, r#"{"line":"{\"a\":1}"}"#],
            ),
            (
                true,
                &OFF,
                [
                    r#"{"line":"CEF:0|Acme|Firewall|1.0|100|blocked|5|src=10.0.0.1"}"#,
                    r#"{"line":"plain text"}"#,
                    r#"{"line":"{\"a\":1}"}"#,
                ],
            ),
            // An NDJSON line tries `[gelf]` alone, so CEF passes through.
            (
                false,
                &on,
                [
                    "CEF:0|Acme|Firewall|1.0|100|blocked|5|src=10.0.0.1",
                    "plain text",
                    r#"{"a":1}"#,
                ],
            ),
            (
                false,
                &OFF,
                [
                    "CEF:0|Acme|Firewall|1.0|100|blocked|5|src=10.0.0.1",
                    "plain text",
                    r#"{"a":1}"#,
                ],
            ),
        ];
        for (wrap, autoparse, want) in cases {
            let streamed = rows(LineFramer::new(wrap).autoparsed(autoparse), &blocks)
                .await
                .unwrap();
            let paged: Vec<String> = split_lines(&page, wrap, autoparse)
                .iter()
                .map(|row| String::from_utf8(row.to_vec()).unwrap())
                .collect();
            assert_eq!(streamed, paged, "wrap={wrap}: streamed and paged agree");
            assert_eq!(streamed.len(), 3, "{streamed:?}");
            for (got, want) in streamed.iter().zip(want) {
                if want == cef {
                    assert!(
                        got.starts_with('{') && got.contains(r#""device_vendor":"Acme""#),
                        "{got}"
                    );
                } else {
                    assert_eq!(got, want, "wrap={wrap}");
                }
            }
        }
    }

    #[tokio::test]
    async fn json_array_streams_elements_across_chunk_boundaries_and_rejects_truncation() {
        assert_eq!(
            rows(
                ArrayFramer::default(),
                &[b"[{\"a\":1},", b" {\"a\":", b"2}]"]
            )
            .await
            .unwrap(),
            ["{\"a\":1}", "{\"a\":2}"]
        );
        assert_eq!(
            rows(ArrayFramer::default(), &[b"[", b"]"]).await.unwrap(),
            [] as [std::string::String; 0]
        );
        assert!(
            rows(ArrayFramer::default(), &[b"[{\"a\":1}"])
                .await
                .is_err(),
            "unterminated"
        );
        assert!(
            rows(ArrayFramer::default(), &[b"[{\"a\":1}] x"])
                .await
                .is_err(),
            "trailing garbage"
        );
        assert!(
            rows(ArrayFramer::default(), &[b""]).await.is_err(),
            "an empty body is not an array"
        );
    }

    #[tokio::test]
    async fn csv_streams_records_as_objects_across_chunks_with_quoted_newlines() {
        let got = rows(
            CsvFramer::new(true),
            &[
                b"EVENT_TYPE,MESS",
                b"AGE\nLogin,\"multi\nli",
                b"ne\"\nLogout,ok",
            ],
        )
        .await
        .unwrap();
        assert_eq!(got.len(), 2, "{got:?}");
        let first: serde_json::Value = serde_json::from_str(&got[0]).unwrap();
        assert_eq!(first["EVENT_TYPE"], "Login");
        assert_eq!(first["MESSAGE"], "multi\nline");
        let second: serde_json::Value = serde_json::from_str(&got[1]).unwrap();
        assert_eq!(second["EVENT_TYPE"], "Logout");
        assert_eq!(second["MESSAGE"], "ok", "a final record without a newline");

        let got = rows(
            CsvFramer::new(true),
            &[b"\xef\xbb", b"\xbfuser.name,x[0]\nada,1\n"],
        )
        .await
        .unwrap();
        assert_eq!(
            got,
            [r#"{"user.name":"ada","x[0]":"1"}"#],
            "a byte order mark split across blocks is dropped, and header names are keys as written"
        );

        let got = rows(CsvFramer::new(true), &[b"a,a,b\n1,2,3\n"])
            .await
            .unwrap();
        assert_eq!(
            got,
            [r#"{"a":["1","2"],"b":"3"}"#],
            "a repeated header is a list"
        );

        let got = rows(CsvFramer::new(true), &[b"h\n\xff\n"]).await.unwrap();
        assert_eq!(
            got,
            ["{\"h\":\"\u{fffd}\"}"],
            "bytes that are not UTF-8 read lossily"
        );
    }

    #[tokio::test]
    async fn csv_without_a_header_names_columns_by_position_and_skips_blank_lines() {
        let got = rows(CsvFramer::new(false), &[b"a,b\n\nc,d\n"])
            .await
            .unwrap();
        assert_eq!(got.len(), 2, "{got:?}");
        let row: serde_json::Value = serde_json::from_str(&got[0]).unwrap();
        assert_eq!(row["col_0"], "a");
        assert_eq!(row["col_1"], "b");
        assert_eq!(
            rows(CsvFramer::new(true), &[b"only,header\n"])
                .await
                .unwrap(),
            [] as [std::string::String; 0]
        );
        assert_eq!(
            rows(CsvFramer::new(true), &[b""]).await.unwrap(),
            [] as [std::string::String; 0]
        );
    }

    /// The open CSV record is bounded like an open line: a quote that never
    /// closes, or a record of empty fields that never ends, fails on the block
    /// that takes it past the bound, not when the body ends.
    #[test]
    fn an_open_csv_record_fails_on_the_block_that_passes_the_bound() {
        let open_quote = [&b"a,b\n1,\""[..], &[b'x'; 4096][..]].concat();
        let empty_fields = [&b"a\n"[..], &[b','; 4096][..]].concat();
        let ended = [&b"a,b\n1,"[..], &[b'x'; 100][..], b"\n"].concat();
        let fits = [&b"a,b\n1,\""[..], &[b'x'; 40][..], b"\"\n"].concat();
        let forty = &[b'x'; 40][..];
        let cases: Vec<BoundCase<'_>> = vec![
            ("open quote", vec![&open_quote[..]], 0, Some(0)),
            ("empty fields", vec![&empty_fields[..]], 0, Some(0)),
            (
                "open quote over blocks under the bound",
                vec![&b"a,b\n1,2\n3,\""[..], forty, forty, forty],
                1,
                Some(2),
            ),
            ("ends in its block", vec![&ended[..]], 0, Some(0)),
            ("under the bound", vec![&fits[..]], 1, None),
        ];
        let bad = bound_mismatches(|| CsvFramer::new(true).bounded(64), cases);
        assert!(bad.is_empty(), "{bad:#?}");
    }

    #[test]
    fn objects_are_counted_up_to_the_first_value_that_is_not_one() {
        for (json, want) in [
            ("[{},{}]", Some(2)),
            ("[]", Some(0)),
            ("{}{}\n{}", Some(3)),
            (r#"{"a":[{},{}],"b":{}}{}"#, Some(2)),
            (r#"[{"a":"}{\"},{"},{"b":"\\"}]"#, Some(2)),
            ("[1,2]", None),
            ("[{},1,{}]", None),
            ("[{},[{}]]", None),
            ("{} 1 {}", None),
            ("{},{}", None),
            ("{}}{}", None),
        ] {
            assert_eq!(count_objects(json.as_bytes()), want, "{json}");
        }
    }

    #[test]
    fn page_helpers_frame_a_whole_buffer_the_same_way() {
        let page = Bytes::from_static(b"{\"a\":1}\n{\"a\":2}");
        assert_eq!(split_lines(&page, false, &crate::autoparse::OFF).len(), 2);
        let arr = Bytes::from_static(b"[1, 2]");
        assert_eq!(split_array(&arr, 0, arr.len()).unwrap(), ["1", "2"]);
        assert!(split_array(&Bytes::from_static(b"[1,"), 0, 3).is_err());
        let csv = csv_rows(&Bytes::from_static(b"h\nv\n"), true).unwrap();
        assert_eq!(&csv[0][..], br#"{"h":"v"}"#);
    }

    struct Counting(AtomicI64);

    impl Lease for Counting {
        fn add(&self, bytes: u64) {
            self.0.fetch_add(bytes.cast_signed(), Ordering::SeqCst);
        }
        fn release(&self, bytes: u64) {
            self.0.fetch_sub(bytes.cast_signed(), Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn a_block_is_leased_until_its_last_row_is_yielded() {
        let lease = Arc::new(Counting(AtomicI64::new(0)));
        let l: Arc<dyn Lease> = lease.clone();
        let block = LeasedBlock::new(Bytes::from_static(b"{\"id\":1}\n{\"id\":2}\n"), l.clone());
        assert_eq!(lease.0.load(Ordering::SeqCst), 18);
        let blocks = futures::stream::iter(vec![Ok(block)]).boxed();
        let mut rows = framed(blocks, LineFramer::new(false));
        let first = rows.next().await.unwrap().unwrap();
        assert_eq!(&first[..], b"{\"id\":1}");
        assert_eq!(
            lease.0.load(Ordering::SeqCst),
            18,
            "the block stays leased while a row of it is still pending"
        );
        let second = rows.next().await.unwrap().unwrap();
        assert_eq!(&second[..], b"{\"id\":2}");
        assert_eq!(
            lease.0.load(Ordering::SeqCst),
            0,
            "released with the last row"
        );
        assert!(rows.next().await.is_none());
    }

    #[tokio::test]
    async fn a_producer_error_ends_the_stream_after_the_rows_before_it() {
        let l: Arc<dyn Lease> = Arc::new(NoLease);
        let blocks = futures::stream::iter(vec![
            Ok(LeasedBlock::new(
                Bytes::from_static(b"{\"id\":1}\n"),
                l.clone(),
            )),
            Err(Error::Source("cursor broke".into())),
        ])
        .boxed();
        let mut rows = framed(blocks, LineFramer::new(false));
        assert!(rows.next().await.unwrap().is_ok());
        assert!(rows.next().await.unwrap().is_err());
        assert!(rows.next().await.is_none());
    }

    #[tokio::test]
    async fn a_framer_error_ends_the_stream_and_the_block_lease_is_released() {
        let lease = Arc::new(Counting(AtomicI64::new(0)));
        let l: Arc<dyn Lease> = lease.clone();
        let blocks = futures::stream::iter(vec![Ok(LeasedBlock::new(
            Bytes::from_static(b"not an array"),
            l.clone(),
        ))])
        .boxed();
        let mut rows = framed(blocks, ArrayFramer::default());
        assert!(rows.next().await.unwrap().is_err());
        assert!(rows.next().await.is_none());
        drop(rows);
        assert_eq!(lease.0.load(Ordering::SeqCst), 0);
    }
}

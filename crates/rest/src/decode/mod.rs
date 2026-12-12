// Project:   dfe-fetcher
// File:      crates/rest/src/decode/mod.rs
// Purpose:   The decoder axis: framing a response body into rows, streaming where the format allows
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The decoder axis.
//!
//! A [`Decoder`] frames a response body into rows. NDJSON, JSON arrays, plain
//! lines and XML stream: the body is pulled chunk by chunk and a row is yielded
//! as soon as its boundary is seen, so an unpolled body stalls the TCP window
//! and memory is bounded by one row. `json_at`, `document` and `csv` are
//! page-bounded: the body is read whole under `max_page_bytes` and rows are
//! slices of that one buffer. `gzip` inflates a member sequence in front of any
//! of them. Rows are the provider's bytes; nothing here parses a row. The
//! framers themselves are the framework's ([`dfe_fetcher_core::frame`]); this
//! module decides which one a profile's `rows` spec selects and feeds it the
//! response body.

use bytes::{Bytes, BytesMut};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use serde_json::value::RawValue;

use dfe_fetcher_core::autoparse::{Autoparsers, OFF};
use dfe_fetcher_core::error::{Error, Result};
use dfe_fetcher_core::frame::scan::trim_line;
use dfe_fetcher_core::frame::xml::{XmlFramer, XmlSettings, xml_rows};
use dfe_fetcher_core::frame::{
    ArrayFramer, Framer, LeasedBlock, LineFramer, csv_rows, framed, split_array, split_lines,
};

use crate::profile::{DecoderKind, RowsSpec, WhenAbsent};

/// A response body as it arrives.
pub type ByteStream<'a> = BoxStream<'a, Result<Bytes>>;
/// Rows framed from a body.
pub type RowBytes<'a> = BoxStream<'a, Result<Bytes>>;

/// Framing of a response body into rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decoder {
    /// One JSON object per line, streamed.
    Ndjson,
    /// A top-level JSON array, streamed element by element.
    JsonArray,
    /// A wrapped page read whole; rows at this JSON pointer.
    ///
    /// A pointer that leads nowhere is a decode error, so a 2xx error body or
    /// a changed response shape fails the unit instead of reading as an empty
    /// page the checkpoint then passes. `null` at the pointer is an empty page.
    ///
    /// SHORTCUT: the page is buffered up to `max_page_bytes`; a pointer-aware
    /// streaming framer lifts that when a provider's single page exceeds
    /// 16 MiB with no `.jsonl` or array form.
    JsonAt {
        /// JSON pointer to the row array.
        at: String,
        /// What a pointer that leads nowhere means.
        when_absent: WhenAbsent,
    },
    /// The whole body is one row.
    Document,
    /// A JSON document read whole: a top-level array is one row per
    /// element, anything else is one row.
    Json,
    /// Plain text lines, each wrapped as `{"line": ...}`.
    Lines,
    /// CSV read whole, one object per record.
    Csv {
        /// The first record names the columns.
        header: bool,
    },
    /// XML, one object per record, streamed. A SOAP Fault fails as `soap_fault`.
    Xml(XmlSettings),
    /// A gzip member sequence inflated in front of the inner decoder.
    Gzip(Box<Decoder>),
    /// The inner decoder's rows are JSON strings whose content is the row
    /// (AWS Config's `Results`); each is unquoted.
    Quoted(Box<Decoder>),
}

impl Decoder {
    /// Build from the grammar's row spec.
    #[must_use]
    pub fn build(spec: &RowsSpec) -> Self {
        let mut decoder = match spec.decoder {
            DecoderKind::JsonArray => Decoder::JsonArray,
            DecoderKind::Ndjson => Decoder::Ndjson,
            DecoderKind::JsonAt => Decoder::JsonAt {
                at: spec.at.clone().unwrap_or_default(),
                when_absent: spec.when_absent,
            },
            DecoderKind::Document => Decoder::Document,
            DecoderKind::Json => Decoder::Json,
            DecoderKind::Lines => Decoder::Lines,
            DecoderKind::Csv => Decoder::Csv {
                header: spec.header,
            },
            DecoderKind::Xml => Decoder::Xml(spec.xml.clone()),
        };
        if spec.gzip {
            decoder = Decoder::Gzip(Box::new(decoder));
        }
        if spec.quoted {
            decoder = Decoder::Quoted(Box::new(decoder));
        }
        decoder
    }

    /// Whether framing needs the whole body in memory.
    #[must_use]
    pub fn is_page_bounded(&self) -> bool {
        match self {
            Decoder::Ndjson | Decoder::JsonArray | Decoder::Lines | Decoder::Xml(_) => false,
            Decoder::JsonAt { .. } | Decoder::Document | Decoder::Json | Decoder::Csv { .. } => {
                true
            }
            Decoder::Gzip(inner) | Decoder::Quoted(inner) => inner.is_page_bounded(),
        }
    }

    /// Frame a body as it arrives. Streaming decoders yield rows per chunk,
    /// with one open row bounded by `max_page_bytes`; page-bounded ones read
    /// the body whole under the same bound first.
    pub fn frame<'a>(&'a self, body: ByteStream<'a>, max_page_bytes: usize) -> RowBytes<'a> {
        self.frame_with(body, max_page_bytes, &OFF)
    }

    /// [`Decoder::frame`], with each NDJSON or text line parsed by `autoparse`.
    pub fn frame_with<'a>(
        &'a self,
        body: ByteStream<'a>,
        max_page_bytes: usize,
        autoparse: &Autoparsers,
    ) -> RowBytes<'a> {
        let lines = |wrap| {
            LineFramer::new(wrap)
                .bounded(max_page_bytes)
                .autoparsed(autoparse)
        };
        match self {
            Decoder::Ndjson => stream_framed(body, lines(false)),
            Decoder::Lines => stream_framed(body, lines(true)),
            Decoder::JsonArray => {
                stream_framed(body, ArrayFramer::default().bounded(max_page_bytes))
            }
            Decoder::Xml(settings) => stream_framed(body, XmlFramer::new(settings, max_page_bytes)),
            Decoder::Gzip(inner) => inner.frame_with(gunzip(body), max_page_bytes, autoparse),
            // A quoted row is a JSON string to unquote, never a line to parse.
            Decoder::Quoted(inner) => inner
                .frame(body, max_page_bytes)
                .map(|row| row.and_then(|row| unquote(&row)))
                .boxed(),
            Decoder::JsonAt { .. } | Decoder::Document | Decoder::Json | Decoder::Csv { .. } => {
                let page = async move {
                    let page = collect_page(body, max_page_bytes).await?;
                    self.frame_page(&page)
                };
                futures::stream::once(page)
                    .map(|rows| match rows {
                        Ok(rows) => futures::stream::iter(rows.into_iter().map(Ok)).boxed(),
                        Err(e) => futures::stream::once(async move { Err(e) }).boxed(),
                    })
                    .flatten()
                    .boxed()
            }
        }
    }

    /// The body as the framer reads it: inflated for each gzip layer, so a
    /// caller that buffers a page whole for [`Decoder::frame_page`] (or for
    /// its pager) bounds and reads the inflated bytes.
    pub fn inflate<'a>(&self, body: ByteStream<'a>) -> ByteStream<'a> {
        match self {
            Decoder::Gzip(inner) => inner.inflate(gunzip(body)),
            Decoder::Quoted(inner) => inner.inflate(body),
            Decoder::Ndjson
            | Decoder::JsonArray
            | Decoder::JsonAt { .. }
            | Decoder::Document
            | Decoder::Json
            | Decoder::Lines
            | Decoder::Csv { .. }
            | Decoder::Xml(_) => body,
        }
    }

    /// Frame a page the caller already holds, already passed through
    /// [`Decoder::inflate`]; rows are slices of `page`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Decode`] when the page does not have the shape the
    /// decoder expects (not an array at the pointer, malformed CSV).
    pub fn frame_page(&self, page: &Bytes) -> Result<Vec<Bytes>> {
        self.frame_page_with(page, &OFF)
    }

    /// [`Decoder::frame_page`], with each NDJSON or text line parsed by
    /// `autoparse`.
    ///
    /// # Errors
    ///
    /// As [`Decoder::frame_page`].
    pub fn frame_page_with(&self, page: &Bytes, autoparse: &Autoparsers) -> Result<Vec<Bytes>> {
        match self {
            Decoder::Ndjson => Ok(split_lines(page, false, autoparse)),
            Decoder::Lines => Ok(split_lines(page, true, autoparse)),
            Decoder::JsonArray => split_array(page, 0, page.len()),
            Decoder::JsonAt { at, when_absent } => match raw_at(page, at, *when_absent)? {
                Some((start, end)) => split_array(page, start, end),
                None => Ok(Vec::new()),
            },
            Decoder::Document => Ok(if trim_line(page).is_empty() {
                Vec::new()
            } else {
                vec![page.clone()]
            }),
            Decoder::Json => {
                let trimmed = trim_line(page);
                match trimmed.first() {
                    None => Ok(Vec::new()),
                    Some(b'[') => split_array(page, 0, page.len()),
                    Some(_) => Ok(vec![page.clone()]),
                }
            }
            Decoder::Csv { header } => csv_rows(page, *header),
            Decoder::Xml(settings) => xml_rows(page, settings),
            Decoder::Gzip(inner) => inner.frame_page_with(page, autoparse),
            Decoder::Quoted(inner) => inner
                .frame_page(page)?
                .iter()
                .map(|row| unquote(row))
                .collect(),
        }
    }
}

/// The content of a framed row that is a JSON string.
fn unquote(row: &[u8]) -> Result<Bytes> {
    serde_json::from_slice::<String>(row)
        .map(Bytes::from)
        .map_err(|e| Error::Decode(format!("quoted row is not a JSON string: {e}")))
}

/// Read a body whole, refusing one larger than `max`.
///
/// # Errors
///
/// Returns [`Error::OversizePage`] once the body passes `max` bytes, or the
/// body stream's own error.
pub async fn collect_page(mut body: ByteStream<'_>, max: usize) -> Result<Bytes> {
    let mut page = BytesMut::new();
    while let Some(chunk) = body.next().await {
        let chunk = chunk?;
        if page.len() + chunk.len() > max {
            return Err(Error::OversizePage { max });
        }
        page.extend_from_slice(&chunk);
    }
    Ok(page.freeze())
}

/// Inflate a gzip member sequence in front of another decoder.
fn gunzip(body: ByteStream<'_>) -> ByteStream<'_> {
    use async_compression::tokio::bufread::GzipDecoder;
    use tokio_util::io::{ReaderStream, StreamReader};

    let reader = StreamReader::new(body.map_err(std::io::Error::other));
    let mut decoder = GzipDecoder::new(reader);
    decoder.multiple_members(true);
    ReaderStream::new(decoder)
        .map_err(|e| Error::Decode(format!("gzip: {e}")))
        .boxed()
}

/// Drive a framer over a body stream. Body chunks are not leased: reqwest
/// bounds them by the TCP window and the batcher leases the rows.
fn stream_framed<'a, F: Framer + Unpin + 'a>(body: ByteStream<'a>, framer: F) -> RowBytes<'a> {
    framed(body.map_ok(LeasedBlock::unleased).boxed(), framer).boxed()
}

/// Byte range of the array at a JSON pointer, without building a `Value` tree:
/// each level is read as a map or list of raw slices.
///
/// `None` for `null` there (an empty page), and for a pointer that leads
/// nowhere under [`WhenAbsent::Empty`]; under [`WhenAbsent::Fail`] that is an error.
fn raw_at(page: &Bytes, pointer: &str, absent: WhenAbsent) -> Result<Option<(usize, usize)>> {
    let base = page.as_ptr() as usize;
    let mut current: &[u8] = page;
    for segment in pointer.split('/').skip(1) {
        let segment = segment.replace("~1", "/").replace("~0", "~");
        let trimmed = trim_line(current);
        let next: Option<&RawValue> = match trimmed.first() {
            Some(b'{') => {
                // Owned keys: a borrowed one cannot hold a key spelled with an escape.
                let map: std::collections::HashMap<String, &RawValue> =
                    serde_json::from_slice(trimmed)
                        .map_err(|e| Error::Decode(format!("json_at `{pointer}`: {e}")))?;
                map.get(segment.as_str()).copied()
            }
            Some(b'[') => {
                let list: Vec<&RawValue> = serde_json::from_slice(trimmed)
                    .map_err(|e| Error::Decode(format!("json_at `{pointer}`: {e}")))?;
                segment
                    .parse::<usize>()
                    .ok()
                    .and_then(|i| list.get(i).copied())
            }
            _ => None,
        };
        match next {
            Some(raw) => current = raw.get().as_bytes(),
            None if absent == WhenAbsent::Empty => return Ok(None),
            None => {
                return Err(Error::Decode(format!(
                    "json_at `{pointer}`: nothing at the pointer"
                )));
            }
        }
    }
    let trimmed = trim_line(current);
    match trimmed.first() {
        None => Ok(None),
        Some(b'n') if trimmed == b"null" => Ok(None),
        Some(b'[') => {
            let start = trimmed.as_ptr() as usize - base;
            Ok(Some((start, start + trimmed.len())))
        }
        Some(_) => Err(Error::Decode(format!(
            "json_at `{pointer}`: the value there is not an array"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use std::io::Write as _;

    fn chunks(parts: &[&[u8]]) -> ByteStream<'static> {
        let owned: Vec<Result<Bytes>> = parts
            .iter()
            .map(|p| Ok(Bytes::copy_from_slice(p)))
            .collect();
        futures::stream::iter(owned).boxed()
    }

    fn json_at(at: &str) -> Decoder {
        Decoder::JsonAt {
            at: at.into(),
            when_absent: WhenAbsent::Fail,
        }
    }

    async fn rows(decoder: &Decoder, parts: &[&[u8]]) -> Result<Vec<String>> {
        let mut out = Vec::new();
        let mut stream = decoder.frame(chunks(parts), 1024 * 1024);
        while let Some(row) = stream.next().await {
            out.push(String::from_utf8(row?.to_vec()).unwrap());
        }
        Ok(out)
    }

    #[tokio::test]
    async fn ndjson_with_and_without_a_trailing_newline() {
        let d = Decoder::Ndjson;
        assert_eq!(
            rows(&d, &[b"{\"a\":1}\n{\"a\":2}\n"]).await.unwrap(),
            ["{\"a\":1}", "{\"a\":2}"]
        );
        assert_eq!(
            rows(&d, &[b"{\"a\":1}\n{\"a\":2}"]).await.unwrap(),
            ["{\"a\":1}", "{\"a\":2}"],
            "certificates.jsonl has no trailing newline"
        );
    }

    #[tokio::test]
    async fn ndjson_zero_byte_body_is_an_empty_store_and_a_bare_object_is_one_row() {
        let d = Decoder::Ndjson;
        assert_eq!(
            rows(&d, &[b""]).await.unwrap(),
            [] as [std::string::String; 0]
        );
        assert_eq!(rows(&d, &[]).await.unwrap(), [] as [std::string::String; 0]);
        assert_eq!(
            rows(&d, &[b"{\"only\":true}"]).await.unwrap(),
            ["{\"only\":true}"]
        );
    }

    #[tokio::test]
    async fn ndjson_tolerates_crlf_blank_lines_and_chunk_splits_mid_line() {
        let d = Decoder::Ndjson;
        assert_eq!(
            rows(&d, &[b"{\"a\":1}\r\n\r\n{\"a\":2}\r\n"])
                .await
                .unwrap(),
            ["{\"a\":1}", "{\"a\":2}"]
        );
        assert_eq!(
            rows(&d, &[b"{\"a\":", b"1}\n{\"a\":2", b"}\n{\"a\"", b":3}"])
                .await
                .unwrap(),
            ["{\"a\":1}", "{\"a\":2}", "{\"a\":3}"]
        );
    }

    #[tokio::test]
    async fn json_array_streams_elements_across_chunk_boundaries() {
        let d = Decoder::JsonArray;
        assert_eq!(
            rows(&d, &[b"[{\"a\":1},", b" {\"a\":", b"2}]"])
                .await
                .unwrap(),
            ["{\"a\":1}", "{\"a\":2}"]
        );
        assert_eq!(
            rows(&d, &[b" \n[\n  {\"a\":1}\n]\n"]).await.unwrap(),
            ["{\"a\":1}"]
        );
        assert_eq!(
            rows(&d, &[b"[]"]).await.unwrap(),
            [] as [std::string::String; 0]
        );
        assert_eq!(
            rows(&d, &[b"[", b"]"]).await.unwrap(),
            [] as [std::string::String; 0]
        );
    }

    #[tokio::test]
    async fn json_array_keeps_brackets_inside_strings_and_nested_containers_intact() {
        let d = Decoder::JsonArray;
        let body = br#"[{"s":"a]b}c\"d\\","n":{"l":[1,[2,3]]}},{"t":"[{"}]"#;
        assert_eq!(
            rows(&d, &[body]).await.unwrap(),
            [r#"{"s":"a]b}c\"d\\","n":{"l":[1,[2,3]]}}"#, r#"{"t":"[{"}"#]
        );
        assert_eq!(
            rows(&d, &[b"[1, \"two\", true, null, 4.5]"]).await.unwrap(),
            ["1", "\"two\"", "true", "null", "4.5"]
        );
    }

    #[tokio::test]
    async fn json_array_rejects_garbage_and_truncation() {
        let d = Decoder::JsonArray;
        assert!(rows(&d, &[b"{\"a\":1}"]).await.is_err(), "not an array");
        assert!(rows(&d, &[b"[{\"a\":1}"]).await.is_err(), "unterminated");
        assert!(
            rows(&d, &[b"[{\"a\":1}] x"]).await.is_err(),
            "trailing garbage"
        );
        assert!(rows(&d, &[b"[{\"a\":1},]"]).await.is_err(), "stray comma");
        assert!(
            rows(&d, &[b""]).await.is_err(),
            "an empty body is not an array"
        );
    }

    #[tokio::test]
    async fn json_at_frames_the_array_at_a_pointer_as_slices_of_the_page() {
        let d = json_at("/assets");
        assert!(d.is_page_bounded());
        let page = Bytes::from_static(br#"{"assets": [{"id":"a"}, {"id":"b"}], "next_key": "k"}"#);
        let framed = d.frame_page(&page).unwrap();
        assert_eq!(framed.len(), 2);
        assert_eq!(&framed[0][..], br#"{"id":"a"}"#);
        assert_eq!(&framed[1][..], br#"{"id":"b"}"#);
        assert!(
            std::ptr::eq(page.as_ptr().wrapping_add(12), framed[0].as_ptr()),
            "a slice of the page buffer, not a copy"
        );
        let nested = json_at("/data/items");
        let page = Bytes::from_static(br#"{"data":{"items":[1,2]}}"#);
        assert_eq!(nested.frame_page(&page).unwrap().len(), 2);
    }

    /// A key spelled with an escape, at the pointer or beside it, is the key it
    /// decodes to, so the page frames rather than failing to read.
    #[tokio::test]
    async fn json_at_reads_a_page_whose_keys_carry_escapes() {
        let d = json_at("/data/items");
        for page in [
            &br#"{"d\u0061ta":{"items":[1,2]}}"#[..],
            br#"{"next\u005fkey":"k","data":{"items":[1,2]}}"#,
            br#"{"data":{"it\/ems":0,"items":[1,2]}}"#,
        ] {
            let framed = d.frame_page(&Bytes::copy_from_slice(page)).unwrap();
            assert_eq!(framed, ["1", "2"], "{}", String::from_utf8_lossy(page));
        }
    }

    /// A pointer that leads nowhere fails the page, so a 2xx error body or a
    /// changed response shape never reads as an empty page the checkpoint
    /// then passes. `null` is the provider saying there is nothing.
    #[tokio::test]
    async fn json_at_with_an_absent_pointer_is_a_decode_error_and_null_is_an_empty_page() {
        let d = json_at("/users");
        for body in [
            &br#"{"next_key":""}"#[..],
            br#"{"error":{"message":"quota exceeded"}}"#,
            br"[]",
            b"",
        ] {
            let err = d.frame_page(&Bytes::copy_from_slice(body)).unwrap_err();
            assert!(matches!(err, Error::Decode(_)), "{body:?}: {err}");
        }
        assert!(
            rows(&d, &[br#"{"error":"x"}"#]).await.is_err(),
            "the streamed page fails too"
        );
        let nested = json_at("/data/items");
        assert!(
            nested
                .frame_page(&Bytes::from_static(br#"{"data":{}}"#))
                .is_err(),
            "a missing leaf under a present parent"
        );
        assert_eq!(
            d.frame_page(&Bytes::from_static(br#"{"users":null}"#))
                .unwrap(),
            [] as [bytes::Bytes; 0]
        );
        assert_eq!(
            d.frame_page(&Bytes::from_static(br#"{"users":[]}"#))
                .unwrap(),
            [] as [bytes::Bytes; 0]
        );
        assert!(
            d.frame_page(&Bytes::from_static(br#"{"users":{}}"#))
                .is_err(),
            "not an array"
        );
    }

    /// A profile whose provider omits the key on an empty page opts in, and
    /// then an absent pointer, a null and an empty body are all empty pages.
    #[tokio::test]
    async fn json_at_when_absent_empty_reads_an_absent_pointer_as_an_empty_page() {
        let spec = RowsSpec {
            decoder: DecoderKind::JsonAt,
            at: Some("/receivedMessages".into()),
            when_absent: WhenAbsent::Empty,
            ..RowsSpec::default()
        };
        let d = Decoder::build(&spec);
        for body in [&br"{}"[..], br#"{"nextPageToken":"t"}"#, b""] {
            assert_eq!(
                d.frame_page(&Bytes::copy_from_slice(body)).unwrap(),
                [] as [bytes::Bytes; 0],
                "{body:?}"
            );
        }
        assert_eq!(
            d.frame_page(&Bytes::from_static(br#"{"receivedMessages":[1]}"#))
                .unwrap()
                .len(),
            1
        );
        assert!(
            d.frame_page(&Bytes::from_static(br#"{"receivedMessages":{}}"#))
                .is_err(),
            "a present value that is not an array still fails"
        );
    }

    #[tokio::test]
    async fn document_is_the_whole_body_as_one_row_and_nothing_for_an_empty_body() {
        let d = Decoder::Document;
        assert_eq!(
            rows(&d, &[b"{\"info\":", b"{}}"]).await.unwrap(),
            ["{\"info\":{}}"]
        );
        assert_eq!(
            rows(&d, &[b""]).await.unwrap(),
            [] as [std::string::String; 0]
        );
    }

    /// An object-store `.json` export is either a top-level array or one
    /// document; `json` frames both, unlike `json_array` (refuses an object)
    /// and `document` (one row whatever the shape).
    #[tokio::test]
    async fn json_frames_an_array_per_element_and_anything_else_as_one_row() {
        let d = Decoder::Json;
        assert!(d.is_page_bounded());
        assert_eq!(
            rows(&d, &[b"[{\"a\":1},", b"{\"a\":2}]"]).await.unwrap(),
            ["{\"a\":1}", "{\"a\":2}"]
        );
        assert_eq!(
            rows(&d, &[b" {\"Records\": [1, 2]}\n"]).await.unwrap(),
            [" {\"Records\": [1, 2]}\n"],
            "an object is one row, the page as it came"
        );
        assert_eq!(rows(&d, &[b"42"]).await.unwrap(), ["42"]);
        assert_eq!(
            rows(&d, &[b" \n"]).await.unwrap(),
            [] as [std::string::String; 0]
        );
        assert!(rows(&d, &[b"[1,"]).await.is_err(), "a truncated array");
    }

    #[tokio::test]
    async fn lines_wraps_each_line_as_a_json_object_with_escaping() {
        let d = Decoder::Lines;
        assert_eq!(
            rows(&d, &[b"v1.0.0\nv1.1.0 \"quoted\"\n"]).await.unwrap(),
            [r#"{"line":"v1.0.0"}"#, r#"{"line":"v1.1.0 \"quoted\""}"#]
        );
    }

    #[tokio::test]
    async fn csv_with_a_header_yields_objects_and_handles_quoted_newlines() {
        let d = Decoder::Csv { header: true };
        let page = Bytes::from_static(b"EVENT_TYPE,MESSAGE\nLogin,\"multi\nline\"\nLogout,ok\n");
        let framed = d.frame_page(&page).unwrap();
        assert_eq!(framed.len(), 2);
        let first: serde_json::Value = serde_json::from_slice(&framed[0]).unwrap();
        assert_eq!(first["EVENT_TYPE"], "Login");
        assert_eq!(first["MESSAGE"], "multi\nline");
        let headless = Decoder::Csv { header: false };
        let framed = headless.frame_page(&Bytes::from_static(b"a,b\n")).unwrap();
        let row: serde_json::Value = serde_json::from_slice(&framed[0]).unwrap();
        assert_eq!(row["col_0"], "a");
        assert_eq!(row["col_1"], "b");
    }

    /// One XML decoder over every way a body reaches it: streamed in blocks,
    /// inflated first, or held as a page. A Fault fails with its own code.
    #[tokio::test]
    async fn xml_streams_records_and_fails_a_fault_or_a_hostile_body() {
        let spec = RowsSpec {
            decoder: DecoderKind::Xml,
            ..RowsSpec::default()
        };
        let d = Decoder::build(&spec);
        assert!(!d.is_page_bounded(), "XML streams");
        let ids = |rows: Vec<String>| -> Vec<String> {
            rows.iter()
                .map(|r| {
                    let v: serde_json::Value = serde_json::from_str(r).unwrap();
                    v["@id"].as_str().unwrap().to_owned()
                })
                .collect()
        };
        let doc = br#"<feed><entry id="1"/><entry id="2"/></feed>"#;
        assert_eq!(
            ids(rows(&d, &[&doc[..20], &doc[20..]]).await.unwrap()),
            ["1", "2"]
        );
        assert_eq!(ids(rows(&d, &[&doc[..]]).await.unwrap()), ["1", "2"]);
        let page = d.frame_page(&Bytes::from_static(doc)).unwrap();
        assert_eq!(page.len(), 2);

        let mut member = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        member.write_all(doc).unwrap();
        let zipped = Decoder::build(&RowsSpec {
            gzip: true,
            ..spec.clone()
        });
        assert_eq!(
            ids(rows(&zipped, &[&member.finish().unwrap()]).await.unwrap()),
            ["1", "2"]
        );

        let fault = br#"<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/"><soap:Body><soap:Fault><faultcode>soap:Server</faultcode><faultstring>down</faultstring></soap:Fault></soap:Body></soap:Envelope>"#;
        let err = rows(&d, &[&fault[..]]).await.unwrap_err();
        assert!(matches!(err, Error::SoapFault(_)), "{err:?}");
        assert_eq!(err.api_error_code(), "soap_fault");

        let laughs = br#"<!DOCTYPE l [<!ENTITY a "aaaa"><!ENTITY b "&a;&a;&a;&a;">]><l>&b;</l>"#;
        let err = rows(&d, &[&laughs[..]]).await.unwrap_err();
        assert!(
            matches!(&err, Error::Decode(t) if t.contains("DOCTYPE")),
            "{err:?}"
        );
        let cut = rows(&d, &[b"<feed><entry id=\"1\"/><entry id=\"2\""]).await;
        assert!(cut.is_err(), "a truncated body");

        let mut stream = d.frame(chunks(&[b"<a>", &[b'x'; 4096]]), 1024);
        let err = stream.next().await.unwrap().unwrap_err();
        assert!(matches!(err, Error::OversizePage { max: 1024 }), "{err:?}");
    }

    #[tokio::test]
    async fn gzip_inflates_multiple_members_before_the_inner_decoder() {
        let mut body = Vec::new();
        for member in ["{\"a\":1}\n", "{\"a\":2}\n"] {
            let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            enc.write_all(member.as_bytes()).unwrap();
            body.extend(enc.finish().unwrap());
        }
        let d = Decoder::Gzip(Box::new(Decoder::Ndjson));
        let (head, tail) = body.split_at(body.len() / 2);
        assert_eq!(
            rows(&d, &[head, tail]).await.unwrap(),
            ["{\"a\":1}", "{\"a\":2}"]
        );
        assert!(rows(&d, &[b"not gzip"]).await.is_err());
    }

    /// A gzip member that inflates to one line longer than the bound (a
    /// `.json` export declared `ndjson`) fails at the bound rather than
    /// being carried whole; the rows before it are out.
    #[tokio::test]
    async fn a_streamed_row_over_the_bound_fails_instead_of_being_carried_whole() {
        let mut body = Vec::new();
        let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        enc.write_all(b"{\"a\":1}\n").unwrap();
        enc.write_all(&vec![b'x'; 1024 * 1024]).unwrap();
        body.extend(enc.finish().unwrap());
        let d = Decoder::Gzip(Box::new(Decoder::Ndjson));
        let mut stream = d.frame(chunks(&[&body]), 64 * 1024);
        assert_eq!(&stream.next().await.unwrap().unwrap()[..], b"{\"a\":1}");
        let err = stream.next().await.unwrap().unwrap_err();
        assert!(
            matches!(err, Error::OversizePage { max } if max == 64 * 1024),
            "{err:?}"
        );
        assert!(stream.next().await.is_none());

        let d = Decoder::JsonArray;
        let mut stream = d.frame(chunks(&[b"[{\"a\":1},{\"b\":\"", &[b'x'; 200]]), 64);
        assert!(stream.next().await.unwrap().is_ok());
        assert!(matches!(
            stream.next().await.unwrap().unwrap_err(),
            Error::OversizePage { max: 64 }
        ));
    }

    #[tokio::test]
    async fn a_page_bounded_decoder_refuses_a_page_over_the_bound() {
        let d = Decoder::Document;
        let mut stream = d.frame(chunks(&[b"0123456789", b"0123456789"]), 15);
        let err = stream.next().await.unwrap().unwrap_err();
        assert!(matches!(err, Error::OversizePage { max: 15 }), "{err:?}");
        assert_eq!(err.api_error_code(), "oversize_page");
    }

    #[tokio::test]
    async fn collect_page_bounds_the_buffer_and_returns_the_whole_body() {
        let page = collect_page(chunks(&[b"ab", b"cd"]), 4).await.unwrap();
        assert_eq!(&page[..], b"abcd");
        assert!(collect_page(chunks(&[b"ab", b"cd"]), 3).await.is_err());
    }

    /// AWS Config's `Results`: an array of JSON STRINGS each holding one
    /// resource's document; the row is the document, not the string.
    #[tokio::test]
    async fn quoted_rows_are_unquoted_into_the_documents_they_hold() {
        let d = Decoder::Quoted(Box::new(json_at("/Results")));
        assert!(d.is_page_bounded());
        let page = Bytes::from_static(
            br#"{"Results": ["{\"resourceId\":\"i-1\",\"configuration\":{\"size\":100}}", "{\"resourceId\":\"vol-1\"}"], "NextToken": "t"}"#,
        );
        let framed = d.frame_page(&page).unwrap();
        assert_eq!(
            &framed[0][..],
            br#"{"resourceId":"i-1","configuration":{"size":100}}"#
        );
        assert_eq!(&framed[1][..], br#"{"resourceId":"vol-1"}"#);
        assert_eq!(
            rows(&d, &[page.as_ref()]).await.unwrap().len(),
            2,
            "the streaming path unquotes too"
        );
        let not_strings = Bytes::from_static(br#"{"Results": [{"resourceId":"i-1"}]}"#);
        assert!(
            d.frame_page(&not_strings).is_err(),
            "an object is not a quoted row"
        );
        let spec = RowsSpec {
            decoder: DecoderKind::JsonAt,
            at: Some("/Results".into()),
            quoted: true,
            ..RowsSpec::default()
        };
        assert!(matches!(Decoder::build(&spec), Decoder::Quoted(_)));
    }

    #[test]
    fn decoder_builds_from_the_grammar_and_gzip_wraps_the_inner() {
        use crate::profile::{DecoderKind, RowsSpec};
        let spec = RowsSpec {
            decoder: DecoderKind::Ndjson,
            gzip: true,
            ..RowsSpec::default()
        };
        let d = Decoder::build(&spec);
        assert!(matches!(d, Decoder::Gzip(ref inner) if matches!(**inner, Decoder::Ndjson)));
        assert!(!d.is_page_bounded());
        let at = RowsSpec {
            decoder: DecoderKind::JsonAt,
            at: Some("/value".into()),
            ..RowsSpec::default()
        };
        assert!(matches!(
            Decoder::build(&at),
            Decoder::JsonAt { ref at, when_absent: WhenAbsent::Fail } if at == "/value"
        ));
    }
}

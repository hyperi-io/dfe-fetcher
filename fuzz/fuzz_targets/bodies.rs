// Project:   dfe-fetcher
// File:      fuzz/fuzz_targets/bodies.rs
// Purpose:   Fuzz target bodies, shared by the libFuzzer bins and the stable seed smoke
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One function per target, each fed hostile bytes and required not to panic.
//!
//! This file uses the fetcher crates and their public dependencies only, so
//! the libFuzzer bins in `fuzz/fuzz_targets` and the stable `cargo test` in
//! `crates/fetcher/tests/integration/fuzz_seeds.rs` compile the same bodies.
//! The first bytes of an input pick the variant and the chunk size, the rest
//! is the hostile payload.

use std::sync::{Arc, LazyLock};

use bytes::Bytes;
use futures::StreamExt;
use futures::executor::block_on;
use reqwest::header::{HeaderMap, HeaderValue, LINK};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use dfe_fetcher::config::{Config, SharedConfig};
use dfe_fetcher::json_unwrap::unwrap_nested_json;
use dfe_fetcher::metrics::Metrics;
use dfe_fetcher::pipeline::{Enriched, PipelineState, Stamp};
use dfe_fetcher_core::Mark;
use dfe_fetcher_core::batch::Tenancy;
use dfe_fetcher_core::checkpoint::{Checkpoint, CheckpointValue, CursorValue};
use dfe_fetcher_core::envelope::{Envelope, Reassembler, Snapshot};
use dfe_fetcher_core::error::Result;
use dfe_fetcher_core::frame::{
    ArrayFramer, CsvFramer, Framer, LeasedBlock, LineFramer, csv_rows, split_array, split_lines,
};
use dfe_fetcher_core::rules::{Route, RowRules, Verdict};
use dfe_fetcher_db::lines::{keyset_mark, rows_of_blocks};
use dfe_fetcher_rest::decode::{ByteStream, Decoder, collect_page};
use dfe_fetcher_rest::hooks::{RowBuilder, s3_list, s3_uploads};
use dfe_fetcher_rest::page::{PageMeta, Pager, link_next};
use dfe_fetcher_rest::profile::template::TemplateCtx;
use dfe_fetcher_rest::profile::{PagerStrategy, PaginateSpec, WhenAbsent};

/// The largest page a decoder body may hold.
const MAX_PAGE_BYTES: usize = 64 * 1024;

/// The UTF-8 byte-order mark the enrichment skips.
const UTF8_BOM: &[u8] = b"\xEF\xBB\xBF";

/// An input split into its selector bytes and the payload behind them.
fn selectors<const N: usize>(data: &[u8]) -> Option<([u8; N], &[u8])> {
    let (head, rest) = data.split_first_chunk::<N>()?;
    Some((*head, rest))
}

/// A body as the decoder reads it: `data` in blocks of `size` bytes.
fn blocks(data: &[u8], size: usize) -> ByteStream<'static> {
    let parts: Vec<Result<Bytes>> = data
        .chunks(size.max(1))
        .map(|part| Ok(Bytes::copy_from_slice(part)))
        .collect();
    futures::stream::iter(parts).boxed()
}

/// Feed `data` to a framer in blocks of `size` bytes, stopping at its first error.
fn feed_all<F: Framer>(framer: &mut F, data: &[u8], size: usize) -> Option<Vec<Bytes>> {
    let mut rows = Vec::new();
    for part in data.chunks(size.max(1)) {
        framer.feed(&Bytes::copy_from_slice(part), &mut rows).ok()?;
    }
    framer.finish(&mut rows).ok()?;
    Some(rows)
}

/// `LineFramer`, `ArrayFramer` and `CsvFramer`, bounded and not, over blocks split anywhere.
pub fn framers(data: &[u8]) {
    let Some(([mode, chunk], rest)) = selectors::<2>(data) else {
        return;
    };
    let max = [usize::MAX, 8, 64, 1024][usize::from((mode >> 4) & 3)];
    let size = usize::from(chunk % 64) + 1;
    let page = Bytes::copy_from_slice(rest);
    match mode & 3 {
        kind @ (0 | 1) => {
            let wrap = kind == 1;
            let mut framer = LineFramer::new(wrap).bounded(max);
            let streamed = feed_all(&mut framer, rest, size);
            if streamed.is_some() {
                let longest = rest.split(|&b| b == b'\n').map(<[u8]>::len).max();
                assert!(
                    longest.unwrap_or(0) <= max.saturating_add(size),
                    "a line past the bound was held"
                );
            }
            if !wrap && let Some(rows) = &streamed {
                assert!(
                    rows.iter().all(|r| r.len() <= max),
                    "a row passed the bound"
                );
            }
            if max == usize::MAX
                && let Some(streamed) = streamed
            {
                assert_eq!(
                    streamed,
                    split_lines(&page, wrap, &dfe_fetcher_core::autoparse::OFF),
                    "blocks and the whole buffer frame the same lines"
                );
            }
        }
        2 => {
            let mut framer = ArrayFramer::default().bounded(max);
            let _ = feed_all(&mut framer, rest, size);
            let _ = split_array(&page, 0, page.len());
        }
        _ => {
            let header = mode & 4 != 0;
            let mut framer = CsvFramer::new(header).bounded(max);
            let _ = feed_all(&mut framer, rest, size);
            let _ = csv_rows(&page, header);
        }
    }
}

/// JSON pointers a `json_at` decoder is given, escapes included.
const POINTERS: [&str; 4] = ["/a", "/a/0/b", "/data/items", "/a~1b/c~0d"];

/// Every REST decoder over a body streamed in blocks, and over a page held whole.
pub fn rest_decode(data: &[u8]) {
    let Some(([mode, chunk], rest)) = selectors::<2>(data) else {
        return;
    };
    let mut decoder = match mode & 7 {
        0 => Decoder::Ndjson,
        1 => Decoder::JsonArray,
        2 => Decoder::Document,
        3 => Decoder::Json,
        4 => Decoder::Lines,
        5 => Decoder::Csv {
            header: mode & 64 != 0,
        },
        _ => Decoder::JsonAt {
            at: POINTERS[usize::from(chunk >> 6)].to_owned(),
            when_absent: if mode & 32 != 0 {
                WhenAbsent::Empty
            } else {
                WhenAbsent::Fail
            },
        },
    };
    if mode & 8 != 0 {
        decoder = Decoder::Gzip(Box::new(decoder));
    }
    if mode & 16 != 0 {
        decoder = Decoder::Quoted(Box::new(decoder));
    }
    let size = usize::from(chunk % 64) + 1;

    let _ = decoder.frame_page(&Bytes::copy_from_slice(rest));
    block_on(async {
        let mut rows = decoder.frame(blocks(rest, size), MAX_PAGE_BYTES);
        while let Some(row) = rows.next().await {
            if row.is_err() {
                break;
            }
        }
    });
    let _ = block_on(collect_page(
        decoder.inflate(blocks(rest, size)),
        MAX_PAGE_BYTES,
    ));
}

/// One pager per strategy, built once.
static PAGERS: LazyLock<Vec<Pager>> = LazyLock::new(|| {
    let spec = |strategy| PaginateSpec {
        strategy,
        ..PaginateSpec::default()
    };
    [
        spec(PagerStrategy::None),
        spec(PagerStrategy::LinkHeader),
        PaginateSpec {
            from: Some("body:/next".into()),
            into: Some("query:cursor".into()),
            stop_when: Some("body.done == true".into()),
            ..spec(PagerStrategy::Cursor)
        },
        PaginateSpec {
            from: Some("header:X-Next".into()),
            into: Some("path".into()),
            ..spec(PagerStrategy::Cursor)
        },
        PaginateSpec {
            param: Some("page".into()),
            total_pages_at: Some("/meta/pages".into()),
            ..spec(PagerStrategy::PageNumber)
        },
        PaginateSpec {
            param: Some("offset".into()),
            page_size: Some(2),
            total_at: Some("/total".into()),
            ..spec(PagerStrategy::Offset)
        },
        PaginateSpec {
            from: Some("body:/next".into()),
            ..spec(PagerStrategy::RequestPath)
        },
        PaginateSpec {
            from: Some("header:x-next".into()),
            base: Some("https://api.test/v1".into()),
            ..spec(PagerStrategy::RequestPath)
        },
    ]
    .iter()
    .map(|spec| match Pager::build(spec) {
        Ok(pager) => pager,
        Err(e) => panic!("the fuzz pager must build: {e}"),
    })
    .collect()
});

/// The pagers and the `Link` header parse over a hostile header and body.
///
/// The input is a mode byte, a row count byte, one header line and a JSON body.
pub fn pagination(data: &[u8]) {
    let Some(([mode, rows], rest)) = selectors::<2>(data) else {
        return;
    };
    let (line, body) = rest
        .iter()
        .position(|b| *b == b'\n')
        .map_or((rest, &[][..]), |at| (&rest[..at], &rest[at + 1..]));
    let mut headers = HeaderMap::new();
    if let Ok(value) = HeaderValue::from_bytes(line) {
        headers.append(LINK, value.clone());
        headers.insert("x-next", value);
    }
    let _ = link_next(&headers);

    let tree: Option<Value> = serde_json::from_slice(body).ok();
    let from = std::str::from_utf8(line)
        .ok()
        .and_then(|text| reqwest::Url::parse(text).ok());
    let counted = (rows != u8::MAX).then_some(usize::from(rows));
    let meta = PageMeta::new(&headers, counted).at(from.as_ref());

    if let Some(pager) = PAGERS.get(usize::from(mode) % PAGERS.len()) {
        let mut page = pager.first();
        for _ in 0..4 {
            let _ = pager.query_param(&page);
            let _ = page.as_json();
            match pager.advance(&page, &meta, tree.as_ref()) {
                Ok(Some(next)) => page = next,
                _ => break,
            }
        }
    }
}

/// A pipeline state with no output and no dead-letter queue, built once.
static STATE: LazyLock<PipelineState> = LazyLock::new(|| {
    let mut config = Config::default();
    config.dlq.enabled = false;
    match PipelineState::new(
        SharedConfig::new(config),
        Arc::new(Metrics::new()),
        None,
        CancellationToken::new(),
    ) {
        Ok(state) => state,
        Err(e) => panic!("the fuzz pipeline state must build: {e}"),
    }
});

/// The org stamp over a record of any bytes.
pub fn enrich(data: &[u8]) {
    let stamp = Stamp::new("dfe_source", "fetcher_source", "org-1");
    match STATE.enrich_record_with(Bytes::copy_from_slice(data), &stamp) {
        Enriched::One(out, Tenancy::Stamped) => {
            let body = data.strip_prefix(UTF8_BOM).unwrap_or(data);
            if serde_json::from_slice::<Value>(body).is_ok_and(|v| v.is_object()) {
                assert!(
                    serde_json::from_slice::<Value>(&out).is_ok_and(|v| v.is_object()),
                    "a stamped object is still a JSON object"
                );
            }
            assert_one_line(&out);
        }
        Enriched::One(out, tenancy @ (Tenancy::Unstamped | Tenancy::Refused(_))) => {
            assert_eq!(&out[..], data, "an unstamped record is returned unchanged");
            if tenancy == Tenancy::Unstamped {
                assert!(
                    !out.split(|b| matches!(b, b'\n' | b'\r'))
                        .any(|line| serde_json::from_slice::<Value>(line)
                            .is_ok_and(|v| v.is_object() || v.is_array())),
                    "an unstamped record holds no JSON line"
                );
            }
        }
        Enriched::Split(rows) => {
            for (row, _) in &rows {
                assert_one_line(row);
                assert!(
                    serde_json::from_slice::<Value>(row).is_ok_and(|v| v["_org_id"] == "org-1"),
                    "each row of a split body is a stamped object"
                );
            }
        }
    }
}

fn assert_one_line(row: &[u8]) {
    assert!(
        !row.iter().any(|b| matches!(b, b'\n' | b'\r')),
        "a stamped row is one line"
    );
}

/// The rules each variant of the `rules` body runs: a filter, routes, both.
static RULES: LazyLock<[RowRules; 3]> = LazyLock::new(|| {
    let routes = || vec![Route::new("a.b", "x", ["dest"])];
    let compile = |filter: Option<&str>, routes| match RowRules::compile(filter, routes) {
        Ok(rules) => rules,
        Err(e) => panic!("the fuzz rules must compile: {e}"),
    };
    [
        compile(Some(r#"severity == "high""#), Vec::new()),
        compile(None, routes()),
        compile(Some("count > 5"), routes()),
    ]
});

/// Fields a unit adds to every row, one set per variant.
static ADDED: LazyLock<[Vec<(String, Value)>; 4]> = LazyLock::new(|| {
    [
        Vec::new(),
        vec![("added".to_owned(), json!(1))],
        vec![
            ("a".to_owned(), json!("added")),
            ("severity".to_owned(), json!("high")),
        ],
        vec![
            ("added".to_owned(), json!(1)),
            ("nested".to_owned(), json!({"k": [1, 2]})),
            ("a".to_owned(), json!(null)),
        ],
    ]
});

/// The keep-filter, the routes and the added-field splice over a row of any bytes.
pub fn rules(data: &[u8]) {
    let Some(([mode], rest)) = selectors::<1>(data) else {
        return;
    };
    let rules = &RULES[usize::from(mode & 3) % 3];
    let added = &ADDED[usize::from(mode >> 2) & 3];
    let verdict = rules.apply(Bytes::copy_from_slice(rest), added);
    if let Verdict::Keep { payload, .. } = verdict
        && serde_json::from_slice::<Value>(rest).is_ok_and(|v| v.is_object())
    {
        assert!(
            serde_json::from_slice::<Value>(&payload).is_ok_and(|v| v.is_object()),
            "a kept JSON object is still a JSON object"
        );
    }
}

/// The nested JSON unwrap over a row of any bytes.
pub fn json_unwrap(data: &[u8]) {
    let out = unwrap_nested_json(&Bytes::copy_from_slice(data));
    if serde_json::from_slice::<Value>(data).is_ok()
        && let Err(e) = serde_json::from_slice::<Value>(&out)
    {
        // An unwrapped string nests one level deeper, which can pass serde_json's 128-level limit.
        assert!(
            e.to_string().starts_with("recursion limit exceeded"),
            "a valid row is still valid after the unwrap: {e}"
        );
    }
}

/// Database blocks framed into rows with keyset marks, and the mark parse itself.
pub fn db_lines(data: &[u8]) {
    let Some(([mode, chunk], rest)) = selectors::<2>(data) else {
        return;
    };
    let keys: Arc<[String]> = Arc::from(vec!["ts".to_owned(), "id".to_owned()]);
    let keyed = mode & 1 != 0;
    let size = usize::from(chunk % 64) + 1;

    let _ = keyset_mark(rest, &keys);
    let parts: Vec<Result<LeasedBlock>> = rest
        .chunks(size)
        .map(|part| Ok(LeasedBlock::unleased(Bytes::copy_from_slice(part))))
        .collect();
    block_on(async {
        let mut rows = rows_of_blocks(
            futures::stream::iter(parts).boxed(),
            keyed.then(|| Arc::clone(&keys)),
        );
        while let Some(row) = rows.next().await {
            let Ok(row) = row else { break };
            match row.mark {
                Some(Mark::Keyset(values)) => {
                    assert!(keyed && values.len() == keys.len(), "one value per key");
                }
                None => assert!(!keyed, "a keyed stream marks every row"),
                Some(_) => panic!("a database row carries only a keyset mark"),
            }
        }
    });
}

/// The ClickHouse `DESCRIBE` answer parse.
#[cfg(feature = "db-clickhouse")]
pub fn clickhouse_describe(data: &[u8]) {
    let columns = ["ts".to_owned(), "id".to_owned()];
    if let Ok(types) = dfe_fetcher_db::clickhouse::key_placeholder_types(data, &columns) {
        assert_eq!(types.len(), columns.len(), "one type per key column");
    }
}

/// The cursor file, checkpoint and snapshot envelope parsers.
pub fn checkpoint(data: &[u8]) {
    let Some(([mode], rest)) = selectors::<1>(data) else {
        return;
    };
    match mode % 5 {
        0 => {
            if let Ok(cursor) = serde_json::from_slice::<CursorValue>(rest) {
                let _ = cursor.checkpoint();
            }
        }
        1 => {
            let _ = serde_json::from_slice::<CheckpointValue>(rest);
        }
        2 => reassemble(rest),
        3 => fold_marks(rest),
        _ => snapshot_frames(mode, rest),
    }
}

/// Envelope frames, one per line, offered to a reassembler and then asked about.
fn reassemble(lines: &[u8]) {
    let mut reassembler = Reassembler::default();
    let mut ids = Vec::new();
    for line in lines.split(|b| *b == b'\n') {
        let _ = reassembler.offer(line);
        if let Ok(envelope) = serde_json::from_slice::<Envelope>(line) {
            ids.push(envelope.head().snapshot_id);
        }
    }
    for id in ids {
        let _ = reassembler.status(id);
        let _ = reassembler.complete(id);
        let _ = reassembler.oversize_keys(id);
    }
}

/// Marks read from a JSON array, folded in each of the three kinds a unit mixes.
fn fold_marks(json: &[u8]) {
    let Ok(Value::Array(values)) = serde_json::from_slice::<Value>(json) else {
        return;
    };
    let label = String::from_utf8_lossy(json).into_owned();
    let number = u64::try_from(json.len()).unwrap_or(0);
    let mut checkpoint = Checkpoint::new(label.as_str());
    checkpoint.fold(Mark::Keyset(values.into_iter().collect()));
    checkpoint.fold(Mark::Ack(label.as_str().into()));
    checkpoint.fold(Mark::Line {
        file_id: number,
        end_offset: number,
    });
    assert!(
        checkpoint.is_inconsistent(),
        "a second kind of mark is refused"
    );
    let _ = checkpoint.take_acks();
    let _ = checkpoint.value();
}

/// A snapshot writer's frames over a hostile store name, key and record, read back.
fn snapshot_frames(mode: u8, rest: &[u8]) {
    let text = String::from_utf8_lossy(rest);
    let mut snapshot = Snapshot::start(&text);
    let mut reassembler = Reassembler::default();
    let frames = [
        snapshot.begin(Some(u64::from(mode))),
        snapshot.oversize(Some(&text), rest.len()),
        snapshot.end(snapshot.seq()),
    ];
    for frame in frames {
        assert!(
            reassembler.offer(&frame).is_ok(),
            "the writer's own frame reads back"
        );
    }
    let _ = reassembler.offer(&snapshot.row(rest));
    let _ = reassembler.status(snapshot.id());
    let _ = reassembler.complete(snapshot.id());
}

/// The context a row builder reads, one per variant of the `hooks` body.
fn hook_context(otlp: bool, ids: Vec<Value>) -> TemplateCtx {
    let mut ctx = TemplateCtx::new();
    ctx.set(
        "vars",
        json!({
            "time_field": "time",
            "stat": "Average",
            "output_format": if otlp { "otlp" } else { "json" },
            "region": "ap-southeast-2",
            "log_group_name": "group",
            "account_id": "123456789012",
            "project_id": "proj",
            "subscription_id": "sub",
            "period_secs": 60,
        }),
    );
    ctx.set("ids", Value::Array(ids));
    ctx
}

/// Every REST row builder over a row of any bytes.
pub fn hooks(data: &[u8]) {
    let Some(([mode], rest)) = selectors::<1>(data) else {
        return;
    };
    let builders = [
        RowBuilder::ColumnarTable,
        RowBuilder::CloudwatchLogs,
        RowBuilder::CloudwatchMetrics,
        RowBuilder::GoModuleAggregate,
        RowBuilder::WrapNonObject,
        RowBuilder::PubsubMessage,
        RowBuilder::CloudtrailEvent,
        RowBuilder::EventTime,
        RowBuilder::ConfigRule,
        RowBuilder::ConfigEvaluation,
    ];
    let pick = usize::from(mode & 7) + usize::from(mode >> 4 & 1) * 8;
    let builder = builders[pick % builders.len()];
    let ids = vec![
        json!({"Namespace": "AWS/EC2", "MetricName": "CPUUtilization", "Unit": "Percent"}),
        json!({"Namespace": "AWS/EC2", "MetricName": "NetworkIn", "Dimensions": []}),
    ];
    let ctx = hook_context(mode & 8 != 0, ids);

    let _ = builder.expand(&Bytes::copy_from_slice(rest), &ctx);
    let rows: Vec<Bytes> = rest
        .split(|b| *b == b'\n')
        .map(Bytes::copy_from_slice)
        .collect();
    let _ = builder.fold(&rows, &ctx);
    let page = futures::stream::iter(rows.into_iter().map(Ok)).boxed();
    let _ = block_on(builder.expand_stream(page, ctx.clone()).count());
    if let Ok(Value::Array(ids)) = serde_json::from_slice::<Value>(rest) {
        let _ = builder.request_ids(&ids, &ctx);
    }
}

/// The S3 `ListObjectsV2` and `ListMultipartUploads` XML parsers.
pub fn s3_xml(data: &[u8]) {
    let _ = s3_list::parse_list_objects_v2(data);
    let _ = s3_uploads::parse_list_multipart_uploads(data);
}

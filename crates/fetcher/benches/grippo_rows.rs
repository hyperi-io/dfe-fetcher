// Project:   dfe-fetcher
// File:      crates/fetcher/benches/grippo_rows.rs
// Purpose:   Framing, splicing and enrichment on the paths grippo took over, with unchanged controls
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::hint::black_box;
use std::sync::Arc;

use bytes::Bytes;
use criterion::{Criterion, criterion_group, criterion_main};
use serde_json::json;

use dfe_fetcher::config::{Config, SharedConfig};
use dfe_fetcher::metrics::Metrics;
use dfe_fetcher::pipeline::{PipelineState, Stamp};
use dfe_fetcher_core::frame::{
    ArrayFramer, Framer, LineFramer, split_array, split_lines, wrap_line,
};
use dfe_fetcher_core::rules::splice_fields;

const BLOCK: usize = 16 * 1024;
const MAX_ROW: usize = 16 * 1024 * 1024;

fn state() -> PipelineState {
    let mut config = Config::default();
    // No DLQ: its default spool is the container's mount.
    config.dlq.enabled = false;
    PipelineState::new(
        SharedConfig::new(config),
        Arc::new(Metrics::new()),
        None,
        tokio_util::sync::CancellationToken::new(),
    )
    .expect("PipelineState creation should succeed")
}

/// About 64 KiB of 200-byte records.
fn records() -> Vec<String> {
    (0..320)
        .map(|i| {
            format!(
                r#"{{"id":{i},"user":"user-{i}","action":"login","ip":"10.0.{}.{}","ok":true,"detail":{{"agent":"Mozilla/5.0","ms":{}}},"tags":["a","b"]}}"#,
                i % 256,
                (i * 7) % 256,
                i * 3
            )
        })
        .collect()
}

fn blocks(body: &Bytes) -> Vec<Bytes> {
    (0..body.len())
        .step_by(BLOCK)
        .map(|at| body.slice(at..(at + BLOCK).min(body.len())))
        .collect()
}

fn frame(framer: &mut dyn Framer, blocks: &[Bytes]) -> usize {
    let mut rows = Vec::new();
    for block in blocks {
        framer.feed(block, &mut rows).unwrap();
    }
    framer.finish(&mut rows).unwrap();
    rows.len()
}

fn bench_rows(c: &mut Criterion) {
    let records = records();
    let ndjson = Bytes::from(records.join("\n") + "\n");
    let array = Bytes::from(format!("[{}]", records.join(",")));
    let ndjson_blocks = blocks(&ndjson);
    let array_blocks = blocks(&array);

    let mut group = c.benchmark_group("grippo_rows");
    group.bench_function("lines_stream", |b| {
        b.iter(|| {
            frame(
                &mut LineFramer::new(false).bounded(MAX_ROW),
                black_box(&ndjson_blocks),
            )
        });
    });
    group.bench_function("lines_page", |b| {
        b.iter(|| split_lines(black_box(&ndjson), false, &dfe_fetcher_core::autoparse::OFF).len());
    });
    group.bench_function("array_stream", |b| {
        b.iter(|| {
            frame(
                &mut ArrayFramer::default().bounded(MAX_ROW),
                black_box(&array_blocks),
            )
        });
    });
    group.bench_function("array_page", |b| {
        b.iter(|| {
            split_array(black_box(&array), 0, array.len())
                .unwrap()
                .len()
        });
    });

    let fields = [("_dfe_fetcher_package".to_string(), json!("requests"))];
    let carrying = Bytes::from(
        r#"{"id":7,"name":"requests","_dfe_fetcher_package":"theirs","info":{"version":"2.32.3","size":1.50}}"#,
    );
    group.bench_function("splice_collision", |b| {
        b.iter(|| splice_fields(black_box(carrying.clone()), &fields));
    });

    let state = state();
    let stamp = Stamp::new("audit", "m365.audit", "org-1");
    let reserved = Bytes::from(
        r#"{"id":7,"user":"alice","_source":"upstream","action":"login","detail":{"ms":12,"ok":true}}"#,
    );
    let escaped = Bytes::from(
        r#"{"id":7,"user":"alice","path":"C:\\Users\\alice","action":"login","detail":{"ms":12,"ok":true}}"#,
    );
    let plain = Bytes::from(
        r#"{"id":7,"user":"alice","path":"/home/alice","action":"login","detail":{"ms":12,"ok":true}}"#,
    );
    group.bench_function("enrich_reserved", |b| {
        b.iter(|| state.enrich_record_with(black_box(reserved.clone()), &stamp));
    });
    group.bench_function("enrich_escaped", |b| {
        b.iter(|| state.enrich_record_with(black_box(escaped.clone()), &stamp));
    });
    group.bench_function("control_enrich_plain", |b| {
        b.iter(|| state.enrich_record_with(black_box(plain.clone()), &stamp));
    });
    let line = records[0].as_bytes();
    group.bench_function("control_wrap_line", |b| {
        b.iter(|| wrap_line(black_box(line)));
    });
    group.finish();
}

criterion_group!(benches, bench_rows);
criterion_main!(benches);

// Project:   dfe-fetcher
// File:      crates/fetcher/tests/integration/fuzz_seeds.rs
// Purpose:   Runs every fuzz target body over its committed seed corpus on stable
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Each body in `fuzz/fuzz_targets/bodies.rs` runs over every file in
//! `fuzz/corpus/<target>/`, so CI catches a seed or a crash regression that
//! panics again without a nightly toolchain.

#[allow(dead_code)]
#[path = "../../../../fuzz/fuzz_targets/bodies.rs"]
mod bodies;

use std::path::Path;

type Body = fn(&[u8]);

const TARGETS: &[(&str, Body)] = &[
    ("framers", bodies::framers),
    ("rest_decode", bodies::rest_decode),
    ("pagination", bodies::pagination),
    ("enrich", bodies::enrich),
    ("rules", bodies::rules),
    ("json_unwrap", bodies::json_unwrap),
    ("db_lines", bodies::db_lines),
    #[cfg(feature = "db-clickhouse")]
    ("clickhouse_describe", bodies::clickhouse_describe),
    ("checkpoint", bodies::checkpoint),
    ("hooks", bodies::hooks),
    ("s3_xml", bodies::s3_xml),
];

#[test]
fn every_target_survives_its_seeds() {
    let corpus = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fuzz/corpus");
    for (name, body) in TARGETS {
        let dir = corpus.join(name);
        let mut seeds = 0;
        for entry in std::fs::read_dir(&dir).expect("seed directory") {
            let path = entry.expect("seed entry").path();
            if !path.is_file() {
                continue;
            }
            let data = std::fs::read(&path).expect("seed file");
            body(&data);
            seeds += 1;
        }
        assert!(seeds > 0, "{name} has no seeds in {}", dir.display());
    }
}

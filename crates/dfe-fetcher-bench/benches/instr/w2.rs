// Project:   dfe-fetcher
// File:      crates/dfe-fetcher-bench/benches/instr/w2.rs
// Purpose:   W2, a CSV file page of audit rows
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One CSV page of a header and B rows, taken a stage further by each arm as W1's are. Each arm
//! adds, and drains to:
//!
//! - `control_copy_batch_b100`: a copy of each framed row, which no fetcher change touches. A copied record.
//! - `frame_batch_b100`: the CSV decoder turning each record into a JSON object keyed by the header. A framed row.
//! - `stamp_batch_b100`: the fetcher's stamp on each row. A stamped row.
//! - `outbound_batch_b100`: each stamped row wrapped for its topic. An outbound row.
//! - `batch_batch_b100`: the rows buffered by the batcher and the batch taken. A flushed batch.

use bench_harness::Arm;
use dfe_fetcher_rest::decode::Decoder;

use crate::sinks::{self, Workload};

/// N: the batches each arm counts.
const N: usize = 10_000;

/// B: the rows one page carries.
const B: usize = 100;

/// The bytes one step makes at the frame arm, and at the stamp arm, from the fixtures.
const DIGESTS: [u64; 2] = [8_754, 22_954];

/// The fixture the page is read from, a header and 8 rows.
const ROWS: &str = "w2/rows.csv";

static WORK: Workload = Workload {
    framed: "w2/framed.ndjson",
    stamped: "w2/stamped.ndjson",
    dfe_source: "file_audit",
    source: "file.audit",
    decoder: || Decoder::Csv { header: true },
    page,
};

/// The page as a file holds it: the header, then `b` rows cycled from the fixture's 8.
fn page(b: usize) -> Vec<u8> {
    let fixture = bench_harness::fixture(ROWS);
    let mut lines = fixture
        .split(|&byte| byte == b'\n')
        .filter(|line| !line.is_empty());
    let mut body = lines.next().map(<[u8]>::to_vec).unwrap_or_default();
    body.push(b'\n');
    let rows: Vec<&[u8]> = lines.collect();
    for row in rows.iter().cycle().take(b) {
        body.extend_from_slice(row);
        body.push(b'\n');
    }
    body
}

/// The workload's arms.
pub fn arms() -> Vec<Arm> {
    sinks::arms(&WORK, "csv", DIGESTS, N, B)
}

#[cfg(test)]
mod tests {
    /// A fixture change moves an arm's bytes, and the failure names the digest to commit.
    #[test]
    fn each_arms_digest_is_one_steps_bytes_from_the_fixtures() {
        crate::sinks::holds_digests(&super::WORK, super::DIGESTS, super::B);
    }
}

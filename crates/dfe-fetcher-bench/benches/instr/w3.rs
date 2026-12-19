// Project:   dfe-fetcher
// File:      crates/dfe-fetcher-bench/benches/instr/w3.rs
// Purpose:   W3, a REST page of events that clash with the fetcher's reserved keys
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One response body of B events under a `value` array, each carrying a key the fetcher writes
//! itself, so the stamp rebuilds the record and parks the provider's value. It runs W1's stages on
//! other records. Each arm adds, and drains to:
//!
//! - `control_copy_batch_b100`: a copy of each event, which no fetcher change touches. A copied record.
//! - `frame_batch_b100`: the `json_at` decoder reading the rows at `/value`. A framed row.
//! - `stamp_batch_b100`: the reserved-key rewrite on each row, its source names, org and timestamps written and the provider's values parked as `<key>_original`. A stamped row.
//! - `outbound_batch_b100`: each stamped row wrapped for its topic. An outbound row.
//! - `batch_batch_b100`: the rows buffered by the batcher and the batch taken. A flushed batch.

use bench_harness::Arm;
use dfe_fetcher_rest::decode::Decoder;
use dfe_fetcher_rest::profile::WhenAbsent;

use crate::sinks::{self, Workload};

/// N: the batches each arm counts.
const N: usize = 10_000;

/// B: the events one page carries.
const B: usize = 100;

/// The bytes one step makes at the frame arm, and at the stamp arm, from the fixtures.
const DIGESTS: [u64; 2] = [9_800, 25_625];

static WORK: Workload = Workload {
    framed: "w3/events.ndjson",
    stamped: "w3/stamped.ndjson",
    dfe_source: "feed_audit",
    source: "feed.audit",
    decoder: || Decoder::JsonAt {
        at: "/value".to_string(),
        when_absent: WhenAbsent::Fail,
    },
    page,
};

/// The page as the provider sends it: the events as a JSON array under `value`.
fn page(b: usize) -> Vec<u8> {
    let mut body = br#"{"value":["#.to_vec();
    for (at, event) in sinks::records(WORK.framed, b).iter().enumerate() {
        if at > 0 {
            body.push(b',');
        }
        body.extend_from_slice(event);
    }
    body.extend_from_slice(b"]}");
    body
}

/// The workload's arms.
pub fn arms() -> Vec<Arm> {
    sinks::arms(&WORK, "json_at, clashing", DIGESTS, N, B)
}

#[cfg(test)]
mod tests {
    /// A fixture change moves an arm's bytes, and the failure names the digest to commit.
    #[test]
    fn each_arms_digest_is_one_steps_bytes_from_the_fixtures() {
        crate::sinks::holds_digests(&super::WORK, super::DIGESTS, super::B);
    }
}

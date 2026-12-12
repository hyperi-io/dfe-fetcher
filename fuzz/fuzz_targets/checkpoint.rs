// Project:   dfe-fetcher
// File:      fuzz/fuzz_targets/checkpoint.rs
// Purpose:   Fuzz target for the cursor, checkpoint and snapshot envelope parsers
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![no_main]

#[allow(dead_code)]
#[path = "bodies.rs"]
mod bodies;

libfuzzer_sys::fuzz_target!(|data: &[u8]| bodies::checkpoint(data));

// Project:   dfe-fetcher
// File:      fuzz/fuzz_targets/db_lines.rs
// Purpose:   Fuzz target for the database row framing and keyset marks
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![no_main]

#[allow(dead_code)]
#[path = "bodies.rs"]
mod bodies;

libfuzzer_sys::fuzz_target!(|data: &[u8]| bodies::db_lines(data));

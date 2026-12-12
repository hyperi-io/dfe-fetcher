// Project:   dfe-fetcher
// File:      fuzz/fuzz_targets/json_unwrap.rs
// Purpose:   Fuzz target for the nested JSON unwrap
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![no_main]

#[allow(dead_code)]
#[path = "bodies.rs"]
mod bodies;

libfuzzer_sys::fuzz_target!(|data: &[u8]| bodies::json_unwrap(data));

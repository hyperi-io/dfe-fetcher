// Project:   dfe-fetcher
// File:      crates/dfe-fetcher-bench/tests/instr_digests.rs
// Purpose:   Holds each instr arm's committed digest to its fixtures
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The `instr` bench commits one step's bytes for every arm, because the harness reads them before
//! any fixture is open. This target compiles the bench's workload modules, so their unit tests run
//! under `cargo nextest run -p dfe-fetcher-bench`.

#![cfg(target_os = "linux")]
#![allow(
    dead_code,
    reason = "the workload modules are compiled for their tests alone"
)]

#[path = "../benches/instr/sinks.rs"]
mod sinks;
#[path = "../benches/instr/w1.rs"]
mod w1;
#[path = "../benches/instr/w2.rs"]
mod w2;
#[path = "../benches/instr/w3.rs"]
mod w3;

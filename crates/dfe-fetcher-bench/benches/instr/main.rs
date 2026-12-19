// Project:   dfe-fetcher
// File:      crates/dfe-fetcher-bench/benches/instr/main.rs
// Purpose:   Instruction counts for the fetcher's intake path, one workload a source shape
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! W1 is a REST page of JSON events, W2 a CSV file page and W3 a page whose events clash with the
//! fetcher's reserved keys, each taken through the fetcher one
//! stage further an arm. Gungraun counts each arm's N iterations in perf direct mode, and
//! bench-harness keeps setup and teardown outside the count:
//!
//! ```text
//! cargo bench -p dfe-fetcher-bench --bench instr -- --default-tool=perf --nocapture
//! ```

#![allow(
    clippy::missing_panics_doc,
    reason = "a bench panics to fail a run, and every panic names what failed"
)]

#[cfg(target_os = "linux")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(target_os = "linux")]
mod sinks;
#[cfg(target_os = "linux")]
mod w1;
#[cfg(target_os = "linux")]
mod w2;
#[cfg(target_os = "linux")]
mod w3;

#[cfg(target_os = "linux")]
mod linux {
    use std::hint::black_box;
    use std::path::Path;

    use bench_harness::{Allocator, Case, Done, case, gungraun, run, teardown};
    use gungraun::{LibraryBenchmarkConfig, library_benchmark, library_benchmark_group};

    use crate::{w1, w2, w3};

    /// The allocator this bench links, as the release build links it.
    const ALLOCATOR: Allocator = Allocator::Named("jemalloc");

    /// The bench target and its group as Gungraun prints them, the front of every bench key.
    const MODULE: &str = "instr::instr";

    /// The fixtures a `cargo bench` in this checkout reads.
    const CHECKOUT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/benches/instr/fixtures");

    /// The harness's config, with each workload's label, bench function and arms.
    pub fn config() -> LibraryBenchmarkConfig {
        let workloads = [("W1", "w1_rest", w1::arms()), ("W2", "w2_csv", w2::arms())];
        bench_harness::config(ALLOCATOR, MODULE, &workloads, Path::new(CHECKOUT))
    }

    fn setup_w1(name: &str) -> Case {
        case("W1", &w1::arms(), name)
    }

    fn setup_w2(name: &str) -> Case {
        case("W2", &w2::arms(), name)
    }

    fn setup_w3(name: &str) -> Case {
        case("W3", &w3::arms(), name)
    }

    #[library_benchmark(setup = setup_w1, teardown = teardown)]
    #[bench::control_copy_batch_b100("control_copy_batch_b100")]
    #[bench::frame_batch_b100("frame_batch_b100")]
    #[bench::stamp_batch_b100("stamp_batch_b100")]
    #[bench::outbound_batch_b100("outbound_batch_b100")]
    #[bench::batch_batch_b100("batch_batch_b100")]
    fn w1_rest(arm: Case) -> Done {
        black_box(run(arm))
    }

    #[library_benchmark(setup = setup_w2, teardown = teardown)]
    #[bench::control_copy_batch_b100("control_copy_batch_b100")]
    #[bench::frame_batch_b100("frame_batch_b100")]
    #[bench::stamp_batch_b100("stamp_batch_b100")]
    #[bench::outbound_batch_b100("outbound_batch_b100")]
    #[bench::batch_batch_b100("batch_batch_b100")]
    fn w2_csv(arm: Case) -> Done {
        black_box(run(arm))
    }

    #[library_benchmark(setup = setup_w3, teardown = teardown)]
    #[bench::control_copy_batch_b100("control_copy_batch_b100")]
    #[bench::frame_batch_b100("frame_batch_b100")]
    #[bench::stamp_batch_b100("stamp_batch_b100")]
    #[bench::outbound_batch_b100("outbound_batch_b100")]
    #[bench::batch_batch_b100("batch_batch_b100")]
    fn w3_clash(arm: Case) -> Done {
        black_box(run(arm))
    }

    library_benchmark_group!(name = instr, benchmarks = [w1_rest, w2_csv, w3_clash]);
}

#[cfg(target_os = "linux")]
use bench_harness::gungraun::main;
#[cfg(target_os = "linux")]
use linux::instr;

#[cfg(target_os = "linux")]
main!(config = linux::config(), library_benchmark_groups = instr);

#[cfg(not(target_os = "linux"))]
fn main() {}

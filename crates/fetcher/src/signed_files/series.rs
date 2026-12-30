// Project:   dfe-fetcher
// File:      crates/fetcher/src/signed_files/series.rs
// Purpose:   Each site's own metrics
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What came of each site's signed files. `site` is a name from the config, so
//! its values are bounded.

use metrics::{Counter, Gauge};

use crate::signed_files::record::Fault;

/// Records of a site delivered.
pub const DELIVERED: &str = "dfe_fetcher_signed_files_records_delivered_total";
/// Records of a site in the dead-letter queue.
pub const DEAD_LETTERED: &str = "dfe_fetcher_signed_files_records_dead_lettered_total";
/// When a site's last file was finished, 0 until one is.
pub const LAST_FINISHED: &str = "dfe_fetcher_signed_files_last_finished_timestamp_seconds";
/// 1 while a dead letter of a site has no place in the queue.
pub const HELD: &str = "dfe_fetcher_signed_files_held";

pub(super) fn delivered(site: &str) -> Counter {
    metrics::counter!(DELIVERED, "site" => site.to_owned())
}

pub(super) fn dead_lettered(site: &str, fault: Fault) -> Counter {
    metrics::counter!(DEAD_LETTERED, "site" => site.to_owned(), "reason" => fault.label())
}

pub(super) fn last_finished(site: &str) -> Gauge {
    metrics::gauge!(LAST_FINISHED, "site" => site.to_owned())
}

pub(super) fn held(site: &str) -> Gauge {
    metrics::gauge!(HELD, "site" => site.to_owned())
}

/// Serve every series of `site`, at 0.
pub(super) fn start(site: &str) {
    delivered(site).increment(0);
    for fault in Fault::ALL {
        dead_lettered(site, fault).increment(0);
    }
    last_finished(site).set(0.0);
    held(site).set(0.0);
}

/// Take `site` out of the alerts on its gauges. A series can't be removed while
/// the process runs, and NaN is neither over nor under a threshold.
pub(super) fn stop(site: &str) {
    last_finished(site).set(f64::NAN);
    held(site).set(f64::NAN);
}

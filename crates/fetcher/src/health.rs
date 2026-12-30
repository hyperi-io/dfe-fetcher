// Project:   dfe-fetcher
// File:      crates/fetcher/src/health.rs
// Purpose:   Log each component whose health changes
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Logs the health of the process by component. `/readyz` names none, and
//! `/health/detailed` is on the ingest port alone.

use std::collections::BTreeMap;
use std::time::Duration;

use scalo::health::{HealthRegistry, HealthStatus};
use tokio_util::sync::CancellationToken;
use tracing::warn;

/// How often the components are read. A start that reaches its broker within
/// this logs nothing.
const READ_EVERY: Duration = Duration::from_secs(5);

/// Log each component whose state changed, at warn, until `shutdown`.
pub async fn log_changes(shutdown: CancellationToken) {
    let mut last = BTreeMap::new();
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(READ_EVERY) => {}
        }
        for (component, state) in changes(&mut last, HealthRegistry::components()) {
            warn!(%component, state = state.as_str(), "A component's health changed");
        }
    }
}

/// The components of `now` whose state isn't the one in `last`, which becomes
/// `now`. One not in `last` counts as healthy there. Components that share a name
/// are one, in the worst state of them.
fn changes(
    last: &mut BTreeMap<String, HealthStatus>,
    now: Vec<(String, HealthStatus)>,
) -> Vec<(String, HealthStatus)> {
    let mut worst: BTreeMap<String, HealthStatus> = BTreeMap::new();
    for (name, state) in now {
        let at = worst.entry(name).or_insert(state);
        if rank(state) > rank(*at) {
            *at = state;
        }
    }
    let changed = worst
        .iter()
        .filter(|(name, state)| *last.get(*name).unwrap_or(&HealthStatus::Healthy) != **state)
        .map(|(name, state)| (name.clone(), *state))
        .collect();
    *last = worst;
    changed
}

const fn rank(state: HealthStatus) -> u8 {
    match state {
        HealthStatus::Healthy => 0,
        HealthStatus::Degraded => 1,
        HealthStatus::Unhealthy => 2,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_component_is_logged_once_for_each_change_of_its_state() {
        use HealthStatus::{Degraded, Healthy, Unhealthy};
        type Read = &'static [(&'static str, HealthStatus)];
        let reads: [(&str, Read, Read); 8] = [
            ("healthy at first", &[("a", Healthy)], &[]),
            (
                "one fails",
                &[("a", Unhealthy), ("b", Healthy)],
                &[("a", Unhealthy)],
            ),
            ("it stays so", &[("a", Unhealthy), ("b", Healthy)], &[]),
            (
                "each moves",
                &[("a", Degraded), ("b", Degraded)],
                &[("a", Degraded), ("b", Degraded)],
            ),
            (
                "one recovers and one goes",
                &[("a", Healthy)],
                &[("a", Healthy)],
            ),
            (
                "failing when it comes",
                &[("a", Healthy), ("b", Degraded)],
                &[("b", Degraded)],
            ),
            (
                "the worst of a name",
                &[("a", Healthy), ("a", Unhealthy), ("a", Degraded)],
                &[("a", Unhealthy)],
            ),
            (
                "in another order",
                &[("a", Unhealthy), ("a", Degraded), ("a", Healthy)],
                &[],
            ),
        ];
        let owned = |read: Read| -> Vec<(String, HealthStatus)> {
            read.iter().map(|(n, s)| ((*n).to_owned(), *s)).collect()
        };
        let mut last = BTreeMap::new();
        for (step, now, wanted) in reads {
            assert_eq!(changes(&mut last, owned(now)), owned(wanted), "{step}");
        }
    }
}

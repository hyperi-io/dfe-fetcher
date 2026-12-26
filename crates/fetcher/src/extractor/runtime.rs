// Project:   dfe-fetcher
// File:      crates/fetcher/src/extractor/runtime.rs
// Purpose:   The docker or podman client as both extractors drive it
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The container runtime's command line and the restart schedule, shared by
//! the container and Vector extractors.

use std::time::Duration;

use scalo::backoff::Backoff;
use tokio::io::AsyncRead;
use tokio::process::Command;
use tracing::warn;

use super::lines::{BoundedLines, Line};
use crate::error::{Error, Result};

/// Pause before a container that is still up is stopped or killed again: the
/// runtime can do neither until it has created the container.
const STOP_AGAIN: Duration = Duration::from_secs(1);
/// How long the runtime gets to answer an inspect or a removal, so a daemon
/// that hangs is a failed start and not a silent wait.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(60);

/// Longest stderr line passed on, and a longer one is discarded to its newline.
const STDERR_LINE_MAX: usize = 16 * 1024;

/// The label key every managed container is run with.
const LABEL: &str = "managed-by";
/// The value of [`LABEL`] that marks a container as the fetcher's.
const LABEL_VALUE: &str = "dfe-fetcher";

/// First wait before a stopped container is restarted. It doubles from here.
const RESTART_BACKOFF_BASE: Duration = Duration::from_secs(2);
/// Longest restart wait whatever `max_restart_backoff_secs` says.
const RESTART_BACKOFF_CEILING_SECS: u64 = 64;

/// When a container that stopped is started again: after 2 s doubling to
/// 64 s, or to `max_restart_backoff_secs` when that is lower, spread by
/// scalo's jitter.
pub(super) struct Restarts {
    schedule: Backoff,
    stable_after: Duration,
    attempt: u32,
}

impl Restarts {
    /// A schedule that starts over once a run lasts `stable_after_secs`.
    pub(super) fn new(max_restart_backoff_secs: u64, stable_after_secs: u64) -> Self {
        Self {
            schedule: Backoff::new(
                RESTART_BACKOFF_BASE,
                Duration::from_secs(max_restart_backoff_secs.min(RESTART_BACKOFF_CEILING_SECS)),
            ),
            stable_after: Duration::from_secs(stable_after_secs),
            attempt: 0,
        }
    }

    /// The restart that follows a run of `ran`: its number since the last
    /// stable run, from 1, and the wait before it.
    pub(super) fn next(&mut self, ran: Duration) -> (u32, Duration) {
        if ran >= self.stable_after {
            self.attempt = 0;
        }
        self.attempt = self.attempt.saturating_add(1);
        (self.attempt, self.schedule.delay(self.attempt))
    }
}

/// The front of every managed run: removed on exit, named `container` and
/// labelled as the fetcher's.
pub(super) fn run_args(container: &str) -> Vec<String> {
    let label = format!("{LABEL}={LABEL_VALUE}");
    ["run", "--rm", "--name", container, "--label", &label]
        .map(str::to_owned)
        .to_vec()
}

/// Free the name `container` for a run: a container left under it by a
/// fetcher that died is removed.
///
/// # Errors
///
/// [`Error::Source`] when the runtime could not be run or did not remove the
/// container, or when the container has no fetcher label, which makes it
/// someone else's.
pub(super) async fn remove_leftover(runtime: &str, container: &str) -> Result<()> {
    let run = async |args: &[&str]| {
        let answer = Command::new(runtime)
            .args(args)
            .arg(container)
            .kill_on_drop(true)
            .output();
        tokio::time::timeout(ANSWER_TIMEOUT, answer)
            .await
            .unwrap_or_else(|e| Err(std::io::Error::new(std::io::ErrorKind::TimedOut, e)))
            .map_err(|e| {
                Error::Source(format!(
                    "cannot run the container runtime '{runtime}' for '{container}': {e}"
                ))
            })
    };
    let format = format!("{{{{index .Config.Labels \"{LABEL}\"}}}}");
    let inspected = run(&["container", "inspect", "--format", &format]).await?;
    // The runtime fails the inspect when nothing holds the name.
    if !inspected.status.success() {
        return Ok(());
    }
    if inspected.stdout.trim_ascii() != LABEL_VALUE.as_bytes() {
        return Err(Error::Source(format!(
            "a container named '{container}' exists without the label {LABEL}={LABEL_VALUE}, so \
             it is not the fetcher's to remove. Remove or rename it, or rename the extractor"
        )));
    }
    warn!(container = %container, "Removing the container a previous run left under this name");
    let removed = run(&["rm", "--force"]).await?;
    if !removed.status.success() {
        return Err(Error::Source(format!(
            "cannot remove the leftover container '{container}': {}",
            String::from_utf8_lossy(&removed.stderr).trim_end()
        )));
    }
    Ok(())
}

/// Stop `container`, giving it 10 s to exit, again and again until the caller
/// sees its client exit and drops this.
pub(super) async fn keep_stopping(runtime: &str, container: &str) -> ! {
    loop {
        // Killed with this future, so no late stop finds a replacement under the name.
        let stopped = Command::new(runtime)
            .args(["stop", "--time", "10", container])
            .kill_on_drop(true)
            .output()
            .await;
        if let Err(e) = stopped {
            warn!(container = %container, error = %e, "Could not run the container runtime to stop the container");
        }
        tokio::time::sleep(STOP_AGAIN).await;
    }
}

/// Kill `container`, again and again until the runtime has killed it.
pub(super) async fn keep_killing(runtime: &str, container: &str) {
    let mut warned = false;
    loop {
        let killed = Command::new(runtime)
            .args(["kill", container])
            .kill_on_drop(true)
            .output()
            .await;
        let error = match killed {
            Ok(out) if out.status.success() => return,
            Ok(out) => String::from_utf8_lossy(&out.stderr).trim_end().to_owned(),
            Err(e) => e.to_string(),
        };
        if !warned {
            warn!(
                container = %container,
                error = %error,
                "Could not kill the container, trying each second until it has gone"
            );
            warned = true;
        }
        tokio::time::sleep(STOP_AGAIN).await;
    }
}

/// Give `each` every non-blank line of a runtime client's stderr until it
/// closes, holding at most [`STDERR_LINE_MAX`] of one.
///
/// The pipe is read for the client's whole life: a full pipe blocks it, and a
/// closed one kills it with `SIGPIPE`.
///
/// # Errors
///
/// The pipe failed to read.
pub(super) async fn stderr_lines<R: AsyncRead + Unpin>(
    stderr: R,
    mut each: impl FnMut(&str),
) -> std::io::Result<()> {
    let mut lines = BoundedLines::new(stderr, STDERR_LINE_MAX);
    while let Some(line) = lines.next_line().await? {
        match line {
            Line::Whole(bytes) if bytes.trim_ascii().is_empty() => {}
            Line::Whole(bytes) => each(&String::from_utf8_lossy(&bytes)),
            Line::TooLong => each(&format!("<line over {STDERR_LINE_MAX} bytes discarded>")),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each wait sits inside scalo's +/-20% band around the doubled base, no
    /// wait passes the lower of 64 s and the configured ceiling, and a stable
    /// run starts the schedule over.
    #[test]
    fn the_restart_wait_doubles_to_the_ceiling_and_a_stable_run_resets_it() {
        let within = |wait: Duration, centre_ms: u64| {
            let low = centre_ms * 80 / 100;
            let high = centre_ms * 120 / 100;
            (low..=high).contains(&u64::try_from(wait.as_millis()).unwrap_or(u64::MAX))
        };
        let unstable = Duration::from_secs(299);
        let mut restarts = Restarts::new(60, 300);
        for (attempt, centre_ms) in [(1, 2_000), (2, 4_000), (3, 8_000), (4, 16_000), (5, 32_000)] {
            let (number, wait) = restarts.next(unstable);
            assert_eq!(number, attempt);
            assert!(within(wait, centre_ms), "attempt {attempt}: {wait:?}");
        }
        for _ in 0..100 {
            assert!(restarts.next(unstable).1 <= Duration::from_secs(60));
        }
        let (number, wait) = restarts.next(Duration::from_secs(300));
        assert_eq!(number, 1);
        assert!(within(wait, 2_000), "{wait:?}");

        for (configured, longest) in [(600, 64), (3, 3)] {
            let mut restarts = Restarts::new(configured, 300);
            for _ in 0..100 {
                let (_, wait) = restarts.next(unstable);
                assert!(
                    wait <= Duration::from_secs(longest),
                    "{configured}: {wait:?}"
                );
            }
        }
    }
}

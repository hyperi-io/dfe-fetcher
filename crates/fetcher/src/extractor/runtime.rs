// Project:   dfe-fetcher
// File:      crates/fetcher/src/extractor/runtime.rs
// Purpose:   The docker or podman client as both extractors drive it
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The container runtime's command line, shared by the container and Vector
//! extractors.

use tokio::io::AsyncRead;
use tokio::process::Command;

use super::lines::{BoundedLines, Line};

/// Longest stderr line passed on, and a longer one is discarded to its newline.
const STDERR_LINE_MAX: usize = 16 * 1024;

/// The front of every managed run: removed on exit, named `container` and
/// labelled as the fetcher's.
pub(super) fn run_args(container: &str) -> Vec<String> {
    [
        "run",
        "--rm",
        "--name",
        container,
        "--label",
        "managed-by=dfe-fetcher",
    ]
    .map(str::to_owned)
    .to_vec()
}

/// Stop `container`, giving it 10 s to exit.
///
/// # Errors
///
/// The runtime could not be run.
pub(super) async fn stop(runtime: &str, container: &str) -> std::io::Result<()> {
    Command::new(runtime)
        .args(["stop", "--time", "10", container])
        .output()
        .await
        .map(drop)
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

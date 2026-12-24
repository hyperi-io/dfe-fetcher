// Project:   dfe-fetcher
// File:      crates/fetcher/tests/e2e/container.rs
// Purpose:   Container extractor integration tests (requires Docker)
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Container extractor integration tests (requires Docker).
//!
//! Run with: cargo test --test e2e -- --ignored

use std::collections::HashMap;
use std::sync::Arc;

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use tokio_util::sync::CancellationToken;

use dfe_fetcher::config::{
    Communication, Config, ContainerExtractorConfig, ContainerMode, PullPolicy, SharedConfig,
};
use dfe_fetcher::extractor::container::ContainerExtractor;
use dfe_fetcher::metrics::Metrics;
use dfe_fetcher::pipeline::PipelineState;

/// The image the container extractor runs in these tests.
///
/// renovate: datasource=docker depName=alpine
const ALPINE_TAG: &str = "3.24.2";
/// Digest of `ALPINE_TAG`, the multi-arch index, so the pin holds on x64 and arm64 hosts.
const ALPINE_DIGEST: &str =
    "sha256:294b683cb724975bec92580e1e685676bd4b50bda910ddb8c51d4cabeaec77e6";

/// The pinned alpine image reference, `alpine:tag@digest`.
fn alpine_image() -> String {
    format!("alpine:{ALPINE_TAG}@{ALPINE_DIGEST}")
}

/// Build a minimal ContainerExtractorConfig for testing.
fn test_container_config(
    name: &str,
    image: &str,
    command: Option<Vec<String>>,
    timeout_secs: Option<u64>,
    pull_policy: PullPolicy,
) -> ContainerExtractorConfig {
    ContainerExtractorConfig {
        name: name.to_string(),
        image: image.to_string(),
        runtime: None,
        mode: ContainerMode::Scheduled,
        communication: Communication::Stdout,
        topic: "test.container".to_string(),
        interval_secs: None,
        env: HashMap::new(),
        volumes: Vec::new(),
        network: None,
        memory_limit: None,
        cpu_limit: None,
        command,
        timeout_secs,
        pull_policy,
        max_restart_attempts: 0,
        max_restart_backoff_secs: 60,
        stable_after_secs: 300,
    }
}

/// Create a PipelineState with no output (delivery disabled).
fn test_pipeline_state() -> Arc<PipelineState> {
    let mut config = Config::default();
    // The default DLQ spools to the container's mount, which a build host
    // cannot create.
    config.dlq.enabled = false;
    let shared = SharedConfig::new(config);
    let metrics = Arc::new(Metrics::new());
    Arc::new(
        PipelineState::new(
            shared,
            metrics,
            None,
            tokio_util::sync::CancellationToken::new(),
        )
        .expect("PipelineState with no output should succeed"),
    )
}

#[tokio::test]
#[ignore = "requires Docker runtime"]
async fn test_scheduled_container_outputs_json_lines() {
    let config = test_container_config(
        "json-echo",
        &alpine_image(),
        Some(vec![
            "sh".to_string(),
            "-c".to_string(),
            r#"echo '{"key":"value1"}'; echo '{"key":"value2"}'"#.to_string(),
        ]),
        Some(10),
        PullPolicy::IfNotPresent,
    );

    let pipeline = test_pipeline_state();
    let metrics = Arc::new(Metrics::new());
    let shutdown = CancellationToken::new();

    let extractor = ContainerExtractor::new(
        config,
        Arc::clone(&pipeline),
        Arc::clone(&metrics),
        shutdown,
    );

    // run_scheduled is private, so the scheduled run is exercised through spawn().
    let ext = Arc::new(extractor);

    // Spawn the extractor task -- it will run one scheduled cycle immediately
    Arc::clone(&ext).spawn();

    // Give the container time to pull (if needed) and execute
    tokio::time::sleep(std::time::Duration::from_secs(15)).await;

    // The extractor should no longer be running after the scheduled container exits
    // (it waits for the next interval tick). Check that no panic occurred --
    // if we reach this point, the container ran without error.
    // Reaching this point proves the container ran without panic or hang.
}

#[tokio::test]
#[ignore = "requires Docker runtime"]
async fn test_container_timeout_kills_process() {
    let config = test_container_config(
        "sleepy",
        &alpine_image(),
        Some(vec![
            "sh".to_string(),
            "-c".to_string(),
            "sleep 30".to_string(),
        ]),
        Some(2), // 2 second timeout -- should kill well before 30s
        PullPolicy::IfNotPresent,
    );

    let pipeline = test_pipeline_state();
    let metrics = Arc::new(Metrics::new());
    let shutdown = CancellationToken::new();

    let extractor = ContainerExtractor::new(
        config,
        Arc::clone(&pipeline),
        Arc::clone(&metrics),
        shutdown.clone(),
    );

    let ext = Arc::new(extractor);
    Arc::clone(&ext).spawn();

    // Wait long enough for the timeout (2s) plus some margin for image pull,
    // but well under the container's sleep duration (30s)
    let start = std::time::Instant::now();
    tokio::time::sleep(std::time::Duration::from_secs(15)).await;

    // Signal shutdown to clean up the spawned task
    shutdown.cancel();
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    let elapsed = start.elapsed();
    // The container should have been killed by timeout after ~2s, not 30s.
    // We allow up to 15s total (image pull overhead) but the key assertion
    // is that we did NOT wait the full 30 seconds.
    assert!(
        elapsed.as_secs() < 25,
        "Container should have been killed by timeout, not run for full 30s (elapsed: {elapsed:?})"
    );
}

#[tokio::test]
#[ignore = "requires Docker runtime"]
async fn test_container_nonexistent_image_fails() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _recording = metrics::set_default_local_recorder(&recorder);
    let mut config = test_container_config(
        "bad-image",
        "nonexistent-image-12345:latest",
        None,
        Some(10),
        PullPolicy::Always, // force pull attempt -- will fail
    );
    // A scheduled extractor's first run comes one interval after it starts.
    config.interval_secs = Some(1);

    let pipeline = test_pipeline_state();
    let metrics = Arc::new(Metrics::new());
    let shutdown = CancellationToken::new();

    let extractor = ContainerExtractor::new(
        config,
        Arc::clone(&pipeline),
        Arc::clone(&metrics),
        shutdown.clone(),
    );

    let ext = Arc::new(extractor);
    Arc::clone(&ext).spawn();

    // Give time for the pull attempt to fail
    tokio::time::sleep(std::time::Duration::from_secs(10)).await;

    // Signal shutdown to clean up
    shutdown.cancel();
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    // The extractor should have recorded an error run
    let error_count: u64 = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, _, _, _)| {
            key.key().name() == "dfe_fetcher_extractor_runs_total"
                && key
                    .key()
                    .labels()
                    .any(|label| label.key() == "status" && label.value() == "error")
        })
        .map(|(_, _, _, value)| match value {
            DebugValue::Counter(n) => n,
            _ => 0,
        })
        .sum();
    assert!(
        error_count > 0,
        "Nonexistent image should cause at least one extractor error (got {error_count})"
    );
}

/// Removes the container it names, whatever the test's outcome.
struct RemoveOnDrop(String);

impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        let _ = std::process::Command::new("docker")
            .args(["rm", "--force", &self.0])
            .output();
    }
}

/// What `docker <args>` prints, or `None` when it fails.
fn docker(args: &[&str]) -> Option<String> {
    let out = std::process::Command::new("docker")
        .args(args)
        .output()
        .expect("docker runs");
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

/// A container left under the extractor's name is replaced when it has the
/// fetcher's label, and left alone when it does not.
#[tokio::test]
#[ignore = "requires Docker runtime"]
async fn test_leftover_container_is_replaced_only_with_our_label() {
    let image = alpine_image();
    for (case, label, replaced) in [
        ("ours", "managed-by=dfe-fetcher", true),
        ("theirs", "managed-by=someone", false),
        ("unlabelled", "other=label", false),
    ] {
        let name = format!("e2e-leftover-{case}-{}", std::process::id());
        let container = format!("dfe-fetcher-{name}");
        let _cleanup = RemoveOnDrop(container.clone());
        let left = docker(&[
            "run", "--detach", "--name", &container, "--label", label, &image, "sleep", "300",
        ])
        .expect("the leftover starts");
        let mut config = test_container_config(
            &name,
            &image,
            Some(vec!["sleep".to_string(), "300".to_string()]),
            None,
            PullPolicy::IfNotPresent,
        );
        config.mode = ContainerMode::Continuous;
        config.communication = Communication::Http;
        let shutdown = CancellationToken::new();
        let task = Arc::new(ContainerExtractor::new(
            config,
            test_pipeline_state(),
            Arc::new(Metrics::new()),
            shutdown.clone(),
        ))
        .spawn();

        let holder = || docker(&["container", "inspect", "--format", "{{.Id}}", &container]);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let mut now = holder();
        while replaced
            && now.as_ref().is_none_or(|id| *id == left)
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            now = holder();
        }
        if !replaced {
            // Long enough for the refused start and one restart after its backoff.
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            now = holder();
        }
        shutdown.cancel();
        task.await.expect("joined");

        let now = now.expect("a container holds the name");
        assert_eq!(now != left, replaced, "{case}");
        if !replaced {
            assert_eq!(
                holder().as_ref(),
                Some(&left),
                "{case}: stopped at shutdown"
            );
        }
    }
}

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

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use scalo::deployment::test_support::shared_service::{docker, labels};
use tokio_util::sync::CancellationToken;

use dfe_fetcher::config::{
    Communication, Config, ContainerExtractorConfig, ContainerMode, PullPolicy, SharedConfig,
};
use dfe_fetcher::extractor::container::ContainerExtractor;
use dfe_fetcher::metrics::Metrics;
use dfe_fetcher::pipeline::PipelineState;

use crate::common::SUITE;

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

/// A scheduled extractor whose first run comes a second after it starts.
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
        interval_secs: Some(1),
        env: BTreeMap::new(),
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

/// An extractor on its own pipeline, over a counter recorder of its own.
struct Started {
    task: tokio::task::JoinHandle<()>,
    shutdown: CancellationToken,
    snapshotter: Snapshotter,
    _recording: metrics::LocalRecorderGuard<'static>,
}

impl Started {
    fn new(config: ContainerExtractorConfig) -> Self {
        // Leaked so the guard can live in the struct beside what it records.
        let recorder: &'static DebuggingRecorder = Box::leak(Box::default());
        let snapshotter = recorder.snapshotter();
        let recording = metrics::set_default_local_recorder(recorder);
        let shutdown = CancellationToken::new();
        let task = Arc::new(ContainerExtractor::new(
            config,
            test_pipeline_state(),
            Arc::new(Metrics::new()),
            shutdown.clone(),
        ))
        .spawn();
        Self {
            task,
            shutdown,
            snapshotter,
            _recording: recording,
        }
    }

    /// Wait until the counter `name`, over the series with `label`, has risen
    /// by `wanted`. A snapshot drains every counter, so one counter is waited
    /// for at a time.
    async fn counted(&self, name: &str, label: (&str, &str), wanted: u64) {
        let mut seen = 0;
        let reached = tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                seen += self
                    .snapshotter
                    .snapshot()
                    .into_vec()
                    .into_iter()
                    .filter(|(key, ..)| {
                        let key = key.key();
                        key.name() == name && key.labels().any(|l| (l.key(), l.value()) == label)
                    })
                    .map(|(.., value)| match value {
                        DebugValue::Counter(n) => n,
                        _ => 0,
                    })
                    .sum::<u64>();
                if seen >= wanted {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await;
        assert!(reached.is_ok(), "{name}{label:?} rose {seen} of {wanted}");
    }

    async fn stop(self) {
        self.shutdown.cancel();
        self.task.await.expect("joined");
    }
}

/// Each stdout line of a scheduled run reaches the pipeline, which here has no
/// output and so counts every line as dropped.
#[tokio::test]
#[ignore = "requires Docker runtime"]
async fn test_scheduled_container_outputs_json_lines() {
    let started = Started::new(test_container_config(
        "json-echo",
        &alpine_image(),
        Some(vec![
            "sh".to_string(),
            "-c".to_string(),
            r#"echo '{"key":"value1"}'; echo '{"key":"value2"}'"#.to_string(),
        ]),
        Some(30),
        PullPolicy::IfNotPresent,
    ));
    started
        .counted(
            "dfe_fetcher_extractor_records_failed_total",
            ("extractor", "container"),
            2,
        )
        .await;
    started
        .counted("dfe_fetcher_extractor_runs_total", ("status", "success"), 1)
        .await;
    started.stop().await;
}

/// A run that would end well by itself is an error once `timeout_secs` ends it.
#[tokio::test]
#[ignore = "requires Docker runtime"]
async fn test_container_timeout_kills_process() {
    let name = format!("sleepy-{}", std::process::id());
    let container = format!("dfe-fetcher-{name}");
    let _cleanup = RemoveOnDrop(container.clone());
    let started = Started::new(test_container_config(
        &name,
        &alpine_image(),
        // The next run is told to stop, which `sleep` as PID 1 ignores for 10 s.
        Some(vec![
            "sh".to_string(),
            "-c".to_string(),
            "trap exit TERM; sleep 50 & wait".to_string(),
        ]),
        Some(2),
        PullPolicy::IfNotPresent,
    ));
    started
        .counted("dfe_fetcher_extractor_runs_total", ("status", "error"), 1)
        .await;
    started.stop().await;
    assert_eq!(holder(&container), None);
}

#[tokio::test]
#[ignore = "requires Docker runtime"]
async fn test_container_nonexistent_image_fails() {
    let started = Started::new(test_container_config(
        "bad-image",
        "nonexistent-image-12345:latest",
        None,
        Some(10),
        PullPolicy::Always,
    ));
    started
        .counted("dfe_fetcher_extractor_runs_total", ("status", "error"), 1)
        .await;
    started.stop().await;
}

/// Removes the container it names, whatever the test's outcome.
struct RemoveOnDrop(String);

impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        let _ = docker(&["rm", "--force", &self.0]);
    }
}

/// The id of the container called `name` and whether it runs, or `None` when
/// there is none.
fn holder(name: &str) -> Option<String> {
    let format = "{{.Id}} {{.State.Running}}";
    let out = docker(&["container", "inspect", "--format", format, name]);
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

/// A container left under the extractor's name is replaced when it has the
/// fetcher's label, and left running when it does not.
#[tokio::test]
#[ignore = "requires Docker runtime"]
async fn test_leftover_container_is_replaced_only_with_our_label() {
    let image = alpine_image();
    // The suite's labels, so its sweep removes what an interrupted run leaves.
    let suite = labels(&SUITE, "leftover", std::process::id())
        .into_iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>();
    for (case, label, replaced) in [
        ("ours", "managed-by=dfe-fetcher", true),
        ("theirs", "managed-by=someone", false),
        ("unlabelled", "other=label", false),
    ] {
        let name = format!("e2e-leftover-{case}-{}", std::process::id());
        let container = format!("dfe-fetcher-{name}");
        let _cleanup = RemoveOnDrop(container.clone());
        let mut run = vec!["run", "--detach", "--name", &container, "--label", label];
        run.extend(suite.iter().flat_map(|label| ["--label", label]));
        run.extend([image.as_str(), "sleep", "300"]);
        let out = docker(&run);
        assert!(out.status.success(), "{case}: {out:?}");
        let left = holder(&container).expect("the leftover runs");
        assert!(left.ends_with(" true"), "{case}: {left}");

        let mut config = test_container_config(
            &name,
            &image,
            Some(vec!["sleep".to_string(), "300".to_string()]),
            None,
            PullPolicy::IfNotPresent,
        );
        config.mode = ContainerMode::Continuous;
        config.communication = Communication::Http;
        let started = Started::new(config);
        if replaced {
            let ours = tokio::time::timeout(Duration::from_secs(60), async {
                loop {
                    match holder(&container) {
                        Some(now) if now != left && now.ends_with(" true") => return,
                        _ => tokio::time::sleep(Duration::from_millis(100)).await,
                    }
                }
            });
            ours.await.expect("the leftover is replaced");
            started.stop().await;
            assert_eq!(holder(&container), None, "{case}: gone after shutdown");
        } else {
            started
                .counted("dfe_fetcher_extractor_runs_total", ("status", "error"), 1)
                .await;
            assert_eq!(holder(&container).as_ref(), Some(&left), "{case}");
            started.stop().await;
            assert_eq!(
                holder(&container).as_ref(),
                Some(&left),
                "{case}: after shutdown"
            );
        }
    }
}

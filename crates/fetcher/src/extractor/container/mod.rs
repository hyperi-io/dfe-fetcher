// Project:   dfe-fetcher
// File:      crates/fetcher/src/extractor/container/mod.rs
// Purpose:   Container-based extractor management (Docker/podman)
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Container-based extractor management.
//!
//! Manages isolated containers running third-party extraction tools.
//! Supports image pulling, stderr capture, timeouts, and health monitoring.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use tokio::process::{Child, ChildStdout, Command};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::config::{Communication, ContainerExtractorConfig, ContainerMode, PullPolicy};
use crate::error::{Error, Result};
use crate::extractor::lines::{BoundedLines, Line};
use crate::extractor::runtime::{self, Restarts};
use crate::extractor::{Arrival, ExtractorSink, HOLD_BACKOFF};
use crate::metrics::{ExtractorFailure, Metrics};
use crate::pipeline::PipelineState;

/// How long a stopped or killed container's stdout is read before it is given
/// up on: the grace `docker stop --time 10` gives the container.
const STOP_GRACE: Duration = Duration::from_secs(10);

/// How long the kill or the stop of a container is repeated before its client is
/// killed instead: a busy disk can hold up the container's creation for over a
/// minute, and a runtime that never ends it must not end the schedule or hold up
/// the extractor that replaces this one.
const KILL_LIMIT: Duration = Duration::from_mins(5);

/// Least time between two warnings that a line is still held.
const HOLD_WARN_EVERY_MS: u64 = 60_000;

/// What one stdout pump delivered, and whether the run's timeout ended it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Pumped {
    delivered: u64,
    timed_out: bool,
}

/// Resolve at `deadline`, or never when there is none.
async fn until(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

/// Container-based extractor.
pub struct ContainerExtractor {
    config: ContainerExtractorConfig,
    sink: ExtractorSink,
    metrics: Arc<Metrics>,
    /// Cancelled to stop this extractor: by a reload that changes or removes
    /// it, or at shutdown.
    cancel: CancellationToken,
    /// The topic its lines go to, which a reload can change while one is held.
    topic: watch::Receiver<String>,
    /// The `_source_fetcher` of its records.
    fetcher_source: String,
    /// Lines dropped since start, for the sampled drop log.
    drop_samples: AtomicU64,
    /// When a held line was last warned of, for `log_debounced`.
    held_warned_at: AtomicU64,
    /// Whether a line read from the container is still to be delivered.
    delivering: AtomicBool,
    /// [`KILL_LIMIT`], or a test's shorter one.
    kill_limit: Duration,
    /// [`STOP_GRACE`], or a test's shorter one.
    stop_grace: Duration,
}

impl ContainerExtractor {
    pub fn new(
        config: ContainerExtractorConfig,
        pipeline: Arc<PipelineState>,
        metrics: Arc<Metrics>,
        cancel: CancellationToken,
    ) -> Self {
        // With its sender gone the topic never changes.
        let (_, topic) = watch::channel(config.topic.clone());
        Self {
            fetcher_source: format!("container.{}", config.name),
            config,
            sink: ExtractorSink::new(pipeline, Arc::clone(&metrics)),
            metrics,
            cancel,
            topic,
            drop_samples: AtomicU64::new(0),
            held_warned_at: AtomicU64::new(0),
            delivering: AtomicBool::new(false),
            kill_limit: KILL_LIMIT,
            stop_grace: STOP_GRACE,
        }
    }

    /// Deliver to the topic `topic` holds in place of the config's, so a line
    /// held when a reload renames the topic goes to the new one.
    #[must_use]
    pub fn with_topic(mut self, topic: watch::Receiver<String>) -> Self {
        self.topic = topic;
        self
    }

    /// Deliver the container's stdout, a JSON record per line, until it closes.
    ///
    /// When told to stop, or at `deadline`, the container is stopped or killed
    /// at once, even while a line is held, and what it wrote before it went is
    /// still delivered.
    async fn pump_stdout(
        &self,
        stdout: ChildStdout,
        child: &mut Child,
        deadline: Option<tokio::time::Instant>,
    ) -> Pumped {
        let max_line = self.sink.state().config().oversize.max_record_bytes;
        let mut lines = BoundedLines::new(stdout, max_line);
        let mut delivered = 0;
        let closed = CancellationToken::new();
        let gone = CancellationToken::new();

        let end_early = async {
            let timed_out = tokio::select! {
                biased;
                () = closed.cancelled() => return false,
                () = self.cancel.cancelled() => {
                    info!(
                        name = %self.config.name,
                        "Stopping the container and delivering what it still writes"
                    );
                    self.stop_container(child).await;
                    false
                }
                () = until(deadline) => {
                    self.kill_container(child).await;
                    true
                }
            };
            gone.cancel();
            timed_out
        };
        let deliver = async {
            loop {
                let line = tokio::select! {
                    biased;
                    line = lines.next_line() => line,
                    // A pipe some other process still holds open never closes.
                    () = async {
                        gone.cancelled().await;
                        tokio::time::sleep(self.stop_grace).await;
                    } => break,
                };
                match line {
                    Ok(Some(line)) => {
                        self.delivering.store(true, Ordering::Relaxed);
                        if self.deliver_counted(&line).await {
                            delivered += 1;
                        }
                        self.delivering.store(false, Ordering::Relaxed);
                    }
                    Ok(None) => {
                        debug!(name = %self.config.name, "Container stdout closed");
                        break;
                    }
                    Err(e) => {
                        error!(name = %self.config.name, error = %e, "Error reading container stdout");
                        break;
                    }
                }
            }
            closed.cancel();
        };
        let (timed_out, ()) = tokio::join!(end_early, deliver);
        Pumped {
            delivered,
            timed_out,
        }
    }

    /// Kill a container that ran past its timeout, or stop it once told to stop.
    async fn kill_container(&self, child: &mut Child) {
        warn!(
            name = %self.config.name,
            timeout_secs = self.config.timeout_secs.unwrap_or_default(),
            "Container timed out, killing it"
        );
        let container = self.container_name();
        let kill = async {
            tokio::select! {
                biased;
                () = self.cancel.cancelled() => {
                    runtime::keep_stopping(self.runtime_cmd(), &container).await;
                }
                () = runtime::keep_killing(self.runtime_cmd(), &container) => {}
            }
            // A client can't pass on the rest of the output while a line is held.
            loop {
                tokio::time::sleep(self.stop_grace).await;
                if !self.delivering.load(Ordering::Relaxed) {
                    break;
                }
            }
        };
        self.end_client(child, kill).await;
    }

    /// Wait for `child`, the client running the container, to exit while
    /// `ending` ends the container.
    ///
    /// The client exits by itself once the container has been removed: killed
    /// any sooner, it leaves behind a container the runtime was still creating.
    /// It is killed when `ending` is over, or at `kill_limit` with a warning.
    async fn end_client(&self, child: &mut Child, ending: impl Future<Output = ()>) {
        tokio::select! {
            biased;
            _ = child.wait() => return,
            ended = tokio::time::timeout(self.kill_limit, ending) => if ended.is_err() {
                warn!(
                    container = %self.container_name(),
                    limit_secs = self.kill_limit.as_secs(),
                    "The container's client never exited: killing it, and the container may be left"
                );
            }
        }
        self.metrics.inc_extractor_forced_kill(&self.config.name);
        let _ = child.kill().await;
    }

    /// Deliver one stdout line, counting it received only once it is
    /// delivered.
    ///
    /// A pipe cannot be re-read, so a line the outputs cannot take yet is
    /// held and retried with a growing pause rather than dropped. Nothing
    /// reads the container's stdout meanwhile, so the container blocks on its
    /// own writes until the outputs recover. Only a failure no retry can clear
    /// (no output configured) drops the line, and at the process's shutdown the
    /// emitter re-sends a held line for up to 6 s before it is dropped. Either
    /// way it is counted.
    async fn deliver_counted(&self, line: &Line) -> bool {
        let line = match line {
            Line::Whole(bytes) => bytes.slice_ref(bytes.trim_ascii()),
            Line::TooLong => {
                self.refuse_long_line();
                return false;
            }
        };
        if line.is_empty() {
            return false;
        }
        let shutdown = self.sink.state().shutdown();
        let mut failures: u32 = 0;
        let mut held = false;
        loop {
            let e = match self.deliver_line(&line).await {
                Ok(()) => {
                    self.metrics.add_extractor_records(1);
                    if held {
                        info!(name = %self.config.name, "Outputs took the held container line");
                    }
                    return true;
                }
                Err(e) => e,
            };
            let permanent = matches!(e, Error::Config(_));
            if permanent || shutdown.is_cancelled() {
                self.metrics.add_extractor_records_failed(
                    "container",
                    ExtractorFailure::Dropped,
                    1,
                );
                if scalo::logger::log_sampled(&self.drop_samples, 100) {
                    error!(
                        name = %self.config.name,
                        error = %e,
                        dropped = self.drop_samples.load(Ordering::Relaxed),
                        "Container output not delivered and dropped: its stdout cannot be re-read (sampled 1/100)"
                    );
                }
                return false;
            }
            failures = failures.saturating_add(1);
            let pause = HOLD_BACKOFF.delay(failures);
            if !held || scalo::logger::log_debounced(&self.held_warned_at, HOLD_WARN_EVERY_MS) {
                warn!(
                    name = %self.config.name,
                    error = %e,
                    retry_in_ms = pause.as_millis(),
                    "Outputs cannot take a container line: holding it, and the container's stdout, until they recover"
                );
            }
            held = true;
            tokio::select! {
                () = shutdown.cancelled() => {}
                () = tokio::time::sleep(pause) => {}
            }
        }
    }

    /// Count a stdout line past `oversize.max_record_bytes` dropped: the pipe
    /// cannot be re-read, and no output takes a record that size.
    fn refuse_long_line(&self) {
        self.metrics
            .add_extractor_records_failed("container", ExtractorFailure::Dropped, 1);
        if scalo::logger::log_sampled(&self.drop_samples, 100) {
            error!(
                name = %self.config.name,
                max_record_bytes = self.sink.state().config().oversize.max_record_bytes,
                dropped = self.drop_samples.load(Ordering::Relaxed),
                "Container stdout line longer than oversize.max_record_bytes dropped (sampled 1/100)"
            );
        }
    }

    /// Stop the container until `child`, the client running it, has exited.
    async fn stop_container(&self, child: &mut Child) {
        let container = self.container_name();
        let stop = async {
            runtime::keep_stopping(self.runtime_cmd(), &container).await;
        };
        self.end_client(child, stop).await;
    }

    /// Deliver one stdout line as a record on the extractor's topic. A send
    /// still waiting when a reload renames the topic is made again to the new
    /// one.
    async fn deliver_line(&self, line: &Bytes) -> Result<()> {
        let mut topics = self.topic.clone();
        loop {
            let source = topics.borrow_and_update().clone();
            let topic = format!("{source}{}", self.sink.state().topic_suffix());
            tokio::select! {
                biased;
                sent = self.sink.deliver([Arrival {
                    source: &source,
                    fetcher_source: &self.fetcher_source,
                    topic: &topic,
                    payload: line.clone(),
                }]) => {
                    return sent.map(|_| ());
                }
                Ok(()) = topics.changed() => {}
            }
        }
    }

    /// Stdout is piped only when the extractor reads it: a pipe nobody drains
    /// fills, and the container then blocks on its own writes.
    fn stdout_pipe(&self) -> std::process::Stdio {
        if self.config.communication == Communication::Stdout {
            std::process::Stdio::piped()
        } else {
            std::process::Stdio::null()
        }
    }

    fn runtime_cmd(&self) -> &str {
        self.config.runtime.as_deref().unwrap_or("docker")
    }

    /// The runtime's `run` command: its arguments, and each container
    /// variable resolved through the config's spec resolver and set in the
    /// runtime process's own environment. `--env` names the variable only, so
    /// a resolved secret never appears in the host's process table. The
    /// container's name is freed for the run.
    ///
    /// # Errors
    ///
    /// [`Error::Credential`] naming the variable whose spec does not resolve,
    /// and [`Error::Source`] when someone else's container holds the name.
    async fn run_command(&self) -> Result<Command> {
        let mut command = Command::new(self.runtime_cmd());
        command.args(self.build_run_args());
        for (key, spec) in &self.config.env {
            let value = scalo::secrets::resolve(spec).await.map_err(|e| {
                Error::Credential(format!(
                    "container extractor '{}' env {key}: {e}",
                    self.config.name
                ))
            })?;
            command.env(key, value);
        }
        runtime::remove_leftover(self.runtime_cmd(), &self.container_name()).await?;
        Ok(command)
    }

    fn build_run_args(&self) -> Vec<String> {
        let mut args = runtime::run_args(&self.container_name());

        for key in self.config.env.keys() {
            args.push("--env".to_string());
            args.push(key.clone());
        }
        for mount in &self.config.volumes {
            args.push("-v".to_string());
            args.push(mount.clone());
        }
        if let Some(ref network) = self.config.network {
            args.push("--network".to_string());
            args.push(network.clone());
        }
        if let Some(ref memory) = self.config.memory_limit {
            args.push("--memory".to_string());
            args.push(memory.clone());
        }
        if let Some(cpus) = self.config.cpu_limit {
            args.push("--cpus".to_string());
            args.push(cpus.to_string());
        }

        args.push("--label".to_string());
        args.push(format!("dfe-fetcher.source={}", self.config.name));

        args.push(self.config.image.clone());
        if let Some(ref cmd) = self.config.command {
            args.extend(cmd.iter().cloned());
        }
        args
    }

    fn container_name(&self) -> String {
        format!("dfe-fetcher-{}", self.config.name)
    }

    /// Pull the container image per the configured pull policy.
    async fn pull_image(&self) -> Result<()> {
        match self.config.pull_policy {
            PullPolicy::Never => return Ok(()),
            PullPolicy::IfNotPresent => {
                let status = Command::new(self.runtime_cmd())
                    .args(["image", "inspect", &self.config.image])
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .status()
                    .await;
                if let Ok(s) = status
                    && s.success()
                {
                    debug!(image = %self.config.image, "Image exists locally, skipping pull");
                    return Ok(());
                }
            }
            PullPolicy::Always => {}
        }

        info!(image = %self.config.image, "Pulling container image");
        let output = Command::new(self.runtime_cmd())
            .args(["pull", &self.config.image])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .output()
            .await
            .map_err(|e| Error::Source(format!("image pull failed: {e}")))?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(Error::Source(format!(
                "failed to pull '{}': {stderr}",
                self.config.image
            )));
        }
        Ok(())
    }

    /// Spawn a task that logs container stderr (sampled 1/100 to avoid log spam).
    fn spawn_stderr_logger(child: &mut tokio::process::Child, name: String) {
        if let Some(stderr) = child.stderr.take() {
            tokio::spawn(async move {
                static STDERR_SAMPLES: AtomicU64 = AtomicU64::new(0);

                let _ = runtime::stderr_lines(stderr, |text| {
                    if scalo::logger::log_sampled(&STDERR_SAMPLES, 100) {
                        warn!(
                            container = %name,
                            stderr = %text,
                            total = STDERR_SAMPLES.load(Ordering::Relaxed),
                            "Container stderr (sampled 1/100)"
                        );
                    }
                })
                .await;
            });
        }
    }

    /// Pull the image and run the container, or return `None` when told to stop
    /// before it is run.
    async fn launch(&self) -> Result<Option<Child>> {
        let prepare = async {
            self.pull_image().await?;
            self.run_command().await
        };
        let Some(command) = self.cancel.run_until_cancelled(prepare).await else {
            info!(name = %self.config.name, "Told to stop before the container ran");
            return Ok(None);
        };
        let mut child = command?
            .stdout(self.stdout_pipe())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .map_err(|e| {
                Error::Source(format!(
                    "failed to spawn container '{}': {e}",
                    self.config.name
                ))
            })?;
        Self::spawn_stderr_logger(&mut child, self.config.name.clone());
        Ok(Some(child))
    }

    /// The container's own exit, or `None` once told to stop or `deadline`
    /// passes.
    async fn exit(
        &self,
        child: &mut Child,
        deadline: Option<tokio::time::Instant>,
    ) -> Option<std::io::Result<std::process::ExitStatus>> {
        tokio::select! {
            biased;
            status = child.wait() => Some(status),
            () = self.cancel.cancelled() => None,
            () = until(deadline) => None,
        }
    }

    /// The outcome of a run that ended with `status`.
    ///
    /// # Errors
    ///
    /// [`Error::Source`] on a non-zero exit, the runtime's own included, unless
    /// the extractor was told to stop.
    fn exited(&self, status: std::io::Result<std::process::ExitStatus>) -> Result<()> {
        let status = status.map_err(|e| Error::Source(format!("container wait failed: {e}")))?;
        if status.success() || self.cancel.is_cancelled() {
            return Ok(());
        }
        Err(Error::Source(format!(
            "container '{}' exited with a failure: {status}",
            self.config.name
        )))
    }

    async fn run_scheduled(&self) -> Result<()> {
        let Some(mut child) = self.launch().await? else {
            return Ok(());
        };
        debug!(name = %self.config.name, "Running scheduled container extraction");

        // One deadline for the whole run, stdout included: a container that
        // keeps its stdout open is still killed on time.
        let deadline = self
            .config
            .timeout_secs
            .filter(|&t| t > 0)
            .map(|t| tokio::time::Instant::now() + Duration::from_secs(t));

        let mut timed_out = false;
        if let Some(stdout) = child.stdout.take() {
            let pumped = self.pump_stdout(stdout, &mut child, deadline).await;
            timed_out = pumped.timed_out;
            if pumped.delivered > 0 {
                info!(name = %self.config.name, records = pumped.delivered, "Scheduled extraction complete");
            }
        }

        if !timed_out {
            if let Some(status) = self.exit(&mut child, deadline).await {
                return self.exited(status);
            }
            if self.cancel.is_cancelled() {
                self.stop_container(&mut child).await;
                return Ok(());
            }
            self.kill_container(&mut child).await;
        }

        let _ = child.wait().await;
        Err(Error::Source(format!(
            "container '{}' timed out after {}s and was killed",
            self.config.name,
            self.config.timeout_secs.unwrap_or_default()
        )))
    }

    async fn run_continuous(&self) -> Result<()> {
        let Some(mut child) = self.launch().await? else {
            return Ok(());
        };
        info!(name = %self.config.name, "Started continuous container extractor");

        let mut deadline = None;
        if let Some(stdout) = child.stdout.take() {
            self.pump_stdout(stdout, &mut child, None).await;
            // A container that closed its stdout has nothing left to deliver.
            deadline = Some(tokio::time::Instant::now() + STOP_GRACE);
        }
        if let Some(status) = self.exit(&mut child, deadline).await {
            return self.exited(status);
        }
        self.stop_container(&mut child).await;
        Ok(())
    }

    /// Run the extractor on the pipeline's intake tracker, so shutdown keeps
    /// the outputs open while it delivers what its container still writes.
    pub fn spawn(self: Arc<Self>) -> JoinHandle<()> {
        self.spawn_after(None)
    }

    /// [`ContainerExtractor::spawn`] once `before`, the extractor this one
    /// replaces, has ended: they share the container's name.
    pub fn spawn_after(self: Arc<Self>, before: Option<JoinHandle<()>>) -> JoinHandle<()> {
        let intake = self.sink.state().intake().clone();
        // A pipe holds no acknowledgement. A container posting to the ingest
        // listener gets that intake's guarantee instead.
        if self.config.communication == Communication::Stdout {
            self.sink.state().publish_guarantee("container", None);
        }

        intake.spawn(async move {
            if let Some(before) = before
                && let Err(e) = before.await
            {
                error!(name = %self.config.name, error = %e, "The replaced container extractor failed");
            }
            match self.config.mode {
                ContainerMode::Scheduled => self.run_on_schedule().await,
                ContainerMode::Continuous => self.keep_running().await,
            }
            info!(name = %self.config.name, "Container extractor ended");
        })
    }

    /// Run the container once an interval until told to stop.
    async fn run_on_schedule(&self) {
        let name = &self.config.name;
        let every = Duration::from_secs(self.config.interval_secs.unwrap_or(300));
        let mut interval = tokio::time::interval(every);
        // Else a run that outlasts several intervals is followed by as many at once.
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        interval.tick().await;
        loop {
            tokio::select! {
                biased;
                () = self.cancel.cancelled() => return,
                _ = interval.tick() => {}
            }
            match self.run_scheduled().await {
                Ok(()) if self.cancel.is_cancelled() => return,
                Ok(()) => self.metrics.inc_extractor_run_for(name, "success"),
                Err(e) => {
                    self.metrics.inc_extractor_run_for(name, "error");
                    error!(name = %name, error = %e, "Scheduled extraction failed");
                }
            }
        }
    }

    /// Run the container again each time it ends, until told to stop or out of
    /// restart attempts.
    async fn keep_running(&self) {
        let name = &self.config.name;
        let mut restarts = Restarts::new(
            self.config.max_restart_backoff_secs,
            self.config.stable_after_secs,
        );
        let mut attempt = 0u32;
        while !self.cancel.is_cancelled() {
            let start = std::time::Instant::now();

            match self.run_continuous().await {
                Ok(()) => {
                    self.metrics.inc_extractor_run_for(name, "success");
                    info!(name = %name, "Continuous extractor exited normally");
                }
                Err(e) => {
                    self.metrics.inc_extractor_run_for(name, "error");
                    error!(name = %name, error = %e, attempt, "Continuous extractor failed");
                }
            }
            if self.cancel.is_cancelled() {
                return;
            }

            let backoff;
            (attempt, backoff) = restarts.next(start.elapsed());

            // Check restart limit (0 = unlimited)
            if self.config.max_restart_attempts > 0 && attempt > self.config.max_restart_attempts {
                error!(
                    name = %name,
                    attempts = attempt,
                    "Restart attempts exhausted, stopping container extractor"
                );
                self.metrics.inc_extractor_restart_exhausted();
                return;
            }

            info!(
                name = %name,
                backoff_secs = backoff.as_secs(),
                attempt,
                "Restarting container after backoff"
            );

            tokio::select! {
                biased;
                () = self.cancel.cancelled() => return,
                () = tokio::time::sleep(backoff) => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn test_container_name() {
        let config = ContainerExtractorConfig {
            name: "my-tool".to_string(),
            image: "alpine:latest".to_string(),
            ..default_container_config()
        };
        let metrics = Arc::new(Metrics::new());
        let shutdown = CancellationToken::new();
        let pipeline_config = crate::config::Config::default();
        let shared = crate::config::SharedConfig::new(pipeline_config);
        let state = Arc::new(PipelineState::for_tests(shared, metrics.clone(), None));
        let ext = ContainerExtractor::new(config, state, metrics, shutdown);
        assert_eq!(ext.container_name(), "dfe-fetcher-my-tool");
    }

    #[test]
    fn test_build_run_args_basic() {
        let config = ContainerExtractorConfig {
            name: "test".to_string(),
            image: "alpine:latest".to_string(),
            command: Some(vec!["echo".to_string(), "hello".to_string()]),
            ..default_container_config()
        };
        let metrics = Arc::new(Metrics::new());
        let shutdown = CancellationToken::new();
        let pipeline_config = crate::config::Config::default();
        let shared = crate::config::SharedConfig::new(pipeline_config);
        let state = Arc::new(PipelineState::for_tests(shared, metrics.clone(), None));
        let ext = ContainerExtractor::new(config, state, metrics, shutdown);
        let args = ext.build_run_args();

        assert!(args.contains(&"run".to_string()));
        assert!(args.contains(&"--rm".to_string()));
        assert!(args.contains(&"alpine:latest".to_string()));
        assert!(args.contains(&"echo".to_string()));
        assert!(args.contains(&"hello".to_string()));
        assert!(args.contains(&"managed-by=dfe-fetcher".to_string()));
    }

    #[test]
    fn test_build_run_args_with_resources() {
        let config = ContainerExtractorConfig {
            name: "test".to_string(),
            image: "alpine:latest".to_string(),
            memory_limit: Some("512m".to_string()),
            cpu_limit: Some(1.5),
            network: Some("dfe-net".to_string()),
            ..default_container_config()
        };
        let metrics = Arc::new(Metrics::new());
        let shutdown = CancellationToken::new();
        let pipeline_config = crate::config::Config::default();
        let shared = crate::config::SharedConfig::new(pipeline_config);
        let state = Arc::new(PipelineState::for_tests(shared, metrics.clone(), None));
        let ext = ContainerExtractor::new(config, state, metrics, shutdown);
        let args = ext.build_run_args();

        assert!(args.contains(&"--memory".to_string()));
        assert!(args.contains(&"512m".to_string()));
        assert!(args.contains(&"--cpus".to_string()));
        assert!(args.contains(&"1.5".to_string()));
        assert!(args.contains(&"--network".to_string()));
        assert!(args.contains(&"dfe-net".to_string()));
    }

    /// The run arguments name each container variable and carry no value, so
    /// nothing configured under `env` reaches the host's process table.
    #[test]
    fn run_args_name_each_variable_and_carry_no_value() {
        let config = ContainerExtractorConfig {
            name: "test".to_string(),
            image: "alpine:latest".to_string(),
            env: BTreeMap::from([
                ("API_TOKEN".to_string(), "literal-secret".to_string()),
                (
                    "DB_PASSWORD".to_string(),
                    "vault:kv/data/db:password".to_string(),
                ),
            ]),
            ..default_container_config()
        };
        let (_, metrics) = extractor_over(None, CancellationToken::new());
        let state = Arc::new(PipelineState::for_tests(
            crate::config::SharedConfig::new(crate::config::Config::default()),
            Arc::clone(&metrics),
            None,
        ));
        let ext = ContainerExtractor::new(config, state, metrics, CancellationToken::new());
        let args = ext.build_run_args();

        for key in ["API_TOKEN", "DB_PASSWORD"] {
            let at = args
                .iter()
                .position(|a| a == key)
                .unwrap_or_else(|| panic!("{key} is named: {args:?}"));
            assert_eq!(args[at - 1], "--env", "{args:?}");
        }
        for arg in &args {
            assert!(
                !arg.contains("literal-secret")
                    && !arg.contains("vault:")
                    && !arg.starts_with("API_TOKEN=")
                    && !arg.starts_with("DB_PASSWORD="),
                "a value reached the argument list: {arg}"
            );
        }
    }

    /// A launched container gets each variable's resolved value through the
    /// runtime's environment: the stand-in runtime echoes the value it was
    /// handed and its own argument list, and only the variable's name is in
    /// the arguments.
    #[tokio::test]
    #[allow(unsafe_code)]
    async fn a_launched_container_gets_resolved_values_through_the_environment() {
        // SAFETY: test-only; a variable name no other test sets.
        unsafe { std::env::set_var("DFE_FETCHER_TEST_CONTAINER_TOKEN", "s3cret") };
        let output = Arc::new(
            scalo::transport::MemoryTransport::new(&scalo::transport::MemoryConfig::default())
                .expect("memory transport"),
        );
        let metrics = Arc::new(Metrics::new());
        let state = Arc::new(PipelineState::for_tests(
            crate::config::SharedConfig::new(crate::config::Config::default()),
            Arc::clone(&metrics),
            Some(crate::output::OutputManager::memory(Arc::clone(&output))),
        ));
        let dir = tempfile::tempdir().expect("tempdir");
        let runtime = crate::extractor::fake_runtime::write(
            dir.path(),
            "case \"$1\" in\n  run) printf '{\"token\":\"%s\",\"argv\":\"%s\"}\\n' \"$API_TOKEN\" \"$*\" ;;\nesac\n",
        );
        let config = ContainerExtractorConfig {
            name: "envy".to_string(),
            image: "unused".to_string(),
            runtime: Some(runtime),
            pull_policy: PullPolicy::Never,
            timeout_secs: Some(10),
            env: BTreeMap::from([(
                "API_TOKEN".to_string(),
                "env:DFE_FETCHER_TEST_CONTAINER_TOKEN".to_string(),
            )]),
            ..default_container_config()
        };
        let ext = ContainerExtractor::new(config, state, metrics, CancellationToken::new());

        let run = ext.run_scheduled().await;
        unsafe { std::env::remove_var("DFE_FETCHER_TEST_CONTAINER_TOKEN") };
        run.expect("the run completes");

        let batch = scalo::transport::TransportReceiver::recv(&*output, 10)
            .await
            .expect("recv");
        assert_eq!(batch.records.len(), 1);
        let row: serde_json::Value =
            serde_json::from_slice(&batch.records[0].payload).expect("json");
        assert_eq!(
            row["token"], "s3cret",
            "the value is resolved and in the environment"
        );
        let argv = row["argv"].as_str().expect("argv");
        assert!(argv.contains("--env API_TOKEN "), "{argv}");
        assert!(
            !argv.contains("s3cret") && !argv.contains("env:"),
            "neither the value nor its spec is in the argument list: {argv}"
        );
    }

    /// A variable whose spec does not resolve fails the launch, naming the
    /// variable, before any container is started.
    #[tokio::test]
    async fn an_unresolvable_container_variable_fails_the_launch() {
        let dir = tempfile::tempdir().expect("tempdir");
        let started = dir.path().join("started");
        let runtime = crate::extractor::fake_runtime::write(
            dir.path(),
            &format!(
                "case \"$1\" in\n  run) touch '{}' ;;\nesac\n",
                started.display()
            ),
        );
        let (_, metrics) = extractor_over(None, CancellationToken::new());
        let state = Arc::new(PipelineState::for_tests(
            crate::config::SharedConfig::new(crate::config::Config::default()),
            Arc::clone(&metrics),
            None,
        ));
        let config = ContainerExtractorConfig {
            name: "unresolved".to_string(),
            image: "unused".to_string(),
            runtime: Some(runtime),
            pull_policy: PullPolicy::Never,
            env: BTreeMap::from([(
                "API_TOKEN".to_string(),
                "env:DFE_FETCHER_TEST_CONTAINER_TOKEN_NEVER_SET".to_string(),
            )]),
            ..default_container_config()
        };
        let ext = ContainerExtractor::new(config, state, metrics, CancellationToken::new());

        let err = ext.run_scheduled().await.expect_err("the launch fails");

        assert!(matches!(err, Error::Credential(_)), "{err:?}");
        assert!(err.to_string().contains("API_TOKEN"), "{err}");
        assert!(!started.exists(), "no container was started");
    }

    /// An extractor of `config` over a pipeline whose only output is `output`
    /// (or none), run under the script `runtime` in `dir`.
    fn extractor_under(
        dir: &std::path::Path,
        runtime: &str,
        output: Option<&Arc<scalo::transport::MemoryTransport>>,
        cancel: CancellationToken,
        config: ContainerExtractorConfig,
    ) -> ContainerExtractor {
        let metrics = Arc::new(Metrics::new());
        let state = Arc::new(PipelineState::for_tests(
            crate::config::SharedConfig::new(crate::config::Config::default()),
            Arc::clone(&metrics),
            output.map(|o| crate::output::OutputManager::memory(Arc::clone(o))),
        ));
        let config = ContainerExtractorConfig {
            name: "tool".to_string(),
            image: "unused".to_string(),
            runtime: Some(crate::extractor::fake_runtime::write(
                dir,
                &format!("cd '{}'\n{runtime}", dir.display()),
            )),
            pull_policy: PullPolicy::Never,
            ..config
        };
        ContainerExtractor::new(config, state, metrics, cancel)
    }

    /// Wait up to 10 s for `path` to exist.
    async fn appears(path: &std::path::Path) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !path.exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{} does not appear", path.display()));
    }

    /// A container told to stop is stopped until it has gone, though the first
    /// stop finds nothing: the runtime had not created it yet.
    #[tokio::test]
    async fn a_container_is_stopped_again_until_it_has_gone() {
        let runtime = r#"case "$1" in
  run) echo $$ > pid; exec sleep 3600 ;;
  stop) if [ -f missed ]; then kill "$(cat pid)"; else touch missed; fi ;;
esac
"#;
        for (mode, communication) in [
            (ContainerMode::Scheduled, Communication::Http),
            (ContainerMode::Scheduled, Communication::Stdout),
            (ContainerMode::Continuous, Communication::Http),
            (ContainerMode::Continuous, Communication::Stdout),
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let cancel = CancellationToken::new();
            let config = ContainerExtractorConfig {
                mode,
                communication,
                ..default_container_config()
            };
            let ext = extractor_under(dir.path(), runtime, None, cancel.clone(), config);
            let run = async {
                match mode {
                    ContainerMode::Scheduled => ext.run_scheduled().await,
                    ContainerMode::Continuous => ext.run_continuous().await,
                }
            };
            let stop = async {
                appears(&dir.path().join("pid")).await;
                cancel.cancel();
            };

            let both = Box::pin(async { tokio::join!(run, stop) });
            let (ended, ()) = tokio::time::timeout(Duration::from_secs(20), both)
                .await
                .unwrap_or_else(|_| panic!("{mode:?} {communication:?}: the run never ends"));

            ended.unwrap_or_else(|e| panic!("{mode:?} {communication:?}: {e}"));
        }
    }

    /// A run that times out or is told to stop ends with its client gone,
    /// whether the runtime creates the container late, never kills it, is told
    /// to stop it meanwhile, or has a client that hangs on after the stop. Only
    /// giving up on the runtime warns that the container may be left.
    #[tokio::test]
    async fn a_run_ends_however_late_or_deaf_the_runtime_is() {
        let late = r#"case "$1" in
  run) echo $$ > pid; (sleep 3; touch left) & exec sleep 3600 ;;
  kill) mv left removed 2>/dev/null && kill -9 "$(cat pid)" ;;
esac
"#;
        let deaf = r#"case "$1" in
  run) echo $$ > pid; exec sleep 3600 ;;
  kill) touch asked; exit 1 ;;
  stop) kill "$(cat pid)" ;;
esac
"#;
        let hung = r#"case "$1" in
  run) echo $$ > pid; touch asked; exec sleep 3600 ;;
esac
"#;
        let short = Duration::from_secs(2);
        for (case, mode, runtime, kill_limit, stopped, warnings) in [
            (
                "created late",
                ContainerMode::Scheduled,
                late,
                KILL_LIMIT,
                false,
                1,
            ),
            (
                "never killed",
                ContainerMode::Scheduled,
                deaf,
                short,
                false,
                2,
            ),
            (
                "told to stop",
                ContainerMode::Scheduled,
                deaf,
                KILL_LIMIT,
                true,
                1,
            ),
            (
                "replaced, client hung",
                ContainerMode::Continuous,
                hung,
                short,
                true,
                1,
            ),
        ] {
            for communication in [Communication::Http, Communication::Stdout] {
                let recorder = crate::metrics::recorded::Recorder::new();
                let _recording = recorder.install();
                let warned = crate::logged::Events::at(
                    tracing::Level::WARN,
                    "dfe_fetcher::extractor::container",
                );
                let _guard = tracing::subscriber::set_default(warned.clone());
                let dir = tempfile::tempdir().expect("tempdir");
                let cancel = CancellationToken::new();
                let config = ContainerExtractorConfig {
                    mode,
                    timeout_secs: Some(1),
                    communication,
                    ..default_container_config()
                };
                let mut ext = extractor_under(dir.path(), runtime, None, cancel.clone(), config);
                ext.kill_limit = kill_limit;
                let run = async {
                    match mode {
                        ContainerMode::Scheduled => ext.run_scheduled().await,
                        ContainerMode::Continuous => ext.run_continuous().await,
                    }
                };
                let stop = async {
                    if stopped {
                        appears(&dir.path().join("asked")).await;
                        cancel.cancel();
                    }
                };

                let both = Box::pin(async { tokio::join!(run, stop) });
                let (ended, ()) = tokio::time::timeout(Duration::from_secs(10), both)
                    .await
                    .unwrap_or_else(|_| panic!("{case}, {communication:?}: the run never ends"));

                let error = ended.err().map(|e| e.to_string()).unwrap_or_default();
                let scheduled = mode == ContainerMode::Scheduled;
                assert_eq!(error.contains("timed out"), scheduled, "{case}: {error}");
                assert_eq!(warned.count(), warnings, "{case}, {communication:?}");
                assert_eq!(
                    recorder.counter("dfe_fetcher_extractor_forced_kills_total", &[]),
                    (kill_limit == short).then_some(1),
                    "{case}, {communication:?}"
                );
                let pid = std::fs::read_to_string(dir.path().join("pid")).expect("pid");
                let client = std::path::Path::new("/proc").join(pid.trim());
                assert!(!client.exists(), "{case}, {communication:?}: client left");
                assert_eq!(
                    dir.path().join("removed").exists(),
                    runtime == late,
                    "{case}, {communication:?}: a container created late is removed"
                );
            }
        }
    }

    /// A run that times out while the outputs are down keeps its client until
    /// it has passed on what the container wrote.
    #[tokio::test]
    async fn a_timed_out_client_outlives_an_output_outage() {
        use scalo::transport::{MemoryConfig, MemoryTransport, TransportReceiver, TransportSender};

        let recorder = crate::metrics::recorded::Recorder::new();
        let _recording = recorder.install();
        let runtime = r#"case "$1" in
  run) echo '{"n":1}'; while [ ! -e killed ]; do sleep 0.1; done; sleep 1; echo '{"n":2}'; touch wrote ;;
  kill) touch killed ;;
esac
"#;
        let output = Arc::new(
            MemoryTransport::new(&MemoryConfig {
                buffer_size: 1,
                ..MemoryConfig::default()
            })
            .expect("memory transport"),
        );
        // The one slot taken: every send is backpressured until it is read.
        assert!(matches!(
            TransportSender::send(&*output, "filler", Bytes::from_static(b"{}")).await,
            scalo::transport::SendResult::Ok
        ));
        let dir = tempfile::tempdir().expect("tempdir");
        let config = ContainerExtractorConfig {
            mode: ContainerMode::Scheduled,
            timeout_secs: Some(1),
            communication: Communication::Stdout,
            ..default_container_config()
        };
        let cancel = CancellationToken::new();
        let mut ext = extractor_under(dir.path(), runtime, Some(&output), cancel, config);
        ext.stop_grace = Duration::from_millis(200);

        let read = async {
            appears(&dir.path().join("wrote")).await;
            let mut rows = Vec::new();
            while rows.len() < 3 {
                for record in output.recv(1).await.expect("recv").records {
                    let row: serde_json::Value =
                        serde_json::from_slice(&record.payload).expect("json");
                    rows.push(row["n"].as_u64());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            rows
        };
        let both = Box::pin(async { tokio::join!(ext.run_scheduled(), read) });
        let (ended, rows) = tokio::time::timeout(Duration::from_secs(30), both)
            .await
            .expect("both lines are delivered");
        let error = ended.expect_err("timed out").to_string();
        assert!(error.contains("timed out"), "{error}");
        assert_eq!(rows, [None, Some(1), Some(2)]);
        assert_eq!(
            recorder.counter("dfe_fetcher_extractor_forced_kills_total", &[]),
            None
        );
    }

    /// A run counts as an error when the container, or the runtime itself on a
    /// bad mount or a missing command, exits non-zero.
    #[tokio::test]
    async fn a_run_that_exits_non_zero_is_an_error() {
        for (exit, failed) in [
            ("0", false),
            ("1", true),
            ("125 # a bad mount", true),
            ("127 # a missing command", true),
        ] {
            for communication in [Communication::Http, Communication::Stdout] {
                let recorder = crate::metrics::recorded::Recorder::new();
                let _recording = recorder.install();
                let dir = tempfile::tempdir().expect("tempdir");
                let config = ContainerExtractorConfig {
                    mode: ContainerMode::Continuous,
                    communication,
                    max_restart_attempts: 1,
                    max_restart_backoff_secs: 0,
                    ..default_container_config()
                };
                let ext = extractor_under(
                    dir.path(),
                    &format!("[ \"$1\" != run ] || exit {exit}\n"),
                    None,
                    CancellationToken::new(),
                    config,
                );

                assert_eq!(ext.run_scheduled().await.is_err(), failed, "exit {exit}");
                ext.keep_running().await;

                let status = if failed { "error" } else { "success" };
                assert_eq!(
                    recorder.counter("dfe_fetcher_extractor_runs_total", &[("status", status)]),
                    Some(2),
                    "exit {exit}: the run and its one restart"
                );
            }
        }
    }

    /// A container left under the extractor's name is removed only when it has
    /// the fetcher's label, and any other one fails the run and is left alone.
    #[tokio::test]
    async fn a_leftover_container_is_removed_only_with_our_label() {
        for (label, ours) in [("dfe-fetcher", true), ("compose", false)] {
            let dir = tempfile::tempdir().expect("tempdir");
            let leftover = dir.path().join("left.dfe-fetcher-tool");
            std::fs::write(&leftover, format!("{label}\n")).expect("write the label");
            let ext = extractor_under(
                dir.path(),
                "[ \"$1\" != run ] || touch ran\n",
                None,
                CancellationToken::new(),
                default_container_config(),
            );

            assert_eq!(ext.run_scheduled().await.is_ok(), ours, "label {label}");

            assert_eq!(leftover.exists(), !ours, "label {label}");
            assert_eq!(dir.path().join("ran").exists(), ours, "label {label}");
        }
    }

    /// A stdout line within the bound.
    fn whole(text: &str) -> Line {
        Line::Whole(Bytes::copy_from_slice(text.as_bytes()))
    }

    /// An extractor over a pipeline whose only output is `output` (or none).
    fn extractor_over(
        output: Option<&Arc<scalo::transport::MemoryTransport>>,
        shutdown: CancellationToken,
    ) -> (ContainerExtractor, Arc<Metrics>) {
        let metrics = Arc::new(Metrics::new());
        let state = Arc::new(PipelineState::for_tests(
            crate::config::SharedConfig::new(crate::config::Config::default()),
            Arc::clone(&metrics),
            output.map(|o| crate::output::OutputManager::memory(Arc::clone(o))),
        ));
        let config = ContainerExtractorConfig {
            name: "pump".to_string(),
            image: "unused".to_string(),
            // `true stop ...` exits 0, so no container runtime is touched.
            runtime: Some("true".to_string()),
            ..default_container_config()
        };
        (
            ContainerExtractor::new(config, state, Arc::clone(&metrics), shutdown),
            metrics,
        )
    }

    /// An output outage loses no line: the line is held, the container's
    /// stdout is not read meanwhile, and the line is delivered once the
    /// output takes records again.
    #[tokio::test(start_paused = true)]
    async fn a_line_is_held_through_an_output_outage_not_dropped() {
        use scalo::transport::{MemoryConfig, MemoryTransport, TransportReceiver, TransportSender};

        let recorder = crate::metrics::recorded::Recorder::new();
        let _recording = recorder.install();

        let output = Arc::new(
            MemoryTransport::new(&MemoryConfig {
                buffer_size: 1,
                ..MemoryConfig::default()
            })
            .expect("memory transport"),
        );
        // The one slot taken: every send is backpressured until it is read.
        assert!(matches!(
            TransportSender::send(&*output, "filler", Bytes::from_static(b"{}")).await,
            scalo::transport::SendResult::Ok
        ));
        // Told to stop, as a reload that replaces the extractor does.
        let replaced = CancellationToken::new();
        replaced.cancel();
        let (ext, _metrics) = extractor_over(Some(&output), replaced.clone());
        let ext = Arc::new(ext);
        let held = tokio::spawn({
            let ext = Arc::clone(&ext);
            async move { ext.deliver_counted(&whole(r#"{"n":1}"#)).await }
        });

        tokio::time::sleep(Duration::from_secs(30)).await;
        assert!(!held.is_finished(), "still held 30 s into the outage");
        assert_eq!(
            recorder.counter("dfe_fetcher_extractor_records_failed_total", &[]),
            None,
            "nothing dropped"
        );

        let filler = output.recv(1).await.expect("recv");
        assert_eq!(filler.records.len(), 1, "the outage ends");
        assert!(
            held.await.expect("joined"),
            "delivered once the output takes records again"
        );
        let batch = output.recv(10).await.expect("recv");
        assert_eq!(batch.records.len(), 1);
        let row: serde_json::Value =
            serde_json::from_slice(&batch.records[0].payload).expect("json");
        assert_eq!(row["n"], 1);

        // A send that fails outright is held too, until the process shuts down.
        scalo::transport::TransportBase::close(&*output)
            .await
            .expect("close");
        let failing = tokio::spawn({
            let ext = Arc::clone(&ext);
            async move { ext.deliver_counted(&whole(r#"{"n":2}"#)).await }
        });
        tokio::time::sleep(Duration::from_secs(300)).await;
        assert!(!failing.is_finished(), "held while the process lives");
        assert_eq!(
            recorder.counter("dfe_fetcher_extractor_records_failed_total", &[]),
            None
        );
        ext.sink.state().shutdown().cancel();
        assert!(!failing.await.expect("joined"));
        assert_eq!(
            recorder.counter("dfe_fetcher_extractor_records_failed_total", &[]),
            Some(1),
            "dropped at shutdown, and counted"
        );
    }

    /// A line the outputs refuse cannot be read again from the pipe: it is
    /// counted dropped and never counted received.
    #[tokio::test]
    async fn an_undelivered_line_is_counted_dropped_not_received() {
        let recorder = crate::metrics::recorded::Recorder::new();
        let _recording = recorder.install();
        let (ext, _metrics) = extractor_over(None, CancellationToken::new());

        assert!(!ext.deliver_counted(&whole(r#"{"event":"x"}"#)).await);
        assert!(
            !ext.deliver_counted(&whole("   ")).await,
            "a blank line is skipped"
        );

        assert_eq!(
            recorder.counters(&[
                ("dfe_fetcher_extractor_records_failed_total", &[]),
                ("dfe_fetcher_extractor_records_total", &[]),
            ]),
            [Some(1), None],
            "counted dropped, never received"
        );
    }

    /// At shutdown the pipe is read to its end, so what the tool writes on
    /// the way out is delivered, not left in the pipe.
    #[tokio::test]
    async fn shutdown_delivers_what_the_container_still_writes() {
        let recorder = crate::metrics::recorded::Recorder::new();
        let _recording = recorder.install();
        let output = Arc::new(
            scalo::transport::MemoryTransport::new(&scalo::transport::MemoryConfig::default())
                .expect("memory transport"),
        );
        let shutdown = CancellationToken::new();
        let (ext, _metrics) = extractor_over(Some(&output), shutdown.clone());

        let mut child = Command::new("sh")
            .args([
                "-c",
                r#"echo '{"n":1}'; sleep 1; echo '{"n":2}'; echo '{"n":3}'"#,
            ])
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("sh");
        let stdout = child.stdout.take().expect("stdout");
        shutdown.cancel();

        let pumped = tokio::time::timeout(
            Duration::from_secs(10),
            ext.pump_stdout(stdout, &mut child, None),
        )
        .await
        .expect("the pipe closes");
        let _ = child.wait().await;

        assert_eq!(
            pumped,
            Pumped {
                delivered: 3,
                timed_out: false
            },
            "every line written after the shutdown too"
        );
        assert_eq!(
            recorder.counter("dfe_fetcher_extractor_records_failed_total", &[]),
            None
        );
        let batch = scalo::transport::TransportReceiver::recv(&*output, 10)
            .await
            .expect("recv");
        assert_eq!(batch.records.len(), 3);
    }

    /// A stdout line longer than `oversize.max_record_bytes` is refused and
    /// counted dropped without being held whole, and the pump reads on: the
    /// line after it is delivered.
    #[tokio::test]
    async fn a_stdout_line_past_max_record_bytes_is_refused_and_the_pump_reads_on() {
        let recorder = crate::metrics::recorded::Recorder::new();
        let _recording = recorder.install();
        let output = Arc::new(
            scalo::transport::MemoryTransport::new(&scalo::transport::MemoryConfig::default())
                .expect("memory transport"),
        );
        let mut pipeline_config = crate::config::Config::default();
        pipeline_config.oversize.max_record_bytes = 64;
        let metrics = Arc::new(Metrics::new());
        let state = Arc::new(PipelineState::for_tests(
            crate::config::SharedConfig::new(pipeline_config),
            Arc::clone(&metrics),
            Some(crate::output::OutputManager::memory(Arc::clone(&output))),
        ));
        let config = ContainerExtractorConfig {
            name: "long".to_string(),
            image: "unused".to_string(),
            runtime: Some("true".to_string()),
            ..default_container_config()
        };
        let ext = ContainerExtractor::new(
            config,
            state,
            Arc::clone(&metrics),
            CancellationToken::new(),
        );
        let mut child = Command::new("sh")
            .args([
                "-c",
                r#"printf '{"blob":"'; head -c 200000 /dev/zero | tr '\0' x; printf '"}\n{"n":2}\n'"#,
            ])
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("sh");
        let stdout = child.stdout.take().expect("stdout");

        let pumped = ext.pump_stdout(stdout, &mut child, None).await;
        let _ = child.wait().await;

        assert_eq!(pumped.delivered, 1, "only the line within the bound");
        assert_eq!(
            recorder.counter("dfe_fetcher_extractor_records_failed_total", &[]),
            Some(1),
            "the long line, counted"
        );
        let batch = scalo::transport::TransportReceiver::recv(&*output, 10)
            .await
            .expect("recv");
        assert_eq!(batch.records.len(), 1);
        let row: serde_json::Value =
            serde_json::from_slice(&batch.records[0].payload).expect("json");
        assert_eq!(row["n"], 2);
    }

    /// A container posting to the ingest listener has nobody reading its
    /// stdout, so stdout is not piped: a tool that writes more than a pipe
    /// holds still runs to its exit instead of blocking on the write.
    #[tokio::test]
    async fn an_http_container_writing_to_stdout_is_not_blocked_on_the_pipe() {
        let dir = tempfile::tempdir().expect("tempdir");
        let runtime = crate::extractor::fake_runtime::write(
            dir.path(),
            "case \"$1\" in\n  run) dd if=/dev/zero bs=65536 count=256 2>/dev/null ;;\nesac\n",
        );
        let (_, metrics) = extractor_over(None, CancellationToken::new());
        let state = Arc::new(PipelineState::for_tests(
            crate::config::SharedConfig::new(crate::config::Config::default()),
            Arc::clone(&metrics),
            None,
        ));
        let config = ContainerExtractorConfig {
            name: "chatty".to_string(),
            image: "unused".to_string(),
            runtime: Some(runtime),
            pull_policy: PullPolicy::Never,
            communication: Communication::Http,
            timeout_secs: Some(3),
            ..default_container_config()
        };
        let ext = ContainerExtractor::new(config, state, metrics, CancellationToken::new());

        ext.run_scheduled()
            .await
            .expect("the run exits before its timeout");
    }

    /// A scheduled container that keeps stdout open is killed at its timeout,
    /// even while an output outage holds the line it wrote. The run fails as
    /// timed out, and the line is delivered once the output takes it.
    #[tokio::test]
    async fn a_scheduled_container_holding_stdout_open_is_killed_at_its_timeout() {
        use scalo::transport::{MemoryConfig, MemoryTransport, TransportReceiver, TransportSender};

        for stalled in [false, true] {
            let output = Arc::new(
                MemoryTransport::new(&MemoryConfig {
                    buffer_size: 1,
                    ..MemoryConfig::default()
                })
                .expect("memory transport"),
            );
            if stalled {
                TransportSender::send(&*output, "filler", Bytes::from_static(b"{}")).await;
            }
            let dir = tempfile::tempdir().expect("tempdir");
            let config = ContainerExtractorConfig {
                timeout_secs: Some(1),
                ..default_container_config()
            };
            let ext = extractor_under(
                dir.path(),
                "case \"$1\" in\n  run) echo '{\"n\":1}'; exec sleep 30 ;;\n  kill) echo \"$2\" > killed ;;\nesac\n",
                Some(&output),
                CancellationToken::new(),
                config,
            );
            let started = std::time::Instant::now();
            let recover = async {
                appears(&dir.path().join("killed")).await;
                if stalled {
                    output.recv(1).await.expect("recv");
                }
            };

            let both = async { tokio::join!(ext.run_scheduled(), recover) };
            let (run, ()) = tokio::time::timeout(Duration::from_secs(15), both)
                .await
                .expect("the run ends at its timeout, not when stdout closes");

            let err = run.expect_err("a timed-out run fails");
            assert!(err.to_string().contains("timed out"), "{err}");
            assert!(started.elapsed() >= Duration::from_secs(1));
            assert_eq!(
                std::fs::read_to_string(dir.path().join("killed"))
                    .expect("the container was killed")
                    .trim(),
                "dfe-fetcher-tool"
            );
            let batch = output.recv(10).await.expect("recv");
            assert_eq!(batch.records.len(), 1, "the line written before the kill");
        }
    }

    fn default_container_config() -> ContainerExtractorConfig {
        ContainerExtractorConfig {
            name: String::new(),
            image: String::new(),
            runtime: None,
            mode: ContainerMode::Scheduled,
            communication: Communication::Stdout,
            topic: "test".to_string(),
            interval_secs: None,
            env: BTreeMap::new(),
            volumes: vec![],
            network: None,
            memory_limit: None,
            cpu_limit: None,
            command: None,
            timeout_secs: None,
            pull_policy: PullPolicy::IfNotPresent,
            max_restart_attempts: 0,
            max_restart_backoff_secs: 60,
            stable_after_secs: 300,
        }
    }
}

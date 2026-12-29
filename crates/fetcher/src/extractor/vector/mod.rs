// Project:   dfe-fetcher
// File:      crates/fetcher/src/extractor/vector/mod.rs
// Purpose:   Vector.dev integration for data extraction
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Vector.dev extractor integration.
//!
//! Runs Vector instances as data extractors, receiving data via the native
//! Vector gRPC sink protocol (supported in scalo).
//!
//! ## Architecture
//!
//! Uses scalo's `GrpcTransport` with `vector_compat` enabled to accept
//! Vector's native `PushEvents` gRPC protocol. This allows any Vector instance
//! configured with a `vector` sink to push data directly to the fetcher.
//!
//! ## Acknowledgements
//!
//! The receiver is built armed, so with `acknowledgements.enabled` (the
//! default) a push is answered only once its events are emitted: `OK` when
//! the outputs took them or the DLQ confirmed them, `UNAVAILABLE` otherwise,
//! which Vector's sink retries. When told to stop, by shutdown or by a reload
//! that rebuilds the extractor, a listener closes at once and its receiver
//! delivers what it has queued. While the fetcher's memory-pressure latch
//! holds, pushes are refused `UNAVAILABLE`.
//!
//! ## Topics
//!
//! A Vector push names no instance, so the listener it arrives on says which
//! instance sent it. The shared `grpc_bind_address` carries at most one
//! instance (its pushes land on that instance's topic, or on `vector` when no
//! instance shares it), and every other instance names its own
//! `grpc_bind_address`.
//!
//! ## Modes
//!
//! 1. **Container mode** -- Vector runs as a managed container. Data flows:
//!    external source -> Vector -> gRPC -> fetcher. An inline `vector_config`
//!    is written to a file in a private temporary directory, mounted read-only
//!    and removed at stop. A `vector_config_path` is mounted read-only under
//!    its own file name. Vector is started with `--config` naming each file,
//!    and picks each one's format from its extension. An instance runs its own
//!    `image`, else `extractors.vector.image`, and is refused when neither is
//!    set. Either is pinned by digest. The container's stderr is forwarded to
//!    the fetcher's log at the level Vector gave each line. A container that
//!    cannot start or that exits is run again on the container extractor's
//!    backoff.
//!
//! 2. **Sidecar mode** -- Vector runs alongside the fetcher (e.g., in same pod),
//!    connecting to the fetcher's gRPC endpoint.
//!
//! ## Configuration
//!
//! ```yaml
//! extractors:
//!   vector:
//!     enabled: true
//!     grpc_bind_address: "0.0.0.0:6000"
//!     image: timberio/vector:<tag>@sha256:<digest>
//!     instances:
//!       - name: syslog-collector
//!         mode: container
//!         vector_config: |
//!           [sources.syslog]
//!           type = "syslog"
//!           address = "0.0.0.0:514"
//!           [sinks.dfe]
//!           type = "vector"
//!           inputs = ["syslog"]
//!           address = "host.docker.internal:6000"
//!         topic: syslog
//!       - name: firewall
//!         mode: sidecar
//!         grpc_bind_address: "127.0.0.1:6001"
//!         topic: firewall
//! ```

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use scalo::governor::UnifiedPressure;
use scalo::tls::ClientAuth;
use scalo::transport::ack::HOLD_RELEASE_MARGIN;
use scalo::transport::{
    DeliveryStatus, GrpcConfig, GrpcToken, GrpcTransport, SourceAck, TransportBase, TransportError,
    TransportReceiver, WorkBatch,
};
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{Level, debug, error, info, warn};

use crate::config::{
    VectorExtractorConfig, VectorInstance, VectorMode, default_restart_backoff_max,
    default_stable_after,
};
use crate::emit::EmitReport;
use crate::error::{Error, Result};
use crate::extractor::runtime::{self, Restarts};
use crate::extractor::{Arrival, ExtractorSink};
use crate::metrics::{ExtractorFailure, Metrics};
use crate::pipeline::PipelineState;

/// Most events one receive takes off the queue.
const RECV_MAX: usize = 100;

/// Where a managed instance's inline config is mounted inside its container.
const INLINE_CONFIG_DIR: &str = "/etc/vector/dfe-fetcher";

/// Where a managed instance's `vector_config_path` is mounted inside its
/// container, under the file's own name.
const MOUNTED_CONFIG_DIR: &str = "/etc/vector";

/// The file an inline config is written to in `dir`. Vector picks the format
/// from the file name: YAML and JSON configs parse to a YAML mapping, and a
/// TOML config's `[table]` lines do not.
fn inline_config_file(dir: &Path, index: usize, config: &str) -> PathBuf {
    let parsed = scalo::yaml::from_str::<serde_json::Value>(
        config,
        "inline vector config",
        scalo::yaml::Profile::Config,
    );
    let extension = match parsed {
        Ok(serde_json::Value::Object(_)) => "yaml",
        _ => "toml",
    };
    dir.join(format!("instance-{index}.{extension}"))
}

/// How long a stopped managed container has before it is killed: past the
/// grace `stop --time 10` gives it.
const KILL_AFTER: Duration = Duration::from_secs(12);

/// How long [`VectorManager::stop`] waits: the stop, then the kill, inside the
/// intake drain deadline.
const STOP_TIMEOUT: Duration = Duration::from_secs(18);

/// How long [`VectorManager::join`] waits.
const JOIN_TIMEOUT: Duration = Duration::from_secs(15);

/// Forward a managed instance's stderr to the fetcher's log until it closes,
/// then log how the runtime client exited, and return whether it succeeded.
///
/// Vector rate-limits its own logs, so each line is forwarded as it comes.
async fn forward_output(name: &str, mut child: Child) -> bool {
    if let Some(stderr) = child.stderr.take()
        && let Err(e) = runtime::stderr_lines(stderr, |line| log_vector_line(name, line)).await
    {
        warn!(name = %name, error = %e, "Reading the Vector container's output failed");
    }
    match child.wait().await {
        Ok(status) if status.success() => {
            info!(name = %name, "Vector container exited");
            true
        }
        Ok(status) => {
            warn!(name = %name, status = %status, "Vector container exited with a failure");
            false
        }
        Err(e) => {
            warn!(name = %name, error = %e, "Waiting on the Vector container failed");
            false
        }
    }
}

/// One managed instance's container, and what keeps it running.
struct ManagedContainer {
    /// The instance's name.
    name: String,
    /// The container's name.
    container: String,
    runtime: String,
    /// The runtime's whole `run` command line.
    args: Vec<String>,
    metrics: Arc<Metrics>,
    stopping: CancellationToken,
    /// [`KILL_AFTER`], or a test's shorter one.
    kill_after: Duration,
}

impl ManagedContainer {
    /// Run the container, once its name is free.
    async fn spawn(&self) -> Result<Child> {
        runtime::remove_leftover(&self.runtime, &self.container).await?;
        let child = Command::new(&self.runtime)
            .args(&self.args)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            // An aborted supervisor takes its client with it.
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| {
                Error::Source(format!(
                    "failed to spawn the Vector container '{}': {e}",
                    self.container
                ))
            })?;
        info!(name = %self.name, "Vector container started");
        Ok(child)
    }

    /// Keep the container running until told to stop: one that exits or can't
    /// start is run again on the container extractor's backoff.
    async fn supervise(self) {
        let mut restarts = Restarts::new(default_restart_backoff_max(), default_stable_after());
        loop {
            let started = std::time::Instant::now();
            let spawned = tokio::select! {
                biased;
                () = self.stopping.cancelled() => return,
                spawned = self.spawn() => spawned,
            };
            let succeeded = match spawned {
                Ok(child) => self.until_exit(child).await,
                Err(e) => {
                    error!(name = %self.name, error = %e, "Failed to start the Vector container");
                    false
                }
            };
            if self.stopping.is_cancelled() {
                return;
            }
            let status = if succeeded { "success" } else { "error" };
            self.metrics.inc_extractor_run_for(&self.name, status);
            let (attempt, backoff) = restarts.next(started.elapsed());
            info!(
                name = %self.name,
                backoff_secs = backoff.as_secs(),
                attempt,
                "Restarting the Vector container after backoff"
            );
            tokio::select! {
                biased;
                () = self.stopping.cancelled() => return,
                () = tokio::time::sleep(backoff) => {}
            }
        }
    }

    /// Forward the container's output until it exits, stopping and then killing
    /// it when told to stop, and return whether it succeeded.
    async fn until_exit(&self, child: Child) -> bool {
        let stop = async {
            self.stopping.cancelled().await;
            // A busy runtime can leave `stop` unanswered past the grace it gives.
            tokio::select! {
                never = runtime::keep_stopping(&self.runtime, &self.container) => never,
                () = async {
                    tokio::time::sleep(self.kill_after).await;
                    runtime::keep_killing(&self.runtime, &self.container).await;
                } => std::future::pending().await,
            }
        };
        tokio::select! {
            succeeded = forward_output(&self.name, child) => succeeded,
            never = stop => never,
        }
    }
}

/// Log one line of a managed instance's output at the level Vector gave it.
/// A line with no level comes from the runtime or a crash, so it warns.
fn log_vector_line(name: &str, line: &str) {
    let line = line.trim_end();
    if line.is_empty() {
        return;
    }
    match vector_line_level(line) {
        Some(Level::ERROR) => error!(name = %name, line = %line, "Vector instance output"),
        Some(Level::INFO) => info!(name = %name, line = %line, "Vector instance output"),
        Some(Level::DEBUG | Level::TRACE) => {
            debug!(name = %name, line = %line, "Vector instance output");
        }
        _ => warn!(name = %name, line = %line, "Vector instance output"),
    }
}

/// The level of a Vector text log line, `<timestamp>  <LEVEL> <target>: ...`.
fn vector_line_level(line: &str) -> Option<Level> {
    match line.split_whitespace().nth(1)? {
        "ERROR" => Some(Level::ERROR),
        "WARN" => Some(Level::WARN),
        "INFO" => Some(Level::INFO),
        "DEBUG" => Some(Level::DEBUG),
        "TRACE" => Some(Level::TRACE),
        _ => None,
    }
}

/// The DFE source name behind an output topic: the topic minus the suffix.
///
/// `_source` carries this value and dfe-loader picks the record's table from
/// it, so the suffix must come off with the same string the topic was built
/// from -- `Config::topic_suffix`, not `kafka.topic_suffix` alone.
fn source_from_topic<'a>(topic: &'a str, suffix: &str) -> &'a str {
    if suffix.is_empty() {
        return topic;
    }
    topic.strip_suffix(suffix).unwrap_or(topic)
}

/// Close `transport` once `shutdown` is cancelled, which frees its port
/// whatever its receiver is still delivering.
async fn close_on(transport: Arc<GrpcTransport>, shutdown: CancellationToken) {
    shutdown.cancelled().await;
    info!("Vector listener closing: refusing new pushes, delivering what is queued");
    if let Err(e) = transport.close().await {
        warn!(error = %e, "Error closing Vector transport");
    }
}

/// The receive loop: each block the gRPC server queued is emitted, then its
/// pushes are answered from the outcome.
struct VectorReceiver {
    sink: ExtractorSink,
    metrics: Arc<Metrics>,
    topic: String,
}

impl VectorReceiver {
    /// Deliver blocks until the transport is closed and everything it queued
    /// is delivered.
    async fn run(self, transport: Arc<GrpcTransport>) {
        loop {
            match transport.recv(RECV_MAX).await {
                Ok(batch) => self.deliver(&transport, batch).await,
                Err(TransportError::Closed) => break,
                Err(e) => {
                    warn!(error = %e, "Vector gRPC receive error");
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
            }
        }
        info!("Vector receiver drained");
    }

    /// Emit one received block and answer its pushes from the outcome.
    ///
    /// A held push waits no longer than its hold budget: the emit is given up
    /// just before it, so Vector hears `UNAVAILABLE` and retries before its
    /// own deadline.
    async fn deliver(&self, transport: &GrpcTransport, batch: WorkBatch<GrpcToken>) {
        if batch.records.is_empty() && batch.commit_tokens.is_empty() {
            return;
        }
        let count = batch.records.len() as u64;
        let deadline = transport.hold_deadline(&batch.commit_tokens);
        let ack = SourceAck::new(transport, batch.commit_tokens);
        let piece = ack.piece();

        let suffix = self.sink.state().topic_suffix();
        let source = source_from_topic(&self.topic, &suffix);
        // The listener alone decides the topic: a native push's key is not read.
        let arrivals = batch.records.into_iter().map(|record| Arrival {
            source,
            fetcher_source: "vector",
            topic: &self.topic,
            payload: record.payload,
        });
        let delivery = self.sink.deliver(arrivals);

        let emitted = match deadline {
            Some(deadline) => {
                let give_up = deadline
                    .checked_sub(HOLD_RELEASE_MARGIN)
                    .unwrap_or(deadline);
                tokio::time::timeout_at(give_up, delivery)
                    .await
                    .unwrap_or_else(|_| {
                        Err(Error::Backpressured(
                            "the push's hold budget ran out before its events were delivered"
                                .into(),
                        ))
                    })
            }
            None => delivery.await,
        };
        piece.report(status_of(&emitted));
        if let Err(e) = ack.release().await {
            warn!(error = %e, "Answering the Vector pushes failed, so Vector retries them");
        }

        match emitted {
            Ok(_) => {
                self.metrics.add_extractor_records(count);
                debug!(records = count, "Vector block delivered");
            }
            Err(e) => {
                // Held pushes are answered UNAVAILABLE and re-sent. With
                // acknowledgements off they were answered at enqueue and are lost.
                let held = transport.ack_control().is_some_and(|c| c.enabled());
                let outcome = if held {
                    ExtractorFailure::Retry
                } else {
                    ExtractorFailure::Dropped
                };
                self.metrics
                    .add_extractor_records_failed("vector", outcome, count);
                error!(
                    error = %e,
                    records = count,
                    outcome = outcome.as_str(),
                    "Failed to deliver a Vector block"
                );
            }
        }
    }
}

/// The delivery status a block's emit reports: records the DLQ confirmed, or
/// dropped as permanently refused with no DLQ, still release the push.
fn status_of(emitted: &Result<EmitReport>) -> DeliveryStatus {
    match emitted {
        Ok(report) if report.dead_lettered > 0 => DeliveryStatus::Rejected,
        Ok(report) if report.dropped > 0 => DeliveryStatus::Dropped,
        Ok(_) => DeliveryStatus::Delivered,
        Err(_) => DeliveryStatus::Errored,
    }
}

/// Vector extractor manager.
///
/// Manages a gRPC server that accepts Vector protocol events and delivers
/// them to the pipeline. Optionally manages container Vector instances.
pub struct VectorManager {
    config: VectorExtractorConfig,
    sink: ExtractorSink,
    metrics: Arc<Metrics>,
    shutdown: CancellationToken,
    /// The fetcher's memory-pressure latch, shed on by every listener.
    pressure: Option<Arc<UnifiedPressure>>,
    /// The container runtime managed instances run under.
    runtime: String,
    /// [`KILL_AFTER`], or a test's shorter one.
    kill_after: Duration,
    /// The private directory holding the managed instances' inline configs,
    /// removed at stop.
    config_dir: Mutex<Option<tempfile::TempDir>>,
    /// What closes each listener, for [`VectorManager::join`].
    listeners: Mutex<Vec<JoinHandle<()>>>,
    /// The managed instances' supervisors, for [`VectorManager::stop`].
    supervisors: Mutex<Vec<JoinHandle<()>>>,
    /// Tells every supervisor to stop its container for good.
    stopping: CancellationToken,
}

impl VectorManager {
    /// Create a new Vector manager.
    pub fn new(
        config: VectorExtractorConfig,
        pipeline: Arc<PipelineState>,
        metrics: Arc<Metrics>,
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            config,
            sink: ExtractorSink::new(pipeline, Arc::clone(&metrics)),
            metrics,
            stopping: shutdown.child_token(),
            shutdown,
            pressure: None,
            runtime: "docker".to_owned(),
            kill_after: KILL_AFTER,
            config_dir: Mutex::new(None),
            listeners: Mutex::new(Vec::new()),
            supervisors: Mutex::new(Vec::new()),
        }
    }

    /// Run managed instances under `runtime` instead of `docker`.
    #[cfg(test)]
    fn with_runtime(mut self, runtime: String) -> Self {
        self.runtime = runtime;
        self
    }

    /// Kill a managed container `kill_after` its stop.
    #[cfg(test)]
    fn with_kill_after(mut self, kill_after: Duration) -> Self {
        self.kill_after = kill_after;
        self
    }

    /// Refuse pushes with `UNAVAILABLE` while `pressure` holds, as the other
    /// push listeners do, so Vector backs off instead of filling memory.
    #[must_use]
    pub fn with_pressure(mut self, pressure: Option<Arc<UnifiedPressure>>) -> Self {
        self.pressure = pressure;
        self
    }

    /// Start the Vector gRPC listeners and managed instances, returning the
    /// address each listener bound, the shared one first (none when
    /// disabled).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] when more than one instance shares the
    /// shared listener or a container instance has no image, and
    /// [`Error::Source`] when an inline config cannot be written or a listener
    /// cannot bind. A container that cannot start is logged, counted and tried
    /// again on its backoff.
    pub async fn start(&self) -> Result<Vec<SocketAddr>> {
        if !self.config.enabled {
            return Ok(Vec::new());
        }
        let listeners = self.config.listeners()?;
        let images = self.container_images()?;
        // Written before anything binds, so a failed write leaves nothing
        // started, and a failed bind drops the directory with its files.
        let config_dir = self.write_inline_configs()?;

        info!(
            grpc_bind = %self.config.grpc_bind_address,
            listeners = listeners.len(),
            instances = self.config.instances.len(),
            acknowledgements = self.config.acknowledgements.enabled,
            "Starting Vector extractor manager"
        );

        // Every listener binds before any receive loop starts, so a bind
        // failure leaves nothing half-started.
        let mut transports = Vec::with_capacity(listeners.len());
        for listener in &listeners {
            transports.push(self.listen(&listener.bind_address).await?);
        }
        // Every listener is built from the one acknowledgements setting.
        if let Some(first) = transports.first() {
            self.sink
                .state()
                .publish_guarantee("vector", first.ack_control());
        }

        for (index, (instance, image)) in self.config.instances.iter().zip(images).enumerate() {
            if instance.mode == VectorMode::Container {
                let inline = config_dir.as_ref().and_then(|dir| {
                    instance
                        .vector_config
                        .as_deref()
                        .map(|config| inline_config_file(dir.path(), index, config))
                });
                self.start_vector_container(instance, image, inline.as_deref());
            }
        }
        *self.config_dir.lock() = config_dir;

        let suffix = self.sink.state().topic_suffix();
        let checks_clients = self
            .config
            .listen_tls
            .as_ref()
            .is_some_and(|tls| tls.client_auth == ClientAuth::Required);
        let mut addresses = Vec::with_capacity(transports.len());
        for (listener, transport) in listeners.iter().zip(transports) {
            let topic = format!("{}{suffix}", listener.topic);
            info!(
                address = %listener.bind_address,
                topic = %topic,
                "Vector gRPC listener serving"
            );
            if !checks_clients {
                warn!(
                    address = %listener.bind_address,
                    topic = %topic,
                    "The Vector gRPC listener takes no credential, so anything that can reach the \
                     port can write to its topic. extractors.vector.listen_tls with client_auth: \
                     required makes each sender present a certificate"
                );
            }
            addresses.extend(transport.local_addr());
            let receiver = VectorReceiver {
                sink: self.sink.clone(),
                metrics: Arc::clone(&self.metrics),
                topic,
            };
            let transport = Arc::new(transport);
            self.listeners.lock().push(tokio::spawn(close_on(
                Arc::clone(&transport),
                self.shutdown.clone(),
            )));
            // On the intake tracker, so shutdown keeps the outputs open while
            // the receiver delivers what it has queued.
            self.sink.state().intake().spawn(receiver.run(transport));
        }
        Ok(addresses)
    }

    /// Bind one Vector listener, armed before it listens so no push is
    /// answered before its receive loop has delivered it.
    async fn listen(&self, bind_address: &str) -> Result<GrpcTransport> {
        let grpc_config = GrpcConfig {
            listen_tls: self.config.listen_tls.clone(),
            allow_insecure_transport: self.config.allow_insecure_transport,
            ..GrpcConfig::server(bind_address)
        }
        .with_vector_compat();
        let mut builder = GrpcTransport::builder(&grpc_config)
            .acknowledgements(self.config.acknowledgements)
            .armed(true)
            .memory_guard(Arc::clone(self.sink.state().memory_guard()));
        if let Some(pressure) = &self.pressure {
            builder = builder.pressure(Arc::clone(pressure));
        }
        builder.start().await.map_err(|e| {
            Error::Source(format!(
                "failed to start Vector gRPC server on {bind_address}: {e}"
            ))
        })
    }

    /// Write each container instance's inline config to its file in a new
    /// private temporary directory, or return `None` when no instance has one.
    fn write_inline_configs(&self) -> Result<Option<tempfile::TempDir>> {
        let inline: Vec<(usize, &VectorInstance, &str)> = self
            .config
            .instances
            .iter()
            .enumerate()
            .filter(|(_, instance)| instance.mode == VectorMode::Container)
            .filter_map(|(index, instance)| {
                instance
                    .vector_config
                    .as_deref()
                    .map(|config| (index, instance, config))
            })
            .collect();
        if inline.is_empty() {
            return Ok(None);
        }
        let dir = tempfile::Builder::new()
            .prefix("dfe-fetcher-vector-")
            .tempdir()
            .map_err(|e| {
                Error::Source(format!(
                    "cannot create a directory for the Vector inline configs: {e}"
                ))
            })?;
        for (index, instance, config) in inline {
            let path = inline_config_file(dir.path(), index, config);
            std::fs::write(&path, config).map_err(|e| {
                Error::Source(format!(
                    "cannot write Vector instance '{}' config to {}: {e}",
                    instance.name,
                    path.display()
                ))
            })?;
        }
        Ok(Some(dir))
    }

    /// The image of every instance, by position: a container instance's own or
    /// the shared one, and empty for any other.
    fn container_images(&self) -> Result<Vec<&str>> {
        self.config
            .instances
            .iter()
            .map(|instance| {
                if instance.mode == VectorMode::Container {
                    self.config.image_for(instance)
                } else {
                    Ok("")
                }
            })
            .collect()
    }

    /// Start a managed Vector container instance, reading its inline config
    /// from `inline` and its `vector_config_path`, each mounted read-only.
    fn start_vector_container(
        &self,
        instance: &VectorInstance,
        image: &str,
        inline: Option<&Path>,
    ) {
        info!(
            name = %instance.name,
            image = %image,
            topic = %instance.topic,
            "Starting managed Vector instance"
        );

        let container_name = format!("dfe-fetcher-vector-{}", instance.name);

        let mut args = runtime::run_args(&container_name);

        let mut config_files = Vec::new();
        if let Some(host) = inline {
            let file_name = host
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("vector.toml");
            let in_container = format!("{INLINE_CONFIG_DIR}/{file_name}");
            args.push("-v".to_string());
            args.push(format!("{}:{in_container}:ro", host.display()));
            config_files.push(in_container);
        }
        if let Some(ref config_path) = instance.vector_config_path {
            let file_name = Path::new(config_path)
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("vector.yaml");
            let in_container = format!("{MOUNTED_CONFIG_DIR}/{file_name}");
            args.push("-v".to_string());
            args.push(format!("{config_path}:{in_container}:ro"));
            config_files.push(in_container);
        }

        args.push(image.to_string());
        // Arguments after the image go to Vector: with no --config it reads
        // only /etc/vector/vector.yaml.
        for file in config_files {
            args.push("--config".to_string());
            args.push(file);
        }

        let managed = ManagedContainer {
            name: instance.name.clone(),
            container: container_name,
            runtime: self.runtime.clone(),
            args,
            metrics: Arc::clone(&self.metrics),
            stopping: self.stopping.clone(),
            kill_after: self.kill_after,
        };
        self.supervisors
            .lock()
            .push(tokio::spawn(managed.supervise()));
    }

    /// Stop all managed Vector instances, then remove their inline configs.
    ///
    /// # Errors
    ///
    /// Never: a runtime that cannot be run, or an inline config that cannot
    /// be removed, is logged, and shutdown carries on.
    pub async fn stop(&self) -> Result<()> {
        if !self.config.enabled {
            return Ok(());
        }

        info!("Stopping Vector extractor manager");

        self.stopping.cancel();
        Self::ended(&self.supervisors, STOP_TIMEOUT).await;

        let config_dir = self.config_dir.lock().take();
        if let Some(dir) = config_dir {
            let path = dir.path().display().to_string();
            if let Err(e) = dir.close() {
                warn!(path = %path, error = %e, "Could not remove the Vector inline configs");
            }
        }

        Ok(())
    }

    /// Wait, after its token is cancelled, for the listeners to close. What
    /// they queued is still delivered after that.
    pub async fn join(&self) {
        Self::ended(&self.listeners, JOIN_TIMEOUT).await;
    }

    /// Wait up to `limit` for all of `tasks` to end, then abort the rest: a
    /// supervisor left running would stop its own replacement by name.
    async fn ended(tasks: &Mutex<Vec<JoinHandle<()>>>, limit: Duration) {
        let mut tasks = std::mem::take(&mut *tasks.lock());
        let all = futures::future::join_all(tasks.iter_mut());
        if tokio::time::timeout(limit, all).await.is_err() {
            warn!("A Vector task did not end in time, so it is aborted");
            for task in tasks {
                task.abort();
            }
        }
    }

    /// Check if Vector manager is enabled.
    pub fn is_enabled(&self) -> bool {
        self.config.enabled
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::time::Duration;

    use scalo::transport::{MemoryConfig, MemoryTransport, VectorCompatClient};

    use crate::config::{Config, SharedConfig};
    use crate::output::OutputManager;

    /// A pipeline whose only output is `output`, with its metrics.
    fn pipeline_over(output: &Arc<MemoryTransport>) -> (Arc<PipelineState>, Arc<Metrics>) {
        let metrics = Arc::new(Metrics::new());
        let state = Arc::new(PipelineState::for_tests(
            SharedConfig::new(Config::default()),
            Arc::clone(&metrics),
            Some(OutputManager::memory(Arc::clone(output))),
        ));
        (state, metrics)
    }

    fn memory_output() -> Arc<MemoryTransport> {
        Arc::new(MemoryTransport::new(&MemoryConfig::default()).expect("memory transport"))
    }

    /// The Vector receiver config on a free loopback port.
    /// The shared image the test receiver config names.
    const TEST_IMAGE: &str = "timberio/vector:9.9.9-alpine@sha256:abc";

    fn receiver_config(acknowledgements: bool) -> VectorExtractorConfig {
        VectorExtractorConfig {
            enabled: true,
            grpc_bind_address: "127.0.0.1:0".into(),
            image: Some(TEST_IMAGE.into()),
            acknowledgements: scalo::transport::AcknowledgementsConfig::new(acknowledgements),
            ..VectorExtractorConfig::default()
        }
    }

    /// A sidecar instance (no container is started for it) on `topic`,
    /// sharing the shared listener or on its own `address`.
    fn instance(name: &str, topic: &str, address: Option<&str>) -> crate::config::VectorInstance {
        crate::config::VectorInstance {
            name: name.into(),
            mode: VectorMode::Sidecar,
            image: None,
            vector_config: None,
            vector_config_path: None,
            topic: topic.into(),
            grpc_bind_address: address.map(str::to_owned),
        }
    }

    /// Start `manager` and return its one listener's address.
    async fn only_listener(manager: &VectorManager) -> SocketAddr {
        let addresses = manager.start().await.expect("start");
        assert_eq!(addresses.len(), 1, "{addresses:?}");
        addresses[0]
    }

    /// Push one event to `addr`.
    async fn push(
        addr: SocketAddr,
        event: serde_json::Value,
    ) -> scalo::transport::TransportResult<()> {
        VectorCompatClient::connect_lazy(&format!("http://{addr}"))
            .expect("client")
            .send_events(&[event])
            .await
    }

    /// The topic every record the memory output has taken landed on.
    async fn topics(output: &MemoryTransport) -> Vec<String> {
        let batch = output.recv(100).await.expect("recv");
        batch
            .records
            .iter()
            .map(|r| r.key.as_deref().unwrap_or_default().to_owned())
            .collect()
    }

    /// Every payload the memory output has taken, parsed.
    async fn delivered(output: &MemoryTransport) -> Vec<serde_json::Value> {
        let mut rows = Vec::new();
        loop {
            let batch = output.recv(100).await.expect("recv");
            if batch.records.is_empty() {
                return rows;
            }
            rows.extend(
                batch
                    .records
                    .iter()
                    .map(|r| serde_json::from_slice(&r.payload).expect("json")),
            );
        }
    }

    /// A push is answered OK once its events reached the output, and only
    /// then do they count as received.
    #[tokio::test]
    async fn a_push_is_answered_once_its_events_are_delivered() {
        let recorder = crate::metrics::recorded::Recorder::new();
        let _recording = recorder.install();
        let output = memory_output();
        let (state, metrics) = pipeline_over(&output);
        let shutdown = CancellationToken::new();
        let manager = VectorManager::new(
            receiver_config(true),
            Arc::clone(&state),
            Arc::clone(&metrics),
            shutdown.clone(),
        );
        let addr = only_listener(&manager).await;

        let client = VectorCompatClient::connect_lazy(&format!("http://{addr}")).expect("client");
        client
            .send_events(&[serde_json::json!({"id": 1}), serde_json::json!({"id": 2})])
            .await
            .expect("delivered events are answered OK");

        // The answer came after the emit, so both events are already there.
        let rows = delivered(&output).await;
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert_eq!(rows[0]["_source_fetcher"], "vector");
        assert_eq!(
            recorder.counter("dfe_fetcher_extractor_records_failed_total", &[]),
            None
        );
        shutdown.cancel();
    }

    /// An emit that fails answers the push UNAVAILABLE so Vector re-sends it,
    /// and the events count as failed for retry, never as received.
    #[tokio::test]
    async fn a_push_whose_events_cannot_be_delivered_is_answered_for_retry() {
        let recorder = crate::metrics::recorded::Recorder::new();
        let _recording = recorder.install();
        let output = memory_output();
        output.close().await.expect("close");
        let (state, metrics) = pipeline_over(&output);
        let shutdown = CancellationToken::new();
        let manager = VectorManager::new(
            receiver_config(true),
            Arc::clone(&state),
            Arc::clone(&metrics),
            shutdown.clone(),
        );
        let addr = only_listener(&manager).await;

        let client = VectorCompatClient::connect_lazy(&format!("http://{addr}")).expect("client");
        let err = client
            .send_events(&[serde_json::json!({"id": 1})])
            .await
            .expect_err("an undelivered push is not answered OK");
        assert!(
            err.to_string().contains("Unavailable") || err.to_string().contains("unavailable"),
            "{err}"
        );
        assert_eq!(
            recorder.counters(&[
                ("dfe_fetcher_extractor_records_failed_total", &[]),
                ("dfe_fetcher_extractor_records_total", &[]),
            ]),
            [Some(1), None],
            "a failed event is counted failed, never received"
        );
        shutdown.cancel();
    }

    /// The one instance on the shared listener owns its pushes, so they land
    /// on that instance's topic, not on `vector`.
    #[tokio::test]
    async fn the_instance_on_the_shared_listener_lands_on_its_topic() {
        let output = memory_output();
        let (state, metrics) = pipeline_over(&output);
        let shutdown = CancellationToken::new();
        let mut config = receiver_config(true);
        config.instances = vec![instance("syslog-collector", "syslog", None)];
        let manager = VectorManager::new(config, state, metrics, shutdown.clone());
        let addr = only_listener(&manager).await;

        push(addr, serde_json::json!({"id": 1}))
            .await
            .expect("delivered");

        assert_eq!(topics(&output).await, ["syslog_land"]);
        shutdown.cancel();
    }

    /// Each instance on its own listener lands on its own topic, and the
    /// shared listener with no instance on it lands on `vector`.
    #[tokio::test]
    async fn each_instance_on_its_own_listener_lands_on_its_topic() {
        let output = memory_output();
        let (state, metrics) = pipeline_over(&output);
        let shutdown = CancellationToken::new();
        let mut config = receiver_config(true);
        config.instances = vec![
            instance("syslog-collector", "syslog", Some("127.0.0.1:0")),
            instance("firewall", "firewall", Some("127.0.0.1:0")),
        ];
        let manager = VectorManager::new(config, state, metrics, shutdown.clone());
        let addresses = manager.start().await.expect("start");
        assert_eq!(addresses.len(), 3, "the shared listener and one each");

        for (addr, id) in addresses.iter().zip(1..) {
            push(*addr, serde_json::json!({ "id": id }))
                .await
                .expect("delivered");
        }

        assert_eq!(
            topics(&output).await,
            ["vector_land", "syslog_land", "firewall_land"]
        );
        shutdown.cancel();
    }

    /// A native push lands on the topic of the listener it arrives on.
    #[tokio::test]
    async fn a_native_push_lands_on_its_listeners_topic_whatever_its_key() {
        use scalo::transport::TransportSender;

        let output = memory_output();
        let (state, metrics) = pipeline_over(&output);
        let shutdown = CancellationToken::new();
        let warned =
            crate::logged::Events::at(tracing::Level::WARN, "dfe_fetcher::extractor::vector");
        let _guard = tracing::subscriber::set_default(warned.clone());
        let mut config = receiver_config(true);
        config.instances = vec![
            instance("syslog-collector", "syslog", None),
            instance("firewall", "firewall", Some("127.0.0.1:0")),
        ];
        let manager = VectorManager::new(config, state, metrics, shutdown.clone());
        let addresses = manager.start().await.expect("start");

        for (listener, key, topic) in [
            (0, "firewall", "syslog_land"),
            (0, "syslog-collector", "syslog_land"),
            (1, "syslog-collector", "firewall_land"),
            (0, "audit_land", "syslog_land"),
            (0, "", "syslog_land"),
            (1, "syslog_land", "firewall_land"),
        ] {
            let client = GrpcConfig::client(&format!("http://{}", addresses[listener]));
            let client = GrpcTransport::builder(&client)
                .start()
                .await
                .expect("client");
            let sent = client
                .send(key, bytes::Bytes::from_static(b"{\"id\":1}"))
                .await;
            assert!(sent.is_ok(), "{key}: {sent:?}");
            assert_eq!(
                topics(&output).await,
                [topic],
                "listener {listener}, key {key:?}"
            );
        }
        assert_eq!(
            warned.count(),
            2,
            "each listener says it takes no credential"
        );
        shutdown.cancel();
    }

    /// The Vector intake reports the guarantee its listeners give, read from
    /// the listener itself: with acknowledgements off, best effort.
    #[tokio::test]
    async fn the_vector_intake_reports_its_delivery_guarantee() {
        use crate::metrics::recorded::{Recorder, carries};

        let recorder = Recorder::new();
        let _recording = recorder.install();
        let output = memory_output();
        let (state, metrics) = pipeline_over(&output);
        let shutdown = CancellationToken::new();
        let manager = VectorManager::new(receiver_config(false), state, metrics, shutdown.clone());
        only_listener(&manager).await;

        let raised = recorder.raised_gauges("pipeline_delivery_guarantee");
        let wanted = [
            ("listener", "vector"),
            ("guarantee", "best_effort"),
            ("reason", "acks_disabled"),
        ];
        assert!(
            raised.iter().any(|labels| carries(labels, &wanted)),
            "{wanted:?} not in {raised:?}"
        );
        shutdown.cancel();
    }

    /// Records dropped as permanently refused with no DLQ release the push,
    /// as dead-lettered ones do: only a failed emit answers it for retry.
    #[test]
    fn a_dropped_record_releases_its_push() {
        let dropped = EmitReport {
            sent: 1,
            dead_lettered: 0,
            dropped: 1,
        };
        assert_eq!(status_of(&Ok(dropped)), DeliveryStatus::Dropped);
        assert!(status_of(&Ok(dropped)).should_commit());
        assert_eq!(
            status_of(&Err(Error::Transport("down".into()))),
            DeliveryStatus::Errored
        );
    }

    /// Two instances on the shared listener cannot be told apart, so the
    /// manager refuses to start rather than land both on one topic.
    #[tokio::test]
    async fn two_instances_on_the_shared_listener_are_refused() {
        let output = memory_output();
        let (state, metrics) = pipeline_over(&output);
        let mut config = receiver_config(true);
        config.instances = vec![
            instance("syslog-collector", "syslog", None),
            instance("firewall", "firewall", None),
        ];
        let manager = VectorManager::new(config, state, metrics, CancellationToken::new());

        let err = manager.start().await.expect_err("refused");

        assert!(matches!(err, Error::Config(_)), "{err:?}");
        assert!(
            err.to_string().contains("syslog-collector, firewall"),
            "{err}"
        );
    }

    /// A container runtime stand-in in `dir` that runs `run` for `run` and
    /// does nothing for any other command.
    fn runtime_script(dir: &Path, run: &str) -> String {
        crate::extractor::fake_runtime::write(dir, &format!("[ \"$1\" = run ] || exit 0\n{run}"))
    }

    /// A runtime whose `run` appends every mounted file to `seen`, which
    /// proves it readable at launch, then writes its arguments to `args`, one
    /// per line.
    fn fake_runtime(dir: &Path, seen: &Path, args: &Path) -> String {
        runtime_script(
            dir,
            &format!(
                r#"for arg in "$@"; do
  case "$arg" in *:/etc/vector/*) cat "${{arg%%:*}}" >> '{seen}' ;; esac
done
printf '%s\n' "$@" > '{args}.part'
mv '{args}.part' '{args}'
"#,
                seen = seen.display(),
                args = args.display(),
            ),
        )
    }

    /// Wait up to 10 s for `path` to exist.
    async fn appears(path: &Path) -> bool {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !path.exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .is_ok()
    }

    /// The runtime client's stderr is read for as long as it runs: a client
    /// that writes well past a pipe's 64 KiB neither blocks on a full pipe
    /// nor dies writing to a closed one, and finishes.
    #[tokio::test]
    async fn a_container_writing_past_a_full_pipe_to_stderr_still_finishes() {
        let output = memory_output();
        let (state, metrics) = pipeline_over(&output);
        let dir = tempfile::tempdir().expect("tempdir");
        let finished = dir.path().join("finished");
        // 2048 lines of 61 bytes, 122 KiB. `&&` holds the marker back if the
        // write fails.
        let runtime = runtime_script(
            dir.path(),
            &format!(
                "yes '2026-09-25T00:00:00.000000Z  INFO vector::app: stderr filler' \
                 | head -n 2048 >&2 && touch '{}'\n",
                finished.display()
            ),
        );
        let mut config = receiver_config(true);
        config.instances = vec![crate::config::VectorInstance {
            mode: VectorMode::Container,
            ..instance("chatty", "chatty", None)
        }];
        let shutdown = CancellationToken::new();
        let manager =
            VectorManager::new(config, state, metrics, shutdown.clone()).with_runtime(runtime);

        manager.start().await.expect("start");

        assert!(
            appears(&finished).await,
            "the client wrote all 122 KiB to stderr and finished"
        );
        manager.stop().await.expect("stop");
        shutdown.cancel();
    }

    /// A managed instance `name` on its own free listener.
    fn managed(name: &str) -> crate::config::VectorInstance {
        crate::config::VectorInstance {
            mode: VectorMode::Container,
            ..instance(name, name, Some("127.0.0.1:0"))
        }
    }

    /// A manager of `instances` over a runtime that logs each `run` and `stop`
    /// with its container. The first `run` of `flaky` exits 1, and any other
    /// holds on until its `stop`.
    fn supervised(
        dir: &Path,
        instances: Vec<crate::config::VectorInstance>,
    ) -> (VectorManager, CancellationToken) {
        let runtime = crate::extractor::fake_runtime::write(
            dir,
            r#"cd "$(dirname "$0")"
case "$1" in
  run)
    echo "run $4" >> log
    if [ "$4" = dfe-fetcher-vector-flaky ] && [ ! -f failed ]; then touch failed; exit 1; fi
    echo $$ > "pid.$4"
    exec sleep 60 ;;
  stop) if [ -f "pid.$4" ]; then echo "stop $4" >> log; kill "$(cat "pid.$4")"; rm "pid.$4"; fi ;;
esac
"#,
        );
        let output = memory_output();
        let (state, metrics) = pipeline_over(&output);
        let mut config = receiver_config(true);
        config.instances = instances;
        let shutdown = CancellationToken::new();
        let manager =
            VectorManager::new(config, state, metrics, shutdown.clone()).with_runtime(runtime);
        (manager, shutdown)
    }

    #[tokio::test]
    async fn a_container_that_ignores_the_stop_is_killed_before_its_config_goes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let runtime = crate::extractor::fake_runtime::write(
            dir.path(),
            r#"cd "$(dirname "$0")"
case "$1" in
  run)
    for arg in "$@"; do
      case "$arg" in *:/etc/vector/dfe-fetcher/*) echo "${arg%%:*}" > mounted ;; esac
    done
    echo $$ > pid
    echo run >> log
    exec sleep 60 ;;
  kill) if [ -f "$(cat mounted)" ]; then echo "kill with its config" >> log; fi; kill "$(cat pid)" ;;
esac
"#,
        );
        let output = memory_output();
        let (state, metrics) = pipeline_over(&output);
        let mut config = receiver_config(true);
        config.instances = vec![crate::config::VectorInstance {
            vector_config: Some("[sources.in]\ntype = \"demo_logs\"\n".into()),
            ..managed("deaf")
        }];
        let manager = VectorManager::new(config, state, metrics, CancellationToken::new())
            .with_runtime(runtime)
            .with_kill_after(Duration::from_millis(100));
        manager.start().await.expect("start");
        calls(dir.path(), 1).await;

        manager.stop().await.expect("stop");

        assert_eq!(calls(dir.path(), 1).await, ["run", "kill with its config"]);
    }

    /// What the runtime was asked for, once it was asked `calls` times.
    async fn calls(dir: &Path, calls: usize) -> Vec<String> {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let log = std::fs::read_to_string(dir.join("log")).unwrap_or_default();
                if log.lines().count() >= calls {
                    return log.lines().map(str::to_owned).collect();
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the runtime was not called enough times")
    }

    /// A container that exits is started again after the backoff's first wait,
    /// and stopping the manager stops it and starts it no more.
    #[tokio::test]
    async fn an_exited_container_is_started_again_until_the_manager_stops() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (manager, shutdown) = supervised(dir.path(), vec![managed("flaky")]);

        manager.start().await.expect("start");
        calls(dir.path(), 1).await;
        let exited = std::time::Instant::now();
        calls(dir.path(), 2).await;
        assert!(
            exited.elapsed() >= Duration::from_secs(1),
            "restarted after {:?}, before the backoff's first wait",
            exited.elapsed()
        );

        shutdown.cancel();
        manager.stop().await.expect("stop");
        manager.join().await;
        assert_eq!(
            calls(dir.path(), 3).await,
            [
                "run dfe-fetcher-vector-flaky",
                "run dfe-fetcher-vector-flaky",
                "stop dfe-fetcher-vector-flaky"
            ]
        );
    }

    /// A runtime that cannot be run fails its own instance and not the start,
    /// so the listeners and every other source run on, and it is tried again.
    #[tokio::test]
    async fn a_container_that_cannot_be_spawned_is_tried_again() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (manager, shutdown) = supervised(dir.path(), vec![managed("syslog")]);
        let script = manager.runtime.clone();
        let late = dir.path().join("late").display().to_string();
        let manager = manager.with_runtime(late.clone());

        let listeners = manager.start().await.expect("the start goes ahead");
        // The shared listener and the instance's own.
        assert_eq!(listeners.len(), 2, "the listeners serve");
        tokio::time::sleep(Duration::from_millis(200)).await;
        std::fs::rename(script, late).expect("install the runtime");

        assert_eq!(
            calls(dir.path(), 1).await,
            ["run dfe-fetcher-vector-syslog"]
        );
        shutdown.cancel();
        manager.stop().await.expect("stop");
        manager.join().await;
    }

    /// A container left under an instance's name is removed only when it has
    /// the fetcher's label. Any other one is left alone and its instance is not
    /// run, while the instance beside it is.
    #[tokio::test]
    async fn a_leftover_container_is_removed_only_with_our_label() {
        for (label, ours) in [
            ("dfe-fetcher", true),
            ("", false),
            ("<no value>", false),
            ("compose", false),
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let leftover = dir.path().join("left.dfe-fetcher-vector-syslog");
            std::fs::write(&leftover, format!("{label}\n")).expect("write the label");
            let (manager, shutdown) =
                supervised(dir.path(), vec![managed("first"), managed("syslog")]);

            manager.start().await.expect("start");

            let runs = [
                "run dfe-fetcher-vector-first",
                "run dfe-fetcher-vector-syslog",
            ];
            let wanted = if ours { &runs[..] } else { &runs[..1] };
            let mut seen = calls(dir.path(), wanted.len()).await;
            if !ours {
                // Past the backoff's first wait, so a retry had its turn.
                tokio::time::sleep(Duration::from_secs(3)).await;
                seen = calls(dir.path(), wanted.len()).await;
            }
            seen.sort();
            assert_eq!(seen, wanted, "label {label:?}");
            assert_eq!(leftover.exists(), !ours, "label {label:?}");
            shutdown.cancel();
            manager.stop().await.expect("stop");
            manager.join().await;
        }
    }

    /// A Vector line is logged at the level Vector gave it, and a line with
    /// none (the runtime's, or a crash) has no level.
    #[test]
    fn a_vector_line_is_logged_at_its_own_level() {
        let at = |line| vector_line_level(line);
        assert_eq!(
            at("2026-09-25T00:00:00.000000Z ERROR vector::topology: Sink failed."),
            Some(Level::ERROR)
        );
        assert_eq!(
            at("2026-09-25T00:00:00.000000Z  WARN vector::sinks: Retrying."),
            Some(Level::WARN)
        );
        assert_eq!(
            at("2026-09-25T00:00:00.000000Z  INFO vector::app: Loading configs."),
            Some(Level::INFO)
        );
        assert_eq!(
            at("docker: Error response from daemon: No such image."),
            None
        );
        assert_eq!(at(""), None);
    }

    /// A managed instance's inline config reaches Vector as a file: written
    /// under a name for its format, mounted read-only beside the
    /// `vector_config_path` file, each named to Vector with `--config`, and
    /// removed at stop.
    #[tokio::test]
    async fn an_inline_config_is_mounted_as_a_file_vector_reads_and_removed_at_stop() {
        let output = memory_output();
        let (state, metrics) = pipeline_over(&output);
        let dir = tempfile::tempdir().expect("tempdir");
        let seen = dir.path().join("seen");
        let args_file = dir.path().join("args");
        let inline = "[sources.syslog]\ntype = \"syslog\"\naddress = \"0.0.0.0:514\"\n\
                      [sinks.dfe]\ntype = \"vector\"\ninputs = [\"syslog\"]\n\
                      address = \"127.0.0.1:6000\"\n";
        let mounted = dir.path().join("extra.yaml");
        std::fs::write(&mounted, "data_dir: /var/lib/vector\n").expect("write the mounted file");
        let mut config = receiver_config(true);
        config.instances = vec![crate::config::VectorInstance {
            mode: VectorMode::Container,
            vector_config: Some(inline.into()),
            vector_config_path: Some(mounted.display().to_string()),
            ..instance("syslog-collector", "syslog", None)
        }];
        let shutdown = CancellationToken::new();
        let manager = VectorManager::new(config, state, metrics, shutdown.clone())
            .with_runtime(fake_runtime(dir.path(), &seen, &args_file));

        manager.start().await.expect("start");
        let args = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Ok(args) = std::fs::read_to_string(&args_file) {
                    return args;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the runtime was run");
        let args: Vec<&str> = args.lines().collect();

        let mounts: Vec<&str> = args
            .windows(2)
            .filter(|pair| pair[0] == "-v")
            .map(|pair| pair[1])
            .collect();
        let (host, in_container) = mounts[0].split_once(':').expect("host:container:ro");
        assert_eq!(in_container, "/etc/vector/dfe-fetcher/instance-0.toml:ro");
        assert_eq!(
            mounts[1],
            format!("{}:/etc/vector/extra.yaml:ro", mounted.display())
        );
        let image = args
            .iter()
            .position(|arg| *arg == TEST_IMAGE)
            .expect("the image");
        assert_eq!(
            args[image + 1..],
            [
                "--config",
                "/etc/vector/dfe-fetcher/instance-0.toml",
                "--config",
                "/etc/vector/extra.yaml"
            ],
            "Vector is told to read both files"
        );
        assert!(
            !args.iter().any(|arg| arg.starts_with("VECTOR_CONFIG")),
            "{args:?}"
        );
        assert_eq!(
            std::fs::read_to_string(&seen).expect("the runtime read the mounted files"),
            format!("{inline}data_dir: /var/lib/vector\n")
        );

        manager.stop().await.expect("stop");
        let host = Path::new(host);
        assert!(!host.exists(), "the inline config is removed at stop");
        assert!(
            !host.parent().expect("its directory").exists(),
            "and its directory with it"
        );
        assert!(mounted.exists(), "a vector_config_path file is left alone");
        shutdown.cancel();
    }

    /// Vector picks a config's format from its file name, so an inline
    /// config is written as `.yaml` when it parses as a YAML mapping (YAML or
    /// JSON) and as `.toml` otherwise.
    #[test]
    fn an_inline_config_is_named_for_its_format() {
        let dir = Path::new("/configs");
        assert_eq!(
            inline_config_file(dir, 0, "[sources.in]\ntype = \"stdin\"\n"),
            dir.join("instance-0.toml")
        );
        assert_eq!(
            inline_config_file(dir, 1, "sources:\n  in:\n    type: stdin\n"),
            dir.join("instance-1.yaml")
        );
        assert_eq!(
            inline_config_file(dir, 2, r#"{"sources": {"in": {"type": "stdin"}}}"#),
            dir.join("instance-2.yaml")
        );
    }

    /// A pressure source whose reading the test sets.
    struct Settable(std::sync::atomic::AtomicU64);

    impl scalo::governor::PressureSource for Settable {
        fn name(&self) -> &'static str {
            "test"
        }
        fn sample(&self) -> scalo::governor::Pressure {
            scalo::governor::Pressure::new(
                self.0.load(std::sync::atomic::Ordering::Relaxed) as f64 / 100.0,
            )
        }
        fn is_hard(&self) -> bool {
            true
        }
    }

    /// While the fetcher's pressure latch holds, a push is refused
    /// UNAVAILABLE before any work, and it is taken again once the latch
    /// releases.
    #[tokio::test]
    async fn a_push_under_memory_pressure_is_refused_for_retry() {
        let output = memory_output();
        let (state, metrics) = pipeline_over(&output);
        let reading = Arc::new(Settable(std::sync::atomic::AtomicU64::new(100)));
        let pressure = Arc::new(UnifiedPressure::new(
            vec![Arc::clone(&reading) as Arc<dyn scalo::governor::PressureSource>],
            scalo::governor::Hysteresis::new(0.8, 0.6).expect("band"),
        ));
        let shutdown = CancellationToken::new();
        let manager = VectorManager::new(
            receiver_config(true),
            state,
            Arc::clone(&metrics),
            shutdown.clone(),
        )
        .with_pressure(Some(pressure));
        let addr = only_listener(&manager).await;

        let err = push(addr, serde_json::json!({"id": 1}))
            .await
            .expect_err("refused under pressure");
        assert!(err.to_string().contains("under pressure"), "{err}");
        assert!(topics(&output).await.is_empty(), "nothing was taken");

        reading.0.store(0, std::sync::atomic::Ordering::Relaxed);
        push(addr, serde_json::json!({"id": 2}))
            .await
            .expect("taken once the latch releases");
        assert_eq!(topics(&output).await, ["vector_land"]);
        shutdown.cancel();
    }

    /// Answered at enqueue (acknowledgements off), queued events are still
    /// delivered at shutdown rather than dropped with the queue.
    #[tokio::test]
    async fn shutdown_delivers_what_the_receiver_has_queued() {
        let output = memory_output();
        let (state, metrics) = pipeline_over(&output);
        let config = GrpcConfig::server("127.0.0.1:0").with_vector_compat();
        let transport = GrpcTransport::builder(&config)
            .acknowledgements(scalo::transport::AcknowledgementsConfig::new(false))
            .armed(true)
            .start()
            .await
            .expect("server");
        let addr = transport.local_addr().expect("listening");
        let client = VectorCompatClient::connect_lazy(&format!("http://{addr}")).expect("client");
        for id in 0..3 {
            client
                .send_events(&[serde_json::json!({ "id": id })])
                .await
                .expect("answered at enqueue");
        }

        let shutdown = CancellationToken::new();
        shutdown.cancel();
        let receiver = VectorReceiver {
            sink: ExtractorSink::new(state, Arc::clone(&metrics)),
            metrics: Arc::clone(&metrics),
            topic: "vector_land".into(),
        };
        let transport = Arc::new(transport);
        let stopped = async {
            tokio::join!(
                close_on(Arc::clone(&transport), shutdown),
                receiver.run(Arc::clone(&transport))
            )
        };
        tokio::time::timeout(Duration::from_secs(10), stopped)
            .await
            .expect("the drain ends once the queue is empty");

        assert_eq!(delivered(&output).await.len(), 3, "every queued event");
    }

    /// Held pushes still waiting at shutdown are delivered by the drain and
    /// answered OK, not left to time out.
    #[tokio::test]
    async fn shutdown_answers_held_pushes_once_the_drain_delivers_them() {
        let output = memory_output();
        let (state, metrics) = pipeline_over(&output);
        let config = GrpcConfig::server("127.0.0.1:0").with_vector_compat();
        let transport = GrpcTransport::builder(&config)
            .armed(true)
            .start()
            .await
            .expect("server");
        let addr = transport.local_addr().expect("listening");

        let sends: Vec<_> = (0..2)
            .map(|id| {
                let endpoint = format!("http://{addr}");
                tokio::spawn(async move {
                    VectorCompatClient::connect_lazy(&endpoint)
                        .expect("client")
                        .send_events(&[serde_json::json!({ "id": id })])
                        .await
                })
            })
            .collect();
        let control = transport.ack_control().expect("a receive server");
        tokio::time::timeout(Duration::from_secs(10), async {
            while control.held().count < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("both pushes held");

        let shutdown = CancellationToken::new();
        shutdown.cancel();
        let receiver = VectorReceiver {
            sink: ExtractorSink::new(state, Arc::clone(&metrics)),
            metrics: Arc::clone(&metrics),
            topic: "vector_land".into(),
        };
        let transport = Arc::new(transport);
        let stopped = async {
            tokio::join!(
                close_on(Arc::clone(&transport), shutdown),
                receiver.run(Arc::clone(&transport))
            )
        };
        tokio::time::timeout(Duration::from_secs(10), stopped)
            .await
            .expect("the drain ends");

        for send in sends {
            send.await
                .expect("joined")
                .expect("a drained push is answered OK");
        }
        assert_eq!(delivered(&output).await.len(), 2);
    }

    #[test]
    fn test_source_from_topic_strips_the_suffix() {
        assert_eq!(
            source_from_topic("crates_audit_land", "_land"),
            "crates_audit"
        );
    }

    #[test]
    fn test_source_from_topic_keeps_a_topic_without_the_suffix() {
        assert_eq!(source_from_topic("crates_audit", "_land"), "crates_audit");
    }

    #[test]
    fn test_source_from_topic_with_an_empty_suffix() {
        assert_eq!(source_from_topic("crates_audit", ""), "crates_audit");
    }

    #[test]
    fn test_source_from_topic_strips_only_the_trailing_occurrence() {
        assert_eq!(
            source_from_topic("_land_audit_land", "_land"),
            "_land_audit"
        );
    }
}

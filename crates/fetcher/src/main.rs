// Project:   dfe-fetcher
// File:      crates/fetcher/src/main.rs
// Purpose:   CLI entry point and runtime initialisation
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! dfe-fetcher CLI entry point.
//!
//! Uses the scalo CLI module for standard arguments and subcommands.
//! Implements the [`ServiceApp`] trait for the standard DFE service lifecycle.

// Jemalloc -- DFE allocator policy 2026-04-17 (jemalloc only at every channel).
#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// A build at the x86-64-v3 floor refuses an older CPU with a message instead of SIGILL.
scalo::require_cpu_floor!();

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use scalo::cli::{CliError, CommonArgs, ServiceApp, ServiceRuntime, StandardCommand, VersionInfo};
use scalo::config::reloader::{ConfigReloader, ReloaderConfig};
use scalo::logger::security;
use scalo::scaling::ScalingComponent;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use dfe_fetcher::config::{Config, derive_instance_id, reload_config, unset_instance_id_warning};
use dfe_fetcher::cursor;
use dfe_fetcher::driver::{Driver, DriverParts, rest_source};
use dfe_fetcher::emit::Emitter;
use dfe_fetcher::intakes::Intakes;
use dfe_fetcher::metrics::Metrics;
use dfe_fetcher::pipeline::{IntakeAcks, Orchestrator, PipelineState};
use dfe_fetcher::scheduler::{Planned, Scheduler, SourceFactory, fingerprint};
use dfe_fetcher_db::{DbInstance, DbShape};
use dfe_fetcher_file::{FileInstance, FileShape};
use dfe_fetcher_rest::{ExchangeClients, HttpClient, RestInstance};
use scalo::governor::{MemoryPressureSource, PressureSource, UnifiedPressure};
use scalo::memory::MemoryGuard;

/// dfe-fetcher: Data fetcher for external services (AWS, Azure, M365, GCP).
#[derive(Parser, Debug)]
#[command(name = "dfe-fetcher")]
#[command(version, about, long_about = None)]
struct App {
    /// Standard CLI arguments (config, log-level, log-format, metrics-addr, verbose, quiet).
    #[command(flatten)]
    common: CommonArgs,

    /// Subcommand (defaults to `run` if omitted).
    #[command(subcommand)]
    command: Option<StandardCommand>,
}

impl ServiceApp for App {
    type Config = Config;

    #[allow(clippy::unnecessary_literal_bound)]
    fn name(&self) -> &str {
        "dfe-fetcher"
    }

    #[allow(clippy::unnecessary_literal_bound)]
    fn env_prefix(&self) -> &str {
        "DFE_FETCHER"
    }

    fn version_info(&self) -> VersionInfo {
        VersionInfo::new("dfe-fetcher", env!("CARGO_PKG_VERSION"))
    }

    fn common_args(&self) -> &CommonArgs {
        &self.common
    }

    fn command(&self) -> Option<&StandardCommand> {
        self.command.as_ref()
    }

    /// Not ready until `run_service` installs the pipeline's check.
    fn readiness_check(&self, _config: &Self::Config) -> Option<scalo::metrics::ReadinessFn> {
        Some(Arc::new(|| false))
    }

    fn load_config(&self, path: Option<&str>) -> Result<Config, CliError> {
        let config =
            Config::load(path).map_err(|e| CliError::Config(format!("failed to load: {e}")))?;
        // No logger exists when the config loads, so `config-check` prints a
        // misspelt section here, ahead of the validation it may be the cause of.
        // `run` logs it from `on_config_loaded` once its logger is up, but a
        // config that fails validation never reaches that hook, so its error
        // names it instead.
        let checking = matches!(self.command(), Some(StandardCommand::ConfigCheck));
        if checking {
            for key in &config.unknown_keys {
                scalo::cli::output::print_warn(&format!(
                    "unknown config key `{key}` ignored -- check its spelling; it does nothing"
                ));
            }
            for variable in &config.unknown_variables {
                scalo::cli::output::print_warn(&format!(
                    "unknown environment variable `{variable}` ignored -- check its spelling; \
                     it does nothing"
                ));
            }
        }
        config.validate().map_err(|e| {
            let unread = [&config.unknown_keys[..], &config.unknown_variables].concat();
            if checking || unread.is_empty() {
                CliError::Config(format!("validation failed: {e}"))
            } else {
                CliError::Config(format!(
                    "validation failed: {e} (unknown config keys ignored, check their spelling: {})",
                    unread.join(", ")
                ))
            }
        })?;
        // `config-check` is what an operator runs before a deploy, and `run`
        // resolves env:/vault: specs before it starts. Resolve them here too,
        // on a copy, or a config that cannot resolve passes the check and then
        // kills `run`. The lifecycle loads the config once, so this cannot be
        // a second load ahead of it.
        if matches!(self.command(), Some(StandardCommand::ConfigCheck)) {
            let mut resolved = config.clone();
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(
                    dfe_fetcher::config::resolve::resolve_config_specs(&mut resolved),
                )
            })
            .map_err(|e| CliError::Config(format!("a spec does not resolve: {e}")))?;
        }
        Ok(config)
    }

    /// The loader runs before the logger, so the keys it found no field for are
    /// reported here, for the first load and again for each one the idle gate re-reads.
    fn on_config_loaded(&self, config: &Config) {
        config.report_unknown_keys();
    }

    /// The fetcher has work when something can produce records: an enabled
    /// source, a container extractor, the Vector extractor's gRPC receiver,
    /// the ingest listener, or the signed files reader. `Config::validate` reads the same predicate, so a
    /// config that idles here is never refused there for want of the transport
    /// it will not use.
    ///
    /// The reason names every listener the gate counts, because an operator
    /// reads it to work out which one they forgot to enable.
    fn work_state(&self, config: &Config) -> scalo::lifecycle::WorkState {
        scalo::lifecycle::WorkState::idle_if(
            !config.has_work(),
            "no enabled sources, container extractors, vector receiver, ingest listener or signed files",
        )
    }

    async fn run_service(&self, config: Config, runtime: ServiceRuntime) -> Result<(), CliError> {
        // Box::pin keeps the run_service future small (21KB+ otherwise);
        // run_fetcher_service stack-allocates large state.
        Box::pin(run_fetcher_service(&self.common, config, runtime))
            .await
            .map_err(|e| CliError::Service(with_causes(&*e)))
    }

    fn scaling_components(&self, _config: &Config) -> Vec<ScalingComponent> {
        scaling_components()
    }

    fn register_metrics(&self, manager: &scalo::metrics::MetricsManager) {
        // `metrics-manifest` and `generate-artefacts` read the registry without
        // starting the service, so the catalogue stays empty until the
        // fetcher's own metrics are built against their manager.
        let _ = Metrics::with_dfe(manager);
    }

    fn deployment_contract(&self) -> Option<scalo::deployment::DeploymentContract> {
        Some(dfe_fetcher::deployment::contract())
    }

    fn version_check_defaults(&self) -> scalo::version_check::VersionCheckConfig {
        // The runtime overlays the version_check cascade keys on this, so a
        // deployment's explicit enabled: false always wins.
        scalo::version_check::VersionCheckConfig {
            api_url: "https://releases.hyperi.io/api/v1/check".into(),
            tls: scalo::tls::ClientTlsConfig {
                exception: Some(
                    scalo::tls::TlsException::new(
                        "releases",
                        "the releases endpoint serves a public CA chain on ECDSA P-256",
                    )
                    .signatures(["public_pki"]),
                ),
                ..Default::default()
            },
            ..Default::default()
        }
    }
}

/// Carry `metrics.address` from a file `--config` or `DFE_FETCHER_CONFIG` names
/// onto the runtime's metrics bind address.
///
/// scalo resolves that address from its cascade, which takes the file but not
/// the flat `DFE_FETCHER_METRICS_ADDRESS` override `apply_flat_env` maps, so
/// that override reaches the listener only through here.
///
/// `--metrics-addr` / `METRICS_ADDR` still win: this only fills an unset value.
fn apply_config_metrics_addr(app: &mut App) {
    if app.common.metrics_addr.is_some() {
        return;
    }
    let Some(path) = app.common.config_path(app.env_prefix()) else {
        // No file named: scalo's cascade is populated and resolves it already.
        return;
    };
    // A load failure is not reported here -- the lifecycle loads the same file
    // a moment later and reports it properly.
    if let Ok(config) = Config::load_from_file(&path)
        && !config.metrics.address.is_empty()
    {
        app.common.metrics_addr = Some(config.metrics.address);
    }
}

fn main() -> ExitCode {
    // A TLS client built by any library in the graph (the HANA driver's, reqwest's) reads this default.
    scalo::tls::install_default_provider();
    match async_runtime() {
        Ok(runtime) => {
            runtime.block_on(run());
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("fatal: the async runtime could not start: {e}");
            ExitCode::FAILURE
        }
    }
}

/// The process's async runtime, never on fewer than 2 workers: on one, a call
/// that blocks it stops the probes answering.
fn async_runtime() -> std::io::Result<tokio::runtime::Runtime> {
    scalo::runtime::multi_thread().build()
}

async fn run() {
    let mut app = App::parse();
    apply_config_metrics_addr(&mut app);

    // Delegate to standard ServiceApp lifecycle (logging -> config -> run_service)
    // Box::pin avoids a large-future clippy lint on the run_app async fn.
    if let Err(e) = Box::pin(scalo::cli::run_app(app)).await {
        eprintln!("fatal: {e}");
        std::process::exit(1);
    }
}

/// What one connection's driver is built from: its own block, and the
/// deployment-wide settings the driver bakes in.
#[derive(serde::Serialize)]
struct SourceSpec {
    kind: SourceKind,
    in_flight: usize,
}

/// The block one connection is configured by.
#[derive(serde::Serialize)]
enum SourceKind {
    Rest(Box<RestInstance>),
    Db(Box<DbInstance>),
    File(Box<FileInstance>),
}

/// Every connection `config` schedules, one per connection id: the typed
/// blocks that are shipped profiles underneath (`sources.github`,
/// `sources.okta`, ...), then `sources.rest`, `sources.db` and `sources.file`.
fn plan_sources(config: &Config) -> anyhow::Result<Vec<Planned<SourceSpec>>> {
    let in_flight = config.accumulate.in_flight;
    let planned = |id: String, interval_secs: Option<u64>, kind: SourceKind| {
        let spec = SourceSpec { kind, in_flight };
        anyhow::Ok(Planned {
            fingerprint: fingerprint(&spec)?,
            id,
            interval_secs,
            spec,
        })
    };
    let rest = config
        .sources
        .builtin_instances()?
        .into_iter()
        .map(|b| (b.connection_id, b.instance))
        .chain(
            config
                .sources
                .rest
                .iter()
                .filter(|(_, instance)| instance.enabled)
                .map(|(id, instance)| (id.clone(), instance.clone())),
        );
    let mut out = Vec::new();
    for (id, instance) in rest {
        let interval = instance.interval_secs;
        out.push(planned(id, interval, SourceKind::Rest(Box::new(instance)))?);
    }
    for (id, instance) in config.sources.db.iter().filter(|(_, i)| i.enabled) {
        let kind = SourceKind::Db(Box::new(instance.clone()));
        out.push(planned(id.clone(), instance.interval_secs, kind)?);
    }
    for (id, instance) in config.sources.file.iter().filter(|(_, i)| i.enabled) {
        let kind = SourceKind::File(Box::new(instance.clone()));
        out.push(planned(id.clone(), instance.interval_secs, kind)?);
    }
    Ok(out)
}

/// Builds every connection's driver over the process's one pipeline, memory
/// guard, checkpoint store and HTTP clients.
struct DriverFactory {
    instance_id: String,
    /// The directory the cursor store lives in, which a file tail with no
    /// `data_dir` keeps its checkpoint file under.
    cursor_dir: PathBuf,
    pipeline_state: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    pressure: Option<Arc<UnifiedPressure>>,
    checkpoints: Option<Arc<dyn cursor::CursorStore>>,
    http_client: HttpClient,
    exchange_clients: Arc<ExchangeClients>,
}

impl SourceFactory for DriverFactory {
    type Spec = SourceSpec;

    fn plan(&self, config: &Config) -> anyhow::Result<Vec<Planned<SourceSpec>>> {
        plan_sources(config)
    }

    /// The driver takes its source's OWN cancel token, so dropping the source
    /// from the config aborts its in-flight tick through the driver's
    /// non-alerting shutdown path.
    fn build(
        &self,
        id: &str,
        spec: SourceSpec,
        cancel: CancellationToken,
    ) -> anyhow::Result<Driver> {
        // Every block a cursor fetches and every chunk a reader holds is
        // leased on the memory guard until its rows are out.
        let lease: Arc<dyn dfe_fetcher_core::batch::Lease> = Arc::new(
            dfe_fetcher::driver::GuardLease(Arc::clone(self.pipeline_state.memory_guard())),
        );
        let shape = match spec.kind {
            SourceKind::Rest(instance) => {
                let profile = dfe_fetcher_rest::profile::bound::resolve_profile(
                    &instance,
                    dfe_fetcher::profiles::shipped(),
                )?;
                rest_source(
                    &profile,
                    &instance,
                    id,
                    self.http_client.clone(),
                    &self.exchange_clients,
                )?
            }
            SourceKind::Db(instance) => Box::new(
                DbShape::from_instance(&instance, id, &lease)
                    .map_err(|e| anyhow::anyhow!("sources.db.{id}: {e}"))?,
            ),
            SourceKind::File(instance) => {
                let instance = cursor::with_default_tail_data_dirs(
                    &instance,
                    &self.cursor_dir,
                    &self.instance_id,
                    id,
                );
                Box::new(
                    FileShape::from_instance(&instance, id, &lease)
                        .map_err(|e| anyhow::anyhow!("sources.file.{id}: {e}"))?,
                )
            }
        };
        // A scheduled source's cursor advances only once its records are delivered.
        self.pipeline_state.publish_guarantee(
            "scheduled",
            Some(&IntakeAcks {
                kind: scalo::transport::AckKind::Pull,
                enabled: true,
            }),
        );
        Ok(Driver::new(DriverParts {
            shape,
            connection_id: id.to_owned(),
            instance_id: self.instance_id.clone(),
            shared_config: self.pipeline_state.shared_config(),
            emitter: Emitter::new(
                Arc::clone(&self.pipeline_state),
                Arc::clone(&self.metrics),
                spec.in_flight,
            ),
            pressure: self.pressure.clone(),
            memory_guard: Arc::clone(self.pipeline_state.memory_guard()),
            checkpoints: self.checkpoints.clone(),
            metrics: Arc::clone(&self.metrics),
            shutdown: cancel,
        }))
    }
}

/// Main service loop -- called by the ServiceApp lifecycle after logging and config.
async fn run_fetcher_service(
    _common: &CommonArgs,
    config: Config,
    mut runtime: ServiceRuntime,
) -> anyhow::Result<()> {
    let mut config = config;

    // Resolve env:/vault: spec strings on opt-in config fields before
    // anyone reads them. See `config::resolve` for the spec syntax.
    dfe_fetcher::config::resolve::resolve_config_specs(&mut config).await?;

    // Register config in the global config registry (enables /config debug endpoint)
    config.register_in_registry();
    config.health.apply();

    // Log startup configuration at debug level for observability
    debug!(
        sources_enabled = config.sources.any_enabled(),
        scheduler_interval_secs = config.scheduler.default_interval_secs,
        scheduler_jitter_pct = config.scheduler.jitter_percent,
        scheduler_max_concurrent = config.scheduler.max_concurrent_fetches,
        output_type = config.output.output_type.as_str(),
        output_topic_suffix = config.topic_suffix(),
        cursor_dir = %config.cursor.directory,
        cursor_window_hours = config.cursor.default_window_hours,
        dlq_enabled = config.dlq.enabled,
        config_reload_secs = config.config_reload_secs,
        "Startup configuration"
    );
    // Use ServiceRuntime's pre-wired MetricsManager (already started, serving /metrics)
    // and shutdown token (signal handler already installed with K8s pre-stop delay).
    let shutdown_token = runtime.shutdown.clone();
    tokio::spawn(dfe_fetcher::health::log_changes(shutdown_token.clone()));

    // The fetcher's own metric descriptions go to the global recorder, and the
    // service metric set to the runtime's manager.
    let metrics = Arc::new(Metrics::with_dfe(&runtime.metrics));

    // Seed the self-normalised fetch-pressure denominator (scheduler semaphore
    // size). Lets the scaling engine read `active_fetches / concurrency_cap`
    // without an unguessable per-env target.
    metrics.set_concurrency_cap(config.scheduler.max_concurrent_fetches);

    // Create and run the pipeline orchestrator
    // Box::pin: the future holds a whole Config, which is past clippy's
    // large-future threshold.
    let orchestrator = Box::pin(Orchestrator::new(
        config.clone(),
        metrics.clone(),
        Arc::clone(&runtime.memory_guard),
        shutdown_token.clone(),
    ))
    .await?;
    let pipeline_state = orchestrator.state();

    // Start config hot-reload
    // Keep handle alive for entire application lifetime (dropping stops the reloader)
    let _reloader_handle = {
        let config_path_str = config.config_path.clone();
        let shared_config = orchestrator.shared_config();

        let reloader_config = ReloaderConfig {
            config_path: config.config_path.as_ref().map(PathBuf::from),
            poll_interval: Duration::from_secs(config.config_reload_secs.max(5)),
            periodic_interval: if config.config_reload_secs > 0 {
                Duration::from_secs(config.config_reload_secs)
            } else {
                Duration::ZERO
            },
            debounce: Duration::from_millis(500),
            enable_sighup: true,
        };

        let reloader = ConfigReloader::new(
            reloader_config,
            shared_config.clone(),
            move || reload_config_from_path(config_path_str.as_deref()),
            |cfg| {
                cfg.validate()
                    .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
            },
        )
        .with_registry_update("dfe_fetcher");

        let handle = reloader.start();

        if config.config_reload_secs > 0 {
            info!(
                interval_secs = config.config_reload_secs,
                "Config hot-reload enabled (SIGHUP + periodic + file polling)"
            );
        } else {
            info!("Config hot-reload enabled (SIGHUP + file polling)");
        }

        handle
    };

    // Feed the runtime's `/scaling/pressure` once a second with the process's
    // memory and the outbound circuit.
    if let Some(scaling) = runtime.scaling.clone() {
        let state = Arc::clone(&pipeline_state);
        let engine_metrics = Arc::clone(&metrics);
        let shutdown = shutdown_token.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let mg = state.memory_guard();
                        let used = mg.current_bytes();
                        let limit = mg.limit_bytes();
                        let circuit_open = !state.output_healthy();
                        scaling.set_component("buffer_depth", buffer_depth(used, limit));
                        scaling.set_memory(used, limit);
                        scaling.set_circuit_open(circuit_open);
                        // Keep the per-tick scaling gauges current for KEDA's
                        // Prometheus scaler (fetch_pressure / throttle_ratio).
                        engine_metrics.update_rate_gauge();
                    }
                    () = shutdown.cancelled() => break,
                }
            }
        });
    }

    // The server is already started by run_app(), so only the readiness check
    // is added here.
    {
        let ready_state = Arc::clone(&pipeline_state);
        // /readyz fails on this or on an unhealthy component of scalo's registry.
        runtime
            .metrics
            .set_readiness_check(move || ready_state.probe_ready());
        debug!("Metrics readiness wired");
    }

    // Derive instance identity for cursor isolation
    let instance_id = derive_instance_id(&config);
    info!(instance_id, "Fetcher instance identity");
    if let Some(message) = unset_instance_id_warning(&config) {
        warn!(instance_id, "{message}");
    }

    // Resolve cursor directory: explicit config > config file's parent > current dir
    let cursor_dir = if config.cursor.directory.is_empty() {
        let fallback = config
            .config_path
            .as_ref()
            .and_then(|p| {
                std::path::Path::new(p)
                    .parent()
                    .map(|d| d.to_string_lossy().to_string())
            })
            .unwrap_or_else(|| ".".to_string());
        warn!(
            fallback_dir = %fallback,
            "cursor.directory not set -- falling back to config file directory. \
             Set cursor.directory to a PVC-backed path for pod restart persistence."
        );
        fallback
    } else {
        config.cursor.directory.clone()
    };

    // Create cursor store for incremental fetching
    let cursor_store: Option<Arc<dyn cursor::CursorStore>> =
        Some(Arc::new(cursor::file::FileCursorStore::new(&cursor_dir)));

    // Create scheduler (reads interval/jitter/window_hours from shared_config per tick)
    let scheduler = Scheduler::new(
        &config.scheduler,
        orchestrator.shared_config(),
        cursor_store.clone(),
        instance_id.clone(),
    );

    // One Driver per connection, all sharing the memory guard's pressure
    // latch so a buffer that grows anywhere pauses polling everywhere.
    let pressure = build_pressure(&config, pipeline_state.memory_guard())?;
    let factory = DriverFactory {
        instance_id: instance_id.clone(),
        cursor_dir: PathBuf::from(&cursor_dir),
        pipeline_state: Arc::clone(&pipeline_state),
        metrics: Arc::clone(&metrics),
        pressure: pressure.clone(),
        // Framework drivers commit unit checkpoints to the same store the
        // scheduler keeps its window cursors in.
        checkpoints: cursor_store,
        http_client: dfe_fetcher_rest::http_client(&config.rest_client.tls)?,
        // One client per token endpoint origin, built on first use.
        exchange_clients: dfe_fetcher_rest::exchange_clients(&config.rest_client.tls)?,
    };
    let ready_state = Arc::clone(&pipeline_state);
    let sources = scheduler.start_sources(
        factory,
        &config,
        Arc::clone(&metrics),
        Arc::new(move || ready_state.is_ready()),
        shutdown_token.clone(),
    )?;

    // The ingest listener (for container extractors posting over HTTP), the
    // container extractors and Vector, kept on the live config. A listener that
    // cannot bind leaves its intake dead while the pod reads Ready, so the
    // process drains, stops and exits non-zero to be restarted.
    let mut intakes = Intakes::new(
        Arc::clone(&pipeline_state),
        Arc::clone(&metrics),
        pressure.clone(),
        shutdown_token.clone(),
    );
    let started = intakes.apply(&config).await;
    let intakes = match started {
        Ok(()) => {
            let shared = pipeline_state.shared_config();
            tokio::spawn(intakes.watch(shared))
        }
        Err(e) => {
            error!(
                error = with_causes(&*e),
                "An intake failed to start: shutting down to exit non-zero"
            );
            shutdown_token.cancel();
            tokio::spawn(async move {
                if let Err(close) = intakes.close().await {
                    warn!(error = with_causes(&*close), "Error stopping the intakes");
                }
                Err(e)
            })
        }
    };

    // The outputs close only after the fetch tasks and drivers stop, so a flush in
    // flight can finish.
    let run = orchestrator.run(sources.shutdown()).await;

    // Before any exit: process::exit skips drops, leaving the managed Vector
    // containers running and their inline configs on disk.
    shutdown_token.cancel();
    let intakes = intakes.await;
    if let Err(e) = run {
        error!(error = with_causes(&e), "Pipeline error");
        if let Ok(Err(e)) = &intakes {
            error!(error = with_causes(&**e), "An intake ended with an error");
        }
        std::process::exit(1);
    }
    intakes.map_err(|e| anyhow::anyhow!("intake task: {e}"))??;

    info!("Shutdown complete");
    Ok(())
}

/// The text of `e` and of each cause under it that the text before it doesn't
/// end with.
fn with_causes(e: &dyn std::error::Error) -> String {
    let mut text = e.to_string();
    let mut under = e.source();
    while let Some(cause) = under {
        let why = cause.to_string();
        if !text.ends_with(&why) {
            text.push_str(": ");
            text.push_str(&why);
        }
        under = cause.source();
    }
    text
}

/// The fetcher's one scaling component. The memory gate and the output circuit
/// act on the score by themselves.
fn scaling_components() -> Vec<ScalingComponent> {
    vec![ScalingComponent::new("buffer_depth", 1.0, 1.0)]
}

/// The share of the memory guard's limit the process uses, 0 when it has no limit.
fn buffer_depth(used: u64, limit: u64) -> f64 {
    if limit == 0 {
        return 0.0;
    }
    used as f64 / limit as f64
}

/// The pressure latch framework drivers gate on: the memory guard as the one
/// HARD source under the configured hysteresis, or `None` when the brake is
/// off.
fn build_pressure(
    config: &Config,
    guard: &Arc<MemoryGuard>,
) -> anyhow::Result<Option<Arc<UnifiedPressure>>> {
    let Some(hysteresis) = config.self_regulation.hysteresis()? else {
        info!("self-regulation brake disabled; framework sources never pause for memory pressure");
        return Ok(None);
    };
    let sources: Vec<Arc<dyn PressureSource>> =
        vec![Arc::new(MemoryPressureSource::new(Arc::clone(guard))) as Arc<dyn PressureSource>];
    info!(
        pause_above = hysteresis.pause_above,
        resume_below = hysteresis.resume_below,
        "self-regulation brake armed for framework sources"
    );
    Ok(Some(Arc::new(UnifiedPressure::new(sources, hysteresis))))
}

/// Reload configuration from the original config path.
fn reload_config_from_path(
    config_path: Option<&str>,
) -> std::result::Result<Config, Box<dyn std::error::Error + Send + Sync>> {
    let placeholder = Config {
        config_path: config_path.map(String::from),
        ..Config::default()
    };
    let config = reload_config(&placeholder)
        .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?;
    config.report_unknown_keys();

    security::config_changed("config_reload", "system", "configuration reloaded");
    Ok(config)
}

#[cfg(test)]
// Matches the library crate's test posture (src/lib.rs): an assertion reads
// better than a match on a Result the test would fail on anyway.
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use scalo::lifecycle::WorkState;
    use scalo::version_check::VersionCheckConfig;

    /// The env opt-out the charts render from the app's own prefix.
    const ENABLED_VAR: &str = "DFE_FETCHER_VERSION_CHECK__ENABLED";

    /// Serialises the tests that set process-wide env vars.
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn an_error_is_logged_with_its_causes() {
        let full = || std::io::Error::other("the disk is full");
        let quoted = dfe_fetcher::Error::from(full());
        let wrapped = anyhow::Error::from(full())
            .context("a part")
            .context("the reader ended");
        for (logged, wanted) in [
            (with_causes(&quoted), "I/O error: the disk is full"),
            (
                with_causes(&*wrapped),
                "the reader ended: a part: the disk is full",
            ),
        ] {
            assert_eq!(logged, wanted);
        }
    }

    /// A CPU limit under 2 leaves tokio one worker, and a call that blocks it stops `/livez` answering.
    #[test]
    #[allow(unsafe_code)]
    fn a_blocked_worker_leaves_another_for_the_probes() {
        let _guard = ENV_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // SAFETY: test-only, serialised by ENV_LOCK
        unsafe { std::env::set_var("TOKIO_WORKER_THREADS", "1") };
        let runtime = async_runtime().expect("the runtime builds");
        // SAFETY: test-only, serialised by ENV_LOCK
        unsafe { std::env::remove_var("TOKIO_WORKER_THREADS") };

        let (blocked, started) = std::sync::mpsc::channel();
        let (release, held) = std::sync::mpsc::channel::<()>();
        runtime.spawn(async move {
            let _ = blocked.send(());
            let _ = held.recv();
        });
        started.recv().expect("the blocking task starts");

        let (answer, probe) = std::sync::mpsc::channel();
        runtime.spawn(async move {
            let _ = answer.send(());
        });
        let answered = probe.recv_timeout(Duration::from_secs(5));
        drop(release);
        assert!(
            answered.is_ok(),
            "{} worker(s): the probe task waited on the blocked one",
            runtime.metrics().num_workers()
        );
    }

    /// The version check `ServiceRuntime::build` resolves after `load_config`
    /// reads `yaml` as the `--config` file, with the env opt-out at `enabled`.
    ///
    /// The cascade is a process-global `OnceLock`, so each caller needs its own
    /// process, which nextest gives every test.
    #[allow(unsafe_code)]
    fn resolved_version_check(yaml: &str, enabled: Option<&str>) -> VersionCheckConfig {
        let _guard = ENV_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("fetcher.yaml");
        std::fs::write(&path, yaml).expect("write config");
        let path = path.to_str().expect("utf-8 path");

        // SAFETY: test-only, serialised by ENV_LOCK
        unsafe {
            match enabled {
                Some(v) => std::env::set_var(ENABLED_VAR, v),
                None => std::env::remove_var(ENABLED_VAR),
            }
        }
        let app = App::parse_from(["dfe-fetcher", "--config", path]);
        // run_app sets the cascade up from --config before load_config.
        scalo::config::setup(app.common_args().to_config_options(app.env_prefix()))
            .expect("cascade sets up");
        app.load_config(Some(path)).expect("config loads");
        let resolved =
            VersionCheckConfig::from_cascade_or(app.name(), "0.0.0", app.version_check_defaults());
        // SAFETY: test-only, serialised by ENV_LOCK
        unsafe { std::env::remove_var(ENABLED_VAR) };
        resolved
    }

    /// An idle fetcher reads near 0 and a buffer that fills the guard's limit
    /// reads 100, whatever `memory.limit_bytes` is.
    #[test]
    fn buffer_depth_pressure_follows_the_guard_limit() {
        let cases: [(&str, u64, u64, f64); 5] = [
            (
                "idle",
                14_225_408,
                684_510_412,
                100.0 * 14_225_408.0 / 684_510_412.0,
            ),
            ("half full", 50, 100, 50.0),
            ("full", 100, 100, 100.0),
            ("over the limit", 500, 100, 100.0),
            ("no limit", 14_225_408, 0, 0.0),
        ];
        for (name, used, limit, expected) in cases {
            let pressure = scalo::scaling::ScalingPressure::new(
                scalo::scaling::ScalingPressureConfig::default(),
                scaling_components(),
            );
            pressure.set_component("buffer_depth", buffer_depth(used, limit));
            let got = pressure.calculate();
            assert!((got - expected).abs() < 1e-9, "{name}: {got} != {expected}");
        }
    }

    /// The runtime builds the pipeline's guard from `memory`, so the file's
    /// limit has to reach it through the cascade. Nextest gives each test its
    /// own process, and the cascade is set once a process.
    #[test]
    fn the_memory_limit_in_the_file_reaches_the_pipelines_guard() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("fetcher.yaml");
        std::fs::write(&path, "memory:\n  limit_bytes: 123456789\n").expect("write config");
        let path = path.to_str().expect("utf-8 path");
        let app = App::parse_from(["dfe-fetcher", "--config", path]);
        scalo::config::setup(app.common_args().to_config_options(app.env_prefix()))
            .expect("cascade sets up");
        let config = app.load_config(Some(path)).expect("config loads");
        assert_eq!(config.unknown_keys, [] as [String; 0]);
        // What `ServiceRuntime::build` does for `runtime.memory_guard`.
        let guard = Arc::new(scalo::memory::MemoryGuard::new(
            scalo::memory::MemoryGuardConfig::from_cascade().expect("memory section"),
        ));
        let state = dfe_fetcher::pipeline::PipelineState::new(
            dfe_fetcher::config::SharedConfig::new(config),
            Arc::new(Metrics::new()),
            None,
            CancellationToken::new(),
        )
        .expect("pipeline state")
        .with_memory_guard(guard);
        assert_eq!(state.memory_guard().limit_bytes(), 123_456_789);
    }

    /// `metrics-manifest` builds a bare manager and calls `register_metrics`,
    /// so the catalogue holds the fetcher's metrics only if the app overrides it.
    #[test]
    fn register_metrics_fills_the_manifest_catalogue() {
        let manager =
            scalo::metrics::MetricsManager::with_config(scalo::metrics::MetricsConfig::offline(""));
        // A fresh manager already lists the series scalo's own modules write.
        let listed_before = manager.registry().manifest().metrics.len();

        App::parse_from(["dfe-fetcher"]).register_metrics(&manager);

        let names: Vec<String> = manager
            .registry()
            .manifest()
            .metrics
            .into_iter()
            .map(|d| d.name)
            .collect();
        assert!(
            names.len() > listed_before,
            "register_metrics added nothing to the catalogue"
        );
        for expected in ["records_received_total", "transport_sent_total"] {
            assert!(
                names.iter().any(|n| n == expected),
                "{expected} missing from the catalogue: {names:?}"
            );
        }
    }

    #[test]
    fn version_check_env_opt_out_stops_the_check() {
        let resolved = resolved_version_check("{}\n", Some("false"));
        assert!(
            !resolved.enabled,
            "{ENABLED_VAR}=false must stop the check under --config"
        );
    }

    #[test]
    fn version_check_config_file_opt_out_stops_the_check() {
        let resolved = resolved_version_check("version_check:\n  enabled: false\n", None);
        assert!(
            !resolved.enabled,
            "version_check.enabled: false in the --config file must stop the check"
        );
    }

    #[test]
    fn version_check_stays_on_by_default() {
        let resolved = resolved_version_check("{}\n", None);
        assert!(resolved.enabled, "phone-home is on unless opted out");
        assert_eq!(resolved.api_url, "https://releases.hyperi.io/api/v1/check");
        let exception = resolved
            .tls
            .exception
            .expect("the releases endpoint's public CA chain needs an exception on cnsa2");
        assert_eq!(
            exception.names(scalo::tls::ExceptionAxis::Signatures),
            ["public_pki"]
        );
    }

    /// A bus output with a broker, so the active half of the first test has a
    /// transport to name. Neither test is about the transport itself.
    const OUTPUT: &str = "output:\n  type: kafka\n  kafka:\n    brokers: [localhost:9092]\n";

    /// The loop scalo's idle gate runs: re-read the config through the app's
    /// own `load_config`, then ask `work_state` again.
    fn state_of(app: &App, path: &std::path::Path) -> WorkState {
        let config = app
            .load_config(Some(path.to_str().expect("utf-8 path")))
            .expect("config loads");
        app.work_state(&config)
    }

    /// A fetcher with nothing to poll and nothing to receive idles rather than
    /// refusing, and the first enabled source takes it out of idle. The gate
    /// re-reads the config through this same `load_config`, so the predicate
    /// sees a rewritten file exactly as a fresh start would.
    #[test]
    fn the_first_enabled_source_takes_the_fetcher_out_of_idle() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("fetcher.yaml");
        let no_work =
            format!("{OUTPUT}ingest:\n  enabled: false\nsources:\n  aws:\n    enabled: false\n");
        let with_source = format!(
            "{OUTPUT}ingest:\n  enabled: false\nsources:\n  aws:\n    enabled: true\n    region: us-east-1\n    credential_secret: \"vault:kv/data/aws:credentials\"\n"
        );
        std::fs::write(&path, &no_work).expect("write config");

        let app = App::parse_from(["dfe-fetcher", "--config", path.to_str().expect("utf-8")]);

        let idle = state_of(&app, &path);
        assert!(
            idle.is_idle(),
            "no enabled source idles, it does not refuse"
        );
        assert_eq!(
            idle.reason(),
            Some(
                "no enabled sources, container extractors, vector receiver, ingest listener or signed files"
            )
        );

        std::fs::write(&path, &with_source).expect("rewrite config");

        assert_eq!(
            state_of(&app, &path),
            WorkState::Active,
            "the first enabled source gives the fetcher work"
        );
    }

    /// The shape a fetcher is deployed in before anything gives it a source: an
    /// empty config file, no transport named, no listener. `load_config`
    /// validates, so this covers the default bus output with no broker too.
    #[test]
    fn the_default_configuration_loads_and_idles() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("fetcher.yaml");
        std::fs::write(&path, "{}\n").expect("write config");

        let app = App::parse_from(["dfe-fetcher", "--config", path.to_str().expect("utf-8")]);

        let state = state_of(&app, &path);
        assert!(
            state.is_idle(),
            "a fetcher deployed with no sources idles, it does not refuse"
        );
        assert_eq!(
            state.reason(),
            Some(
                "no enabled sources, container extractors, vector receiver, ingest listener or signed files"
            )
        );
    }

    /// A config that fails validation never reaches `on_config_loaded`, so the
    /// load error names the misspelt section the operator would otherwise not
    /// see. `config-check` prints it as it goes and leaves the error as it is.
    #[test]
    fn a_refused_config_names_its_misspelt_section() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("fetcher.yaml");
        let path = path.to_str().expect("utf-8");
        std::fs::write(
            path,
            "scheduler:\n  default_interval_secs: 0\nsourcess: {}\n",
        )
        .expect("write config");

        for (command, named) in [("run", true), ("config-check", false)] {
            let app = App::parse_from(["dfe-fetcher", "--config", path, command]);
            let err = app
                .load_config(Some(path))
                .expect_err("a zero interval is refused")
                .to_string();
            assert!(err.contains("default_interval_secs"), "{command}: {err}");
            assert_eq!(err.contains("sourcess"), named, "{command}: {err}");
        }
    }

    /// A source's fingerprint moves with any setting its driver is built
    /// from, a secret included, and with nothing else: the reload rebuilds
    /// exactly the sources a restart would build differently.
    #[test]
    fn a_source_fingerprint_moves_with_its_own_settings_only() {
        let prints = |config: &Config| -> std::collections::BTreeMap<String, u64> {
            plan_sources(config)
                .expect("plans")
                .into_iter()
                .map(|p| (p.id, p.fingerprint))
                .collect()
        };
        let mut config = Config::default();
        config
            .sources
            .rest
            .insert("api".into(), RestInstance::default());
        let db = DbInstance {
            enabled: true,
            ..DbInstance::default()
        };
        config.sources.db.insert("pg".into(), db);
        let base = prints(&config);
        assert_eq!(base.keys().collect::<Vec<_>>(), ["api", "pg"]);
        assert_eq!(prints(&config), base, "the same config plans the same");

        let mut unrelated = config.clone();
        unrelated.scheduler.default_interval_secs += 1;
        assert_eq!(prints(&unrelated), base, "a global edit rebuilds nothing");

        let mut secret = config.clone();
        if let Some(pg) = secret.sources.db.get_mut("pg") {
            pg.connection_string = scalo::SensitiveString::from("postgres://elsewhere");
        }
        let moved = prints(&secret);
        assert_eq!(moved["api"], base["api"], "a sibling is untouched");
        assert_ne!(
            moved["pg"], base["pg"],
            "a changed secret rebuilds its source"
        );

        let mut in_flight = config.clone();
        in_flight.accumulate.in_flight += 1;
        let moved = prints(&in_flight);
        assert!(
            base.iter().all(|(id, print)| moved[id] != *print),
            "a setting every driver bakes in rebuilds them all"
        );
    }
}

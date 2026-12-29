// Project:   dfe-fetcher
// File:      crates/fetcher/tests/smoke.rs
// Purpose:   Mandatory startup smoke tests (always run, never #[ignore])
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![allow(clippy::unwrap_used, clippy::expect_used)]

use bytes::Bytes;
use dfe_fetcher::config::Config;
use dfe_fetcher::metrics::Metrics;

/// The default config with its DLQ spool under `dir`. The default spool path
/// is the container's mount, which a build host cannot create, and an enabled
/// DLQ that cannot start fails the pipeline.
fn default_config_spooling_under(dir: &std::path::Path) -> Config {
    let mut config = Config::default();
    config.dlq.file.path = dir.join("dlq");
    config
}

/// Verify Orchestrator::new() completes without panic for a default config.
/// This catches init-time panics (missing fields, bad defaults, type mismatches)
/// that would cause a production outage on deploy.
#[tokio::test]
async fn test_startup_orchestrator_boots_with_default_config() {
    use std::sync::Arc;
    use tokio_util::sync::CancellationToken;

    let spool = tempfile::tempdir().unwrap();
    let config = default_config_spooling_under(spool.path());
    let metrics = Arc::new(Metrics::new());
    let shutdown = CancellationToken::new();

    // Default config has no Kafka brokers, so Orchestrator should start
    // without output transports (info log: "No output transports configured")
    let result = Box::pin(dfe_fetcher::pipeline::Orchestrator::new(
        config,
        metrics,
        std::sync::Arc::new(scalo::memory::MemoryGuard::new(
            scalo::memory::MemoryGuardConfig::default(),
        )),
        shutdown.clone(),
    ))
    .await;

    assert!(
        result.is_ok(),
        "Orchestrator::new should succeed with default config: {:?}",
        result.err()
    );

    let orchestrator = result.unwrap();
    let state = orchestrator.state();

    // No output configured, so nothing can report unhealthy.
    assert!(state.output_healthy(), "no output = nothing to fail");

    // Config should be accessible
    let config = state.config();
    assert_eq!(config.scheduler.default_interval_secs, 300);
}

/// Verify PipelineState can be created, used for enrichment, and doesn't panic
/// when the extractor sink delivers without an output manager.
#[tokio::test]
async fn test_startup_pipeline_state_no_output() {
    use std::sync::Arc;

    let spool = tempfile::tempdir().unwrap();
    let config = default_config_spooling_under(spool.path());
    let shared = dfe_fetcher::config::SharedConfig::new(config);
    let metrics = Arc::new(Metrics::new());

    let state = Arc::new(
        dfe_fetcher::pipeline::PipelineState::new(
            shared,
            Arc::clone(&metrics),
            None,
            tokio_util::sync::CancellationToken::new(),
        )
        .expect("PipelineState::new should succeed"),
    );

    // Enrichment should work without output
    let raw = Bytes::from(r#"{"test":true}"#);
    let dfe_fetcher::pipeline::Enriched::One(enriched, dfe_fetcher_core::batch::Tenancy::Stamped) =
        state.enrich_record(raw.clone(), "test", "test.source")
    else {
        panic!("an object is stamped as one row");
    };
    let parsed: serde_json::Value = serde_json::from_slice(&enriched).unwrap();
    assert_eq!(parsed["test"], true);
    assert!(parsed["_timestamp_fetcher"].is_number());
    assert_eq!(parsed["_source"], "test");
    assert!(parsed["_source_fetcher"].is_string());

    // Deliver should fail gracefully (no output configured)
    let sink = dfe_fetcher::extractor::ExtractorSink::new(state, metrics);
    let result = sink
        .deliver([dfe_fetcher::extractor::Arrival {
            source: "test",
            fetcher_source: "test.source",
            topic: "test-topic",
            payload: raw,
        }])
        .await;
    assert!(
        result.is_err(),
        "deliver should fail without output transport"
    );
}

/// Verify the Scheduler can be created and computes intervals correctly
/// without needing any runtime resources.
#[test]
fn test_startup_scheduler_creation() {
    let config = Config::default();
    let shared = dfe_fetcher::config::SharedConfig::new(config);
    let scheduler_config = dfe_fetcher::config::SchedulerConfig::default();

    let scheduler =
        dfe_fetcher::scheduler::Scheduler::new(&scheduler_config, shared, None, "test-id".into());

    let interval = scheduler.effective_interval(None);
    // Default 300s + up to 10% jitter = 300-330s
    assert!(interval.as_secs() >= 300);
    assert!(interval.as_secs() <= 330);
}

// Project:   dfe-fetcher
// File:      crates/fetcher/tests/integration/output_kafka.rs
// Purpose:   Output Kafka round-trip integration test (live -> docker fallback)
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Output Kafka round-trip in **integration** mode (not e2e).
//!
//! Runs automatically when a Kafka broker is reachable:
//! - Live: `KAFKA_BROKERS` etc. set in `.env` or environment
//! - Docker fallback: `localhost:19092` (dfe-docker infra profile)
//!
//! Skips cleanly with `eprintln!` when NO broker path exists at all -- no live
//! broker and no container runtime -- so the suite still passes on a laptop
//! without infra. `common::require_kafka_path_in_ci` turns that same case into
//! a hard failure under CI, where a container runtime is promised.
//!
//! Once `acquire_kafka()` has returned a broker, every subsequent failure fails
//! the test. A transport that will not initialise, a produce that times out and
//! a consumer that cannot subscribe are all defects in what these tests cover,
//! not environment gaps, so none of them may be downgraded to a skip.

use crate::common::{self, ConsumeCeilings};

use std::collections::HashSet;
use std::sync::Arc;

use bytes::Bytes;
use chrono::Utc;
use serde_json::{Value, json};

use dfe_fetcher::config::{Config, OutputConfig, OutputType, SharedConfig};
use dfe_fetcher::metrics::Metrics;
use dfe_fetcher::pipeline::PipelineState;

/// The frames that parse as JSON records.
fn records(frames: &[Vec<u8>]) -> impl Iterator<Item = Value> + '_ {
    frames.iter().filter_map(|f| serde_json::from_slice(f).ok())
}

/// Round-trip a single message: produce via OutputManager, consume via raw KafkaTransport.
#[tokio::test]
async fn test_output_kafka_single_message_roundtrip() {
    let Some((kf, _holder)) = common::acquire_kafka("output-kafka-single-message-roundtrip").await
    else {
        eprintln!("Skipping: no live Kafka and Docker unavailable for testcontainer");
        return;
    };
    let topic = common::test_topic("integration-single");
    kf.create_topic(&topic).await;

    let output_config = OutputConfig {
        output_type: OutputType::Kafka,
        kafka: Some(kf.to_scalo_config()),
        grpc: None,
        topic_suffix: None,
        ..Default::default()
    };
    let legacy = dfe_fetcher::config::KafkaConfig::default();

    let output = dfe_fetcher::output::OutputManager::new(&output_config, &legacy)
        .await
        .unwrap_or_else(|e| panic!("OutputManager init against {}: {e}", kf.brokers));

    // Send 1 message
    let payload = serde_json::to_vec(&json!({
        "test": "single-roundtrip",
        "timestamp": Utc::now().to_rfc3339(),
    }))
    .unwrap();

    if let Err(e) = output.send_all(&topic, Bytes::from(payload)).await {
        output.close_all().await;
        panic!("produce to {topic} on {}: {e}", kf.brokers);
    }
    output.close_all().await;

    // The read panics, naming the step, unless the record comes back.
    let group = format!("integration-single-{}", Utc::now().timestamp_millis());
    common::consume_until(
        &kf,
        &topic,
        &group,
        ConsumeCeilings::default(),
        "the single-roundtrip record",
        |frames| records(frames).any(|r| r["test"] == "single-roundtrip"),
    )
    .await;
}

/// Pipeline-level round-trip: enrichment fields appear in delivered payload.
#[tokio::test]
async fn test_output_kafka_pipeline_enrichment_roundtrip() {
    let Some((kf, _holder)) =
        common::acquire_kafka("output-kafka-pipeline-enrichment-roundtrip").await
    else {
        eprintln!("Skipping: no live Kafka and Docker unavailable for testcontainer");
        return;
    };
    let topic = common::test_topic("integration-enrich");
    kf.create_topic(&topic).await;

    let mut config = Config::default();
    config.output = OutputConfig {
        output_type: OutputType::Kafka,
        kafka: Some(kf.to_scalo_config()),
        grpc: None,
        topic_suffix: Some(String::new()), // no suffix -- use topic as-is
        ..Default::default()
    };

    // The test is of the output: the default DLQ spools to the container's
    // mount, which a build host cannot create.
    config.dlq.enabled = false;
    let shared = SharedConfig::new(config);
    let metrics = Arc::new(Metrics::new());

    let output = dfe_fetcher::output::OutputManager::new(&shared.get().output, &shared.get().kafka)
        .await
        .unwrap_or_else(|e| panic!("OutputManager init against {}: {e}", kf.brokers));

    let state = Arc::new(
        PipelineState::new(
            shared,
            Arc::clone(&metrics),
            Some(output),
            tokio_util::sync::CancellationToken::new(),
        )
        .expect("pipeline state"),
    );

    // Deliver via the extractor sink, which enriches on the way through. No
    // suffix, so the DFE source is the topic itself.
    let raw = Bytes::from(r#"{"eventName":"CreateUser","severity":"high"}"#);

    dfe_fetcher::extractor::ExtractorSink::new(state, metrics)
        .deliver([dfe_fetcher::extractor::Arrival {
            source: &topic,
            fetcher_source: "aws.cloudtrail",
            topic: &topic,
            payload: raw,
        }])
        .await
        .unwrap_or_else(|e| panic!("pipeline deliver to {topic} on {}: {e}", kf.brokers));

    let is_enriched = |r: &Value| {
        r.get("_timestamp_fetcher").is_some()
            && r["_source"] == topic.as_str()
            && r["_source_fetcher"] == "aws.cloudtrail"
            && r["eventName"] == "CreateUser"
    };
    let group = format!("integration-enrich-{}", Utc::now().timestamp_millis());
    let frames = common::consume_until(
        &kf,
        &topic,
        &group,
        ConsumeCeilings::default(),
        "the record enriched with _timestamp_fetcher and _source_fetcher",
        |frames| records(frames).any(|r| is_enriched(&r)),
    )
    .await;

    let enriched = records(&frames)
        .find(is_enriched)
        .expect("the read returns only once the enriched record is in");
    assert!(enriched["_timestamp_fetcher"].is_number());
    assert!(enriched["_timestamp_received"].is_number());
}

/// An autoparsed tail lands a CEF line in Kafka as its fields and a plain
/// line as the `{"line": ...}` row it has always been.
#[cfg(feature = "file-tail")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_autoparsed_tail_lands_a_format_hit_in_kafka_as_its_fields() {
    use dfe_fetcher::driver::{Driver, DriverParts};
    use dfe_fetcher::emit::Emitter;
    use dfe_fetcher_core::batch::{Lease, NoLease};
    use dfe_fetcher_file::{FileInstance, FileShape};
    use std::io::Write as _;

    let Some((kf, _holder)) = common::acquire_kafka("output-kafka-autoparsed-tail").await else {
        eprintln!("Skipping: no live Kafka and Docker unavailable for testcontainer");
        return;
    };
    let topic = common::test_topic("integration-autoparse");
    kf.create_topic(&topic).await;

    let dir = tempfile::TempDir::new().unwrap();
    std::fs::create_dir_all(dir.path().join("logs")).unwrap();
    let mut log = std::fs::File::create(dir.path().join("logs").join("fw.log")).unwrap();
    writeln!(
        log,
        "CEF:0|Acme|Firewall|1.0|100|blocked|5|src=10.0.0.1 act=deny"
    )
    .unwrap();
    writeln!(log, "plain text").unwrap();
    log.flush().unwrap();
    let yaml = format!(
        "topic: {topic}\nautoparse: {{ enabled: true }}\nunits:\n  - unit: logs\n    tail:\n      include: [\"{0}/logs/*.log\"]\n      data_dir: \"{0}/state\"\n      glob_minimum_cooldown_ms: 50\n      decoder: line\n",
        dir.path().display()
    );
    let instance: FileInstance =
        scalo::yaml::from_str(&yaml, "config.yaml", scalo::yaml::Profile::Config).unwrap();

    let mut config = Config::default();
    config.output = OutputConfig {
        output_type: OutputType::Kafka,
        kafka: Some(kf.to_scalo_config()),
        grpc: None,
        topic_suffix: Some(String::new()),
        ..Default::default()
    };
    config.dlq.enabled = false;
    config.sources.file.insert("fw".into(), instance.clone());
    let shared = SharedConfig::new(config.clone());
    let metrics = Arc::new(Metrics::new());
    let output = dfe_fetcher::output::OutputManager::new(&shared.get().output, &shared.get().kafka)
        .await
        .unwrap_or_else(|e| panic!("OutputManager init against {}: {e}", kf.brokers));
    let state = Arc::new(
        PipelineState::new(
            shared.clone(),
            Arc::clone(&metrics),
            Some(output),
            tokio_util::sync::CancellationToken::new(),
        )
        .expect("pipeline state"),
    );

    let lease: Arc<dyn Lease> = Arc::new(NoLease);
    let shape = FileShape::from_instance(&instance, "fw", &lease).unwrap();
    let store = dfe_fetcher::cursor::file::FileCursorStore::new(
        dir.path().join("cursors").to_str().unwrap(),
    );
    let driver = Driver::new(DriverParts {
        shape: Box::new(shape),
        connection_id: "fw".into(),
        instance_id: "inst".into(),
        shared_config: shared,
        emitter: Emitter::new(
            Arc::clone(&state),
            Arc::clone(&metrics),
            config.accumulate.in_flight,
        ),
        pressure: None,
        memory_guard: Arc::clone(state.memory_guard()),
        checkpoints: Some(Arc::new(store)),
        metrics: Arc::clone(&metrics),
        shutdown: tokio_util::sync::CancellationToken::new(),
    });
    let mut tailed = 0;
    for _ in 0..100 {
        tailed += driver.run_tick(None).await.expect("tick").rows;
        if tailed >= 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    driver.stop().await;
    assert_eq!(tailed, 2, "both lines tailed");

    let hit = |r: &Value| r["device_vendor"] == "Acme" && r.get("line").is_none();
    let miss = |r: &Value| r["line"] == "plain text";
    let group = format!("integration-autoparse-{}", Utc::now().timestamp_millis());
    let frames = common::consume_until(
        &kf,
        &topic,
        &group,
        ConsumeCeilings::default(),
        "the CEF line as its fields and the plain line as a line row",
        |frames| records(frames).any(|r| hit(&r)) && records(frames).any(|r| miss(&r)),
    )
    .await;
    let row = records(&frames)
        .find(hit)
        .expect("the read returns only once the hit is in");
    assert_eq!(row["src"], "10.0.0.1", "{row}");
    assert_eq!(row["_source_fetcher"], "fw.logs", "{row}");
}

/// A record routed to a bus destination that names a topic lands on that
/// topic with the output's suffix, not on the topic of the source that
/// fetched it. The engine composes a route as exactly this: a destination
/// naming the target source's bare landing label.
#[tokio::test]
async fn a_routed_record_lands_on_the_destinations_topic() {
    use dfe_fetcher::config::{DestinationSpec, KafkaDestination};
    use dfe_fetcher_core::batch::Outbound;

    let Some((kf, _holder)) = common::acquire_kafka("output-kafka-routed-destination-topic").await
    else {
        eprintln!("Skipping: no live Kafka and Docker unavailable for testcontainer");
        return;
    };
    let origin = common::test_topic("route-origin");
    let target = common::test_topic("route-target");
    let suffix = "_land";
    let origin_topic = format!("{origin}{suffix}");
    let target_topic = format!("{target}{suffix}");
    kf.create_topic(&origin_topic).await;
    kf.create_topic(&target_topic).await;

    let mut config = Config::default();
    config.output = OutputConfig {
        output_type: OutputType::Kafka,
        kafka: Some(kf.to_scalo_config()),
        topic_suffix: Some(suffix.to_string()),
        ..Default::default()
    };
    config.output.destinations.insert(
        "okta".to_string(),
        DestinationSpec {
            grpc: None,
            kafka: Some(KafkaDestination {
                config: None,
                topic: Some(target.clone()),
            }),
        },
    );

    // The test is of the output: the default DLQ spools to the container's
    // mount, which a build host cannot create.
    config.dlq.enabled = false;
    let shared = SharedConfig::new(config);
    let metrics = Arc::new(Metrics::new());
    let output = dfe_fetcher::output::OutputManager::new(&shared.get().output, &shared.get().kafka)
        .await
        .unwrap_or_else(|e| panic!("OutputManager init against {}: {e}", kf.brokers));
    let state = Arc::new(
        PipelineState::new(
            shared,
            Arc::clone(&metrics),
            Some(output),
            tokio_util::sync::CancellationToken::new(),
        )
        .expect("pipeline state"),
    );
    let sink = dfe_fetcher::extractor::ExtractorSink::new(Arc::clone(&state), metrics);

    // The routed record first, then an unrouted marker on the origin's topic:
    // once the marker is read there, the routed record would have been too.
    let route: Arc<[Arc<str>]> = Arc::from([Arc::from("okta")]);
    let report = sink
        .emit(vec![
            Outbound::new(&origin_topic, r#"{"id":"routed"}"#).with_route(route),
            Outbound::new(&origin_topic, r#"{"id":"marker"}"#),
        ])
        .await
        .unwrap_or_else(|e| panic!("emit on {}: {e}", kf.brokers));
    assert_eq!(report.sent, 2, "{report:?}");

    let stamp = Utc::now().timestamp_millis();
    common::consume_until(
        &kf,
        &target_topic,
        &format!("integration-route-target-{stamp}"),
        ConsumeCeilings::default(),
        "the routed record on the destination's topic",
        |frames| records(frames).any(|r| r["id"] == "routed"),
    )
    .await;
    let on_origin = common::consume_until(
        &kf,
        &origin_topic,
        &format!("integration-route-origin-{stamp}"),
        ConsumeCeilings::default(),
        "the unrouted marker on the origin's topic",
        |frames| records(frames).any(|r| r["id"] == "marker"),
    )
    .await;
    assert!(
        !records(&on_origin).any(|r| r["id"] == "routed"),
        "the routed record also landed on the origin's topic {origin_topic}"
    );
}

/// Multiple messages: produce N, consume N, all distinct.
#[tokio::test]
async fn test_output_kafka_batch_roundtrip() {
    let Some((kf, _holder)) = common::acquire_kafka("output-kafka-batch-roundtrip").await else {
        eprintln!("Skipping: no live Kafka and Docker unavailable for testcontainer");
        return;
    };
    let topic = common::test_topic("integration-batch");
    kf.create_topic(&topic).await;

    let output_config = OutputConfig {
        output_type: OutputType::Kafka,
        kafka: Some(kf.to_scalo_config()),
        grpc: None,
        topic_suffix: None,
        ..Default::default()
    };
    let legacy = dfe_fetcher::config::KafkaConfig::default();

    let output = dfe_fetcher::output::OutputManager::new(&output_config, &legacy)
        .await
        .unwrap_or_else(|e| panic!("OutputManager init against {}: {e}", kf.brokers));

    const N: u64 = 10;
    for i in 0..N {
        let payload = serde_json::to_vec(&json!({"seq": i, "tag": "batch-test"})).unwrap();
        if let Err(e) = output.send_all(&topic, Bytes::from(payload)).await {
            output.close_all().await;
            panic!("produce message {i} to {topic} on {}: {e}", kf.brokers);
        }
    }

    output.close_all().await;

    let seqs = |frames: &[Vec<u8>]| -> HashSet<u64> {
        records(frames)
            .filter(|r| r["tag"] == "batch-test")
            .filter_map(|r| r["seq"].as_u64())
            .collect()
    };
    let group = format!("integration-batch-{}", Utc::now().timestamp_millis());
    let frames = common::consume_until(
        &kf,
        &topic,
        &group,
        ConsumeCeilings::default(),
        &format!("{N} distinct batch-test records"),
        |frames| seqs(frames).len() >= N as usize,
    )
    .await;

    assert_eq!(
        seqs(&frames),
        (0..N).collect::<HashSet<u64>>(),
        "every sequence number arrives"
    );
}

/// `close_all()` is idempotent: closing an active transport twice must not
/// panic. The transport is asserted active first, because a "does not panic"
/// test over a transport that never connected proves nothing.
#[tokio::test]
async fn test_output_manager_close_when_already_closed() {
    let Some((kf, _holder)) =
        common::acquire_kafka("output-manager-close-when-already-closed").await
    else {
        eprintln!("Skipping: no live Kafka and Docker unavailable for testcontainer");
        return;
    };
    let topic = common::test_topic("integration-close");
    kf.create_topic(&topic).await;

    let output_config = OutputConfig {
        output_type: OutputType::Kafka,
        kafka: Some(kf.to_scalo_config()),
        grpc: None,
        topic_suffix: None,
        ..Default::default()
    };
    let legacy = dfe_fetcher::config::KafkaConfig::default();

    let output = dfe_fetcher::output::OutputManager::new(&output_config, &legacy)
        .await
        .unwrap_or_else(|e| panic!("OutputManager init against {}: {e}", kf.brokers));

    // Send one message so the producer is in active state, then close twice.
    let payload = serde_json::to_vec(&json!({"closing": "test"})).unwrap();
    if let Err(e) = output.send_all(&topic, Bytes::from(payload)).await {
        output.close_all().await;
        panic!("produce to {topic} on {}: {e}", kf.brokers);
    }

    // The double-close below only means something over a live transport.
    assert!(
        output.defaults_healthy(),
        "transport must be healthy after a successful produce, else the \
         double-close below closes nothing"
    );

    output.close_all().await;
    output.close_all().await; // Second close should be a no-op, not panic
}

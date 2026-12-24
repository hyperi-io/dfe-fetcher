// Project:   dfe-fetcher
// File:      crates/fetcher/src/output.rs
// Purpose:   Output transport layer using scalo Transport trait
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Output transport layer using scalo Transport trait.
//!
//! Replaces the custom Sink trait with scalo's unified Transport.
//! Supports Kafka, gRPC, or both simultaneously via [`OutputManager`].
//!
//! All Kafka access via scalo's `KafkaTransport` -- no direct rdkafka dependency.
//!
//! A send's answer is turned into an error HERE and nowhere else. scalo
//! answers `Reject` or `FilteredDlq` for a record it will never take, which the
//! emitter dead-letters, and `Fatal` for the transport's own failure, which
//! dead-letters nothing and aborts the tick.

use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use scalo::transport::{
    GrpcTransport, KafkaConfig as ScaloKafkaConfig, KafkaTransport, MemoryTransport, PayloadFormat,
    Record, RecordMeta, RoutedSender, SendResult, SinkConfirmation, TransportBase, TransportConfig,
    TransportError, TransportSender, TransportType,
};
use tracing::{debug, error, info, trace};

use crate::config::{KafkaConfig as LegacyKafkaConfig, OutputConfig};
use crate::error::{Error, Result};

/// The outputs that have taken one record, by their position in the send, so a
/// re-send of a held record goes only to the rest. A route names at most
/// [`crate::config::MAX_ROUTE_DESTINATIONS`] destinations, so every position fits.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Taken {
    outputs: u64,
    /// The longest wait an output asked for since it was last read.
    wait: Option<Duration>,
}

const _: () = assert!(crate::config::MAX_ROUTE_DESTINATIONS <= 64);

impl Taken {
    fn bit(position: usize) -> u64 {
        u32::try_from(position)
            .ok()
            .and_then(|shift| 1u64.checked_shl(shift))
            .unwrap_or(0)
    }

    fn has(self, position: usize) -> bool {
        self.outputs & Self::bit(position) != 0
    }

    fn mark(&mut self, position: usize) {
        self.outputs |= Self::bit(position);
    }

    fn ask_wait(&mut self, wait: Duration) {
        self.wait = self.wait.max(Some(wait));
    }

    /// The longest wait an output asked for since the last call.
    pub(crate) fn take_wait(&mut self) -> Option<Duration> {
        self.wait.take()
    }
}

/// How far up the caller's handling a send failure goes: a refusal of the
/// record is dead-lettered, backpressure re-sends the record, and anything
/// else aborts the tick.
fn retry_rank(e: &Error) -> u8 {
    match e {
        Error::TransportRecord(_) => 0,
        Error::Backpressured(_) => 1,
        Error::Config(_)
        | Error::Source(_)
        | Error::Credential(_)
        | Error::Io(_)
        | Error::Transport(_)
        | Error::Cursor(_)
        | Error::Shutdown
        | Error::Dlq(_)
        | Error::Framework(_) => 2,
    }
}

/// Log a failed send, sampled.
fn note_send_error(transport: &'static str, e: &Error) {
    static SEND_ERROR_SAMPLES: AtomicU64 = AtomicU64::new(0);
    if scalo::logger::log_sampled(&SEND_ERROR_SAMPLES, 1000) {
        error!(
            transport,
            error = %e,
            total = SEND_ERROR_SAMPLES.load(Ordering::Relaxed),
            "Output transport send failed (sampled 1/1000)"
        );
    }
}

/// Keep in `held` whichever failure ranks higher for the caller.
fn keep_worst(held: &mut Option<Error>, e: Error) {
    if held.as_ref().is_none_or(|h| retry_rank(&e) > retry_rank(h)) {
        *held = Some(e);
    }
}

/// Wrapper enum for transport backends.
///
/// Needed because scalo's `Transport` traits carry an associated `Token`
/// type, which prevents dynamic dispatch via a `dyn Transport`. Each variant
/// delegates to the concrete transport implementation.
pub enum OutputTransport {
    /// Kafka transport (scalo).
    Kafka(Box<KafkaTransport>),
    /// gRPC transport (scalo).
    Grpc(Box<GrpcTransport>),
    /// In-process transport (scalo), shared so the owner can read back what
    /// landed: the framework's own tests and tooling, never a deployment.
    Memory(Arc<MemoryTransport>),
}

impl OutputTransport {
    /// Send a message through this transport.
    ///
    /// Records per-transport send duration as
    /// `dfe_fetcher_transport_send_duration_seconds{transport="kafka"|"grpc"}`.
    ///
    /// `payload` is a [`Bytes`] (scalo's `TransportSender::send` takes it by
    /// value); it is ref-counted, so the per-transport clone in `send_all` is
    /// cheap (no buffer copy).
    async fn send(&self, key: &str, payload: Bytes, taken: &mut Taken) -> Result<()> {
        let start = std::time::Instant::now();

        trace!(
            transport = self.name(),
            topic = key,
            payload_bytes = payload.len(),
            "Producing record to transport"
        );

        let result = match self {
            Self::Kafka(t) => t.send(key, payload).await,
            Self::Grpc(t) => t.send(key, payload).await,
            Self::Memory(t) => t.send(key, payload).await,
        };

        // Emit per-transport send latency histogram
        let elapsed = start.elapsed();
        metrics::histogram!(
            "dfe_fetcher_transport_send_duration_seconds",
            "transport" => self.name()
        )
        .record(elapsed.as_secs_f64());

        send_outcome(self.name(), key, elapsed, result, taken)
    }

    /// Whether a block send costs no more round trips than concurrent single
    /// sends. scalo's Kafka transport queues the whole block before it awaits a
    /// delivery report. Its gRPC transport answers a block one call a record,
    /// in turn.
    fn sends_blocks(&self) -> bool {
        matches!(self, Self::Kafka(_) | Self::Memory(_))
    }

    /// Send `records` as one block, one result a record.
    async fn send_block(&self, records: &[Record]) -> Vec<SendResult> {
        match self {
            Self::Kafka(t) => t.send_batch_each(records).await,
            Self::Grpc(t) => t.send_batch_each(records).await,
            Self::Memory(t) => t.send_batch_each(records).await,
        }
    }

    /// What this transport's `Ok` proves about delivery.
    fn confirms_delivery(&self) -> SinkConfirmation {
        match self {
            Self::Kafka(t) => t.confirms_delivery(),
            Self::Grpc(t) => t.confirms_delivery(),
            Self::Memory(t) => t.confirms_delivery(),
        }
    }

    /// Check if this transport is healthy.
    fn is_healthy(&self) -> bool {
        match self {
            Self::Kafka(t) => t.is_healthy(),
            Self::Grpc(t) => t.is_healthy(),
            Self::Memory(t) => t.is_healthy(),
        }
    }

    /// Close this transport gracefully.
    async fn close(&self) -> Result<()> {
        let result = match self {
            Self::Kafka(t) => t.close().await,
            Self::Grpc(t) => t.close().await,
            Self::Memory(t) => t.close().await,
        };
        result.map_err(|e| Error::Transport(format!("close failed: {e}")))
    }

    /// Transport name for logging.
    fn name(&self) -> &'static str {
        match self {
            Self::Kafka(t) => t.name(),
            Self::Grpc(t) => t.name(),
            Self::Memory(t) => t.name(),
        }
    }
}

/// What the caller does with `result`, noting in `taken` a wait the output asked for.
fn send_outcome(
    name: &'static str,
    key: &str,
    elapsed: Duration,
    result: SendResult,
    taken: &mut Taken,
) -> Result<()> {
    match result {
        SendResult::Ok => {
            trace!(
                transport = name,
                topic = key,
                duration_ms = elapsed.as_millis(),
                "Record produced successfully"
            );
            Ok(())
        }
        SendResult::Backpressured => {
            debug!(
                transport = name,
                topic = key,
                "Transport backpressured -- caller holds the batch"
            );
            Err(Error::Backpressured(format!(
                "{name} transport backpressured"
            )))
        }
        SendResult::RetryAfter(wait) => {
            taken.ask_wait(wait);
            Err(Error::Backpressured(format!(
                "{name} transport asked for a {} ms wait",
                wait.as_millis()
            )))
        }
        SendResult::Reject(e) => Err(Error::TransportRecord(format!(
            "{name} transport rejected the record: {e}"
        ))),
        SendResult::Fatal(e) => Err(Error::Transport(format!("transport fatal: {e}"))),
        SendResult::FilteredDlq => {
            debug!(
                transport = name,
                topic = key,
                "Message matched outbound filter -- routing to DLQ"
            );
            Err(Error::TransportRecord("filtered to DLQ".into()))
        }
    }
}

/// Manages the fetcher's outputs: the default transports every record takes,
/// plus the NAMED destination set a route can send a record to instead.
///
/// Created from [`OutputConfig`] (with legacy [`KafkaConfig`](LegacyKafkaConfig)
/// fallback). The default sends to all configured transports simultaneously;
/// the named set is scalo's [`RoutedSender`], the same mechanism the receiver's
/// destinations use.
pub struct OutputManager {
    transports: Vec<OutputTransport>,
    /// Named destinations, keyed by name. `None` when none are declared.
    destinations: Option<Destinations>,
}

/// The named destination set and the topic each bus destination names.
struct Destinations {
    sender: RoutedSender,
    /// A bus destination's own topic, before the suffix, keyed by destination.
    topics: std::collections::HashMap<String, Box<str>>,
}

/// The wire key a record carries to one named destination: the destination's
/// own topic with the output's suffix when it names one, else the record's
/// own (already suffixed) topic.
fn destination_key<'a>(
    own_topic: Option<&str>,
    record_topic: &'a str,
    suffix: &str,
) -> Cow<'a, str> {
    match own_topic {
        Some(topic) => Cow::Owned(format!("{topic}{suffix}")),
        None => Cow::Borrowed(record_topic),
    }
}

impl OutputManager {
    /// Create a new output manager from configuration.
    ///
    /// If `output.kafka` is set, uses that. Otherwise falls back to the
    /// legacy top-level `kafka` section by building a scalo `KafkaConfig`
    /// from the legacy fields.
    ///
    /// # Errors
    ///
    /// Returns an error when an output transport cannot be created.
    pub async fn new(output: &OutputConfig, legacy_kafka: &LegacyKafkaConfig) -> Result<Self> {
        let mut transports = Vec::new();

        if output.includes_kafka() {
            let kafka_config = resolve_kafka_config(output, legacy_kafka);

            let transport = KafkaTransport::sender(&kafka_config)
                .await
                .map_err(|e| Error::Transport(format!("kafka init failed: {e}")))?;

            info!(brokers = ?kafka_config.brokers, "Kafka output transport initialised");
            transports.push(OutputTransport::Kafka(Box::new(transport)));
        }

        if output.includes_grpc() {
            let grpc_config = output.grpc.as_ref().ok_or_else(|| {
                Error::Config("grpc config required when output.type includes grpc".into())
            })?;

            let transport = GrpcTransport::new(grpc_config)
                .await
                .map_err(|e| Error::Transport(format!("grpc init failed: {e}")))?;

            info!("gRPC output transport initialised");
            transports.push(OutputTransport::Grpc(Box::new(transport)));
        }

        let destinations = build_destinations(output, legacy_kafka).await?;

        debug!(
            count = transports.len(),
            named = destinations
                .as_ref()
                .map_or(0, |d| d.sender.route_keys().len()),
            "Output manager ready"
        );
        Ok(Self {
            transports,
            destinations,
        })
    }

    /// What a send's `Ok` proves: the weakest confirmation among the default
    /// transports. A named destination is Kafka or gRPC, which both confirm
    /// remotely, so it never weakens it.
    #[must_use]
    pub fn confirms_delivery(&self) -> SinkConfirmation {
        let strength = |c: SinkConfirmation| match c {
            SinkConfirmation::Remote => 2,
            SinkConfirmation::Local => 1,
            _ => 0,
        };
        self.transports
            .iter()
            .map(OutputTransport::confirms_delivery)
            .min_by_key(|c| strength(*c))
            .unwrap_or_default()
    }

    /// An output over one in-process transport, with no named destinations.
    ///
    /// The transport is shared so the caller can `recv` what the pipeline
    /// sent; every send goes through the same per-transport send path a Kafka
    /// deployment takes.
    #[must_use]
    pub fn memory(transport: Arc<MemoryTransport>) -> Self {
        Self::memories([transport])
    }

    /// An output over in-process transports, each a default output as Kafka
    /// and gRPC are under `output.type: both`, with no named destinations.
    #[must_use]
    pub fn memories(transports: impl IntoIterator<Item = Arc<MemoryTransport>>) -> Self {
        Self {
            transports: transports
                .into_iter()
                .map(OutputTransport::Memory)
                .collect(),
            destinations: None,
        }
    }

    /// Send a record to named destinations instead of the default transports.
    ///
    /// A bus destination that names a `topic` receives the record on that
    /// topic plus `suffix`, the way a source's own topic is suffixed; one that
    /// names none receives it on `record_topic`, the record's own suffixed
    /// topic. A gRPC listener ignores the key. Delivered only when every named
    /// destination has accepted, and each that accepts is marked in `taken`,
    /// so a re-send of a held record skips it. A transport-wide failure stops
    /// the fan-out and is returned, and the tick re-fetches (at-least-once).
    /// A backpressured destination does not stop the others: once they are
    /// tried the backpressure is returned and the caller re-sends to the rest.
    /// A destination that refuses the record itself -- an outbound `dlq`
    /// filter, an over-size or malformed record -- does not stop the others
    /// either, and ONE [`Error::TransportRecord`] naming every refusal comes
    /// back, so the record is dead-lettered once.
    ///
    /// # Errors
    ///
    /// Returns [`Error::TransportRecord`] naming every transport that refused the record.
    pub async fn send_to(
        &self,
        destinations: &[&str],
        record_topic: &str,
        suffix: &str,
        payload: Bytes,
        taken: &mut Taken,
    ) -> Result<()> {
        let Some(ref set) = self.destinations else {
            return Err(Error::Config(
                "output.routes names a destination but none are declared".into(),
            ));
        };
        // Walked here, not through `RoutedSender::send_fanout`, which keeps no
        // `taken` mask, so a re-send would reach destinations that already took
        // the record, and which gives every destination one topic.
        let mut refused: Vec<String> = Vec::new();
        let mut backpressured: Option<Error> = None;
        for (position, destination) in destinations.iter().enumerate() {
            if taken.has(position) {
                continue;
            }
            let own_topic = set.topics.get(*destination).map(AsRef::as_ref);
            let key = destination_key(own_topic, record_topic, suffix);
            // Cheap ref-counted clone per destination (no buffer copy).
            match set.sender.send_to(destination, &key, payload.clone()).await {
                SendResult::Ok => taken.mark(position),
                SendResult::FilteredDlq => {
                    refused.push(format!("destination {destination}: filtered to DLQ"));
                }
                waiting @ (SendResult::Backpressured | SendResult::RetryAfter(_)) => {
                    if let SendResult::RetryAfter(wait) = waiting {
                        taken.ask_wait(wait);
                    }
                    backpressured.get_or_insert_with(|| {
                        Error::Backpressured(format!("destination {destination} backpressured"))
                    });
                }
                SendResult::Reject(e) => {
                    refused.push(format!(
                        "destination {destination} rejected the record: {e}"
                    ));
                }
                SendResult::Fatal(e) => {
                    return Err(Error::Transport(format!(
                        "destination {destination} send failed: {e}"
                    )));
                }
            }
        }
        if let Some(backpressured) = backpressured {
            return Err(backpressured);
        }
        if refused.is_empty() {
            Ok(())
        } else {
            Err(Error::TransportRecord(refused.join("; ")))
        }
    }

    /// Whether a named destination exists.
    pub fn has_destination(&self, name: &str) -> bool {
        self.destinations
            .as_ref()
            .is_some_and(|set| set.sender.has_route(name))
    }

    /// Send a message to all configured transports, as [`Self::send_all_but`] does.
    ///
    /// # Errors
    ///
    /// As [`Self::send_all_but`].
    pub async fn send_all(&self, key: &str, payload: Bytes) -> Result<()> {
        self.send_all_but(key, payload, &mut Taken::default()).await
    }

    /// Send a message to every configured transport not yet marked in
    /// `taken`, and mark each that accepts, so a re-send of a held record
    /// goes only to the transports that have not taken it.
    ///
    /// Attempts delivery to every transport even if one fails, so that a
    /// Kafka failure does not prevent gRPC from receiving the message (and
    /// vice versa).
    ///
    /// # Errors
    ///
    /// After every transport has been tried, the failure the caller must act
    /// on: a transport-wide failure (the tick aborts and refetches) over
    /// backpressure (the record is re-sent) over a refusal of the record
    /// itself (it is dead-lettered). A refusal reported over either of the
    /// others would dead-letter a record an output never received.
    pub async fn send_all_but(&self, key: &str, payload: Bytes, taken: &mut Taken) -> Result<()> {
        let mut first_error: Option<Error> = None;

        for (position, transport) in self.transports.iter().enumerate() {
            if taken.has(position) {
                continue;
            }
            // Cheap ref-counted clone per transport (no buffer copy).
            let sent = transport.send(key, payload.clone(), taken).await;
            if sent.is_ok() {
                taken.mark(position);
            }
            if let Err(e) = sent {
                note_send_error(transport.name(), &e);
                keep_worst(&mut first_error, e);
            }
        }

        match first_error {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Whether every default transport takes a block in one go, so
    /// [`Self::send_block`] is worth calling.
    #[must_use]
    pub fn sends_blocks(&self) -> bool {
        !self.transports.is_empty() && self.transports.iter().all(OutputTransport::sends_blocks)
    }

    /// Send `records`, each a topic and a payload, to the default transports as
    /// one block a transport, marking in `taken`, one mask a record, each
    /// output that takes it. The answers are in record order, and each is what
    /// [`Self::send_all_but`] would answer for that record.
    pub async fn send_block(
        &self,
        records: &[(Arc<str>, Bytes)],
        taken: &mut [Taken],
    ) -> Vec<Result<()>> {
        let mut failures: Vec<Option<Error>> = records.iter().map(|_| None).collect();
        for (position, transport) in self.transports.iter().enumerate() {
            let pending: Vec<usize> = (0..records.len())
                .filter(|&i| !taken[i].has(position))
                .collect();
            if pending.is_empty() {
                continue;
            }
            let block: Vec<Record> = pending
                .iter()
                .map(|&i| {
                    let (topic, payload) = &records[i];
                    Record {
                        payload: payload.clone(),
                        key: Some(Arc::clone(topic)),
                        headers: Vec::new(),
                        metadata: RecordMeta {
                            timestamp_ms: None,
                            format: PayloadFormat::Auto,
                        },
                    }
                })
                .collect();
            let start = std::time::Instant::now();
            let mut results = transport.send_block(&block).await.into_iter();
            let elapsed = start.elapsed();
            let duration = metrics::histogram!(
                "dfe_fetcher_transport_send_duration_seconds",
                "transport" => transport.name()
            );
            for &i in &pending {
                duration.record(elapsed.as_secs_f64());
                // A record with no answer is not known sent, so it fails the tick.
                let result = results.next().unwrap_or_else(|| {
                    SendResult::Fatal(TransportError::Send("no answer for a record".into()))
                });
                match send_outcome(
                    transport.name(),
                    &records[i].0,
                    elapsed,
                    result,
                    &mut taken[i],
                ) {
                    Ok(()) => taken[i].mark(position),
                    Err(e) => {
                        note_send_error(transport.name(), &e);
                        keep_worst(&mut failures[i], e);
                    }
                }
            }
        }
        failures
            .into_iter()
            .map(|failure| failure.map_or(Ok(()), Err))
            .collect()
    }

    /// Check if all transports and named destinations are healthy.
    pub fn all_healthy(&self) -> bool {
        self.transports.iter().all(OutputTransport::is_healthy)
            && self
                .destinations
                .as_ref()
                .is_none_or(|set| set.sender.is_healthy())
    }

    /// Whether every default transport is healthy, which is what
    /// [`Self::send_all`] needs to deliver a record.
    ///
    /// The scheduler stalls on this, so named destinations are left out: a
    /// sick named destination holds the ticks that route to it, each with its
    /// fetch permit, rather than the readiness of every source.
    pub fn defaults_healthy(&self) -> bool {
        self.transports.iter().all(OutputTransport::is_healthy)
    }

    /// Close all transports gracefully.
    pub async fn close_all(&self) {
        for transport in &self.transports {
            if let Err(e) = transport.close().await {
                error!(
                    transport = transport.name(),
                    error = %e,
                    "Failed to close output transport"
                );
            }
        }
        if let Some(ref set) = self.destinations
            && let Err(e) = set.sender.close().await
        {
            error!(error = %e, "Failed to close named destinations");
        }
    }
}

/// Build the named destination set from `output.destinations`.
///
/// Each declared destination becomes one route in a scalo [`RoutedSender`];
/// a bus destination without its own broker settings reuses the output's, and
/// one that names a `topic` is sent there instead of the record's own topic.
async fn build_destinations(
    output: &OutputConfig,
    legacy_kafka: &LegacyKafkaConfig,
) -> Result<Option<Destinations>> {
    if output.destinations.is_empty() {
        return Ok(None);
    }

    let mut routes = std::collections::HashMap::with_capacity(output.destinations.len());
    let mut topics = std::collections::HashMap::new();
    for (name, spec) in &output.destinations {
        let config = match (&spec.grpc, &spec.kafka) {
            (Some(grpc), None) => TransportConfig {
                transport_type: TransportType::Grpc,
                grpc: Some(grpc.clone()),
                ..TransportConfig::default()
            },
            (None, Some(bus)) => {
                if let Some(topic) = &bus.topic {
                    topics.insert(name.clone(), Box::from(topic.as_str()));
                }
                TransportConfig {
                    transport_type: TransportType::Kafka,
                    kafka: Some(
                        bus.config
                            .clone()
                            .unwrap_or_else(|| resolve_kafka_config(output, legacy_kafka)),
                    ),
                    ..TransportConfig::default()
                }
            }
            _ => {
                return Err(Error::Config(format!(
                    "output.destinations.{name} needs exactly one of grpc or kafka"
                )));
            }
        };
        routes.insert(name.clone(), config);
    }

    let sender = RoutedSender::from_route_configs(routes, None)
        .await
        .map_err(|e| Error::Transport(format!("named destinations init failed: {e}")))?;
    info!(
        destinations = ?sender.route_keys(),
        "Named output destinations initialised"
    );
    Ok(Some(Destinations { sender, topics }))
}

/// Resolve the effective scalo Kafka config: `output.kafka` when set, else
/// built from the legacy top-level `kafka` section. Produce-only: the empty
/// consumer group never subscribes, though scalo still builds an idle consumer
/// under a group id derived from the config. ONE resolution shared by the
/// output transport and the DLQ's Kafka backend -- if they ever diverge,
/// dead-letters go to a different broker than the data.
pub fn resolve_kafka_config(
    output: &OutputConfig,
    legacy_kafka: &LegacyKafkaConfig,
) -> ScaloKafkaConfig {
    let mut kafka_config = if let Some(ref cfg) = output.kafka {
        cfg.clone()
    } else {
        build_scalo_kafka_config(legacy_kafka)
    };
    kafka_config.group = String::new();
    kafka_config
}

/// Build a scalo [`KafkaConfig`](ScaloKafkaConfig) from the legacy
/// fetcher-specific [`KafkaConfig`](LegacyKafkaConfig) section.
#[allow(clippy::module_name_repetitions)]
pub fn build_scalo_kafka_config(legacy: &LegacyKafkaConfig) -> ScaloKafkaConfig {
    let mut config = ScaloKafkaConfig {
        brokers: legacy.brokers.clone(),
        client_id: legacy.client_id.clone(),
        allow_insecure_transport: legacy.allow_insecure_transport,
        ..ScaloKafkaConfig::default()
    };

    // Map SASL settings. The security protocol is decided by the PAIR
    // (SASL active, TLS on) -- keying it off `sasl.is_some()` left a
    // `sasl: {enabled: false}` block plus `tls.enabled: true` on plaintext,
    // with the tls section below set and ignored by librdkafka.
    let sasl_active = legacy.sasl.as_ref().is_some_and(|s| s.enabled);
    if let Some(ref sasl) = legacy.sasl
        && sasl.enabled
    {
        config.sasl_mechanism = Some(sasl.mechanism.clone());
        config.sasl_username = Some(sasl.username.clone());
        config.sasl_password = Some(sasl.password.clone());
    }
    config.security_protocol = match (sasl_active, legacy.tls.enabled) {
        (true, true) => "sasl_ssl".to_string(),
        (true, false) => "sasl_plaintext".to_string(),
        (false, true) => "ssl".to_string(),
        (false, false) => config.security_protocol,
    };

    // Map TLS settings
    if legacy.tls.enabled {
        config.tls.clone_from(&legacy.tls.client);
    }

    // Map producer settings the operator set as librdkafka overrides. A field
    // left unset is not sent, so scalo's producer settings apply to it.
    let producer = &legacy.producer;
    if let Some(batch_size) = batch_size_under_ceiling(legacy, &config) {
        config
            .librdkafka_overrides
            .insert("batch.size".to_string(), batch_size.to_string());
    }
    let mut set = |key: &str, value: Option<String>| {
        if let Some(value) = value {
            config.librdkafka_overrides.insert(key.to_string(), value);
        }
    };
    set(
        "batch.num.messages",
        producer.batch_messages.map(|v| v.to_string()),
    );
    set("linger.ms", producer.linger_ms.map(|v| v.to_string()));
    set("compression.type", producer.compression.clone());
    set("acks", producer.acks.clone());
    set(
        "message.send.max.retries",
        producer.retries.map(|v| v.to_string()),
    );

    // The operator's map wins over every producer setting mapped above, under
    // either of librdkafka's names for a property.
    for (key, value) in &legacy.librdkafka_overrides {
        if let Some(alias) = producer_alias(key) {
            config.librdkafka_overrides.remove(alias);
        }
        config
            .librdkafka_overrides
            .insert(key.clone(), value.clone());
    }

    config
}

/// librdkafka's two names for each property the `producer` section maps: with
/// both names in one map, which value runs is down to hash order.
const PRODUCER_ALIASES: [(&str, &str); 4] = [
    ("linger.ms", "queue.buffering.max.ms"),
    ("compression.type", "compression.codec"),
    ("acks", "request.required.acks"),
    ("message.send.max.retries", "retries"),
];

/// The other librdkafka name for `key`, when the `producer` section maps it.
fn producer_alias(key: &str) -> Option<&'static str> {
    PRODUCER_ALIASES.iter().find_map(|&(a, b)| {
        if key == a {
            Some(b)
        } else if key == b {
            Some(a)
        } else {
            None
        }
    })
}

/// `producer.batch_size` when the operator set it, held under the producer's
/// `message.max.bytes` by the 1/16 the stack keeps for framing and codec
/// growth, so a full batch never sits at the cap of a topic sized to that
/// ceiling. Unset stays unset: scalo's batch size is well under any ceiling.
fn batch_size_under_ceiling(
    legacy: &LegacyKafkaConfig,
    config: &ScaloKafkaConfig,
) -> Option<usize> {
    let batch_size = legacy.producer.batch_size?;
    let sizing = config.sizing.resolved_producer_map();
    Some(
        legacy
            .librdkafka_overrides
            .get("message.max.bytes")
            .or_else(|| sizing.get("message.max.bytes"))
            .and_then(|ceiling| ceiling.trim().parse::<usize>().ok())
            .map_or(batch_size, |ceiling| batch_size.min(ceiling - ceiling / 16)),
    )
}

#[cfg(test)]
#[allow(clippy::field_reassign_with_default, clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::config::*;

    /// A wait an output asks for holds the record, and the longest one is kept
    /// until the emitter reads it.
    #[test]
    fn a_wait_an_output_asks_for_is_kept_until_read() {
        let mut taken = Taken::default();
        for secs in [7, 3] {
            let asked = SendResult::RetryAfter(Duration::from_secs(secs));
            let outcome = send_outcome("kafka", "t", Duration::ZERO, asked, &mut taken);
            assert!(
                matches!(outcome, Err(Error::Backpressured(_))),
                "{outcome:?}"
            );
        }

        assert_eq!(taken.take_wait(), Some(Duration::from_secs(7)));
        assert_eq!(taken.take_wait(), None);
    }

    /// A fatal send is the transport's fault whatever its text says, so no
    /// record is dead-lettered for it.
    #[test]
    fn a_fatal_send_is_never_a_record_fault() {
        let fatal = SendResult::Fatal(TransportError::Send(
            "Message production error: MessageSizeTooLarge (Broker: Message size too large)".into(),
        ));
        let outcome = send_outcome("kafka", "t", Duration::ZERO, fatal, &mut Taken::default());
        assert!(matches!(outcome, Err(Error::Transport(_))), "{outcome:?}");
    }

    /// A bus destination that names a topic takes that topic with the suffix
    /// in force, as the source's own topic took it; one that names none keeps
    /// the record's own topic, which is already suffixed.
    #[test]
    fn a_destination_topic_is_suffixed_and_replaces_the_records_topic() {
        assert_eq!(
            destination_key(Some("okta"), "github_land", "_land"),
            "okta_land"
        );
        assert_eq!(destination_key(Some("okta"), "github", ""), "okta");
        assert_eq!(destination_key(None, "github_land", "_land"), "github_land");
        assert!(matches!(
            destination_key(None, "github_land", "_land"),
            Cow::Borrowed(_)
        ));
    }

    /// Only a bus destination's own topic is recorded: a gRPC destination and
    /// a bus destination that names none keep the record's topic.
    #[tokio::test]
    async fn only_a_bus_destination_naming_a_topic_overrides_the_key() {
        use scalo::transport::GrpcConfig;

        let (_rx, endpoint) = grpc_listener().await;
        let bus = |topic: Option<&str>| DestinationSpec {
            grpc: None,
            kafka: Some(KafkaDestination {
                config: Some(ScaloKafkaConfig {
                    // Nothing listens here: construction does not dial.
                    brokers: vec!["127.0.0.1:1".into()],
                    group: String::new(),
                    ..ScaloKafkaConfig::default()
                }),
                topic: topic.map(str::to_owned),
            }),
        };
        let config = grpc_output(
            &endpoint,
            vec![
                ("okta", bus(Some("okta"))),
                ("own", bus(None)),
                (
                    "loader",
                    DestinationSpec {
                        grpc: Some(GrpcConfig::client(&endpoint)),
                        kafka: None,
                    },
                ),
            ],
        );
        let output = OutputManager::new(&config.output, &config.kafka)
            .await
            .unwrap();
        let set = output.destinations.as_ref().unwrap();

        assert_eq!(set.topics.get("okta").map(AsRef::as_ref), Some("okta"));
        assert!(!set.topics.contains_key("own"));
        assert!(!set.topics.contains_key("loader"));
        output.close_all().await;
    }

    #[test]
    fn test_build_scalo_kafka_config_defaults() {
        let legacy = KafkaConfig::default();
        let result = build_scalo_kafka_config(&legacy);

        assert_eq!(result.client_id, "dfe-fetcher");
        assert_eq!(result.brokers, [] as [std::string::String; 0]);
        // No SASL configured, no TLS -> security_protocol stays at scalo default
        assert_eq!(result.security_protocol, "plaintext");
        assert!(result.sasl_mechanism.is_none());
        assert!(result.sasl_username.is_none());
        assert!(result.sasl_password.is_none());
    }

    #[test]
    fn test_build_scalo_kafka_config_sasl_with_tls() {
        let mut legacy = KafkaConfig::default();
        legacy.sasl = Some(SaslConfig {
            enabled: true,
            mechanism: "SCRAM-SHA-256".to_string(),
            username: "user1".to_string(),
            password: "pass1".into(),
        });
        legacy.tls.enabled = true;

        let result = build_scalo_kafka_config(&legacy);
        assert_eq!(result.security_protocol, "sasl_ssl");
        assert_eq!(result.sasl_mechanism.as_deref(), Some("SCRAM-SHA-256"));
        assert_eq!(result.sasl_username.as_deref(), Some("user1"));
    }

    #[test]
    fn test_build_scalo_kafka_config_sasl_no_tls() {
        let mut legacy = KafkaConfig::default();
        legacy.sasl = Some(SaslConfig {
            enabled: true,
            mechanism: "PLAIN".to_string(),
            username: "admin".to_string(),
            password: "secret".into(),
        });
        legacy.tls.enabled = false;

        let result = build_scalo_kafka_config(&legacy);
        assert_eq!(result.security_protocol, "sasl_plaintext");
    }

    #[test]
    fn test_build_scalo_kafka_config_tls_no_sasl() {
        let mut legacy = KafkaConfig::default();
        legacy.tls.enabled = true;
        // No SASL configured

        let result = build_scalo_kafka_config(&legacy);
        assert_eq!(result.security_protocol, "ssl");
    }

    /// A producer field the operator set reaches librdkafka as an override.
    #[test]
    fn test_build_scalo_kafka_config_producer_overrides() {
        let mut legacy = KafkaConfig::default();
        legacy.producer = ProducerConfig {
            batch_size: Some(1_000_000),
            batch_messages: Some(5_000),
            linger_ms: Some(50),
            compression: Some("lz4".to_string()),
            acks: Some("1".to_string()),
            retries: Some(3),
        };
        let result = build_scalo_kafka_config(&legacy);

        for (key, want) in [
            ("batch.size", "1000000"),
            ("batch.num.messages", "5000"),
            ("linger.ms", "50"),
            ("compression.type", "lz4"),
            ("acks", "1"),
            ("message.send.max.retries", "3"),
        ] {
            assert_eq!(
                result.librdkafka_overrides.get(key).map(String::as_str),
                Some(want),
                "{key}"
            );
        }
    }

    /// With no `producer` block nothing is sent as an override, so scalo's
    /// producer settings (batch size, linger, codec and level, acks, retries)
    /// are the ones that run.
    #[test]
    fn no_producer_block_leaves_scalos_defaults_alone() {
        let result = build_scalo_kafka_config(&KafkaConfig::default());
        assert!(
            result.librdkafka_overrides.is_empty(),
            "{:?}",
            result.librdkafka_overrides
        );

        let scalo_default = result.sizing.resolved_producer_map();
        assert_eq!(scalo_default["compression.type"], "zstd");
        assert_eq!(scalo_default["compression.level"], "3");
    }

    /// An override wins over the `producer` mapping under either of
    /// librdkafka's names, and leaves no second name behind for hash order to
    /// pick between.
    #[test]
    fn an_override_wins_over_the_producer_section_under_either_name() {
        let mut legacy = KafkaConfig::default();
        legacy.producer.retries = Some(5);
        legacy.librdkafka_overrides = std::collections::HashMap::from([
            ("retries".to_string(), "2".to_string()),
            ("linger.ms".to_string(), "40".to_string()),
        ]);

        let result = build_scalo_kafka_config(&legacy);

        assert_eq!(
            result
                .librdkafka_overrides
                .get("retries")
                .map(String::as_str),
            Some("2")
        );
        assert!(
            !result
                .librdkafka_overrides
                .contains_key("message.send.max.retries")
        );
        assert_eq!(
            result
                .librdkafka_overrides
                .get("linger.ms")
                .map(String::as_str),
            Some("40")
        );
    }

    /// A lowered record ceiling holds `batch.size` 1/16 under it; one the
    /// operator sets explicitly is taken as given.
    #[test]
    fn a_lowered_ceiling_holds_the_batch_under_it() {
        let mut legacy = KafkaConfig::default();
        legacy.producer.batch_size = Some(8 * 1024 * 1024);
        legacy
            .librdkafka_overrides
            .insert("message.max.bytes".to_string(), "8388608".to_string());
        let held = build_scalo_kafka_config(&legacy);
        assert_eq!(
            held.librdkafka_overrides
                .get("batch.size")
                .map(String::as_str),
            Some("7864320")
        );

        legacy
            .librdkafka_overrides
            .insert("batch.size".to_string(), "8388608".to_string());
        let explicit = build_scalo_kafka_config(&legacy);
        assert_eq!(
            explicit
                .librdkafka_overrides
                .get("batch.size")
                .map(String::as_str),
            Some("8388608")
        );
    }

    /// A batch already under the ceiling is left alone, and a ceiling that is
    /// not a number moves nothing: librdkafka refuses it at producer creation.
    #[test]
    fn a_batch_under_the_ceiling_is_left_alone() {
        let mut legacy = KafkaConfig::default();
        legacy.producer.batch_size = Some(1_000_000);
        legacy
            .librdkafka_overrides
            .insert("message.max.bytes".to_string(), "8388608".to_string());
        assert_eq!(
            build_scalo_kafka_config(&legacy)
                .librdkafka_overrides
                .get("batch.size")
                .map(String::as_str),
            Some("1000000")
        );

        legacy
            .librdkafka_overrides
            .insert("message.max.bytes".to_string(), "eight".to_string());
        legacy.producer.batch_size = Some(8 * 1024 * 1024);
        assert_eq!(
            build_scalo_kafka_config(&legacy)
                .librdkafka_overrides
                .get("batch.size")
                .map(String::as_str),
            Some("8388608")
        );
    }

    #[test]
    fn test_build_scalo_kafka_config_custom_brokers() {
        let mut legacy = KafkaConfig::default();
        legacy.brokers = vec![
            "broker1:9092".to_string(),
            "broker2:9092".to_string(),
            "broker3:9092".to_string(),
        ];

        let result = build_scalo_kafka_config(&legacy);
        assert_eq!(result.brokers, legacy.brokers);
    }

    #[test]
    fn test_build_scalo_kafka_config_tls_cert_files() {
        let mut legacy = KafkaConfig::default();
        legacy.tls.enabled = true;
        legacy.tls.client = scalo::tls_config::ClientTlsConfig {
            trust: scalo::tls_config::TrustChoice::Bundle,
            ca_paths: vec!["/certs/ca.pem".into()],
            client_cert_path: Some("/certs/client.pem".into()),
            client_key_path: Some("/certs/client-key.pem".into()),
            ..Default::default()
        };

        let result = build_scalo_kafka_config(&legacy);
        assert_eq!(result.tls, legacy.tls.client);
    }

    #[test]
    fn test_output_config_includes_kafka() {
        let kafka_only = OutputConfig {
            output_type: OutputType::Kafka,
            ..Default::default()
        };
        assert!(kafka_only.includes_kafka());
        assert!(!kafka_only.includes_grpc());

        let both = OutputConfig {
            output_type: OutputType::Both,
            ..Default::default()
        };
        assert!(both.includes_kafka());
        assert!(both.includes_grpc());
    }

    #[test]
    fn test_output_config_includes_grpc() {
        let grpc_only = OutputConfig {
            output_type: OutputType::Grpc,
            ..Default::default()
        };
        assert!(!grpc_only.includes_kafka());
        assert!(grpc_only.includes_grpc());

        let both = OutputConfig {
            output_type: OutputType::Both,
            ..Default::default()
        };
        assert!(both.includes_kafka());
        assert!(both.includes_grpc());
    }

    // -- OutputManager construction paths --

    /// `OutputManager::new` with `output_type = "grpc"` but `output.grpc = None`
    /// must fail with `Error::Config` mentioning that grpc config is required.
    #[tokio::test]
    async fn test_output_manager_grpc_type_missing_config() {
        let output = OutputConfig {
            output_type: OutputType::Grpc,
            kafka: None,
            grpc: None,
            topic_suffix: None,
            ..Default::default()
        };
        let legacy = KafkaConfig::default();

        let result = OutputManager::new(&output, &legacy).await;

        match result {
            Err(Error::Config(msg)) => {
                assert!(
                    msg.contains("grpc config required"),
                    "unexpected error message: {msg}"
                );
            }
            Err(other) => panic!("expected Error::Config, got {other:?}"),
            Ok(_) => panic!("expected construction to fail"),
        }
    }

    /// `OutputManager::new` with `output_type = "kafka"` and bogus brokers
    /// must either construct successfully (connection is lazy in librdkafka)
    /// OR fail with `Error::Transport`. This exercises the legacy-kafka
    /// fallback code path in `OutputManager::new`.
    #[tokio::test]
    async fn test_output_manager_kafka_legacy_fallback_bogus_brokers() {
        let output = OutputConfig {
            output_type: OutputType::Kafka,
            kafka: None, // force legacy path
            grpc: None,
            topic_suffix: None,
            ..Default::default()
        };
        let mut legacy = KafkaConfig::default();
        legacy.brokers = vec!["not-a-real-broker:19092".to_string()];

        let result = OutputManager::new(&output, &legacy).await;

        // librdkafka validates config but connects lazily, so typically Ok.
        // If some future scalo change validates brokers at construction,
        // it must surface as Error::Transport -- never any other variant.
        match result {
            Ok(mgr) => {
                // Manager must contain exactly one transport (kafka).
                assert_eq!(mgr.transports.len(), 1);
                assert!(matches!(mgr.transports[0], OutputTransport::Kafka(_)));
            }
            Err(Error::Transport(msg)) => {
                assert!(
                    msg.contains("kafka"),
                    "Transport error should mention kafka: {msg}"
                );
            }
            Err(other) => panic!("expected Ok or Error::Transport, got {other:?}"),
        }
    }

    /// Production refuses the plaintext legacy producer unless
    /// `kafka.allow_insecure_transport` opts in, and SASL PLAIN over plaintext
    /// stays refused in every environment, with or without it.
    #[tokio::test]
    #[allow(
        unsafe_code,
        reason = "sets APP_ENV, and nextest runs each test in a process of its own"
    )]
    async fn production_starts_a_plaintext_producer_only_with_the_opt_in() {
        let output = OutputConfig {
            output_type: OutputType::Kafka,
            kafka: None,
            ..Default::default()
        };
        let plaintext = |allow_insecure_transport| KafkaConfig {
            brokers: vec!["not-a-real-broker:19092".to_string()],
            allow_insecure_transport,
            ..KafkaConfig::default()
        };
        let plain = |allow_insecure_transport| KafkaConfig {
            sasl: Some(SaslConfig {
                enabled: true,
                mechanism: "PLAIN".to_string(),
                username: "admin".to_string(),
                password: "secret".into(),
            }),
            ..plaintext(allow_insecure_transport)
        };
        for allow_insecure_transport in [false, true] {
            let refusal = build_scalo_kafka_config(&plain(allow_insecure_transport))
                .validate(false)
                .expect_err("PLAIN over sasl_plaintext outside production");
            assert!(refusal.contains("SASL PLAIN requires"), "{refusal}");
        }

        unsafe { std::env::set_var("APP_ENV", "production") };
        let refused = OutputManager::new(&output, &plaintext(false)).await;
        let opted_in = OutputManager::new(&output, &plaintext(true)).await;
        let plain_opted_in = OutputManager::new(&output, &plain(true)).await;
        unsafe { std::env::remove_var("APP_ENV") };

        let error = refused
            .err()
            .expect("production refuses a plaintext producer")
            .to_string();
        assert!(error.contains("allow_insecure_transport"), "{error}");
        opted_in.expect("the opt-in starts").close_all().await;
        let error = plain_opted_in
            .err()
            .expect("the opt-in never covers PLAIN over plaintext")
            .to_string();
        assert!(error.contains("SASL PLAIN requires"), "{error}");
    }

    // -- build_scalo_kafka_config: SASL-disabled & edge cases --

    /// When `sasl.enabled = false`, SASL fields must NOT be propagated to the
    /// scalo config, regardless of username/password/mechanism values.
    #[test]
    fn test_build_scalo_kafka_config_sasl_disabled() {
        let mut legacy = KafkaConfig::default();
        legacy.sasl = Some(SaslConfig {
            enabled: false,
            mechanism: "PLAIN".to_string(),
            username: "would-be-user".to_string(),
            password: "would-be-pass".into(),
        });

        let result = build_scalo_kafka_config(&legacy);

        assert!(result.sasl_mechanism.is_none());
        assert!(result.sasl_username.is_none());
        assert!(result.sasl_password.is_none());
        // Without TLS either, security_protocol stays at scalo default.
        assert_eq!(result.security_protocol, "plaintext");
    }

    /// When `sasl` is None (not configured at all), SASL fields must remain
    /// unset. This is the common default case.
    #[test]
    fn test_build_scalo_kafka_config_sasl_none() {
        let mut legacy = KafkaConfig::default();
        legacy.sasl = None;
        legacy.tls.enabled = false;

        let result = build_scalo_kafka_config(&legacy);

        assert!(result.sasl_mechanism.is_none());
        assert!(result.sasl_username.is_none());
        assert!(result.sasl_password.is_none());
    }

    /// `sasl.enabled = false` plus `tls.enabled = true` is the TLS-only
    /// (mTLS / server-cert) shape and must produce `ssl`: librdkafka ignores
    /// the ssl_* paths under plaintext, so a wrong protocol is an unencrypted
    /// connection with no warning.
    #[test]
    fn test_build_scalo_kafka_config_sasl_disabled_with_tls() {
        let mut legacy = KafkaConfig::default();
        legacy.sasl = Some(SaslConfig {
            enabled: false,
            mechanism: "PLAIN".to_string(),
            username: "u".to_string(),
            password: "p".into(),
        });
        legacy.tls.enabled = true;
        legacy.tls.client.ca_paths = vec!["/certs/ca.pem".into()];

        let result = build_scalo_kafka_config(&legacy);

        assert_eq!(result.security_protocol, "ssl");
        assert!(result.sasl_mechanism.is_none());
        assert!(result.sasl_username.is_none());
        assert_eq!(
            result.tls.ca_paths,
            [std::path::PathBuf::from("/certs/ca.pem")]
        );
    }

    /// The transport names the send histogram is labelled with, read through
    /// the manager a kafka-only config builds.
    #[tokio::test]
    async fn test_output_transport_name_via_manager() {
        let output = OutputConfig {
            output_type: OutputType::Kafka,
            kafka: None,
            grpc: None,
            topic_suffix: None,
            ..Default::default()
        };
        let legacy = KafkaConfig::default();

        if let Ok(mgr) = OutputManager::new(&output, &legacy).await {
            // The single transport should be the Kafka variant.
            assert_eq!(mgr.transports.len(), 1);
            match &mgr.transports[0] {
                OutputTransport::Kafka(_) => {
                    // name() delegates to KafkaTransport::name(), which
                    // scalo documents as returning "kafka".
                    assert_eq!(mgr.transports[0].name(), "kafka");
                }
                OutputTransport::Grpc(_) | OutputTransport::Memory(_) => {
                    panic!("expected Kafka variant")
                }
            }
        }
        // If construction failed (e.g. offline CI), the assertion is skipped;
        // the other tests cover the error path.
    }

    // -- named-destination fan-out and the dead-letter queue --

    /// A scalo gRPC Push listener on a free loopback port, and the endpoint a
    /// destination dials to reach it.
    async fn grpc_listener() -> (GrpcTransport, String) {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let listen = format!("127.0.0.1:{port}");
        let server = GrpcTransport::new(&scalo::transport::GrpcConfig::server(&listen))
            .await
            .unwrap();
        (server, format!("http://{listen}"))
    }

    /// The sorted `id` of every record a listener has received.
    async fn received_ids(server: &GrpcTransport) -> Vec<String> {
        use scalo::transport::TransportReceiver;

        let mut ids = Vec::new();
        loop {
            let batch = server.recv(100).await.unwrap();
            if batch.records.is_empty() {
                break;
            }
            for record in batch.records {
                let row: serde_json::Value = serde_json::from_slice(&record.payload).unwrap();
                ids.push(row["id"].as_str().unwrap().to_owned());
            }
        }
        ids.sort();
        ids
    }

    /// An extractor sink over `config`'s output, dead-lettering to files under
    /// `dlq`.
    async fn fanout_pipeline(
        mut config: Config,
        dlq: &std::path::Path,
    ) -> crate::extractor::ExtractorSink {
        config.dlq.enabled = true;
        config.dlq.mode = scalo::dlq::DlqMode::FileOnly;
        config.dlq.file.path = dlq.to_path_buf();
        config.dlq.flush_interval_ms = 10;
        Box::pin(sink_over(config)).await.0
    }

    /// An extractor sink over `config`'s output and DLQ, with its metrics.
    async fn sink_over(
        config: Config,
    ) -> (
        crate::extractor::ExtractorSink,
        Arc<crate::metrics::Metrics>,
    ) {
        let output = OutputManager::new(&config.output, &config.kafka)
            .await
            .unwrap();
        let metrics = Arc::new(crate::metrics::Metrics::new());
        let state = Arc::new(
            crate::pipeline::PipelineState::new(
                crate::config::SharedConfig::new(config),
                Arc::clone(&metrics),
                Some(output),
                tokio_util::sync::CancellationToken::new(),
            )
            .unwrap(),
        );
        (
            crate::extractor::ExtractorSink::new(state, Arc::clone(&metrics)),
            metrics,
        )
    }

    /// Every entry the file DLQ under `dir` holds once its first entry has
    /// flushed and several more flush intervals have passed.
    async fn dead_letters(dir: &std::path::Path) -> Vec<scalo::dlq::DlqEntry> {
        fn read(dir: &std::path::Path, out: &mut Vec<scalo::dlq::DlqEntry>) {
            let Ok(walk) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in walk.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    read(&path, out);
                } else if let Ok(text) = std::fs::read_to_string(&path) {
                    out.extend(text.lines().filter_map(|l| serde_json::from_str(l).ok()));
                }
            }
        }
        let tick = std::time::Duration::from_millis(20);
        let mut out = Vec::new();
        for _ in 0..100 {
            read(dir, &mut out);
            if !out.is_empty() {
                break;
            }
            tokio::time::sleep(tick).await;
        }
        // A second copy, were one written, would land within these intervals.
        tokio::time::sleep(tick * 5).await;
        out.clear();
        read(dir, &mut out);
        out
    }

    /// A gRPC default output over `default_endpoint`, plus named destinations.
    fn grpc_output(default_endpoint: &str, destinations: Vec<(&str, DestinationSpec)>) -> Config {
        let mut config = Config::default();
        config.output.output_type = OutputType::Grpc;
        config.output.grpc = Some(scalo::transport::GrpcConfig::client(default_endpoint));
        config.output.destinations = destinations
            .into_iter()
            .map(|(name, spec)| (name.to_owned(), spec))
            .collect();
        config
    }

    /// A record a fanned-out destination refuses (here scalo's outbound `dlq`
    /// filter, which answers `FilteredDlq` as an over-size send does) still
    /// reaches every destination that accepts it, and lands on the fetcher's
    /// DLQ exactly once however many destinations refused it.
    #[tokio::test]
    async fn a_fanout_record_a_destination_filters_is_delivered_and_dead_lettered_once() {
        use dfe_fetcher_core::batch::Outbound;
        use scalo::transport::GrpcConfig;
        use scalo::transport::filter::{FilterAction, FilterRule};

        let (default_rx, default_ep) = grpc_listener().await;
        let (siem_rx, siem_ep) = grpc_listener().await;
        let (archive_rx, archive_ep) = grpc_listener().await;
        let (loader_rx, loader_ep) = grpc_listener().await;
        let refusing = |endpoint: &str| DestinationSpec {
            grpc: Some(GrpcConfig {
                filters_out: vec![FilterRule {
                    expression: r#"id == "poison""#.into(),
                    action: FilterAction::Dlq,
                }],
                ..GrpcConfig::client(endpoint)
            }),
            kafka: None,
        };
        let config = grpc_output(
            &default_ep,
            vec![
                ("siem", refusing(&siem_ep)),
                ("archive", refusing(&archive_ep)),
                (
                    "loader",
                    DestinationSpec {
                        grpc: Some(GrpcConfig::client(&loader_ep)),
                        kafka: None,
                    },
                ),
            ],
        );
        let dlq = tempfile::tempdir().unwrap();
        let sink = Box::pin(fanout_pipeline(config, dlq.path())).await;

        // The refusing destinations come first: a fan-out that stopped at a
        // refusal would never reach the loader.
        let route: Arc<[Arc<str>]> = ["siem", "archive", "loader"]
            .into_iter()
            .map(Arc::from)
            .collect();
        let report = sink
            .emit(vec![
                Outbound::new("fixture_land", r#"{"id":"poison"}"#).with_route(Arc::clone(&route)),
                Outbound::new("fixture_land", r#"{"id":"clean"}"#).with_route(route),
            ])
            .await
            .expect("a refused record does not fail the batch");

        assert_eq!(
            report,
            crate::emit::EmitReport {
                sent: 1,
                dead_lettered: 1,
                dropped: 0
            }
        );
        assert_eq!(received_ids(&loader_rx).await, ["clean", "poison"]);
        assert_eq!(received_ids(&siem_rx).await, ["clean"]);
        assert_eq!(received_ids(&archive_rx).await, ["clean"]);
        assert!(
            received_ids(&default_rx).await.is_empty(),
            "a routed record skips the default output"
        );

        let entries = dead_letters(dlq.path()).await;
        assert_eq!(entries.len(), 1, "one copy, not one per refusal");
        let parked: serde_json::Value = serde_json::from_slice(&entries[0].payload).unwrap();
        assert_eq!(parked["id"], "poison");
        assert_eq!(entries[0].destination.as_deref(), Some("fixture_land"));
        assert!(
            entries[0].reason.contains("siem") && entries[0].reason.contains("archive"),
            "{}",
            entries[0].reason
        );
    }

    /// A dead letter counts only once the DLQ confirms it holds the record: a
    /// write the DLQ refuses fails the emit, so the tick keeps its cursor and
    /// the record is fetched again rather than counted handled and lost.
    #[tokio::test]
    async fn a_dead_letter_the_dlq_refuses_fails_the_emit() {
        use dfe_fetcher_core::batch::Outbound;
        use scalo::transport::GrpcConfig;
        use scalo::transport::filter::{FilterAction, FilterRule};

        let (_default_rx, default_ep) = grpc_listener().await;
        let mut config = Config::default();
        config.output.output_type = OutputType::Grpc;
        config.output.grpc = Some(GrpcConfig {
            filters_out: vec![FilterRule {
                expression: r#"id == "poison""#.into(),
                action: FilterAction::Dlq,
            }],
            ..GrpcConfig::client(&default_ep)
        });
        let dlq = tempfile::tempdir().unwrap();
        let sink = Box::pin(fanout_pipeline(config, dlq.path())).await;
        // A plain file where the DLQ's directory belongs: every write fails.
        let service_dir = dlq.path().join("dfe-fetcher");
        std::fs::remove_dir_all(&service_dir).unwrap();
        std::fs::write(&service_dir, b"not a directory").unwrap();

        let err = sink
            .emit(vec![Outbound::new("fixture_land", r#"{"id":"poison"}"#)])
            .await
            .expect_err("a dead letter nothing holds fails the emit");

        assert!(matches!(err, Error::Transport(_)), "{err:?}");
        assert!(
            err.to_string().contains("could not be dead-lettered"),
            "{err}"
        );
    }

    /// Each intake reports its guarantee under its own `listener` label
    /// against what the outputs confirm. A gRPC output confirms remotely, so a
    /// scheduled source, whose cursor waits on delivery, is at-least-once; an
    /// ingest listener with acknowledgements off, and a container's stdout,
    /// which holds nothing, are best effort. An in-process output confirms
    /// nothing.
    #[tokio::test]
    async fn each_intake_reports_its_delivery_guarantee() {
        use crate::metrics::recorded::{Recorder, carries};
        use crate::pipeline::IntakeAcks;
        use scalo::transport::AckKind;

        let recorder = Recorder::new();
        let _recording = recorder.install();
        let (_rx, endpoint) = grpc_listener().await;
        let mut config = Config::default();
        config.dlq.enabled = false;
        config.output.output_type = OutputType::Grpc;
        config.output.grpc = Some(scalo::transport::GrpcConfig::client(&endpoint));
        let grpc = OutputManager::new(&config.output, &config.kafka)
            .await
            .unwrap();
        assert_eq!(grpc.confirms_delivery(), SinkConfirmation::Remote);
        let (sink, _) = Box::pin(sink_over(config)).await;

        let held = |kind, enabled| IntakeAcks { kind, enabled };
        sink.state()
            .publish_guarantee("scheduled", Some(&held(AckKind::Pull, true)));
        sink.state()
            .publish_guarantee("ingest", Some(&held(AckKind::Push, false)));
        sink.state().publish_guarantee("container", None);

        let raised = recorder.raised_gauges("pipeline_delivery_guarantee");
        for wanted in [
            [
                ("listener", "scheduled"),
                ("guarantee", "at_least_once"),
                ("reason", "confirmed"),
            ],
            [
                ("listener", "ingest"),
                ("guarantee", "best_effort"),
                ("reason", "acks_disabled"),
            ],
            [
                ("listener", "container"),
                ("guarantee", "best_effort"),
                ("reason", "source_cannot_ack"),
            ],
        ] {
            assert!(
                raised.iter().any(|labels| carries(labels, &wanted)),
                "{wanted:?} not in {raised:?}"
            );
        }

        let memory = OutputManager::memory(Arc::new(
            MemoryTransport::new(&scalo::transport::MemoryConfig::default()).unwrap(),
        ));
        assert_eq!(memory.confirms_delivery(), SinkConfirmation::None);
    }

    /// With no DLQ a record the transport refuses is still a permanent
    /// refusal: it is dropped and counted by reason, the rest of the batch is
    /// delivered, and the emit succeeds, so the source moves past a record it
    /// could never send instead of fetching it again for ever.
    #[tokio::test]
    async fn a_refused_record_with_no_dlq_is_dropped_and_counted() {
        use dfe_fetcher_core::batch::Outbound;
        use scalo::transport::GrpcConfig;
        use scalo::transport::filter::{FilterAction, FilterRule};

        let recorder = crate::metrics::recorded::Recorder::new();
        let _recording = recorder.install();
        let (default_rx, default_ep) = grpc_listener().await;
        let mut config = Config::default();
        config.output.output_type = OutputType::Grpc;
        config.output.grpc = Some(GrpcConfig {
            filters_out: vec![FilterRule {
                expression: r#"id == "poison""#.into(),
                action: FilterAction::Dlq,
            }],
            ..GrpcConfig::client(&default_ep)
        });
        config.dlq.enabled = false;
        let (sink, _metrics) = Box::pin(sink_over(config)).await;

        let report = sink
            .emit(vec![
                Outbound::new("fixture_land", r#"{"id":"poison"}"#),
                Outbound::new("fixture_land", r#"{"id":"clean"}"#),
            ])
            .await
            .expect("a permanent refusal does not fail the batch");

        assert_eq!(
            report,
            crate::emit::EmitReport {
                sent: 1,
                dead_lettered: 0,
                dropped: 1
            }
        );
        assert_eq!(received_ids(&default_rx).await, ["clean"]);
        assert_eq!(
            recorder.counter(
                "pipeline_dead_letters_dropped_total",
                &[("reason", "transport_refused")]
            ),
            Some(1)
        );
    }

    /// A default output that refuses the record must not hide one that is
    /// backpressured or down: the caller dead-letters a refusal and moves on,
    /// so the record would never reach the output that could still take it.
    /// A transport-wide failure outranks backpressure, which outranks a
    /// refusal, whichever order the outputs are declared in.
    #[tokio::test]
    async fn the_default_fan_out_reports_the_failure_that_must_be_retried() {
        use scalo::transport::filter::{FilterAction, FilterRule};
        use scalo::transport::{MemoryConfig, TransportSender};

        #[derive(Clone, Copy, Debug)]
        enum Output {
            Refusing,
            Full,
            Closed,
        }
        async fn transport(kind: Output) -> OutputTransport {
            let config = match kind {
                Output::Refusing => MemoryConfig {
                    filters_out: vec![FilterRule {
                        expression: r#"id == "r""#.into(),
                        action: FilterAction::Dlq,
                    }],
                    ..MemoryConfig::default()
                },
                Output::Full | Output::Closed => MemoryConfig {
                    buffer_size: 1,
                    ..MemoryConfig::default()
                },
            };
            let memory = Arc::new(MemoryTransport::new(&config).unwrap());
            match kind {
                Output::Full => {
                    assert!(matches!(
                        memory.send("t", Bytes::from_static(b"{}")).await,
                        SendResult::Ok
                    ));
                }
                Output::Closed => memory.close().await.unwrap(),
                Output::Refusing => {}
            }
            OutputTransport::Memory(memory)
        }

        for (outputs, want) in [
            ([Output::Refusing, Output::Full], "backpressured"),
            ([Output::Full, Output::Refusing], "backpressured"),
            ([Output::Refusing, Output::Closed], "transport"),
            ([Output::Full, Output::Closed], "transport"),
            ([Output::Closed, Output::Full], "transport"),
        ] {
            let mut transports = Vec::new();
            for kind in outputs {
                transports.push(transport(kind).await);
            }
            let output = OutputManager {
                transports,
                destinations: None,
            };
            let got = match output
                .send_all("t", Bytes::from_static(br#"{"id":"r"}"#))
                .await
            {
                Err(Error::Backpressured(_)) => "backpressured",
                Err(Error::Transport(_)) => "transport",
                Err(Error::TransportRecord(_)) => "refused",
                other => panic!("{outputs:?}: {other:?}"),
            };
            assert_eq!(got, want, "{outputs:?}");
        }
    }

    /// The scheduler fetches only when a send can deliver: with one default
    /// output down, every send fails, so the pipeline is not ready.
    #[tokio::test]
    async fn readiness_matches_what_a_send_to_every_default_output_needs() {
        use scalo::transport::MemoryConfig;

        for down in [vec![], vec![0], vec![1], vec![0, 1]] {
            let mut transports = Vec::new();
            for i in 0..2 {
                let memory = Arc::new(MemoryTransport::new(&MemoryConfig::default()).unwrap());
                if down.contains(&i) {
                    memory.close().await.unwrap();
                }
                transports.push(OutputTransport::Memory(memory));
            }
            let output = OutputManager {
                transports,
                destinations: None,
            };
            let sent = output
                .send_all("t", Bytes::from_static(br#"{"id":"r"}"#))
                .await
                .is_ok();
            let state = crate::pipeline::PipelineState::for_tests(
                crate::config::SharedConfig::new(Config::default()),
                Arc::new(crate::metrics::Metrics::new()),
                Some(output),
            );
            assert_eq!(state.is_ready(), sent, "outputs down: {down:?}");
            assert_eq!(state.output_healthy(), sent, "outputs down: {down:?}");
        }

        // Named destinations with no default transport never build an output
        // manager with an empty default list, so `all` over none is never read.
        // With no default broker or endpoint no manager is built: no output can
        // hold the pipeline unready, every send is refused as unconfigured, and
        // readiness is the memory guard's alone. `Orchestrator::new` builds a
        // guard that reads the whole container's working set, so the limit is
        // pinned (a limit of 1 byte is always under pressure) rather than left
        // to the host the test runs on.
        let destinations =
            "  destinations:\n    loader:\n      grpc:\n        endpoint: http://127.0.0.1:1\n";
        let parse = |yaml: String| {
            let (mut config, _) = Config::parse_yaml(&yaml, "fetcher.yaml").expect("config");
            config.dlq.enabled = false;
            config.output.validate_routes().expect("accepted");
            config
        };
        for (limit_bytes, pressured) in [(u64::MAX, false), (1, true)] {
            let guard = scalo::memory::MemoryGuard::new(scalo::memory::MemoryGuardConfig {
                limit_bytes,
                ..Default::default()
            });
            let orchestrator = Box::pin(crate::pipeline::Orchestrator::new(
                parse(format!("output:\n{destinations}")),
                Arc::new(crate::metrics::Metrics::new()),
                Arc::new(guard),
                tokio_util::sync::CancellationToken::new(),
            ))
            .await
            .expect("orchestrator");
            let state = orchestrator.state();
            assert!(state.output_healthy(), "destinations only");
            assert_eq!(state.is_ready(), !pressured, "destinations only");
            assert_eq!(state.probe_ready(), !pressured, "destinations only");
            assert!(matches!(
                state
                    .send_all(
                        "t",
                        Bytes::from_static(br#"{"id":"r"}"#),
                        &mut Taken::default()
                    )
                    .await,
                Err(Error::Config(_))
            ));
            assert!(matches!(
                state
                    .send_to(
                        &["loader"],
                        "t",
                        Bytes::from_static(br#"{"id":"r"}"#),
                        &mut Taken::default()
                    )
                    .await,
                Err(Error::Config(_))
            ));
        }
        // A default endpoint under an output type that names no transport does not load.
        let refused = Config::parse_yaml(
            &format!(
                "output:\n  type: none\n  grpc:\n    endpoint: http://127.0.0.1:1\n{destinations}"
            ),
            "fetcher.yaml",
        );
        assert!(matches!(refused, Err(Error::Config(_))));
    }

    /// A record over a bus destination's `message.max.bytes` is refused by
    /// librdkafka before any broker is asked, and scalo answers that with
    /// `FilteredDlq`: the record goes to the DLQ and still reaches the gRPC
    /// destination beside it.
    #[tokio::test]
    async fn a_fanout_record_over_a_bus_destinations_size_ceiling_is_dead_lettered() {
        use dfe_fetcher_core::batch::Outbound;
        use scalo::transport::GrpcConfig;

        let (default_rx, default_ep) = grpc_listener().await;
        let (loader_rx, loader_ep) = grpc_listener().await;
        let mut bus = ScaloKafkaConfig {
            // Nothing listens here: the size check is the producer's own.
            brokers: vec!["127.0.0.1:1".into()],
            group: String::new(),
            ..ScaloKafkaConfig::default()
        };
        bus.sizing.producer.message_max_bytes = Some(1000);
        let config = grpc_output(
            &default_ep,
            vec![
                (
                    "bus",
                    DestinationSpec {
                        grpc: None,
                        kafka: Some(KafkaDestination {
                            config: Some(bus),
                            topic: None,
                        }),
                    },
                ),
                (
                    "loader",
                    DestinationSpec {
                        grpc: Some(GrpcConfig::client(&loader_ep)),
                        kafka: None,
                    },
                ),
            ],
        );
        let dlq = tempfile::tempdir().unwrap();
        let sink = Box::pin(fanout_pipeline(config, dlq.path())).await;

        let route: Arc<[Arc<str>]> = ["bus", "loader"].into_iter().map(Arc::from).collect();
        let big = format!(r#"{{"id":"big","blob":"{}"}}"#, "x".repeat(4096));
        let report = sink
            .emit(vec![Outbound::new("fixture_land", big).with_route(route)])
            .await
            .expect("an over-size record does not fail the batch");

        assert_eq!(
            report,
            crate::emit::EmitReport {
                sent: 0,
                dead_lettered: 1,
                dropped: 0
            }
        );
        assert_eq!(received_ids(&loader_rx).await, ["big"]);
        assert_eq!(
            received_ids(&default_rx).await,
            [] as [std::string::String; 0]
        );
        let entries = dead_letters(dlq.path()).await;
        assert_eq!(entries.len(), 1);
        let parked: serde_json::Value = serde_json::from_slice(&entries[0].payload).unwrap();
        assert_eq!(parked["id"], "big");
        assert!(entries[0].reason.contains("bus"), "{}", entries[0].reason);
    }
}

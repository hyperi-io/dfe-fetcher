// Project:   dfe-fetcher
// File:      crates/fetcher/src/ingest/mod.rs
// Purpose:   HTTP ingest server for container extractors
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! HTTP ingest server for receiving data from container extractors.
//!
//! Container extractors in HTTP communication mode POST JSON data to this
//! server, which delivers it through the extractor sink to the outputs. A
//! POST is never held for the output: when the pipeline is not ready or the
//! record is backpressured the answer is `503` with `Retry-After` at once,
//! so the client backs off and re-sends. A body that splits into more objects
//! than the memory limit can hold is `413`. With `ingest.acknowledgements` off,
//! a ready pipeline answers `200` at once and delivers the record after. At
//! most `accumulate.in_flight` such deliveries run at once, and past that the
//! answer is `503` with `Retry-After`.
//!
//! ## Endpoints
//!
//! - `POST /ingest/{source}` -- Receive JSON payload for a source.
//!   The topic is derived from the source name + configured suffix.
//! - `GET /livez` -- Liveness check (via scalo `HttpServer`).
//! - `GET /readyz` -- Readiness check (via scalo `HttpServer`).
//!
//! ## Authentication
//!
//! All `/ingest` endpoints require an `Authorization: Bearer <token>` header
//! matching `ingest.auth_token`. With no token the listener refuses to start
//! unless `ingest.allow_unauthenticated` is set. The probe endpoints are
//! always exempt (K8s probes need unauthenticated access).

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{ConnectInfo, Path, State};
use axum::http::{Request, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use scalo::config::sensitive::SensitiveString;
use scalo::http_server::inbound::{BearerTokens, record_rejection};
use scalo::http_server::{HttpServer, HttpServerConfig};
use scalo::logger::security;
use scalo::transport::{AckKind, AcknowledgementsConfig};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::config::IngestConfig;
use crate::error::Error;
use crate::extractor::{Arrival, ExtractorSink, HOLD_BACKOFF, Prepared};
use crate::metrics::{ExtractorFailure, Metrics};
use crate::pipeline::{IntakeAcks, PipelineState};

/// What a refused client is told to wait before re-sending, in seconds.
const RETRY_AFTER_SECS: &str = "5";

/// Records delivered after their POST was answered that failed, for the
/// sampled log.
static DROPPED_AFTER_ANSWER: AtomicU64 = AtomicU64::new(0);

/// Shortest gap between two logs of a held or refused record, in ms.
const HOLD_WARN_EVERY_MS: u64 = 60_000;
/// When a held answered record was last warned of.
static HELD_WARNED: AtomicU64 = AtomicU64::new(0);
/// When a record the memory limit can never hold was last warned of.
static OVER_BUDGET_WARNED: AtomicU64 = AtomicU64::new(0);

/// Shortest gap between two logged accepted requests, in ms: what
/// [`record_rejection`] holds refused ones to.
const AUTH_LOG_INTERVAL_MS: u64 = 10_000;

/// When an accepted request was last logged.
static AUTH_LOGGED: AtomicU64 = AtomicU64::new(0);

/// With `acknowledgements` off, where a record goes after its POST is answered.
struct AfterAnswer {
    /// Holds a backpressured record until the output takes it, since no
    /// client is waiting.
    sink: ExtractorSink,
    /// One per delivery in flight, `accumulate.in_flight` in all.
    permits: Arc<Semaphore>,
}

/// Shared state for the ingest server.
struct IngestState {
    sink: ExtractorSink,
    after_answer: Option<AfterAnswer>,
    metrics: Arc<Metrics>,
    /// The accepted bearer token. `None` means no authentication required.
    auth_token: Option<BearerTokens>,
}

impl IngestState {
    /// The intake's sink: a backpressured record is refused at once.
    fn new(
        pipeline: Arc<PipelineState>,
        metrics: Arc<Metrics>,
        auth_token: Option<String>,
        acknowledgements: AcknowledgementsConfig,
    ) -> Self {
        let in_flight = pipeline.config().accumulate.in_flight.max(1);
        Self {
            sink: ExtractorSink::immediate(Arc::clone(&pipeline), Arc::clone(&metrics)),
            after_answer: (!acknowledgements.enabled).then(|| AfterAnswer {
                sink: ExtractorSink::new(pipeline, Arc::clone(&metrics)),
                permits: Arc::new(Semaphore::new(in_flight)),
            }),
            metrics,
            auth_token: auth_token.map(|token| BearerTokens::new([token])),
        }
    }

    /// Deliver one POSTed record, or with `acknowledgements` off take it for
    /// delivery on the intake tracker, which shutdown waits for.
    ///
    /// # Errors
    ///
    /// [`Error::OverBudget`] for a record whose split the memory limit can
    /// never hold, and [`Error::Backpressured`] when there is no room for it
    /// now, the output refuses it, or `accumulate.in_flight` answered records
    /// are still being delivered.
    async fn deliver(&self, source: &str, topic: &str, body: Bytes) -> Result<(), Error> {
        let Some(after_answer) = &self.after_answer else {
            let arrival = arrival(source, topic, body);
            return self.sink.deliver([arrival]).await.map(|_| ());
        };
        let Ok(permit) = Arc::clone(&after_answer.permits).try_acquire_owned() else {
            return Err(Error::Backpressured(
                "accumulate.in_flight answered records are already being delivered".into(),
            ));
        };
        // Before the answer, so a record there is no room for is refused.
        let ready = self
            .sink
            .prepare(arrival(source, topic, body.clone()))
            .await?;
        let sink = after_answer.sink.clone();
        let metrics = Arc::clone(&self.metrics);
        let (source, topic) = (source.to_owned(), topic.to_owned());
        self.sink.state().intake().spawn(async move {
            // Held until the delivery ends, so at most `accumulate.in_flight` records wait here.
            let _permit = permit;
            if let Err(e) = deliver_until_taken(&sink, &source, &topic, body, ready).await {
                metrics.add_extractor_records_failed("ingest", ExtractorFailure::Dropped, 1);
                if scalo::logger::log_sampled(&DROPPED_AFTER_ANSWER, 100) {
                    error!(
                        source,
                        topic,
                        error = %e,
                        dropped = DROPPED_AFTER_ANSWER.load(Ordering::Relaxed),
                        "An answered ingest record was not delivered and is lost \
                         (acknowledgements are off; sampled 1/100)"
                    );
                }
            }
        });
        Ok(())
    }

    /// Deliver one POSTed record and answer the client: `200` when the
    /// output took it, `413` when it splits into more objects than the memory
    /// limit can hold, `503` with `Retry-After` at once when the pipeline is
    /// not ready, has no room for it now or the output is backpressured, `503`
    /// for any other failure. With `acknowledgements` off, `200` once a ready
    /// pipeline has the record, delivered after, and `503` with `Retry-After`
    /// when `accumulate.in_flight` such deliveries are already in flight.
    async fn ingest(&self, source: &str, topic: &str, body: Bytes) -> Response {
        let start = std::time::Instant::now();
        if body.is_empty() {
            self.metrics.record_ingest_duration(start.elapsed());
            self.metrics.inc_ingest_request("error");
            return StatusCode::BAD_REQUEST.into_response();
        }
        debug!(source, topic, bytes = body.len(), "Ingest received");
        self.metrics.add_records_fetched(1);
        let outcome = if !self.sink.state().is_ready() {
            Err(not_ready())
        } else {
            self.deliver(source, topic, body).await
        };
        self.answer(start, source, topic, outcome)
    }

    /// The answer to a POST for `source` that arrived at `start`, counted.
    fn answer(
        &self,
        start: std::time::Instant,
        source: &str,
        topic: &str,
        outcome: Result<(), Error>,
    ) -> Response {
        self.metrics.record_ingest_duration(start.elapsed());
        match outcome {
            Ok(()) => {
                self.metrics.inc_ingest_request("success");
                StatusCode::OK.into_response()
            }
            Err(Error::Backpressured(reason)) => {
                self.metrics.inc_ingest_request("error");
                debug!(
                    source,
                    topic, reason, "Ingest refused, client told to retry"
                );
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    [(header::RETRY_AFTER, RETRY_AFTER_SECS)],
                    "server is overloaded",
                )
                    .into_response()
            }
            Err(e @ Error::OverBudget { .. }) => {
                self.metrics.inc_ingest_request("error");
                if scalo::logger::log_debounced(&OVER_BUDGET_WARNED, HOLD_WARN_EVERY_MS) {
                    warn!(source, topic, error = %e, "Ingest refused a record (debounced, max 1/min)");
                }
                (
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "too many records in one request",
                )
                    .into_response()
            }
            Err(e) => {
                self.metrics.inc_ingest_request("error");
                error!(source, topic, error = %e, "Failed to deliver ingest message");
                StatusCode::SERVICE_UNAVAILABLE.into_response()
            }
        }
    }
}

/// One POSTed record as the sink takes it.
fn arrival<'a>(source: &'a str, topic: &'a str, payload: Bytes) -> Arrival<'a> {
    Arrival {
        source,
        fetcher_source: "ingest",
        topic,
        payload,
    }
}

fn not_ready() -> Error {
    Error::Backpressured("pipeline not ready".into())
}

/// Send `ready`, the rows of an answered `body`, again with a growing pause
/// until the outputs take them, for as long as the process runs. Only a
/// failure no retry can clear (no output configured) ends it sooner.
async fn deliver_until_taken(
    sink: &ExtractorSink,
    source: &str,
    topic: &str,
    body: Bytes,
    ready: Prepared,
) -> Result<(), Error> {
    let shutdown = sink.state().shutdown();
    let mut failures: u32 = 0;
    let mut sent = sink.emit(ready).await;
    while let Err(e) = &sent
        && !matches!(e, Error::Config(_))
        && !shutdown.is_cancelled()
    {
        failures = failures.saturating_add(1);
        let pause = HOLD_BACKOFF.delay(failures);
        if scalo::logger::log_debounced(&HELD_WARNED, HOLD_WARN_EVERY_MS) {
            warn!(
                source,
                topic,
                error = %e,
                retry_in_ms = pause.as_millis(),
                "Outputs cannot take an answered ingest record: holding it until they recover"
            );
        }
        tokio::select! {
            () = shutdown.cancelled() => {}
            () = tokio::time::sleep(pause) => {}
        }
        sent = sink.deliver([arrival(source, topic, body.clone())]).await;
    }
    sent.map(|_| ())
}

/// Admits a request to the two `/ingest` routes before its body is read: a
/// bearer token when one is configured, then a ready pipeline. The probe routes
/// scalo's `HttpServer` serves sit outside it.
async fn admit_middleware(
    State(state): State<Arc<IngestState>>,
    request: Request<Body>,
    next: Next,
) -> Response {
    let start = std::time::Instant::now();
    if let Some(tokens) = &state.auth_token
        && let Err(refused) = authenticate(tokens, &request)
    {
        return refused.into_response();
    }
    if !state.sink.state().is_ready() {
        state.metrics.add_records_fetched(1);
        return state.answer(start, request.uri().path(), "", Err(not_ready()));
    }
    next.run(request).await
}

/// Check `request`'s bearer token against `tokens`.
fn authenticate(tokens: &BearerTokens, request: &Request<Body>) -> Result<(), StatusCode> {
    let peer = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ConnectInfo(peer)| peer.ip());
    let authorization = request
        .headers()
        .get(header::AUTHORIZATION)
        .map(|value| value.to_str().unwrap_or_default());
    if let Err(rejection) = tokens.verify(authorization) {
        record_rejection("ingest_bearer", rejection, peer);
        return Err(StatusCode::UNAUTHORIZED);
    }
    if scalo::logger::log_debounced(&AUTH_LOGGED, AUTH_LOG_INTERVAL_MS) {
        security::auth_success("ingest_bearer", "container_extractor", peer);
    }
    Ok(())
}

/// Start the ingest HTTP server: bind its listener, then serve on its own
/// task until `shutdown`. `None` when the listener is disabled.
///
/// The bind happens before this returns, so a port that is taken fails the
/// fetcher's startup instead of leaving it ready with no intake. A server
/// that stops before `shutdown` cancels it, so the process exits non-zero to
/// be restarted.
///
/// # Errors
///
/// Returns an error when the token resolves empty without
/// `ingest.allow_unauthenticated`, or the listener cannot bind; the task's
/// result is the server's own failure.
pub async fn spawn_ingest_server(
    config: &IngestConfig,
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    shutdown: CancellationToken,
) -> anyhow::Result<Option<tokio::task::JoinHandle<anyhow::Result<()>>>> {
    if !config.enabled {
        info!("Ingest server disabled");
        return Ok(None);
    }
    // With acknowledgements on, a POST is answered only once its record is
    // delivered or dead-lettered.
    pipeline.publish_guarantee(
        "ingest",
        Some(&IntakeAcks {
            kind: AckKind::Push,
            enabled: config.acknowledgements.enabled,
        }),
    );

    let resolved_token = match config.auth_token.as_ref().map(SensitiveString::expose) {
        Some(token) if !token.is_empty() => {
            info!("Ingest server authentication enabled");
            Some(token.to_string())
        }
        _ if config.allow_unauthenticated => {
            warn!(
                "Ingest server running without authentication (ingest.allow_unauthenticated) \
                 -- anything that can reach the port can write to any topic"
            );
            None
        }
        _ => {
            anyhow::bail!(
                "ingest auth_token resolved empty -- refusing to run the listener open; set \
                 ingest.allow_unauthenticated: true to allow it"
            );
        }
    };

    let state = Arc::new(IngestState::new(
        pipeline,
        metrics,
        resolved_token,
        config.acknowledgements,
    ));

    let app = Router::new()
        .route("/ingest/{source}", post(handle_ingest))
        .route("/ingest/{source}/{topic}", post(handle_ingest_with_topic))
        .with_state(state.clone())
        .layer(axum::middleware::from_fn_with_state(
            state,
            admit_middleware,
        ))
        .layer(axum::extract::DefaultBodyLimit::max(config.max_body_size));

    let server = HttpServer::new(HttpServerConfig {
        max_body_bytes: config.max_body_size,
        ..HttpServerConfig::new(&config.bind_address)
    });
    let (handle, serving) = server
        .serve_with_handle(app)
        .await
        .map_err(|e| anyhow::anyhow!("ingest listener cannot bind {}: {e}", config.bind_address))?;
    info!(addr = %config.bind_address, "Ingest server listening");

    Ok(Some(tokio::spawn(async move {
        let mut serving = std::pin::pin!(serving);
        tokio::select! {
            ended = &mut serving => {
                shutdown.cancel();
                let reason = ended.err().map_or_else(|| "stopped".to_owned(), |e| e.to_string());
                return Err(anyhow::anyhow!("ingest server ended before shutdown: {reason}"));
            }
            () = shutdown.cancelled() => handle.shutdown(),
        }
        serving
            .await
            .map_err(|e| anyhow::anyhow!("Ingest server error: {e}"))?;
        info!("Ingest server stopped");
        Ok(())
    })))
}

/// Handle POST /ingest/{source}
///
/// Topic is derived from source name using the configured topic suffix.
async fn handle_ingest(
    State(state): State<Arc<IngestState>>,
    Path(source): Path<String>,
    body: Bytes,
) -> Response {
    let topic = format!("{}{}", source, state.sink.state().topic_suffix());
    state.ingest(&source, &topic, body).await
}

/// Handle POST /ingest/{source}/{topic}
///
/// Topic is provided explicitly in the URL path.
async fn handle_ingest_with_topic(
    State(state): State<Arc<IngestState>>,
    Path((source, topic)): Path<(String, String)>,
    body: Bytes,
) -> Response {
    state.ingest(&source, &topic, body).await
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    use crate::config::Config;
    use crate::config::SharedConfig;

    /// Build a test app with optional auth token.
    fn test_app_with_auth(auth_token: Option<String>) -> (Router, Arc<PipelineState>) {
        test_app_over(None, auth_token)
    }

    /// The test app over `output` (none, or an in-process transport).
    fn test_app_over(
        output: Option<crate::output::OutputManager>,
        auth_token: Option<String>,
    ) -> (Router, Arc<PipelineState>) {
        test_app_acks(
            Config::default(),
            output,
            auth_token,
            AcknowledgementsConfig::default(),
        )
    }

    /// The test app under `config` over `output`, answering as
    /// `acknowledgements` says.
    fn test_app_acks(
        config: Config,
        output: Option<crate::output::OutputManager>,
        auth_token: Option<String>,
        acknowledgements: AcknowledgementsConfig,
    ) -> (Router, Arc<PipelineState>) {
        let pipeline =
            PipelineState::for_tests(SharedConfig::new(config), Arc::new(Metrics::new()), output);
        app_over_state(pipeline, auth_token, acknowledgements)
    }

    /// The test app over `pipeline`.
    fn app_over_state(
        pipeline: PipelineState,
        auth_token: Option<String>,
        acknowledgements: AcknowledgementsConfig,
    ) -> (Router, Arc<PipelineState>) {
        let pipeline = Arc::new(pipeline);
        let state = Arc::new(IngestState::new(
            pipeline.clone(),
            Arc::new(Metrics::new()),
            auth_token,
            acknowledgements,
        ));

        let app = Router::new()
            .route("/ingest/{source}", post(handle_ingest))
            .route("/ingest/{source}/{topic}", post(handle_ingest_with_topic))
            .with_state(state.clone())
            .layer(axum::middleware::from_fn_with_state(
                state,
                admit_middleware,
            ));

        (app, pipeline)
    }

    async fn post_event(app: Router, uri: &str) -> axum::response::Response {
        post_body(app, uri, r#"{"event":"test"}"#).await
    }

    async fn post_body(app: Router, uri: &str, body: impl Into<Body>) -> axum::response::Response {
        app.oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .body(body.into())
                .unwrap(),
        )
        .await
        .unwrap()
    }

    /// An in-process output that holds `records` until they are read.
    fn memory_output(records: usize) -> crate::output::OutputManager {
        use scalo::transport::{MemoryConfig, MemoryTransport};

        let transport = MemoryTransport::new(&MemoryConfig {
            buffer_size: records,
            ..MemoryConfig::default()
        })
        .expect("memory transport");
        crate::output::OutputManager::memory(Arc::new(transport))
    }

    /// The test app over an in-process output, `short` bytes under the
    /// smallest memory limit `body` posted to `/ingest/tool` is split in.
    fn limited_app(
        body: &Bytes,
        acknowledgements: bool,
        short: u64,
    ) -> (Router, Arc<PipelineState>) {
        let pipeline = PipelineState::for_tests(
            SharedConfig::new(Config::default()),
            Arc::new(Metrics::new()),
            Some(memory_output(1000)),
        );
        let smallest = pipeline.limit_to_split("tool", "ingest", body);
        app_over_state(
            pipeline.limited_to(smallest - short),
            None,
            AcknowledgementsConfig::new(acknowledgements),
        )
    }

    /// Twenty small objects in one array.
    fn several() -> Bytes {
        Bytes::from(format!("[{}{{}}]", "{},".repeat(19)))
    }

    fn assert_retry(response: &axum::response::Response) {
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response.headers().get(header::RETRY_AFTER).unwrap(),
            RETRY_AFTER_SECS
        );
    }

    /// A body that splits into more than its share of the memory limit is
    /// answered `413`, whether the answer waits for delivery or not.
    #[tokio::test]
    async fn a_body_past_its_share_of_the_memory_limit_is_answered_413() {
        for acknowledgements in [true, false] {
            for (short, want) in [(0, StatusCode::OK), (8, StatusCode::PAYLOAD_TOO_LARGE)] {
                let (app, _) = limited_app(&several(), acknowledgements, short);
                let response = post_body(app, "/ingest/tool", several()).await;
                assert_eq!(
                    response.status(),
                    want,
                    "acknowledgements {acknowledgements}, {short} bytes short"
                );
            }
        }
    }

    /// A body there is no room for now is answered `503` with `Retry-After`,
    /// and taken once there is.
    #[tokio::test]
    async fn a_body_with_no_room_for_it_yet_is_answered_503_with_retry_after() {
        for acknowledgements in [true, false] {
            let (app, pipeline) = limited_app(&several(), acknowledgements, 0);
            let guard = pipeline.memory_guard();
            let other = guard
                .lease(guard.limit_bytes() / 2)
                .expect("half the limit");
            assert!(pipeline.is_ready(), "half the limit is under the threshold");

            assert_retry(&post_body(app.clone(), "/ingest/tool", several()).await);

            drop(other);
            let response = post_body(app, "/ingest/tool", several()).await;
            assert_eq!(response.status(), StatusCode::OK);
        }
    }

    /// A pipeline that is not ready answers before it reads the body.
    #[tokio::test]
    async fn a_pipeline_that_is_not_ready_never_reads_the_body() {
        use std::sync::atomic::AtomicBool;

        let (app, pipeline) = limited_app(&several(), true, 0);
        let guard = pipeline.memory_guard();
        let _other = guard.lease(guard.limit_bytes()).expect("the whole limit");
        let read = Arc::new(AtomicBool::new(false));
        let seen = Arc::clone(&read);
        let body = Body::from_stream(futures::stream::once(async move {
            seen.store(true, Ordering::Relaxed);
            Ok::<_, std::convert::Infallible>(Bytes::from_static(b"{}"))
        }));

        assert_retry(&post_body(app, "/ingest/tool", body).await);

        assert!(!read.load(Ordering::Relaxed), "the body was read");
    }

    /// The server takes a body up to `ingest.max_body_size`, past the size it
    /// would stop at by default, and refuses one over it.
    #[tokio::test]
    async fn a_body_is_taken_up_to_max_body_size() {
        const MIB: usize = 1024 * 1024;

        let metrics = Arc::new(Metrics::new());
        let pipeline = Arc::new(PipelineState::for_tests(
            SharedConfig::new(Config::default()),
            Arc::clone(&metrics),
            Some(memory_output(100_000)),
        ));
        let address = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|free| free.local_addr())
            .unwrap();
        let config = IngestConfig {
            enabled: true,
            bind_address: address.to_string(),
            max_body_size: 20 * MIB,
            allow_unauthenticated: true,
            ..Default::default()
        };
        let shutdown = CancellationToken::new();
        let server = spawn_ingest_server(&config, pipeline, metrics, shutdown.clone())
            .await
            .expect("started")
            .expect("enabled");

        let object = format!(r#"{{"a":"{}"}}"#, "x".repeat(1015));
        let client = reqwest::Client::new();
        for (mib, want) in [(18, 200), (21, 413)] {
            let answer = client
                .post(format!("http://{address}/ingest/tool"))
                .body(object.repeat(mib * MIB / object.len()))
                .send()
                .await
                .expect("answered");
            assert_eq!(answer.status().as_u16(), want, "{mib} MiB");
        }
        shutdown.cancel();
        server.await.unwrap().expect("a clean stop");
    }

    /// With acknowledgements off, a record already answered is sent again
    /// after a failure that passes: here a dead-letter queue that can't be
    /// written to, then can.
    #[tokio::test]
    async fn an_answered_record_is_sent_again_after_a_failure_that_passes() {
        let dir = tempfile::tempdir().unwrap();
        let mut dlq = Config::default().dlq;
        dlq.enabled = true;
        dlq.mode = scalo::dlq::DlqMode::FileOnly;
        dlq.file.path = dir.path().to_path_buf();
        let dlq = scalo::dlq::Dlq::spawn(&dlq, "dfe-fetcher", None, CancellationToken::new())
            .expect("dlq");
        // A plain file where the queue's directory belongs: every write fails.
        let queue = dir.path().join("dfe-fetcher");
        std::fs::remove_dir_all(&queue).unwrap();
        std::fs::write(&queue, b"not a directory").unwrap();
        let pipeline = PipelineState::for_tests_with_dlq(
            SharedConfig::new(Config::default()),
            Arc::new(Metrics::new()),
            Some(memory_output(1)),
            dlq,
        );
        let (app, _pipeline) = app_over_state(pipeline, None, AcknowledgementsConfig::new(false));

        let response = post_body(app, "/ingest/tool", r#"{"a":1} not json"#).await;
        assert_eq!(response.status(), StatusCode::OK);
        tokio::time::sleep(Duration::from_millis(300)).await;
        std::fs::remove_file(&queue).unwrap();
        std::fs::create_dir(&queue).unwrap();

        let held = queue.join("dlq.ndjson");
        tokio::time::timeout(Duration::from_secs(20), async {
            while !std::fs::read_to_string(&held).is_ok_and(|text| text.lines().count() == 1) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the record reaches the queue once it can be written to");
    }

    /// A pipeline whose output is down is not ready (the predicate the
    /// scheduler stalls on), and the intake says so at once: `503` with
    /// `Retry-After`, before the record reaches the output, and long before
    /// a held send would have kept the POST waiting.
    #[tokio::test]
    async fn a_pipeline_that_is_not_ready_refuses_the_post_at_once_with_retry_after() {
        use scalo::transport::{MemoryConfig, MemoryTransport, TransportBase};

        let transport =
            Arc::new(MemoryTransport::new(&MemoryConfig::default()).expect("memory transport"));
        let (app, pipeline) = test_app_over(
            Some(crate::output::OutputManager::memory(Arc::clone(&transport))),
            None,
        );
        assert!(
            pipeline.is_ready(),
            "probe {} output {} pressure {:.3} of {} bytes",
            pipeline.probe_ready(),
            pipeline.output_healthy(),
            pipeline.memory_guard().pressure_ratio(),
            pipeline.memory_guard().limit_bytes(),
        );
        transport.close().await.expect("close");
        assert!(!pipeline.is_ready(), "a closed output is not ready");

        let started = std::time::Instant::now();
        let response = post_event(app, "/ingest/test_source").await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response.headers().get(header::RETRY_AFTER).unwrap(),
            RETRY_AFTER_SECS
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "answered at once, not after a held send: {:?}",
            started.elapsed()
        );
    }

    /// An output that refuses a record (an in-process transport with a
    /// channel of one, already full) is a `503` with `Retry-After` on the
    /// first pass; the intake never re-sends on the client's behalf.
    #[tokio::test]
    async fn a_backpressured_send_refuses_the_post_at_once_with_retry_after() {
        use scalo::transport::{MemoryConfig, MemoryTransport};

        let transport = Arc::new(
            MemoryTransport::new(&MemoryConfig {
                buffer_size: 1,
                ..MemoryConfig::default()
            })
            .expect("memory transport"),
        );
        let (app, pipeline) = test_app_over(
            Some(crate::output::OutputManager::memory(Arc::clone(&transport))),
            None,
        );
        assert!(
            pipeline.is_ready(),
            "probe {} output {} pressure {:.3} of {} bytes",
            pipeline.probe_ready(),
            pipeline.output_healthy(),
            pipeline.memory_guard().pressure_ratio(),
            pipeline.memory_guard().limit_bytes(),
        );
        assert_eq!(
            post_event(app.clone(), "/ingest/test_source")
                .await
                .status(),
            StatusCode::OK,
            "the channel of one takes the first record"
        );

        let started = std::time::Instant::now();
        let response = post_event(app, "/ingest/test_source/topic").await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response.headers().get(header::RETRY_AFTER).unwrap(),
            RETRY_AFTER_SECS
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "one pass, no retry backoff: {:?}",
            started.elapsed()
        );
    }

    /// With acknowledgements off, a POST is answered `200` at once even while
    /// the output is backpressured, and its record is delivered after, once
    /// the output takes records again. The held record keeps its memory
    /// lease, and past `accumulate.in_flight` held deliveries a POST is told
    /// to retry.
    #[tokio::test]
    async fn with_acknowledgements_off_a_post_is_answered_at_once_and_delivered_after() {
        use scalo::transport::{MemoryConfig, MemoryTransport, TransportReceiver, TransportSender};

        let transport = Arc::new(
            MemoryTransport::new(&MemoryConfig {
                buffer_size: 1,
                ..MemoryConfig::default()
            })
            .expect("memory transport"),
        );
        // The one slot taken: every send is backpressured until it is read.
        assert!(matches!(
            TransportSender::send(&*transport, "filler", Bytes::from_static(b"{}")).await,
            scalo::transport::SendResult::Ok
        ));
        let mut config = Config::default();
        config.accumulate.in_flight = 1;
        let (app, pipeline) = test_app_acks(
            config,
            Some(crate::output::OutputManager::memory(Arc::clone(&transport))),
            None,
            AcknowledgementsConfig::new(false),
        );

        let started = std::time::Instant::now();
        let response = post_event(app.clone(), "/ingest/second").await;
        assert_eq!(response.status(), StatusCode::OK, "answered, not refused");
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "answered before delivery: {:?}",
            started.elapsed()
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            while pipeline.memory_guard().current_bytes() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the held record is leased on the memory guard");
        let over_cap = post_event(app, "/ingest/third").await;
        assert_eq!(over_cap.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            over_cap.headers().get(header::RETRY_AFTER).unwrap(),
            RETRY_AFTER_SECS
        );

        let filler = transport.recv(1).await.expect("recv");
        assert_eq!(filler.records.len(), 1);
        let second = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let batch = transport.recv(1).await.expect("recv");
                if !batch.records.is_empty() {
                    return batch;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("delivered once the channel frees");
        let row: serde_json::Value =
            serde_json::from_slice(&second.records[0].payload).expect("json");
        assert_eq!(row["_source"], "second");
    }

    /// The test app with no auth configured.
    fn test_app() -> (Router, Arc<PipelineState>) {
        test_app_with_auth(None)
    }

    #[tokio::test]
    async fn test_ingest_empty_body_rejected() {
        let (app, _) = test_app();

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/ingest/test_source")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    // -- Auth tests --

    #[tokio::test]
    async fn test_ingest_no_auth_configured_allows_requests() {
        let (app, _) = test_app_with_auth(None);

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/ingest/test_source")
                    .body(Body::from(r#"{"event":"test"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();

        // Should pass through (may be OK or SERVICE_UNAVAILABLE depending on
        // pipeline state, but NOT 401)
        assert_ne!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn test_ingest_rejects_missing_token() {
        let (app, _) = test_app_with_auth(Some("secret-token-123".to_string()));

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/ingest/test_source")
                    .body(Body::from(r#"{"event":"test"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn test_ingest_rejects_wrong_token() {
        let (app, _) = test_app_with_auth(Some("secret-token-123".to_string()));

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/ingest/test_source")
                    .header("Authorization", "Bearer wrong-token")
                    .body(Body::from(r#"{"event":"test"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn test_ingest_rejects_non_bearer_scheme() {
        let (app, _) = test_app_with_auth(Some("secret-token-123".to_string()));

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/ingest/test_source")
                    .header("Authorization", "Basic dXNlcjpwYXNz")
                    .body(Body::from(r#"{"event":"test"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn test_ingest_accepts_valid_token() {
        let (app, _) = test_app_with_auth(Some("secret-token-123".to_string()));

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/ingest/test_source")
                    .header("Authorization", "Bearer secret-token-123")
                    .body(Body::from(r#"{"event":"test"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();

        // Should NOT be 401 -- passed auth. May be OK or SERVICE_UNAVAILABLE
        // depending on pipeline/kafka state.
        assert_ne!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn test_ingest_with_topic_requires_auth() {
        let (app, _) = test_app_with_auth(Some("secret-token-123".to_string()));

        // Without token -- rejected
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/ingest/test_source/my_topic")
                    .body(Body::from(r#"{"event":"test"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    // -- Additional handler coverage --

    /// POST /ingest/{source} with a valid JSON body. The default pipeline
    /// has no output transports configured, so the sink will either fail
    /// with SERVICE_UNAVAILABLE or succeed (if a no-op). Either way, the
    /// handler code path is exercised and the response must NOT be
    /// BAD_REQUEST (empty body) or UNAUTHORIZED (no auth required here).
    #[tokio::test]
    async fn test_handle_ingest_success_path() {
        let (app, _) = test_app();

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/ingest/aws")
                    .body(Body::from(r#"{"event":"test","id":1}"#))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_ne!(response.status(), StatusCode::BAD_REQUEST);
        assert_ne!(response.status(), StatusCode::UNAUTHORIZED);
        // The most likely outcome without output is 503 or 200; either covers
        // the handler's happy/error branch.
        assert!(
            response.status() == StatusCode::OK
                || response.status() == StatusCode::SERVICE_UNAVAILABLE,
            "unexpected status: {}",
            response.status()
        );
    }

    /// POST /ingest/{source}/{topic} with a valid JSON body and explicit topic.
    #[tokio::test]
    async fn test_handle_ingest_with_topic_success_path() {
        let (app, _) = test_app();

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/ingest/aws/custom_topic")
                    .body(Body::from(r#"{"event":"test","id":42}"#))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_ne!(response.status(), StatusCode::BAD_REQUEST);
        assert_ne!(response.status(), StatusCode::UNAUTHORIZED);
        assert!(
            response.status() == StatusCode::OK
                || response.status() == StatusCode::SERVICE_UNAVAILABLE,
            "unexpected status: {}",
            response.status()
        );
    }

    /// POST /ingest/{source}/{topic} with an empty body must be rejected
    /// with 400 Bad Request before any pipeline delivery.
    #[tokio::test]
    async fn test_handle_ingest_with_topic_empty_body_rejected() {
        let (app, _) = test_app();

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/ingest/aws/custom_topic")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    /// Auth middleware must handle a long (256-byte) bearer token correctly.
    #[tokio::test]
    async fn test_admit_middleware_long_token() {
        let token: String = "a".repeat(256);
        let (app, _) = test_app_with_auth(Some(token.clone()));

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/ingest/test_source")
                    .header("Authorization", format!("Bearer {token}"))
                    .body(Body::from(r#"{"event":"test"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();

        // Correct token -- must not be rejected for auth reasons.
        assert_ne!(response.status(), StatusCode::UNAUTHORIZED);
    }

    /// A disabled listener starts nothing and binds no socket.
    #[tokio::test]
    async fn a_disabled_listener_starts_nothing() {
        let config = IngestConfig {
            enabled: false,
            ..Default::default()
        };

        let app_config = Config::default();
        let shared = SharedConfig::new(app_config);
        let metrics = Arc::new(Metrics::new());
        let pipeline = Arc::new(PipelineState::for_tests(shared, Arc::clone(&metrics), None));

        let shutdown = CancellationToken::new();
        let result = spawn_ingest_server(&config, pipeline, metrics, shutdown).await;

        assert!(
            result.expect("disabled is not an error").is_none(),
            "nothing is served"
        );
    }

    /// A token that resolves empty refuses to start the listener, rather than
    /// running it open, unless the config opts in.
    #[tokio::test]
    async fn an_empty_resolved_token_refuses_to_run_the_listener_open() {
        let config = IngestConfig {
            enabled: true,
            bind_address: "127.0.0.1:0".to_string(),
            auth_token: Some(SensitiveString::from(String::new())),
            ..Default::default()
        };

        let shared = SharedConfig::new(Config::default());
        let metrics = Arc::new(Metrics::new());
        let pipeline = Arc::new(PipelineState::for_tests(shared, Arc::clone(&metrics), None));

        let err = spawn_ingest_server(&config, pipeline, metrics, CancellationToken::new())
            .await
            .expect_err("an empty token must not run the listener open");
        assert!(
            err.to_string().contains("allow_unauthenticated"),
            "the error names the opt-in: {err}"
        );
    }

    /// A listener that cannot bind is an error before the server task
    /// starts, so startup refuses rather than running with no intake while
    /// readiness reads ready; a free port serves until shutdown.
    #[tokio::test]
    async fn a_listener_that_cannot_bind_fails_the_start() {
        let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let shared = SharedConfig::new(Config::default());
        let metrics = Arc::new(Metrics::new());
        let pipeline = Arc::new(PipelineState::for_tests(shared, Arc::clone(&metrics), None));
        let config = IngestConfig {
            enabled: true,
            bind_address: taken.local_addr().unwrap().to_string(),
            allow_unauthenticated: true,
            ..Default::default()
        };
        let err = spawn_ingest_server(
            &config,
            Arc::clone(&pipeline),
            Arc::clone(&metrics),
            CancellationToken::new(),
        )
        .await
        .expect_err("the port is taken");
        assert!(err.to_string().contains("bind"), "{err}");

        let free = IngestConfig {
            bind_address: "127.0.0.1:0".to_string(),
            ..config
        };
        let shutdown = CancellationToken::new();
        let server = spawn_ingest_server(&free, pipeline, metrics, shutdown.clone())
            .await
            .expect("a free port starts")
            .expect("enabled");
        shutdown.cancel();
        server.await.unwrap().expect("a clean stop");
    }

    /// `Authorization: Bearer ` (with trailing space, empty token) must be
    /// rejected -- empty string token will never match the configured token.
    #[tokio::test]
    async fn test_admit_middleware_bearer_prefix_empty_token() {
        let (app, _) = test_app_with_auth(Some("secret-token-123".to_string()));

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/ingest/test_source")
                    .header("Authorization", "Bearer ")
                    .body(Body::from(r#"{"event":"test"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    /// The scheme is matched without case and the spaces after it are skipped.
    #[tokio::test]
    async fn the_bearer_scheme_is_read_as_the_rfc_writes_it() {
        for header in ["Bearer  token", "bearer token"] {
            let (app, _) = test_app_with_auth(Some("token".to_string()));
            let response = app
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/ingest/test_source")
                        .header("Authorization", header)
                        .body(Body::from(r#"{"event":"test"}"#))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_ne!(response.status(), StatusCode::UNAUTHORIZED, "{header}");
        }
    }
}

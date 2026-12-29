// Project:   dfe-fetcher
// File:      crates/fetcher/tests/integration/refused_unit.rs
// Purpose:   A unit the provider refuses for good does not hold its source's other units
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One connection with a unit that is always refused, run by the scheduler
//! over a stored cursor hours behind, for every shipped profile with more than
//! one windowed unit an operator grants separately.

use std::sync::{Arc, LazyLock};
use std::time::Duration;

use chrono::Utc;
use metrics_util::debugging::DebuggingRecorder;
use scalo::transport::{MemoryConfig, MemoryTransport, TransportReceiver};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

use dfe_fetcher::config::{
    AwsService, AwsSourceConfig, AzureService, AzureSourceConfig, Config, GcpService,
    GcpSourceConfig, GoogleWorkspaceService, GoogleWorkspaceSourceConfig, M365Service,
    M365SourceConfig, OnePasswordService, OnePasswordSourceConfig, SalesforceService,
    SalesforceSourceConfig, SharedConfig,
};
use dfe_fetcher::cursor::file::FileCursorStore;
use dfe_fetcher::cursor::{CursorStore, CursorValue};
use dfe_fetcher::driver::{Driver, DriverParts, rest_source};
use dfe_fetcher::emit::Emitter;
use dfe_fetcher::metrics::Metrics;
use dfe_fetcher::output::OutputManager;
use dfe_fetcher::pipeline::PipelineState;
use dfe_fetcher::scheduler::Scheduler;
use dfe_fetcher_rest::profile::RestInstance;

/// Ticks of the healthy unit each case waits for.
const TICKS: usize = 4;

/// A service-account key no provider holds.
static ACCOUNT_KEY: LazyLock<String> = LazyLock::new(|| {
    let (private_pem, _) = crate::common::rsa_key_pair();
    crate::common::service_account_key(&private_pem, "audit@example.com", "unused")
});

/// One shipped profile against the local server.
struct Case {
    source: &'static str,
    config: Config,
    /// The instance, for a profile with no typed block.
    instance: Option<RestInstance>,
    /// Text in the requests the provider refuses, and in no other unit's.
    refused: &'static str,
    /// Text in the healthy unit's requests and in no other unit's.
    healthy: &'static str,
}

/// A request's path, decoded query, AWS operation and body as one line.
fn text(request: &Request) -> String {
    let query = request
        .url
        .query_pairs()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    let operation = request.headers.get("x-amz-target");
    format!(
        "{}?{query} {} {}",
        request.url.path(),
        operation.map_or("", |v| v.to_str().unwrap_or_default()),
        String::from_utf8_lossy(&request.body)
    )
}

/// The earliest and latest `YYYY-MM-DDTHH:MM:SS` in `text`, or epoch seconds
/// where it has none.
fn window(text: &str) -> Option<(String, String)> {
    let bytes = text.as_bytes();
    let mut found = (0..bytes.len().saturating_sub(18))
        .filter(|&i| {
            bytes[i..i + 19].iter().enumerate().all(|(n, b)| match n {
                4 | 7 => *b == b'-',
                10 => *b == b'T',
                13 | 16 => *b == b':',
                _ => b.is_ascii_digit(),
            })
        })
        .map(|i| text[i..i + 19].to_owned())
        .collect::<Vec<_>>();
    if found.is_empty() {
        found = text
            .split(|c: char| !c.is_ascii_digit())
            .filter(|digits| digits.len() == 10)
            .map(str::to_owned)
            .collect();
    }
    Some((found.iter().min()?.clone(), found.iter().max()?.clone()))
}

/// The provider: a token for a token exchange, a refusal for the refused unit,
/// one row named for its window's start for the healthy unit, and nothing for
/// any other unit.
fn answer(request: &Request, refused: &str, healthy: &str, base: &str) -> ResponseTemplate {
    let text = text(request);
    if text.contains("/token?") {
        return ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "tok", "token_type": "Bearer", "expires_in": 3599, "instance_url": base,
        }));
    }
    if text.contains(refused) {
        // The AWS JSON protocol answers a missing permission with a 400.
        let status = if text.contains("LookupEvents") {
            400
        } else {
            403
        };
        return ResponseTemplate::new(status)
            .set_body_json(json!({"error": {"code": "refused", "message": "permission missing"}}));
    }
    // OMAP answers a bare array, and its items point at blobs.
    if text.contains("/feed/subscriptions/") {
        return ResponseTemplate::new(200).set_body_json(json!([]));
    }
    let rows = if text.contains(healthy) {
        vec![json!({"id": window(&text).map(|w| w.0)})]
    } else {
        Vec::new()
    };
    ResponseTemplate::new(200).set_body_json(json!({
        "value": rows, "records": rows, "items": rows, "data": rows, "entries": rows,
        "Findings": rows, "Events": [], "done": true, "has_more": false,
    }))
}

fn base_config() -> Config {
    let mut config = Config::default();
    config.kafka.brokers = vec!["localhost:9092".into()];
    config.dlq.enabled = false;
    config.scheduler.jitter_percent = 0;
    config.scheduler.default_interval_secs = 1;
    config.cursor.default_window_hours = 1;
    config
}

fn cases(base: &str) -> Vec<Case> {
    let none = std::collections::HashMap::new;
    let token = Some(format!("{base}/token"));
    let mut m365 = base_config();
    m365.sources.m365 = M365SourceConfig {
        enabled: true,
        tenant_id: Some("t".into()),
        client_id: Some("c".into()),
        client_secret: Some("s".to_string().into()),
        management_url_override: Some(base.into()),
        graph_url_override: Some(base.into()),
        token_url_override: token.clone(),
        // `audit_log` with no `content_types` is the documented default set.
        services: vec![M365Service {
            name: "audit_log".into(),
            config: none(),
        }],
        ..M365SourceConfig::default()
    };
    let mut azure = base_config();
    azure.sources.azure = AzureSourceConfig {
        enabled: true,
        tenant_id: Some("t".into()),
        client_id: Some("c".into()),
        client_secret: Some("s".to_string().into()),
        subscription_id: Some("sub".into()),
        management_url_override: Some(base.into()),
        graph_url_override: Some(base.into()),
        token_url_override: token.clone(),
        services: ["activity_log", "entra_signins"]
            .map(|name| AzureService {
                name: name.into(),
                config: none(),
            })
            .to_vec(),
        ..AzureSourceConfig::default()
    };
    let mut salesforce = base_config();
    salesforce.sources.salesforce = SalesforceSourceConfig {
        enabled: true,
        login_url: Some(base.into()),
        client_id: Some("c".into()),
        client_secret: Some("s".to_string().into()),
        services: ["setup_audit_trail", "event_log_file"]
            .map(|name| SalesforceService {
                name: name.into(),
                config: none(),
            })
            .to_vec(),
        ..SalesforceSourceConfig::default()
    };
    let mut onepassword = base_config();
    onepassword.sources.onepassword = OnePasswordSourceConfig {
        enabled: true,
        token: Some("t".to_string().into()),
        api_url_override: Some(base.into()),
        services: ["signin_attempts", "audit_events"]
            .map(|name| OnePasswordService {
                name: name.into(),
                config: none(),
            })
            .to_vec(),
        ..OnePasswordSourceConfig::default()
    };
    let mut aws = base_config();
    aws.sources.aws = AwsSourceConfig {
        enabled: true,
        region: "us-east-1".into(),
        access_key_id: Some("AKIATEST".into()),
        secret_access_key: Some("s".to_string().into()),
        endpoint_override: Some(base.into()),
        services: ["cloudtrail", "securityhub"]
            .map(|name| AwsService {
                name: name.into(),
                config: none(),
            })
            .to_vec(),
        ..AwsSourceConfig::default()
    };
    let mut gcp = base_config();
    gcp.sources.gcp = GcpSourceConfig {
        enabled: true,
        project_id: Some("p".into()),
        credential_secret: Some("tok".to_string().into()),
        api_url_override: Some(base.into()),
        services: ["policy_denied", "admin_activity"]
            .map(|name| GcpService {
                name: name.into(),
                config: none(),
            })
            .to_vec(),
        ..GcpSourceConfig::default()
    };
    let mut workspace = base_config();
    workspace.sources.google_workspace = GoogleWorkspaceSourceConfig {
        enabled: true,
        credential_secret: Some(ACCOUNT_KEY.clone().into()),
        admin_email: Some("admin@example.com".into()),
        api_url_override: Some(base.into()),
        token_url_override: token,
        services: ["drive", "login"]
            .map(|name| GoogleWorkspaceService {
                name: name.into(),
                config: none(),
            })
            .to_vec(),
        ..GoogleWorkspaceSourceConfig::default()
    };
    let datadog = scalo::yaml::from_str(
        &format!(
            "profile: datadog\ntopic: t\nauth: {{ mode: credentials, credentials: {{ api_key: a, application_key: b }} }}\nvars: {{ api_url: \"{base}\" }}\n"
        ),
        "instance.yaml",
        scalo::yaml::Profile::Config,
    )
    .expect("datadog instance");
    vec![
        // Refused its subscription, the unit never asks for a window.
        Case {
            source: "m365",
            config: m365.clone(),
            instance: None,
            refused: "contentType=DLP.All",
            healthy: "contentType=Audit.General",
        },
        Case {
            source: "azure",
            config: azure,
            instance: None,
            refused: "/auditLogs/signIns",
            healthy: "/eventtypes/management/values",
        },
        Case {
            source: "salesforce",
            config: salesforce,
            instance: None,
            refused: "FROM EventLogFile",
            healthy: "FROM SetupAuditTrail",
        },
        Case {
            source: "onepassword",
            config: onepassword,
            instance: None,
            refused: "/auditevents",
            healthy: "/signinattempts",
        },
        Case {
            source: "aws",
            config: aws,
            instance: None,
            refused: "LookupEvents",
            healthy: "UpdatedAt",
        },
        Case {
            source: "gcp",
            config: gcp,
            instance: None,
            refused: "googleapis.com/policy",
            healthy: "googleapis.com/activity",
        },
        Case {
            source: "google_workspace",
            config: workspace,
            instance: None,
            refused: "/applications/drive",
            healthy: "/applications/login",
        },
        Case {
            source: "datadog",
            config: base_config(),
            instance: Some(datadog),
            refused: "/security_monitoring/signals",
            healthy: "/audit/events",
        },
        Case {
            source: "m365",
            config: m365,
            instance: None,
            refused: "contentType=DLP.All&endTime",
            healthy: "contentType=Audit.General",
        },
    ]
}

/// What the healthy and the refused unit were asked for, and the rows that
/// landed, over the first [`TICKS`] ticks from a cursor `behind` now.
async fn run(
    server: &MockServer,
    case: Case,
    behind: chrono::Duration,
) -> (Vec<(String, String)>, Vec<String>, Vec<String>) {
    let shared = SharedConfig::new(case.config.clone());
    let metrics = Arc::new(Metrics::new());
    let transport = Arc::new(MemoryTransport::new(&MemoryConfig::default()).expect("transport"));
    let shutdown = CancellationToken::new();
    let state = Arc::new(
        PipelineState::new(
            shared.clone(),
            Arc::clone(&metrics),
            Some(OutputManager::memory(Arc::clone(&transport))),
            shutdown.clone(),
        )
        .expect("pipeline"),
    );
    let instance = case.instance.unwrap_or_else(|| {
        crate::builtin_run::built_instance(&case.config, case.source)
            .expect("built-in connection")
            .instance
    });
    let profile = dfe_fetcher_rest::profile::bound::resolve_profile(
        &instance,
        dfe_fetcher::profiles::shipped(),
    )
    .expect("shipped profile");
    let shape = rest_source(
        &profile,
        &instance,
        case.source,
        reqwest::Client::new(),
        &dfe_fetcher_rest::exchange_clients(&scalo::tls::ClientTlsConfig::default())
            .expect("exchange clients"),
    )
    .expect("shape");

    let dir = tempfile::TempDir::new().expect("tempdir");
    let store = Arc::new(FileCursorStore::new(dir.path().to_str().expect("utf8")));
    let key = format!("test.{}", case.source);
    let stored = CursorValue {
        cursor_key: key.clone(),
        last_fetch_end: Utc::now() - behind,
        last_fetch_records: 0,
        updated_at: Utc::now(),
        api_cursor: None,
        units: std::collections::BTreeMap::new(),
        version: 1,
    };
    store.set(&key, &stored).await.expect("seed");
    let cursors: Arc<dyn CursorStore> = store;
    let driver = Arc::new(Driver::new(DriverParts {
        shape,
        connection_id: case.source.into(),
        instance_id: "test".into(),
        shared_config: shared.clone(),
        emitter: Emitter::new(Arc::clone(&state), Arc::clone(&metrics), 4),
        pressure: None,
        memory_guard: Arc::clone(state.memory_guard()),
        checkpoints: Some(Arc::clone(&cursors)),
        metrics: Arc::clone(&metrics),
        shutdown: shutdown.clone(),
    }));
    let scheduler = Scheduler::new(&case.config.scheduler, shared, Some(cursors), "test".into());
    let task = scheduler.spawn_source_task(
        driver,
        Some(1),
        metrics,
        shutdown.clone(),
        Arc::new(|| true),
    );

    let asked = |requests: &[Request], unit: &str| {
        requests
            .iter()
            .map(text)
            .filter(|t| t.contains(unit) && !t.contains("/start?"))
            .filter_map(|t| window(&t))
            .collect::<Vec<_>>()
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let healthy = loop {
        let requests = server.received_requests().await.expect("recording");
        let healthy = asked(&requests, case.healthy);
        if healthy.len() >= TICKS || std::time::Instant::now() > deadline {
            break healthy;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    shutdown.cancel();
    task.await.expect("source task");
    let refused = server
        .received_requests()
        .await
        .expect("recording")
        .iter()
        .map(text)
        .filter(|t| t.contains(case.refused))
        .filter_map(|t| window(&t).map(|w| w.0))
        .collect();
    let landed = transport
        .recv(1000)
        .await
        .expect("recv")
        .records
        .iter()
        .filter_map(|r| serde_json::from_slice::<Value>(&r.payload).ok())
        .filter_map(|row| row["id"].as_str().map(str::to_owned))
        .collect();
    (healthy, refused, landed)
}

/// A unit the provider refuses on every tick leaves the unit beside it moving
/// through its windows, each read and delivered once, while its own next
/// request starts where the first one did.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_unit_does_not_hold_the_units_beside_it() {
    assert_eq!(
        Box::pin(held(true)).await,
        Vec::<String>::new(),
        "held at one window"
    );
}

/// The same sources with nothing refused move, so a hold is the refusal's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_unit_moves_when_none_is_refused() {
    assert_eq!(
        Box::pin(held(false)).await,
        Vec::<String>::new(),
        "held at one window"
    );
}

/// The sources whose healthy unit repeated a window or a row or lost a row, or
/// whose other unit moved while refused or stayed while allowed.
async fn held(refusing: bool) -> Vec<String> {
    let sources = 0..cases("").len();
    let runs = sources.map(|n| held_source(n, refusing));
    let held = futures::future::join_all(runs).await;
    held.into_iter().flatten().collect()
}

/// The `n`th case's source and what it did, when it is held.
async fn held_source(n: usize, refusing: bool) -> Option<String> {
    let server = MockServer::start().await;
    let base = server.uri();
    let case = cases(&base).remove(n);
    let (source, healthy) = (case.source, case.healthy);
    let subscribed = case.refused != "contentType=DLP.All";
    let refused = if refusing { case.refused } else { "nothing" };
    Mock::given(wiremock::matchers::any())
        .respond_with(move |request: &Request| answer(request, refused, healthy, &base))
        .mount(&server)
        .await;
    let (windows, refused, landed) =
        Box::pin(run(&server, case, chrono::Duration::hours(12))).await;
    assert!(windows.len() >= TICKS, "{source}: {windows:?}");
    assert!(!subscribed || refused.len() >= 2, "{source}: {refused:?}");
    let moves = windows.windows(2).all(|w| w[0].1 == w[1].0);
    let second = refused.windows(2).all(|w| (w[0] == w[1]) == refusing);
    let mut once = landed.clone();
    once.sort();
    once.dedup();
    // The Management Activity API's listing is empty here, and the last window
    // may still be in flight at shutdown.
    let lost = source != "m365"
        && windows[..windows.len() - 1]
            .iter()
            .any(|w| !landed.contains(&w.0));
    (!moves || !second || once.len() != landed.len() || lost).then(|| {
        format!("{source}: asked {windows:?}, landed {landed:?}, refused from {refused:?}")
    })
}

/// The Office 365 Management Activity API answers a start over seven days old
/// with a 400, so a cursor older than that moves up to what it still lists.
/// Graph's current alerts have no window to move, so none are reported skipped.
#[tokio::test]
async fn an_m365_cursor_past_the_seven_days_the_api_lists_reads_on() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _recording = metrics::set_default_local_recorder(&recorder);
    let server = MockServer::start().await;
    let base = server.uri();
    let mut case = cases(&base).remove(0);
    case.config.sources.m365.services.push(M365Service {
        name: "alerts".into(),
        config: std::collections::HashMap::new(),
    });
    let healthy = case.healthy;
    Mock::given(wiremock::matchers::any())
        .respond_with(move |request: &Request| {
            let oldest = (Utc::now() - chrono::Duration::days(7)).format("%Y-%m-%dT%H:%M:%S");
            match window(&text(request)) {
                Some((start, _)) if start < oldest.to_string() => ResponseTemplate::new(400)
                    .set_body_json(
                        json!({"error": {"code": "AF20030", "message": "out of range"}}),
                    ),
                _ => answer(request, "nothing", healthy, &base),
            }
        })
        .mount(&server)
        .await;
    let (windows, _, _) = Box::pin(run(&server, case, chrono::Duration::days(10))).await;
    assert!(windows.len() >= TICKS, "{windows:?}");
    assert!(windows.windows(2).all(|w| w[0].1 == w[1].0), "{windows:?}");
    let requests = server.received_requests().await.expect("recording");
    assert!(requests.iter().any(|r| r.url.path().ends_with("alerts_v2")));

    let snapshot = snapshotter.snapshot().into_vec();
    let mut skipped = snapshot
        .iter()
        .map(|(key, ..)| key.key())
        .filter(|key| key.name() == "dfe_fetcher_window_expired_seconds")
        .filter_map(|key| key.labels().find(|label| label.key() == "unit"))
        .map(metrics::Label::value)
        .collect::<Vec<_>>();
    skipped.sort_unstable();
    assert_eq!(
        skipped,
        [
            "audit_log.audit_azureactivedirectory",
            "audit_log.audit_exchange",
            "audit_log.audit_general",
            "audit_log.audit_sharepoint",
            "audit_log.dlp_all",
        ]
    );
}

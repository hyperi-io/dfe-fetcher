// Project:   dfe-fetcher
// File:      crates/rest/src/request.rs
// Purpose:   The one place a request is built, signed, sent, retried and measured
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The request executor.
//!
//! Every provider call in the REST shapes goes through [`RequestExecutor::send`]:
//! build the request (a `reqwest::Request` is not reusable across attempts, so
//! the caller supplies a builder closure), check its host against the unit's
//! [`OriginSet`], apply the [`AuthMode`], send, and
//! retry the statuses the profile's [`RetrySpec`] names with exponential
//! backoff and jitter, honouring `Retry-After` up to the backoff ceiling.
//! 401 and 403 are not retried by default (`retry.never_retry`): a refused
//! call ticks the provider's own throttle and a second refusal only lengthens
//! the penalty. The metrics label
//! comes from the TYPED status or from the profile's declared
//! `retry.throttle_when`; nothing here matches on message text of its own.
//!
//! [`RateGate`] is the other half of staying inside a provider's limits: a
//! unit that declares a rate claims a slot from its gate before each attempt,
//! a retry included, so it never has to be told to slow down.
//!
//! The credential goes on through scalo's [`RequestSigner`] hook, so a mode
//! over a scalo credential source and a mode applying its own credential reach
//! the request the same way. The loop itself stays here because scalo's has no
//! per-source metrics, no throttle classified from the body text, no
//! ignore-statuses and no quota headers.

use std::sync::Arc;
use std::time::{Duration, Instant};

use scalo::backoff::{Backoff, hinted_delay, parse_retry_after};
use scalo::crypto::CryptoProfile;
use scalo::http_client::{HttpClientConfig, RequestSigner};
use scalo::tls::{ClientTlsConfig, TlsException, TrustChoice};

use dfe_fetcher_core::error::{Error, Result};
use dfe_fetcher_core::metric_names;

use crate::auth::{AuthMode, credential_error};
use crate::origin::OriginSet;
use crate::profile::RetrySpec;
use crate::profile::template::TemplateCtx;

/// Bytes of a non-2xx body read for the error text.
const ERROR_BODY_BYTES: usize = 4096;

/// The HTTP client every REST shape sends through, named here so the app
/// never spells the HTTP crate.
pub type HttpClient = reqwest::Client;

/// The settings a credential exchange posts under: scalo's client, read for its
/// config. Named apart from [`HttpClient`] because that name is already the data
/// path's.
///
/// A scalo exchange builds its OWN client from these settings, so this one sends
/// nothing itself and its connection pool is never used. What travels is the
/// config: the timeouts, the retry schedule the acquisition deadline is computed
/// from, and the `User-Agent` a token endpoint sees.
pub type ExchangeClient = scalo::http_client::HttpClient;

/// How long a connection may take to open.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a streamed body may go between two chunks handed to the reader
/// before the request fails. A body that keeps arriving has no total bound.
/// The clock restarts at each chunk delivered and is checked before the next
/// read, so a body the reader stops polling fails once it is idle this long,
/// however much is buffered. The driver's memory-gate hold
/// (`self_regulation.max_hold_secs`) plus one flush must stay under it.
pub const READ_TIMEOUT: Duration = Duration::from_secs(60);

/// Build the shared client every REST shape sends through: a connect
/// timeout, an idle read timeout instead of a total one (a store dumped as
/// one streamed body takes as long as it takes, gated by the driver), the
/// fetcher's `User-Agent` (the workspace version is the app's), TLS on
/// scalo's client config `tls` names (with the `public-rest` exception when
/// it trusts only the stock OS CA roots), gzip and brotli decoded. A unit whose
/// decoder reads the page whole may put a total bound on its own requests
/// with `timeout_secs`.
///
/// # Errors
///
/// Returns [`Error::Source`] when `tls` can't be built: a CA or certificate
/// file that can't be read, or a trust store with nothing in it.
pub fn http_client(tls: &ClientTlsConfig) -> Result<HttpClient> {
    http_client_with(CONNECT_TIMEOUT, READ_TIMEOUT, tls)
}

/// [`http_client`] with its two timeouts chosen by the caller.
///
/// Redirects are followed within the request's own origin only (scheme,
/// host and port unchanged): the profile's `api_key.header` may name any
/// header, so a cross-host or HTTPS-to-HTTP hop would carry the credential
/// to a host the profile never named; such a 3xx surfaces as the API error
/// it is and a profile that expects one can `ignore_status` it.
///
/// This policy sees hop 2 onwards. The first hop is chosen by a rendered path,
/// which may be a whole URL the provider supplied, and is held to the same rule
/// by [`OriginSet`] in [`RequestExecutor::send`]; the pagers, which follow
/// next-page URLs themselves, go through that gate too.
///
/// # Errors
///
/// Returns [`Error::Source`] when `tls` can't be built.
pub fn http_client_with(
    connect: Duration,
    read: Duration,
    tls: &ClientTlsConfig,
) -> Result<HttpClient> {
    if tls.server_name.is_some() {
        return Err(Error::Source(
            "rest_client.tls.server_name is not taken: the URL's host is the name checked".into(),
        ));
    }
    let mut tls = rest_client_tls(tls)
        .client_tls()
        .map(|tls| tls.with_connection("rest_client"))
        .and_then(|tls| scalo::tls::build_client_tls(&tls))
        .map(Arc::unwrap_or_clone)
        .map_err(|e| Error::Source(format!("rest_client.tls: {e}")))?;
    // reqwest offers no ALPN on a preconfigured config, so h2 is asked for here.
    tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    reqwest::Client::builder()
        .use_preconfigured_tls(tls)
        .user_agent(concat!("dfe-fetcher/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(connect)
        .read_timeout(read)
        .redirect(reqwest::redirect::Policy::custom(same_origin_only))
        .pool_max_idle_per_host(10)
        .build()
        .map_err(|e| Error::Source(format!("failed to build HTTP client: {e}")))
}

/// How long a credential exchange may take in total. A token endpoint answers
/// with a small document or not at all, so unlike a data request it takes a
/// total bound rather than an idle read one.
pub const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(30);

/// The most origins [`ExchangeClients`] holds at once. A config names a handful,
/// so reaching it means reloads have left stale origins behind, and they are dropped.
const MAX_EXCHANGE_ORIGINS: usize = 128;

/// The credential-exchange clients, one per token endpoint origin.
///
/// A client with a TLS exception reaches only the `origins` it is built with,
/// and a token endpoint is rendered from secrets and per-endpoint vars at bind
/// or mint time, so the set is not known when the process starts. A client is
/// built on first use of an origin and reused after it.
///
/// Every client takes the settings [`ExchangeClients::config`] returns, spelled
/// out here rather than read from the cascade: the cascade's `http_client`
/// section is scalo's own key and the fetcher declares no such block, so reading
/// it would take its timeouts from a section no operator is told about.
///
/// Redirects are refused, because reqwest carries the body across a cross-origin
/// hop and a token exchange's body is the client secret. No retries are granted:
/// the scheduler already retries a failed tick over the same window, and scalo
/// posts a token request with an assertion minted once before its loop, which
/// Okta refuses a second time (`jti`). Raising `max_retries` needs a mint per
/// attempt first.
pub struct ExchangeClients {
    tls: ClientTlsConfig,
    clients: std::sync::Mutex<std::collections::HashMap<String, Arc<ExchangeClient>>>,
}

impl ExchangeClients {
    /// The settings every exchange client is built from, without `origins`.
    fn base_config(tls: &ClientTlsConfig) -> HttpClientConfig {
        #[allow(
            clippy::needless_update,
            reason = "a field scalo adds takes its default here"
        )]
        HttpClientConfig {
            timeout_secs: EXCHANGE_TIMEOUT.as_secs(),
            connect_timeout_secs: CONNECT_TIMEOUT.as_secs(),
            max_retries: 0,
            min_retry_interval_ms: 0,
            max_retry_interval_ms: 0,
            retry_non_idempotent: false,
            user_agent: Some(concat!("dfe-fetcher/", env!("CARGO_PKG_VERSION")).to_owned()),
            tls: rest_client_tls(tls),
            ..Default::default()
        }
    }

    /// The settings an exchange's acquisition deadline is computed from.
    #[must_use]
    pub fn config(&self) -> HttpClientConfig {
        Self::base_config(&self.tls)
    }

    /// The client whose only origin is `url`'s, built on first use.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] when `url` is not an http or https URL, and
    /// [`Error::Source`] when the client can't be built.
    pub fn for_url(&self, url: &str) -> Result<Arc<ExchangeClient>> {
        let origin = origin_of(url)?;
        let mut clients = self
            .clients
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(client) = clients.get(&origin) {
            return Ok(Arc::clone(client));
        }
        let client = build_exchange_client(&self.tls, &origin)?;
        if clients.len() >= MAX_EXCHANGE_ORIGINS {
            clients.clear();
        }
        clients.insert(origin, Arc::clone(&client));
        Ok(client)
    }
}

impl std::fmt::Debug for ExchangeClients {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExchangeClients").finish_non_exhaustive()
    }
}

/// Build the exchange clients for `tls`.
///
/// # Errors
///
/// Returns [`Error::Source`] when `tls` can't be built.
pub fn exchange_clients(tls: &ClientTlsConfig) -> Result<Arc<ExchangeClients>> {
    // A client for a token endpoint can't be built before the endpoint is
    // known, so a TLS config that can't be built is caught on a stand-in origin.
    build_exchange_client(tls, "https://localhost")?;
    Ok(Arc::new(ExchangeClients {
        tls: tls.clone(),
        clients: std::sync::Mutex::default(),
    }))
}

/// The scheme, host and port of `url`, written as scalo's `origins` take them.
fn origin_of(url: &str) -> Result<String> {
    reqwest::Url::parse(url)
        .ok()
        .filter(|parsed| matches!(parsed.scheme(), "http" | "https") && parsed.host().is_some())
        .map(|parsed| parsed.origin().ascii_serialization())
        .ok_or_else(|| Error::Config("a token endpoint must be an http or https URL".into()))
}

fn build_exchange_client(tls: &ClientTlsConfig, origin: &str) -> Result<Arc<ExchangeClient>> {
    let config = HttpClientConfig {
        origins: vec![origin.to_owned()],
        ..ExchangeClients::base_config(tls)
    };
    ExchangeClient::with_redirect_policy(config, reqwest::redirect::Policy::none())
        .map(Arc::new)
        .map_err(|e| Error::Source(format!("failed to build the exchange HTTP client: {e}")))
}

/// The exception a REST client trusting only the stock OS CA roots takes on
/// `cnsa2`, since every server it can verify then has a public CA chain.
fn public_rest_exception() -> TlsException {
    TlsException::new(
        "public-rest",
        "public REST APIs serve RSA or P-256 CA chains, some on X25519 or P-256 key exchange only",
    )
    .signatures(["public_pki"])
    .groups(["x25519"])
}

/// `tls` with [`public_rest_exception`] added when it names no exception, its
/// profile takes one, and it trusts the stock OS CA roots and no CA file.
/// `public-web` already offers what the exception adds, and scalo refuses an
/// exception that adds nothing to its profile, so that profile takes none.
fn rest_client_tls(tls: &ClientTlsConfig) -> ClientTlsConfig {
    with_public_rest(tls, os_roots_replaced())
}

/// Whether `SSL_CERT_FILE` or `SSL_CERT_DIR` replaces the OS roots, which is
/// one way a private CA reaches them.
fn os_roots_replaced() -> bool {
    ["SSL_CERT_FILE", "SSL_CERT_DIR"]
        .iter()
        .any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()))
}

/// [`rest_client_tls`] with the OS roots' state given.
fn with_public_rest(tls: &ClientTlsConfig, os_roots_replaced: bool) -> ClientTlsConfig {
    let mut tls = tls.clone();
    let public_roots_only = matches!(tls.trust, TrustChoice::Native | TrustChoice::Platform)
        && tls.ca_paths.is_empty()
        && !os_roots_replaced;
    if public_roots_only
        && tls.exception.is_none()
        && tls.profile.takes_exceptions()
        && tls.profile != CryptoProfile::PublicWeb
    {
        tls.exception = Some(public_rest_exception());
    }
    tls
}

/// Follow a redirect only when it stays on the origin the request went to.
fn same_origin_only(attempt: reqwest::redirect::Attempt) -> reqwest::redirect::Action {
    let target = attempt.url();
    let same = attempt.previous().first().is_some_and(|origin| {
        origin.scheme() == target.scheme()
            && origin.host() == target.host()
            && origin.port_or_known_default() == target.port_or_known_default()
    });
    if same && attempt.previous().len() <= 10 {
        attempt.follow()
    } else {
        attempt.stop()
    }
}

/// The pace one unit's requests are held to: a slot every `min_interval`,
/// claimed in arrival order, so the pages of a window, the window steps and
/// the ticks after them all draw from one sequence.
#[derive(Debug)]
pub struct RateGate {
    min_interval: Duration,
    next_allowed: std::sync::Mutex<tokio::time::Instant>,
}

impl RateGate {
    /// A gate over a declared rate; `None` when the rate names no
    /// expressible interval (zero, negative, or so slow it overflows).
    #[must_use]
    pub fn new(requests_per_sec: f64) -> Option<Self> {
        let min_interval = Duration::try_from_secs_f64(1.0 / requests_per_sec).ok()?;
        Some(Self {
            min_interval,
            next_allowed: std::sync::Mutex::new(tokio::time::Instant::now()),
        })
    }

    /// Claim the next slot, then wait for it.
    pub async fn wait(&self) {
        // The guard is dropped before the sleep: the claim is the only work
        // done under the lock.
        let at = {
            let mut next = self
                .next_allowed
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let at = (*next).max(tokio::time::Instant::now());
            *next = at + self.min_interval;
            at
        };
        tokio::time::sleep_until(at).await;
    }

    /// When the next slot opens.
    #[cfg(test)]
    fn next_slot(&self) -> tokio::time::Instant {
        *self
            .next_allowed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// What one send needs beside the request: which source it counts against, the
/// credential it carries and the context that credential renders from, the
/// origins it may address, whether a non-2xx may be retried, and the statuses
/// the caller expects instead of a page.
#[derive(Debug, Clone, Copy)]
pub struct Sending<'a> {
    /// The `source` metrics label, the instance's connection id.
    pub source: &'a str,
    /// The credential this request carries.
    pub auth: &'a AuthMode,
    /// The request's own context: what a signing mode reads for its scope, and
    /// the `auth.*` the mode exposed this tick.
    pub ctx: &'a TemplateCtx,
    /// The origins this unit may address.
    pub origins: &'a OriginSet,
    /// Whether a non-2xx may be retried.
    pub idempotent: bool,
    /// Statuses that are the caller's expected answer rather than a failure.
    pub ignore: &'a [u16],
    /// The unit's rate gate, which every attempt claims a slot from.
    pub rate: Option<&'a RateGate>,
}

/// Builds, signs, sends and retries one instance's requests.
#[derive(Debug, Clone)]
pub struct RequestExecutor {
    client: reqwest::Client,
    retry: RetrySpec,
    error_at: Option<String>,
    quota: Vec<(String, String)>,
}

impl RequestExecutor {
    /// An executor over `client` with the profile's retry policy, error
    /// pointer and quota headers.
    #[must_use]
    pub fn new(
        client: reqwest::Client,
        retry: RetrySpec,
        error_at: Option<String>,
        quota: Vec<(String, String)>,
    ) -> Self {
        Self {
            client,
            retry,
            error_at,
            quota,
        }
    }

    /// The client the shape builds its requests on, so a request reaches
    /// [`Self::send`] already carrying this executor's connection pool.
    #[must_use]
    pub fn client(&self) -> &reqwest::Client {
        &self.client
    }

    /// Send a request, retrying per the policy. `make` builds a fresh request
    /// per attempt; `sending.idempotent` says whether a non-2xx may be retried
    /// at all; a status in `sending.ignore` is the caller's expected answer,
    /// handed back as `None` without a retry and without counting as an API
    /// error.
    ///
    /// The host is checked against `sending.origins` BEFORE the credential is
    /// applied, so a URL the provider chose can neither take the credential to
    /// another host nor cause a token to be minted for one.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Api`] for the final non-2xx status (never retried, or
    /// retries exhausted), [`Error::OriginRefused`] when the host is not one the
    /// source may address, [`Error::Source`] when the provider is unreachable,
    /// and the credential error when the auth mode cannot be applied.
    pub async fn send(
        &self,
        sending: Sending<'_>,
        make: impl Fn() -> Result<reqwest::Request>,
    ) -> Result<Option<reqwest::Response>> {
        let Sending {
            source,
            auth,
            ctx,
            origins,
            idempotent,
            ignore,
            rate,
        } = sending;
        let may_retry = idempotent || self.retry.retry_non_idempotent;
        let mut waits = Backoff::new(
            Duration::from_millis(self.retry.min_backoff_ms),
            Duration::from_millis(self.retry.max_backoff_ms),
        )
        .delays()
        .take(self.retry.max_retries as usize);
        loop {
            if let Some(gate) = rate {
                gate.wait().await;
            }
            let mut request = make()?;
            origins.check(request.url(), ctx.get("auth"))?;
            if let Err(e) = RequestSigner::sign(&auth.signer(ctx), &mut request).await {
                return Err(credential_error(e));
            }
            let started = Instant::now();
            let outcome = self.client.execute(request).await;
            metrics::histogram!(metric_names::API_DURATION_SECONDS, "source" => source.to_owned())
                .record(started.elapsed().as_secs_f64());
            let (error, retry_after) = match outcome {
                Ok(response) if response.status().is_success() => {
                    metrics::counter!(metric_names::PAGES_FETCHED_TOTAL, "source" => source.to_owned())
                        .increment(1);
                    self.record_quota(source, &response);
                    return Ok(Some(response));
                }
                Ok(response) if ignore.contains(&response.status().as_u16()) => {
                    tracing::debug!(
                        source,
                        status = response.status().as_u16(),
                        "ignored status"
                    );
                    return Ok(None);
                }
                Ok(response) => {
                    let status = response.status().as_u16();
                    // A refusal says the credential is no longer accepted
                    // whatever expiry it advertised, so a minting mode drops
                    // the token it holds instead of re-presenting it until its
                    // renewal point.
                    if status == 401 || status == 403 {
                        auth.invalidate();
                    }
                    let retry_after = self.retry_after(&response);
                    let text = self.error_text(response).await;
                    let throttled = self.retry.throttled(status, &text);
                    let error = Error::Api {
                        status,
                        text,
                        throttled,
                    };
                    if !(may_retry && (throttled || self.retry.retries(status))) {
                        return Err(error);
                    }
                    (error, retry_after)
                }
                Err(e) => {
                    // reqwest's Display appends the request URL, which carries
                    // the credential under `auth.api_key.query`.
                    let timed_out = e.is_timeout();
                    let text = format!("request failed: {}", e.without_url());
                    let error = if timed_out {
                        Error::Timeout(text)
                    } else {
                        Error::Source(text)
                    };
                    if !may_retry {
                        return Err(error);
                    }
                    (error, None)
                }
            };
            let ceiling = Duration::from_millis(self.retry.max_backoff_ms);
            let Some(delay) = hinted_delay(retry_after, waits.next(), ceiling) else {
                return Err(error);
            };
            tracing::debug!(source, error = %error, delay_ms = delay.as_millis(), "retrying request");
            tokio::time::sleep(delay).await;
        }
    }

    fn retry_after(&self, response: &reqwest::Response) -> Option<Duration> {
        if !self.retry.retry_after_header {
            return None;
        }
        response
            .headers()
            .get(reqwest::header::RETRY_AFTER)?
            .to_str()
            .ok()
            .and_then(parse_retry_after)
    }

    /// The provider's error text: the value at `error.at` when the body is JSON
    /// and carries it, else the body's first bytes. Only the first
    /// [`ERROR_BODY_BYTES`] are read, so a refusal of any size holds no more.
    async fn error_text(&self, mut response: reqwest::Response) -> String {
        let mut body = Vec::with_capacity(ERROR_BODY_BYTES);
        while body.len() < ERROR_BODY_BYTES {
            let Ok(Some(chunk)) = response.chunk().await else {
                break;
            };
            let room = ERROR_BODY_BYTES - body.len();
            body.extend_from_slice(&chunk[..chunk.len().min(room)]);
        }
        let body = body.as_slice();
        if let Some(pointer) = &self.error_at
            && let Ok(value) = serde_json::from_slice::<serde_json::Value>(body)
            && let Some(text) = value.pointer(pointer)
        {
            return match text {
                serde_json::Value::String(s) => s.clone(),
                other => other.to_string(),
            };
        }
        String::from_utf8_lossy(body).into_owned()
    }

    fn record_quota(&self, source: &str, response: &reqwest::Response) {
        for (name, header) in &self.quota {
            if let Some(value) = response
                .headers()
                .get(header.as_str())
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.trim().parse::<f64>().ok())
            {
                metrics::gauge!(
                    format!("{}{name}", metric_names::API_QUOTA_PREFIX),
                    "source" => source.to_owned()
                )
                .set(value);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use metrics_util::debugging::DebuggingRecorder;

    use super::*;
    use crate::auth::{Placed, Secret};

    #[test]
    fn the_shared_client_builds_on_this_platform() {
        assert!(http_client(&ClientTlsConfig::default()).is_ok());
        assert!(exchange_clients(&ClientTlsConfig::default()).is_ok());
    }

    /// A CA in a PEM file, and a leaf for 127.0.0.1 it signed, both on `alg`.
    struct TestChain {
        ca_file: tempfile::NamedTempFile,
        leaf: rustls::pki_types::CertificateDer<'static>,
        key: rustls::pki_types::PrivateKeyDer<'static>,
    }

    fn test_chain(alg: &'static rcgen::SignatureAlgorithm) -> TestChain {
        let ca_key = rcgen::KeyPair::generate_for(alg).unwrap();
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca = ca_params.self_signed(&ca_key).unwrap();
        let issuer = rcgen::Issuer::new(ca_params, ca_key);
        let leaf_key = rcgen::KeyPair::generate_for(alg).unwrap();
        let leaf = rcgen::CertificateParams::new(vec!["127.0.0.1".to_string()])
            .unwrap()
            .signed_by(&leaf_key, &issuer)
            .unwrap();
        let mut ca_file = tempfile::NamedTempFile::new().unwrap();
        std::io::Write::write_all(&mut ca_file, ca.pem().as_bytes()).unwrap();
        TestChain {
            ca_file,
            leaf: leaf.der().clone(),
            key: rustls::pki_types::PrivatePkcs8KeyDer::from(leaf_key.serialize_der()).into(),
        }
    }

    /// The servers the REST client is tried against.
    #[derive(Debug, Clone, Copy)]
    enum Server {
        /// scalo's `cnsa2`, on a P-384 chain.
        Cnsa2,
        /// TLS 1.3 on X25519 and P-256 only, on a P-256 chain: a public API
        /// `cnsa2` shares neither a group nor a signature with.
        X25519OnP256,
    }

    impl Server {
        /// The server's config, and the CA file a client trusts it by.
        fn config(self) -> (rustls::ServerConfig, TestChain) {
            let (provider, versions, chain) = match self {
                Self::Cnsa2 => {
                    let settings = scalo::tls::ProfileSettings::new(
                        scalo::tls::CryptoProfile::Cnsa2,
                        scalo::tls::KeyShare::default(),
                    );
                    let versions = settings.versions();
                    let chain = test_chain(&rcgen::PKCS_ECDSA_P384_SHA384);
                    (settings.provider(), versions, chain)
                }
                Self::X25519OnP256 => {
                    use rustls::crypto::aws_lc_rs::kx_group;
                    let provider = rustls::crypto::CryptoProvider {
                        kx_groups: vec![kx_group::X25519, kx_group::SECP256R1],
                        ..rustls::crypto::aws_lc_rs::default_provider()
                    };
                    let chain = test_chain(&rcgen::PKCS_ECDSA_P256_SHA256);
                    (Arc::new(provider), vec![&rustls::version::TLS13], chain)
                }
            };
            let config = rustls::ServerConfig::builder_with_provider(provider)
                .with_protocol_versions(&versions)
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(vec![chain.leaf.clone()], chain.key.clone_key())
                .unwrap();
            (config, chain)
        }
    }

    /// An HTTPS server on `tls` that answers one request with 200, returning
    /// the group it agreed, or `None` when the handshake failed.
    fn tls_server(
        tls: rustls::ServerConfig,
    ) -> (
        std::net::SocketAddr,
        std::thread::JoinHandle<Option<rustls::NamedGroup>>,
    ) {
        let tls = Arc::new(tls);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut tcp, _) = listener.accept().unwrap();
            tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            let mut conn = rustls::ServerConnection::new(tls).unwrap();
            while conn.is_handshaking() {
                conn.complete_io(&mut tcp).ok()?;
            }
            let group = conn
                .negotiated_key_exchange_group()
                .map(rustls::crypto::SupportedKxGroup::name);
            let mut stream = rustls::Stream::new(&mut conn, &mut tcp);
            let mut request = Vec::new();
            let mut chunk = [0u8; 1024];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = std::io::Read::read(&mut stream, &mut chunk).ok()?;
                if n == 0 {
                    return None;
                }
                request.extend_from_slice(&chunk[..n]);
            }
            std::io::Write::write_all(
                &mut stream,
                b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .ok()?;
            group
        });
        (addr, server)
    }

    /// The client runs `rest_client.tls`: `cnsa2` agrees ML-KEM-1024 with a
    /// `cnsa2` server, and reaches a server on X25519 and a P-256 chain only
    /// through the `public-rest` exception.
    #[tokio::test]
    async fn the_client_handshakes_on_cnsa2_and_its_exception() {
        let cases = [
            (Server::Cnsa2, None, Some(rustls::NamedGroup::MLKEM1024)),
            (
                Server::Cnsa2,
                Some(public_rest_exception()),
                Some(rustls::NamedGroup::MLKEM1024),
            ),
            (Server::X25519OnP256, None, None),
            (
                Server::X25519OnP256,
                Some(public_rest_exception()),
                Some(rustls::NamedGroup::X25519),
            ),
        ];
        for (server_kind, exception, agreed) in cases {
            let (config, chain) = server_kind.config();
            let (addr, server) = tls_server(config);
            let tls = ClientTlsConfig {
                exception: exception.clone(),
                trust: TrustChoice::Bundle,
                ca_paths: vec![chain.ca_file.path().to_path_buf()],
                ..ClientTlsConfig::default()
            };
            let client = http_client(&tls).unwrap();

            let sent = tokio::time::timeout(
                Duration::from_secs(20),
                client.get(format!("https://{addr}/")).send(),
            )
            .await
            .expect("the request ran past 20 s");
            let server_saw = tokio::task::spawn_blocking(move || server.join().unwrap())
                .await
                .unwrap();

            let named = exception.as_ref().map(TlsException::name);
            assert_eq!(server_saw, agreed, "{server_kind:?}, exception {named:?}");
            assert_eq!(sent.is_ok(), agreed.is_some(), "{server_kind:?}: {sent:?}");
        }
    }

    /// The `public-rest` exception reaches a client that trusts the stock OS
    /// CA roots alone, and never one with a CA file, replaced OS roots, its
    /// own exception or `cnsa2-strict`.
    #[test]
    fn the_public_rest_exception_reaches_only_a_client_on_the_public_roots() {
        let ca = || vec![std::path::PathBuf::from("/etc/tls/ca.pem")];
        let operator = TlsException::new("operator-ca", "the operator's API signs with RSA")
            .signatures(["public_pki"]);
        let cases = [
            (
                "native",
                ClientTlsConfig::default(),
                false,
                Some("public-rest"),
            ),
            (
                "platform",
                ClientTlsConfig {
                    trust: TrustChoice::Platform,
                    ..ClientTlsConfig::default()
                },
                false,
                Some("public-rest"),
            ),
            ("replaced OS roots", ClientTlsConfig::default(), true, None),
            (
                "bundle",
                ClientTlsConfig {
                    trust: TrustChoice::Bundle,
                    ca_paths: ca(),
                    ..ClientTlsConfig::default()
                },
                false,
                None,
            ),
            (
                "native with a CA file",
                ClientTlsConfig {
                    ca_paths: ca(),
                    ..ClientTlsConfig::default()
                },
                false,
                None,
            ),
            (
                "its own exception",
                ClientTlsConfig {
                    exception: Some(operator),
                    ..ClientTlsConfig::default()
                },
                false,
                Some("operator-ca"),
            ),
            (
                "cnsa2-strict",
                ClientTlsConfig {
                    profile: "cnsa2-strict".parse().unwrap(),
                    ..ClientTlsConfig::default()
                },
                false,
                None,
            ),
            (
                "public-web",
                ClientTlsConfig {
                    profile: CryptoProfile::PublicWeb,
                    ..ClientTlsConfig::default()
                },
                false,
                None,
            ),
        ];
        for (case, tls, replaced, want) in cases {
            let tls = with_public_rest(&tls, replaced);
            assert_eq!(
                tls.exception.as_ref().map(TlsException::name),
                want,
                "{case}"
            );
        }
    }

    /// `public-web` on the stock OS roots builds a client: the exception the
    /// default adds on `cnsa2` would add nothing here, and scalo refuses it.
    #[test]
    fn a_public_web_client_on_the_os_roots_builds() {
        let tls = ClientTlsConfig {
            profile: CryptoProfile::PublicWeb,
            ..ClientTlsConfig::default()
        };

        http_client(&tls).expect("public-web on the OS roots builds a client");
    }

    #[test]
    fn a_ca_file_that_cannot_be_read_fails_the_build() {
        let tls = ClientTlsConfig {
            trust: TrustChoice::Bundle,
            ca_paths: vec!["/nonexistent/ca.pem".into()],
            ..ClientTlsConfig::default()
        };

        let Err(e) = http_client(&tls) else {
            panic!("a missing CA file built a client")
        };

        let text = e.to_string();
        assert!(text.contains("rest_client.tls"), "{text}");
        assert!(text.contains("/nonexistent/ca.pem"), "{text}");
    }

    /// The settings an exchange builds its own client from: the timeouts the
    /// acquisition deadline is computed from, no retries, and the identity a
    /// token endpoint sees.
    #[test]
    fn the_exchange_client_carries_the_fetchers_identity_and_no_redirects() {
        let clients = exchange_clients(&ClientTlsConfig::default()).unwrap();
        let client = clients.for_url("https://idp.example/oauth/token").unwrap();
        let config = client.config();
        assert_eq!(config.connect_timeout_secs, CONNECT_TIMEOUT.as_secs());
        assert_eq!(config.timeout_secs, EXCHANGE_TIMEOUT.as_secs());
        assert_eq!(config.max_retries, 0);
        assert_eq!(
            config.user_agent.as_deref(),
            Some(concat!("dfe-fetcher/", env!("CARGO_PKG_VERSION")))
        );
        assert_eq!(clients.config().max_retries, 0);
    }

    /// A TLS config that takes an exception whatever the host's OS roots are.
    fn excepted() -> ClientTlsConfig {
        ClientTlsConfig {
            exception: Some(public_rest_exception()),
            ..ClientTlsConfig::default()
        }
    }

    /// Every client carries the exception and names its endpoint's origin, so
    /// scalo's rule that an exception needs origins holds for each build.
    #[test]
    fn each_exchange_client_reaches_only_its_token_endpoints_origin() {
        let clients = exchange_clients(&excepted()).unwrap();
        assert!(clients.config().tls.exception.is_some());
        assert_eq!(clients.config().origins.len(), 0);

        let okta = clients
            .for_url("https://acme.okta.com/oauth2/v1/token?x=1")
            .unwrap();
        assert_eq!(okta.config().origins, ["https://acme.okta.com"]);
        assert!(okta.config().tls.exception.is_some());
        let local = clients.for_url("http://127.0.0.1:8080/token").unwrap();
        assert_eq!(local.config().origins, ["http://127.0.0.1:8080"]);

        let again = clients
            .for_url("https://acme.okta.com/another/path")
            .unwrap();
        assert!(Arc::ptr_eq(&okta, &again), "one client per origin");
        assert!(!Arc::ptr_eq(&okta, &local));
    }

    /// The base settings alone are what scalo refuses, so no path builds them
    /// without an origin.
    #[test]
    fn an_exception_without_origins_is_never_built() {
        let base = ExchangeClients::base_config(&excepted());
        assert!(base.tls.exception.is_some());
        let built = ExchangeClient::with_redirect_policy(base, reqwest::redirect::Policy::none());
        assert!(built.is_err(), "scalo built an exception with no origins");

        let clients = exchange_clients(&excepted()).unwrap();
        for url in [
            "",
            "idp.example/token",
            "ftp://idp.example/token",
            "file:///token",
        ] {
            assert!(clients.for_url(url).is_err(), "{url}");
        }
    }

    #[test]
    fn the_exchange_cache_is_bounded() {
        let clients = exchange_clients(&excepted()).unwrap();
        for n in 0..=MAX_EXCHANGE_ORIGINS + 5 {
            clients
                .for_url(&format!("https://idp{n}.example/token"))
                .unwrap();
        }
        let held = clients.clients.lock().unwrap().len();
        assert!(held <= MAX_EXCHANGE_ORIGINS, "{held}");
    }

    /// A failed send is handed back typed and uncounted: the driver counts each
    /// failed unit once, so a count here would count a REST failure twice.
    #[tokio::test]
    async fn a_failed_send_is_returned_typed_and_not_counted_here() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        // One recorder per process; nextest runs each test in its own.
        let _ = recorder.install();

        let auth = AuthMode::Bearer(Placed::bearer(Secret::new(
            "env:DFE_FETCHER_TEST_MISSING_SECRET_VAR".into(),
        )));
        let executor = RequestExecutor::new(
            reqwest::Client::new(),
            RetrySpec::default(),
            None,
            Vec::new(),
        );
        let mut origins = OriginSet::new();
        assert!(origins.permit("https://api.example"));
        let ctx = TemplateCtx::new();
        let err = executor
            .send(
                Sending {
                    source: "uncounted",
                    auth: &auth,
                    ctx: &ctx,
                    origins: &origins,
                    idempotent: true,
                    ignore: &[],
                    rate: None,
                },
                || {
                    Ok(reqwest::Request::new(
                        reqwest::Method::GET,
                        "https://api.example/x".parse().unwrap(),
                    ))
                },
            )
            .await
            .expect_err("the spec does not resolve");
        assert!(matches!(err, Error::Credential(_)), "{err:?}");
        assert!(
            !snapshotter
                .snapshot()
                .into_vec()
                .iter()
                .any(|(key, _, _, _)| key.key().name() == metric_names::API_ERRORS_TOTAL),
            "the executor counts no API error"
        );
    }

    /// A URL on a host the unit may not address is refused before the signer
    /// runs: the credential here cannot resolve, so reaching the signer would
    /// fail as a credential error instead.
    #[tokio::test]
    async fn a_refused_host_fails_before_the_signer_runs() {
        let auth = AuthMode::Bearer(Placed::bearer(Secret::new(
            "env:DFE_FETCHER_TEST_MISSING_SECRET_VAR".into(),
        )));
        let executor = RequestExecutor::new(
            reqwest::Client::new(),
            RetrySpec::default(),
            None,
            Vec::new(),
        );
        let mut origins = OriginSet::new();
        assert!(origins.permit("https://api.example"));
        let ctx = TemplateCtx::new();
        let err = executor
            .send(
                Sending {
                    source: "refused",
                    auth: &auth,
                    ctx: &ctx,
                    origins: &origins,
                    idempotent: true,
                    ignore: &[],
                    rate: None,
                },
                || {
                    Ok(reqwest::Request::new(
                        reqwest::Method::GET,
                        "https://elsewhere.example/next?page=2".parse().unwrap(),
                    ))
                },
            )
            .await
            .expect_err("the next page is on another host");
        assert!(
            matches!(err, Error::OriginRefused(_)),
            "refused at the gate, never signed: {err:?}"
        );
        assert_eq!(err.api_error_code(), "origin_refused");
    }

    /// A refusal's error text is the body's first bytes, read without waiting
    /// for the rest: the provider below announces a megabyte, sends 8 KiB and
    /// drops the connection, which a whole-body read sees only as a failed read.
    #[tokio::test]
    async fn a_refusal_body_is_read_only_as_far_as_the_error_text() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0_u8; 4096];
            let _ = socket.read(&mut request).await;
            let head = "HTTP/1.1 500 Internal Server Error\r\ncontent-type: text/plain\r\n\
                        content-length: 1048576\r\n\r\n";
            socket.write_all(head.as_bytes()).await.unwrap();
            socket.write_all(&[b'x'; 8192]).await.unwrap();
            socket.flush().await.unwrap();
        });

        let executor = RequestExecutor::new(
            reqwest::Client::new(),
            RetrySpec {
                max_retries: 0,
                ..RetrySpec::default()
            },
            None,
            Vec::new(),
        );
        let mut origins = OriginSet::new();
        let base = format!("http://{addr}");
        assert!(origins.permit(&base));
        let ctx = TemplateCtx::new();
        let err = executor
            .send(
                Sending {
                    source: "huge-refusal",
                    auth: &AuthMode::None,
                    ctx: &ctx,
                    origins: &origins,
                    idempotent: true,
                    ignore: &[],
                    rate: None,
                },
                || {
                    Ok(reqwest::Request::new(
                        reqwest::Method::GET,
                        format!("{base}/x").parse().unwrap(),
                    ))
                },
            )
            .await
            .expect_err("a 500 is an error");
        let Error::Api { status, text, .. } = err else {
            panic!("an API error: {err:?}");
        };
        assert_eq!(status, 500);
        assert_eq!(text.len(), ERROR_BODY_BYTES, "the first bytes, capped");
        assert!(text.bytes().all(|b| b == b'x'));
    }

    /// A retried attempt draws its own slot from the unit's rate gate: a
    /// 503 then a 200 claims two slots, so the retry is paced like any other
    /// request instead of skipping the gate.
    #[tokio::test]
    async fn every_attempt_of_a_retried_request_claims_a_rate_slot() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            for status in ["503 Service Unavailable", "200 OK"] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0_u8; 4096];
                let _ = socket.read(&mut request).await;
                let reply = format!(
                    "HTTP/1.1 {status}\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{{}}"
                );
                socket.write_all(reply.as_bytes()).await.unwrap();
                socket.flush().await.unwrap();
            }
        });

        let executor = RequestExecutor::new(
            reqwest::Client::new(),
            RetrySpec {
                min_backoff_ms: 1,
                max_backoff_ms: 1,
                ..RetrySpec::default()
            },
            None,
            Vec::new(),
        );
        let mut origins = OriginSet::new();
        let base = format!("http://{addr}");
        assert!(origins.permit(&base));
        let ctx = TemplateCtx::new();
        let gate = RateGate::new(4.0).unwrap();
        let created = gate.next_slot();
        let response = executor
            .send(
                Sending {
                    source: "paced",
                    auth: &AuthMode::None,
                    ctx: &ctx,
                    origins: &origins,
                    idempotent: true,
                    ignore: &[],
                    rate: Some(&gate),
                },
                || {
                    Ok(reqwest::Request::new(
                        reqwest::Method::GET,
                        format!("{base}/x").parse().unwrap(),
                    ))
                },
            )
            .await
            .expect("the retry succeeds");
        assert!(response.is_some());
        assert!(
            gate.next_slot() >= created + 2 * gate.min_interval,
            "two attempts, two slots"
        );
    }
}

// Project:   dfe-fetcher
// File:      crates/db/src/clickhouse.rs
// Purpose:   The ClickHouse engine: server-side JSON streamed over HTTP with bound parameters
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The ClickHouse engine.
//!
//! One [`ChStore`] per configured store over the official HTTP client. A dump
//! asks the server for `FORMAT JSONEachRow`, so ClickHouse types every column
//! itself, and reads the body chunk by chunk: an unpolled body stalls the TCP
//! window, which is the backpressure. Parameters travel as `param_<name>`
//! query arguments and are bound server-side, never interpolated. The
//! `dfe-clickhouse` extensions add the ping the probe uses and the typed
//! server exception the error mapping reads.
//!
//! # TLS
//!
//! An `https` store runs the rustls config scalo builds from the instance's
//! `tls` section, with a default exception on the public roots
//! ([`with_clickhouse_default`]), on a hyper client set up as the `clickhouse`
//! crate sets up its own.
//!
//! # Type mapping
//!
//! ClickHouse's own JSON output, with two settings pinned:
//! `output_format_json_quote_64bit_integers=0` so `Int64`/`UInt64` land as
//! numbers, and `date_time_output_format=iso` so `DateTime`/`DateTime64`
//! land as RFC 3339 UTC (`2026-01-01T00:00:00Z`). `Nullable` columns land as
//! `null`. `String` is text as stored (ClickHouse has no binary type).
//!
//! # Keyset tail
//!
//! ClickHouse placeholders are typed: `{name:Type}`, filled server-side from
//! `param_<name>` query arguments. The key columns' types are not in the
//! config; the store reads them from the server once, with
//! `DESCRIBE (query)`, the first time it tails, and keeps them for its life.
//! Read rather than declared because the operator already wrote the query
//! and the key names, a second copy of the schema in the config goes stale
//! silently, and the spelling `DESCRIBE` returns is exactly what the
//! placeholder grammar accepts. `Nullable(..)` and `LowCardinality(..)` are
//! unwrapped: a key column cannot be null and a parameter has no cardinality.
//! A `DateTime` placeholder is declared without the column's zone and its
//! value bound without the `Z` the row JSON carries: the parameter parser
//! takes the ISO form but no zone suffix, and with `session_timezone` pinned
//! to UTC a zone-less parse is the same instant the row reported, whatever
//! zone the column renders in.

use std::sync::Arc;
use std::time::Duration;

use clickhouse::Client;
use clickhouse::query::BytesCursor;
use dfe_clickhouse::{ClientExt, ServerException};
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt};
use hyper_util::rt::TokioExecutor;
use scalo::crypto::ExceptionAxis;
use scalo::tls::{ClientTlsConfig, ConnectorOptions, HttpsConnector, ProfileSettings, TlsFailure};
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::OnceCell;

use dfe_fetcher_core::RowStream;
use dfe_fetcher_core::batch::Lease;
use dfe_fetcher_core::error::{Error, Result, cause_chain};
use dfe_fetcher_core::tls::with_clickhouse_default;

use crate::config::url_part_decoded;
use crate::keyset;
use crate::lines::{LeasedBlock, rows_of_blocks};
use crate::store::{Dialect, Store};
use dfe_fetcher_core::secret::Secret;

/// Largest `DESCRIBE` answer read, room for tens of thousands of columns.
const MAX_DESCRIBE_BYTES: usize = 1024 * 1024;

// The `clickhouse` crate's own client settings (its `http_client.rs`), which a custom TLS config replaces.
const TCP_KEEPALIVE: Duration = Duration::from_secs(60);
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(2);

/// How long a server may send nothing when `read_timeout_secs` is unset.
const READ_TIMEOUT: Duration = Duration::from_mins(10);

/// `read`, failing when it is still waiting after `limit`.
async fn within<T>(
    limit: Duration,
    tls: Option<&ProfileSettings>,
    read: impl Future<Output = clickhouse::error::Result<T>>,
) -> Result<T> {
    match tokio::time::timeout(limit, read).await {
        Ok(answer) => answer.map_err(|e| ch_error(e, tls)),
        Err(_) => Err(Error::Source(format!(
            "clickhouse sent nothing for {} seconds (read_timeout_secs)",
            limit.as_secs()
        ))),
    }
}

/// Why a handshake failed, in scalo's words, which the log masker leaves whole.
fn handshake_reason(
    error: &(dyn std::error::Error + 'static),
    tls: &ProfileSettings,
) -> Option<String> {
    let failure = TlsFailure::find(error, tls)?;
    let mut reason = failure.to_string();
    let p256 = tls
        .kx_groups()
        .iter()
        .any(|group| format!("{:?}", group.name()) == "secp256r1");
    if p256_may_help(&failure) && !p256 {
        reason.push_str("; ClickHouse 24.8 and 25.3 take `secp256r1` alone, so add it to `groups`");
    }
    Some(reason)
}

/// Whether adding a group may cure `failure`: the peer shared no group, or did
/// not say what it shared none of, on a profile that takes an exception.
fn p256_may_help(failure: &TlsFailure) -> bool {
    matches!(
        failure,
        TlsFailure::NoSharedParameters {
            profile,
            axis: None | Some(ExceptionAxis::Groups),
        } if profile.takes_exceptions()
    )
}

/// The framework error for a ClickHouse failure on a connection with `tls`:
/// the server's own code decides the class.
fn ch_error(e: clickhouse::error::Error, tls: Option<&ProfileSettings>) -> Error {
    if let Some(exc) = ServerException::parse(&e) {
        let name = exc.name.as_deref().unwrap_or("");
        return match exc.code {
            // UNKNOWN_USER, WRONG_PASSWORD, ACCESS_DENIED, AUTHENTICATION_FAILED.
            192 | 193 | 497 | 516 => {
                Error::Credential(format!("clickhouse ({} {name}): {}", exc.code, exc.message))
            }
            _ => Error::Source(format!("clickhouse ({} {name}): {}", exc.code, exc.message)),
        };
    }
    match e {
        clickhouse::error::Error::TimedOut => Error::Source("clickhouse: timeout".into()),
        clickhouse::error::Error::Network(inner) => Error::Source(format!(
            "clickhouse network: {}",
            tls.and_then(|tls| handshake_reason(inner.as_ref(), tls))
                .unwrap_or_else(|| cause_chain(inner.as_ref()))
        )),
        other => Error::Source(format!("clickhouse: {other}")),
    }
}

/// A client, with the TLS settings it runs when the store is `https`.
struct Connection {
    client: Client,
    tls: Option<ProfileSettings>,
}

/// The client under `base`: the crate's own over `http`, else the same one on
/// scalo's connector running `tls`.
fn transport_for(base: &str, scheme: &str, tls: Option<&ClientTlsConfig>) -> Result<Connection> {
    // No connect timeout over http: scalo's connector refuses an `http://` URL.
    if scheme == "http" {
        return match tls {
            Some(_) => Err(Error::Config(
                "clickhouse tls: needs an `https://` connection_string".into(),
            )),
            None => Ok(Connection {
                client: Client::default(),
                tls: None,
            }),
        };
    }
    let failed = |e| Error::Source(format!("clickhouse tls: {e}"));
    let tls = with_clickhouse_default(&tls.cloned().unwrap_or_default())
        .client_tls()
        .map_err(failed)?
        .with_connection(base);
    let settings = tls.profile_settings().map_err(failed)?;
    let options = ConnectorOptions::new().keepalive(TCP_KEEPALIVE);
    let connector = HttpsConnector::new(&tls, options).map_err(failed)?;
    Ok(Connection {
        client: Client::with_http_client(
            hyper_util::client::legacy::Client::builder(TokioExecutor::new())
                .pool_idle_timeout(POOL_IDLE_TIMEOUT)
                .build(connector),
        ),
        tls: Some(settings),
    })
}

/// What is wrong with `url` where plaintext is refused: http to a host that
/// is not this one. A URL that does not parse is refused by [`connect`].
pub(crate) fn plaintext_issue(url: &str) -> Option<String> {
    let url = url::Url::parse(url).ok()?;
    let loopback = match url.host()? {
        url::Host::Domain(name) => name == "localhost",
        url::Host::Ipv4(ip) => ip.is_loopback(),
        url::Host::Ipv6(ip) => ip.to_canonical().is_loopback(),
    };
    (url.scheme() == "http" && !loopback).then(|| {
        "must be https, or http on a loopback address, in production: a plaintext hop hands the \
         login and the rows to anyone on the path -- set allow_insecure_transport on the \
         instance to opt in"
            .to_owned()
    })
}

/// A client from a URL of the form `http[s]://[user[:password]@]host[:port][/database]`,
/// with the user, password and database percent-decoded, and `tls` as the
/// trust of an `https` one.
///
/// # Errors
///
/// Returns [`Error::Config`] when the URL does not parse, is not HTTP, spells
/// a user, password or database that is not UTF-8 once decoded, or is `http`
/// with a `tls` section, and [`Error::Source`] when `tls` can't be built.
pub fn client_from_url(url: &str, tls: Option<&ClientTlsConfig>) -> Result<Client> {
    connect(url, tls).map(|connection| connection.client)
}

/// [`client_from_url`] keeping the TLS settings its errors are worded from.
fn connect(url: &str, tls: Option<&ClientTlsConfig>) -> Result<Connection> {
    let parsed = url::Url::parse(url)
        .map_err(|e| Error::Config(format!("clickhouse connection_string: {e}")))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(Error::Config(format!(
            "clickhouse connection_string: scheme `{}` is not http or https",
            parsed.scheme()
        )));
    }
    let host = parsed
        .host_str()
        .ok_or_else(|| Error::Config("clickhouse connection_string: no host".into()))?;
    let mut base = format!("{}://{host}", parsed.scheme());
    if let Some(port) = parsed.port() {
        base.push(':');
        base.push_str(&port.to_string());
    }
    let connection = transport_for(&base, parsed.scheme(), tls)?;
    let mut client = connection
        .client
        .with_url(&base)
        .with_setting("output_format_json_quote_64bit_integers", "0")
        .with_setting("date_time_output_format", "iso")
        .with_setting("session_timezone", "UTC");
    let user = url_part_decoded("clickhouse", "user name", parsed.username())?;
    if !user.is_empty() {
        client = client.with_user(user);
    }
    if let Some(password) = parsed.password() {
        client = client.with_password(url_part_decoded("clickhouse", "password", password)?);
    }
    let database = url_part_decoded("clickhouse", "database", parsed.path().trim_matches('/'))?;
    if !database.is_empty() {
        client = client.with_database(database);
    }
    Ok(Connection {
        client,
        ..connection
    })
}

/// The body chunks of one query as leased blocks.
struct Chunks {
    cursor: BytesCursor,
    tls: Option<ProfileSettings>,
    lease: Arc<dyn Lease>,
    read_timeout: Duration,
    done: bool,
}

impl Chunks {
    async fn next(&mut self) -> Option<Result<LeasedBlock>> {
        if self.done {
            return None;
        }
        match within(self.read_timeout, self.tls.as_ref(), self.cursor.next()).await {
            Ok(Some(chunk)) => Some(Ok(LeasedBlock::new(chunk, Arc::clone(&self.lease)))),
            Ok(None) => {
                self.done = true;
                None
            }
            Err(e) => {
                self.done = true;
                Some(Err(e))
            }
        }
    }
}

/// One row of `DESCRIBE`: a column and its declared type.
#[derive(Debug, Deserialize)]
struct Described {
    name: String,
    #[serde(rename = "type")]
    ty: String,
}

/// The placeholder type of each of `columns`, read from a `DESCRIBE` answer in
/// `JSONEachRow`.
///
/// # Errors
///
/// Returns [`Error::Decode`] when a line is not a described column, and
/// [`Error::Config`] when a column is not in the answer.
pub fn key_placeholder_types(body: &[u8], columns: &[String]) -> Result<Vec<String>> {
    let described: Vec<Described> = body
        .split(|b| *b == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| {
            serde_json::from_slice(line).map_err(|e| Error::Decode(format!("DESCRIBE row: {e}")))
        })
        .collect::<Result<_>>()?;
    columns
        .iter()
        .map(|column| {
            described
                .iter()
                .find(|d| d.name == *column)
                .map(|d| placeholder_type(&d.ty))
                .ok_or_else(|| {
                    Error::Config(format!(
                        "key column `{column}` is not in the query's result; DESCRIBE names {:?}",
                        described
                            .iter()
                            .map(|d| d.name.as_str())
                            .collect::<Vec<_>>()
                    ))
                })
        })
        .collect()
}

/// The type a placeholder is declared with: the column's, without the
/// `Nullable` and `LowCardinality` wrappers a parameter cannot carry and
/// without a `DateTime` zone, so the value parses in the session's UTC.
fn placeholder_type(declared: &str) -> String {
    let mut ty = declared.trim();
    loop {
        let inner = ty
            .strip_prefix("Nullable(")
            .or_else(|| ty.strip_prefix("LowCardinality("))
            .and_then(|rest| rest.strip_suffix(')'));
        match inner {
            Some(inner) => ty = inner.trim(),
            None => break,
        }
    }
    if let Some(args) = ty
        .strip_prefix("DateTime64(")
        .and_then(|r| r.strip_suffix(')'))
    {
        let precision = args.split(',').next().unwrap_or("").trim();
        return format!("DateTime64({precision})");
    }
    if ty.starts_with("DateTime(") {
        return "DateTime".to_owned();
    }
    ty.to_owned()
}

/// Whether a placeholder type takes a timestamp, whose bound value drops
/// the `Z` the row JSON carries.
fn is_datetime(placeholder: &str) -> bool {
    placeholder.starts_with("DateTime")
}

/// The value a placeholder is bound with.
fn parameter_value(placeholder: &str, value: Value) -> Result<Value> {
    match value {
        Value::Null => Err(Error::Cursor(
            "keyset value is null; a tail key column must be NOT NULL".into(),
        )),
        Value::Array(_) | Value::Object(_) => Err(Error::Cursor(
            "keyset value is a JSON container, not a scalar".into(),
        )),
        Value::String(s) if is_datetime(placeholder) => Ok(Value::String(
            s.strip_suffix('Z').map_or_else(|| s.clone(), str::to_owned),
        )),
        scalar => Ok(scalar),
    }
}

/// One store on a ClickHouse HTTP endpoint.
pub struct ChStore {
    url: Arc<Secret>,
    tls: Option<ClientTlsConfig>,
    /// Whether an http URL off loopback may be dialled.
    plaintext_permitted: bool,
    connection: OnceCell<Connection>,
    query: String,
    /// The key columns as configured, written into the SQL.
    keys: Vec<String>,
    /// The same keys as the row JSON names them, read for the mark.
    columns: Arc<[String]>,
    /// The key columns' placeholder types, read from the server on first use.
    key_types: OnceCell<Vec<String>>,
    lease: Arc<dyn Lease>,
    unit: Arc<str>,
    read_timeout: Duration,
}

impl ChStore {
    /// A store over `query` on the endpoint `url` resolves to; `keys` is
    /// empty for a dump. Without `plaintext_permitted` an http URL off
    /// loopback is refused before it is dialled.
    #[must_use]
    pub fn new(
        unit: &str,
        url: Arc<Secret>,
        tls: Option<ClientTlsConfig>,
        plaintext_permitted: bool,
        query: String,
        keys: Vec<String>,
        lease: Arc<dyn Lease>,
    ) -> Self {
        let columns: Vec<String> = keys
            .iter()
            .map(|k| keyset::column(Dialect::Clickhouse, k))
            .collect();
        Self {
            url,
            tls,
            plaintext_permitted,
            connection: OnceCell::new(),
            query,
            keys,
            columns: Arc::from(columns),
            key_types: OnceCell::new(),
            lease,
            unit: Arc::from(unit),
            read_timeout: READ_TIMEOUT,
        }
    }

    /// Fail a read once the server has sent nothing for `secs`; `None` keeps
    /// the default.
    #[must_use]
    pub fn with_read_timeout(mut self, secs: Option<u64>) -> Self {
        if let Some(secs) = secs {
            self.read_timeout = Duration::from_secs(secs);
        }
        self
    }

    async fn connection(&self) -> Result<&Connection> {
        self.connection
            .get_or_try_init(|| async {
                let url = self.url.value().await?;
                if !self.plaintext_permitted
                    && let Some(issue) = plaintext_issue(url)
                {
                    return Err(Error::Config(format!(
                        "clickhouse connection_string: {issue}"
                    )));
                }
                connect(url, self.tls.as_ref())
            })
            .await
    }

    /// The key columns' types as `DESCRIBE (query)` reports them, read once.
    async fn key_types(&self) -> Result<&[String]> {
        self.key_types
            .get_or_try_init(|| async {
                let Connection { client, tls } = self.connection().await?;
                let mut cursor = client
                    .query_raw(&format!("DESCRIBE ({})", self.query))
                    .fetch_bytes("JSONEachRow")
                    .map_err(|e| ch_error(e, tls.as_ref()))?;
                let mut body = Vec::new();
                while let Some(chunk) =
                    within(self.read_timeout, tls.as_ref(), cursor.next()).await?
                {
                    if body.len() + chunk.len() > MAX_DESCRIBE_BYTES {
                        return Err(Error::Decode(format!(
                            "DESCRIBE answer passed {MAX_DESCRIBE_BYTES} bytes"
                        )));
                    }
                    body.extend_from_slice(&chunk);
                }
                key_placeholder_types(&body, &self.columns)
            })
            .await
            .map(Vec::as_slice)
    }

    /// The tail statement with typed placeholders `{k<i>:Type}` per key.
    fn tail_sql(&self, key_types: &[String], has_after: bool, limit: u32) -> String {
        let keys: Vec<&str> = self.keys.iter().map(String::as_str).collect();
        let placeholder = |i: usize| format!("{{k{i}:{}}}", key_types[i]);
        keyset::tail_sql(
            Dialect::Clickhouse,
            &self.query,
            &keys,
            has_after,
            limit,
            &placeholder,
        )
    }

    /// Stream the JSONEachRow body of `sql`, chunk by chunk, with `params`
    /// bound server-side as `k0`, `k1`, ... in their placeholder form.
    fn blocks(
        &self,
        sql: String,
        params: Vec<Value>,
    ) -> futures::stream::BoxStream<'_, Result<LeasedBlock>> {
        let start = async move {
            let Connection { client, tls } = self.connection().await?;
            let mut query = client.query_raw(&sql);
            for (i, value) in params.into_iter().enumerate() {
                query = query.param(&format!("k{i}"), value);
            }
            let cursor = query
                .fetch_bytes("JSONEachRow")
                .map_err(|e| ch_error(e, tls.as_ref()))?;
            let chunks = Chunks {
                cursor,
                tls: tls.clone(),
                lease: Arc::clone(&self.lease),
                read_timeout: self.read_timeout,
                done: false,
            };
            Ok::<_, Error>(
                futures::stream::unfold(chunks, |mut c| async move {
                    c.next().await.map(|item| (item, c))
                })
                .boxed(),
            )
        };
        futures::stream::once(start).try_flatten().boxed()
    }
}

impl Store for ChStore {
    fn dump(&self) -> RowStream<'_> {
        rows_of_blocks(self.blocks(self.query.clone(), Vec::new()), None)
    }

    fn tail(&self, after: Option<Vec<Value>>, limit: u32) -> RowStream<'_> {
        if let Some(refused) = keyset::refuse_tail(self.keys.len(), after.as_deref()) {
            return refused;
        }
        let start = async move {
            let key_types = self.key_types().await?;
            let sql = self.tail_sql(key_types, after.is_some(), limit);
            let params = after
                .unwrap_or_default()
                .into_iter()
                .zip(key_types)
                .map(|(value, placeholder)| parameter_value(placeholder, value))
                .collect::<Result<Vec<Value>>>()?;
            tracing::debug!(unit = %self.unit, sql, "clickhouse tail statement");
            Ok::<_, Error>(self.blocks(sql, params))
        };
        let blocks = futures::stream::once(start).try_flatten().boxed();
        rows_of_blocks(blocks, Some(Arc::clone(&self.columns)))
    }

    fn probe(&self) -> BoxFuture<'_, Result<()>> {
        async move {
            let Connection { client, tls } = self.connection().await?;
            within(self.read_timeout, tls.as_ref(), client.ping()).await
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_url_carries_identity_database_and_the_json_settings() {
        let client = client_from_url("https://reader:s3cret@ch.example:8443/audit", None).unwrap();
        assert_eq!(client.database(), Some("audit"));
        assert_eq!(
            client.get_setting("output_format_json_quote_64bit_integers"),
            Some("0")
        );
        assert_eq!(client.get_setting("date_time_output_format"), Some("iso"));
        assert_eq!(
            client.get_setting("session_timezone"),
            Some("UTC"),
            "a zone-less DateTime parameter parses as the UTC instant the row reported"
        );
        let bare = client_from_url("http://localhost:8123", None).unwrap();
        assert_eq!(bare.database(), None);
        let encoded =
            client_from_url("https://re%40der:p%40ss%3Aw%23rd@ch.example/my%5Fdb", None).unwrap();
        assert_eq!(encoded.database(), Some("my_db"), "decoded as HANA decodes");
        for (url, what) in [
            ("https://%FF:p@ch.example/db", "user name"),
            ("https://u:%FF@ch.example/db", "password"),
            ("https://u:p@ch.example/%FF", "database"),
        ] {
            let err = client_from_url(url, None).expect_err("not UTF-8");
            assert!(
                matches!(&err, Error::Config(text) if text.contains(what)),
                "{url}: {err}"
            );
        }
    }

    /// A URL that arrives from a secret store is held to the same rule as one
    /// written in the config.
    #[tokio::test]
    async fn a_resolved_plaintext_url_is_refused_before_it_is_dialled() {
        use dfe_fetcher_core::batch::NoLease;
        for (url, permitted, refused) in [
            ("http://ch.example:8123", false, true),
            ("http://ch.example:8123", true, false),
            ("http://127.0.0.1:8123", false, false),
        ] {
            let store = ChStore::new(
                "audit",
                Arc::new(Secret::new(scalo::SensitiveString::from(url))),
                None,
                permitted,
                "SELECT 1".into(),
                Vec::new(),
                Arc::new(NoLease),
            );
            let connected = store.connection().await;
            assert_eq!(
                matches!(&connected, Err(Error::Config(e)) if e.contains("allow_insecure_transport")),
                refused,
                "{url} permitted {permitted}"
            );
        }
    }

    #[test]
    fn the_tail_statement_declares_each_key_placeholder_with_the_described_type() {
        use dfe_fetcher_core::batch::NoLease;
        use scalo::SensitiveString;
        let store = ChStore::new(
            "audit",
            Arc::new(Secret::new(SensitiveString::from("http://x".to_owned()))),
            None,
            true,
            "SELECT ts, id, body FROM audit".into(),
            vec!["ts".into(), "id".into()],
            Arc::new(NoLease),
        );
        let types = vec!["DateTime64(3)".to_owned(), "UInt64".to_owned()];
        assert_eq!(
            store.tail_sql(&types, true, 10),
            "SELECT * FROM (SELECT ts, id, body FROM audit) AS dfe_tail WHERE (ts, id) > \
             ({k0:DateTime64(3)}, {k1:UInt64}) ORDER BY ts, id LIMIT 10"
        );
        assert_eq!(
            store.tail_sql(&types, false, 10),
            "SELECT * FROM (SELECT ts, id, body FROM audit) AS dfe_tail ORDER BY ts, id LIMIT 10"
        );
    }

    #[test]
    fn placeholder_types_drop_the_wrappers_and_zones_a_parameter_cannot_carry() {
        assert_eq!(placeholder_type("UInt64"), "UInt64");
        assert_eq!(placeholder_type("Nullable(String)"), "String");
        assert_eq!(placeholder_type("LowCardinality(String)"), "String");
        assert_eq!(
            placeholder_type("LowCardinality(Nullable(String))"),
            "String"
        );
        assert_eq!(
            placeholder_type("DateTime64(3, 'Asia/Tokyo')"),
            "DateTime64(3)"
        );
        assert_eq!(placeholder_type("DateTime64(6)"), "DateTime64(6)");
        assert_eq!(placeholder_type("DateTime('UTC')"), "DateTime");
        assert_eq!(placeholder_type("DateTime"), "DateTime");
        assert_eq!(placeholder_type("Nullable(DateTime64(3))"), "DateTime64(3)");
        assert_eq!(placeholder_type("Date"), "Date");
    }

    #[test]
    fn a_timestamp_value_binds_without_its_zone_suffix_and_containers_are_refused() {
        assert_eq!(
            parameter_value(
                "DateTime64(3)",
                serde_json::json!("2026-03-01T00:00:00.000Z")
            )
            .unwrap(),
            serde_json::json!("2026-03-01T00:00:00.000")
        );
        assert_eq!(
            parameter_value("DateTime", serde_json::json!("2026-03-01T00:00:00Z")).unwrap(),
            serde_json::json!("2026-03-01T00:00:00")
        );
        assert_eq!(
            parameter_value("String", serde_json::json!("2026-03-01T00:00:00Z")).unwrap(),
            serde_json::json!("2026-03-01T00:00:00Z"),
            "a string key keeps its bytes"
        );
        assert_eq!(
            parameter_value("UInt64", serde_json::json!(7)).unwrap(),
            serde_json::json!(7)
        );
        assert!(matches!(
            parameter_value("UInt64", Value::Null),
            Err(Error::Cursor(_))
        ));
        assert!(matches!(
            parameter_value("String", serde_json::json!({"a": 1})),
            Err(Error::Cursor(_))
        ));
    }

    #[test]
    fn a_non_http_url_is_a_config_error() {
        assert!(matches!(
            client_from_url("tcp://localhost:9000", None),
            Err(Error::Config(_))
        ));
        assert!(matches!(
            client_from_url("not a url", None),
            Err(Error::Config(_))
        ));
    }

    #[test]
    fn a_tls_section_the_client_cannot_use_fails_the_build() {
        let tls = ClientTlsConfig {
            ca_paths: vec!["/nonexistent/ca.pem".into()],
            ..ClientTlsConfig::default()
        };
        let missing = client_from_url("https://ch.example:8443", Some(&tls))
            .expect_err("the CA file is not there");
        assert!(
            matches!(&missing, Error::Source(text) if text.contains("/nonexistent/ca.pem")),
            "{missing}"
        );
        let cleartext = client_from_url("http://ch.example:8123", Some(&tls))
            .expect_err("nothing would be verified");
        assert!(matches!(cleartext, Error::Config(_)), "{cleartext}");
    }

    #[test]
    fn the_secp256r1_hint_needs_a_group_or_unnamed_failure_on_a_profile_with_exceptions() {
        use scalo::crypto::CryptoProfile::{Cnsa2, Cnsa2Strict};

        let cases = [
            ("the peer named nothing", Cnsa2, None, true),
            ("no group", Cnsa2, Some(ExceptionAxis::Groups), true),
            // A P-256 CA signing with SHA-384.
            ("no scheme", Cnsa2, Some(ExceptionAxis::Signatures), false),
            ("no suite", Cnsa2, Some(ExceptionAxis::Ciphers), false),
            ("strict", Cnsa2Strict, None, false),
            (
                "strict, no group",
                Cnsa2Strict,
                Some(ExceptionAxis::Groups),
                false,
            ),
        ];
        for (case, profile, axis, want) in cases {
            let failure = TlsFailure::NoSharedParameters { profile, axis };
            assert_eq!(p256_may_help(&failure), want, "{case}");
        }
        assert!(!p256_may_help(&TlsFailure::UntrustedChain));
    }

    #[test]
    fn server_exception_codes_map_to_credential_or_source() {
        let denied = clickhouse::error::Error::BadResponse(
            "Code: 516. DB::Exception: default: Authentication failed. (AUTHENTICATION_FAILED) (version 26.3.1)".into(),
        );
        assert!(matches!(ch_error(denied, None), Error::Credential(_)));
        let missing = clickhouse::error::Error::BadResponse(
            "Code: 60. DB::Exception: Unknown table expression identifier 'nope'. (UNKNOWN_TABLE) (version 26.3.1)".into(),
        );
        let mapped = ch_error(missing, None);
        assert!(matches!(mapped, Error::Source(_)));
        assert!(mapped.to_string().contains("60 UNKNOWN_TABLE"));
        assert_eq!(
            ch_error(clickhouse::error::Error::TimedOut, None).api_error_code(),
            "timeout"
        );
    }
}

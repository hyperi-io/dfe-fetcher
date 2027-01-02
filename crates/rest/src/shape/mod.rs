// Project:   dfe-fetcher
// File:      crates/rest/src/shape/mod.rs
// Purpose:   The REST shape: one page sequence per window step per unit, rows pulled lazily
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The REST event-window and dump shape.
//!
//! One [`RestShape`] per instance. A tick of one unit sends its prelude,
//! then walks the window steps and, within each, the pages: render the
//! request from the profile's templates, send it through the executor,
//! frame the body with the decoder, yield rows one at a time, then ask the
//! pager for the next page. A lookup or manifest unit feeds each page's
//! rows into a second request whose response carries the rows; a lister
//! unit takes its one page of items from a listing protocol instead of a
//! page fetch; a fold unit hands each key's rows to a folding builder and
//! yields the one row they become. Pages and items are requested one at a
//! time and only when the driver polls for more, so not polling is what
//! pushes back on the provider. Nothing here knows about transports,
//! cursors or the batcher.

pub mod queue;
pub mod window;

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};

use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt};
use reqwest::header::HeaderMap;
use serde_json::Value;

use bytes::Bytes;
use dfe_fetcher_core::autoparse::Autoparsers;
use dfe_fetcher_core::checkpoint::CheckpointValue;
use dfe_fetcher_core::error::{Error, Result, quoted};
use dfe_fetcher_core::metric_names;
use dfe_fetcher_core::rules::splice_fields;
use dfe_fetcher_core::{Mark, Row, RowSource, RowStream, SourceMaturity, TickCtx, UnitSpec};

use crate::auth::AuthMode;
use crate::decode::pick::Wanted;
use crate::decode::{ByteStream, Decoder, RowBytes, collect_page};
use crate::hooks::RowBuilder;
use crate::hooks::s3_list::{CONTINUATION_PARAM, ListingPages};
use crate::hooks::s3_uploads::{
    Horizon, UPLOADS_PARAM, UPLOADS_UNAVAILABLE, UploadsAnswer, UploadsMarker,
};
use crate::page::{Inject, PageMeta, PageState, Pager, shown_url};
use crate::profile::bound::{
    BoundEndpoint, BoundLookup, BoundProfile, BoundRequest, KeySource, bind,
};
use crate::profile::template::TemplateCtx;
use crate::profile::{AuthKind, Method, RestInstance, RestProfile};
use crate::request::{ExchangeClients, RequestExecutor, Sending};
use window::Step;

/// The REST shape of one instance.
#[derive(Debug)]
pub struct RestShape {
    bound: BoundProfile,
    auth: AuthMode,
    /// The same identity minting a token per scope a unit names, keyed by
    /// scope so units sharing an audience share a token.
    scoped_auth: BTreeMap<String, AuthMode>,
    executor: RequestExecutor,
    maturity: SourceMaturity,
    /// The once-per-unit warnings already logged.
    warned: Mutex<HashSet<String>>,
    /// The horizon of each lister unit's last listing.
    horizons: Mutex<BTreeMap<String, chrono::DateTime<chrono::Utc>>>,
}

/// The settle window of a lister unit whose profile sets no `settle_secs`:
/// the scheduler's default interval, so one tick passes before an object is
/// read.
const DEFAULT_SETTLE_SECS: u64 = 300;

/// How long an upload may hold a unit's listing before the hold is logged:
/// an upload neither completed nor aborted stops the unit reading anything
/// newer until the bucket's lifecycle rule removes it.
const STALE_UPLOAD_HOLD: chrono::TimeDelta = chrono::TimeDelta::days(1);

/// How many of the manifest items cut by `max_items` a warning names. The
/// warning's `skipped` count is always the whole of them.
const SKIPPED_ITEMS_NAMED: usize = 20;

impl RestShape {
    /// Bind `profile` to `instance` and build its auth mode over `exchange`,
    /// plus one per scope the units name; data requests go out on `client`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] with the field for anything the profile or the
    /// instance gets wrong.
    pub fn from_instance(
        profile: &RestProfile,
        instance: &RestInstance,
        connection_id: &str,
        client: reqwest::Client,
        exchange: &Arc<ExchangeClients>,
    ) -> Result<Self> {
        let bound = bind(profile, instance, connection_id)?;
        // A signing scheme that is a crypto exemption says so per connection,
        // however it was selected -- the profile's preset, the instance's
        // `signature_preset` or a typed block's own spelling of it.
        if instance.auth.mode == AuthKind::Signature
            && let Some(exemption) = instance.signature(profile).crypto_exemption()
        {
            tracing::warn!(source = connection_id, "connection {exemption}");
        }
        // The INSTANCE's context, never a unit's: a credential mode is built
        // once and its endpoint and claims are rendered here, so no unit can
        // change what the mode mints (see `AuthMode`).
        let auth = AuthMode::build(
            &bound.auth,
            &instance.auth,
            Arc::clone(exchange),
            &bound.ctx,
        )?;
        let mut scoped_auth = BTreeMap::new();
        // A profile whose `accepts` merely carries a minting mode lets a unit
        // name a scope under whichever mode the instance picks, and a mode that
        // mints nothing ignores the scope: a second one would read every spec
        // from its store again and sign exactly as this one does.
        if instance.auth.mode.is_scoped() {
            for scope in bound.endpoints.iter().filter_map(|e| e.auth_scope.clone()) {
                if scoped_auth.contains_key(&scope) {
                    continue;
                }
                let mode = AuthMode::build_scoped(
                    &bound.auth,
                    &instance.auth,
                    Arc::clone(exchange),
                    &bound.ctx,
                    Some(&scope),
                )?;
                scoped_auth.insert(scope, mode);
            }
        }
        let mut shape = Self::with_scoped_auth(bound, auth, scoped_auth, client, profile.maturity);
        shape.executor = shape.executor.with_tls(exchange.tls_settings());
        Ok(shape)
    }

    fn with_scoped_auth(
        bound: BoundProfile,
        auth: AuthMode,
        scoped_auth: BTreeMap<String, AuthMode>,
        client: reqwest::Client,
        maturity: SourceMaturity,
    ) -> Self {
        let quota = bound
            .quota
            .headers
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let executor =
            RequestExecutor::new(client, bound.retry.clone(), bound.error_at.clone(), quota);
        Self {
            bound,
            auth,
            scoped_auth,
            executor,
            maturity,
            warned: Mutex::new(HashSet::new()),
            horizons: Mutex::default(),
        }
    }

    /// Whether `key` is warned of for the first time, recording it.
    fn first_warning(&self, key: String) -> bool {
        self.warned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key)
    }

    /// The mode a unit's requests carry: the one for its scope when it names
    /// one, else the instance's.
    fn auth_for(&self, endpoint: &BoundEndpoint) -> &AuthMode {
        endpoint
            .auth_scope
            .as_ref()
            .and_then(|scope| self.scoped_auth.get(scope))
            .unwrap_or(&self.auth)
    }

    /// The bound profile.
    #[must_use]
    pub fn bound(&self) -> &BoundProfile {
        &self.bound
    }

    /// The instance's connection id, the `source` label.
    #[must_use]
    pub fn connection_id(&self) -> &str {
        &self.bound.connection_id
    }

    /// `base_url/path` with the rendered query pairs appended; a path that
    /// renders a whole URL (a manifest item's `contentUri`) replaces the base
    /// URL, and the executor refuses the host unless the unit's
    /// [`crate::origin::OriginSet`] names it.
    fn request_url(
        base_url: &str,
        path: &crate::profile::Template,
        query: &crate::profile::TemplateMap,
        ctx: &TemplateCtx,
    ) -> Result<reqwest::Url> {
        let joined = join_url(base_url, path.render(ctx)?);
        let mut url = reqwest::Url::parse(&joined)
            .map_err(|e| Error::Config(format!("request URL `{}`: {e}", shown_url(&joined))))?;
        {
            let mut pairs = url.query_pairs_mut();
            for (name, value) in query.render(ctx)? {
                pairs.append_pair(&name, &value);
            }
        }
        drop_empty_query(&mut url);
        Ok(url)
    }

    /// The profile's headers, then `extra`'s, rendered against `ctx`.
    fn render_headers(
        &self,
        ctx: &TemplateCtx,
        extra: Option<&crate::profile::TemplateMap>,
    ) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        let mut rendered = self.bound.headers.render(ctx)?;
        if let Some(extra) = extra {
            rendered.extend(extra.render(ctx)?);
        }
        for (name, value) in rendered {
            let name = reqwest::header::HeaderName::from_bytes(name.as_bytes())
                .map_err(|e| Error::Config(format!("header `{name}`: {e}")))?;
            let value = reqwest::header::HeaderValue::from_str(&value)
                .map_err(|e| Error::Config(format!("header `{name}` value: {e}")))?;
            headers.insert(name, value);
        }
        Ok(headers)
    }

    /// Send the profile's probe request with the instance's credential; when
    /// the probe declares `fail_when`, read the 2xx body and check it.
    async fn send_probe(&self, probe: &crate::profile::bound::BoundProbe) -> Result<()> {
        let ctx = &self.bound.ctx;
        let url = Self::request_url(&self.bound.base_url, &probe.path, &probe.query, ctx)?;
        let headers = self.render_headers(ctx, None)?;
        let method = reqwest_method(probe.method);
        let client = self.executor.client().clone();
        let make = || {
            client
                .request(method.clone(), url.clone())
                .headers(headers.clone())
                .build()
                .map_err(|e| Error::Config(format!("probe request build: {e}")))
        };
        let Some(response) = self
            .executor
            .send(
                Sending {
                    source: &self.bound.connection_id,
                    auth: &self.auth,
                    ctx,
                    origins: &self.bound.origins,
                    idempotent: probe.method == Method::Get,
                    ignore: &[],
                    rate: None,
                },
                make,
            )
            .await?
        else {
            unreachable!("a probe ignores no status, so the executor never answers None")
        };
        let Some(predicate) = &probe.fail_when else {
            return Ok(());
        };
        let response_headers = response.headers().clone();
        let stream = body_stream(response, self.bytes_counter());
        let page = collect_page(stream, crate::profile::DEFAULT_MAX_PAGE_BYTES).await?;
        let value = serde_json::from_slice::<Value>(&page)
            .map_err(|e| Error::Decode(format!("probe body is not JSON: {e}")))?;
        self.check_failure(predicate, &value, None, &response_headers)
    }

    /// Evaluate a `fail_when` predicate over a 2xx body; true is the
    /// provider's failure, reported with the text at `error.at`, else the
    /// whole body: `page` is its bytes when `value` holds only parts of it.
    fn check_failure(
        &self,
        predicate: &crate::profile::Predicate,
        value: &Value,
        page: Option<&[u8]>,
        headers: &HeaderMap,
    ) -> Result<()> {
        let mut check = TemplateCtx::new();
        check.set("body", value.clone());
        check.set("headers", PageMeta::new(headers, None).headers_json());
        if !predicate.eval(&check)? {
            return Ok(());
        }
        let text = self
            .bound
            .error_at
            .as_deref()
            .and_then(|p| value.pointer(p))
            .map_or_else(
                || {
                    page.and_then(|page| serde_json::from_slice::<Value>(page).ok())
                        .map_or_else(|| value.to_string(), |whole| whole.to_string())
                },
                ToString::to_string,
            );
        Err(Error::Source(format!(
            "provider reported failure in a 2xx page: {}",
            text.chars().take(512).collect::<String>()
        )))
    }

    /// The URL, headers and body of one request of `request` at page
    /// `state`: the pager's parameter and cursor go where the strategy says.
    fn build_parts(
        &self,
        base_url: &str,
        request: &BoundRequest,
        pager: &Pager,
        state: &PageState,
        ctx: &TemplateCtx,
    ) -> Result<(reqwest::Url, HeaderMap, Option<Value>)> {
        let mut url = if let Some(next) = &state.next_url {
            reqwest::Url::parse(next)
                .map_err(|e| Error::Source(format!("next page URL `{}`: {e}", shown_url(next))))?
        } else {
            Self::request_url(base_url, &request.path, &request.query, ctx)?
        };
        if state.next_url.is_none() {
            {
                let mut pairs = url.query_pairs_mut();
                if let Some((name, value)) = pager.query_param(state) {
                    pairs.append_pair(name, &value);
                }
                if let (Some(Inject::Query(name)), Some(token)) = (pager.inject(), &state.token) {
                    pairs.append_pair(name, token);
                }
            }
            drop_empty_query(&mut url);
        }
        let headers = self.render_headers(ctx, Some(&request.headers))?;
        let body = match (request.method, &request.body) {
            (Method::Post, Some(body)) => {
                let mut rendered = match (pager.inject(), &state.token) {
                    (Some(Inject::BodyReplace(_)), Some(_)) => {
                        Value::Object(serde_json::Map::new())
                    }
                    _ => body.render(ctx)?,
                };
                if let (Some(Inject::Body(pointer) | Inject::BodyReplace(pointer)), Some(token)) =
                    (pager.inject(), &state.token)
                {
                    set_pointer(&mut rendered, pointer, Value::String(token.clone()))?;
                }
                Some(rendered)
            }
            _ => None,
        };
        Ok((url, headers, body))
    }

    /// Send one page request of a unit and frame its response.
    async fn fetch<'a>(
        &'a self,
        endpoint: &'a BoundEndpoint,
        stage: Stage<'a>,
        ctx: &TemplateCtx,
        page: &PageState,
        bytes: metrics::Counter,
    ) -> Result<Page<'a>> {
        let (url, headers, body) =
            self.build_parts(&endpoint.base_url, stage.request, stage.pager, page, ctx)?;
        // A status the request ignores (a 404 for a key the provider does
        // not know) is an empty page, and the page sequence ends there.
        let Some(response) = self
            .send_request(
                endpoint,
                ctx,
                stage.request,
                url.clone(),
                headers,
                body.as_ref(),
            )
            .await?
        else {
            return Ok(Page::ignored(page));
        };
        let mut framed = self
            .frame_response(endpoint, stage, ctx, page, response, bytes)
            .await?;
        framed.url = Some(url);
        Ok(framed)
    }

    /// The unit's tick context: its own, plus the fields the credential
    /// mode exposes as `auth.*` (minting the token first when the mode
    /// exposes any).
    async fn tick_ctx(&self, endpoint: &BoundEndpoint) -> Result<TemplateCtx> {
        let mut ctx = endpoint.ctx.clone();
        if let Some(exposed) = self.auth_for(endpoint).exposed().await? {
            ctx.set("auth", exposed);
        }
        Ok(ctx)
    }

    /// Send the unit's prelude, one step after another, before its first
    /// page: a 2xx or an ignored status carries on, anything else fails
    /// the tick.
    async fn run_prelude(&self, endpoint: &BoundEndpoint, ctx: &TemplateCtx) -> Result<()> {
        for step in &endpoint.prelude {
            let (url, headers, body) = self.build_parts(
                &endpoint.base_url,
                step,
                &Pager::None,
                &Pager::None.first(),
                ctx,
            )?;
            self.send_request(endpoint, ctx, step, url, headers, body.as_ref())
                .await?;
        }
        Ok(())
    }

    /// One page of a unit's listing for the continuation `token`: the
    /// unit's listing request with the token injected, read whole; `None`
    /// for a status the request ignores.
    async fn list_page(
        &self,
        endpoint: &BoundEndpoint,
        ctx: &TemplateCtx,
        token: Option<String>,
        bytes: metrics::Counter,
    ) -> Result<Option<Bytes>> {
        let request = &endpoint.request;
        let mut pairs: Vec<(String, String)> = request.query.render(ctx)?;
        if let Some(token) = token {
            pairs.push((CONTINUATION_PARAM.to_owned(), token));
        }
        let url = Self::listing_url(endpoint, ctx, &pairs)?;
        let headers = self.render_headers(ctx, Some(&request.headers))?;
        let Some(response) = self
            .send_request(endpoint, ctx, request, url, headers, None)
            .await?
        else {
            return Ok(None);
        };
        collect_page(body_stream(response, bytes), endpoint.max_page_bytes)
            .await
            .map(Some)
    }

    /// One `ListMultipartUploads` page of a lister unit's bucket, under the
    /// listing's `prefix`, continued at `marker`.
    async fn uploads_page(
        &self,
        endpoint: &BoundEndpoint,
        ctx: &TemplateCtx,
        marker: Option<UploadsMarker>,
        bytes: metrics::Counter,
    ) -> Result<UploadsAnswer> {
        let request = &endpoint.request;
        let mut pairs = vec![(UPLOADS_PARAM.to_owned(), String::new())];
        pairs.extend(
            request
                .query
                .render(ctx)?
                .into_iter()
                .filter(|(k, _)| k == "prefix"),
        );
        if let Some((key, upload)) = marker {
            pairs.push(("key-marker".to_owned(), key));
            pairs.push(("upload-id-marker".to_owned(), upload));
        }
        let url = Self::listing_url(endpoint, ctx, &pairs)?;
        let headers = self.render_headers(ctx, Some(&request.headers))?;
        let Some(response) = self
            .send_with(
                endpoint,
                ctx,
                request,
                &UPLOADS_UNAVAILABLE,
                url,
                headers,
                None,
            )
            .await?
        else {
            return Ok(UploadsAnswer::Unavailable);
        };
        let date = response
            .headers()
            .get(reqwest::header::DATE)
            .and_then(|d| d.to_str().ok())
            .and_then(|d| chrono::DateTime::parse_from_rfc2822(d).ok())
            .map(|d| d.with_timezone(&chrono::Utc));
        let body = collect_page(body_stream(response, bytes), endpoint.max_page_bytes).await?;
        Ok(UploadsAnswer::Page { body, date })
    }

    /// The bucket URL of a lister unit with `pairs` as its query.
    fn listing_url(
        endpoint: &BoundEndpoint,
        ctx: &TemplateCtx,
        pairs: &[(String, String)],
    ) -> Result<reqwest::Url> {
        let joined = join_url(&endpoint.base_url, endpoint.request.path.render(ctx)?);
        let mut url = reqwest::Url::parse(&joined)
            .map_err(|e| Error::Config(format!("listing URL `{joined}`: {e}")))?;
        // S3 signs and decodes the query as RFC 3986 (a space is `%20`), so
        // the pairs are encoded by hand rather than as a form.
        let query: Vec<String> = pairs
            .iter()
            .map(|(k, v)| {
                format!(
                    "{}={}",
                    percent_encoding::utf8_percent_encode(k, crate::hooks::s3_list::RFC3986),
                    percent_encoding::utf8_percent_encode(v, crate::hooks::s3_list::RFC3986)
                )
            })
            .collect();
        url.set_query((!query.is_empty()).then(|| query.join("&")).as_deref());
        Ok(url)
    }

    /// The newest `LastModified` a lister unit's listing may read: behind
    /// the oldest upload in progress, else `settle_secs` behind now where
    /// the store will not list uploads.
    async fn listing_horizon(
        &self,
        endpoint: &BoundEndpoint,
        ctx: &TemplateCtx,
        pages: &mut ListingRequests<'_>,
    ) -> Result<chrono::DateTime<chrono::Utc>> {
        let unit = &endpoint.unit.name;
        let source = &self.bound.connection_id;
        let asked = chrono::Utc::now();
        match crate::hooks::s3_uploads::horizon(unit, endpoint.max_pages, asked, pages).await? {
            Horizon::Held { at, upload } => {
                if let Some(key) = upload
                    && asked - at > STALE_UPLOAD_HOLD
                    && self.first_warning(format!("upload {unit} {key}"))
                {
                    tracing::warn!(
                        source,
                        unit = %unit,
                        upload = %quoted(&key),
                        initiated = %at,
                        "a multipart upload begun over a day ago holds this unit's listing; nothing newer is read until it completes or is aborted"
                    );
                }
                Ok(at)
            }
            Horizon::Unavailable => {
                let settle = settle_secs(ctx);
                if self.first_warning(format!("settle {unit}")) {
                    tracing::warn!(
                        source,
                        unit = %unit,
                        settle_secs = settle,
                        "ListMultipartUploads refused or unsupported (grant s3:ListBucketMultipartUploads); reading only objects older than settle_secs, so an upload longer than that can be skipped"
                    );
                }
                let settle = i64::try_from(settle).unwrap_or(i64::MAX);
                Ok(chrono::TimeDelta::try_seconds(settle)
                    .and_then(|settle| asked.checked_sub_signed(settle))
                    .unwrap_or(chrono::DateTime::<chrono::Utc>::MIN_UTC))
            }
        }
    }

    /// The listing of a lister unit as its one page of items: the objects
    /// modified after `cutoff`, oldest first.
    async fn list<'a>(
        &'a self,
        endpoint: &'a BoundEndpoint,
        ctx: &TemplateCtx,
        cutoff: Option<(chrono::DateTime<chrono::Utc>, String)>,
        bytes: metrics::Counter,
    ) -> Result<Page<'a>> {
        let Some(lister) = endpoint.lister else {
            return Err(Error::Config(format!(
                "unit `{}` names no lister",
                endpoint.unit.name
            )));
        };
        let mut pages = ListingRequests {
            shape: self,
            endpoint,
            ctx,
            bytes,
        };
        // The lister applies the manifest's item cap, so the cut lands on a
        // position boundary.
        let max_items = endpoint.lookup.as_ref().and_then(|l| l.max_items);
        let listing = async {
            let horizon = self.listing_horizon(endpoint, ctx, &mut pages).await?;
            self.horizons
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(endpoint.unit.name.to_string(), horizon);
            lister
                .list(
                    &endpoint.unit.name,
                    cutoff,
                    Some(horizon),
                    max_items,
                    endpoint.max_pages,
                    &mut pages,
                )
                .await
        }
        .await;
        if let Err(Error::PageCeiling { .. }) = &listing {
            let source = &self.bound.connection_id;
            metrics::counter!(metric_names::PAGES_TRUNCATED_TOTAL, "source" => source.clone(), "unit" => endpoint.unit.name.to_string()).increment(1);
            tracing::warn!(
                source,
                unit = %endpoint.unit.name,
                max_pages = endpoint.max_pages,
                "object listing still continuing at max_pages; the unit fails so its checkpoint never passes objects on pages not read"
            );
        }
        let listing = listing?;
        if let Some(key) = &listing.first_refused {
            let (source, unit) = (&self.bound.connection_id, &endpoint.unit.name);
            metrics::counter!(metric_names::OBJECT_KEYS_REFUSED_TOTAL, "source" => source.clone(), "unit" => unit.to_string()).increment(listing.refused);
            if self.first_warning(format!("refused keys {unit}")) {
                tracing::warn!(
                    source,
                    unit = %unit,
                    key = %quoted(key),
                    refused = listing.refused,
                    "an object key with a `.` or `..` segment is not read: its URL is another object's (logged once, counted every listing)"
                );
            }
        }
        Ok(Page {
            rows: futures::stream::iter(listing.items.into_iter().map(Ok)).boxed(),
            state: Pager::None.first(),
            headers: HeaderMap::new(),
            count: 0,
            body: None,
            ignored: false,
            capped: listing.capped,
            url: None,
        })
    }

    /// Frame a response into a page: the body is read whole when the
    /// decoder, the pager, `fail_when` or a lookup's listing needs it, else
    /// streamed. The builder, when there is one, expands each framed row
    /// against `ctx`.
    async fn frame_response<'a>(
        &'a self,
        endpoint: &'a BoundEndpoint,
        stage: Stage<'a>,
        ctx: &TemplateCtx,
        page: &PageState,
        response: reqwest::Response,
        bytes: metrics::Counter,
    ) -> Result<Page<'a>> {
        let response_headers = response.headers().clone();
        let stream = body_stream(response, bytes);

        let reads_body = stage.pager.reads_body() || stage.fail_when.is_some();
        let (rows, read): (RowBytes<'a>, Option<Value>) =
            if stage.decoder.is_page_bounded() || reads_body || stage.whole {
                let body =
                    collect_page(stage.decoder.inflate(stream), endpoint.max_page_bytes).await?;
                let read = if reads_body {
                    Some(
                        stage
                            .wanted(self.bound.error_at.as_deref())
                            .read(&body)
                            .map_err(|e| Error::Decode(format!("page body is not JSON: {e}")))?,
                    )
                } else {
                    None
                };
                if let (Some(predicate), Some(value)) = (stage.fail_when, &read) {
                    self.check_failure(predicate, value, Some(&body), &response_headers)?;
                }
                let framed = stage.decoder.frame_page_with(&body, stage.autoparse)?;
                (
                    futures::stream::iter(framed.into_iter().map(Ok)).boxed(),
                    read,
                )
            } else {
                (
                    stage
                        .decoder
                        .frame_with(stream, endpoint.max_page_bytes, stage.autoparse),
                    None,
                )
            };
        let rows = match stage.builder {
            Some(builder) => builder.expand_stream(rows, ctx.clone()),
            None => rows,
        };

        Ok(Page {
            rows,
            state: page.clone(),
            headers: response_headers,
            count: 0,
            body: read,
            ignored: false,
            capped: false,
            url: None,
        })
    }

    /// Build and send one request of `endpoint` through the executor, with
    /// the credential that unit signs with and a slot from its rate gate per
    /// attempt; a `reqwest::Request` is single-use, so the builder runs per
    /// attempt. `ctx` is the request's own context, which a signing mode
    /// reads for its scope. `None` is a status the request ignores.
    async fn send_request(
        &self,
        endpoint: &BoundEndpoint,
        ctx: &TemplateCtx,
        request: &BoundRequest,
        url: reqwest::Url,
        headers: HeaderMap,
        body: Option<&Value>,
    ) -> Result<Option<reqwest::Response>> {
        self.send_with(
            endpoint,
            ctx,
            request,
            &request.ignore_status,
            url,
            headers,
            body,
        )
        .await
    }

    /// [`Self::send_request`] answering `None` for the statuses in `ignore`
    /// rather than the request's own.
    #[allow(
        clippy::too_many_arguments,
        reason = "send_request's parts plus the statuses to ignore"
    )]
    async fn send_with(
        &self,
        endpoint: &BoundEndpoint,
        ctx: &TemplateCtx,
        request: &BoundRequest,
        ignore: &[u16],
        url: reqwest::Url,
        headers: HeaderMap,
        body: Option<&Value>,
    ) -> Result<Option<reqwest::Response>> {
        let client = self.executor.client().clone();
        let wire = reqwest_method(request.method);
        let make = || {
            let mut builder = client
                .request(wire.clone(), url.clone())
                .headers(headers.clone());
            if let Some(body) = body {
                builder = builder.json(body);
            }
            if let Some(timeout) = request.timeout {
                builder = builder.timeout(timeout);
            }
            builder
                .build()
                .map_err(|e| Error::Config(format!("request build: {e}")))
        };
        self.executor
            .send(
                Sending {
                    source: &self.bound.connection_id,
                    auth: self.auth_for(endpoint),
                    ctx,
                    origins: &endpoint.origins,
                    idempotent: request.idempotent(),
                    ignore,
                    rate: endpoint.rate.as_deref(),
                },
                make,
            )
            .await
    }

    /// `dfe_fetcher_bytes_fetched_total` for this connection.
    fn bytes_counter(&self) -> metrics::Counter {
        metrics::counter!(
            metric_names::BYTES_FETCHED_TOTAL,
            "source" => self.bound.connection_id.clone()
        )
    }

    /// The keys of a keyset unit that reads them from a request: the array
    /// at `keys_at` in that response, none for an ignored status.
    async fn fetch_keys(
        &self,
        endpoint: &BoundEndpoint,
        request: &BoundRequest,
        keys_at: &str,
        ctx: &TemplateCtx,
    ) -> Result<Vec<Value>> {
        let (url, headers, body) = self.build_parts(
            &endpoint.base_url,
            request,
            &Pager::None,
            &Pager::None.first(),
            ctx,
        )?;
        let Some(response) = self
            .send_request(endpoint, ctx, request, url, headers, body.as_ref())
            .await?
        else {
            return Ok(Vec::new());
        };
        let stream = body_stream(response, self.bytes_counter());
        let page = collect_page(stream, endpoint.max_page_bytes).await?;
        let value = serde_json::from_slice::<Value>(&page)
            .map_err(|e| Error::Decode(format!("keyset response is not JSON: {e}")))?;
        match value.pointer(keys_at) {
            None | Some(Value::Null) => Ok(Vec::new()),
            Some(Value::Array(keys)) => Ok(keys.clone()),
            Some(other) => Err(Error::Decode(format!(
                "unit `{}`: construct.keyset.keys_at `{keys_at}` holds {}, not a list",
                endpoint.unit.name,
                quoted(&other.to_string())
            ))),
        }
    }
}

/// A lister's view of the shape: one signed listing request per
/// continuation token.
struct ListingRequests<'a> {
    shape: &'a RestShape,
    endpoint: &'a BoundEndpoint,
    ctx: &'a TemplateCtx,
    bytes: metrics::Counter,
}

impl ListingPages for ListingRequests<'_> {
    fn page(&mut self, token: Option<String>) -> BoxFuture<'_, Result<Option<Bytes>>> {
        self.shape
            .list_page(self.endpoint, self.ctx, token, self.bytes.clone())
            .boxed()
    }

    fn uploads(&mut self, marker: Option<UploadsMarker>) -> BoxFuture<'_, Result<UploadsAnswer>> {
        self.shape
            .uploads_page(self.endpoint, self.ctx, marker, self.bytes.clone())
            .boxed()
    }
}

/// A lister unit's `vars.settle_secs`, a number or a numeric string, else
/// [`DEFAULT_SETTLE_SECS`].
fn settle_secs(ctx: &TemplateCtx) -> u64 {
    match ctx.get("vars").and_then(|v| v.get("settle_secs")) {
        Some(Value::Number(n)) => n.as_u64(),
        Some(Value::String(s)) => s.trim().parse().ok(),
        _ => None,
    }
    .unwrap_or(DEFAULT_SETTLE_SECS)
}

/// The request, framing and paging of one stage of a unit: its page
/// sequence, or a lookup batch's.
#[derive(Clone, Copy)]
struct Stage<'a> {
    request: &'a BoundRequest,
    decoder: &'a Decoder,
    autoparse: &'a Autoparsers,
    builder: Option<RowBuilder>,
    pager: &'a Pager,
    fail_when: Option<&'a crate::profile::Predicate>,
    max_pages: u32,
    /// Read the page whole even under a streaming decoder.
    whole: bool,
}

impl<'a> Stage<'a> {
    /// A lookup or manifest unit's listing is read whole: its body sits
    /// unpolled while each id's lookup runs, and the idle read timeout
    /// ([`crate::request::READ_TIMEOUT`]) fails a body left that long.
    fn pages(endpoint: &'a BoundEndpoint) -> Self {
        Self {
            request: &endpoint.request,
            decoder: &endpoint.decoder,
            autoparse: &endpoint.autoparse,
            builder: endpoint.builder,
            pager: &endpoint.pager,
            fail_when: endpoint.fail_when.as_ref(),
            max_pages: endpoint.max_pages,
            whole: endpoint.lookup.is_some(),
        }
    }

    fn lookup(lookup: &'a BoundLookup) -> Self {
        Self {
            request: &lookup.request,
            decoder: &lookup.decoder,
            autoparse: &lookup.autoparse,
            builder: lookup.builder,
            pager: &lookup.pager,
            fail_when: None,
            max_pages: lookup.max_pages,
            whole: false,
        }
    }

    /// The parts of a page body its pager, `fail_when` and the error text read.
    fn wanted(&self, error_at: Option<&str>) -> Wanted {
        let mut wanted = Wanted::nothing();
        self.pager.want(&mut wanted);
        if let Some(predicate) = self.fail_when {
            wanted.predicate(predicate);
            if let Some(pointer) = error_at {
                wanted.pointer(pointer);
            }
        }
        wanted
    }
}

/// `path` as a whole URL: one that already is stands, anything else is appended to `base_url`.
fn join_url(base_url: &str, path: String) -> String {
    if path.starts_with("http://") || path.starts_with("https://") {
        path
    } else {
        format!("{base_url}/{}", path.trim_start_matches('/'))
    }
}

/// A response body as a byte stream, counting the bytes as they arrive.
fn body_stream(response: reqwest::Response, bytes: metrics::Counter) -> ByteStream<'static> {
    response
        .bytes_stream()
        .map_err(body_error)
        .inspect_ok(move |chunk| bytes.increment(chunk.len() as u64))
        .boxed()
}

/// A failure while reading a body; a timeout is named as one, since
/// reqwest's own text for it ("error decoding response body") would
/// classify as a network failure. The URL is stripped: reqwest's Display
/// appends it, and it carries the credential under `auth.api_key.query`.
fn body_error(e: reqwest::Error) -> Error {
    let timed_out = e.is_timeout();
    let e = e.without_url();
    if timed_out {
        Error::Timeout(format!("response body: waiting for the next bytes: {e}"))
    } else {
        Error::Source(format!("response body: {e}"))
    }
}

/// A URL whose query rendered to nothing carries no `?`.
fn drop_empty_query(url: &mut reqwest::Url) {
    if url.query() == Some("") {
        url.set_query(None);
    }
}

/// The id a first-stage row carries: the row itself when it is a JSON
/// scalar, else the value at `id_at`.
fn row_id(payload: &[u8], id_at: Option<&str>) -> Result<Value> {
    let value: Value = serde_json::from_slice(payload)
        .map_err(|e| Error::Decode(format!("lookup id row is not JSON: {e}")))?;
    match id_at {
        None => Ok(value),
        Some(pointer) => value
            .pointer(pointer)
            .cloned()
            .ok_or_else(|| Error::Decode(format!("lookup id row has nothing at `{pointer}`"))),
    }
}

/// Write `value` at `pointer` in `body`, creating a missing top-level key.
fn set_pointer(body: &mut Value, pointer: &str, value: Value) -> Result<()> {
    if let Some(slot) = body.pointer_mut(pointer) {
        *slot = value;
        return Ok(());
    }
    match (body, pointer.strip_prefix('/')) {
        (Value::Object(map), Some(key)) if !key.contains('/') => {
            map.insert(key.replace("~1", "/").replace("~0", "~"), value);
            Ok(())
        }
        _ => Err(Error::Config(format!(
            "paginate.into `body:{pointer}` points nowhere in the request body"
        ))),
    }
}

/// One in-flight page of a unit's tick.
struct Page<'a> {
    rows: RowBytes<'a>,
    state: PageState,
    headers: HeaderMap,
    count: usize,
    /// The parts of the body the pager reads.
    body: Option<Value>,
    /// The provider answered a status the request ignores: no rows, no next page.
    ignored: bool,
    /// The listing left items past the unit's cap for the next tick.
    capped: bool,
    /// The URL the page was fetched from, which a relative next URL is
    /// resolved against.
    url: Option<reqwest::Url>,
}

impl Page<'_> {
    /// The empty page an ignored status stands for.
    fn ignored(state: &PageState) -> Self {
        Self {
            rows: futures::stream::empty().boxed(),
            state: state.clone(),
            headers: HeaderMap::new(),
            count: 0,
            body: None,
            ignored: true,
            capped: false,
            url: None,
        }
    }
}

/// A lookup batch in flight: the ids one lookup request carries (one item
/// on a manifest) and the context its pages render from (the key and the
/// window step the batch closed under). Held apart from the tick's page
/// streams so a page of it can be fetched without borrowing a stream
/// across the await.
struct LookupBatch<'a> {
    shape: &'a RestShape,
    endpoint: &'a BoundEndpoint,
    lookup: &'a BoundLookup,
    ctx: TemplateCtx,
    ids: Vec<Value>,
    /// The checkpoint mark every row of a manifest item carries.
    mark: Option<Mark>,
    /// The fields stamped on every row of a manifest item.
    fields: Vec<(String, Value)>,
    /// What the log calls this batch, on a lookup that passes over a refused
    /// one.
    name: Option<String>,
    bytes: metrics::Counter,
}

/// What a resumed listing reads as `checkpoint`: the last item committed, both
/// members empty before there is one.
fn checkpoint_json(checkpoint: Option<&CheckpointValue>) -> Value {
    let (position, key) = match checkpoint {
        Some(CheckpointValue::Item { position, key }) => (
            position.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            key.clone(),
        ),
        _ => (String::new(), String::new()),
    };
    serde_json::json!({ "position": position, "key": key })
}

impl<'a> LookupBatch<'a> {
    /// A batch of `ids` under `ctx`; on a manifest the one id is the item
    /// the templates read, and its checkpoint mark and added fields are
    /// rendered here.
    fn new(
        shape: &'a RestShape,
        endpoint: &'a BoundEndpoint,
        lookup: &'a BoundLookup,
        mut ctx: TemplateCtx,
        ids: Vec<Value>,
        bytes: metrics::Counter,
    ) -> Result<Self> {
        let mut mark = None;
        let mut fields = Vec::with_capacity(lookup.item_fields.len());
        let name = match &lookup.skip_refused {
            Some(refusal) => {
                ctx.set("ids", Value::Array(ids.clone()));
                Some(refusal.name.render(&ctx)?)
            }
            None => None,
        };
        if lookup.manifest {
            let item = ids.first().cloned().unwrap_or(Value::Null);
            ctx.set("item", item);
            for (name, value) in &lookup.item_fields {
                fields.push((name.clone(), value.render(&ctx)?));
            }
            if let Some(templates) = &lookup.item_mark {
                let key = templates.key.render(&ctx)?;
                let position = templates.position.render(&ctx)?;
                let position = chrono::DateTime::parse_from_rfc3339(&position)
                    // ISO 8601 with a `+0000` offset, as Salesforce writes it.
                    .or_else(|_| {
                        chrono::DateTime::parse_from_str(&position, "%Y-%m-%dT%H:%M:%S%.f%z")
                    })
                    .map_err(|e| {
                        Error::Decode(format!(
                            "unit `{}`: manifest position `{}` is not RFC 3339: {e}",
                            endpoint.unit.name,
                            quoted(&position)
                        ))
                    })?
                    .with_timezone(&chrono::Utc);
                mark = Some(Mark::Item {
                    key: key.into_boxed_str(),
                    position,
                });
            }
        }
        Ok(Self {
            shape,
            endpoint,
            lookup,
            ctx,
            ids,
            mark,
            fields,
            name,
            bytes,
        })
    }

    /// Whether `error` is the refusal the lookup passes over.
    fn passes_over(&self, error: &Error) -> bool {
        self.lookup
            .skip_refused
            .as_ref()
            .is_some_and(|refusal| refusal.matches(error))
    }

    /// The batch's name for a log line, bounded.
    fn logged_name(&self) -> String {
        self.name.as_deref().map(quoted).unwrap_or_default().into()
    }

    /// One page of the batch: the request renders `ids` as the builder
    /// shapes them, the rows see the ids as they were collected; an
    /// ignored status is an empty page.
    async fn page(&self, page: &PageState) -> Result<Page<'a>> {
        let mut ctx = self.ctx.clone();
        ctx.set("page", page.as_json());
        let mut request_ctx = ctx.clone();
        let request_ids = match self.lookup.builder {
            Some(builder) => builder.request_ids(&self.ids, &ctx)?,
            None => self.ids.clone(),
        };
        request_ctx.set("ids", Value::Array(request_ids));
        ctx.set("ids", Value::Array(self.ids.clone()));
        let (url, headers, body) = self.shape.build_parts(
            &self.endpoint.base_url,
            &self.lookup.request,
            &self.lookup.pager,
            page,
            &request_ctx,
        )?;
        let Some(response) = self
            .shape
            .send_request(
                self.endpoint,
                &request_ctx,
                &self.lookup.request,
                url,
                headers,
                body.as_ref(),
            )
            .await?
        else {
            return Ok(Page::ignored(page));
        };
        self.shape
            .frame_response(
                self.endpoint,
                Stage::lookup(self.lookup),
                &ctx,
                page,
                response,
                self.bytes.clone(),
            )
            .await
    }
}

/// What the provider made of a tick's lookups.
enum Lookups {
    Unasked,
    /// None was answered. The tick fails with the last refusal passed over.
    Refused(Error),
    Answered,
}

/// The state the row stream of one unit's tick carries between polls: the
/// keys still to fetch (one `None` when the unit has no keyset, resolved on
/// the first poll when they come from a request), the window steps each key
/// walks, and within a step the page sequence.
struct Tick<'a> {
    shape: &'a RestShape,
    endpoint: &'a BoundEndpoint,
    ctx: TemplateCtx,
    keys: Option<std::vec::IntoIter<Option<Value>>>,
    window_steps: Vec<Step>,
    steps: std::vec::IntoIter<Step>,
    step: Option<Step>,
    /// The fields stamped on every row of the current key.
    fields: Vec<(String, Value)>,
    pending: Option<PageState>,
    current: Option<Page<'a>>,
    /// Lookup units: the ids the pages have yielded and not yet looked up,
    /// the batch in flight (kept for its next page), and the page of the
    /// lookup in flight.
    ids: Vec<Value>,
    batch: Option<LookupBatch<'a>>,
    lookup_page: Option<Page<'a>>,
    /// Whether the prelude has been sent this tick.
    prelude_sent: bool,
    /// Whether the tick's context has been set up (the exposed `auth.*`).
    ctx_ready: bool,
    /// The unit's last committed checkpoint, which a lister narrows by.
    checkpoint: Option<CheckpointValue>,
    /// Manifest items taken for the current key, against `max_items`.
    items_taken: usize,
    /// Manifest items of the current page read past `max_items` on a unit
    /// that reads no window, and the first few of them by id.
    items_skipped: usize,
    skipped_named: Vec<String>,
    /// The rows of the current key, held for the fold.
    folding: Vec<Bytes>,
    lookups: Lookups,
    /// The first ceiling that left rows of a lookup unit unread, which fails
    /// the tick once the rest is read.
    cut: Option<Error>,
    finished: bool,
    records: metrics::Counter,
    bytes: metrics::Counter,
}

impl<'a> Tick<'a> {
    /// The keys this tick walks: each element of the keyset list or of the
    /// keyset request's array, or one `None` for a unit without a keyset.
    async fn load_keys(&mut self) -> Result<()> {
        let keys = match &self.endpoint.keyset {
            None => vec![None],
            Some(KeySource::List(template)) => match template.render_value(&self.ctx)? {
                Value::Array(keys) => keys.into_iter().map(Some).collect(),
                other => {
                    return Err(Error::Config(format!(
                        "unit `{}`: construct.keyset.from rendered {other}, not a list",
                        self.endpoint.unit.name
                    )));
                }
            },
            Some(KeySource::Request { request, keys_at }) => self
                .shape
                .fetch_keys(self.endpoint, request, keys_at, &self.ctx)
                .await?
                .into_iter()
                .map(Some)
                .collect(),
        };
        self.keys = Some(keys.into_iter());
        Ok(())
    }

    /// Send the buffered ids as one lookup batch, under the current key and
    /// the window step they were collected in, and take its first page.
    async fn flush_lookup(&mut self) -> Result<()> {
        let Some(lookup) = &self.endpoint.lookup else {
            return Ok(());
        };
        if self.ids.is_empty() {
            return Ok(());
        }
        let mut ctx = self.ctx.clone();
        ctx.set("window", self.step_json());
        let batch = LookupBatch::new(
            self.shape,
            self.endpoint,
            lookup,
            ctx,
            std::mem::take(&mut self.ids),
            self.bytes.clone(),
        )?;
        self.look_up(batch, &lookup.pager.first()).await
    }

    /// Ask for `page` of `batch`, which is then the batch in flight.
    ///
    /// The one refusal the lookup names (`skip_refused`) is counted, logged and
    /// passed over.
    ///
    /// # Errors
    ///
    /// The request's own error, unless it was passed over.
    async fn look_up(&mut self, batch: LookupBatch<'a>, page: &PageState) -> Result<()> {
        match batch.page(page).await {
            Ok(page) => {
                self.lookups = Lookups::Answered;
                self.batch = Some(batch);
                self.lookup_page = Some(page);
                Ok(())
            }
            Err(e) if batch.passes_over(&e) => {
                let source = &self.shape.bound.connection_id;
                let unit = &self.endpoint.unit.name;
                metrics::counter!(metric_names::LOOKUPS_REFUSED_TOTAL, "source" => source.clone(), "unit" => unit.to_string()).increment(1);
                tracing::warn!(
                    source,
                    unit = %unit,
                    lookup = %batch.logged_name(),
                    error = %e,
                    "lookup refused; its rows are not read this tick and the next lookup goes ahead"
                );
                if !matches!(self.lookups, Lookups::Answered) {
                    self.lookups = Lookups::Refused(e);
                }
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// A page row of a lookup unit is an id: buffer it, and flush a full
    /// batch. Yields the mark a listing cut at its cap leaves, which keeps the
    /// unit's window where it was.
    ///
    /// A manifest past its item cap for the key takes no more and asks for
    /// no more pages. On a lister whose items carry a checkpoint mark the
    /// rest wait for the next tick, which lists from that mark. A unit that
    /// reads the window or is a dump fails instead, through the same path as
    /// a page ceiling, because its next tick starts past the items it did not
    /// read. Any other unit is cut short and the cut is reported when its
    /// page ends ([`Tick::report_skipped_items`]).
    ///
    /// # Errors
    ///
    /// [`Error::PageCeiling`] for an item past the cap on a windowed or dump
    /// unit that is not a marked lister, or the lookup's own error.
    async fn take_id(&mut self, payload: &[u8]) -> Result<Option<Row>> {
        let Some(lookup) = &self.endpoint.lookup else {
            return Ok(None);
        };
        if let Some(max) = lookup
            .max_items
            .filter(|max| self.items_taken >= *max as usize)
        {
            if lookup.item_mark.is_some() && self.endpoint.lister.is_some() {
                metrics::counter!(metric_names::PAGES_TRUNCATED_TOTAL, "source" => self.shape.bound.connection_id.clone(), "unit" => self.endpoint.unit.name.to_string()).increment(1);
                self.current = None;
                self.pending = None;
                // A later window step would commit a position past the items left.
                self.steps = Vec::new().into_iter();
                return Ok(Some(Row::mark_only(Mark::Capped)));
            }
            if lookup.resume {
                let source = &self.shape.bound.connection_id;
                let unit = &self.endpoint.unit.name;
                metrics::counter!(metric_names::PAGES_TRUNCATED_TOTAL, "source" => source.clone(), "unit" => unit.to_string()).increment(1);
                tracing::warn!(
                    source,
                    unit = %unit,
                    max_items = max,
                    "manifest item cap reached; the rest follow on the next tick. A cap reached \
                     on every tick means items arrive faster than they are read"
                );
                self.current = None;
                self.pending = None;
                // A later window step would commit a position past the items left.
                self.steps = Vec::new().into_iter();
                return Ok(Some(Row::mark_only(Mark::Capped)));
            }
            if self.must_read_every_page() {
                let unit = &self.endpoint.unit.name;
                metrics::counter!(metric_names::PAGES_TRUNCATED_TOTAL, "source" => self.shape.bound.connection_id.clone(), "unit" => unit.to_string()).increment(1);
                tracing::warn!(
                    source = %self.shape.bound.connection_id,
                    unit = %unit,
                    max_items = max,
                    "manifest item cap reached with items unread; the unit fails so they are not skipped"
                );
                return Err(Error::PageCeiling {
                    unit: unit.to_string(),
                    ceiling: "max_items",
                    limit: max,
                    windowed: self.endpoint.windowed,
                });
            }
            // A unit that reads no window and is no marked lister lists the
            // provider's current state, and the rest of this page is cut from the tick.
            // The page is read on, so the cut is counted and named when it ends.
            self.items_skipped += 1;
            if self.skipped_named.len() < SKIPPED_ITEMS_NAMED {
                let id = row_id(payload, lookup.id_at.as_deref()).map_or_else(
                    |_| String::from_utf8_lossy(payload).into_owned(),
                    |id| id.as_str().map_or_else(|| id.to_string(), str::to_owned),
                );
                self.skipped_named.push(quoted(&id).into_owned());
            }
            return Ok(None);
        }
        self.items_taken += 1;
        self.ids.push(row_id(payload, lookup.id_at.as_deref())?);
        if self.ids.len() >= lookup.batch {
            self.flush_lookup().await?;
        }
        Ok(None)
    }

    /// Report the manifest items a finished page left past `max_items`, and
    /// whether there were any: no further page is read for them.
    ///
    /// The count goes to a counter, and the warning has it too with the first
    /// few ids, because the provider's order is not the version or time order
    /// and the dropped items are not the oldest.
    fn report_skipped_items(&mut self) -> bool {
        if self.items_skipped == 0 {
            return false;
        }
        let source = &self.shape.bound.connection_id;
        let unit = &self.endpoint.unit.name;
        metrics::counter!(metric_names::MANIFEST_ITEMS_SKIPPED_TOTAL, "source" => source.clone(), "unit" => unit.to_string()).increment(u64::try_from(self.items_skipped).unwrap_or(u64::MAX));
        let key = self
            .fields
            .iter()
            .map(|(name, value)| format!("{name}={}", quoted(&value.to_string())))
            .collect::<Vec<_>>()
            .join(" ");
        tracing::warn!(
            source,
            unit = %unit,
            key = %key,
            max_items = self.endpoint.lookup.as_ref().and_then(|l| l.max_items),
            skipped = self.items_skipped,
            first_skipped = %self.skipped_named.join(", "),
            "manifest item cap reached; the items past it are not fetched this tick"
        );
        self.items_skipped = 0;
        self.skipped_named.clear();
        true
    }

    /// The row the fold makes of the current key's rows, stamped with the
    /// key's fields; `None` when there is no fold or nothing was held.
    fn fold_key(&mut self) -> Result<Option<Row>> {
        let Some(fold) = self.endpoint.fold else {
            return Ok(None);
        };
        let rows = std::mem::take(&mut self.folding);
        Ok(fold
            .fold(&rows, &self.ctx)?
            .map(|payload| Row::new(splice_fields(payload, &self.fields))))
    }

    /// What templates read as `window` for the current step.
    fn step_json(&self) -> Value {
        self.step.as_ref().map_or(Value::Null, |s| s.json.clone())
    }

    /// Where a lister starts: the unit's committed checkpoint position AND
    /// key, else the start of the tick's window (the profile's lookback when
    /// the scheduler passes none), so a first tick reads the recent past and
    /// every later one reads once from where it left off.
    ///
    /// The key is half the position: the listing's timestamps are
    /// second-resolution, so objects written in the committed second are told
    /// apart by key alone. A window start has no key, and the empty string
    /// sorts before every real one.
    fn lister_cutoff(&self) -> Option<(chrono::DateTime<chrono::Utc>, String)> {
        match &self.checkpoint {
            Some(CheckpointValue::Item { position, key }) => Some((*position, key.clone())),
            _ => self
                .step
                .as_ref()
                .and_then(|s| s.window.as_ref())
                .map(|w| (w.start, String::new())),
        }
    }

    /// The mark of a lister that has no checkpoint and found nothing to read:
    /// where it started. The scheduler's window moves on, and an object held
    /// back until its upload is over would sort before the next one.
    fn empty_first_listing(&self, page: &Page<'_>) -> Option<Mark> {
        let marked = self.endpoint.lister.is_some()
            && self.endpoint.lookup.as_ref()?.item_mark.is_some()
            && self.step.as_ref() == self.window_steps.first();
        if !marked || page.count > 0 || self.checkpoint.is_some() {
            return None;
        }
        let (position, key) = self.lister_cutoff()?;
        Some(Mark::Item {
            key: key.into(),
            position,
        })
    }

    /// Whether every key of the tick has been walked.
    fn keys_done(&self) -> bool {
        self.keys
            .as_ref()
            .is_none_or(|keys| keys.as_slice().is_empty())
    }

    /// End the tick on `e`: the stream yields it once and then nothing.
    fn fail(&mut self, e: Error) -> Result<Row> {
        self.finished = true;
        Err(e)
    }

    /// Move to the next key: set `key` in the context, render its fields and
    /// restart the window steps. `false` when every key is done.
    fn step_key(&mut self) -> Result<bool> {
        let Some(key) = self.keys.as_mut().and_then(Iterator::next) else {
            return Ok(false);
        };
        if let Some(key) = key {
            self.ctx.set("key", key);
        }
        self.fields = self
            .endpoint
            .key_fields
            .iter()
            .map(|(name, value)| value.render(&self.ctx).map(|v| (name.clone(), v)))
            .collect::<Result<_>>()?;
        self.steps = self.window_steps.clone().into_iter();
        self.items_taken = 0;
        Ok(true)
    }

    /// Whether a cut-short page sequence loses rows: a unit that reads the
    /// window commits past them when the tick succeeds, and a dump closes its
    /// snapshot without them.
    fn must_read_every_page(&self) -> bool {
        self.endpoint.unit.is_dump() || self.endpoint.windowed
    }

    /// The next page of a finished page: the pager's answer under the
    /// stage's ceiling, or `None` when the sequence ends.
    ///
    /// A ceiling with more to fetch is counted. A unit that reads the
    /// window fails on it: the rows past the ceiling belong to THIS window,
    /// so the driver reads it again in narrower halves rather than skipping
    /// them, and the scheduler moves the unit on only once it has read the
    /// whole window. A dump fails too, so its snapshot never closes on part of the
    /// store. A lookup unit that reads no window has no later tick to read the
    /// rows on, so the ceiling is kept in `cut` and fails the tick once the
    /// other batches are read. A resumed listing goes on from its mark on the
    /// next tick. Any other unit is the provider's current state. Both are cut
    /// short with a warning.
    fn advance(
        &mut self,
        stage: Stage<'a>,
        page: &Page<'a>,
        batch: Option<&LookupBatch<'a>>,
    ) -> Result<Option<PageState>> {
        if page.ignored {
            return Ok(None);
        }
        let meta = PageMeta::new(&page.headers, Some(page.count)).at(page.url.as_ref());
        match stage
            .pager
            .advance(&page.state, &meta, page.body.as_ref())?
        {
            Some(next) if next.number < stage.max_pages => Ok(Some(next)),
            Some(_) => {
                let source = &self.shape.bound.connection_id;
                let unit = &self.endpoint.unit.name;
                metrics::counter!(metric_names::PAGES_TRUNCATED_TOTAL, "source" => source.clone(), "unit" => unit.to_string()).increment(1);
                // A listing that reads no window answers the same pages for any half of it.
                let unhalved = batch.is_none()
                    && !self.endpoint.pages_windowed
                    && !self.endpoint.unit.is_dump()
                    && self.endpoint.lookup.as_ref().is_some_and(|l| !l.resume);
                if self.must_read_every_page() && !unhalved {
                    tracing::warn!(
                        source,
                        unit = %unit,
                        max_pages = stage.max_pages,
                        "page ceiling reached with rows unfetched; the unit fails so they are not skipped"
                    );
                    return Err(Error::PageCeiling {
                        unit: unit.to_string(),
                        ceiling: "max_pages",
                        limit: stage.max_pages,
                        windowed: self.endpoint.windowed,
                    });
                }
                if self.endpoint.lookup.as_ref().is_some_and(|l| !l.resume) {
                    tracing::warn!(
                        source,
                        unit = %unit,
                        lookup = %batch.map(LookupBatch::logged_name).unwrap_or_default(),
                        max_pages = stage.max_pages,
                        "page ceiling reached with rows unfetched; the unit fails once the rest is read"
                    );
                    self.cut.get_or_insert_with(|| Error::PageCeiling {
                        unit: unit.to_string(),
                        ceiling: "max_pages",
                        limit: stage.max_pages,
                        windowed: false,
                    });
                } else {
                    tracing::warn!(
                        source,
                        unit = %unit,
                        max_pages = stage.max_pages,
                        "page ceiling reached; the rest is left out of this tick"
                    );
                }
                Ok(None)
            }
            None => Ok(None),
        }
    }

    /// Produce the next row, moving through pages, steps and keys as they
    /// run out; on a lookup unit the pages feed the id buffer and the rows
    /// come from the lookup in flight, whose own pages are followed too.
    async fn next(&mut self) -> Option<Result<Row>> {
        loop {
            if self.finished {
                return None;
            }
            if !self.ctx_ready {
                match self.shape.tick_ctx(self.endpoint).await {
                    Ok(ctx) => self.ctx = ctx,
                    Err(e) => return Some(self.fail(e)),
                }
                if self.endpoint.lookup.as_ref().is_some_and(|l| l.resume) {
                    self.ctx
                        .set("checkpoint", checkpoint_json(self.checkpoint.as_ref()));
                }
                self.ctx_ready = true;
            }
            if !self.prelude_sent {
                if let Err(e) = self.shape.run_prelude(self.endpoint, &self.ctx).await {
                    return Some(self.fail(e));
                }
                self.prelude_sent = true;
            }
            if self.keys.is_none()
                && let Err(e) = self.load_keys().await
            {
                return Some(self.fail(e));
            }
            if let Some(page) = &mut self.lookup_page {
                match page.rows.next().await {
                    Some(Ok(payload)) => {
                        page.count += 1;
                        self.records.increment(1);
                        let (mark, payload) = match &self.batch {
                            Some(batch) => {
                                (batch.mark.clone(), splice_fields(payload, &batch.fields))
                            }
                            None => (None, payload),
                        };
                        if self.endpoint.fold.is_some() {
                            self.folding.push(payload);
                            continue;
                        }
                        return Some(Ok(Row {
                            payload: splice_fields(payload, &self.fields),
                            mark,
                        }));
                    }
                    Some(Err(e)) => return Some(self.fail(e)),
                    None => {
                        let Some(page) = self.lookup_page.take() else {
                            continue;
                        };
                        let Some(batch) = self.batch.take() else {
                            continue;
                        };
                        match self.advance(Stage::lookup(batch.lookup), &page, Some(&batch)) {
                            Ok(Some(next)) => {
                                if let Err(e) = self.look_up(batch, &next).await {
                                    return Some(self.fail(e));
                                }
                            }
                            Ok(None) => {
                                // An item with no rows still moves the
                                // checkpoint, or a listing that starts from
                                // it would return the item for ever.
                                if (batch.lookup.resume
                                    || (page.count == 0 && self.endpoint.lister.is_some()))
                                    && let Some(mark) = batch.mark
                                {
                                    return Some(Ok(Row::mark_only(mark)));
                                }
                            }
                            Err(e) => return Some(self.fail(e)),
                        }
                        continue;
                    }
                }
            }
            if let Some(page) = &mut self.current {
                match page.rows.next().await {
                    Some(Ok(payload)) => {
                        page.count += 1;
                        if self.endpoint.lookup.is_some() {
                            match self.take_id(&payload).await {
                                Ok(Some(row)) => return Some(Ok(row)),
                                Ok(None) => continue,
                                Err(e) => return Some(self.fail(e)),
                            }
                        }
                        self.records.increment(1);
                        if self.endpoint.fold.is_some() {
                            self.folding.push(payload);
                            continue;
                        }
                        return Some(Ok(Row::new(splice_fields(payload, &self.fields))));
                    }
                    Some(Err(e)) => return Some(self.fail(e)),
                    None => {
                        let Some(page) = self.current.take() else {
                            continue;
                        };
                        if self.report_skipped_items() {
                            continue;
                        }
                        if page.capped {
                            metrics::counter!(metric_names::PAGES_TRUNCATED_TOTAL, "source" => self.shape.bound.connection_id.clone(), "unit" => self.endpoint.unit.name.to_string()).increment(1);
                            // A later window step would commit a position past
                            // the objects left.
                            self.steps = Vec::new().into_iter();
                            return Some(Ok(Row::mark_only(Mark::Capped)));
                        }
                        if let Some(mark) = self.empty_first_listing(&page) {
                            return Some(Ok(Row::mark_only(mark)));
                        }
                        match self.advance(Stage::pages(self.endpoint), &page, None) {
                            Ok(next) => self.pending = next,
                            Err(e) => return Some(self.fail(e)),
                        }
                        continue;
                    }
                }
            }
            let per_step = self.endpoint.lookup.as_ref().is_some_and(|l| l.per_step);
            let state = if let Some(state) = self.pending.take() {
                state
            } else if per_step
                && !self.ids.is_empty()
                && self
                    .steps
                    .as_slice()
                    .first()
                    .is_some_and(|next| Some(next) != self.step.as_ref())
            {
                // A lookup that reads the window sends the ids a step yielded
                // under that step's window, before a different one is set.
                if let Err(e) = self.flush_lookup().await {
                    return Some(self.fail(e));
                }
                continue;
            } else if let Some(step) = self.steps.next() {
                self.step = Some(step);
                self.endpoint.pager.first()
            } else {
                // A key's ids go out before the next key when the lookup
                // reads the key or a stepped window, else after the last key.
                let per_key = self.endpoint.lookup.as_ref().is_some_and(|l| l.per_key);
                let stepped = per_step && self.window_steps.len() > 1;
                if !self.ids.is_empty() && (per_key || stepped || self.keys_done()) {
                    if let Err(e) = self.flush_lookup().await {
                        return Some(self.fail(e));
                    }
                    continue;
                }
                // The key's rows are complete: a fold yields their one row
                // before the next key is set.
                match self.fold_key() {
                    Ok(Some(row)) => return Some(Ok(row)),
                    Ok(None) => {}
                    Err(e) => return Some(self.fail(e)),
                }
                match self.step_key() {
                    Ok(true) => continue,
                    Ok(false) => {
                        // Every lookup refused is a missing permission, not a
                        // bad id.
                        if let Lookups::Refused(e) =
                            std::mem::replace(&mut self.lookups, Lookups::Unasked)
                        {
                            return Some(self.fail(e));
                        }
                        if let Some(e) = self.cut.take() {
                            return Some(self.fail(e));
                        }
                        self.finished = true;
                        return None;
                    }
                    Err(e) => return Some(self.fail(e)),
                }
            };
            let mut ctx = self.ctx.clone();
            ctx.set("window", self.step_json());
            ctx.set("page", state.as_json());
            let fetched = if self.endpoint.lister.is_some() {
                self.shape
                    .list(
                        self.endpoint,
                        &ctx,
                        self.lister_cutoff(),
                        self.bytes.clone(),
                    )
                    .await
            } else {
                self.shape
                    .fetch(
                        self.endpoint,
                        Stage::pages(self.endpoint),
                        &ctx,
                        &state,
                        self.bytes.clone(),
                    )
                    .await
            };
            match fetched {
                Ok(page) => self.current = Some(page),
                Err(e) => return Some(self.fail(e)),
            }
        }
    }
}

impl RowSource for RestShape {
    fn name(&self) -> &str {
        &self.bound.name
    }

    fn maturity(&self) -> SourceMaturity {
        self.maturity
    }

    fn units(&self) -> &[UnitSpec] {
        &self.bound.units
    }

    fn window_delay(&self) -> std::time::Duration {
        self.bound
            .window
            .delay
            .as_ref()
            .map_or(std::time::Duration::ZERO, |delay| delay.0)
    }

    fn window_overlap(&self) -> std::time::Duration {
        self.bound
            .window
            .overlap
            .as_ref()
            .map_or(std::time::Duration::ZERO, |overlap| overlap.0)
    }

    /// A lister with no `key` and `position` keeps no checkpoint, so it lists
    /// from the window's start every tick.
    fn reads_window(&self, unit: &UnitSpec) -> bool {
        self.bound.endpoint(&unit.name).is_none_or(|endpoint| {
            let marked = endpoint
                .lookup
                .as_ref()
                .is_some_and(|lookup| lookup.item_mark.is_some());
            endpoint.windowed || (endpoint.lister.is_some() && !marked)
        })
    }

    fn held_from(&self, unit: &UnitSpec) -> Option<chrono::DateTime<chrono::Utc>> {
        self.horizons
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&*unit.name)
            .copied()
    }

    fn window_retention(&self, unit: &UnitSpec) -> Option<std::time::Duration> {
        let endpoint = self.bound.endpoint(&unit.name)?;
        let retention = endpoint.window.retention?;
        endpoint.windowed.then_some(retention.0)
    }

    // SHORTCUT: pages are requested one at a time per unit and a connection's
    // units run sequentially; fan pages out with `buffer_unordered(n)` for the
    // offset and page-number pagers only when a store's page count x page
    // latency exceeds its interval.
    fn rows<'a>(&'a self, tick: TickCtx<'a>) -> RowStream<'a> {
        let Some(endpoint) = self.bound.endpoint(&tick.unit.name) else {
            let name = tick.unit.name.clone();
            return futures::stream::once(async move {
                Err(Error::Config(format!(
                    "unit `{name}` is not bound to this profile"
                )))
            })
            .boxed();
        };
        let ctx = endpoint.ctx.clone();
        // A unit whose requests never read the window has nothing to chunk:
        // it is the provider's current state and runs once per tick.
        let mut window_spec = endpoint.window.clone();
        if !endpoint.windowed {
            window_spec.step = None;
        }
        let settled = chrono::Utc::now()
            - chrono::Duration::from_std(self.window_delay()).unwrap_or(chrono::Duration::zero());
        let window_steps = window::steps(&window_spec, endpoint.unit.shape, tick.window, settled);
        let source = self.bound.connection_id.clone();
        let state = Tick {
            shape: self,
            endpoint,
            ctx,
            keys: None,
            window_steps,
            steps: Vec::new().into_iter(),
            step: None,
            fields: Vec::new(),
            pending: None,
            current: None,
            ids: Vec::new(),
            batch: None,
            lookup_page: None,
            prelude_sent: false,
            ctx_ready: false,
            checkpoint: tick.checkpoint.cloned(),
            items_taken: 0,
            items_skipped: 0,
            skipped_named: Vec::new(),
            folding: Vec::new(),
            lookups: Lookups::Unasked,
            cut: None,
            finished: false,
            records: metrics::counter!(metric_names::RECORDS_FETCHED_TOTAL, "source" => source.clone()),
            bytes: metrics::counter!(metric_names::BYTES_FETCHED_TOTAL, "source" => source),
        };
        futures::stream::unfold(state, |mut tick| async move {
            tick.next().await.map(|row| (row, tick))
        })
        .boxed()
    }

    /// The profile's probe request when it declares one, which resolves the
    /// credential on the way; otherwise the credential alone.
    fn probe(&self) -> BoxFuture<'_, Result<()>> {
        match &self.bound.probe {
            Some(probe) => self.send_probe(probe).boxed(),
            None => self.auth.probe().boxed(),
        }
    }
}

fn reqwest_method(method: Method) -> reqwest::Method {
    match method {
        Method::Get => reqwest::Method::GET,
        Method::Post => reqwest::Method::POST,
    }
}

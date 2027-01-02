<!-- Project:   dfe-fetcher                            -->
<!-- File:      docs/reference/profile-grammar.md       -->
<!-- Purpose:   Reference for the declarative REST profile grammar -->
<!-- Language:  Markdown                                 -->
<!--                                                     -->
<!-- License:   BUSL-1.1                                 -->
<!-- Copyright: (c) 2026 HYPERI PTY LIMITED              -->

# The REST profile grammar

A profile describes an API and has no identity: a base URL template,
the auth modes the API accepts, headers, the retry policy, where errors live in
a non-2xx body, the window format, and the endpoints with their decoder and
pager. An instance is one deployment of that profile: its credential kind and
refs, `vars`, topic and interval, with per-unit narrowing. Every struct rejects
unknown keys and every enum is a closed vocabulary, so a typo or an
unsupported mode is a load error carrying the YAML line, never a setting that
parses and does nothing.

The grammar as built is `crates/rest/src/profile/mod.rs`, and the generated
JSON Schema of the whole config surface (this grammar included) is
`docs/config-schema.yaml`. The shipped profiles under
`crates/fetcher/profiles/` are worked examples of most entries.
`config.example.yaml` shows an instance of one and an inline profile. A default is
given where it changes what you would write. The rest are in the grammar's
`Default` impls.

## Vocabulary

Every closed enum of the grammar, with the shipped profiles that use each
entry.

Auth mode (`auth.accepts`, instance `auth.mode`):

| Entry | Shipped profiles |
| --- | --- |
| `none` | pypi, crates_io, go_modules |
| `bearer` (static token) | github, cloudflare, onepassword, slack, okta, runzero, gcp |
| `api_key` (named header with a prefix, or a query parameter) | okta (`SSWS`) |
| `basic` | s4hana |
| `oauth2_client_credentials` (cached until shortly before expiry. Per-unit `auth.scope`. `expose` allow-lists token-response fields for templates. `client_assertion` authenticates the exchange with a private-key JWT in place of a client secret) | azure, m365, bitwarden, crowdstrike, salesforce, runzero, okta, s4hana |
| `jwt_bearer` (RFC 7523 RS256 assertion from a service-account key, a key file or a bare PEM. Claim templates) | gcp, gcp_pubsub, google_workspace, salesforce |
| `gce_metadata` (the workload's token from the metadata server) | gcp, gcp_pubsub |
| `signature` (a keyed digest over a canonical string of the request, in the digest, canonical layout and placement the profile names. Duo's versions are presets of it) | duo |
| `sigv4` (AWS Signature v4, service and region rendered per request) | aws, object_store |
| `credentials` (more than one credential on the one request, each where the profile places it. A placement may compose several into one value) | datadog |
| `session_login` (a login call mints a session token, read from a JSON pointer or a response header and carried in a header of the appliance's naming) | - |

Pager (`paginate.strategy`):

| Entry | Shipped profiles |
| --- | --- |
| `none` (the default) | runzero, pypi, go_modules, gcp_pubsub, azure `log_analytics`, crates_io `metadata` |
| `link_header` (RFC 5988 `rel="next"`) | github, okta |
| `cursor` (a token from the body or a header, injected into `query:`, `body:`, `body_replace:` or the path, and a list cursor is comma-joined) | aws, bitwarden, datadog, duo, gcp, google_workspace, onepassword, slack |
| `page_number` (bounded by `total_pages_at`) | cloudflare |
| `offset` (advanced by rows received, bounded by `total_at` or a short page) | crowdstrike |
| `request_path` (the next URL from the body or a header, relative resolved against the page) | azure, crates_io, m365, salesforce, s4hana |

Decoder (`rows.decoder`):

| Entry | Shipped profiles |
| --- | --- |
| `json_array` (streamed) | github, okta, m365 |
| `ndjson` (streamed) | runzero, object_store |
| `json_at` (a wrapped page, rows at a JSON pointer) | aws, azure, bitwarden, cloudflare, crates_io `versions`, crowdstrike, datadog, duo, gcp, gcp_pubsub, google_workspace, m365 `alerts`, onepassword, s4hana, salesforce, slack |
| `document` (the whole body is one row) | pypi, crates_io, go_modules, aws `cloudwatch_metrics` |
| `json` (an array is its elements, anything else one row) | object_store |
| `lines` (plain text, one row per line) | go_modules, object_store |
| `csv` (one object per record, optional header) | salesforce `event_log_file` |
| `xml` (one object per record element, streamed, a SOAP envelope unwrapped and a Fault fails the unit) | object_store |

Construct (`construct.*`, at most one of the last three per unit):

| Entry | Shipped profiles |
| --- | --- |
| `keyset` (one page sequence per key of a list, from a template or a first request) | aws, azure, pypi, crates_io, go_modules |
| `lookup` (a second request per batch of ids the pages yield, with its rows and pager) | aws `guardduty`, aws `cloudwatch_metrics`, aws `config`, crowdstrike |
| `manifest` (a second request per item the pages point at. `key` and `position` give each row an item checkpoint) | m365, object_store, salesforce, go_modules |
| `queue` (rows have an ack id. The ack request goes out after delivery) | gcp_pubsub |

Row builder (`rows.builder`, or `fold` for a folding one):

| Entry | Shipped profiles |
| --- | --- |
| `columnar_table` | azure `log_analytics` |
| `cloudwatch_logs` | aws `cloudwatch_logs` |
| `cloudwatch_metrics` | aws `cloudwatch_metrics` |
| `go_module_aggregate` (a fold) | go_modules |
| `wrap_non_object` | object_store |
| `pubsub_message` | gcp_pubsub |
| `cloudtrail_event` | aws `cloudtrail` |
| `config_rule`, `config_evaluation` | aws `config` |
| `event_time` | azure `entra_signins`, `entra_directory_audits`, `entra_provisioning` |

The axes with one row:

| Axis | Vocabulary | Shipped profiles |
| --- | --- | --- |
| Row flags (`rows.*`) | `gzip` (inflate a gzip member sequence before framing), `header` (CSV), `quoted` (each row is a JSON string holding the row) | object_store (`gzip`), salesforce (`header`). No shipped profile sets `quoted` |
| `prelude` | idempotent requests sent once per tick before the first page | m365 (the subscription start) |
| Lister (`lister`) | `s3` (`ListObjectsV2`, the keys modified after the unit's checkpoint) | object_store |
| Window (`window.format`) | `rfc3339_secs`, `rfc3339_millis`, `epoch_secs`, `epoch_millis`, `strftime:<pattern>`. `step` chunks the window, `lookback` is the window of a tick run with none, which a scheduled tick never is. A unit may override the format | every incremental profile |
| Method | `GET` (retried by default), `POST` (retried with `retry.retry_non_idempotent` set, never otherwise) | every profile |
| `shape`, per profile or per endpoint | `incremental` (rows are events in the window), `dump` (rows are the whole store, enveloped) | runzero is the shipped dump |
| Probe | the cheapest authenticated call, with an optional `fail_when`. Without one the health check resolves the credential (and mints a token) | github, okta, cloudflare, duo, slack, onepassword, aws, pypi, crates_io, go_modules |

## Profile

The top level of a profile:

| Field | Meaning |
| --- | --- |
| `profile` | Registry key of a shipped profile. An inline profile may leave it empty |
| `maturity` | `alpha`, `beta` or `stable`. The fetcher warns at startup for an enabled non-stable source |
| `base_url` | Template. Must reference a variable, never a literal URL, because a profile has no identity. Rendered per unit, so a unit's `vars` can pick the host |
| `allow_hosts` | Origins a rendered URL may name besides `base_url`'s, for an API that answers on a second host (a sovereign cloud repointing `management_url`). Each entry is a template like `base_url`, so the host comes from the instance's vars, and names one exact origin: there are no wildcards, because a suffix match lets `example.com.evil.net` pass for `example.com`. Empty by default. The shipped `salesforce` profile declares its org's `instance_url` |
| `shape` | Default `shape` of every endpoint (`incremental` or `dump`) |
| `auth` | Accepted modes and the settings of each ([Auth](#auth)) |
| `headers` | Header templates on every request |
| `retry`, `error`, `quota` | [Retry, errors and quota](#retry-errors-and-quota) |
| `window` | [Window](#window) |
| `probe` | The health-check request ([Probe](#probe)) |
| `defaults` | Values every endpoint inherits unless it sets one ([Endpoints](#endpoints)) |
| `endpoints` | The units |
| `vars` | Default `vars` an instance may override |

## Auth

`auth.accepts` lists the modes an instance may pick. The sibling keys have
the settings of each mode. Identity (tokens, keys, secrets) lives on the
instance, never here.

| Mode | Fields |
| --- | --- |
| `api_key` | `header` (the header carrying the key), `query` (the query parameter carrying it), `prefix` (text put in front of the key in a header, e.g. `"SSWS "`. A query parameter has the key alone, so a prefix beside `query` is rejected rather than dropped) |
| `oauth2_client_credentials` | `token_url` (template), `scope` (omitted from the form when empty), `expires_in_fallback_secs` (lifetime assumed when the response has no `expires_in`), `early_refresh_secs`, `expose` (top-level token-response fields the templates read as `auth.<name>`. `access_token`, `refresh_token`, `id_token` and `client_secret` are rejected), `client_assertion` (see [Authenticating the exchange with a key instead of a secret](#authenticating-the-exchange-with-a-key-instead-of-a-secret)). The form has `grant_type=client_credentials`, the scope when set, then `client_id` and `client_secret`, or `client_assertion` and `client_assertion_type` for a private key |
| `jwt_bearer` | `token_url` (template. May read `auth.token_uri` from a service-account key), `claims` (templates for `iss`, `scope`, `aud` and an optional `sub`. A claim that renders empty is left out), `ttl_secs` (`exp - iat`), `expires_in_fallback_secs`, `early_refresh_secs`, `expose`. The authenticator exposes `client_email` and `token_uri` from a service-account key and `token_url` once rendered |
| `gce_metadata` | `url` (the service account's token URL on the metadata server, a template), `expires_in_fallback_secs`, `early_refresh_secs` |
| `sigv4` | `service` and `region` (both templates, rendered per request from the unit's context. The body's SHA-256 is the payload hash) |
| `signature` | `preset` (a shipped scheme by name), or the scheme spelled out: `digest`, `keying`, `canonical`, `encoding`, `headers`, `signed_header_prefix`, `place`, `header`, `prefix`. See [Signing a request](#signing-a-request) |
| `credentials` | A list of placements: `header` or `query` (exactly one) with an optional `prefix`, carrying either `from` (one named credential as it resolved) or `value` (a value composed of `{{ credentials.<name> }}` placeholders). See [More than one credential on a request](#more-than-one-credential-on-a-request) |
| `session_login` | `url` (the login endpoint, a template), `send`, `username_field` / `password_field`, `body`, `token_at` or `token_header`, `ttl_secs`, `early_refresh_secs`, `header`, `prefix`. See [Logging in for a session token](#logging-in-for-a-session-token) |
| `bearer`, `basic`, `none` | No profile-side settings |

A mode that mints a token for a scope (`oauth2_client_credentials`,
`jwt_bearer`) lets a unit ask for a different scope with `endpoints[].auth.scope`. Units
with the same scope share one token.

### Authenticating the exchange with a key instead of a secret

A client secret is a static credential the deployment holds and the exchange
posts. Where a provider offers it, a key pair is the better trade: the private
half never leaves the deployment, and the grant it buys is scoped to the
integration rather than carrying the permissions of whoever minted a token.
Okta steers its API Services apps this way and calls it `private_key_jwt`.
Microsoft Entra, Zscaler OneAPI and Snowflake all work the same way.

It is not a separate mode. The exchange is still client credentials, so the
profile declares `client_assertion` inside the
`oauth2_client_credentials` block and the exchange posts
`grant_type=client_credentials`, `client_assertion_type` naming RFC 7523's
JWT-bearer assertion, the signed `client_assertion` and the scope, in place of
the `client_secret`:

```yaml
# profile
auth:
  accepts: [api_key, bearer, oauth2_client_credentials]
  oauth2_client_credentials:
    token_url: "{{ base_url }}/oauth2/v1/token"
    scope: okta.logs.read
    client_assertion:
      ttl_secs: 300
```

```yaml
# instance
auth:
  mode: oauth2_client_credentials
  client_id: "0oa1example"
  private_key: "vault:<mount>/data/<path>:<key>"
  private_key_id: "the kid the app holds the public half under"
```

| Field | Meaning |
| --- | --- |
| `ttl_secs` | Assertion lifetime, `exp - iat`. An hour at most (a longer one is rejected at load because Okta answers `invalid_client`). Keep it short because an assertion is used once |
| `claims` | Claim templates added to the assertion, or replacing `iss`, `sub` or `aud`. Each reads `vars`, `base_url` and `auth.token_url` / `auth.client_id`, and is held to the instance's context like every other credential template. The `expose` fields of the token response are NOT among them: they arrive with the token the assertion is minting |

The assertion always has `iss` and `sub` as the client id and `aud` as the
rendered token endpoint, which is what RFC 7523 s2.2 asks of a client
authenticating as itself. `iat` and `exp` come from `ttl_secs`, and `jti` is
fresh on every mint, because Okta rejects an assertion with an id it has
seen. A profile that writes `iat`, `exp` or `jti` in `claims` is rejected at
load rather than having them overwritten.

The signature is RS256, so `private_key` is an RSA private key PEM and a key of
another kind is rejected when it is read, naming the kind that is wanted. The
instance's `private_key_id` becomes the `kid` of the JOSE header. An app holding
ONE registered key pair resolves an assertion without it. An app holding two --
which is what rotating a signing key looks like, the replacement public key registered
beside the old -- resolves by `kid` alone and rejects an assertion that names
none. So an instance with an app that has ever been rotated has it.

Declaring the block says the API accepts the path. Which path an instance takes
is decided by the credential it has -- `client_secret` posts the secret,
`private_key` signs the assertion -- so one deployment of an API that takes both
may hold a secret and another a key pair. An instance carrying neither or both
is rejected when it binds, as is a `private_key` against a profile that declares
no `client_assertion`.

### More than one credential on a request

Several prominent APIs authenticate a call with two credentials, and there is no
config workaround: a static added header is not a secret reference, and a key
doesn't go in plain config. The `credentials` mode is the one for them. The
PROFILE declares where each credential goes and the name it is read under. The
INSTANCE supplies a spec per name, because a profile has no identity. Each
name resolves once however many placements have it, and every placement is
applied to the one built request.

`auth.credentials` is the mode for credentials the deployment supplies as specs
and the profile places as they resolved. Where a credential goes is an axis of a
request rather than a separate mode, so a mode that MINTS sets its
placement under its key: `session_login` names the `header` and `prefix` its
token goes in, over a token it minted rather than over a spec.

Two credentials in two separate headers -- Datadog, where the api key names
the organisation and the application key scopes the call to a user, so neither
can be dropped:

```yaml
# profile
auth:
  accepts: [credentials]
  credentials:
    - { header: DD-API-KEY, from: api_key }
    - { header: DD-APPLICATION-KEY, from: application_key }
```

```yaml
# instance
auth:
  mode: credentials
  credentials:
    api_key: "vault:<mount>/data/<path>:<key>"
    application_key: "vault:<mount>/data/<path>:<key>"
```

Two credentials composed into ONE header value -- Tenable Vulnerability
Management, where `Authorization` has both halves of the key pair, so the
single-header layout doesn't help. Tenable Security Center is the same layout
under `x-apikey` with the field names lower-cased:

```yaml
# profile
auth:
  accepts: [credentials]
  credentials:
    - header: Authorization
      value: "accessKey={{ credentials.access_key }};secretKey={{ credentials.secret_key }}"
```

```yaml
# instance
auth:
  mode: credentials
  credentials:
    access_key: "vault:<mount>/data/<path>:<key>"
    secret_key: "vault:<mount>/data/<path>:<key>"
```

One credential goes in as `from` with a `prefix` when the API wants text in
front of it (`{ header: Authorization, from: token, prefix: "Token " }`). A
`value` naming one credential says the same thing the long way round, so keep
`value` for the several a provider wants in the one place.

A name is letters, digits, `_` and `-` -- in the profile's `from`, in a
`{{ credentials.<name> }}` placeholder and as an instance key alike, because the
two sides are matched against each other. A spec is any the resolver reads. The
spellings are in `config.example.yaml`.

A `value` is composed, not computed. Its one substitution is
`{{ credentials.<name> }}`: anything else between the braces is rejected at load,
so no expression ever runs over a secret and no context -- `vars`, `unit`,
`window` -- can reach a credential value. That is why a composed value needs
no per-unit check: there is nothing in it a unit could change. The
composed string is built once, on first use, and the placement that writes it
marks the header sensitive, as it does a single credential.

Rejected at load, each naming the field it sits on -- a placement by its index:

- a placement that names neither or both of `header` and `query`, or neither or
  both of `from` and `value`
- a `header` that is not a header name, an empty `query` or `from`, or a `from`
  that is not a credential name
- two placements writing the one header, where the second would replace the
  first, or the one query parameter, where both would be sent
- a `query` the profile writes itself -- `defaults.query`, an endpoint's `query`,
  the pager's `into: query:<name>` or its `param` -- or that a unit's narrowing
  writes: a query pair is appended, so the credential would be sent twice
- a `value` in a `query`: a composed value has more than one secret and a
  query parameter is written into every access log and proxy on the path, so it
  goes in a header. A single credential may still go in a query.
- a `prefix` beside a `value`, which says the whole header value itself, or
  beside a `query`, which has the credential alone
- a `prefix` or a `value`'s literal text carrying what no header value may have
  -- a newline, a tab -- checked here because the text is the profile's and
  static, so it is reported with its field rather than failing on every tick
- a name the profile places and the instance supplies no spec for, and a name
  the instance supplies that no placement reads -- so a misspelling is rejected
  from both ends rather than authenticating as half a credential

### Logging in for a session token

An appliance rarely has an OAuth2 endpoint. It has a login call: post the
administrator's credentials, get a token back, send that token on every later
request. vCenter, Cisco Catalyst Centre, Check Point Management, F5 BIG-IP,
Wazuh, Veeam, Zscaler's legacy API, Redfish and iDRAC BMCs and Qualys all work
this way, and none of them speaks RFC 6749: the token comes back under a name
the appliance's maker chose, in the body or in a header, usually with nothing said about
how long it lives.

So `session_login` reads the token from where the profile points, holds it for
the lifetime the profile declares, and has it in the header the profile
names.

| Field | Meaning |
| --- | --- |
| `url` | The login endpoint, a template (may read `base_url`) |
| `send` | `body` puts the credentials in the JSON body, `basic` in the login's `Authorization: Basic` header |
| `username_field`, `password_field` | The body members the credentials are written into under `send: body`. `username` and `password` unless the appliance names them otherwise |
| `body` | Further members of the login body, each a template (F5's `loginProviderName`). The profile's text (never a credential). Rejected under `send: basic`, which posts no body at all |
| `token_at` | JSON pointer to the token in the login response. The empty pointer is the whole body, which is what vCenter answers: a JSON string that IS the session id |
| `token_header` | The response header carrying the token instead (F5's `X-F5-Auth-Token`). Exactly one of this and `token_at` |
| `ttl_secs` | How long the token is held. The appliance doesn't say, so this is the session lifetime it documents |
| `early_refresh_secs` | How long before that lifetime is up the login runs again, with the same meaning it has on the OAuth2 spec: capped at half the lifetime |
| `header` | The request header every later request has the token in. Required, with no default |
| `prefix` | Text in front of the token in that header, for the appliances that want one |

The instance supplies `username` and `password`, the same two fields the `basic`
mode takes.

```yaml
# profile
auth:
  accepts: [session_login]
  session_login:
    url: "{{ base_url }}/mgmt/shared/authn/login"
    send: body
    body: { loginProviderName: tmos }
    token_at: /token/token
    ttl_secs: 1200
    header: X-F5-Auth-Token
```

```yaml
# instance
auth:
  mode: session_login
  username: "svc-dfe"
  password: "vault:<mount>/data/<path>:<key>"
```

One login per instance: `url` and every `body` member render against the
INSTANCE's context, and one that reads a name a unit supplies and the instance doesn't is rejected
when the instance binds, as a token endpoint's is. A rejected login has its
status and nothing of the response text -- a login body holds the password, and
an appliance that answers a bad request by quoting what it was posted would put
that password in the one line every consumer logs.

`url` is held to the same rule as a token endpoint: https, or plain http on a
loopback address so a fixture needs no certificate. Plain http anywhere else is
rejected however private the network, and so is any other scheme. An appliance on
a management LAN is exactly where a captured administrator password is worth the
most. An appliance's certificate from a private CA is
a trust-store question and not a reason to send the password in the clear. The
refusal is at BIND rather than at the first login, because the URL is rendered
there.

A login the appliance REJECTS is held for a few minutes and answered from rather
than posted again. vCenter, F5 and Check Point all lock an account after a
handful of failed logins, so a wrong or rotated password must not post the
administrator's credentials once per unit per tick for as long as the deployment
runs. An appliance that could not be reached is tried again by the next request,
because that is not a failure the account is locked for.

### Signing a request

Some providers authenticate a call with a digest of the call itself rather than
with a credential the request has. The digest algorithm, the canonical
string it is taken over and where the digest goes differ by provider, so
they are the `signature` mode's config rather than a separate mode.

| Field | Meaning |
| --- | --- |
| `preset` | A shipped scheme by name: `duo_v5` or `duo_v2`. A preset is the WHOLE scheme, so a block that names one and sets another key is rejected |
| `digest` | `sha1`, `sha256` or `sha512`. The same digest takes the body hash and the header hash. `sha1` is there for Duo's legacy scheme and is never a default |
| `keying` | `hmac` (the secret keys an HMAC over the canonical string, RFC 2104) or `prefix` (the secret is hashed in front of the canonical string, with no HMAC) |
| `canonical` | The canonical string, ONE LINE per entry, joined by newlines. Each is a template over `signature.*` and nothing else |
| `encoding` | `hex` (lowercase) or `base64`, for the digest that goes on the request. A body or header hash is always lowercase hex |
| `headers` | Headers set on the request BEFORE it is signed, each a template over the same facts less `signature.headers_hash`, which is computed after them and so is rejected here. A scheme that signs a timestamp or a nonce has it this way |
| `signed_header_prefix` | The lowercase name prefix of the headers `signature.headers_hash` covers. Unset covers none, so the hash is of the empty string |
| `place` | `basic` (`Basic base64(<key_id>:<digest>)`) or `digest` (the encoded digest alone, after `prefix`) |
| `header` | The header the digest goes in. `authorization` unless set |
| `prefix` | Text in front of the digest, under `place: digest` and no other placement |

The facts a `canonical` or `headers` template may read, all of them the built
request's values:

| Fact | Value |
| --- | --- |
| `signature.date` | The request's instant in RFC 2822, with a `-0000` zone |
| `signature.timestamp`, `signature.timestamp_ms` | The same instant in Unix seconds and milliseconds |
| `signature.nonce` | A fresh nonce per request, a UUIDv4 in hex |
| `signature.method` | The method, uppercase |
| `signature.host` | The host, lowercase, with the port when the URL states one |
| `signature.path` | The path |
| `signature.query` | The query pairs percent-encoded to the RFC 3986 unreserved set, then sorted and `&`-joined |
| `signature.body_hash` | The body's digest as lowercase hex. The empty string's when there is no body |
| `signature.headers_hash` | The digest of the signed headers as lowercase hex (each lowercase name then its trimmed value, in name order, NUL-separated) |
| `signature.key_id` | The instance's `key_id`, the public half naming the key |

Duo's Admin API on the scheme Duo documents, which is what the shipped `duo`
profile has:

```yaml
# profile
auth:
  accepts: [signature]
  signature:
    preset: duo_v5
```

Duo's legacy scheme, for a tenant with endpoints that still verify it. The
selection is on the INSTANCE, because a shipped profile is shared by every
instance of it and the version a tenant verifies is the tenant's:

```yaml
# instance
auth:
  mode: signature
  key_id: DIXXXXXXXXXXXXXXXXXX
  secret_key: "vault:<mount>/data/<path>:<key>"
  signature_preset: duo_v2
```

The typed `sources.duo` block spells the same choice `signature_version: v2`,
per connection, so one deployment can poll a tenant on each scheme.

Version 2 keys its HMAC with SHA-1, which is kept out of a security purpose
everywhere else in the platform, so selecting it is a deliberate exemption:
every connection that binds on it logs a warning at startup naming itself,
however the version was chosen. Duo's version 2 signs a POST's BODY
parameters where this grammar signs the query, which nothing in the grammar can
say, so `duo_v2` paired with a unit that POSTs is rejected at load rather than
signing every request over a string the provider will not recompute.

Written out in full, `duo_v5` is:

```yaml
auth:
  accepts: [signature]
  signature:
    digest: sha512
    keying: hmac
    canonical:
      - "{{ signature.date }}"
      - "{{ signature.method }}"
      - "{{ signature.host }}"
      - "{{ signature.path }}"
      - "{{ signature.query }}"
      - "{{ signature.body_hash }}"
      - "{{ signature.headers_hash }}"
    headers:
      date: "{{ signature.date }}"
    signed_header_prefix: "x-duo-"
    place: basic
```

A scheme that hashes its key rather than keying an HMAC with it, signs a nonce
and a millisecond timestamp, and has the digest bare -- Palo Alto Cortex
XDR's advanced key. One canonical line, because a template concatenates:

```yaml
auth:
  accepts: [signature]
  signature:
    digest: sha256
    keying: prefix
    canonical:
      - "{{ signature.nonce }}{{ signature.timestamp_ms }}"
    headers:
      x-xdr-nonce: "{{ signature.nonce }}"
      x-xdr-timestamp: "{{ signature.timestamp_ms }}"
      x-xdr-auth-id: "{{ signature.key_id }}"
    place: digest
```

Rejected at load, each naming the field it sits on:

- a `preset` beside any other key of the block, because which half won would
  decide what goes on the wire
- no `signature` block on a profile that accepts the mode, whatever preset an instance names
- a block with no `canonical` and no `preset`
- a `canonical` or `headers` template that doesn't compile, or that reads any
  name but `signature` (`vars`, `unit`, `window`, `page`, `key`, `item`,
  `checkpoint`, `auth`, `base_url`, `body`, `headers`, `ids`)
- a `headers` key or a `header` that is not a header name
- a `prefix` under `place: basic`, where the value has its prefix, or one
  carrying what no header value may have
- a `signed_header_prefix` that is not lowercase, because it is matched against
  lowercased names
- an instance with no `secret_key`, or with no `key_id` under `place: basic`,
  where the key id is the credential's user name
- a `signature_preset` on an instance with a mode other than `signature`

### What a signature may be about

A canonical string is COMPUTED per request, which is what makes signing a separate
mode: a value composed once per instance can't have the request's date,
method, path and body. What varies per request is therefore held to the
request: the `canonical` and `headers` templates read `signature.*` and the
grammar rejects them every other name, so no unit's `vars` or narrowing can
decide what another unit's request signs.

Nothing else about the mode varies at all. The digest, the keying, the
encoding, the placement, the header and the prefix are the profile's and are
not templates. The key id and the secret are the instance's and are read as
they were configured. So a per-unit value can reach neither the key nor where
the digest is written -- the two decisions that would otherwise let one unit
authenticate as another.

### What the token endpoint and the claims may read

A credential is minted once per instance, and once per scope a unit names, so
`token_url`, `gce_metadata.url`, `session_login.url` and its `body`, and every
`jwt_bearer` or `client_assertion` claim render against the INSTANCE's context
-- not per unit and not per request. They may read `vars`,
`base_url` and the `auth.*` the authenticator exposes. One that reads `unit`,
`window`, `page`, `key`, `item` or `checkpoint`, or that renders differently
under a unit's `vars` or `base_url`, is rejected when the instance binds: a claim deciding
the identity the token acts as (a domain-wide-delegation `sub`) must not be able
to vary by unit.

`sigv4`'s `service` and `region` are the exception, and render
per request by design. `signature`'s templates render per request as well, and are
held to the request's facts instead ([What a signature may be
about](#what-a-signature-may-be-about)).

### Endpoint rules the modes are held to

- `early_refresh_secs` is capped at half the token's lifetime. A margin at or
  over the lifetime is logged. One between half and full is capped silently.
- `token_url` must be an https URL or a loopback address, because the client
  secret is a field of the form that is posted. A self-hosted deployment reached
  over plain http stops fetching, which is deliberate. `session_login.url` is
  held to the same rule, for the same reason: it posts the password.
- Under auth mode `none` in production (`APP_ENV=production`), every base and
  endpoint URL is held to the same rule: https, or plain http on a loopback
  address. The rows are the payload there. `allow_insecure_transport: true` on
  the instance opts it out, for traffic a service mesh already encrypts.
  Development allows plain http.
- `gce_metadata.url` is exempt from that rule -- every cloud serves its metadata
  over plaintext -- and is held to its host instead: a loopback or link-local
  address, or a documented metadata host name.

## Retry, errors and quota

The `retry`, `error` and `quota` blocks of a profile:

| Field | Meaning |
| --- | --- |
| `retry.max_retries` | Attempts after the first |
| `retry.min_backoff_ms`, `retry.max_backoff_ms` | First backoff and the ceiling |
| `retry.retry_on` | Statuses that are retried: a code, or a class such as `5xx` |
| `retry.never_retry` | Statuses never retried whatever `retry_on` says (every shipped profile lists 401 and 403) |
| `retry.retry_after_header` | Honour `Retry-After` on a retried response |
| `retry.retry_non_idempotent` | Retry POST as well as GET. Off by default, set where every POST of the profile is safe to repeat: a read, or an idempotent write such as a Pub/Sub acknowledgement or the M365 subscription start |
| `retry.throttle_when` | How to spot a "slow down" answer when the status doesn't say so (`status` and `body_contains`, as AWS answers 400 with a `ThrottlingException` body): retried whatever `retry_on` lists, and counted `throttle` rather than a client error. A status in `never_retry` is never one |
| `error.at` | JSON pointer to the error text in a non-2xx body. The whole body is used when unset |
| `quota.headers` | Gauge-name suffix -> response header, surfaced as `dfe_fetcher_api_quota_<suffix>` labelled by source |

A final retry failure fails the unit. It keeps its position while the source's other units read on. A status listed in an endpoint's `ignore_status` is neither retried nor counted as an API error.

## Window

The `window` block of a profile, and the one key a unit overrides:

| Field | Meaning |
| --- | --- |
| `window.format` | How `window.start` and `window.end` render: `rfc3339_secs`, `rfc3339_millis`, `epoch_secs`, `epoch_millis` or `strftime:<pattern>` |
| `window.step` | Split the window into steps of at most this length (`<n>s\|m\|h\|d`), one page sequence each |
| `window.lookback` | Window of a tick run with none. The scheduler always passes one, from the stored cursor or `cursor.default_window_hours` back, so a scheduled tick never reads this |
| `window.delay` | How long before now every window ends (`<n>s\|m\|h\|d`). Set it to the provider's publication delay. Duo's is `2m` |
| `window.overlap` | How far back from the scheduler's window start each tick reads again (`<n>s\|m\|h\|d`). A record the provider makes visible later than `delay` plus `overlap` after its timestamp can be missed, and rows read twice are delivered twice. s4hana's is `5m` |
| `window.retention` | How far back the provider still serves records (`<n>s\|m\|h\|d`), over a minute longer than `delay` and `overlap` together. Set it where the provider rejects an older start and nowhere else. A unit further behind starts a minute inside it, unless its templates read no `window`. M365's is `168h` |
| `endpoints[].window.format` | A unit's rendering when its API differs from the profile's |

Use `overlap` where the consumer takes at-least-once delivery. The driver widens the window once, before any split under a page ceiling, so the halves tile the widened window. A manifest with `resume` lists from its checkpoint and the overlap reaches it only before its first commit. A tick with no scheduler window reads its `lookback` and no more.

Each unit has a separate position. A unit behind its `retention` logs one `Records skipped` warning when it next reads and records the gap in `dfe_fetcher_window_expired_seconds{source,unit}`.

A unit with templates that read no `window` runs once per tick, whatever the
step. A typed epoch number comes from the [CEL](https://cel.dev/) ([spec](https://github.com/cel-expr/cel-spec/blob/master/doc/langdef.md)) cast: `"{{ int(window.start) }}"`
renders a JSON number.

## Endpoints

Each entry of `endpoints` is one unit of the source. `defaults` has the
same keys (except `unit`, `shape`, `base_url`, `allow_hosts`, `auth`, `window`,
`vars`, `row_key`, `fail_when`, `add_fields`, `fold`, `lister`, `ignore_status`,
`escape_path_case`, `timeout_secs`) and
every endpoint inherits them unless it sets them. A `defaults.body` reaches
POST endpoints and no others, and an endpoint's `prelude: []` or `construct: {}`
opts out of the defaults'.

<details><summary>The keys of an endpoint</summary>

| Field | Meaning |
| --- | --- |
| `unit` | Unit name: the `_source_fetcher` suffix, the dump `store` suffix, the topic suffix |
| `shape` | Overrides the profile's `shape` for this unit |
| `base_url` | This unit's base URL template when its host differs from the profile's |
| `allow_hosts` | Origins this unit's rendered URLs may name on top of the profile's `allow_hosts`, which it widens rather than replaces. Held to the same rules |
| `auth.scope` | The scope (OAuth2) or `scope` claim (JWT bearer) this unit's token is minted for |
| `window.format` | This unit's window rendering |
| `vars` | Values this unit's templates read as `vars.*`, over the instance's and under the instance's `units.<name>.vars` |
| `method` | `GET` or `POST`. The defaults' when unset, else GET |
| `path` | Path template appended to `base_url`. `{{ unit.name }}` lets one default path serve many units |
| `query`, `headers` | Templates. An empty query rendering is omitted |
| `body` | JSON body for POST. String leaves are templates, a leaf that is one expression keeps its type, a member that renders `null` is left out |
| `rows` | Row framing ([Rows](#rows)) |
| `row_key` | JSON pointer to the row's identity, for the oversize stub and logs |
| `paginate` | Pagination ([Pagination](#pagination)) |
| `fail_when` | CEL over a 2xx body. True fails the unit with the text at `error.at` |
| `max_pages` | Page ceiling per key per window step (default 50). On a queue unit it's the pulls per tick. A unit that reads the window, a dump and a lister fail when pages remain past it: nothing is committed past rows never read (a windowed unit is read again in narrower halves). A lookup unit, or a manifest without `resume`, that reads no window fails once the rest is read. A queue unit just stops pulling until the next tick. Any other unit that reads no window is cut short with a warning |
| `rate` | The provider's rate limit for this unit's requests (`requests_per_sec`, a fraction for a limit slower than one a second), held to across its pages, window steps and ticks. The defaults' when unset, one pace for all the units that take it, and unpaced when neither sets one |
| `timeout_secs` | Total bound on one request of this endpoint, its body included. Rejected on a unit with a streaming decoder: a streamed store takes as long as it takes and the client's idle read timeout bounds each read instead |
| `max_page_bytes` | Bytes a page-bounded decoder may buffer (default 16 MiB). A lookup or manifest unit's listing page is read whole under it whatever its decoder, because its body would sit unread while the items are fetched |
| `add_fields` | Fields added to every row: a template, or a JSON object or array with templates as its string leaves. One that reads `key` renders per key of the unit's keyset |
| `fold` | A folding row builder: the rows of one key become the one row it builds |
| `lister` | A listing protocol standing in for the page fetch |
| `construct` | How the unit's requests are multiplied ([Constructs and prelude](#constructs-and-prelude)) |
| `prelude` | Requests sent once per tick before the first page |
| `ignore_status` | Non-2xx statuses answered as an empty page instead of a failure |
| `escape_path_case` | Write each capital a template renders into `path` or a manifest's `item_request.path` as `!` and the small letter, as a Go module proxy takes it |

</details>

## Rows

The `rows` block of an endpoint, a lookup or a manifest:

| Field | Meaning |
| --- | --- |
| `rows.decoder` | The framing: `json_array`, `ndjson`, `json_at`, `document`, `json`, `lines`, `csv`, `xml`. `json_at`, `document`, `json` and `csv` read the whole page into memory, bounded by `max_page_bytes`. The others stream, except on a lookup or manifest unit's listing |
| `rows.at` | JSON pointer to the row array (for `json_at`). A pointer that leads nowhere fails the unit with a decode error and the checkpoint doesn't move, unless `rows.when_absent` is `empty`. `null` there is an empty page |
| `rows.when_absent` | What an `at` pointer that leads nowhere means (for `json_at`): `fail` (default) or `empty`, an empty page. Set `empty` where the provider documents omitting the key, nowhere else, when there is nothing to list: shipped for `google_workspace`, `gcp` (`entries`, `scc`) and `gcp_pubsub` |
| `rows.gzip` | The body is a gzip member sequence to inflate before framing (a `Content-Encoding: gzip` response is inflated by the client regardless) |
| `rows.header` | The first CSV record names the columns (default `true`) |
| `rows.xml` | Settings for the `xml` decoder, every key optional ([below](#xml-rows)) |
| `rows.quoted` | Each framed row is a JSON string holding the row. It is unquoted first |
| `rows.builder` | A row builder applied to each framed row: `columnar_table`, `cloudwatch_logs`, `cloudwatch_metrics`, `wrap_non_object`, `pubsub_message`, `cloudtrail_event`, `config_rule`, `config_evaluation`, `event_time`. The folding builder `go_module_aggregate` is set under `fold`, never here |
| `rows.content` | `json` (the default), `json_verbatim` or `binary`, a template rendered once when the unit binds ([below](#row-content)) |

### Row content

- `json_verbatim` turns off the `unwrap_nested_json` pass for the unit, for a reader that wants JSON held in a string left as text. A `builder` still runs first: aws `cloudtrail` lands the event taken out of `CloudTrailEvent`. These use it: aws `cloudtrail`, `guardduty` and `config`, azure `activity_log`, `defender`, `entra_provisioning` and `log_analytics`, the gcp audit units and `cloud_logging`, `gcp_pubsub`, the `object_store` JSON units, `okta` and the `m365` audit units.
- `binary` emits a row verbatim, never filtered, routed or unwrapped. A row that is JSON is still stamped, or rejected, as any other is. A dump unit can't be binary. aws `cloudwatch_metrics` emits OTLP this way when a var asks for it.

### XML rows

Every key has a default.

| `rows.xml` key | Meaning |
| --- | --- |
| `record` | `auto` (the children of the first element down the document that repeats a child name, else the whole document) or a slash path of local names such as `/feed/entry` |
| `arrays` | `always` (every child is an array, the default) or `auto` |
| `namespaces` | `strip` (default), `keep` or `expand` |
| `dialects` | `auto` (the default) unwraps a SOAP 1.1 or 1.2 envelope and a Fault fails the unit as `soap_fault`. `off` reads it as plain XML |
| `limits.max_depth` | Element nesting cap (default 64, 0 is rejected) |

The block is grippo's XML reader config, which dfe-receiver also takes for `/ingest`. Its other keys (`single`, `carry`, `attr_prefix`, `text_key`, `trim_text`, `meta_key`, `envelopes` and the rest of `limits`) are read too.

A declared encoding such as ISO-8859-1 is decoded to UTF-8. These fail the unit: a DOCTYPE, an unknown encoding, a record past `max_page_bytes` (or a lower `limits.max_record_bytes`) and a document that ends inside an element.

## Pagination

The `paginate` block of an endpoint or a lookup:

| Field | Meaning |
| --- | --- |
| `paginate.strategy` | `none`, `link_header`, `cursor`, `page_number`, `offset`, `request_path` |
| `paginate.from` | Where the token or URL comes from: `body:/pointer` or `header:Name` |
| `paginate.into` | Where the token goes on the next request: `query:name`, `body:/pointer`, `body_replace:/pointer` (the next body is the token and nothing else) or `path` |
| `paginate.stop_when` | CEL over `body` and `headers`. True stops after this page |
| `paginate.total_pages_at` | JSON pointer to the total page count (`page_number`) |
| `paginate.total_at` | JSON pointer to the total row count (`offset`) |
| `paginate.page_size` | Rows per page (`offset`). A shorter page is the last. Optional when `total_at` is set |
| `paginate.param` | Query parameter carrying the page number or offset |
| `paginate.start` | First page number or first offset |
| `paginate.base` | Base URL a relative `request_path` value is resolved against. Without one it resolves against the page's URL |

A cursor that is a list of scalars is sent comma-joined. An empty list, null
or a list of objects ends the sequence.

## Constructs and prelude

A unit takes at most one of `lookup`, `manifest` and `queue`. `keyset` can sit
beside a lookup or a manifest, never a queue: a queue is one subscription, so
each subscription is a separate unit. A secondary request (a keyset request, a lookup batch, a
manifest item, a prelude step) is a `LookupRequest`: `method` (unset takes the
construct's default: POST for a lookup batch, a keyset request and a prelude
step, GET for a manifest item), `path` (appended to `base_url`, or a whole URL
when it renders one, with its host held to the rule under
[Templates](#templates)), `query`, `headers`, `body`, `ignore_status` and `timeout_secs` (a total bound, for a request that reads its rows whole and no other).

| Construct | Fields | Context |
| --- | --- | --- |
| `construct.keyset` | `from` (a template rendering the list of keys) or `request` plus `keys_at` (the keys come from one request the unit sends first). Exactly one. One page sequence per key | `{{ key }}` in the unit's templates and `add_fields` |
| `construct.lookup` | `id_at` (pointer into each first-stage row to its id. Unset when the row is the id), `batch` (default 1000), `request`, `rows`, `paginate`, `max_pages`, `skip_refused`. A second request per batch of ids ([below](#lookup-units)) | `{{ ids }}` in the batch request |
| `construct.manifest` | `item_request`, `rows`, `key` and `position` (templates of the item's identity and RFC 3339 position, set together), `resume`, `max_items` (items per key per tick), `add_fields` (rendered per item). The pages' rows are pointers and the unit's rows are what each item answers ([below](#manifest-units)) | `{{ item }}` in the item request and fields |
| `construct.queue` | `ack_at` (pointer into each framed row to its ack id), `ack_request` (POST by default), `ack_batch` (ids per acknowledgement). The ack request is sent for each batch of ids the driver hands back after the batch is delivered | `{{ ids }}` in the ack request |
| `prelude` | A list of `LookupRequest`s sent once per tick before the unit's first page, rendered from the unit's vars alone (never the window, a key or an item) | -- |

### Lookup units

- A batch with pages past `max_pages` fails a dump unit at once, and a unit that reads no window once the other batches are read. A unit that reads a window is first read again in halves, and fails if it can't be halved further. Without `resume`, a unit other than a dump whose first-stage request reads no window isn't halved for that request's ceiling: it fails once the listed batches are read.
- `skip_refused` is the one answer passed over, as for an item deleted since the listing: `status`, `body_contains` (the provider's error code) and `name` (what the log calls the item, such as `"{{ ids[0].name }}"`). Each is counted in `dfe_fetcher_lookups_refused_total`. It needs a `batch` of 1 and a unit that reads no window and is no dump. The unit still fails when every batch is passed over.
- The `config_evaluation` builder needs a `batch` of 1 too.
- A lookup with a request that reads `key` flushes its ids before the next key.

### Manifest units

`key` and `position` give every row an item checkpoint mark. `resume` lists only the items after `checkpoint.position` and `checkpoint.key`, which the listing request reads. It needs `key` and `position`, no `keyset` and a unit that is no dump. A lister's `key` and `position` take no `keyset` either, and its `max_items` needs them.

What happens at `max_items` depends on the unit:

- A lister with `key` and `position`, or a manifest with `resume`, ends its tick at the cap and lists the rest on the next one from its committed item checkpoint. The unit's window stays where it was, so a lost checkpoint repeats items and skips none. The listing must answer oldest first by `position`, then `key`: the checkpoint keeps the greatest pair, so a newest-first listing cut at the cap skips the rest.
- A dump fails. Any other unit that reads the window is read again in halves and fails if it can't be halved further.
- Any other unit that reads no window stops paging at the cap. It logs a warning with the count of items left on that page and the first 20 ids, and adds the count to `dfe_fetcher_manifest_items_skipped_total`. Later pages aren't counted.

## Probe

`probe` names the API's cheapest authenticated call: `method`, `path`,
`query` and an optional `fail_when` (CEL over the 2xx body, for an API that
answers a bad credential inside a 200). Without a probe the health check
resolves the credential and, for a minting mode, exchanges it for a token.

The health check runs from the tests, never from a deployed fetcher: the
`<source>_health_check` live tests in
`crates/fetcher/tests/e2e/smoke_remote.rs` call it, for the sources that have one. `/readyz` answers from
startup, memory pressure and the health of the fetcher's own components, so a
running fetcher shows a bad credential first as the `unit tick failed` warning and `dfe_fetcher_api_errors_total`.

## Templates

Templates are `{{ cel }}` expressions over:

| Name | Available |
| --- | --- |
| `vars.*` | The profile's defaults, overlaid by the instance's `vars`, the endpoint's `vars`, then the instance's `units.<name>.vars` |
| `base_url` | The rendered base URL. The instance's in a `token_url` template, the unit's everywhere else |
| `window.start`, `window.end` | The step's bounds, rendered per `window.format`. `int(...)` gives a number |
| `unit.name` | The unit's name |
| `key` | The current keyset key |
| `item` | The current manifest item |
| `checkpoint` | On a manifest with `resume`: `position` and `key` of the last item committed, empty before the first |
| `ids` | The current lookup or ack batch, a typed list |
| `auth.*` | What the mode exposes: `client_email`, `token_uri`, `token_url` for a JWT bearer, plus the token-response fields listed under `expose` |

A body leaf that is exactly one expression keeps its JSON type. A mixed leaf
is a string.

A rendered path that is a whole URL replaces `base_url`, and its host is checked
before the request is signed. It must be the host of the unit's `base_url`,
of the instance's, of an `auth.*` field the mode exposes (a token exchange
naming the org's host, as Salesforce does), or of an `allow_hosts` entry.
Any other host fails the unit with a source error naming that host, so a value
the provider chose (a manifest item's field or a key read out of a response)
can't send the credential somewhere else, in the clear or at all. The same
check covers the URL a `link_header`, a `cursor` with `into: path` or a
`request_path` pager hands back.

## Instance

An instance (`sources.rest.<id>`, or a typed block mapped at load) has:

| Field | Meaning |
| --- | --- |
| `enabled` | Whether the instance runs |
| `profile` | A shipped profile by name, or the profile itself inline |
| `interval_secs` | Fetch interval. The scheduler default when unset |
| `topic` | Topic base. Dump units land on `<topic>-<unit>` |
| `topic_per_dump_unit` | `true` by default. `false` lands dump units on `<topic>`, with the incremental units |
| `filter` | CEL keep-filter over each row, hot-reloaded |
| `autoparse` | Off by default. Parses each `lines` or `ndjson` row a format detects into its fields ([Autoparse](#autoparse)) |
| `auth` | The mode and its credentials (below) |
| `vars` | Values the profile's templates read as `vars.*` |
| `units` | Per-unit narrowing, keyed by unit name (below) |
| `window` | `delay` and `overlap` for this instance, over the profile's. How long a system takes to make a record visible is a property of the system, so the instance sets it |
| `accumulate` | Batch bounds for this instance. The deployment's when the block is unset. A key left out of a set block takes the built-in default |
| `allow_insecure_transport` | `false` by default. Lets an instance under auth mode `none` reach a plain `http://` URL off loopback when `APP_ENV` is `production`, which is otherwise rejected at bind |

Every secret in `auth` is a credential spec (`vault:<mount>/data/<path>:<key>`,
`env:VAR`, or a literal) resolved when first used:

| Mode | Instance fields |
| --- | --- |
| `bearer` | `token` |
| `api_key` | `key` |
| `basic` | `username`, `password` |
| `oauth2_client_credentials` | `client_id` (the literal id), then exactly one of `client_secret` or `private_key` (a bare RSA PEM signing a client assertion, where the profile declares one), optional `private_key_id` (the `kid` naming that key, not a secret) and optional `scope` overriding the profile's |
| `signature` | `key_id` (the public half naming the key, also accepted as `integration_key`, Duo's name for it), `secret_key`, optional `signature_preset` in place of the profile's scheme ([Signing a request](#signing-a-request)) |
| `jwt_bearer` | exactly one of `service_account_key` (a Google-style key JSON as a spec), `service_account_key_file` (a spec resolving to the path of such a file), `private_key` (a bare RSA PEM for an API with its issuer and audience in `vars`) |
| `gce_metadata`, `none` | nothing |
| `sigv4` | `access_key_id` and `secret_access_key`, or `credentials_json` alone (a document carrying both, in either the snake_case or the AWS `AccessKeyId` / `SecretAccessKey` spelling), and optional `assume_role_arn`, a role the key assumes, its session signing every request |
| `credentials` | `credentials`, a spec per name the profile's placements read ([More than one credential on a request](#more-than-one-credential-on-a-request)) |
| `session_login` | `username`, `password` ([Logging in for a session token](#logging-in-for-a-session-token)) |

`vault:`, `bao:`, `openbao:`, `env:` and `file:` resolve, and the prefix is
matched exactly: an `aws:` spec, which needs a secrets feature the fetcher does
not build, or a near miss such as `Vault:`, is rejected at load naming the field
and the prefix rather than reaching the provider as literal text. scalo's
`check_spec` words the refusal.

`units.<name>` narrows one unit: `enabled`, `endpoint` (instantiate a
profile endpoint under this name with these overrides, so one endpoint serves
many buckets or subscriptions, tagged `<connection>.<name>`), `topic` (in
place of the instance's), `query` and `headers` (merged over the endpoint's),
`vars` (over the instance's for this unit).

## Autoparse

`autoparse` is a block on a `sources.rest` or `sources.file` instance. With `enabled: true` each line goes through grippo's format detection, and a line a format takes lands as the JSON of its fields in place of the row it would have been. A line no format takes lands exactly as it does with autoparse off.

| Field | Meaning |
| --- | --- |
| `enabled` | `false` by default |
| `candidates` | The formats to detect, by name. Unset detects `syslog`, `cef`, `leef` and `xml` on a plain-text line and `gelf` on an NDJSON line. A set list applies to both. With `enabled: true`, an empty list or a name this build lacks fails the load |

- It runs on a REST unit's `lines` and `ndjson` rows, a file tail's lines and an NDJSON dump's lines.
- It never runs on a unit's listing pages when the unit has a `lookup` or `manifest` (those rows are ids or items), on a `queue` message (it holds the ack id) or on a `quoted` row.
- A JSON line under a text decoder stays `{"line": ...}` unless it's GELF and `candidates` names `gelf`.
- A syslog line carrying CEF is reported as `syslog`, with the CEF fields nested under `cef`.
- The plan is built once per source when its config loads or reloads.
- `dfe_fetcher_autoparse_hits_total{source,format}` and `dfe_fetcher_autoparse_misses_total{source}` count the lines. The format is a metric label, never a row field.

`autowash` reads as `autoparse` in a config file, for Leeloo (The Fifth Element). A block setting both fails to load, and an environment override is spelt `AUTOPARSE`.

## Validation

The load names the first of these by its field path and counts the rest:

- a mode the profile doesn't accept, or a missing credential field for the mode
- a `units.<name>` the profile has no unit for (the error names the units it declares), or one that instantiates an endpoint under a name the profile declares
- an empty `topic`
- a filter or template that doesn't compile
- a `base_url` that is a literal
- an `allow_hosts` entry that is a literal or a wildcard
- a pointer that doesn't start with `/` (an empty `session_login.token_at` reads the whole body)
- an `offset` pager without `page_size` or `total_at`
- a keyset with both or neither of `from` and `request`
- `key` in `add_fields` without a keyset
- a queue unit that declares a lookup, a manifest or a keyset
- a `body` on a GET endpoint or a GET secondary request
- an `expose` entry naming a credential
- a malformed or unmatched credential placement ([More than one credential on a request](#more-than-one-credential-on-a-request))

A value that fails when it is rendered, such as an `allow_hosts` entry that renders something other than an absolute URL, means the source can't be built. At startup that stops the process. On a reload that source keeps its previous state and the others take their changes.

<!-- Project:   dfe-fetcher                         -->
<!-- File:      docs/cloud-setup/gcp-pubsub.md        -->
<!-- Purpose:   GCP Pub/Sub pull cloud admin setup guide -->
<!-- Language:  Markdown                              -->
<!--                                                  -->
<!-- License:   BUSL-1.1                          -->
<!-- Copyright: (c) 2026 HYPERI PTY LIMITED           -->

# GCP Pub/Sub Setup for dfe-fetcher

What a GCP administrator needs to configure so dfe-fetcher can pull audit and
log entries delivered through a Cloud Logging sink into a Pub/Sub topic.

## Overview

dfe-fetcher consumes Pub/Sub via **REST synchronous pull**. For each configured subscription it calls `POST /v1/projects/<project>/subscriptions/<sub>:pull` once per tick. It acknowledges messages only after delivering them, 500 ids a request, with `POST /v1/projects/<project>/subscriptions/<sub>:acknowledge`, and the broker redelivers the rest. A record the transport can never take is [dead-lettered or dropped](../delivery.md) and acknowledged.

Each message's base64 `data` field is decoded. A JSON object (typical for Cloud Logging sink payloads, where `data` is a base64-encoded `LogEntry`) is emitted as itself, any other JSON value as `{"payload": <value>}`, and text that is not JSON as `{"data": "..."}`. The Pub/Sub envelope (the subscription's full `projects/<p>/subscriptions/<s>` path, message ID, publish time, attributes, ordering key) is attached under `_dfe_fetcher_pubsub` on every record. Each subscription produces records tagged `gcp_pubsub.<subscription-id>`. A field inside the message with JSON text in it lands as that text whatever `unwrap_nested_json` says.

The source is the shipped `gcp_pubsub` profile (`crates/fetcher/profiles/gcp_pubsub.yaml`) on the framework's queue unit kind. The `sources.gcp_pubsub` block below maps onto an instance of it at load, one unit per subscription. A pull that keeps failing fails that subscription's tick and the others still run. A rejected token exchange fails the tick before any pull.

Authentication is a GCP **service account** (a JSON key file, or the key
resolved from a secrets manager), signing an RS256 JWT exchanged for an access
token with the read-side scope, or - with no key configured - the workload's
token from the GCE metadata server:

- `https://www.googleapis.com/auth/pubsub`

The tenant side owns the delivery pipeline: a Cloud Logging **log sink** routes
matching entries to a Pub/Sub **topic**, a **pull subscription** sits on that
topic, and the fetcher's service account holds `roles/pubsub.subscriber` on that
subscription. dfe-fetcher pulls and acknowledges, nothing more. It never publishes or
administers Pub/Sub.

## Prerequisites

- A GCP project to hold the topic, subscription, and log sink. A separate project
  can hold the fetcher service account if you prefer.
- `gcloud` CLI authenticated with at least `roles/pubsub.editor` and
  `roles/logging.configWriter` (or Owner) on the destination project.
- Owner (or equivalent) on the destination project to bind the sink writer
  identity to the topic.

## Required Permissions

| Service | Object/Endpoint/Scope | IAM role or grant | Notes |
| --- | --- | --- | --- |
| Cloud Logging sink | `pubsub.googleapis.com/projects/<p>/topics/<t>` | `roles/logging.configWriter` (operator, to create the sink) | gcloud doesn't auto-grant the publish role |
| Sink writer identity | the sink's `writerIdentity` SA | `roles/pubsub.publisher` on the topic | Without this, no messages are routed |
| Fetcher service account | `.../subscriptions/<sub>:pull` and `:acknowledge`, scope `https://www.googleapis.com/auth/pubsub` | `roles/pubsub.subscriber` on the subscription | Subscription-scoped (least privilege) |

The fetcher's access is **read-side only** - pull and acknowledge. It can't
publish or change subscription configuration.

## Source-Side Setup

### 1. Create the Pub/Sub topic

```bash
gcloud pubsub topics create dfe-audit-logs \
  --project=your-project-id
```

### 2. Create the Cloud Logging sink to the topic

The Pub/Sub destination path format is
`pubsub.googleapis.com/projects/<project>/topics/<topic>`. Use `--log-filter` to
scope what is routed (Logging query language). For Cloud Audit Logs:

```bash
gcloud logging sinks create dfe-audit-sink \
  pubsub.googleapis.com/projects/your-project-id/topics/dfe-audit-logs \
  --log-filter='logName:"cloudaudit.googleapis.com"' \
  --project=your-project-id
```

An omitted `--log-filter` routes ALL log entries - usually far more than wanted.
Other useful filters: `severity>=WARNING`,
`logName:"cloudaudit.googleapis.com" OR logName:"iam.googleapis.com"`.

### 3. Create a pull subscription on the topic

```bash
gcloud pubsub subscriptions create dfe-audit-fetcher \
  --topic=dfe-audit-logs \
  --ack-deadline=60 \
  --message-retention-duration=7d \
  --project=your-project-id
```

Subscriptions are pull by default (no push config set), which is what
dfe-fetcher expects.

Create it before the sink can publish: a subscription receives only what is
published after it exists.

### 4. Grant the sink writer identity publish rights on the topic

Creating a sink via gcloud doesn't authorise the destination - you must do it
manually. Read the sink's writer identity, then bind `roles/pubsub.publisher` on
the topic:

```bash
WRITER=$(gcloud logging sinks describe dfe-audit-sink \
  --project=your-project-id \
  --format='value(writerIdentity)')

gcloud pubsub topics add-iam-policy-binding dfe-audit-logs \
  --member="$WRITER" \
  --role="roles/pubsub.publisher" \
  --project=your-project-id
```

The writer identity looks like
`serviceAccount:service-<num>@gcp-sa-logging.iam.gserviceaccount.com`. Routing
of newly ingested entries begins as soon as this binding exists.

### 5. Create the fetcher service account and key

```bash
gcloud iam service-accounts create dfe-fetcher-pubsub \
  --display-name="dfe-fetcher Pub/Sub puller" \
  --project=your-project-id

gcloud iam service-accounts keys create pubsub-sa.json \
  --iam-account=dfe-fetcher-pubsub@your-project-id.iam.gserviceaccount.com
```

Store `pubsub-sa.json` securely. For GKE, prefer Workload Identity over a static
key.

### 6. Grant the fetcher SA subscriber rights on the subscription

Subscription-scoped grant (least privilege - the SA can read this one and no other
subscription):

```bash
gcloud pubsub subscriptions add-iam-policy-binding dfe-audit-fetcher \
  --member="serviceAccount:dfe-fetcher-pubsub@your-project-id.iam.gserviceaccount.com" \
  --role="roles/pubsub.subscriber" \
  --project=your-project-id
```

## dfe-fetcher Configuration

Each entry under `subscriptions` is one `project_id` + `subscription_id` pair. `max_messages` defaults to 1000 (the REST cap), and `return_immediately` defaults to `true` (single-shot per tick, fitting the polling model). The `subscription_id` is the short name, not the fully-qualified path. A repeated id, or the id `pull`, is rejected at load.

In the config file:

```yaml
sources:
  gcp_pubsub:
    enabled: true
    service_account_key: "/etc/gcp/pubsub-sa.json"
    # api_url_override: "https://pubsub.googleapis.com"   # default
    # token_url_override: ""                              # default: the key's own token_uri
    subscriptions:
      - project_id: "your-project-id"
        subscription_id: "dfe-audit-fetcher"
        max_messages: 1000          # default; REST cap is 1000
        return_immediately: true    # default; single-shot per tick
    topic: "gcp_pubsub"
    # filter: '_dfe_fetcher_pubsub.subscription.contains("audit")'   # hot-reloaded. A filtered record is gone, and so is one without the field
```

### Environment Variables

```bash
export DFE_FETCHER_SOURCES__GCP_PUBSUB__ENABLED="true"
export DFE_FETCHER_SOURCES__GCP_PUBSUB__SERVICE_ACCOUNT_KEY="/etc/gcp/pubsub-sa.json"
```

`service_account_key` takes the key JSON itself as well: a value that opens with `{` is the key, anything else the path of its file.

The `subscriptions` list is a structured array - set it in the config file (or a
vault-backed config), not via individual environment variables.

### Secrets Manager

Keep the SA key out of the config file with a vault spec:

```yaml
sources:
  gcp_pubsub:
    enabled: true
    credential_secret: "vault:kv/data/gcp-pubsub:sa_key"
    subscriptions:
      - project_id: "your-project-id"
        subscription_id: "dfe-audit-fetcher"
    topic: "gcp_pubsub"
```

`credential_secret` resolves to the full service account JSON key as a string.
Provide `credential_secret` or `service_account_key`. With neither, the
fetcher takes the workload's token from the GCE metadata server, which is the
path for a pod running under Workload Identity.

## Verification

The health check is the Pub/Sub-scoped token exchange (or the metadata
server's token), so a healthy result proves the credential, not the
subscription grant. The env-gated e2e tests in
[`crates/fetcher/tests/e2e/smoke_remote.rs`](../../crates/fetcher/tests/e2e/smoke_remote.rs)
exercise the live pull path. They are `#[ignore]`'d until the tenant side is provisioned, and read `GCP_PUBSUB_SA_KEY` (the key JSON or its path) or `GCP_PUBSUB_CREDENTIAL_SECRET`, plus `GCP_PUBSUB_PROJECT_ID` and `GCP_PUBSUB_SUBSCRIPTION_ID` for the pull, from the environment, with `.env-cloud` and then `.env` at the repo root loaded over it:

```bash
# Token exchange, then a real pull (an empty subscription is a valid pass):
cargo nextest run -p dfe-fetcher --test e2e --run-ignored only gcp_pubsub_
```

Common failures:

- `403` on `:pull` - the fetcher SA lacks `roles/pubsub.subscriber` on the
  subscription, or the scope/key is wrong.
- `404` on `:pull` - wrong `project_id`/`subscription_id`, or the subscription
  was never created.
- Pull succeeds but returns nothing - the sink writer identity was not granted
  `roles/pubsub.publisher` on the topic (step 4), the `--log-filter` matches no
  entries, or the window is quiet. Verify routing with the Cloud
  console's log-sink view.
- `service account key is not JSON` or ``service account key has no `private_key` `` - the key JSON is malformed or the wrong file.

## Cost

dfe-fetcher reads, and writes nothing back except Pub/Sub acknowledgements. Pub/Sub and log routing may
generate usage charges depending on message throughput and retention, so
there could be a cost at higher volumes. Keep the sink `--log-filter` tight
to limit what is routed. Confirm any cost implications against your GCP
agreement.

## References

- Route logs to supported destinations: <https://docs.cloud.google.com/logging/docs/export/configure_export_v2>
- View logs routed to Pub/Sub: <https://docs.cloud.google.com/logging/docs/export/pubsub>
- gcloud logging sinks create / CLI reference: <https://cloud.google.com/logging/docs/reference/tools/gcloud-logging>
- Create pull subscriptions: <https://docs.cloud.google.com/pubsub/docs/create-subscription>
- gcloud pubsub subscriptions create: <https://cloud.google.com/sdk/gcloud/reference/pubsub/subscriptions/create>
- Pub/Sub access control (roles): <https://docs.cloud.google.com/pubsub/docs/access-control>

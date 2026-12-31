<!-- Project:   dfe-fetcher                                        -->
<!-- File:      docs/reference/configuration.md                    -->
<!-- Purpose:   How the configuration loads, and what reloads      -->
<!-- Language:  Markdown                                           -->
<!--                                                               -->
<!-- License:   BUSL-1.1                                           -->
<!-- Copyright: (c) 2026 HYPERI PTY LIMITED                        -->

# Configuration cascade

Four layers merge, the first winning, and a reload runs the merge again.

```mermaid
---
config:
  theme: base
  look: neo
  fontFamily: Inter, -apple-system, Segoe UI, Roboto, Helvetica, Arial, sans-serif
  flowchart:
    curve: linear
    nodeSpacing: 40
    rankSpacing: 64
    padding: 18
    wrappingWidth: 280
    htmlLabels: true
  elk:
    preset: modelOrder
    nodePlacementStrategy: BRANDES_KOEPF
    nodePlacementAlignment: BALANCED
  themeVariables:
    fontSize: 15px
    lineColor: "#64748B"
    primaryTextColor: "#0F172A"
    nodeBorder: "#334155"
    clusterBorder: "#0072B2"
    edgeLabelBackground: "#FFFFFF"
  themeCSS: >-
    p{margin:0}
    .node[data-look] rect,.node[data-look] path,.node[data-look] polygon,.node[data-look] .outer-path{filter:drop-shadow(0 1px 2px rgba(15,23,42,.10)) drop-shadow(0 6px 14px rgba(15,23,42,.10))}
    .node rect{rx:10px;ry:10px}
    .cluster rect{rx:16px;ry:16px}
    .node .label div{min-width:150px}
    .node.decision .label div{min-width:0}
    .cluster[data-look] rect{filter:none}
    .nodeLabel{line-height:1.35}
    .nodeLabel b{font-weight:600;font-size:15px;letter-spacing:-0.01em}
    .nodeLabel span{font-size:12.5px;font-weight:400;color:#334155}
    .cluster-label span.nodeLabel{display:inline-block;background:#FFFFFF;color:#0B2A3F;border:1.5px solid #0072B2;border-radius:999px;padding:2px 12px;font-size:11.5px;font-weight:700;letter-spacing:.09em;text-transform:uppercase}
    .flowchart-link{stroke-width:1.75px}
    .labelBkg{background:transparent!important}
    span.edgeLabel{display:inline-block;background:#FFFFFF!important;color:#1E293B;border:1px solid #94A3B8;border-radius:999px;padding:2px 10px;font-size:12px;font-weight:500}
    span.edgeLabel p{background:transparent!important}
    span.edgeLabel:empty{display:none}
    .label-icon{width:20px;height:20px;vertical-align:-4px;margin-right:6px}
    .icon-shape path[stroke-width="0"][fill="none"]{fill:#FFFFFF;stroke:#FFFFFF;stroke-width:12px;stroke-linejoin:round}
    .icon-shape p{background:transparent!important;color:#0F172A}
    .ingest .label-icon{color:#0E8A7D}
    .xform .label-icon{color:#7B4FB0}
    .load .label-icon{color:#0072B2}
    .bus .label-icon{color:#A8517F}
    .store .label-icon{color:#00785A}
    .ui .label-icon{color:#D9480F}
    .ext .label-icon{color:#64748B}
---
flowchart TB
    accTitle: L4 Detail -- Configuration cascade
    accDescr: CLI flags, DFE_FETCHER environment variables, the config file and defaults merge, the first layer winning. The merged config is validated and becomes the running config. A reload goes back through the layers through the same merge.
    subgraph layers["Layers, first wins"]
        direction LR
        cli("<b>CLI flags</b><br/><span>highest</span>")
        env("<b>Env vars</b><br/><span>DFE_FETCHER_*</span>")
        file("<b>Config file</b><br/><span>--config or DFE_FETCHER_CONFIG</span>")
        defaults("<b>Defaults</b><br/><span>lowest</span>")
        cli ~~~ env ~~~ file ~~~ defaults
    end
    subgraph load["Load"]
        direction LR
        merge("<b>Merge</b>")
        validate("<b>Validate</b>")
        running("<b>Running config</b>")
        merge --> validate --> running
        running -.->|reload| merge
    end
    layers --> load
  class cli,env,file,defaults,merge,validate,running part
    %% merrow:begin
    classDef ingest fill:#FFFFFF,stroke:#0E8A7D,stroke-width:3px,color:#0F172A
    classDef xform fill:#FFFFFF,stroke:#7B4FB0,stroke-width:3px,color:#0F172A
    classDef load fill:#FFFFFF,stroke:#0072B2,stroke-width:3px,color:#0F172A
    classDef bus fill:#FFFFFF,stroke:#A8517F,stroke-width:3px,color:#0F172A
    classDef store fill:#FFFFFF,stroke:#00785A,stroke-width:3px,color:#0F172A
    classDef ui fill:#FFFFFF,stroke:#D9480F,stroke-width:3px,color:#0F172A
    classDef ext fill:#F4F6F8,stroke:#94A3B8,stroke-width:1.5px,stroke-dasharray:5 4,color:#0F172A
    classDef decision fill:#FFFFFF,stroke:#9A6700,stroke-width:3px,color:#0F172A
    classDef error fill:#FFFFFF,stroke:#C2410C,stroke-width:3px,color:#0F172A
    classDef control fill:#FFFFFF,stroke:#334155,stroke-width:3px,color:#0F172A
    classDef part fill:#FFFFFF,stroke:#94A3B8,stroke-width:1.5px,color:#0F172A
    style layers fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
    style load fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
    %% merrow:end
```

*Figure 1. L4 Detail -- Configuration cascade. The reload arrow fires on SIGHUP, a file change or every `config_reload_secs`.* Up: [L3 Components -- dfe-fetcher](../architecture.md).

The file is the one `--config` names, else the one `DFE_FETCHER_CONFIG` names. With neither, scalo's cascade stands in for the file: `.env` from the working directory, then `settings.<env>.yaml`, `settings.yaml` and `defaults.yaml` from the working directory, `./config/`, `/config/` and the user's config directory. A nested name reaches its key with either separator after the prefix (`DFE_FETCHER_SOURCES__AWS__REGION` and `DFE_FETCHER__SOURCES__AWS__REGION`), and an empty value counts as unset. The flat names `apply_flat_env` reads (`DFE_FETCHER_KAFKA_BROKERS` and the like) are applied last. The runtime's sections (`logger`, `metrics`, `memory`, `version_check`) come from the named file, or from scalo's cascade without one.

Validation binds every enabled profile, database and file instance. A bad field in one fails the load, which names the first by its path and counts the rest. A URL a profile's template renders is checked when the source starts. A key in a listed service's `config` map that the service doesn't read fails the load too. So does a literal in a `credential_secret` or `private_key_secret`. Both hold on a disabled source.

Outside the profile grammar, a key inside one of the fetcher's sections of the named file that neither the fetcher nor the scalo runtime reads fails the load, named by its dotted path. A top-level key that no section is called only logs a warning. Keys inside a section only scalo reads aren't checked. A nested environment variable (one with `__` between levels) that nothing reads logs a warning with its name. With no file named, an unread key logs a warning at any level. The `accumulate`, `self_regulation`, `rest_client`, `odbc` and `oversize` sections, each `sources.object_store` backend, bucket and prefix, and each `sources.rest`, `sources.db` and `sources.file` instance reject a key they don't know from any layer. That fails the load.

`kafka.tls` is stricter: a key or variable under it that nothing reads fails the load however it was set. A CA, client certificate or pin with `enabled` left out does too, unless `output.kafka` replaces `kafka`. An explicit `enabled: false` leaves TLS off and is allowed beside them.

## Credential specs

A source's credential fields, the identity fields of the typed blocks (tenant, account, client id and the like), `ingest.auth_token` and a container extractor's `env` values take a spec: `vault:<mount>/<path>:<key>` (or its `bao:` and `openbao:` spellings), `env:NAME`, `file:<path>` or a literal. `credential_secret` and `private_key_secret` reject a literal.

These are used as written: the Kafka SASL fields, a Pub/Sub subscription's `project_id` and `subscription_id`, an `endpoint_override`, an object store backend's `region`, everything in a service's `config` map plus the `vars` and `auth` identifiers (`client_id`, `username`, `key_id`, `private_key_id`, `scope`, `assume_role_arn`) under `sources.rest.<id>`.

An enabled source's identity fields resolve at startup. One that can't be resolved stops the process, and `config-check` reports it before a deploy. A provider secret resolves on first use and is held until its source is rebuilt or the process restarts. Rotating the secret alone triggers neither, so restart the fetcher.

The fetcher is built without the AWS Secrets Manager resolver. An `aws:` spec fails the load in an enabled source's credential fields, in a container extractor's `env` and in any `credential_secret` or `private_key_secret`, enabled or not. In an enabled source's identity field or `ingest.auth_token` it stops startup. On a reload the running sources are kept.

## Signed files

`signed_files` reads the numbered, signed files a dfe-receiver at a remote site writes, from the folder they're copied to. It's off by default. [signed-files.md](../signed-files.md) is the guide.

| Key | Default | What it does |
|---|---|---|
| `enabled` | `false` | reads the folder |
| `path` | required | the folder, never written to |
| `state_path` | `<cursor.directory>/signed-files` | what has been read, on a volume that outlives the pod. Set this or `cursor.directory`. Neither this nor `path` can hold the other |
| `settle_ms` | `3600000` | how long until a file counts as missing, above 0 |
| `quiet_ms` | `7200000` | how old a site's newest list can be, above 0 |
| `max_open_files` | `2` | files of one site read at once, 1 to 512. The volume of `state_path` needs room for a copy of that many files a site. Read-ahead takes `max_open_files` times 2 groups of about 1 MiB of memory a site, 4 MiB at the default. A group runs over by its last record, and the memory guard doesn't count these |
| `max_record_bytes` | `16777216` | largest record as a line of its file, 1024 to 1073741824 and never below the site's own |

Each entry of `sites` is a site's name (1 to 64 of `a-z`, `0-9` and `-`) with these keys:

| Key | What it does |
|---|---|
| `public_keys_file` | the file of the site's ML-DSA-87 public keys in PEM, 64 KiB at most, read again on each reload |
| `public_keys` | the keys themselves, one PEM text each. Set this or `public_keys_file`, not both |
| `writes` | a list of `org` and its `sources`, each org once |
| `closed_gaps` | missing files to stop reporting: `generation`, `first`, `last` and `why` |
| `accept_generation` | the new generation, after the site's sender was meant to start again |

Two sites can't hold the same public key. The generation is the UUID in the site's file names.

While it's enabled, the dead-letter queue has to keep a site's largest record whole or the load fails. That takes `dlq.enabled`, `dlq.file.enabled`, `dlq.file.durable` and any `dlq.mode` but `kafka_only`. Unset, `dlq.max_payload_bytes` then cuts nothing. A value under `max_record_bytes` and 137 more for the stamps, `16777353` at the default, is refused. So is a Kafka output whose producer `acks` is `0`.

The queue is built at start. A reload that turns `signed_files` on, or raises `max_record_bytes`, needs a restart where the queue can't keep the new largest record whole. That includes a start with `signed_files` off, `dlq.max_payload_bytes` unset and a Kafka copy in the queue.

## REST client TLS

`rest_client.tls` is scalo's client TLS section, read by the clients of every REST source and every credential exchange (the AWS `AssumeRole` call to STS included). The URL's host is the name checked, so `server_name` is rejected. A change needs a restart.

The default `profile` is `cnsa2`. While the client trusts only the stock OS roots and names no exception, it takes the `public-rest` exception (`signatures: public_pki`, `groups: x25519`), because public APIs serve RSA or P-256 chains and some offer only X25519 key exchange. A server that offers only P-256 key exchange needs your own exception with `signatures: public_pki` and `groups: [x25519, secp256r1]`. scalo logs the exception at startup. Neither `public-web` nor `cnsa2-strict` takes a default exception.

A private CA drops that default, because the client then reaches a private endpoint too. That is `ca_paths`, or `SSL_CERT_FILE` or `SSL_CERT_DIR` replacing the OS roots. A config whose sources still reach public APIs names the exception itself, as below. `trust: bundle` trusts the files alone, which breaks every public API the sources reach.

```yaml
rest_client:
  tls:
    ca_paths: [/etc/dfe-ca/ca.crt]
    exception: public-rest
```

## ClickHouse store TLS

A `sources.db` entry on the `clickhouse` engine takes the same section as `tls`, for an `https://` connection string. The other engines read TLS from the connection string and reject the section: MongoDB `tlsCAFile`, HANA `tls_certificate_dir` or `tls_certificate_env`, ODBC the driver's own option.

```yaml
sources:
  db:
    audit:
      engine: clickhouse
      connection_string: "env:CLICKHOUSE_URL"
      tls:
        ca_paths: [/etc/dfe-ca/ca.crt]
```

The default `profile` is `cnsa2`. While the client trusts only the stock OS roots and names no exception, it takes one named `clickhouse-public`: `signatures: public_pki`, then `groups: x25519, secp256r1`. ClickHouse 24.8 and 25.3 exchange keys on `secp256r1` alone over HTTPS. `cnsa2` offers TLS 1.3 alone unless an exception adds `versions: tls12`. `public-web` offers TLS 1.2 as well.

A named CA drops that default. Name an exception for what the server needs beyond `cnsa2`. A server matching two rows needs what both name:

| Server | Exception |
|---|---|
| ECDSA P-384 chain | - |
| ClickHouse 24.8 or 25.3 | `groups: [secp256r1]` |
| RSA chain | `signatures: public_pki` |
| P-256 chain signed with SHA-256, or a P-256 leaf under a P-384 CA | `signatures: public_pki` |
| TLS 1.2 only | `versions: tls12` |
| TLS 1.2 only, RSA chain | `versions: tls12`, `signatures: public_pki` |
| TLS 1.2 only, P-256 chain | `versions: tls12`, `signatures: public_pki`, `groups: [secp256r1]` |

`public_pki` doesn't cover a P-256 CA that signs with SHA-384. That chain still fails. Over TLS 1.2 a P-256 server also has to sign the handshake with SHA-256. An OpenSSL server on its default signature list fails until the list is set to `ECDSA+SHA256`.

```yaml
tls:
  ca_paths: [/etc/dfe-ca/ca.crt]
  exception: { name: old-clickhouse, reason: "our 25.3 cluster", groups: [secp256r1] }
```

`SSL_CERT_FILE` or `SSL_CERT_DIR` in the environment replaces the OS roots and drops the default too. A store on a public CA then needs the public roots in that file or directory and an exception naming the default's additions. An `SSL_CERT_FILE` that is set but empty leaves no OS roots. A client with no `ca_paths` then fails to build. Unset the variable instead.

A `tls` section no client can be built from fails the load. So does one beside an `http://` URL, written as a literal or read from `env:`. A `vault:` or `file:` URL is checked at the first tick.

While a named CA file is missing, no reload is taken. A changed `tls` section rebuilds the source on reload. New contents in the same CA file are read when the source is next rebuilt or the process restarts.

In production (`APP_ENV=production`) an `http://` connection string off loopback is rejected, because the login and rows cross unencrypted. `allow_insecure_transport: true` on the instance lifts it. A `vault:` or `file:` URL is checked at the first tick.

## ClickHouse read-only users

The store sets `date_time_output_format=iso`, `session_timezone=UTC` and `output_format_json_quote_64bit_integers=0` on every query. A `readonly = 1` user fails with `164 READONLY`. Use `readonly = 2`. From 25.8 a `readonly = 1` user also works with the first two values in its settings profile.

## A private CA on Kubernetes

The chart mounts the CA through its `extraVolumes` and `extraVolumeMounts` values. Mount it outside `/etc/dfe`, which holds the read-only config mount.

```yaml
extraVolumes:
  - name: private-ca
    configMap:
      name: private-ca
extraVolumeMounts:
  - name: private-ca
    mountPath: /etc/dfe-ca
    readOnly: true
```

## Kafka in production

In production (`APP_ENV=production`) a `plaintext` or `sasl_plaintext` producer stops startup unless `kafka.allow_insecure_transport` is `true` (default `false`, flat env `DFE_FETCHER_KAFKA_ALLOW_INSECURE_TRANSPORT`), for in-cluster traffic a mesh already encrypts. `output.kafka` is scalo's own Kafka section and takes the same key when it replaces `kafka`. SASL PLAIN needs TLS in every environment.

## What reloads

The file is polled for a change every 5 s, or every `config_reload_secs` where that is longer. A reload that doesn't validate is rejected and the running config is kept.

Each source reads its filter, the routes, the topic suffix, the org, `unwrap_nested_json`, its batch bounds, the oversize policy and the memory brake once per tick. A change to `accumulate.in_flight` rebuilds every running source. `/ingest`, the Vector extractor and the container extractors keep the old `accumulate` values until a reload rebuilds them (below) or the process restarts. The scheduler re-reads the interval, the jitter and the `cursor` window settings. A reload that adds, removes or changes a source starts, stops or rebuilds that source as a restart would, its `env:` and `vault:` specs resolved first.

A reload that changes `ingest` closes the listener and starts it again. One that changes a site of `signed_files`, or its key file, closes that site's reader and opens it again, and the other sites read on. A change to the topic suffix or to a setting above `sites` does so for every site. If a key file can't be read, no reader changes and it's tried again every 30 s. One that adds, removes or changes a container extractor starts, stops or replaces that container. One that changes `extractors.vector` or the topic suffix rebuilds the Vector extractor. A listener that can't bind stops the process at startup. A reload to such settings goes back to the last working ones instead. The listener stays stopped and is retried every 30 s where it was off before, where the last settings fail too or where the reload changed `/ingest`'s token or `allow_unauthenticated` or Vector's `listen_tls` or `allow_insecure_transport` ([Extractors](../extractors.md#shutdown-reload-and-timeouts)).

These are read once and need a restart: the outputs (but not `output.routes` or the topic suffix), the DLQ, the memory guard, the cursor store, `metrics`, `scaling`, `health`, `version_check`, `rest_client`, `scheduler.max_concurrent_fetches`, `config_reload_secs` and the instance id. On Kubernetes the chart rolls the pod for any config edit outside the deployment contract's `hot_paths` (`crates/fetcher/src/deployment.rs`). Most edits there restart the pod.

## Memory

The memory guard is the runtime's, set in the `memory` section.

| Key | Env | Default |
|---|---|---|
| `memory.limit_bytes` | `DFE_FETCHER_MEMORY_LIMIT_BYTES` | `0`, read from the cgroup |
| `memory.pressure_threshold` | `DFE_FETCHER_MEMORY_PRESSURE_THRESHOLD` | `0.8` |
| `memory.cgroup_headroom` | `DFE_FETCHER_MEMORY_CGROUP_HEADROOM` | `0.85` |

A limit read that way is the cgroup's times `memory.cgroup_headroom`, capped at the cgroup's `memory.high`. With no cgroup limit it starts from system memory. Past the threshold `/readyz` fails, sources wait to fetch and `/ingest` answers `503`. A threshold or headroom at or below `0` or above `1` logs an error and takes its default. A `buffer` section is ignored with a warning.

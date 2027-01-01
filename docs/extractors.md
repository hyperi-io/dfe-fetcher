<!-- Project:   dfe-fetcher                                                              -->
<!-- File:      docs/extractors.md                                                       -->
<!-- Purpose:   Container and Vector extractors: lifecycle, communication and guarantees -->
<!-- Language:  Markdown                                                                 -->
<!--                                                                                     -->
<!-- License:   BUSL-1.1                                                                 -->
<!-- Copyright: (c) 2026 HYPERI PTY LIMITED                                              -->

# Extractors

The extractors are the part of [dfe-fetcher](architecture.md) that runs external tools and takes their records, with no tick and no checkpoint behind them.

| | |
|---|---|
| Repo | [hyperi-io/dfe-fetcher](https://github.com/hyperi-io/dfe-fetcher), `crates/fetcher/src/extractor/` and `crates/fetcher/src/ingest/` |
| Image and chart | `ghcr.io/hyperi-io/dfe-fetcher`, and the thin chart each release assembles from `crates/fetcher/src/deployment.rs` |
| Config reference | `extractors` and `ingest` in [config.example.yaml](../config.example.yaml). A reload applies a change |
| Endpoints | Ingest HTTP on 8080 (`POST /ingest/{source}`, `POST /ingest/{source}/{topic}`), Vector gRPC on 6000. Both ship off |
| Metrics | `dfe_fetcher_extractor_*` and `dfe_fetcher_ingest_*` on `:9090/metrics` |

A container can reach the fetcher two ways: printing JSON lines to stdout, or posting JSON to the ingest server. Vector runs in a container or as a sidecar and pushes over its native gRPC protocol.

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
flowchart LR
    accTitle: L4 Detail -- Extractors
    accDescr: External tools reach the extractors three ways. The container extractor reads a container's stdout line by line, the ingest server takes HTTP posts and the Vector receiver takes Vector's gRPC protocol. All three hand JSON records to the extractor sink, which stamps and batches them for the emitter.
    tools("<b>External tools</b><br/><span>a container, Vector, a shipper</span>")
    subgraph EX["Extractors"]
        direction LR
        container("<b>Container</b><br/><span>stdout reader</span>")
        ingest("<b>Ingest server</b><br/><span>HTTP 8080</span>")
        vector("<b>Vector receiver</b><br/><span>gRPC 6000</span>")
        sink("<b>Extractor sink</b><br/><span>stamp, batch</span>")
        container --> sink
        ingest --> sink
        vector --> sink
    end
    emitter("<b>Emitter</b><br/><span>send, retry, dead-letter</span>")
    tools -->|records| EX
    EX -->|records| emitter
  class tools ext
  class container,ingest,vector,sink,emitter part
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
    style EX fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
    %% merrow:end
```

*Figure 1. L4 Detail -- Extractors. External tools is outside DFE.* Up: [L3 Components -- dfe-fetcher](architecture.md). Down: [L4 Detail -- Container extractor lifecycle](#how-it-works).

## How it works

The shipped image has no Docker or podman client, so a container extractor or a managed Vector container fails there. A container extractor runs the client its `runtime` names and managed Vector always runs `docker`. Either takes a derived image with that client and a daemon the fetcher's user (uid 1000) can reach: a mounted socket, or `DOCKER_HOST` or `CONTAINER_HOST` naming a remote one. Whoever reaches a rootful daemon has root on its host.

The release binary on a host needs no derived image but its user must reach the daemon. A Vector sidecar needs no client.

A scheduled container extractor runs every `interval_secs`, and a run longer than that is followed at once by the next. A continuous one starts at once and is restarted after it exits.

```mermaid
---
config:
  theme: base
  fontFamily: Inter, -apple-system, Segoe UI, Roboto, Helvetica, Arial, sans-serif
  themeVariables:
    fontSize: 15px
    lineColor: "#64748B"
    primaryTextColor: "#0F172A"
    actorBkg: "#FFFFFF"
    actorBorder: "#94A3B8"
    actorTextColor: "#0F172A"
    actorLineColor: "#64748B"
    signalColor: "#64748B"
    signalTextColor: "#0F172A"
    noteBkgColor: "#FFFFFF"
    noteBorderColor: "#94A3B8"
    noteTextColor: "#0F172A"
  themeCSS: >-
    .messageText{paint-order:stroke;stroke:#FFFFFF;stroke-width:3px;stroke-linejoin:round}
---
stateDiagram-v2
    direction LR
    accTitle: L4 Detail -- Container extractor lifecycle
    accDescr: A scheduled container waits an interval, runs, and waits again. A continuous container runs at once and, when it exits, waits out a backoff and runs again.
    [*] --> Running: continuous
    [*] --> Waiting: scheduled
    Waiting --> Running: tick
    Running --> Waiting: done
    Running --> Backoff: exited
    Backoff --> Running: retry
```

*Figure 2. L4 Detail -- Container extractor lifecycle.* Up: [L4 Detail -- Extractors](extractors.md). Down: L4 Detail -- Container extractor stop, below.

Only the restart limit or a stop ends a continuous extractor.

```mermaid
---
config:
  theme: base
  fontFamily: Inter, -apple-system, Segoe UI, Roboto, Helvetica, Arial, sans-serif
  themeVariables:
    fontSize: 15px
    lineColor: "#64748B"
    primaryTextColor: "#0F172A"
    actorBkg: "#FFFFFF"
    actorBorder: "#94A3B8"
    actorTextColor: "#0F172A"
    actorLineColor: "#64748B"
    signalColor: "#64748B"
    signalTextColor: "#0F172A"
    noteBkgColor: "#FFFFFF"
    noteBorderColor: "#94A3B8"
    noteTextColor: "#0F172A"
  themeCSS: >-
    .messageText{paint-order:stroke;stroke:#FFFFFF;stroke-width:3px;stroke-linejoin:round}
---
stateDiagram-v2
    direction LR
    accTitle: L4 Detail -- Container extractor stop
    accDescr: It stops for good when it exits more than max_restart_attempts times with no stable run between. Shutdown and a reload that changes or removes it stop it from any state.
    Running --> Stopped: limit, shutdown, reload
    Waiting --> Stopped: shutdown, reload
    Backoff --> Stopped: shutdown, reload
```

*Figure 3. L4 Detail -- Container extractor stop.* Up: L4 Detail -- Container extractor lifecycle, above.

Anyone who can run `docker inspect` can read a container's `env` values. `config-check` hides one only where its name looks like a secret. Write every sensitive value as a reference (`vault:`, `env:` or `file:`), never a literal, so the config file never holds it.

The backoff doubles up to 64 s, or `max_restart_backoff_secs` when lower, and resets once a run stays up for `stable_after_secs`. A container that exits more than `max_restart_attempts` times with no stable run between stops for good (0, the default, restarts it forever). A managed Vector container that exits or can't start is tried again on the same backoff with those settings at their defaults and counts in `dfe_fetcher_extractor_runs_total`. The sources and other intakes carry on. No health check runs during a run: an extractor is judged by its container's exit.

Each container is named `dfe-fetcher-<name>` (or `dfe-fetcher-vector-<name>` for Vector) and labelled `managed-by=dfe-fetcher`. A container a dead fetcher left under that name is removed before the start. Two fetchers on one host need different extractor names or each removes the other's running container.

A container without the label is never removed. The extractor logs the clash and tries again on its schedule or its restart backoff.

Each line or body reaches the sink as it came, except that a Vector push's events become JSON first. The sink stamps them as the [Emitter](delivery.md) page sets out.

## Interfaces

The ingest server needs `ingest.auth_token`, and every `/ingest` call carries `Authorization: Bearer <token>`. With no token it won't start unless `ingest.allow_unauthenticated: true` is set. `/livez` and `/readyz` are exempt. `/ingest/{source}/{topic}` takes its topic from the URL, so an open listener lets anything that reaches the port write to any topic. A rejected token is counted in `auth_failures_total{reason}`. With a token set, accepted requests log at most one line in 10 s, and rejected ones at most one for each reason, with the sender's address. An open listener logs neither.

The ingest server checks the token and that the fetcher is ready, then reads the whole body into memory. `ingest.max_body_size` (10 MiB) bounds one body, so set it to your largest record.

A body of several JSON objects goes out as one record per object, and the memory for that is reserved before the split. A body that needs more than 5/8 of the fetcher's memory limit is answered `413`, so send fewer objects in one request. One that fits but has no room now is answered `503` with `Retry-After`. From a Vector push or a container's stdout, a record past the 5/8 goes to the DLQ whole. One with no room waits up to `self_regulation.max_hold_secs` and is then split anyway. With `self_regulation.enabled: false` it doesn't wait.

The Vector receiver speaks cleartext gRPC unless `extractors.vector.listen_tls` is set, so a proxy in front of it must speak h2c. The chart declares the published port `kubernetes.io/h2c` even with `listen_tls` on. In production (`APP_ENV=production`) a cleartext listener off loopback is rejected at load unless `extractors.vector.allow_insecure_transport` is `true`, for traffic a mesh or a TLS proxy already protects. Both keys cover every Vector listener.

`listen_tls` takes scalo's server TLS section: a certificate, a key and the `cnsa2` profile, with an exception for a sender that can't meet it. The listeners take no credential and each logs a warning at start, because anything that reaches one can write to its topic. `client_auth: required` with a client CA ends both.

A Vector push names no instance, so the listener it arrives on decides its topic, whatever key scalo's native push carries. The shared `extractors.vector.grpc_bind_address`, the one port the chart publishes, takes at most one instance and lands on its `topic`, or on `vector` when none shares it. Every other instance names a separate `grpc_bind_address`. Two instances sharing a listener are rejected at load.

A daemon that doesn't share the fetcher's filesystem can't mount an inline `vector_config`, so give that instance a `vector_config_path` that exists on the daemon's host.

## Scaling and failure

What each mode guarantees its sender:

- Vector: With `extractors.vector.acknowledgements.enabled` (the default), a push is answered `OK` once the outputs took its events, the DLQ confirmed them or they were dropped and counted, and `UNAVAILABLE` otherwise. Vector's sink retries. A push still unanswered near its 25 s hold budget is answered `UNAVAILABLE` too, so a slow output can duplicate but not lose. Disabled, a push is answered once queued and a crash loses it. With `self_regulation.enabled` (the default), a push under memory pressure is rejected `UNAVAILABLE` before any work. The receiver takes logs and traces but not metrics: a metric event is skipped and its push is still answered `OK`.
- HTTP: With `ingest.acknowledgements.enabled` (the default), `/ingest` answers `200` once the outputs took the record or the DLQ confirmed it, or once the record was dropped and counted. It answers `413` when the record splits into too many objects for the memory limit and `503` when the outputs don't take it, with `Retry-After` on backpressure. A request still open after 30 s is answered `408` and its record may have been sent, so retry that too. Disabled, it answers `200` before delivery and sends the record again until the outputs take it. At most `accumulate.in_flight` records wait that way, and past that `/ingest` answers `503` with `Retry-After`. A crash, or a shutdown while the outputs still reject it, loses the record.
- stdout: A pipe can't be read twice, so a line the outputs can't take is held and sent again (every 200 ms to 5 s under backpressure and every 1 s to 30 s after a failure). The container blocks on its writes meanwhile. A reload that changes the container stops it at once. The held line goes to the new topic if the reload renamed it, and the replacement starts once that line is taken. A line is dropped and counted when it is over `oversize.max_record_bytes`, when there is no output, when it is rejected for good with no DLQ to hold it or when it is still held at shutdown.

## Shutdown, reload and timeouts

At shutdown a held batch is re-sent for 6 s ([Emitter](delivery.md#how-it-works)), and the whole drain has 20 s before the outputs close. A Vector or ingest listener that can't bind fails the process at startup. The pod restarts rather than stay Ready with a dead intake.

A reload never stops the process. An intake that can't start on its new settings logs an error and goes back to its last working ones, and the sources and other intakes carry on. That covers opening its listeners. A container is pulled and run afterwards, so a failure there is retried on the new settings.

Where the reload changed its token, `allow_unauthenticated`, `listen_tls` or `allow_insecure_transport` it doesn't go back, because that would serve what the reload replaced. The intake then stays stopped and is tried again every 30 s. The same happens when its last working settings fail too or when it was off before the reload. While an `ingest.auth_token` doesn't resolve, a listener that has a token keeps it and one that ran without a token is stopped. It is tried again every 30 s and the other intakes take the reload.

`timeout_secs` bounds how long a scheduled container runs once its image is pulled. A line the outputs can't take can hold the run open longer. At the timeout the container is killed, again each second for up to 5 minutes while the runtime rejects the kill. Its client then has 10 s to pass on what the container wrote, longer while a line is held, before it's killed too and the run fails. A client still running at 5 minutes is killed with a warning that names the container it may leave.

Stopping a container extractor has the same limit. A managed Vector container is stopped with 10 s to exit. The fetcher kills it if it's still up after 12 s and gives up at 18 s. A hung client can't keep a reload from starting the replacement.

## Profile, container or Vector

A REST or JSON API becomes a profile, a database or files a `sources.db` or `sources.file` block, and anything else an extractor.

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
flowchart LR
    accTitle: L4 Detail -- Choosing a mode for a source
    accDescr: A REST or JSON API becomes a profile. A database or a set of files becomes a sources.db or sources.file block. Anything else goes on to the Vector check.
    subgraph Q1["API"]
        direction TB
        api{"<b>REST or<br/>JSON API?</b>"}
        profile(["<b>Profile</b>"])
        api -->|yes| profile
    end
    subgraph Q2["Store"]
        direction TB
        store{"<b>Database<br/>or files?</b>"}
        dbfile(["<b>sources.db or<br/>sources.file</b>"])
        store -->|yes| dbfile
    end
    onward("<b>Anything else</b>")
    Q1 -->|no| Q2
    Q2 -->|no| onward
  class api,store decision
  class profile,dbfile,onward part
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
    style Q1 fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
    style Q2 fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
    %% merrow:end
```

*Figure 4. L4 Detail -- Choosing a mode for a source.* Up: [L4 Detail -- Extractors](extractors.md). Down: L4 Detail -- Choosing a mode for a source, anything else, below.

A container suits a mature tool that does the job, one that needs isolation from the fetcher or a system Vector has no source for.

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
flowchart LR
    accTitle: L4 Detail -- Choosing a mode for a source, anything else
    accDescr: Anything else runs on Vector when Vector has a source for it, and in a container otherwise.
    subgraph Q3["Anything else"]
        direction LR
        hasvector{"<b>Vector has<br/>a source?</b>"}
        vector(["<b>Vector</b>"])
        container(["<b>Container</b>"])
        hasvector -->|yes| vector
        hasvector -->|no| container
    end
  class hasvector decision
  class vector,container part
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
    style Q3 fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
    %% merrow:end
```

*Figure 5. L4 Detail -- Choosing a mode for a source, anything else.* Up: L4 Detail -- Choosing a mode for a source, above.

A profile that needs a signer, a lister, a row builder or a paging quirk adds a hook on the matching axis in `crates/rest` and stays a profile.

| Criterion | REST profile | Container | Vector |
| --- | --- | --- | --- |
| A plain REST or JSON API | Yes | - | - |
| A mature tool in another language does the job | - | Yes | - |
| Vector has a native source for it | - | - | Yes |
| Needs process isolation from the fetcher | - | Yes | - |
| Third-party maintained | - | Yes | Yes |
| Wanted: checkpoint after ack, the snapshot envelope | Yes | - | - |

| Source | Mode | Reason |
| --- | --- | --- |
| AWS CloudTrail | Profile | JSON API signed with the `sigv4` auth mode |
| Azure Activity Log | Profile | REST API paged by `nextLink` |
| M365 Audit Log | Profile | A prelude, a paged content list and a manifest per blob |
| runZero inventory | Profile | NDJSON exports as snapshot dumps |
| SAP S/4HANA entity set | Profile | OData V2 pages followed by `d.__next` |
| An inventory database | `sources.db` | A table dumped whole or tailed by key |
| Prometheus exporters | Container | A mature exporter run as a sidecar |
| Syslog collection | Vector | Vector has a native syslog source |
| Network captures | Container | Zeek or Suricata printing JSON lines |

A log file the fetcher can read is a `sources.file` tail unit, not a container. Filebeat has no HTTP output ([its outputs](https://www.elastic.co/docs/reference/beats/filebeat/configuring-output)), so Beats data goes to dfe-receiver's Lumberjack listener instead.

## Key metrics

| Metric | Healthy when |
|---|---|
| `dfe_fetcher_extractor_runs_total{name,status}` | `status="error"` stays flat. A rise is a container run that failed to start, timed out or exited non-zero, or a managed Vector container that exited non-zero or failed to start. A clean exit counts as `success`, and so does a continuous container stopped by a reload or shutdown |
| `dfe_fetcher_extractor_forced_kills_total{name}` | Zero. Any count is a container's client killed before it exited, so output it still had is lost |
| `dfe_fetcher_extractor_restart_exhausted_total` | Zero. Any count is a container stopped for good |
| `dfe_fetcher_extractor_records_failed_total{extractor,outcome}` | No `dropped` outcomes |
| `dfe_fetcher_ingest_requests_total{status}` | `status="error"` stays rare |

## Related

- [Emitter](delivery.md), where the sink's batches go
- [Source framework](internals.md), the scheduled path for APIs, databases and files
- [config.example.yaml](../config.example.yaml), every extractor and ingest key

<!-- Project:   dfe-fetcher                                                -->
<!-- File:      docs/delivery.md                                           -->
<!-- Purpose:   The emitter: sends, dead letters, guarantees and stamps    -->
<!-- Language:  Markdown                                                   -->
<!--                                                                       -->
<!-- License:   BUSL-1.1                                                   -->
<!-- Copyright: (c) 2026 HYPERI PTY LIMITED                                -->

# Emitter

The emitter is the one delivery path in [dfe-fetcher](architecture.md): every batch from the source framework and the extractors leaves through it.

| | |
|---|---|
| Repo | [hyperi-io/dfe-fetcher](https://github.com/hyperi-io/dfe-fetcher), `crates/fetcher/src/emit.rs` and `crates/fetcher/src/pipeline/` |
| Image and chart | `ghcr.io/hyperi-io/dfe-fetcher`, and the thin chart each release assembles from `crates/fetcher/src/deployment.rs` |
| Config reference | `output`, `kafka`, `accumulate` and `dlq` in [config.example.yaml](../config.example.yaml) |
| Endpoints | Outbound to Kafka, or to a gRPC endpoint such as `http://dfe-loader:6000` |
| Metrics | `pipeline_dead_letters_dropped_total`, `pipeline_delivery_guarantee`, `usage_ingested_bytes_total` on `:9090/metrics` |

The emitter batches nothing itself. The driver and the extractor sink build the batches and stamp each record first, through one shared enrichment step.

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
    accTitle: L4 Detail -- Emitter
    accDescr: The source framework and the extractors hand stamped batches to the emitter. The emitter sends each batch as blocks to Kafka or as concurrent sends, retries the backpressured records and writes a rejected one to the dead letters. Records go to Kafka topics or a DFE service over gRPC.
    framework("<b>Source framework</b><br/><span>batches per unit</span>")
    extractors("<b>Extractors</b><br/><span>batches per push or line</span>")
    subgraph EM["Emitter"]
        direction LR
        send("<b>Send</b><br/><span>accumulate.in_flight at once</span>")
        retry("<b>Retry</b><br/><span>backpressured records</span>")
        dead("<b>Dead-letter</b><br/><span>rejected records</span>")
        send --> retry
        send --> dead
    end
    kafka("<b>Kafka</b><br/><span>*_land topics</span>")
    grpc("<b>DFE service</b><br/><span>over gRPC</span>")
    dlq("<b>DLQ</b><br/><span>Kafka topic or file spool</span>")
    framework --> EM
    extractors --> EM
    EM --> kafka
    EM --> grpc
    EM -.->|rejected for good| dlq
  class framework,extractors,send,retry,dead part
  class kafka,dlq bus
  class grpc load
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
    style EM fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
    %% merrow:end
```

*Figure 1. L4 Detail -- Emitter.* Up: [L3 Components -- dfe-fetcher](architecture.md).

## How it works

1. A flush's records go out `accumulate.in_flight` at a time: as one block when every default output is Kafka, else as concurrent sends. A routed record goes out as its own send.
2. Every record ends sent, dead-lettered or backpressured.
3. The backpressured ones are held and sent again to the outputs that haven't taken them, until they take them or the source stops. The wait doubles from 200 ms to 5 s and resets when a pass delivers any. A timed-out delivery, a lost broker or a missing topic is backpressure too. The batch keeps its memory lease meanwhile. With acknowledgements on, ingest answers `503` instead and a Vector push is held for up to about 25 s, then answered `UNAVAILABLE` ([extractors](extractors.md#scaling-and-failure)).
4. A record the transport rejects, and would reject again, goes to the DLQ. By default only Kafka's copy of its payload is cut, to 512 KiB or lower to fit `message.max.bytes`. A set `dlq.max_payload_bytes` cuts it on every backend.

After the shutdown signal or a reload that stops a scheduled source, a held batch is re-sent for 6 s more once the send in flight returns. A scheduled source then ends its tick with no checkpoint and the next start fetches the rows again. At shutdown, a container's stdout line or a record answered before delivery is then dropped and counted. A reload keeps holding both.

In a source with several units, a unit gives the next one its turn once no output has taken a record of its batch for one interval. It fails for that tick, its position stays where it was and the next tick fetches the rows again.

A transport failure that waiting won't clear (the transport closed, authorisation rejected) is not a dead letter. The unit fails, the source's other units read on and the next tick fetches its rows again.

A flush that settles adds each sent record's fetched length to `usage_ingested_bytes_total{org_id}`. A dead-lettered or dropped record isn't counted. Nor is a flush that aborts.

## Interfaces

`output.type` picks `kafka`, `grpc` or `both`, and any other value stops startup. `output.destinations` names other places a record can go, and `output.routes` sends matching records there. A route to one destination stamps that name as `_source`, so the record lands in that source's table. A fan-out keeps the fetching source's `_source`.

Every record leaves with five reserved fields:

| Field | Value |
|---|---|
| `_timestamp_fetcher`, `_timestamp_received` | When the fetcher took the record |
| `_source` | The topic base, or the destination a single-destination route names |
| `_source_fetcher` | `<connection>.<unit>`, `ingest`, `vector` or `container.<name>` |
| `_org_id` | `org_id`, else `default_org_id` |

The per-source [CEL](https://cel.dev/) ([spec](https://github.com/cel-expr/cel-spec/blob/master/doc/langdef.md)) filter runs before these are added, so it can't reference them. A payload that has one keeps its value under `<key>_original`, and the fetcher's value takes the name. The loader routes on `_source` and a record's org is its `_org_id`, so the fetcher's values must be the ones that survive. `<key>_original` is never overwritten: a second collision goes to `<key>_original_<n>`, counting from 2.

A JSON array of objects goes out as one record per element, each with its own stamp. So does a body of several objects, on one line or several, when every one parses. `[]` goes out as nothing.

A stamped object goes out as one line: line breaks between its parts become spaces.

Some payloads can't be stamped and are rejected whole, so none of them goes out with a sender's `_org_id`. They're the ones that open as an object or an array of objects and the ones with a line that opens with JSON: a whole object, an array holding one or an array alone on its line. So an object cut short, an object followed by text and a line holding only `[1,2]` are all rejected. The dead letter holds the payload as fetched, cut as in step 4. A single object on one line has only its quotes and braces checked, so the loader rejects one that doesn't parse. One with a reserved field is parsed in full and goes to the DLQ when it's broken.

A scalar, plain text or a binary row that isn't JSON goes out verbatim with no `_org_id`, and the loader rejects it. A log line that opens with a bracketed level, time or pid is plain text.

## Scaling and failure

A dead letter counts once the DLQ confirms a backend holds it: on disk for the file backend, acked by the broker for Kafka. A DLQ write that is rejected or unconfirmed fails the unit like a transport failure, so the checkpoint never passes a record nothing holds. In the default `cascade` mode a dead letter goes to the `dfe_fetcher_dlq` topic. It goes to the file spool when the output has no Kafka or the broker doesn't take it. A `dlq:` block that names no topic, routing or path keeps the fetcher's own, so dead letters still go to `dfe_fetcher_dlq`. Startup, a reload and `config-check` reject a DLQ with no backend to write to.

On Kubernetes the spool is an `emptyDir`, so its dead letters go when the pod does. Mount a volume at `dlq.file.path` to keep them.

The spool's files take 1 GiB in all, or twice `dlq.file.max_bytes` where that is more. The oldest rotated files are deleted first, and any older than 30 days. `dlq.file.max_total_bytes`, or `max_files` together with `max_bytes`, sets another limit.

A dead-letter file that can't open stops the start when it is the only backend. So does a DLQ config that doesn't parse.

With no DLQ, a rejected record is dropped, because fetching it again would hold the source for ever. `pipeline_dead_letters_dropped_total{reason}` counts each: `transport_refused`, `too_large` for an oversize row and `unstampable` for a row enrichment rejected. An error line (one in 10 s) names the source, the topic and the record by its key or fetch time where it has one, never the content. A dead letter too big for any DLQ backend is dropped too, counted as `too_large` and logged at most every 5 s.

Each intake reports its guarantee in `pipeline_delivery_guarantee{listener,guarantee,reason}`. A scheduled source holds its cursor until delivery. The ingest and Vector listeners hold their answer unless their `acknowledgements.enabled` is `false`. Over Kafka or gRPC, a source or listener that holds is `at_least_once`: a replay can duplicate. The guarantee leaves out a dropped record, which is lost while the cursor or answer moves on as if it were delivered. A listener that doesn't hold is `best_effort` (`reason="acks_disabled"`). So is a container's stdout (`reason="source_cannot_ack"`), because a pipe can't be read twice.

## Key metrics

| Metric | Healthy when |
|---|---|
| `pipeline_dead_letters_dropped_total{reason}` | Flat. Any rise is records lost: no DLQ or too big for it |
| `pipeline_delivery_guarantee{listener,guarantee}` | `at_least_once` on every scheduled source |
| `dfe_fetcher_transport_send_duration_seconds` | Steady. A climb is the transport pushing back |
| `transport_healthy{transport="output"}` | 1. It reads 0 while any default output is down, and new ticks wait until it is back |
| `transport_backpressured_total{transport="output"}` | Flat. It counts held passes and the scheduler's waits for readiness, so a steady climb is a batch held or an output down |
| `usage_ingested_bytes_total{org_id}` | Tracks what the providers hand over |
| `dfe_fetcher_reserved_key_rewrites_total` | Flat or low. Each count is a record that carried `_source`, `_org_id` or another key the fetcher writes, rebuilt with the provider's value parked as `<key>_original` |

## Related

- [Source framework](internals.md), where batches come from and when cursors commit
- [Extractors](extractors.md), what each extractor guarantees its sender
- [reference/snapshot-envelope.md](reference/snapshot-envelope.md), how a dump is framed

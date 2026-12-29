<!-- Project:   dfe-fetcher                          -->
<!-- File:      docs/internals.md                        -->
<!-- Purpose:   The source framework: readers, the tick and cursors -->
<!-- Language:  Markdown                               -->
<!--                                                   -->
<!-- License:   BUSL-1.1                               -->
<!-- Copyright: (c) 2026 HYPERI PTY LIMITED            -->

# Source framework

The source framework is the part of [dfe-fetcher](architecture.md) that polls APIs, databases and files on a schedule and keeps a cursor for each connection.

| | |
|---|---|
| Repo | [hyperi-io/dfe-fetcher](https://github.com/hyperi-io/dfe-fetcher), crates `core`, `rest`, `db`, `file` and the app's scheduler and driver |
| Image and chart | `ghcr.io/hyperi-io/dfe-fetcher`, and the thin chart each release assembles from `crates/fetcher/src/deployment.rs` |
| Config reference | `scheduler`, `sources.*`, `cursor` and `self_regulation` in [config.example.yaml](../config.example.yaml) |
| Endpoints | None inbound. Every connection is outbound to a provider |
| Metrics | `dfe_fetcher_*` on `:9090/metrics` |

A connection is one configured account of one source, and its reader type follows the source kind. Its cursor key is `<instance_id>.<connection id>`.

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
    accTitle: L4 Detail -- Source framework
    accDescr: APIs, databases and files feed a reader. Inside the source framework the scheduler ticks the driver, the driver pulls rows from the reader and commits checkpoints to the cursor store. The driver hands records to the emitter.
    providers("<b>APIs, databases, files</b><br/><span>outside DFE</span>")
    subgraph SF["Source framework"]
        direction LR
        scheduler("<b>Scheduler</b><br/><span>interval, window, ticks the driver</span>")
        reader("<b>Reader</b><br/><span>RestShape, DbShape, FileShape</span>")
        driver("<b>Driver</b><br/><span>one tick per connection</span>")
        cursor[("<b>Cursor store</b><br/><span>one JSON file a key</span>")]
        scheduler --> driver
        reader --> driver
        driver --> cursor
    end
    emitter("<b>Emitter</b><br/><span>send, retry, dead-letter</span>")
    providers --> SF
    SF --> emitter
  class providers ext
  class scheduler,reader,driver,emitter part
  class cursor store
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
    style SF fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
    %% merrow:end
```

*Figure 1. L4 Detail -- Source framework. APIs, databases, files is outside DFE.* Up: [L3 Components -- dfe-fetcher](architecture.md). Down: [L4 Detail -- One tick](#how-it-works).

## How it works

A tick runs for each connection once per interval, with `jitter_percent` of jitter.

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
sequenceDiagram
    accTitle: L4 Detail -- One tick
    accDescr: The scheduler runs a tick with a window for each incremental unit. For each unit the driver loads its checkpoint, pulls rows from the reader, emits each full batch and waits for the acknowledgement, acknowledges queue marks to the reader and commits the unit checkpoint. The driver returns the units it read and the scheduler commits how far each unit has read.
    autonumber
    participant scheduler as Scheduler
    participant driver as Driver
    participant reader as Reader
    participant emitter as Emitter
    participant cursor as Cursor store
    scheduler->>driver: Run tick with incremental windows
    loop each unit
        driver->>cursor: Load unit checkpoint
        driver->>reader: Pull rows and their marks
        driver->>emitter: Emit full batch, await ack
        driver->>reader: Ack queue marks
        driver->>cursor: Commit unit checkpoint
    end
    driver-->>scheduler: Units read
    scheduler->>cursor: Commit unit positions
```

*Figure 2. L4 Detail -- One tick. Units read answers Run tick.* Up: [L4 Detail -- Source framework](internals.md).

A unit is one endpoint, store, subscription or prefix. Its rows are the events inside the scheduler's window, or the whole store as a dump. The driver pulls them lazily.

Between pulling a row and batching it, the driver unwraps nested JSON, wraps a dump row in the snapshot envelope and stubs an oversize row. It then applies the per-source rules ([CEL](https://cel.dev/) ([spec](https://github.com/cel-expr/cel-spec/blob/master/doc/langdef.md)) filter, routes, added fields). A batch goes to the emitter at `accumulate.max_rows`, `max_bytes` or `window_ms`, and the last one when the unit's rows end.

A row's mark is whatever lets the unit resume: a queue ack id, a manifest item, a key tuple or a file offset. The driver folds a batch's marks and commits them once the emitter reports the batch acknowledged. A queue message is acked to its broker once it is on the wire, never before.

A dump scoped per tick opens its snapshot before the first row, so an empty store lands as an empty snapshot. A directory dump opens a snapshot per file and closes it when the next file starts. A bad file leaves the files before it complete and committed.

## Interfaces

| Reader and unit | Checkpoint mark | Lands on |
|---|---|---|
| REST, incremental | The unit's position in the scheduler's cursor. A manifest unit marks each item | `<topic>` |
| REST, dump | - | `<topic>-<unit>` |
| REST, queue | Ack id per row | `<topic>` |
| DB dump | - | `<topic>-<unit>` |
| DB tail | Key tuple per row, or the resume token on a MongoDB change stream | `<topic>` |
| File dump | Path and change time per file | `<topic>-<unit>` |
| File tail | Fingerprint and end offset per line | `<topic>` |

The topic suffix (`_land` by default) is appended to every topic. `topic_per_dump_unit: false` sends a dump to `<topic>` instead.

A REST profile describes an API with no identity, and an instance binds it to one deployment's credentials, `vars`, topic and interval. Every struct rejects unknown keys and every enum is closed, so a typo fails the load with its YAML line. The grammar is in [reference/profile-grammar.md](reference/profile-grammar.md).

A DB tail selects rows past the last committed key tuple, in key order. A file dump reads each matched file once (NDJSON, a JSON array, CSV or XML, gzip by magic) and reads it again if it changes in place. A symbolic link that leads to nothing or out of the directory its glob starts in is skipped with a warning. The `lost+found` at the root of a mounted volume is skipped while it can't be read. Any other file, link or folder the glob reaches and can't read fails the tick, and so does an absent folder a glob starts in.

Move files into these folders, not whole folders: a folder moved in keeps its files' change times, so those older than the last file read are never read.

`**` enters no linked folder, because links that lead to each other would never end. A linked folder inside the folder `**` starts in is read where it really is. One elsewhere is not read, and a warning for each pattern gives the count and names the first. Give that folder its own entry in `paths`.

A tick reads only the files changed before its listing started, so one that lands or changes later waits for the next tick. That start time is this host's clock, so a file server needs its clock in step with it. The saved position is one change time and path. That position covers every pattern, so a path added to a dump that has already run reads only its files past it. A file that lands after the listing started is missed when it has the change time of the last file read and a path that sorts before it.

A file tail follows growing files through rotation and truncation on Vector's file tailer, behind the `file-tail` feature. It follows symbolic links wherever they lead because Kubernetes's `/var/log/containers` is made of them. By default a tail knows a file by a checksum of its first line, so two files that open the same count as one. `fingerprint` changes what's summed. `fingerprint.strategy: device_and_inode` tells such files apart. The engines and their drivers are in [reference/db-drivers.md](reference/db-drivers.md).

A dump's rows travel as a `begin` frame, a frame per row and an `end` frame with the row count, under one UUIDv7 `snapshot_id`. A consumer rebuilds the store by `snapshot_id`, and a dump with no `end` was cut short. The frames are in [reference/snapshot-envelope.md](reference/snapshot-envelope.md). A single-destination route moves a dump's matching rows to that destination's table but leaves `begin` and `end` behind, so neither table holds a dump that can be reassembled.

## Scaling and failure

`scheduler.max_concurrent_fetches` caps the ticks fetching at once across every connection. A tick an output has held for 5 s gives up its place but keeps its batch. A fetcher never scales out, because two replicas would fetch the same windows.

When the memory guard crosses `self_regulation.pause_above`, a source stops polling and flushes what it holds, so the provider keeps the backlog. A hold lasts at most `self_regulation.max_hold_secs`, then the source polls on and logs a warning. No tick starts while the guard is past `memory.pressure_threshold` and that wait has no limit. Database engines stream in bounded blocks, each leased on the memory guard. A posted body, Vector push or container line that splits into several records is leased before the split.

A DB tail reads pages of `limit` rows within one tick and stops at the first short page or at `max_pages_per_tick`. One query a tick would cap a table at `limit / interval` rows a second, and a faster table would fall behind with no signal.

Each windowed unit has a separate position in the source's cursor. It moves to the end of its window once the unit has read the whole window and every row is acknowledged. A unit that fails, is stopped or stops at a cap stays where it was and reads from there next tick, while the source's other units read on. A unit that reads no window, such as a queue or a database tail, moves to the present when it succeeds. An object listing moves to the time it listed up to, which an upload in progress holds back.

The cursor's `last_fetch_end` is the oldest position and `units` names the units past it. A unit added to a source starts at the oldest position. A unit that leaves the profile or the config leaves the cursor. Where a profile sets `window.retention`, a unit further behind than that starts a minute inside it, logs one warning when it next reads and records the gap in `dfe_fetcher_window_expired_seconds`.

A source with no cursor is a cold start. `cursor.on_missing_cursor: lookback` (the default) fetches the last `default_window_hours`, or one interval where that is longer, so a lost cursor skips anything older. `refuse` fetches nothing until a cursor exists, so a new source never starts unaided. A new source's start is stored before its first fetch, so a restart or a failed unit doesn't move it. An object listing with no checkpoint file reaches back that far too. It starts earlier where its position in the source's cursor is older.

A cursor file that's damaged, over 1 MiB or can't be opened is not a cold start. Its source fetches nothing under either setting, and a unit's checkpoint file stops that unit alone. A cursor directory the fetcher has no permission to enter stops every source. The error names the file and why. Each tick stopped this way counts in `dfe_fetcher_cursor_read_failures_total`. A directory it can't create or write to only logs a warning: new positions stay in memory.

The fetcher never writes over the file. To recover, put a good copy back, or delete it to start cold. The next tick reads it, with no restart.

A cursor directory with no volume behind it loses every cursor on a restart. The chart mounts a persistent 1 GiB volume for it.

## Key metrics

| Metric | Healthy when |
|---|---|
| `dfe_fetcher_fetches_total{source,status}` | Errors stay a small share of successes |
| `dfe_fetcher_cursor_age_seconds` | Stays near the source's interval. It is the age of the unit furthest behind, so a rise is a unit that keeps failing or can't keep up |
| `dfe_fetcher_window_expired_seconds{source,unit}` | No samples. Each one is the time a unit's cursor skipped to get inside `window.retention`, a one-minute margin included |
| `dfe_fetcher_cursor_cold_start_total{source}` | Counts once per new source, never after a restart |
| `dfe_fetcher_fetch_pressure_ratio` | Below 1. At 1 every fetch slot is busy |
| `dfe_fetcher_tail_pages_full_total` | Rises rarely. A steady rise means a tail is falling behind |
| `dfe_fetcher_api_errors_total{source,code}` | Flat. A rise is a provider failing calls, by status class |
| `dfe_fetcher_autoparse_hits_total{source,format}`, `dfe_fetcher_autoparse_misses_total{source}` | Hits track the share of lines in a known format. All misses on a source with autoparse on means none of its lines are in a format it detects ([Autoparse](reference/profile-grammar.md#autoparse)) |

## Related

- [Emitter](delivery.md), where the driver's batches go
- [Configuration cascade](reference/configuration.md), how the config loads and what reloads
- [cloud-setup/README.md](cloud-setup/README.md), the credentials each provider needs

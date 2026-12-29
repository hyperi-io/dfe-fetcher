<!-- Project:   dfe-fetcher                            -->
<!-- File:      docs/reference/snapshot-envelope.md     -->
<!-- Purpose:   Reference for the snapshot envelope dump units travel in -->
<!-- Language:  Markdown                                 -->
<!--                                                     -->
<!-- License:   BUSL-1.1                                 -->
<!-- Copyright: (c) 2026 HYPERI PTY LIMITED              -->

# The snapshot envelope

A dump unit's rows travel in an envelope so a consumer can rebuild the whole
store by `snapshot_id` and tell a truncated dump from a complete one. A dump
is one `begin` frame, the store's rows, and one `end` frame carrying the row
count, all on the same topic and all stamped with the same `snapshot_id` and
`snapshot_at`. A dump that aborts emits no `end`, which is the consumer-side
incompleteness signal. The writer and a reference reassembler live in
`crates/core/src/envelope.rs`. The driver applies the envelope to every dump unit: `shape: dump` on a REST profile unit or a `sources.db` store, a `dump:` block on a `sources.file` unit.

## Frames

| `kind` | When | Has |
| --- | --- | --- |
| `begin` | First frame of a dump. When it opens depends on the source ([Scope and topics](#scope-and-topics)) | `total`, optional |
| `row` | One provider record | `record`, the row |
| `oversize` | A record over `oversize.max_record_bytes` or whose JSON was rejected, replaced by a stub | `bytes`, the size of the record not sent. `row_key`, its identity per the unit's `row_key` when it had one |
| `end` | Last frame of a dump | `row_count`, rows and stubs emitted. `completed_at`, when the dump finished |

## Fields

Every frame has the head. The kind-specific fields follow it.

| Field | Every frame | Meaning |
| --- | --- | --- |
| `kind` | yes | `begin`, `row`, `oversize` or `end` |
| `snapshot_id` | yes | UUIDv7 minted at `snapshot_at`. The dump this frame belongs to |
| `snapshot_at` | yes | when the dump started, RFC 3339 with milliseconds |
| `timestamp` | yes | equal to `snapshot_at`, so the loader's `_timestamp` groups the whole dump |
| `store` | yes | `<connection>.<unit>` |
| `seq` | yes | 0-based position: the row's position for `row` and `oversize`, 0 for `begin`, the row count for `end` |
| `total` | `begin`, optional | reserved for the store's count. No shipped connector sets it |
| `record` | `row` | the row under one key, so its fields can't collide with the envelope's. It has any row builder's output, the fields [autoparse](profile-grammar.md#autoparse) read from the line, any nested JSON `unwrap_nested_json` parsed, every manifest `add_fields` and the unit `add_fields` that read `key`. The unit's other `add_fields` sit beside it |
| `bytes`, `row_key` | `oversize` | the size of the record that was not sent, and its identity per the unit's `row_key` (absent unless that pointer finds a string, number or boolean in a row that parses as JSON) |
| `row_count`, `completed_at` | `end` | rows and oversize stubs emitted -- what a consumer must count -- and when the dump finished |

The pipeline's enrichment adds `_timestamp_fetcher`, `_timestamp_received`,
`_source`, `_source_fetcher` and `_org_id` to every frame as it does to every
record.

## Sequence numbers

`seq` is monotonic over `row` and `oversize` frames, so `end.row_count`
equals the number of those frames a consumer must see and every `seq` in
`0..row_count` is present exactly once in a complete dump. A row the
per-source filter drops gives its `seq` back, so what lands stays contiguous:
on a dump the filter sees the enveloped row (`record.alive == true` in the
example config), and a dropped row is never a hole.

## Scope and topics

What one `snapshot_id` covers, by source:

| Source | One snapshot covers | Opened |
| --- | --- | --- |
| REST profile dump (`shape: dump`) | one tick of one unit | before the first row, so an empty store lands as an empty snapshot (`begin` then `end` with `row_count` 0) |
| `sources.db` dump store | one tick of one store | before the first row, likewise |
| `sources.file` dump unit | one file | at the file's first row. Closed -- `end`, flush, checkpoint -- when the next file starts, so an idle tick publishes nothing and a bad file leaves the files before it complete and committed |

By default a dump unit lands on `<topic>-<unit>` plus the deployment's topic suffix (`_land` unless set). Incremental units land on `<topic>` plus the suffix. `<topic>` is the unit's own `topic` where it sets one, else the instance's.

An instance that sets `topic_per_dump_unit: false` lands its dump units on `<topic>` as well, for a consumer that keeps one table per instance. dfe-engine compiles every `rest`, `db` and `file` instance that way. `_source_fetcher` (`<connection>.<unit>`) and `store` still tell the units apart, and they tell apart two instances sharing a `topic`.

An output route that names one destination stamps the rows it matches with
that destination's `_source`, so they land in its table, and the dump's
`begin` and `end` frames keep the unit's topic. Neither table then holds a
snapshot that reassembles.

## Oversize rows

A row longer than `oversize.max_record_bytes` (the deployment's `oversize:` block in `config.example.yaml`) becomes an `oversize` stub that takes the next `seq` so the count still reconciles. The row goes to the dead-letter queue with the reason, its nested JSON unwrapped where `unwrap_nested_json` applies. By default only Kafka's copy is cut ([delivery.md](../delivery.md#how-it-works), step 4). An oversize row of an incremental unit (no envelope) goes to the DLQ and is skipped. With no DLQ configured the row is dropped because holding the checkpoint for it would stall the unit for ever. It's counted in `pipeline_dead_letters_dropped_total{reason="too_large"}` and logged as an error naming the row (at most one line every 10 seconds a connection). The tick's `oversize` count includes it.

## Rejected rows

A row whose JSON can't be stamped ([delivery.md](../delivery.md#interfaces)) goes to the dead-letter queue as fetched, and an `oversize` stub takes its `seq`. The tick's `refused` count includes it, and its `oversize` count doesn't. With no DLQ configured the row is dropped and counted in `pipeline_dead_letters_dropped_total{reason="unstampable"}`.

## Consuming a snapshot

Frames may arrive in any order and more than once (at-least-once delivery).
A snapshot is not complete until its `end` has arrived and every `seq` in
`0..row_count` is present as a `row` or an `oversize` stub. `end` seen with a
`seq` missing is truncated, and no `end` is open. The `Reassembler` in
`crates/core/src/envelope.rs` is that check as code: feed it frames, ask its
status by `snapshot_id`, and take the rows of a complete snapshot in `seq`
order (stubs counted for completeness and excluded from the rows).

## Metrics

| Metric | Labels | Meaning |
| --- | --- | --- |
| `dfe_fetcher_snapshots_total` | `store`, `status` (`complete`, `aborted`) | snapshots closed with an `end`, and dump ticks that failed before one |
| `dfe_fetcher_snapshot_rows_total` | `store` | `row` frames and `oversize` stubs emitted |
| `dfe_fetcher_snapshot_rows_oversize_total` | `store` | `oversize` stubs emitted for rows over the size limit |

The names are declared in `crates/core/src/metric_names.rs`.

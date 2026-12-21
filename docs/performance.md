<!-- Project:   dfe-fetcher                         -->
<!-- File:      docs/performance.md                  -->
<!-- Purpose:   Instruction counts for the fetcher's intake path -->
<!-- Language:  Markdown                              -->
<!--                                                  -->
<!-- License:   BUSL-1.1                          -->
<!-- Copyright: (c) 2026 HYPERI PTY LIMITED           -->

# Performance counts

The `instr` bench counts the instructions an operation of the fetcher's intake path costs, on fixed fixtures and one quiet host. It also holds the Criterion benches. Every count table shares this provenance:

- CPU: x86_64, a 12th-generation Intel Core mobile CPU with performance and efficiency cores, the run pinned to one logical CPU on each of two performance cores, their SMT siblings idle. DFE's default nodes are arm64 and there is no arm64 bench host, so there are no arm64 counts.
- Host for the current rows: none. No quiet-host `table` run has counted these arms yet, so the tables carry no counts.
- Build: the `bench` profile, which is the release profile's opt-level 3 and one codegen unit with thin LTO and unwinding panics. The shipped release build adds fat LTO, PGO and BOLT and aborts on panic, so a count here is not the shipped binary's.
- Allocator: jemalloc, as the release build links it.
- Runner: Gungraun and `gungraun-runner` at the version `Cargo.lock` resolves, recorded with each row.
- Backend and event: Gungraun's perf backend in direct mode, counting `instructions:u`. That is every userspace instruction any thread of the process runs between the start and the end of an arm's iterations.

## Running the instruction counts

The bench is the `instr` target of `crates/dfe-fetcher-bench`, a member the shipped build never builds. On the quiet bench mule, in this order:

1. Take the lease, `hyperi-ai coord lease take bench-<mule> --mode exclusive`, and read `hyperi-ai coord lease show`.
2. Check the 1-minute load average is under 0.1.
3. Build unpinned: `cargo bench -p dfe-fetcher-bench --bench instr --no-run`.
4. Pick one logical CPU on each of two physical performance cores (`/sys/devices/cpu_core/cpus`, cores from the `lscpu -e` CORE column) and leave their SMT siblings idle.
5. Warm both together for 45 s, one `taskset -c <cpu> timeout 45 sh -c 'while :; do :; done'` on each.
6. Run pinned to both, with `perf` on `PATH` and the `gungraun-runner` `Cargo.lock` resolves (`hyperi-ci bench install-runner`).
7. Read `hyperi-ai remote who --host <mule>` each minute of the run and `coord lease show` after it, then release the lease.

An agent sends steps 2 to 6 as one `hyperi-ai remote run --quiet -- <cmd>` job. The `bench:` block in `.hyperi-ci.yaml` names the target for the `hyperi-ci bench` verbs. `hyperi-ci bench table --before <rev> --after <rev> --build-only --out <dir>` builds both revisions into one bundle, `--wait-load <dir> --cpus <a>,<b>` waits for a quiet host and warms the CPUs, and `--reuse <dir> --cpus <a>,<b>` reads both sides in three ABBA blocks and writes `table.tsv`. A repo with no baseline adds `--first-baseline` to the build and the read. Without the verbs:

```bash
taskset -c <a>,<b> cargo bench -p dfe-fetcher-bench --bench instr -- --default-tool=perf --nocapture
```

perf's `cpu_core` and `cpu_atom` lines are summed. The harness is `bench-harness`, a dev-dependency on bench-harness-rs at the rev `crates/dfe-fetcher-bench/Cargo.toml` pins. Fixtures come from `BENCH_FIXTURES`, else `corpus` beside the executable, else `crates/dfe-fetcher-bench/benches/instr/fixtures` when cargo started the bench.

Each arm's setup warms one step and checks its records against the fixtures, with the stamp's two timestamps masked. The arm's digest, the bytes of one step, is committed in its workload's `DIGESTS` because the harness reads it before any fixture is open. A unit test holds each digest to the fixtures, so a fixture change fails `cargo nextest run -p dfe-fetcher-bench` with the new value. Teardown checks the count is N x B, the bytes the steps made and the thread set, then appends one `BENCH_ROW` JSON line, record `observed`, to the file `BENCH_ROWS_FILE` names. The row's `cpus` has the pinned CPUs, their SMT siblings and their `/proc/stat` ticks across the counted run.

With `BENCH_ROWS_FILE` set, a run not pinned to two physical cores stops in setup. With it unset, the checks still run, no row is written and stderr says so. The run writes an `inventory` row an arm to `instr-inventory.jsonl` in Gungraun's home, `target/gungraun` under cargo. Rows the bench host counts under a confirmed lease go in [performance.tsv](performance.tsv), one row an arm a revision. The fixtures and how their expected files are made are in [the fixtures README](../crates/dfe-fetcher-bench/benches/instr/fixtures/README.md).

## Techniques

Techniques that won on a W bench, carried to the rest of the code. None yet: a row needs a conclusive win against a baseline.

| Technique | What it does | Where it won | Gain | Code it needs |
|---|---|---|---|---|

## Tried and lost

None yet.

| Technique | Where | What it cost |
|---|---|---|

## Workloads

W1 is one REST response of B = 100 Azure Activity Log style events under a `value` array, cycled from 4 events (`benches/instr/fixtures/w1/events.ndjson`), taken one stage further by each arm in the order the driver runs them. The stamp names the DFE source `azure_activity`, the fetcher source `azure.activity` and the org `acme`.

| Arm | Adds | Path | N | B | Unit | Instructions a batch | CPU time | Revision | Fixture fingerprint | Standing | Cold | Runs |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `control_copy_batch_b100` | A copy of each event, the drift check no fetcher change touches | control | 10,000 | 100 | batch | - | - | - | - | none | no | none |
| `frame_batch_b100` | The `json_at` decoder reading the rows at `/value` | json_at | 10,000 | 100 | batch | - | - | - | - | none | no | none |
| `stamp_batch_b100` | The fetcher's stamp on each row: its two timestamps, the source names and the org | json_at, stamped | 10,000 | 100 | batch | - | - | - | - | none | no | none |
| `outbound_batch_b100` | Each stamped row wrapped for its topic | json_at, stamped, outbound | 10,000 | 100 | batch | - | - | - | - | none | no | none |
| `batch_batch_b100` | The rows buffered by the batcher and the batch taken | json_at, stamped, outbound, batched | 10,000 | 100 | batch | - | - | - | - | none | no | none |

The arms run on one thread with no runtime. The pipeline state has no output and no dead-letter queue, so the stamp is the production `enrich_record_with` over a state that sends nothing. Outside every arm: the HTTP request and response, the pager, the [CEL](https://cel.dev/) row rules, the checkpoint, and the emitter's send to the transports.

W1 path files: `crates/rest/src/decode/mod.rs` (`Decoder::frame_page`), `crates/core/src/frame.rs` (`split_array`), `crates/fetcher/src/pipeline/mod.rs` (`enrich_record_with` and its stamp) and `crates/core/src/batch.rs` (`Batcher`).

W2 is one CSV file page of a header and B = 100 rows, cycled from 8 rows (`benches/instr/fixtures/w2/rows.csv`, two with quoted fields), taken one stage further by each arm as W1's are. The stamp names the DFE source `file_audit` and the fetcher source `file.audit`.

| Arm | Adds | Path | N | B | Unit | Instructions a batch | CPU time | Revision | Fixture fingerprint | Standing | Cold | Runs |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `control_copy_batch_b100` | A copy of each framed row, the drift check no fetcher change touches | control | 10,000 | 100 | batch | - | - | - | - | none | no | none |
| `frame_batch_b100` | The CSV decoder writing each record as a JSON object keyed by the header | csv | 10,000 | 100 | batch | - | - | - | - | none | no | none |
| `stamp_batch_b100` | The fetcher's stamp on each row | csv, stamped | 10,000 | 100 | batch | - | - | - | - | none | no | none |
| `outbound_batch_b100` | Each stamped row wrapped for its topic | csv, stamped, outbound | 10,000 | 100 | batch | - | - | - | - | none | no | none |
| `batch_batch_b100` | The rows buffered by the batcher and the batch taken | csv, stamped, outbound, batched | 10,000 | 100 | batch | - | - | - | - | none | no | none |

Outside every arm: the file read and the tail's offsets, the checkpoint and the same stages as W1.

W2 path files: `crates/rest/src/decode/mod.rs`, `crates/core/src/frame.rs` (`csv_rows`), and W1's `crates/fetcher/src/pipeline/mod.rs` and `crates/core/src/batch.rs`.

W3 is one REST response of B = 100 events under a `value` array, cycled from 4 events that each carry a key the fetcher writes (`benches/instr/fixtures/w3/events.ndjson`), so the stamp rebuilds the record and parks the provider's value as `<key>_original`. `dfe_fetcher_reserved_key_rewrites_total` counts each rebuild.

| Arm | Adds | Path | N | B | Unit | Instructions a batch | CPU time | Revision | Fixture fingerprint | Standing | Cold | Runs |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `control_copy_batch_b100` | A copy of each event, the drift check no fetcher change touches | control | 10,000 | 100 | batch | - | - | - | - | none | no | none |
| `frame_batch_b100` | The `json_at` decoder reading the rows at `/value` | json_at, clashing | 10,000 | 100 | batch | - | - | - | - | none | no | none |
| `stamp_batch_b100` | The reserved-key rewrite: each clashing key replaced and parked, and the timestamps, source names and org written | json_at, clashing, stamped | 10,000 | 100 | batch | - | - | - | - | none | no | none |
| `outbound_batch_b100` | Each rebuilt row wrapped for its topic | json_at, clashing, stamped, outbound | 10,000 | 100 | batch | - | - | - | - | none | no | none |
| `batch_batch_b100` | The rows buffered by the batcher and the batch taken | json_at, clashing, stamped, outbound, batched | 10,000 | 100 | batch | - | - | - | - | none | no | none |

W3 runs W1's stages on other records. The stamp arm is the comparison for W1's: both take `enrich_record_with`, and W1's append path allocates once while this rewrite parses the record's keys.

W3 path files: W1's, with `crates/fetcher/src/pipeline/mod.rs` (`rewrite_reserved_keys`) the code it exists for.

## Criterion benches

The `pipeline` bench in `crates/fetcher` times, not counts, four paths:

| Bench group | What it times |
|---|---|
| `enrich_record` | The stamp on one record of 100 B, 1 KB and 10 KB, on a body of 100 NDJSON records, and on 1,000 records |
| `csv_rows` | The CSV framer over a page of 1,000 rows |
| `cel_filter` | A CEL row rule on a three-field context |
| `file_cursor` | One cursor write and read through the file store |

```bash
cargo bench -p dfe-fetcher --bench pipeline
```

The `grippo_rows` bench in the same crate times framing, splicing and the stamp on the paths grippo took over, each beside an unchanged control.

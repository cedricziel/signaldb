---
audience: contributor
type: how-to
status: living
sources:
  - src/common/benches/**
  - src/writer/benches/**
  - tests-integration/benches/**
  - scripts/run-benches.sh
  - scripts/measure-log-page-scans.py
  - scripts/render-bench-summary.py
  - .github/workflows/benchmarks.yml
  - .github/workflows/ci.yml
---

# Benchmarking

SignalDB ships a set of [Criterion](https://bheisler.github.io/criterion.rs/book/)
micro-benchmarks covering the hot paths that performance work keeps
touching: OTLP decode, WAL encoding, the Iceberg append, schema
materialization, compaction, and the querier read paths (both raw scan cost
and the full querier service). This page is how to
run them, how to compare a branch against `main`, and where the nightly trend
lives.

> **What the numbers mean.** Every bench runs against in-memory catalogs and
> object stores on a single machine. They measure CPU, planning, encoding,
> and commit-protocol cost — not S3 latency, not network, not a loaded
> cluster. Treat them as a **relative regression signal** ("did this change
> make it worse?"), never as sizing guidance or a production latency claim.

## Latest nightly results

The nightly workflow appends every run to the
[`benchmark-data`](https://github.com/cedricziel/signaldb/tree/benchmark-data)
branch and this table is regenerated from it when the docs site is built.
Full per-benchmark trend charts: [cedricziel.github.io/signaldb/benchmarks](https://cedricziel.github.io/signaldb/benchmarks/).

<!-- bench-summary:start -->

No nightly results have been published yet.

<!-- bench-summary:end -->

## What is benchmarked

All benches live behind a per-crate `benchmarks` feature (`harness = false`
Criterion targets) so they never enter a normal build. Two CI guards cover
them on every core PR:

- **Compile.** CI's clippy step (`--all-targets --all-features`) builds them,
  so a bench that stops compiling fails `Check & Lint`.
- **Run once.** The `Bench smoke (Criterion --test)` job in `ci.yml` runs
  every bench body once in Criterion's test mode (no measurement), so a bench
  that panics fails the PR instead of the nightly. It is not a required
  check. Reproduce it locally with:

```bash
cargo test --profile ci-test --workspace --all-features --bench '*' --no-fail-fast
```

For an authenticated ingest-to-query check against the built binary, use
`python3 scripts/test-default-monolith.py target/release/signaldb` with the
default ports free. This is the monolithic deployment test in CI. Its polling
interval and startup time make it unsuitable for measuring query latency.
The separate **OTLP to Tempo through Compose** CI job verifies a trace
round trip with PostgreSQL and MinIO. Its polling also includes time spent
waiting for the writer to flush.

| Crate               | Bench target                  | Measures                                                                                                                                          |
| ------------------- | ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| `common`            | `ingest_and_wal`              | Acceptor CPU per OTLP trace request: protobuf decode + OTLP→Arrow; WAL `record_batch_to_bytes`/`bytes_to_record_batch` round-trip                 |
| `common`            | `signal_decode`               | Same decode + convert for logs and metrics requests                                                                                               |
| `writer`            | `schema_transform_benchmarks` | `transform_trace_v1_to_v2` — the wire→storage materialization plan                                                                                |
| `writer`            | `iceberg_benchmarks`          | `IcebergTableWriter::append_batches_with_marker` across batch sizes, multi-batch commits, and concurrent tenants; writer creation cost separately; `ingest_sort` isolates the per-commit-group sort by the declared key on in-order and shuffled input |
| `tests-integration` | `querier_read_paths`          | Trace lookup by id (unbounded, time-windowed, via a point index, and with/without the Parquet footer cache) and the trace-groups listing over a seeded Iceberg table; `recent_first_topk` times `ORDER BY timestamp DESC LIMIT n` over sequential files in every attestation state and prints what each scan opened and pruned (see [Declared sort orders](#declared-sort-orders-what-the-benchmark-shows)) |
| `tests-integration` | `querier_service_read_paths` | The real querier (`QuerierFlightService::do_get` with router ticket formats): bloom-pruned `find_trace` with and without a time hint, `search_traces`, a PromQL range query (lowered to the Query IR) and a LogQL line filter through the actual engines |
| `tests-integration` | `compaction`                  | `CompactionExecutor::execute_candidate` rewriting a set of small files                                                                            |
| `tests-integration` | `trace_index_scaling`         | Point lookup against a prefix-sharded Parquet index at 10k → 1M traces, [cold trace lookup](#cold-trace-lookup) and [index ingest cost](#index-ingest-cost)                                                            |

The inputs come from shared fixtures: `common::testing::sample_trace_request`
and friends for OTLP payloads, and `tests_integration::generators` for seeded
Iceberg tables. Reuse those rather than hand-building data in a new bench.
Signal tables use the typed attribute layout, so a writer that seeds one needs
a `TypeAuthority`: use `tests_integration::test_support::writer_with_type_authority`
rather than a bare `IcebergTableWriter::new`.

## Running locally

```bash
# Everything, with Criterion's HTML report under target/criterion/report/
scripts/run-benches.sh

# One crate
scripts/run-benches.sh -p writer

# One target directly
cargo bench -p common --features benchmarks --bench ingest_and_wal
```

`scripts/run-benches.sh` discovers `[[bench]]` targets through
`cargo metadata`, so a new bench only needs its `Cargo.toml` entry. Anything
after `--` is passed to Criterion; a quick smoke run looks like

```bash
scripts/run-benches.sh -p common -- --warm-up-time 0.5 --measurement-time 1 --sample-size 10
```

Close other heavy processes first: the writer and querier benches are
sensitive to CPU contention, and Criterion will happily report a 30% "change"
that is your IDE indexing.

## Comparing a branch against main

Criterion baselines make an A/B comparison two commands:

```bash
git switch main
scripts/run-benches.sh -- --save-baseline main

git switch my-branch
scripts/run-benches.sh -- --baseline main
```

The second run prints each benchmark's change against the saved baseline
with a significance verdict (`No change in performance detected` /
`Performance has improved` / `Performance has regressed`). Baselines are
stored under `target/criterion/<bench>/<baseline>/` and survive `cargo
clean`-free rebuilds; use `--save-baseline` with a branch name so several can
coexist.

For a PR that claims a performance win, paste the relevant `--baseline main`
lines into the description — see #1245 for the pattern.

## Nightly trend

`.github/workflows/benchmarks.yml` runs the full suite once a night (and on
`workflow_dispatch`) in release mode on a single runner, feeds Criterion's
`--output-format bencher` output to
[github-action-benchmark](https://github.com/benchmark-action/github-action-benchmark),
and pushes the accumulated series to the `benchmark-data` branch under
`dev/bench/`. The docs build copies that directory into the site as
[cedricziel.github.io/signaldb/benchmarks](https://cedricziel.github.io/signaldb/benchmarks/) and regenerates the table above with
`scripts/render-bench-summary.py`.

The workflow points `CRITERION_HOME` at the runner's temp directory so
Criterion's own data never lands in the cached `target/`. rust-cache strips
the files but not the directories from `target/criterion/` before saving, and
a restored tree of empty `base/` directories makes Criterion attempt a
baseline comparison, fail, and print the error into the bencher output the
next step parses.

An `alert-threshold` of 150% flags a benchmark whose mean is 1.5× the
previous run in the job summary. It does not fail the workflow yet: shared
runners are noisy, and the threshold needs a few weeks of observed variance
before it becomes a gate.

## Cold trace lookup

```bash
cargo bench -p tests-integration --features benchmarks --bench trace_index_scaling -- cold_trace_lookup
```

This prototype compares timestamp-first and trace-ID-first layouts of the
same 30 days of local Parquet data. Each hour has one file with four row
groups of 64 spans. Every iteration starts a fresh DataFusion session with
an explicit schema and planning-time statistics collection disabled. The
OS page cache can stay warm. Timings include planning and the index query
where applicable. The scan reports printed before timing cover span files
only.

The full scan visits all 720 hours. The indexed lookup reads the matching
one of 16 prefix shards, combining a sorted base file and an append file
with a replayed posting and a late posting. It scans the listed hours plus
the two newest hours. One target hour overlaps that window, so four span
files should be reached. All four cases must return the same three exact
timestamps, including the hour found only in the append file.

On DataFusion 56 the deterministic fixture produced these span scan counts.

| Physical order | Lookup | Files reached | Groups skipped by statistics | Additional groups skipped by bloom filters | Groups left after both |
| --- | --- | ---: | ---: | ---: | ---: |
| Timestamp first | Full | 720 | 0 | 2,799 | 81 of 2,880 |
| Trace ID first | Full | 720 | 2,177 | 681 | 22 of 2,880 |
| Timestamp first | Indexed | 4 | 0 | 12 | 4 of 16 |
| Trace ID first | Indexed | 4 | 12 | 1 | 3 of 16 |

Statistics run before bloom filters. In the full scan, sorting by ID lets
statistics reject 2,177 groups early. Bloom filters already reject most
nonmatching groups in timestamp order, so the net difference after both
filters is 59 groups. With the index it is just one group. Only the index
reduces the number of span files reached in this fixture.

The prototype uses Hive directories
to model partition pruning. It leaves the Iceberg sort order and the
recent-first benchmark unchanged. It measures neither Iceberg commit cost
nor the ingest threshold for enabling an index by default.

## Index ingest cost

```bash
cargo bench -p tests-integration --features benchmarks --bench trace_index_scaling -- trace_index_ingest
```

Each iteration starts with empty tables in an in-memory Iceberg catalog.
Both arms send ten successive commits of 1,024 spans through the trace
writer. Each commit contains four spans per trace for 256 distinct trace IDs
in one event hour. The indexed arm derives the sorted, distinct ID/hour
pairs and commits the bloom-filtered companion table before each trace
commit. Timing includes both commits and excludes fixture setup and final
manifest checks. The checks require 10,240 live spans and, for the indexed
arm, 2,560 live postings. The indexed arm uses `[trace_index].enabled` in
the production writer. This includes fresh catalog reads, verification of
the index snapshot and staging the span files concurrently with the index
append. The original prototype ran the two writes sequentially and did
not verify the index append until the end of each iteration.

The pinned Iceberg Arrow writer implements truncation only for integers.
The production writer materializes the first hex digit as a third column and uses
identity partitioning. That adds some encoding cost compared with native
string truncation. It verifies all 16 files are written per cycle.
It measures the file and commit overhead of this fan-out, without measuring
prefix pruning, WAL processing or remote storage latency.

Compare the central Criterion throughput estimates in spans per second.
The 10% default-on limit requires `index_first / spans_only >= 0.90`.
For elapsed time per commit cycle, divide each iteration time by ten.

Three optimized runs of the original prototype on a shared x86-64 builder measured a median paired
throughput loss of **37.35%**, above the limit. Each run used ten
samples per arm, spans alone first, with three seconds of warm-up and a
ten-second measurement target. The bench profile used optimization level 2,
16 codegen units and LTO disabled to fit the builder. Repeat on representative
storage before deciding whether to enable the index by default.

| Run | Spans alone (spans/s) | Index first (spans/s) | Throughput loss |
| --- | ---: | ---: | ---: |
| 1 | 222,346 | 139,289 | 37.35% |
| 2 | 222,286 | 139,013 | 37.46% |
| 3 | 223,345 | 141,674 | 36.57% |

The production writer measured a **58.25% median paired throughput loss**
using the same profile and sample settings on a heavily shared builder.
Load varied substantially even within a run. In run 3, the indexed arm's
throughput interval spanned 18,903 to 60,841 spans/s. These results do
not establish a performance difference from the prototype. All three
paired estimates exceed the 10% limit, so the index stays off by default.

| Run | Spans alone (spans/s) | Index first (spans/s) | Throughput loss |
| --- | ---: | ---: | ---: |
| 1 | 40,218 | 16,791 | 58.25% |
| 2 | 44,265 | 23,765 | 46.31% |
| 3 | 124,235 | 23,938 | 80.73% |

## Declared sort orders: what the benchmark shows

`querier_read_paths`'s `declared_ordering` group is the measurement gate of
the declared-sort-orders work (#936, #1317). It seeds one traces table of 60
sequential ingest files (1,000 spans each, two minutes apart, one row group
per file, 2.5 MB) twice — once through ingest, so every file attests the
declared `(timestamp, trace_id)` order, and once through the plain write path,
so none does — and runs three ordered shapes against the querier's real
session. Before timing, it prints what each scan did, from DataFusion's own
metrics, because wall-clock alone cannot tell an elided sort from a quiet
machine. These are the numbers from the run that closed #1317 (in-memory
object store, warm footer cache, 4 vCPUs):

| Shape                                      | Files               | Reached | Pruned | Read | Bytes   | Sort   | Time    |
| ------------------------------------------ | ------------------- | ------: | -----: | ---: | ------: | ------ | ------: |
| `ORDER BY timestamp DESC LIMIT 20`         | attested            |      60 |     56 |    4 |  23,641 | kept   | 13.3 ms |
|                                            | attested, split off |      60 |     58 |    2 |  11,820 | kept   | 13.2 ms |
|                                            | unattested          |      60 |     59 |    2 |  11,820 | kept   | 12.0 ms |
| `ORDER BY timestamp ASC LIMIT 20`          | attested            |       4 |      0 |    4 |  23,641 | elided | 10.6 ms |
|                                            | attested, split off |       2 |      0 |    2 |  11,824 | elided | 10.2 ms |
|                                            | unattested          |      60 |     58 |    2 |  11,817 | kept   | 12.1 ms |
| `ORDER BY timestamp ASC` (all 60,000 rows) | attested            |      60 |      0 |   60 | 354,626 | elided | 20.9 ms |
|                                            | attested, split off |      60 |      0 |   60 | 354,626 | elided | 26.7 ms |
|                                            | unattested          |      60 |      0 |   60 | 354,626 | kept   | 25.4 ms |

"Reached" counts files the scan got as far as preparing to open; "pruned"
counts the reached files it then skipped whole on their statistics without
reading them; "read" is the rest, one row group each in this layout; "split
off" is `[querier.datafusion].split_file_groups_by_statistics = false`. The
pruned/read split of a TopK arm moves by one file between runs: the dynamic
filter tightens as partitions race to fill the heap.

### Recent-first limits after #1464

On DataFusion 56, the querier can reverse the tail of each ascending
partition. These measurements use the same 60-file fixture on eight CPUs,
with a warm in-memory store and Criterion's quick mode in the dev profile.
Compare timings within this run only. The table above records the older
release build on four CPUs.

| `ORDER BY timestamp DESC LIMIT 20` | Files reached | Row groups read | Bytes scanned | Sort | Time |
| --- | ---: | ---: | ---: | --- | ---: |
| Attested before the change | 60 | 4 | 23,641 | TopK | 50.8 ms |
| Attested after the change | 8 | 8 | 47,284 | elided | 43.7 ms |
| Attested with grouping disabled | 60 | 6 | 35,467 | TopK | 50.9 ms |
| Unattested | 60 | 5 | 25,737 | TopK | 45.8 ms |

The new plan reached one file per partition and avoided the TopK heap.
It decoded more bytes in this run because the old dynamic filter could
skip some partitions' data after finding newer rows elsewhere. The benchmark
checks that all arms return identical keys. To reproduce the comparison, run
the following on each revision.

```bash
cargo bench --profile dev -p tests-integration --features benchmarks --bench querier_read_paths -- declared_ordering/recent_first_topk --quick
```

### Other observations from the original release benchmark

- **Oldest-first (`ASC`) is where attestation pays.** The request matches the
  declared order, so the attested scan declares it, the sort is elided, and
  the limit stops the scan after the first file of each group: 4 files reached
  instead of 60. On an object store each of those 56 unreached footers is a
  round-trip the query never makes; in memory it is the ~1.5 ms between the
  arms.
- **A full ordered scan elides the sort outright.** Attested: rows stream out
  in file order. Unattested: 60,000 rows are sorted first. The difference is
  the sort itself (~4.5 ms here, and the sort's memory).
- **Every timing includes ~10 ms of planning** — the Iceberg provider reads
  manifests and builds the scan on every query — which is why the ratios
  look small next to the I/O ratios. The rows are the same across arms; the
  bench asserts it.

The write-path cost of the sort that makes attestation possible is
`iceberg_benchmarks`'s `ingest_sort` group: the columnar sort of one commit
group by the table's key, on the same `metrics` batches
`single_batch_writes` appends. Ingest's usual input arrives close to time
order, which is the cheap case; a shuffled group is the expensive one.

| Rows    | Append (`single_batch_writes`) | Sort, in order | Sort, shuffled |
| ------: | -----------------------------: | -------------: | -------------: |
|   1,000 |                         4.6 ms |          75 µs |         111 µs |
|  10,000 |                        15.3 ms |         748 µs |        1.45 ms |
| 100,000 |                       125.6 ms |        20.0 ms |        35.6 ms |

The sort is 2–5% of the append for the commit groups ingest actually forms
(thousands of rows) and reaches 16% (in order) to 28% (shuffled) only at
100,000-row groups, where the append is already 125 ms. It is bounded by the
group, not the table.

## Log page scan cost

Run `uv run scripts/measure-log-page-scans.py` from the repository root.
It sums DataFusion 56's Parquet `bytes_scanned` over eight 512-row pages
with `fields` set to `["timestamp", "severity_text"]`. The script models
the keyset sort and one-row lookahead directly in DataFusion. It checks
that both walks return all 4,096 projected rows in descending timestamp order.

| Final log tie-breaker | Bytes scanned over the walk |
| --- | ---: |
| Signed FNV-1a hash of `body` (current order) | 39,841,241 |
| No body hash (experimental) | 38,600 |

The fixture uses one Zstandard-compressed Parquet file with 512 rows per
row group and 4 KiB of random hex per body. Unique timestamps and constant
secondary keys isolate the cost of reading bodies when no ties occur.
Compression, row group layout and pruning change the totals. This measures
scan bytes only, excluding service latency and cursor encoding.

We keep the hash for narrow projections. With 15,000 distinct lines sharing
all earlier keys, dropping it would create one group larger than the default
`page_max_tie_rows` of 10,000. A strict cursor past a partial group would
skip the remaining lines. File positions can change during compaction, and
hashing only at a boundary would require another scan to resolve that group
and resume within it.

## Adding a bench

1. Put the file under the owning crate's `benches/` (or `tests-integration/benches/`
   when it needs the writer to seed a table plus the querier or compactor).
2. Add a `[[bench]]` entry with `harness = false` and
   `required-features = ["benchmarks"]`.
3. Use `Throughput::Elements` for per-record work, `iter_custom` when the
   measured operation mutates state that must be rebuilt outside the timed
   region (see `tests-integration/benches/compaction.rs`), and assert on the
   result once up front so the bench cannot silently time an empty scan.
4. Keep the header comment honest about what is and is not measured.
5. Add a row to the table on this page.

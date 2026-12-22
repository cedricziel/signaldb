---
audience: operator
type: how-to
status: living
sources:
  - src/common/src/iceberg/sort.rs
  - src/querier/src/flight.rs
  - src/querier/src/recent_first.rs
---

# Ordered Queries and Sort-Order Attestation

Every signal table declares a time-leading sort order, and every file producer
sorts its rows by it and records that fact on the files it writes. The querier
uses those recordings to skip sorting data that is already in order — which is
where "order by time, take the most recent _n_", the most common query shape in
observability, gets faster.

This page is for operators: what changes when you upgrade, how to tell whether
it is working, and how to turn it off. For the design, see
[Storage Layout](../architecture/storage-layout.md#declared-sort-order).

Tempo tag discovery sorts distinct names and values independently of
file order. Use the same time window for discovery and value lookups,
and preserve the [exact attribute key](../users/tempo-api-reference.md#tag-discovery-time-window),
including colons.

## What changes when you upgrade

**Nothing you have to do.** But something does change in how queries execute,
and it is worth understanding before you see it.

The engine option this depends on, `[querier.datafusion].split_file_groups_by_statistics`,
has been enabled by default for some time. It was **inert**: no file recorded
whether its rows were sorted, so there was nothing for the option to act on and
every ordered query sorted its input.

Once a version that records the ordering is running, newly written files carry
that record, and ordered queries over them **stop performing sorts they used to
perform**. The option did not change. What changed is that it finally has
something to act on.

Files written by older versions carry no record. They are read as unsorted,
which is correct rather than merely safe: a single unrecorded file in the range
a query touches withdraws the ordering claim for that whole range, so the query
sorts exactly as it did before. Those files converge as compaction rewrites
their partitions. There is no backfill job and nothing to run by hand.

## Why this is worth watching

The saving comes from the engine trusting what a file says about itself. A file
that claims to be sorted when it is not does not make a query slow — it makes
it **wrong**, silently: the engine drops a sort it believed was redundant and
returns rows in the wrong order, with no error anywhere.

The system is built so that cannot happen — a producer that cannot guarantee
the order writes its files without the claim, and debug builds re-check the
sort before claiming it — and there is a permanent regression test that
compares ordered results against an independently computed answer. But it is
the reason to treat a suspicious ordering result as a serious bug report rather
than a performance question.

## How to tell it is working

Ask for an execution plan on a query ordered the way the files are, oldest
first:

```sql
EXPLAIN SELECT timestamp, trace_id FROM traces
WHERE timestamp > now() - INTERVAL '1 hour'
ORDER BY timestamp ASC LIMIT 20;
```

- The scan reports `output_ordering=[...]` → the files in range carry the
  record.
- No `SortExec` above the scan → the sort was skipped. This is the win.
- A `SortExec` is present → some file in range carries no record (expected for
  data written before the upgrade), or the files' time ranges overlap so
  reading them in sequence would not be ordered. Both are correct behavior, not
  a fault.

Compacting the partitions in question converges the first case.

For `ORDER BY timestamp DESC LIMIT 20`, look for `ReverseLimitExec` above
the ascending scan. In each ordered partition the querier uses exact file
row counts to select enough trailing files to supply 20 rows. It reads those
files in their original order, reverses the last 20 rows, and merges the
partitions newest first. Under `EXPLAIN ANALYZE`, older files omitted from
the plan never register a footer read or a pruning event.

This path requires a direct unfiltered Parquet scan with a verified ascending
timestamp order. The limit must fit in the configured batch size, which bounds
the rows buffered per partition. When reversing the order would place nulls
at the wrong end, the querier also needs proof that no timestamps are null.
Expect DataFusion's `SortExec: TopK` for filtered scans, additional sort keys,
or missing ordering or row-count evidence. Its dynamic filter can still prune
files using statistics. See the measured plans in
[Benchmarking](../contributing/benchmarking.md#declared-sort-orders-what-the-benchmark-shows).

## Trace lookups without a time range

The optional [trace ID index](table-provisioning.md#optional-trace-id-index)
preserves timestamp-first ordering on `traces`. For an exact lookup without
time hints, the querier loads the companion from the same namespace as the
pinned trace table. It checks snapshot coverage before reading distinct
event hours from the matching prefix and trace ID.

The span scan includes every matching cold hour, every hour before the
coverage boundary and the hot window rounded out to whole UTC hours.
The exact ID filter still applies to every row. Explicit time hints keep
their existing bounds. The index is off by default.

An unavailable or unseeded index, a gap in snapshot coverage or a read
error causes a full scan. More than 64 distinct cold hours also triggers
a full scan to bound the filter size. The querier logs a warning and
increments `signaldb.query.trace_index_fallbacks` for these cases.
Check [compactor coverage](compactor/troubleshooting.md#trace-index-coverage)
if the counter continues to rise after activation.

## Turning it off

```toml
[querier.datafusion]
split_file_groups_by_statistics = false
```

This disables the recent-first optimization and changes how the engine
groups files. An ascending query can still skip sorting if the original
groups already satisfy its order. No data is rewritten.

## Related

- [Storage Layout — declared sort order](../architecture/storage-layout.md#declared-sort-order)
  — the sort keys per signal and how attestation travels with a file.
- [Compactor operations](compactor/operations.md) — how compaction converges
  files written before the upgrade.
- [Compactor troubleshooting](compactor/troubleshooting.md#sort-order-and-ordering-attestation)
  — the log lines a partition emits when it has no declared order to honor.

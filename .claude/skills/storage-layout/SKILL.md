---
name: storage-layout
description: SignalDB storage layout - WAL directory structure, Iceberg catalog, object store paths, table types, segment lifecycle, and per-dataset storage overrides. Use when working with WAL, Iceberg tables, Parquet files, or storage configuration.
user-invocable: false
sources:
  - docs/architecture/storage-layout.md
  - src/common/src/storage.rs
  - src/common/src/wal/**
  - src/common/src/catalog_manager.rs
  - src/common/src/iceberg/**
  - schemas.toml
  - src/common/src/attrs/**
---

# SignalDB Storage Layout Reference

Read `docs/architecture/storage-layout.md` for the three-tier storage model
(WAL → Iceberg SQL catalog on SQLite or PostgreSQL → object store), object-store
path layout and backends, per-dataset storage overrides, Iceberg catalog/
namespace/pragma configuration, metadata retention, table types (traces, optional `trace_index`, logs,
`metrics` + `metric_exemplars`, profiles), the declared sort order and its
per-file attestation rule, per-signal Iceberg schemas, the typed attribute
layout (one-shot cutover), attribute storage tiers (typed maps, opt-in warm
index, promoted `attr_*` columns), materialized labels, Parquet bloom filters
and compression, the WAL directory/segment layout, and live-table schema
evolution (including why the legacy → typed hop is a drop-and-recreate, not an
evolution).

For entity history, read the Entity history section before changing writer
commit ordering. A WAL replay with a committed Iceberg marker still owes
the idempotent SQL projection before retirement. Preserve every digest
until `record_entities` has built the links as well as the latest instances.

Keep the monolith WAL flush runtime alive until both listener groups stop
and the final flush completes.

Read `docs/operations/wal-persistence.md` for WAL directory/segment layout,
record framing, entry structure, replay behavior (including retries on I/O errors,
corrupted-record handling, the pre-#932 single-WAL adoption, and `dead-letter/` artifact kinds),
write-integrity guarantees, writer delivery deduplication before replay,
atomic processed-entry checkpoints, flush retries
and backpressure, whole-segment reclamation, the instance cap,
and deployment sizing/capacity planning.

## Gotchas not fully covered by the docs

- A table marked `signaldb.resource_dictionary` needs `ResourceTable`
  inside any warm-index wrapper. Keep resource predicates above decoding
  and unwrap both layers when pinning trace index coverage.

- For trace index coverage, verify the pinned traces snapshot against
  a subsequently loaded companion with `trace_index::covers`. The time
  watermark alone cannot detect an old writer or a recreated table.

- Keep the trace index append and catalog verification ahead of the span
  commit. Its `prefix` is a materialized partition key while the Iceberg
  writer lacks string truncate. Preserve timestamp-first ordering on traces.

- `iceberg-rust`/`datafusion_iceberg`/`iceberg-sql-catalog` are git-pinned to
  a `cedricziel/iceberg-rust` fork rev: an upstream JanKaul/iceberg-rust `main`
  rev plus the sqlx 0.9 upgrade (declared sort orders have no crates.io release
  yet, and upstream is still on sqlx 0.8). Behaviors the docs attribute to a specific upstream
  PR (WAL-mode pragmas, delete-after-commit, encoded-bytes file-size rolling,
  sort orders) — cross-check the rev in `Cargo.toml` before assuming a
  published `iceberg-rust` has them.
- `[wal]`/`[schema]` TOML fields and their env-var forms are the
  `configuration` skill's job; this skill covers storage/WAL _behavior_, not
  the config surface.

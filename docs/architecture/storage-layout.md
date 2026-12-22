---
audience: contributor
type: explanation
status: living
sources:
  - src/common/src/storage.rs
  - src/common/src/entity_materialization.rs
  - src/common/src/wal/**
  - src/common/src/catalog_manager.rs
  - src/common/src/iceberg/**
  - schemas.toml
  - src/common/src/attrs/warm_index.rs
  - src/common/src/attrs/resource_dictionary.rs
  - src/common/src/config/mod.rs
  - src/writer/src/storage/iceberg.rs
  - src/writer/src/schema_transform.rs
  - src/querier/src/query/warm_index/probe.rs
  - src/common/src/schema/logical.rs
---

# Storage Layout Design

## Overview

SignalDB uses a three-tier storage model to balance durability, query performance, and operational flexibility:

```
┌─────────────────────────────────────────────────────────────────────┐
│                        Write-Ahead Log (WAL)                       │
│  Durability layer. Segmented files on local disk, per-tenant,      │
│  per-dataset, per-signal type. Data is buffered here before        │
│  being flushed to Iceberg tables.                                  │
└────────────────────────────┬────────────────────────────────────────┘
                             │ WalProcessor (background, 5s interval)
                             v
┌─────────────────────────────────────────────────────────────────────┐
│                      Iceberg SQL Catalog                           │
│  Metadata layer. SQLite-backed catalog named "signaldb" tracking   │
│  table schemas, snapshots, manifest lists, and partition specs.    │
│  Namespace = [tenant_slug, dataset_slug].                          │
└────────────────────────────┬────────────────────────────────────────┘
                             │ Table location pointers
                             v
┌─────────────────────────────────────────────────────────────────────┐
│                         Object Store                               │
│  Data layer. Parquet files + Iceberg metadata JSON files stored    │
│  in local filesystem, S3/MinIO, or in-memory backends.             │
│  Path = {base}/{tenant_slug}/{dataset_slug}/{table_name}/          │
└─────────────────────────────────────────────────────────────────────┘
```

## Object Store Layout

### Physical Directory Structure

All persistent data (Parquet files and Iceberg metadata) is stored in the object store configured via `[storage].dsn`. The path structure is:

```
{storage_base}/
  {tenant_slug}/
    {dataset_slug}/
      {table_name}/
        metadata/
          v1.metadata.json          # Iceberg table metadata
          snap-{id}.avro            # Manifest lists
          {uuid}-m0.avro            # Manifest files
        data/
          {uuid}.parquet            # Data files
```

### Concrete Example

With `dsn = "file:///.data/storage"`, tenant "acme" (slug `acme`), datasets "production" (slug `prod`) and "archive" (slug `archive`):

```
.data/storage/
  acme/
    prod/
      traces/
        metadata/
          v1.metadata.json
        data/
          00000-0-{uuid}.parquet
      logs/
        metadata/
        data/
      metrics/
        metadata/
        data/
      metric_exemplars/
        metadata/
        data/
    archive/
      traces/
        metadata/
        data/
  beta/
    staging/
      traces/
        metadata/
        data/
```

### Storage Backends

The `[storage].dsn` config accepts three URL schemes:

| Scheme      | Backend          | Example                 | Notes                                                        |
| ----------- | ---------------- | ----------------------- | ------------------------------------------------------------ |
| `file://`   | Local filesystem | `file:///.data/storage` | `LocalFileSystem` with prefix                                |
| `memory://` | In-memory        | `memory://`             | For testing only; data lost on restart. Monolithic mode only. |
| `s3://`     | S3-compatible    | `s3://localhost:9000/warehouse` | Endpoint and bucket. Credentials can come from the AWS environment. |

**Path resolution** (`storage_dsn_to_path()` in `src/common/src/storage.rs`):

- `file:///.data/storage` -> `.data/storage` (strips leading `/.` for relative paths, resolved against the working directory)
- `file:///tmp/data` -> `/tmp/data` (keeps absolute paths)
- `s3://localhost:9000/warehouse` -> kept as-is by the storage client. New Iceberg tables use `s3://warehouse/{tenant}/{dataset}/{table}` so readers can select the S3 store without persisting the endpoint or credentials.

`file://` storage directories are created automatically at startup (`ensure_file_dsn_dir()` in `src/common/src/storage.rs`), so a missing directory on a fresh checkout is not an error.

`memory://` is the default when `[storage].dsn` is unset. Each process gets its
own private store, so
[standalone services refuse to start with it](../operations/binaries.md#shared-storage-for-standalone-services).

### Per-Dataset Storage Override

Each dataset can optionally specify its own storage backend, enabling scenarios like:

- Production data on local NVMe for low latency
- Archive data on S3 for cost efficiency
- Test data in memory (monolithic mode only)

```toml
[[auth.tenants]]
id = "acme"
slug = "acme"

[[auth.tenants.datasets]]
id = "production"
slug = "prod"
# Uses global [storage].dsn (no override)

[[auth.tenants.datasets]]
id = "archive"
slug = "archive"
[auth.tenants.datasets.storage]
dsn = "s3://acme-archive/signals"    # Per-dataset override
```

The resolution chain in `Configuration::get_dataset_storage_config()` (`src/common/src/config/mod.rs`):

1. Check `dataset.storage` -- if `Some`, use it
2. Fall back to global `config.storage`

The Querier registers per-dataset object stores with DataFusion's runtime environment so it can read Parquet files from whichever backend each dataset uses.

## Entity history

The SQL catalog stores `entity_instances` in SQLite or PostgreSQL. The
primary key scopes a registry entity type and a canonical digest of its
identifying attributes to a tenant, dataset and physical source. Keeping
sources separate lets the router enforce signal read grants and the
compactor apply each table's retention cutoff independently. The table
stores the typed identity and description as JSON. It never combines
independent per-key statistics to invent an instance.

Writers group each commit by resource digest. They persist every observed
digest-to-tuple pair in `entity_resource_links` and update each distinct
instance once in the same SQL transaction. Links carry the source and
tenant/dataset scope of the instance. One digest can refer to multiple
types and multiple versions of a resource can identify the same tuple.
Only the latest description lives on the instance.
They use the tenant's preferred registry definition for each name. Missing,
null or empty identifying values and types without declared identifiers
produce no instance. A resource can describe multiple entities. The
`resource_identity` on an instance identifies its latest resource snapshot.
The digest lookup joins on the full scoped tuple key. Historical queries
can still read the original resource maps from telemetry. On upgrade the
catalog seeds an empty link table from the latest digest per instance.
Upgrade all writers to retain subsequent changes. Earlier overwritten
digests require telemetry replay and are not recovered at startup.

The writer verifies the Iceberg WAL marker before publishing history. A
failed SQL transaction leaves the WAL pending. Replay of a marked entry
repairs the projection before retiring the entry, without duplicating
telemetry. An upsert takes the earliest and latest event times and chooses
the description at the latest time, breaking ties by resource digest.
Retention removes a source's row once its last observation precedes the
cutoff. First seen remains the original time while an instance is active.
Dry runs preserve all rows. See [Entity history](../users/querying-ir.md#entity-history)
for the metadata read.

### Optional resource dictionaries

Set `[writer].resource_dictionary = true` only after upgrading all queriers
and compactors. The default is false. Leave it off when external Iceberg
clients read typed resource columns directly. They would see null maps
and tagged binary residue on packed rows. The writer commits the Iceberg
property `signaldb.resource_dictionary=v1` with the WAL marker so that a
reader of the new snapshot knows to decode it.

Traces, logs, metrics and profiles keep their original `resource_identity`.
A packed row references a row-group dictionary entry for the complete
typed resource and its original residue. The entry uses the binary
`resource_attributes_residue` column with prefix `ff 53 44 42 52 01` and
a CBOR pair of the scalar map and optional residue bytes. The leading
byte distinguishes this format from legacy CBOR maps. A dictionary
belongs to one Parquet row group. Parquet may fall back to plain pages
when a dictionary fills. The SQL catalog can expire or update its latest
description without changing the attributes returned by historical scans.

Packing skips batches with fewer than 16 rows, null maps, more than one
distinct snapshot per four rows, over 512 KiB of distinct payloads or
over 64 MiB of encoded data. Measure both size and query latency before
enabling this option. The warm index can prune files using resource tokens captured before packing.
Exact resource filters run after reconstruction, which
can require reading all five resource columns. Queries that only select
the digest or unrelated columns skip reconstruction.

## Iceberg Catalog

### Catalog Configuration

The Iceberg metadata catalog is a `SqlCatalog` (from `iceberg-sql-catalog`, built on sqlx's `Any` driver) named `"signaldb"`. It accepts either a SQLite or a PostgreSQL URI, configured via:

```toml
[schema]
catalog_type = "sql"
catalog_uri = "sqlite::memory:"          # In-memory (default, for dev/testing)
# catalog_uri = "sqlite:///.data/catalog.db"        # Persistent, single-node
# catalog_uri = "postgres://user:pass@host/dbname"  # Distributed: shared, CAS-capable catalog
```

PostgreSQL is required, not merely preferred, once writer, querier, and compactor run as separate processes committing against the same catalog: the compare-and-swap that the catalog's commit path relies on (`swap_metadata_location`) needs a database that actually serializes concurrent writers, and a SQLite file on shared/network storage does not guarantee that -- it is a single-node and dev/test option only, not a supported multi-process backend. No extensions or manual schema setup are required on PostgreSQL -- the catalog creates its own `iceberg_tables` and `iceberg_namespace_properties` tables (`create table if not exists`) the first time it connects, the same as it does for SQLite.

That `create table if not exists` runs in the pool's `after_connect` hook on _every_ new pooled connection, not only on the very first one -- and PostgreSQL's `IF NOT EXISTS` is not itself a lock against a concurrent `CREATE TABLE` of the same name (two sessions can both pass the existence check before either commits, then one loses a unique-constraint race on `pg_class`). Against a fresh PostgreSQL catalog, writer, querier, and compactor cold-starting at once each open a first connection and race this DDL, so an occasional "relation already exists" (or similar) failure on a process's very first catalog call is expected and transient there, not a sign of a broken catalog -- but each process's actual recovery path differs, and only two of the three retry automatically in-process:

- **Writer**: `CatalogManager::new` only builds the lazy pool, so a losing race there doesn't fail startup. `start_table_reconciler`'s later passes (`[writer].table_reconcile_interval`, disabled at `0`) retry the same catalog access and converge once the table exists.
- **Compactor**: retries across its lifecycle cycles the same way.
- **Querier**: `QuerierFlightService::new_with_catalog_manager` makes its first catalog call (`list_active_tenants`) as part of construction and propagates a failure with `?`, so a losing race here fails querier startup outright -- there is no in-process retry. Recovery is a process restart (the orchestrator's normal restart-on-failure policy) or a manual retry, not a retry loop internal to the querier.

Every connection the Iceberg catalog's pool opens for a SQLite URI gets three pragmas, set in two places (none of these apply to PostgreSQL -- `journal_mode`/`busy_timeout`/`synchronous` are SQLite-only concepts, and PostgreSQL connections get no extra session statements):

| Pragma                 | Set by                                                                        | Why                                                                                                                                                                                                                                                                                      |
| ---------------------- | ----------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `journal_mode = wal`   | the catalog itself ([#381](https://github.com/JanKaul/iceberg-rust/pull/381)) | WAL lets readers proceed during a write and makes each write cheaper, so concurrent trace/log commits don't serialize behind an exclusive rollback-journal lock and stall first-time table creation. Adds `-wal`/`-shm` sidecars next to `catalog.db`; a no-op on an in-memory database. |
| `busy_timeout = 30000` | the catalog itself ([#381](https://github.com/JanKaul/iceberg-rust/pull/381)) | sqlx's 5s default is short enough that a commit contending with a compaction gives up while the lock is still moving.                                                                                                                                                                    |
| `synchronous = normal` | SignalDB, via `sqlite_session_statements` (`src/common/src/iceberg/mod.rs`)   | Under WAL this skips an fsync per commit while staying crash-safe.                                                                                                                                                                                                                       |

Together these match what the service discovery catalog (`src/common/src/catalog.rs`) sets. Pragmas cannot be carried on the DSN — sqlx's SQLite URL parser rejects them as query parameters — so they have to be set on the connection; SignalDB reaches them through the catalog's session-statement support ([#386](https://github.com/JanKaul/iceberg-rust/pull/386)). Session statements run _after_ the catalog's own, so SignalDB could override a default if it ever needed to; today it only adds.

The pool connects lazily, so the pragmas (and, for PostgreSQL, the first real connection and table creation) are applied on first use rather than at construction. Nothing touches the database in between.

### Metadata retention

Every Iceberg commit writes a new `metadata.json`. To stop these accumulating without bound under continuous ingestion, SignalDB sets two properties on every table (`src/common/src/iceberg/table_manager.rs`):

- `write.metadata.previous-versions-max` — retain a bounded window of previous metadata files (default 100, configurable via `[writer].metadata_previous_versions_max`).
- `write.metadata.delete-after-commit.enabled = true` — delete metadata files aged out of that window on each commit.

The properties are applied at table creation, and `ensure_table` backfills any that are absent when it loads a pre-existing table (#959: tables created before the properties existed never pruned, so metadata accumulated forever). The backfill only adds missing keys — operator-set values are never overwritten — so it commits at most once per table; a commit lost to a concurrent-writer race is logged and retried on the next load. Note the backfill bounds growth going forward only: metadata files that already aged out of the metadata-log before the backfill are orphaned and need a one-time cleanup.

These are honored by the SQL catalog's delete-after-commit support ([JanKaul/iceberg-rust#382](https://github.com/JanKaul/iceberg-rust/pull/382)). This is safe because SignalDB queries only current snapshots (no metadata time-travel), and snapshot history is separately bounded by the compactor's snapshot expiration.

### Output file size

The Parquet writer rolls to a new data file when the file it is building reaches `write.target-file-size-bytes`, measured as **real encoded bytes** — what it has already flushed plus the row group still in hand — rather than an in-memory estimate. Decoded and encoded sizes diverge by roughly 5–10×, so rolling on a memory estimate produces files far under target.

SignalDB does not set this property at table creation. Compaction reconciles it instead, immediately before each rewrite: if the table's value differs from `[compactor].target_file_size_mb`, a metadata-only `update_properties` commit sets it (`common::iceberg::table_manager::ensure_target_file_size_property`). Setting it once at creation would be simpler but would drift the moment an operator changed the config — and a planner that treats files below `target_file_size_mb` as compaction inputs, paired with a writer rolling at some older value, never converges: it would re-select the same partition forever. Reconciling from the compaction path keeps the two definitions of "target" the same number by construction. The commit is a no-op once the value matches, and a commit lost to a concurrent-writer race is logged, not fatal — that cycle's output rolls at the table's previous target and the next cycle retries.

Left unset — on a table no compaction has touched yet — the writer falls back to its own 512 MiB default, which no ingest flush approaches, so ingest files are unaffected either way.

### Column statistics

Iceberg stores each column's value counts and min/max bounds inline in the **manifest entry of every data file**, so a bound is a per-file cost paid on every query plan, forever. Two controls keep that cost proportionate:

- **`truncate(16)` by default.** Bounds are shortened to 16 characters rather than stored at full length. A lower bound truncates to a prefix; an upper bound truncates and is then incremented so it still covers every value it bounds — and is dropped outright if it cannot be incremented, since an understated upper bound would prune files that hold matching rows. This is the Iceberg default and needs no property; iceberg-rust previously stored untruncated bounds for every column.
- **`counts` for free-text columns.** `body` and `status_message` get `write.metadata.metrics.column.<col> = "counts"` at table creation (`common::schema::metrics_properties_for_free_text_columns`): counts are kept for the planner's cardinality estimates, bounds are dropped. No query compares these columns by range — they are matched by substring or regex — so their bounds could never prune anything.

Attribute columns are typed maps (`{container}_str`, `_int`, `_double`, `_bool`) plus a binary `{container}_residue`. Parquet keeps statistics per leaf, not per map key, so a map carries no per-key bounds or bloom filters: a predicate on an unpromoted attribute key cannot prune files by itself. That is why the warm index and attribute promotion exist (see [Attribute storage tiers](#attribute-storage-tiers)). `trace_id`/`span_id` keep the truncated default; their bounds effectively never prune (a file's random-id range spans nearly the whole space) but the Parquet bloom filters described below do that work.

Honored by [JanKaul/iceberg-rust#385](https://github.com/JanKaul/iceberg-rust/pull/385).

### Namespace Structure

Iceberg namespaces use a two-level hierarchy based on **slugs**:

```
Namespace: [tenant_slug, dataset_slug]
Table:     table_name
Full:      Identifier([tenant_slug, dataset_slug], table_name)
```

Examples:

| Tenant | Dataset | Table   | Iceberg Identifier                           |
| ------ | ------- | ------- | -------------------------------------------- |
| acme   | prod    | traces  | `Identifier(["acme", "prod"], "traces")`     |
| acme   | archive | logs    | `Identifier(["acme", "archive"], "logs")`    |
| beta   | staging | metrics | `Identifier(["beta", "staging"], "metrics")` |

Namespaces are created explicitly: `IcebergTableManager::ensure_table()` (`src/common/src/iceberg/table_manager.rs`) calls `create_namespace` before creating a table, treating "already exists" errors from concurrent creators as success.

### CatalogManager

`CatalogManager` (`src/common/src/catalog_manager.rs`) is the centralized singleton that holds the shared Iceberg catalog instance. All services (Writer, Querier, Router in monolithic mode) use the same `CatalogManager` to ensure consistent metadata access.

```rust
pub struct CatalogManager {
    catalog: Arc<dyn IcebergCatalog>,
    config: Configuration,
    table_manager: IcebergTableManager,
}
```

Key methods:

- `catalog()` -- returns `Arc<dyn IcebergCatalog>` for direct Iceberg operations
- `ensure_table(tenant_id, dataset_id, table_name)` -- resolves slugs and delegates to `IcebergTableManager::ensure_table()`
- `get_tenant_slug(tenant_id)` -- resolves slug from config (falls back to tenant_id)
- `get_dataset_slug(tenant_id, dataset_id)` -- resolves slug from config (falls back to dataset_id)
- `get_dataset_storage_config(tenant_id, dataset_id)` -- resolves per-dataset or global storage config
- `list_active_tenants()` / `resolve_tenant_by_slug(slug)` -- the tenant registry: config-defined tenants unioned with database (admin-API) ones, as source-agnostic `ResolvedTenant` descriptors

#### Resolved dataset invariant

A tenant's `default_dataset` is always present in its resolved `datasets`, whether or not a `datasets` row names it. The synthesized entry derives its slug and storage DSN the same way a runtime-added dataset does, so it is indistinguishable downstream.

Every write path now materializes that row — admin and management tenant creation, tenant update, and config sync all go through `upsert_tenant_with_default_dataset` or `ensure_dataset` — so a row-less default is a **legacy state**, carried by tenants created before that and cleared by `Catalog::backfill_default_datasets` at router/monolith boot. The invariant is what keeps such a tenant correct in the window before the backfill runs, and it costs nothing once converged.

This matters because every consumer that enumerates datasets -- compaction planning, retention enforcement, orphan cleanup, table reconciliation -- iterates that list. Without the invariant such a tenant resolves with no datasets and is skipped silently, with no error and no warning.

### DataFusion Integration

The Querier (`src/querier/src/flight.rs`) wraps the Iceberg catalog with a `TenantCatalog` to bridge DataFusion's 3-level naming model to Iceberg's 2-level namespace:

```
DataFusion:   SELECT * FROM acme.prod.traces
                            ^^^^  ^^^^  ^^^^^^
                          catalog schema table

Iceberg:      Identifier(["acme", "prod"], "traces")
                          ^^^^^^^^^^^^^^^   ^^^^^^
                            namespace       table
```

`TenantCatalog` implements `CatalogProvider`:

- `schema_names()`: Filters Iceberg namespaces to those starting with `{tenant_slug}.`, strips the prefix
- `schema(name)`: Prepends `{tenant_slug}.` to look up the full namespace `{tenant_slug}.{dataset_slug}`

At startup, the Querier registers a `TenantCatalog` per enabled tenant, named by the tenant's slug.

## Table Types

SignalDB creates up to 5 table types per tenant-dataset combination, controlled by the `[schema.default_schemas]` config (resolved per tenant, so a tenant override narrows the set).

Tables reach a dataset two ways, both through the same load-or-create `CatalogManager::ensure_table`:

- **Provisioned ahead of ingest** by the writer's reconciler (`src/writer/src/reconcile.rs`) — a pass at startup and one every `[writer].table_reconcile_interval` over the tenant registry, so a dataset holds its enabled tables (empty, no snapshot) from the moment it is registered. See [Signal table provisioning](../operations/table-provisioning.md).
- **On first write**, as before, when the writer's `IcebergTableWriter` opens a table the reconciler has not reached yet.

Because both paths call the same constructor, a provisioned table is indistinguishable from one a first write created, and a failing reconciler degrades to create-on-first-write.

### Signal Type to Table Mapping

| Signal Type      | Table Name         | WalOperation    | Schema Source                |
| ---------------- | ------------------ | --------------- | ---------------------------- |
| Traces           | `traces`           | `WriteTraces`   | `schemas.toml` (physical-v5) |
| Logs             | `logs`             | `WriteLogs`     | `schemas.toml` (physical-v4) |
| Metrics          | `metrics`          | `WriteMetrics`  | `schemas.toml` (physical-v4) |
| Metric exemplars | `metric_exemplars` | `WriteMetrics`  | `schemas.toml` (physical-v4) |
| Profiles         | `profiles`         | `WriteProfiles` | `schemas.toml` (physical-v3) |

`metrics` holds one row per data point across every metric type (`metric_type`: gauge, sum, histogram, exponential_histogram, summary), with typed columns for histogram buckets, exponential-histogram buckets, and summary quantiles rather than JSON strings. `metric_exemplars` holds one row per exemplar, linked to its owning point via `series_id` plus `point_timestamp` (a `series_id` alone identifies the series, not one point). A `WriteMetrics` batch's target table is extracted from the WAL entry's `metadata` JSON field (`target_table`), defaulting to `metrics`; the five legacy per-type tables (`metrics_gauge`, `metrics_sum`, `metrics_histogram`, `metrics_exponential_histogram`, `metrics_summary`) are dropped by the writer's table reconciler on upgrade and no longer created.

### Partitioning

All tables are partitioned by **hour** using Iceberg's built-in `Hour` transform on the `timestamp` column:

```
PartitionField {
    source_id: <timestamp field id>,
    field_id: 1000 + <timestamp field id>,
    name: "timestamp_hour",
    transform: Transform::Hour,
}
```

Hour-level partitioning automatically enables day/month/year pruning in DataFusion queries.

### Declared sort order

Every signal table also declares an Iceberg **sort order** in its table
metadata, under order id `1` (Iceberg reserves order id `0` for "unsorted").
The key is time-leading for every signal, matching both the hour partitioning
and the dominant query shape, "filter a time range, order by time, take the
most recent _n_":

| Table              | Sort key                                     |
| ------------------ | -------------------------------------------- |
| `traces`           | `timestamp`, `trace_id`                      |
| `logs`             | `timestamp`, `service_name`, `severity_text` |
| `metrics`          | `timestamp`, `metric_name`, `service_name`   |
| `metric_exemplars` | `timestamp`, `trace_id`                      |
| `profiles`         | `timestamp`, `service_name`                  |

All columns are ascending with nulls first. `TableSchema::sort_key_columns()`
in `iceberg/schemas.rs` is the single source of truth: producers sort by it,
and it is the only ordering the query engine is ever told about. Sort fields
are bound to the field ids of the schema they are declared against, because
materialized-label columns shift those ids from tenant to tenant.

The declaration is table-level **intent**. Whether a given file honors it is a
per-file fact, recorded in the file itself: a producer that sorts its rows
writes Parquet row-group `sorting_columns` plus an `iceberg.sort-order-id`
footer entry, which becomes the `sort_order_id` on the file's manifest entry.
The DataFusion provider claims the declared ordering only for files carrying
that attestation, so a table holding any unattested file keeps its explicit
sort and results stay correct. Files written before the table declared an
order are simply unattested; compaction converges them as it rewrites
partitions. There is no backfill job.

The invariant the whole arrangement rests on: **a file may only be attested if
its rows really are sorted by the declared key.** Attesting a file that is not
sorted does not make queries slower, it makes them wrong — the engine drops a
sort it believed was redundant. A code path that cannot guarantee the order
must write its files unattested.

#### What each producer does

Both producers resolve the key through one shared decision,
`common::iceberg::sort::write_sort_key`, so they cannot drift on what "the
declared order" means or on when a file may claim it:

- **Ingest** (`writer/src/storage/iceberg.rs`) concatenates each commit group
  and sorts it once — columnar, one `lexsort_to_indices` pass plus a `take` —
  before writing. The group is sorted as a whole rather than per batch,
  because files are rolled from the stream in order, so a file can only be
  sorted if the stream is. Debug builds re-derive the permutation afterwards
  and assert it is the identity, so a build that gets the sort wrong fails
  loudly in tests instead of shipping a false claim.
- **Compaction** (`compactor/src/rewriter.rs`) already sorted its output; it
  now takes the key from the table's declaration instead of a list of its own,
  and attests the files it writes. Its output is a stream, so there is no
  equivalent cheap self-check — verifying it would mean checking every batch
  and every batch boundary.

The two deliberately differ on one case: **a table that declares no order
yet.** Ingest leaves such a write unsorted (nothing could attest it, so the
sort would cost the write path and buy the reader nothing); compaction still
sorts by the canonical key, because it has always laid partitions out sorted
and dropping that would regress the layout. Neither attests. The asymmetry is
expressed as an `UndeclaredFallback` argument at the two call sites rather
than as two independently maintained branches — it is intentional, not drift.
Sorted-but-unattested output must stay unattested: attribution is a claim
about the table's _declared_ order, and there is none to claim.

For the operator's view of all this — what changes on upgrade, how to check a
plan, and how to switch the behavior off — see
[Ordered queries and sort-order attestation](../operations/query-ordering.md).

### Table Schemas

`schemas.toml` (compiled into the binary via `include_str!`) is the physical
schema source of truth for all five built-in table types — traces, logs,
metrics, metric_exemplars, and profiles — resolved with versioning
and inheritance via `SchemaDefinitions`/`ResolvedSchema`
(`src/common/src/schema/schema_parser.rs`). `src/common/src/iceberg/schemas.rs`'s
`create_*_schema_with()` functions are thin wrappers around that resolution
(`ResolvedSchema::to_iceberg_schema_with_labels`), not hand-built field
lists — metrics/profiles only gained this in the same change that added
their `schemas.toml` sections; before that, only traces/logs resolved from
TOML and metrics/profiles were hand-written Rust.

#### Traces Table (v5 -- current)

Defined in `schemas.toml` via v1 base plus v2 (renames, computed fields), v3 (#1208's numeric/dropped-count columns), v4 (#1340's `resource_identity`), and v5 (the typed attribute layout, `otel-native-schema` layer 4 -- see below) inheritance.

| #   | Field                                                      | Iceberg Type           | Required | Notes                                                                                             |
| --- | ---------------------------------------------------------- | ---------------------- | -------- | ------------------------------------------------------------------------------------------------- |
| 1   | `trace_id`                                                 | String                 | Yes      |                                                                                                   |
| 2   | `span_id`                                                  | String                 | Yes      |                                                                                                   |
| 3   | `parent_span_id`                                           | String                 | No       |                                                                                                   |
| 4   | `span_name`                                                | String                 | Yes      | Renamed from `name` in v2                                                                         |
| 5   | `service_name`                                             | String                 | Yes      |                                                                                                   |
| 6   | `start_time_unix_nano`                                     | Long                   | Yes      | Nanoseconds since epoch                                                                           |
| 7   | `end_time_unix_nano`                                       | Long                   | Yes      | Nanoseconds since epoch                                                                           |
| 8   | `duration_nanos`                                           | Long                   | Yes      | Renamed from `duration_nano` in v2                                                                |
| 9   | `span_kind`                                                | String                 | Yes      | Derived from `span_kind_number`, never the reverse                                                |
| 10  | `status_code`                                              | String                 | Yes      | Derived from `status_code_number`, never the reverse                                              |
| 11  | `status_message`                                           | String                 | No       |                                                                                                   |
| 12  | `is_root`                                                  | Boolean                | Yes      |                                                                                                   |
| 13  | `span_attributes_str`                                      | Map<String,String>     | No       | v5: typed attribute layout -- one of five `span_attributes` columns, see below                    |
| 13a | `span_attributes_int`                                      | Map<String,Long>       | No       | v5: as above                                                                                      |
| 13b | `span_attributes_double`                                   | Map<String,Double>     | No       | v5: as above                                                                                      |
| 13c | `span_attributes_bool`                                     | Map<String,Boolean>    | No       | v5: as above                                                                                      |
| 13d | `span_attributes_residue`                                  | Binary                 | No       | v5: one CBOR document per row for off-type/array/kvlist/bytes values, see below                   |
| 14  | `resource_attributes_str`                                  | Map<String,String>     | No       | v5: typed attribute layout, replaces v2's `resource_attributes` (renamed from `resource_json`)    |
| 14a | `resource_attributes_int`                                  | Map<String,Long>       | No       | v5: as above                                                                                      |
| 14b | `resource_attributes_double`                               | Map<String,Double>     | No       | v5: as above                                                                                      |
| 14c | `resource_attributes_bool`                                 | Map<String,Boolean>    | No       | v5: as above                                                                                      |
| 14d | `resource_attributes_residue`                              | Binary                 | No       | v5: as above                                                                                      |
| 15  | `events`                                                   | String                 | No       | JSON serialized (nested List<Struct> in Flight)                                                   |
| 16  | `links`                                                    | String                 | No       | JSON serialized (nested List<Struct> in Flight)                                                   |
| 17  | `trace_state`                                              | String                 | No       |                                                                                                   |
| 18  | `resource_schema_url`                                      | String                 | No       |                                                                                                   |
| 19  | `scope_name`                                               | String                 | No       |                                                                                                   |
| 20  | `scope_version`                                            | String                 | No       |                                                                                                   |
| 21  | `scope_schema_url`                                         | String                 | No       |                                                                                                   |
| 22  | `scope_attributes_str`/`_int`/`_double`/`_bool`/`_residue` | Map/Map/Map/Map/Binary | No       | v5: typed attribute layout, same five-column shape as `span_attributes`/`resource_attributes`     |
| 23  | `timestamp`                                                | Timestamp              | Yes      | Computed from `start_time_unix_nano`. Partition key.                                              |
| 24  | `date_day`                                                 | Date                   | Yes      | Computed from timestamp                                                                           |
| 25  | `hour`                                                     | Int                    | Yes      | Computed from timestamp                                                                           |
| 26  | `span_kind_number`                                         | Int                    | No       | v3: numeric OTel source of truth for `span_kind` (#1208)                                          |
| 27  | `status_code_number`                                       | Int                    | No       | v3: numeric OTel source of truth for `status_code` (#1208)                                        |
| 28  | `dropped_attributes_count`                                 | Long                   | No       | v3: preserved verbatim from the OTel span (#1208)                                                 |
| 29  | `dropped_events_count`                                     | Long                   | No       | v3: as above                                                                                      |
| 30  | `dropped_links_count`                                      | Long                   | No       | v3: as above                                                                                      |
| 31  | `resource_identity`                                        | String                 | No       | v4: digest of the span's resource attribute set, from `common::schema::resource_identity` (#1340) |

All v3/v4/v5 additions are nullable; null on any row written before its column existed. See
[Typed attribute layout](#typed-attribute-layout-v5-one-shot-cutover) below for what the five
columns per container mean and how the v4 -> v5 cutover was applied.

On rows written before v3, `arrow_to_otlp_traces` falls back to deriving `span_kind`/`status_code`'s numeric form from the string columns, and defaults the dropped counts to 0, only when the v3 column is absent or null.

**Partition**: `Hour(timestamp)` as `timestamp_hour`

##### Typed attribute layout (v5, one-shot cutover)

Every attribute container on every signal (span/log/record, resource, scope)
is five physical columns instead of one `Map<String,String>`: one typed map
per canonical type (`{container}_str`, `_int`, `_double`, `_bool`) plus a
`{container}_residue` `Binary` column holding one CBOR document per row for
values that have no typed home -- a value whose sent type doesn't match the
key's canonical type, an array or key-value list, or bytes. A key lives in
exactly one typed home, chosen by the attribute type authority (precedence
and scoping: [Canonical types](../users/schema-registry.md#canonical-types));
a later value of another type goes to the residue rather than retyping the
column.

This landed as a **one-shot cutover**, not an evolution: a table still in the
legacy single-map layout is dropped and recreated in the typed layout the
next time it is loaded (`IcebergTableManager::ensure_table`), because Iceberg
schema evolution cannot add or remove map-typed columns on a live table. Data
in a table at cutover time is not migrated -- see
`docs/operations/table-provisioning.md` for the operational impact.

#### Logs Table (v4 -- current)

Defined in `schemas.toml`.

| #   | Field                                               | Iceberg Type           | Required | Notes                                                                                                         |
| --- | --------------------------------------------------- | ---------------------- | -------- | ------------------------------------------------------------------------------------------------------------- |
| 1   | `timestamp`                                         | Timestamp              | Yes      | Partition key                                                                                                 |
| 2   | `observed_timestamp`                                | Timestamp              | No       |                                                                                                               |
| 3   | `trace_id`                                          | String                 | No       | Correlation with traces                                                                                       |
| 4   | `span_id`                                           | String                 | No       | Correlation with traces                                                                                       |
| 5   | `trace_flags`                                       | Int                    | No       |                                                                                                               |
| 6   | `severity_text`                                     | String                 | No       |                                                                                                               |
| 7   | `severity_number`                                   | Int                    | No       |                                                                                                               |
| 8   | `service_name`                                      | String                 | Yes      |                                                                                                               |
| 9   | `body`                                              | String                 | No       |                                                                                                               |
| 10  | `resource_schema_url`                               | String                 | No       |                                                                                                               |
| 11  | `resource_attributes_{str,int,double,bool,residue}` | Map/Map/Map/Map/Binary | No       | v4: typed attribute layout -- see [Typed attribute layout](#typed-attribute-layout-v5-one-shot-cutover) above |
| 12  | `scope_schema_url`                                  | String                 | No       |                                                                                                               |
| 13  | `scope_name`                                        | String                 | No       |                                                                                                               |
| 14  | `scope_version`                                     | String                 | No       |                                                                                                               |
| 15  | `scope_attributes_{str,int,double,bool,residue}`    | Map/Map/Map/Map/Binary | No       | v4: typed attribute layout, same shape as `resource_attributes`                                               |
| 16  | `log_attributes_{str,int,double,bool,residue}`      | Map/Map/Map/Map/Binary | No       | v4: typed attribute layout, same shape as `resource_attributes`                                               |
| 17  | `resource_identity`                                 | String                 | No       | v2: digest of the record's resource attribute set (#1340). Null on any row written before the column existed. |
| 18  | `date_day`                                          | Date                   | Yes      | Computed from timestamp                                                                                       |
| 19  | `hour`                                              | Int                    | Yes      | Computed from timestamp                                                                                       |
| 20  | `event_name`                                        | String                 | No       | v3: preserved verbatim from the OTel log record (#1743)                                                       |
| 21  | `dropped_attributes_count`                          | Long                   | No       | v3: preserved verbatim from the OTel log record (#1743)                                                       |

**Partition**: `Hour(timestamp)` as `timestamp_hour`

### Attribute storage tiers

An attribute key is stored once, in its canonical typed home. Three tiers sit
on top of that, from cheapest to fastest:

- **Cold: typed home maps plus residue.** Every attribute container is five
  columns (see [Typed attribute layout](#typed-attribute-layout-v5-one-shot-cutover)).
  A predicate on a canonical-typed key compares the typed value directly: exact,
  cast-free, and range-capable for numbers. The map has no per-key statistics,
  so this tier reads every file in the time range.
- **Warm: containment index (opt-in).** Enabled per signal and optionally per
  dataset by `[schema.warm_index]` (`WarmIndexConfig`, `src/common/src/config/mod.rs`);
  it only applies to tables on the typed layout. The table gains an `attr_index`
  `List<Binary>` column holding one token per `(key, value)` pair written to a
  typed home (never residue), with a Parquet bloom filter on the list leaf sized
  from `rows_per_row_group * attrs_per_row`, capped at `max_bloom_ndv`. The
  querier checks the bloom filters of candidate files for an equality predicate
  on a typed home and skips files that cannot match; range and other predicates
  fall back to the cold scan. `[querier.warm_index]` (`WarmIndexQuerierConfig`,
  documented in `signaldb.dist.toml`) gates the probe so non-selective
  predicates skip it. The index costs storage and write time, which is why it
  is off by default.
- **Hot: promoted columns.** The compactor copies a demanded `(level, key)` into
  an `attr_<level>_<key>` column typed as the key's canonical type; the typed map
  keeps the value. See [Typed promoted attribute columns](#typed-promoted-attribute-columns).

None of this changes query results: promotion and the warm index only decide
how much is read. Queries name the logical attribute, never the physical column.

### Materialized labels

`label_<key>` columns predate the typed layout. They are a string copy of a
chosen attribute key. The dialects that lower to the IR (LogQL's primary path,
PromQL, Tempo search) follow the IR's rule: a `label_<key>` column stands in
for a key only when its canonical type is String and it is recorded at exactly
one level; otherwise the query reads the typed home (or the
`attr_<level>_<key>` column). Only the non-IR paths read a label column
directly: LogQL's fallback for queries the IR cannot express, and the metric
metadata matchers. Configuring `[schema.materialized_labels]` adds these
columns to tables created afterwards.

```toml
[schema.materialized_labels]
logs = ["namespace", "pod"]
# traces = [...]   # metrics / profiles likewise

# Per-tenant override: a tenant's schema block is merged over the global
# [schema] field by field. This replaces acme's logs list only; its traces,
# metrics and profiles lists stay the global ones.
[tenants.tenants.acme]
enabled = true
[tenants.tenants.acme.schema.materialized_labels]
logs = ["team", "region"]
```

- **Column naming**: a label key `k` becomes a nullable string column
  `label_<k>` with non-alphanumeric characters replaced by `_` (so
  `http.method` → `label_http_method`). This is the one mapping used by
  schema generation, the writer, and the querier.
- **Collision-proof naming**: two configured keys that sanitize to the same
  candidate name (e.g. `http.method` and `http_method` both →
  `label_http_method`) never share a column or drop each other's values.
  Resolution goes through
  `common::iceberg::evolution::resolve_label_columns_canonical` /
  `resolve_label_columns_fresh` — the same doc-stamping mechanism [the label
  evolution path](#label-columns-can-be-added-to-existing-tables) uses
  (`resolve_label_columns`), wrapped to sort the configured keys into a
  canonical (alphabetical) order before resolving: the key that sorts first
  claims the unsuffixed candidate, a later colliding key gets the next free
  deterministic suffix (`label_http_method_2`). Table creation
  (`ResolvedSchema::build_iceberg_schema`) seeds the resolution from the
  table's own base columns (so a label colliding with a _base_ column name
  is suffixed rather than dropped too) and stamps each label column's `doc`
  the same way `add_label_columns` does, so the compactor's backfill
  resolves a statically-configured column exactly as it would one added by
  auto-promotion. Sorting first — rather than resolving in the configured
  list's literal order — means reordering `[schema.materialized_labels]`
  (a no-op edit under any reasonable reading of that config) can never
  silently reassign an already-colliding key to a different physical
  column.
  The writer's Flight ingest path resolves labels _before_ a batch is
  written to WAL, deliberately without a catalog round trip (see
  `flight_iceberg.rs`'s module doc), so it cannot consult a table's actual
  committed schema the way `add_label_columns` does — it uses
  `resolve_label_columns_fresh`, which recomputes the canonical assignment
  from the configured key _set_ alone. This agrees with what table creation
  assigned as long as that set hasn't changed since the table was created.
  When it has — an operator adds or removes a key from
  `[schema.materialized_labels]` on a table that already exists — the two
  resolutions diverge concretely: a table created with `logs =
["http_method"]` gets `label_http_method`, doc-tagged for that key; the
  config becomes `["http.method", "http_method"]`; the Flight path now
  assigns `http.method` (which sorts first) to `label_http_method` and
  `http_method` to `label_http_method_2` — backwards from what the table
  actually has. Left uncorrected, `coerce_batch_to_schema`'s match-by-name
  would silently write `http.method`'s values into the column the table's
  `doc` says belongs to `http_method`, and drop `http_method`'s own values
  outright (no `label_http_method_2` column exists yet) — silent wrong data
  whose meaning depends on compaction timing, the same failure class the
  collision-proof naming above fixes, just triggered by a set change
  instead of a reorder.

  `IcebergTableWriter::reconcile_label_columns` closes this for the write
  path: immediately before a transformed batch is coerced to the table's
  Arrow schema, it compares each configured key's fresh-resolved column
  against the table's actual committed one (`column_for_key`, keyed off
  `doc`) and renames the batch column when they differ — every rename is
  computed from the batch's original schema and applied in one pass, so two
  keys that need to swap names resolve correctly instead of one clobbering
  the other mid-rename. A key with no promoted column yet whose fresh name
  collides with a column that already belongs to a _different_ key has its
  batch column dropped instead of written into that key's column — the
  row's typed attribute columns still carry the value, so queries still find
  it through the key's typed home, the same degrade as a table that simply
  predates the label. Promoting that new key to a real column of its
  own still requires schema evolution (`add_label_columns`), which nothing
  triggers automatically for `[schema.materialized_labels]` (see below) —
  reconciliation makes a config-set change _safe_, not a substitute for
  actually promoting the new key. Matching is by provenance, not name: each
  materialized `label_<key>` column carries its origin key in Arrow field
  metadata (`LABEL_ORIGIN_KEY_METADATA`, `schema_transform.rs`), stamped
  when the column is built and surviving the Arrow IPC round trip WAL
  persistence uses, so `LabelColumnReconciliation::apply` resolves a
  batch's columns by that stamped key rather than by name — immune to a
  column-name collision between config generations (#1534). A WAL entry
  written before this change carries no such metadata and falls back to
  the original name-based guard described above.

- **Population** (writer): each row's value is taken from its **resource**,
  then **scope**, then **record** attributes (first non-null wins); the value
  is also left in its typed home, so label discovery is unaffected.
- **Per-tenant resolution**: allowlists resolve per tenant — a signal's list
  set in a tenant's schema block replaces that signal's global list, and an
  unset one keeps it (`TenantSchemaOverride`) — both where tables are created
  (`CatalogManager::ensure_table`) and in the writer's transforms.
- **When it applies**: a table carries the columns from its configured set at
  creation time — whether provisioning or a first write created it; existing tables can gain further
  `label_<key>` columns post-creation through
  [schema evolution](#label-columns-can-be-added-to-existing-tables). A table
  that predates a label (and has not been evolved) keeps matching it through
  the key's typed home;
  the writer's schema coercion drops columns a table lacks and null-fills
  nullable columns it has but the current config no longer produces.
  **Known limitation**: nothing automatically promotes a _newly_ configured
  key to a real column on a table that already exists — the writer's
  signal-table reconciler (see the multi-tenancy skill) only walks
  `schemas.toml` versions, and the compactor no longer adds `label_<key>`
  columns.
  `reconcile_label_columns` (above) keeps this safe rather than
  corrupting: a new key's values stay on the typed-home path,
  exactly as if the table simply predated the label, until the table is
  recreated. Actually promoting it still needs a
  dedicated reconciliation path; tracked as a follow-up to #1448.
- **Querying**: the IR-lowered dialects follow the stand-in rule above; the
  non-IR paths route a label to its `label_<key>` column when the table has one
  (see the [LogQL reference](../users/logql-reference.md#materialized-labels)).
  The querier resolves key to column exactly (#1533): `LiveIcebergSchema`
  copies each label column's origin key from the Iceberg field `doc` onto the
  scanned Arrow schema as `signaldb.origin_key` field metadata
  (iceberg-rust drops `doc` on conversion), and every resolution point
  (`SchemaResolver` in `ir_planner.rs` and the `logql`/`logs`/`metrics`
  lowerings) goes through `common::schema::MaterializedLabels::column_for`.
  A column documented with the key resolves to it; a column documented with a
  different key never matches; an undocumented (legacy) column matches by
  recomputed name unless a `<base>_<n>` sibling exists, in which case the
  query falls back to attribute extraction.

The writer fills the columns for all four signals (metrics per exploded data
point); how a query reads them is the rule above. Profiles populate them for
consistency only; the Pyroscope query surface filters by `service_name` and
sample type.

### Parquet bloom filters

For **point lookups on high-cardinality columns**, Parquet row-group min/max
statistics are useless: every time-ordered data file spans the full random
value range, so `min ≤ target ≤ max` always holds and no file can be skipped.
The only structure that prunes a random point lookup is a per-column **bloom
filter**.

SignalDB enables them by writing the standard Iceberg table property
`write.parquet.bloom-filter-enabled.column.<col> = "true"` at table creation;
the pinned iceberg-rust Parquet writer honors it on every write, so both
ingest and compaction output carry the filters. The per-table-type dispatch
lives in `common::schema::bloom_filter_properties_for_table`. Enabled
columns:

- **traces and logs** — `trace_id` and `span_id` (single-trace / single-span
  lookups on traces; logs-for-a-trace correlation on logs, where the columns
  are optional but named identically). Set via
  `common::schema::bloom_filter_properties_for_trace_columns`.
- **all signals** — every materialized `label_<key>` column, read back from
  the table's already-built schema by which fields carry a materialized-label
  `doc` (`bloom_filter_properties_for_labels`), not independently re-resolved
  from the configured key list — the two must never be able to target
  different columns under a base-column collision (#1448).

The `trace_id`/`span_id` columns additionally carry
`write.parquet.bloom-filter-fpp.column.<col> = "0.01"`. A filter is sized from
its target false-positive probability, and Parquet's `0.05` default means one
row group in twenty is read for nothing — for a single-trace lookup, that
wasted read _is_ the query. `0.01` cuts it five-fold for a filter roughly 40%
larger.

`trace_id` additionally carries
`write.parquet.bloom-filter-ndv.column.trace_id`, sizing the filter from an
estimated distinct-value count rather than parquet-rs's default (which
assumes one distinct value per row in a full row group — correct for
`span_id`, unique per row, but an overestimate for `trace_id`, which repeats
across every span of a trace). `span_id` leaves ndv unset since the default
already fits it. See `common::schema::BLOOM_FILTER_TRACE_ID_NDV` for the
estimate and its caveats.

### Parquet compression

Every table records `write.parquet.compression-codec = "zstd"` and
`write.parquet.compression-level = "1"`
(`common::schema::compression_properties`). Level 1 is what files have always
been written at; iceberg-rust's `CreateTableBuilder` recorded level 3 in table
metadata while the writer hardcoded level 1, so the metadata described a file
that was never written. Now that the writer honors these properties
([JanKaul/iceberg-rust#387](https://github.com/JanKaul/iceberg-rust/pull/387)),
pinning the level keeps the bytes identical and makes the metadata true.
Raising it trades ingest CPU for storage and is worth measuring rather than
inheriting by accident.

The properties are metadata set at **creation time**: a table created before a
column was added to the enabled set does not gain the filter retroactively
(compaction rewrites inherit whatever the table metadata currently declares).

On the read path the filters are consulted automatically. `datafusion_iceberg`
reports `Inexact` filter pushdown and builds its scan without a predicate, but
DataFusion's physical filter-pushdown injects the query predicate into the
`DataSourceExec`, and with `datafusion.execution.parquet.bloom_filter_on_read`
defaulting on, a bloom-filtered file skips row groups that cannot contain the
target. See `tests-integration/tests/querier/trace_bloom_pruning.rs`.

**Compactor gap**: a label column added to an _existing_ table by
[schema evolution](#label-columns-can-be-added-to-existing-tables) does not
gain a bloom filter, because only table creation sets these properties and
compaction does not add one on rewrite either (tracked as #731).

#### Metrics Table (physical-v4 -- current)

Defined in `schemas.toml` (`[metrics.physical-v4]`). One wide table replacing
the five legacy per-type tables (`metrics_gauge`, `metrics_sum`,
`metrics_histogram`, `metrics_exponential_histogram`, `metrics_summary`,
dropped by the writer's table reconciler): one row per data point across
every metric type, distinguished by `metric_type` (`gauge`, `sum`,
`histogram`, `exponential_histogram`, `summary`). Histogram buckets, bounds,
and summary quantiles are typed list columns instead of JSON strings.

| Field                                                                                             | Iceberg Type                  | Required | Notes                                                                                                                                     |
| ------------------------------------------------------------------------------------------------- | ----------------------------- | -------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| `timestamp`                                                                                       | Timestamp                     | Yes      | Partition key                                                                                                                             |
| `start_timestamp`                                                                                 | Timestamp                     | No       |                                                                                                                                           |
| `service_name`                                                                                    | String                        | Yes      |                                                                                                                                           |
| `metric_name`                                                                                     | String                        | Yes      |                                                                                                                                           |
| `metric_description`                                                                              | String                        | No       |                                                                                                                                           |
| `metric_unit`                                                                                     | String                        | No       |                                                                                                                                           |
| `metric_type`                                                                                     | String                        | Yes      | `gauge`, `sum`, `histogram`, `exponential_histogram`, or `summary`                                                                        |
| `series_id`                                                                                       | String                        | Yes      | Digest of metric name/type, resource identity, scope, and attributes; with `point_timestamp`, identifies the point an exemplar belongs to |
| `value`                                                                                           | Double                        | No       | Gauge/sum                                                                                                                                 |
| `count`, `sum`                                                                                    | Int64/Double                  | No       | Histogram/exponential_histogram/summary                                                                                                   |
| `min`, `max`                                                                                      | Double/Double                 | No       | Histogram/exponential_histogram                                                                                                           |
| `explicit_bounds`, `bucket_counts`                                                                | List\<Double\>/List\<Int64\>  | No       | Classic histogram                                                                                                                         |
| `scale`, `zero_count`, `zero_threshold`                                                           | Int32/Int64/Double            | No       | Exponential histogram                                                                                                                     |
| `positive_offset`, `positive_bucket_counts`                                                       | Int32/List\<Int64\>           | No       | Exponential histogram                                                                                                                     |
| `negative_offset`, `negative_bucket_counts`                                                       | Int32/List\<Int64\>           | No       | Exponential histogram                                                                                                                     |
| `quantiles`, `quantile_values`                                                                    | List\<Double\>/List\<Double\> | No       | Summary; parallel arrays                                                                                                                  |
| `flags`                                                                                           | Int32                         | No       |                                                                                                                                           |
| `aggregation_temporality`                                                                         | Int32                         | No       | Set only for sum/histogram/exponential_histogram                                                                                          |
| `is_monotonic`                                                                                    | Boolean                       | No       | Set only for sum                                                                                                                          |
| `resource_schema_url`, `resource_attributes`                                                      | String/typed attributes       | No       | See [Typed attribute layout](#typed-attribute-layout-v5-one-shot-cutover)                                                                 |
| `scope_name`, `scope_version`, `scope_schema_url`, `scope_attributes`, `scope_dropped_attr_count` |                               | No       |                                                                                                                                           |
| `attributes`                                                                                      | typed attributes              | No       | The record-level container                                                                                                                |
| `resource_identity`                                                                               | String                        | No       | Digest of the point's resource attribute set                                                                                              |
| `date_day`, `hour`                                                                                | Date/Int32                    | Yes      | Computed                                                                                                                                  |

**Partition**: `Hour(timestamp)`

#### Metric Exemplars Table (physical-v4 -- current)

Defined in `schemas.toml` (`[metric_exemplars.physical-v4]`). One row per
exemplar; `series_id` plus `point_timestamp` together identify the `metrics`
row it belongs to (`series_id` alone identifies only the series).

| Field                                        | Iceberg Type     | Required | Notes                                       |
| -------------------------------------------- | ---------------- | -------- | ------------------------------------------- |
| `timestamp`                                  | Timestamp        | Yes      | Exemplar timestamp; partition key           |
| `point_timestamp`                            | Timestamp        | Yes      | Timestamp of the metric point it belongs to |
| `service_name`, `metric_name`, `metric_type` | String           | Yes      |                                             |
| `series_id`                                  | String           | Yes      | Matches the `metrics` row's `series_id`     |
| `value`                                      | Double           | No       |                                             |
| `trace_id`, `span_id`                        | String           | No       | Hex-encoded, same convention as traces      |
| `filtered_attributes`                        | typed attributes | No       |                                             |
| `resource_identity`                          | String           | No       |                                             |
| `date_day`, `hour`                           | Date/Int32       | Yes      | Computed                                    |

**Partition**: `Hour(timestamp)`

#### Profiles Table (v3 -- current)

Defined in `schemas.toml` (see `[profiles.*]` for the full field list, not
reproduced here). v2 (#1340) adds the same nullable `resource_identity`
digest column the tables above gained, null on any row written before the
column existed; v3 is the typed attribute layout (`profile_attributes`,
`resource_attributes`, `scope_attributes` as their five typed columns each --
see [Typed attribute layout](#typed-attribute-layout-v5-one-shot-cutover) above).

**Partition**: `Hour(timestamp)` as `timestamp_hour`

### Trace ID companion table

The optional `trace_index` belongs to the same tenant and dataset as
`traces`. Its source UUID identifies the traces table it covers. Each
posting records a `trace_id` and the UTC start of its event hour in
`ts_hour` (Iceberg timestamp, microsecond precision). The writer derives
these from the transformed rows, so late spans use their event time.

The pinned Iceberg writer lacks string truncation. An identity partition
on a materialized `prefix` stores the first hex digit, yielding 16 shards
for canonical IDs. Files sort by `(trace_id, ts_hour)` and bloom-filter
`trace_id`. Increasing the shard count requires operator-run Iceberg
partition evolution and compatible writers and readers. There is no
shard-count setting. The timestamp-first order of `traces` stays intact.

The writer stages span files while appending distinct postings, then
verifies the index append token on the catalog's current snapshot lineage
before committing spans and their WAL marker. That trace snapshot records
the index UUID. A failed span commit can leave extra postings, while an
index failure prevents publication of the spans. A trace snapshot without
a matching UUID cannot prove coverage, even if its spans have recent
timestamps. See [table provisioning](../operations/table-provisioning.md)
for activation and rollback.

Coverage has two dimensions. `signaldb.trace_index.complete_from` records
the oldest covered UTC hour in Unix microseconds. The companion's
`covered_snapshot` property records the pinned trace snapshot used to
seed it. Every subsequent trace snapshot up to the reader's pinned
snapshot must attest the same index UUID. A missing ancestor or an
untagged write invalidates that proof. This also covers writers that
skipped indexing during a rolling upgrade. Maintenance seeds again
from a pinned snapshot and moves backward one populated hour per cycle.
Hours before the boundary always require a direct scan, even if the
retention policy has already expired their postings.

## WAL Layout

### Directory Structure

The WAL is organized by tenant, dataset, and signal type under the configured
base directory. Both WAL-owning services — the acceptor and the writer — hold
one `Wal` instance per `(tenant, dataset, signal)` behind a shared
`WalManager` (`src/common/src/wal/manager.rs`), created lazily on that
combination's first write. Isolation is the point: each instance has its own
segments, its own flush mutex, and its own dead-letter directory, so a
poisoned segment or a slow disk on one tenant neither blocks nor contaminates
another tenant's ingest path.

```
{wal_dir}/
  {tenant_id}/
    {dataset_id}/
      {signal_type}/
        wal-0000000000.log      # Entry metadata (framed, CRC-checked bincode WalEntry records)
        wal-0000000000.data     # Payloads (framed, CRC-checked Arrow IPC streams)
        wal-0000000000.index    # Processed entry tracking (UUID list)
        wal-0000000001.log      # Next segment after rotation
        wal-0000000001.data
        wal-0000000001.index
        dead-letter/             # Entries retired so they stop blocking (see below)
```

A segment rotates when **either** its `.log` or its `.data` file would exceed
`max_segment_size`. The `.data` file holds the payloads and grows much faster
than the metadata `.log`, so in practice rotation is driven by the data file —
this bounds each segment's size and keeps `.data` offsets well clear of the
4 GB (2³²) range. Within a segment, each entry's payload is written at the exact
offset recorded in its `.log` entry (the writer seeks to that offset rather than
blind-appending), so a short or partial write cannot shift the offsets of the
entries that follow it.

Replaying a segment's `.log` file on load can hit a record whose header is
intact but whose payload no longer matches its CRC or no longer deserializes
(a bit flip or partial overwrite from an OOM kill or disk fault). Because the
framing is intact, the offset of the next record is still known, so
`WalSegment::load` skips just that record — logging the failure, quarantining
its raw bytes to `dead-letter/segment-<id>-offset-<offset>.corrupt.bin`, and
resuming — rather than aborting the whole replay, which would otherwise turn
one corrupted record into a permanent crash loop on every restart. Every other
`dead-letter/` artifact is keyed by `<entry_id>`, taken from a
successfully-decoded `WalEntry`; this is the one kind keyed by its physical
`segment-<id>-offset-<offset>` location instead, because the entry id lives
inside the very bytes that failed to decode. A damaged `.data` record is caught
the same way on read (its record CRC fails), quarantined as
`dead-letter/<entry_id>.corrupt.bin`, and the entry retired without touching
its neighbours. See
[WAL Persistence](../operations/wal-persistence.md#corrupted-entry-records-during-replay)
for the full recovery behavior and the other `dead-letter/` artifact kinds.

`dead-letter/` is not self-cleaning on its own: both services re-scan every
WAL's directory each processing pass — including one whose live segments have
already been fully drained and cleaned up, via
`WalManager::scan_dead_letter_dirs` rather than the cached WAL set — report
the true on-disk state on `signaldb.wal.dead_letter_entries`/`_bytes`, and
delete marker+payload pairs older than `[wal].dead_letter_retention` (default
30 days). See [WAL Persistence](../operations/wal-persistence.md) for the
metric's attributes and the sweep's behavior.

### Concrete Example

The runtime `WalConfig` (`src/common/src/wal/mod.rs`) defaults to `wal_dir = ".wal"`, but the services derive their WAL directory from the `[wal].wal_dir` config value (default `.data/wal`) with a per-service suffix: the acceptor uses `{wal_dir}/acceptor` and the writer `{wal_dir}/writer`, overridable via `ACCEPTOR_WAL_DIR` / `WRITER_WAL_DIR`. Both services lay out the same tenant tree under their own service directory; the one shown below sits under the acceptor's, which with the defaults is `.data/wal/acceptor`:

```
.data/wal/
  acme/
    production/
      traces/
        wal-0000000000.log
        wal-0000000000.data
        wal-0000000000.index
      logs/
        wal-0000000000.log
        wal-0000000000.data
        wal-0000000000.index
      metrics/
        wal-0000000000.log
        wal-0000000000.data
        wal-0000000000.index
    staging/
      traces/
        ...
  beta/
    staging/
      traces/
        ...
```

### WAL Configuration

```rust
pub struct WalConfig {
    pub wal_dir: PathBuf,            // Default: ".wal"
    pub max_segment_size: u64,       // Default: 64 MB (67108864 bytes)
    pub max_buffer_entries: usize,   // Default: 1000
    pub flush_interval_secs: u64,    // Default: 30 seconds
    pub tenant_id: String,           // Required, non-empty
    pub dataset_id: String,          // Required, non-empty
    pub retention_secs: u64,         // Default: 3600 (keep processed entries 1 hour)
    pub cleanup_interval_secs: u64,  // Default: 300 (cleanup pass every 5 minutes)
    pub compaction_threshold: f64,   // Retained for compatibility, ignored
}
```

The WAL enforces non-empty `tenant_id` and `dataset_id` at construction time.

### Segment Reclamation

At the end of the writer's background drain and the acceptor's retry pass,
`WalManager::cleanup_all_if_due` sweeps each cached WAL. The manager uses the
smallest `cleanup_interval_secs` among its per-signal configs.

Cleanup deletes a sealed segment only once every entry has been processed.
The active segment and partially processed segments stay intact. The old
partial rewrite removed the original files before the replacement was durable,
so a crash could lose pending entries. Keeping the original files preserves
the payloads, timestamps and offsets across interruptions. The
`compaction_threshold` field has no effect.

To retire a segment, cleanup renames its `.log` to `.deleting`, removes the
`.data` and `.index` files, then removes the marker last. On open, the WAL
resumes interrupted deletions unless a matching `.log` also exists. In that
case it preserves the files and logs a warning.

The writer's client-facing `do_action("flush")` deliberately does **not**
sweep: it is bounded by a flush timeout so slow storage cannot hang a caller,
and a deployment-wide cleanup pass would spend that budget on unrelated
tenants' WALs.

Disk that is not being reclaimed therefore means entries are not being
processed, not that cleanup is disabled — read the WAL backlog gauge first.

### Idle WAL Eviction

The same sweep then closes and drops any cached WAL idle for
`WalManager::DEFAULT_IDLE_TIMEOUT` (15m) that holds no unprocessed entries; the
next write reopens it. Each cached WAL costs three descriptors and a flush
timer, and the instance count scales with tenant × dataset × signal, so without
this the process walks into `RLIMIT_NOFILE` — where `Wal::new` starts failing
inside `do_put` and live WALs fail segment rotation mid-flush.

Closing is what actually frees the resources: the flush task holds clones of
the WAL's buffer and segments, so dropping the `Arc<Wal>` alone stops nothing.
`Wal::close` stops the timer, waits for any in-flight batch, flushes the
remaining queue, and closes the segment files.

Foreground requests and the timer share one flush lock per WAL. The task
writing a batch owns the lock through `fsync`, so cancelling the caller
leaves the write running. The batch stays queued until sync succeeds.
A cursor tracks how many entries have already been appended, allowing a
retry to resume after a write error or repeat a failed sync without
appending the same entries twice.

Eviction takes the same per-key init guard `get_wal` takes and holds it across
check-remove-close, so a concurrent write cannot open a second instance over a
directory still being closed — two live `Wal` values sharing a directory keep
independent offset state, the desync class #883 fixed. For the same reason a
closed segment _refuses_ appends instead of skipping the write while advancing
offsets.

Idleness alone does not bound a fleet whose concurrently-**active**
tenant/dataset/signal cardinality exhausts `RLIMIT_NOFILE` — an actively
written WAL is touched inside every idle window, so it is never an eviction
candidate. `WalManager`'s cache is additionally bounded by a soft
`[wal].max_instances` cap: on a cache miss, the least-recently-appended WAL
that is drained (no buffered or unprocessed entries) and unreferenced (no
caller holds a clone) is evicted to make room, using the same per-key init
guard and map-lock removal as idle eviction so only one live `Wal` ever owns
a directory (#883). A write is never failed to honour the cap.

The monolith schedules segment writes on its supervisor runtime. Stopping
a listener runtime can cancel a request without interrupting the write
between segment rotation and sync. The final flush waits on the same lock.

### Segment Files

Each WAL segment consists of three files:

| File     | Format                          | Content                                                                                                     |
| -------- | ------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| `.log`   | Segment header + framed records | `SDBW` magic + u32 version, then `[u32 len][u32 crc32][bincode WalEntry]` per record                        |
| `.data`  | Framed records                  | `[SDBR magic][u32 len][u32 crc32][Arrow IPC stream]` per entry; entries address the record header by offset |
| `.index` | Binary                          | 8-byte count + 16-byte UUIDs of processed entries                                                           |

For a Flight `DoPut` with an `ingest_id`, the writer combines the Arrow
batches into one record batch and stores the id in the WAL entry metadata.
Recovery sees the complete delivery or discards an incomplete frame. A
prefix of the delivery cannot suppress a retry of the remaining batches.
Without an id the writer keeps one entry per batch.

#### Processed-entry checkpoints

Each affected segment publishes one checkpoint per batch. A blocking task
holds the segment lock while it writes the complete UUID list to a sibling
`.index.tmp` file, syncs the file and atomically renames it over `.index`.
On Unix it also syncs the containing directory. Only then does it mark the
entries processed in memory. Cancelling a waiting request cannot release
the lock while the task is still publishing.

Recovery reads only the published index. If a crash leaves the previous
checkpoint in place, the writer checks the remaining entries against the
latest Iceberg commit marker before inserting more rows. This works because
the writer checkpoints each committed batch before replacing that marker.

#### Record Framing (format v1)

Every record in both files is self-describing and checksummed
(`src/common/src/wal/framing.rs`), so corruption at rest is _attributable_
(the read names the entry, tenant, dataset, signal, and offset) and
_skippable_ (the reader steps over the one bad record and keeps serving its
neighbours) instead of surfacing as an opaque Arrow parse error that poisons
the whole segment.

```text
.log:  [ "SDBW" | u32 version=1 ]                          once, at offset 0
       [ u32 payload_len | u32 crc32(payload) | payload ]  per WalEntry record

.data: [ "SDBR" | u32 payload_len | u32 crc32(payload) | payload ]  per entry
```

All integers are little-endian; the checksum is CRC-32 (IEEE). A `WalEntry`'s
`data_offset` points at the `.data` record _header_ and its `data_size` is the
payload length (header excluded), so a read cross-checks the header's length
against the entry before trusting the checksum. Any mismatch — wrong magic,
length disagreement, or CRC failure — is reported as corruption of that one
entry.

**Read failures.** `WalReadError::Corrupt` covers invalid byte ranges and
failed record integrity checks. An I/O error or missing entry leaves the
delivery pending. The writer defers the affected WAL, tenant, dataset and
table group for that pass so another commit cannot replace its replay
marker. A forced flush covering the group reports failure. Other groups can
still commit. Reopening a segment with pending entries requires its original
data file.

**Legacy segments.** Segments written before format v1 have no segment
header and no record headers (`.log` = `[u64 len][bincode]`, `.data` = raw
payloads). They are recognised by the missing magic and handled without an
operator step: entries are read on the legacy layout, the segment is sealed
against new appends (the WAL rotates onto a fresh v1 segment on open, logging
a warning naming the legacy file).
Once fully processed a legacy segment is deleted like any other. Nothing
converts a legacy segment in place.

### WAL Entry Structure

```rust
pub struct WalEntry {
    pub id: Uuid,
    pub timestamp: u64,
    pub operation: WalOperation,      // WriteTraces | WriteLogs | WriteMetrics | Flush
    pub data_size: u64,               // Payload length in .data file (record header excluded)
    pub data_offset: u64,             // Offset of the record header in .data file
    pub processed: bool,
    pub tenant_id: String,
    pub dataset_id: String,
    pub metadata: Option<String>,     // JSON with schema_version, signal_type, target_table, etc.
}
```

### Segment Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Active: segment created (incremented ID)
    Active --> Active: append entries to .log and .data
    Active --> Rotated: size exceeds max_segment_size
    Rotated --> Rotated: WalProcessor marks entries processed in .index
    Rotated --> [*]: fully processed, segment deleted
```

1. **Write**: New entries appended to current segment's `.log` and `.data` files
2. **Rotation**: When segment exceeds `max_segment_size` (64MB default), a new segment is created with incremented ID
3. **Processing**: `WalProcessor` reads unprocessed entries, writes to Iceberg, marks entries in `.index`
4. **Cleanup**: Only fully processed sealed segments are deleted.

### Data Serialization

Arrow RecordBatches are serialized to/from bytes using Arrow's IPC StreamWriter/StreamReader:

```rust
// Write
let mut writer = StreamWriter::try_new(&mut buffer, &batch.schema())?;
writer.write(batch)?;
writer.finish()?;

// Read
let reader = StreamReader::try_new(&data[offset..offset + size], None)?;
let batch = reader.into_iter().next().unwrap()?;
```

## Schema Versioning and Evolution

### Schema Definition System

Schemas are defined in `schemas.toml` at the repository root and compiled into the binary via `include_str!`. The system supports:

| Feature             | Description                                                                                                                                                             |
| ------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Versioning**      | Each signal type tracks a current `physical-vN` (e.g., `current_trace_version = "physical-v5"`)                                                                         |
| **Inheritance**     | A version can inherit all fields from a parent: `inherits = "physical-v1"`                                                                                              |
| **Field renames**   | Rename fields across versions: `{ from = "name", to = "span_name" }`                                                                                                    |
| **Field additions** | Add new fields: `{ name = "timestamp", type = "timestamp_ns", computed = "start_time_unix_nano" }`                                                                      |
| **Field removals**  | `{ name = "deprecated_field" }` drops an inherited field going forward only; no Parquet data is deleted                                                                 |
| **Computed fields** | Fields derived from other fields at write time                                                                                                                          |
| **Physical-only**   | `{ physical_only = true }` marks a field stored in Iceberg but absent from the client-visible logical schema; computed and partition-by fields are marked automatically |

### Schema Resolution

The `SchemaDefinitions` struct (`src/common/src/schema/schema_parser.rs`) resolves a versioned schema by:

1. Loading the base version's fields
2. If `inherits` is specified, recursively resolving the parent and starting with its fields
3. Applying `field_renames` to inherited fields
4. Appending `field_additions`
5. Applying `field_removals`

`SchemaDefinitions::version_chain` is a separate function that computes the forward hop order between two named versions by walking `inherits` backward from the target and reversing it -- version _names_ carry no ordering of their own, only `inherits` pointers do. This is what drives the live-table schema evolution described [below](#an-existing-tables-schema-tracks-and-catches-up-to-schemastomls-version); the resolution steps above are for resolving one version's field set, not for sequencing versions.

### Three version axes

"Version" means three independent things; do not read one as another. The
`flight-schemas` skill summarises this page.

1. **Flight wire format** vs Iceberg storage: the `*_v1_to_*` transforms in
   `src/writer/src/schema_transform.rs`. "v1"/"v2" in those names is historical
   and only means wire to storage.
2. **`physical-vN`**: the per-signal chain in `schemas.toml`, which moves when a
   table's storage shape changes.
3. **Logical schema version** (`logical_schema_version`, `LogicalSchema::VERSION`):
   the client-visible OTel schema in `common::schema::logical`. A field change
   there moves this axis only.

### Logical schema

`LogicalSchema::core()` (`src/common/src/schema/logical.rs`) is the one
client-visible schema that ingest, the Query IR and every dialect bind to. It
names fields the way OpenTelemetry does and says nothing about storage;
`schemas.toml` is its physical realization. `src/common/tests/schema_realization.rs`
checks that every physical column is a logical field (directly or by alias), an
attribute container, or `physical_only`.

A field is identified by `(source, level, name)`. The source is `logs`,
`traces`, `metrics`, `exemplars` or `profiles`; the level is an
`AttributeLevel` (`resource`, `scope`, `record`) for attributes and absent for
record metadata, so a resource and a record attribute with the same dotted name
are distinct fields. An exact level-less SignalDB name (such as
`resource.identity`) matches first, then a `resource.`/`scope.`/`record.`
qualifier; an unqualified name shadows record, then scope, then resource.
`LogicalType` is `String`, `Bool`, `Int64`, `Float64`, `TimestampNs`,
`DurationNs`, `Bytes` or `AnyValue`; log `body` is an `AnyValue`.

- **Record metadata** carries the OTLP fields the records have: log
  `severity_number`/`severity_text`/`trace_flags`/`event_name`/
  `observed_timestamp`, `dropped_*_count` on logs and traces, span kind and
  status numbers.
- **Join keys**: `core()` declares `trace_id` and `span_id` on `traces` and
  `logs`, and `trace.id`/`span.id` on `exemplars`. The other correlate keys
  (`CorrelateKey` in `query-ir`: profiles' `trace.id`/`span.id`, `series.id` on
  `metrics` and `exemplars`, `resource.identity`) resolve through planner
  aliases, not `core()` fields. `resource.identity` is a SignalDB-defined digest
  of the resource attribute set, flagged non-native.
- **Retrieval-only fields** can be read but not used in predicates: span
  events, the `{scope}.attributes` bags (which return the original `AnyValue`s,
  residue content included), and the metric bucket, bound and quantile lists.
- **Metrics** share one logical source. Use `metric.type`,
  `metric.temporality` and `metric.monotonic` to distinguish data points.
  The logical fields `metric.description`, `metric.unit` and `scope.name`
  expose existing columns in `metrics.physical-v4`. Project `point.attributes`,
  `scope.attributes` and `resource.attributes` separately to preserve the
  level of each key. Exemplars use the sibling `exemplars` source.
- **`physical_only`** columns exist in a table but are not logical fields
  (computed, partition, and other storage-only columns). Physical names are
  rejected in queries.

`LogicalSchema::VERSION` must equal `logical_schema_version` in `schemas.toml`;
a pinned fingerprint test fails when the field set changes without bumping
both. Attribute values are typed by the attribute type authority
(`src/common/src/schema/type_authority.rs`): values of the canonical type live
in the matching `{container}_str/_int/_double/_bool` map, and everything else
(off-type scalars, arrays, kvlists, bytes, empty or null values) stays in
`{container}_residue` (`typed_attributes.rs` names the columns).

### Flight wire vs Iceberg storage

The two shapes differ intentionally. Traces, as the transform targets them
(`physical-v4`, before the typed split):

| Aspect           | Flight wire                   | Iceberg (`physical-v4`)         |
| ---------------- | ----------------------------- | ------------------------------- |
| Span name field  | `name`                        | `span_name`                     |
| Duration field   | `duration_nano` (UInt64)      | `duration_nanos` (Long/Int64)   |
| Attributes field | `attributes_json`             | `span_attributes` (JSON string) |
| Resource field   | `resource_json`               | `resource_attributes`           |
| Time fields      | UInt64 (nanoseconds)          | Long/Int64 (nanoseconds)        |
| Events/Links     | `List<Struct>` (nested Arrow) | `String` (JSON serialized)      |
| Partition fields | None                          | `timestamp`, `date_day`, `hour` |

### Write-time transformation

Traces, logs and profiles are transformed in the writer's Flight `do_put`
handler before the batch is written to the WAL, to their last pre-typed shape.
For traces, `transform_trace_v1_to_v2()` targets a fixed `physical-v4` through
a compiled plan: field renames, `UInt64` to `Int64` casts, `List<Struct>`
events/links to JSON strings, and the computed `timestamp`/`date_day`/`hour`
columns. Logs target `physical-v3` and profiles `physical-v2`.

Metrics are different: a metrics batch stays in wire format (`data_json`) in the
WAL, and is shaped at commit by `transform_metrics_to_wide` and
`transform_metric_exemplars` (`storage/iceberg.rs`) into the typed `metrics` and
`metric_exemplars` tables.

The typed split also happens at commit, generically, in the table writer
(`IcebergTableWriter`): it resolves each key's canonical type through the
attribute type authority and splits every attribute container into the five
typed columns. That is how a traces `physical-v4` batch reaches the table's
`physical-v5` schema, and logs and profiles likewise.

### Label columns can be added to existing tables

Existing tables can gain optional string `label_<key>` columns after creation via `add_label_columns()` (`src/common/src/iceberg/evolution.rs`). The compactor no longer auto-promotes new label columns (it promotes to [typed per-level columns](#typed-promoted-attribute-columns) instead); the label path remains for pins and existing columns. The helper appends the columns to the current schema and commits `AddSchema` + `SetCurrentSchema` through `Catalog::update_table` — a metadata-only commit.

- **No data rewrite**: Parquet files written before the flip are never rewritten for it; readers null-fill the new columns for old files. The rewrite-coupled promotion backfills values at the next compaction.
- **Snapshot-pinned schemas remain reachable**: the previous schema stays in table metadata, so snapshots that pin it keep resolving.
- **Field ids** continue after the maximum id across the whole schema tree — including nested map key/value and list element ids — so new columns never collide with the attributes map's nested ids.
- **Collision-proof naming**: two attribute keys that sanitize to the same candidate name (e.g. `http.method` and `http_method` both → `label_http_method`) never share a column. Each column's field `doc` records its exact origin key (`"Materialized attribute label '<key>'"`) — the durable, authoritative key→column record, since Arrow/Parquet has no separate registry — and a colliding key is assigned the next free deterministic suffix (`label_http_method_2`). A key already holding a column (found by its origin-key `doc`, not by re-deriving the candidate name) always keeps it across calls, so an assignment is stable even as other keys are promoted or demoted around it.
- **Idempotent**: keys whose materialized column already exists (per the origin-key lookup above) are skipped; when nothing new remains, no commit is made.
- **Verified**: the table is reloaded after the commit and the evolved schema checked, because the SQL catalog's compare-and-swap can silently lose a race.

Requires iceberg-rust rev >= 96f28c18; earlier revisions resolved `current_schema` through the current snapshot's pinned schema id, so the flip never took effect (JanKaul/iceberg-rust#378).

An active [promotion pass](../operations/compactor/operations.md#attribute-promotion) drops an unpinned legacy label after `demote_streak` consecutive rewrites without recorded hits. The rewrite omits the redundant column and keeps the attribute map, so queries can still filter on the key.

### Typed promoted attribute columns

Attribute promotion adds a redundant typed copy of one (attribute level, key) home: a nullable column `attr_<level>_<key>` for level `resource`, `scope`, or `record`, typed as the key's canonical type (`String` → string, `Int64` → long, `Float64` → double, `Bool` → boolean). The per-type map stays the key's only canonical home and keeps every value, so dropping the column (demotion) is a metadata-only commit that loses nothing. The writer copies values from the level's typed map at ingest. The compactor uses the same operation to backfill existing files during rewrites.

- **Naming**: a key made of lowercase alphanumeric segments joined by single `.` or `_` gets a readable name, with `.` → `_` and `_` → `__` (`http.request.method` → `attr_record_http_request_method`, `http.response.status_code` → `attr_record_http_response_status__code`). Any other key gets `attr_<level>_<sanitized stem>___<8-hex FNV-1a hash>`.
- **Origin in `doc`**: each column's field `doc` records its (level, key). A name already held by a column of another origin is never retyped; the promotion is skipped with a warning.
- **Field ids** go past both the schema tree's maximum and `last_column_id`, and a dropped id is never reused.
- **Querying**: the IR reads `coalesce(promoted, home)` per level and uses a promoted column only when it has the canonical Arrow type. The dialects that lower to the IR resolve attributes the same way; the non-IR fallback paths read `label_<key>` directly and never `attr_*`.

Each promotion adds a nullable Boolean column named `__complete_attr_<level>_<key>` and enables a Parquet bloom filter on the value column. The writer and compactor set the flag to true after copying the key, including on rows where it is absent. Older files may already contain an empty value column. Their missing or null flag keeps the map fallback active. The next active promotion pass adds missing flags to existing promotions. Demotion removes both columns and the bloom property.

For equality on a single typed home, the IR adds `flag IS NULL OR promoted = literal` alongside the ordinary comparison. Iceberg can skip a whole file when the flag has no nulls and numeric bounds exclude the literal. For strings and booleans, SignalDB records only counts in the manifest because the pinned Iceberg writer can report the first row group's bounds for a whole file. Parquet retains per-group statistics for all four types, so it can still skip individual groups or every group in a file. A partially backfilled group retains the fallback for every unmarked row. Comparisons across multiple levels keep the original precedence rules.

The decision and demotion rules are operator-facing: see [Attribute Promotion](../operations/compactor/operations.md#attribute-promotion).

### An existing table's schema tracks and catches up to schemas.toml's version

Beyond ad hoc label columns, `common::iceberg::evolution` also brings a table's whole schema forward to `schemas.toml`'s current version whenever `ensure_table` loads it (not just at creation) — the general-purpose counterpart to the label-specific helper above, and the mechanism issue #1208's `span_kind_number`/`status_code_number`/dropped-count columns ship through. Covers every `schemas.toml`-sourced signal: traces, logs, `metrics`, `metric_exemplars`, and profiles.

- **Version tracked as a table property**, not a separate migrations store: `signaldb.schema.version` (e.g. `"physical-v3"`) is stamped in the same commit as any schema change (`SetProperties` alongside `AddSchema`/`SetCurrentSchema`). A table's version and its actual columns can never diverge independently of the table's own commit history the way an external tracking table could.
- **Diffed by field name against the table's live schema**, never by regenerating `ResolvedSchema::to_iceberg_schema()` fresh — that function assigns field ids positionally on every call, safe only for a table created new; diffing a live table by position would shift every field after a removal and corrupt the id mapping already burned into its Parquet files. `diff_schema` instead reuses existing ids untouched and mints new ones (past both the schema tree's true maximum and the metadata's `last_column_id`) only for genuine additions.
- **Hop-by-hop when the starting version is known**: a table recorded at an older version walks each intervening `schemas.toml` version in order (`SchemaDefinitions::version_chain`, which walks `inherits` backward from the target and reverses — version names carry no ordering of their own).
- **Straight to current, additions only, when the starting version is untrusted**: a table with no recorded property (pre-dates this mechanism), or one whose recorded property isn't actually found while walking `version_chain` back from the current version (a corrupted or retired version name), skips hop-walking and migrates directly to the current version in one step, never renaming or removing a field. Hop-by-hop removal assumes the starting shape is trusted; an inferred baseline isn't — a table already ahead of an early hop could otherwise lose fields the diff can't tell it legitimately has.
- **Renames preserve the field id**: a hop's own `field_renames` (e.g. v1→v2's `name`→`span_name`) are resolved as a rename in place, not a removal plus a fresh-id addition — Iceberg readers map columns by id, so re-adding under a new id would orphan every historical value written under the old name's id.
- **No backfill**: additions are always nullable and historical rows are never rewritten; `field_removals` only stops a column being read/written going forward, it never deletes the column's data from already-written Parquet files.

## Multi-Tenant Storage Isolation

### Isolation Summary

```
Tenant: "acme" (slug: "acme")
├── Dataset: "production" (slug: "prod")
│   ├── WAL:         .data/wal/acme/production/traces/
│   ├── Iceberg NS:  ["acme", "prod"]
│   ├── Object Path: .data/storage/acme/prod/traces/
│   └── DataFusion:  acme.prod.traces
│
└── Dataset: "archive" (slug: "archive")
    ├── WAL:         .data/wal/acme/archive/traces/
    ├── Iceberg NS:  ["acme", "archive"]
    ├── Object Path: s3://acme-archive/signals/acme/archive/traces/  (override)
    └── DataFusion:  acme.archive.traces
```

### Slug-Based Naming

All storage paths and Iceberg identifiers use **slugs** (URL-friendly identifiers), not raw IDs. Slugs are resolved from the tenant/dataset configuration:

- `CatalogManager::get_tenant_slug(tenant_id)` -- returns slug from config, or `tenant_id` if not found
- `CatalogManager::get_dataset_slug(tenant_id, dataset_id)` -- returns slug from config, or `dataset_id` if not found

### Table Creation Flow

When the `WalProcessor` encounters data for a new tenant/dataset/table combination:

1. Resolve `tenant_slug` and `dataset_slug` from `CatalogManager`
2. Resolve `StorageConfig` (per-dataset override or global)
3. Call `CatalogManager::ensure_table()`, which delegates to `IcebergTableManager::ensure_table()`:
   - Try `load_tabular()` -- a single catalog round-trip returning fresh metadata
   - On not-found, `create_namespace` (idempotent) then create with `CreateTableBuilder`:
     schema, partition spec (Hour on timestamp) and sort order from `iceberg/schemas.rs`
     matched by table name, location `{tenant_slug}/{dataset_slug}/{table_name}` relative
     to the object store root
   - On found, the table is reconciled before it is handed back: metadata-pruning
     properties are backfilled, the declared sort order is added if the table predates it,
     and the schema is evolved to the current `schemas.toml` version. Each step is
     idempotent and commits at most once per table
   - Concurrent "already exists" errors resolve by reloading the table
4. The returned `Table` handle is deliberately **not cached** (issue #537): a handle carries
   metadata as of load time, and a cached handle would hide snapshots committed by other
   writers. Callers re-call `ensure_table` whenever they need a current view. (The
   `WalProcessor` does cache `IcebergTableWriter` instances per combination, but each
   write re-resolves the table through `ensure_table`.)

### Configuration Toggles

Table creation can be controlled per-tenant via `[schema.default_schemas]`:

```toml
[schema.default_schemas]
traces_enabled = true
logs_enabled = true
metrics_enabled = true
# custom_schemas = { "custom_table" = "..." }
```

## Key Implementation Files

| File                                       | Purpose                                                                                                                                          |
| ------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| `schemas.toml`                             | Schema definitions with versioning and inheritance                                                                                               |
| `src/common/src/iceberg/mod.rs`            | Iceberg catalog creation (SQLite `SqlCatalog`)                                                                                                   |
| `src/common/src/iceberg/schemas.rs`        | Table schemas, partition specs, `TableSchema` enum                                                                                               |
| `src/common/src/iceberg/names.rs`          | Namespace/identifier/location builders                                                                                                           |
| `src/common/src/iceberg/table_manager.rs`  | `IcebergTableManager::ensure_table()` -- load-or-create tables                                                                                   |
| `src/common/src/iceberg/evolution.rs`      | `add_label_columns()`/`remove_label_columns()` (label columns) and `ensure_schema_current()` (schemas.toml-tracked traces/logs schema evolution) |
| `src/common/src/schema/schema_parser.rs`   | TOML schema parser with inheritance resolution                                                                                                   |
| `src/common/src/schema/iceberg_schemas.rs` | Backward-compatibility re-export of `iceberg/schemas.rs`                                                                                         |
| `src/common/src/catalog_manager.rs`        | `CatalogManager` singleton for shared Iceberg catalog                                                                                            |
| `src/common/src/storage.rs`                | Object store creation from DSN, path resolution                                                                                                  |
| `src/common/src/wal/mod.rs`                | WAL implementation (segments, entries, flush, cleanup)                                                                                           |
| `src/common/src/config/mod.rs`             | Configuration structs including tenant/dataset/storage                                                                                           |
| `src/writer/src/storage/iceberg.rs`        | `IcebergTableWriter` -- table creation and data writes                                                                                           |
| `src/writer/src/processor.rs`              | `WalProcessor` -- background WAL-to-Iceberg processing                                                                                           |
| `src/writer/src/schema_transform.rs`       | Flight wire -> physical schema transformation                                                                                                    |
| `src/querier/src/flight.rs`                | `TenantCatalog` -- DataFusion/Iceberg namespace bridge                                                                                           |
| `src/querier/src/query/table_ref.rs`       | Safe table reference construction with slug validation                                                                                           |

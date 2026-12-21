---
audience: contributor
type: decision-record
status: record
---

# Apache Iceberg Rust compatibility

**Keep the current fork.** As of 2026-12-21, Apache lacks a public transaction
for committing compaction output and its writer ignores per-column bloom
properties. Recheck [SignalDB #1486](https://github.com/cedricziel/signaldb/issues/1486)
when **both** capabilities land. Closing the [write epic](https://github.com/apache/iceberg-rust/issues/2269)
as unplanned did not deliver the transaction. Until then, defer a migration spike.

## Versions checked

- [SignalDB at 12346310](https://github.com/cedricziel/signaldb/blob/12346310c3d4d698574a6e4e85c79d022a5bae3c/Cargo.toml)
  pins the JanKaul fork at `297fd36` with DataFusion 56, Arrow/Parquet 60,
  SQLx 0.9 and fixes for UTF-8 strings and hour-boundary pruning.
- [Apache v0.11.0](https://github.com/apache/iceberg-rust/blob/v0.11.0/Cargo.toml)
  still uses DataFusion 54 and Arrow/Parquet 58.4. The findings below use
  [Apache core at 8b86006](https://github.com/apache/iceberg-rust/tree/8b8600604f493912f438aa432d19256ad3123022)
  and the [separate DataFusion provider at 29178c0](https://github.com/apache/datafusion-iceberg/blob/29178c0590e8ed74a3e71727e6497c09b7c8478b/Cargo.toml).
  The provider uses DataFusion 56 but pins [core at 0c6e6b6](https://github.com/apache/iceberg-rust/tree/0c6e6b64a8963ca21d4646352a242771aa2dfa52).
  Both core revisions use Arrow/Parquet 60.2. Check the provider's actual pin
  before relying on newer core features.

## Blockers in issue order

1. **Compaction remains blocked.** [SignalDB's compactor](https://github.com/cedricziel/signaldb/blob/12346310/src/compactor/src/commit.rs)
   needs atomic replacement of either selected files or the whole table, with
   conflict detection if the snapshot moves. [Copy-on-write](https://github.com/apache/iceberg-rust/blob/8b860060/crates/iceberg/src/cow_rewrite/mod.rs)
   returns file sets without committing them. [Manifest merging](https://github.com/apache/iceberg-rust/pull/3564)
   is internal. The [public transaction API](https://github.com/apache/iceberg-rust/blob/8b860060/crates/iceberg/src/transaction/mod.rs)
   still only appends data. Track [rewrite #3585](https://github.com/apache/iceberg-rust/pull/3585)
   and [overwrite #3300](https://github.com/apache/iceberg-rust/pull/3300).
   Verify scoped commits preserve unrelated files and whole-table commits cannot lose concurrent appends.
2. **Bloom writes remain blocked.** The [Parquet writer](https://github.com/apache/iceberg-rust/blob/8b860060/crates/iceberg/src/writer/file_writer/parquet_writer.rs)
   ignores the enable, false-positive probability and distinct-count properties
   [SignalDB emits](https://github.com/cedricziel/signaldb/blob/12346310/src/common/src/schema/mod.rs)
   for IDs and selected labels or attributes. Read pruning requires filters
   already in the file. [#3148](https://github.com/apache/iceberg-rust/pull/3148)
   closed unmerged. Track [#3147](https://github.com/apache/iceberg-rust/issues/3147)
   and verify actual row-group filters, including on the trace index.
3. **Metrics work on core main only.** The writer's `from_table_properties`
   now honors per-column `counts`. This retains counts without storing bounds
   for free text such as `body` and `status_message`. The provider's pin lacks
   this change. `truncate(N)` still behaves like `full`, which does not affect
   SignalDB's current policy.
4. **Ordering remains incomplete.** Transforms and per-file scan order IDs
   exist. The writer does not automatically record Parquet `sorting_columns`
   and manifest `sort_order_id`. The [provider scan](https://github.com/apache/datafusion-iceberg/blob/29178c05/crates/datafusion/src/read/scan.rs)
   reports no ordering. Preserve the [per-file checks](../storage-layout.md#declared-sort-order)
   so mixed or unattested files retain an explicit sort.
5. **Metadata cleanup works on both core revisions.** The [SQL catalog](https://github.com/apache/iceberg-rust/blob/8b860060/crates/catalog/sql/src/catalog.rs)
   calls [best-effort deletion](https://github.com/apache/iceberg-rust/blob/8b860060/crates/iceberg/src/catalog/utils.rs)
   after a successful commit when `write.metadata.delete-after-commit.enabled`
   is set. This removes files dropped from the metadata log by
   `write.metadata.previous-versions-max`. Snapshot expiry is separate.
6. **SQLite remains blocked.** The SQL pool exposes no per-connection setup.
   The fork sets WAL and a 30-second busy timeout. [SignalDB adds](https://github.com/cedricziel/signaldb/blob/12346310/src/common/src/iceberg/mod.rs)
   `synchronous = normal` on SQLite only. The [Apache catalog](https://github.com/apache/iceberg-rust/blob/8b860060/crates/catalog/sql/Cargo.toml)
   uses SQLx 0.8. Enabling its SQLite driver with SQLx 0.9.1 resolves
   `libsqlite3-sys` to 0.30.1 in an isolated Cargo probe. Requiring SignalDB's
   locked 0.40.0 fails because both versions link `sqlite3`.
7. **Storage still needs integration.** [FileIO](https://github.com/apache/iceberg-rust/blob/8b860060/crates/iceberg/src/io/mod.rs)
   accepts a storage factory. Apache ships OpenDAL for object storage and
   [the S3 object_store implementation](https://github.com/apache/iceberg-rust/pull/3165)
   remains open. Verify shared store configuration and credentials across
   catalog, writer and scans. The provider uses Iceberg's Arrow reader, so
   [SignalDB's footer cache rule](https://github.com/cedricziel/signaldb/blob/12346310/src/common/src/parquet_metadata_cache.rs)
   targeting DataFusion `ParquetSource` would miss these scans.
8. **External files remain conditional.** Both `parquet_files_to_data_files`
   and `parquet_to_data_file_builder` are crate-private in the Parquet writer.
   This matters if SignalDB supplies its own Parquet files to preserve bloom
   or ordering behavior.

## Trace lookup and replay

[The trace index](../storage-layout.md#trace-id-companion-table)
now has a writer. Preserve its 16 prefix shards, event-hour postings,
`(trace_id, ts_hour)` order and `trace_id` blooms. The traces table still sorts
by timestamp first. [Apache append](https://github.com/apache/iceberg-rust/blob/8b860060/crates/iceberg/src/transaction/append.rs)
supports custom snapshot properties. A future candidate must also pass
[the writer's replay and conflict tests](https://github.com/cedricziel/signaldb/blob/12346310/src/writer/src/storage/iceberg.rs).
Verify the index append token on the current lineage before publishing spans,
commit the index UUID with the spans and WAL marker, then reload the marker.
An index failure must block publication. A span conflict can leave duplicate
postings on replay. Recheck complete lookup across hour boundaries and warm
footer reuse for [#880](https://github.com/cedricziel/signaldb/issues/880).

[Index maintenance](https://github.com/cedricziel/signaldb/blob/12346310/src/compactor/src/trace_index.rs)
also depends on scoped overwrite. Backfill commits postings with the covered
trace snapshot and earliest complete hour. Maintenance reloads that boundary
before discarding expired postings. It deduplicates settled files across
shards in one transaction because shards can share a manifest. Test a
**remove-only** commit when all selected postings expire, as well as a rewrite
that preserves fresh files in the same manifest. A gap in snapshot ancestry
or a mismatched index UUID invalidates coverage and requires a direct scan.

## Reproduce the upstream checks

Run in the Apache core checkout at `8b86006`. These exercise the primitives in
isolation. The deletion tests use the memory catalog. Verify the SQL call site
separately and inspect the public transaction API before concluding that a
passing internal rewrite test supplies a usable commit.

```sh
cargo test -p iceberg --lib -- cow_rewrite:: transaction::snapshot::merging:: \
  test_parquet_writer_honors_metrics_modes removed_metadata_file \
  test_set_snapshot_properties test_replace_sort_order_with_transform_commits
cargo test -p iceberg-catalog-sql --lib
```

To reproduce the SQLite conflict, create a disposable library outside both
workspaces. Add these dependencies, substituting the Apache checkout path.
Run `cargo metadata --format-version 1` and inspect the resulting lockfile.
Then add `libsqlite3-sys = "=0.40.0"` and repeat to check whether the
catalog driver can coexist with SignalDB's locked SQLite binding.

```toml
[dependencies]
iceberg-catalog-sql = { path = "/path/to/iceberg-rust/crates/catalog/sql" }
sqlx = { version = "=0.9.1", default-features = false, features = ["sqlite"] }
sqlx08 = { package = "sqlx", version = "=0.8.6", default-features = false, features = ["sqlite"] }
```

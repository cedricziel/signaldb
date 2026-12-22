---
audience: operator
type: reference
status: living
sources:
  - src/common/src/self_monitoring/**
  - otel/registry/**
---

# Self-Monitoring Trace Model

The spans SignalDB emits about its own operation follow the OpenTelemetry
semantic conventions, pinned at **semconv v1.43.0** (the `schema_url` on
every exported resource). The instrumentation scopes carry SignalDB's own
registry URL, `https://cedricziel.github.io/signaldb/schemas/<version>`, where `<version>` is
the SignalDB release that emitted the telemetry: `otel/registry/manifest.yaml`
defines the `signaldb.*` attributes on top of that semconv pin, release-please
bumps its version with each release, and the build script hands it to the
code as `SIGNALDB_SCHEMA_URL`. This page is the
operator-facing reference: what spans exist, what they're named, and what
changed if you had dashboards on the old names.

This page covers spans only. Counter/histogram/gauge instruments (e.g.
`signaldb.wal.entries_written`, `signaldb.wal.corrupt_entries` with its
`record=log|data` attribute, `signaldb.wal.instances`,
`signaldb.wal.instance_cap_hits` with its `outcome=evicted|over_cap`
attribute, `signaldb.wal.list_failures`) are defined
in `src/common/src/self_monitoring/app_metrics.rs`; WAL-specific ones are
documented alongside their recovery behavior in
[WAL Persistence](wal-persistence.md#monitoring-and-alerting).

The registry is no longer spans-only, though: the compactor's job counters
(`compactor.jobs.started`/`.succeeded`/`.failed`, scraped as
`compactor_jobs_*_total`) are declared there as `type: metric` groups, so
their names and label sets are governed the same way. Those are rendered by
hand on the compactor's own Prometheus endpoint rather than through the OTel
SDK, and a test in the compactor fails the build if the two disagree — see
[Compactor Operations](compactor/operations.md#compaction-retries).

The querier counter `signaldb.query.trace_index_fallbacks` records
[full scans after an index fallback](query-ordering.md#trace-lookups-without-a-time-range).
It carries no tenant or trace ID labels. Disabled deployments and
queries with explicit bounds bypass the index without incrementing it.

Two writer instruments are worth naming here because they are read together:
`signaldb.writer.commit_duration` (histogram, `tenant` attribute) is how long
one group's Iceberg commit took, and `signaldb.writer.groups_deferred` (gauge)
is how many groups the commit-coalescing floor held back on the last cycle.
Groups commit concurrently, so one tenant's slow commits appear as that
tenant's latency rather than as everyone's — a p99 that rises for a single
`tenant` value is that tenant's catalog or object store, while one that rises
across all of them is shared infrastructure. A sustained non-zero
`groups_deferred` alongside rising `signaldb.wal.entries_pending` means commits
are not keeping up regardless of which.

A third, related gauge: `signaldb.writer.entries_deferred_by_budget` counts WAL
entries a WAL's backlog held past `[writer].max_drain_bytes_per_cycle`, or past
the fixed limit of 65,536 entries, on the last drain cycle — left durable and unprocessed, retried on a later cycle
rather than decoded to Arrow all at once. Distinct from `groups_deferred` (the
commit-coalescing floor holding back _decoded_ groups): this one is entries the
cycle never even decoded. Expect brief non-zero spikes right after a restart
that recovers a large backlog; sustained non-zero means the backlog is larger
than the budget drains per tick.

A fourth: `signaldb.writer.commit_failures` (counter, `signaldb.tenant.id` and
`kind` attributes) counts group commit attempts that did not land, split into
`permanent` (a routing/schema fault or an unknown target table — the batch
itself will never commit) and `transient` (a catalog/object-store/WAL-index
outage, expected to clear on its own). Only `permanent` failures count toward
an entry's dead-lettering budget; a sustained `transient` rate with no drop in
`signaldb.wal.entries_pending` means a dependency is down, not that data is
being lost — the affected entries stay pending and retry once it recovers.

One acceptor counter pairs with those: `signaldb.acceptor.resends_dropped`
(`signaldb.tenant.id` and `signal` attributes) counts client resends of a batch the
same acceptor had already made durable, acknowledged without being forwarded
again (`[acceptor].retry_dedup_window`). A resend that reaches another acceptor
replica, or arrives after a restart, is forwarded and dropped at the writer
instead, counted by `signaldb.writer.ingest_duplicates_dropped` alongside the
acceptor's own forward retries. A steady `resends_dropped` rate means clients
give up before the acceptor answers: its ingest latency exceeds their export
timeout.

`signaldb.writer.attribute_type_mismatches` (counter; `signaldb.tenant.id`,
`signal`, `level` and `reason` attributes) counts attribute values that did not
match their field's canonical type. With `reason=off_type`, the value was
stored as sent in the residue: it can still be retrieved, but it can't be
filtered as a typed value. With `reason=pin_conflict`, a
`[[schema.attribute_types]]` pin retyped a field that data had already typed.
Each affected key is logged once per writer process, and its running total is
the `off_type_count` returned by `GET /api/v1/schema/attributes/{key}`. The
metric never carries the attribute key.

## Resource identity

Every service exports with:

| Attribute                     | Value                                                                                                                                  |
| ----------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `service.namespace`           | `signaldb`                                                                                                                             |
| `service.name`                | `signaldb-acceptor`, `signaldb-router`, `signaldb-writer`, `signaldb-querier`, `signaldb-compactor` (or `signaldb` in monolithic mode) |
| `service.version`             | crate version                                                                                                                          |
| `service.instance.id`         | per-process UUID                                                                                                                       |
| `process.pid`                 | process ID                                                                                                                             |
| `process.creation.time`       | process start time (RFC 3339)                                                                                                          |
| `deployment.environment.name` | `[self_monitoring] environment` config key (default `production`)                                                                      |

The deprecated `deployment.environment` attribute is no longer emitted.

## Span model

```mermaid
flowchart LR
    C[Client trace] -->|traceparent| A["SERVER<br/>POST /v1/traces"]
    A --> W1["CLIENT<br/>…FlightService/DoPut"]
    W1 --> W2["SERVER<br/>…FlightService/DoPut"]
    W2 -.->|span link| B["INTERNAL batch<br/>(writer WAL processor)"]
    C2[Query client] -->|traceparent| R["SERVER<br/>GET /api/traces/{id}"]
    R --> Q1["CLIENT<br/>…FlightService/DoGet find_trace"]
    Q1 --> Q2["SERVER<br/>…FlightService/DoGet find_trace"]
    Q2 --> P["INTERNAL<br/>signaldb.query.plan / execute"]
```

- **HTTP boundaries** (router APIs, acceptor OTLP/HTTP + remote-write,
  health): SERVER spans named `{method} {route}` with the stable `http.*`
  attributes. 4xx leaves span status unset (caller fault); 5xx sets Error +
  `error.type`.
- **gRPC/Flight boundaries**: SERVER and CLIENT spans named by the
  fully-qualified method plus a low-cardinality detail
  (`arrow.flight.protocol.FlightService/DoGet query_ir`,
  `…/DoAction compact_dry_run`, OTLP
  `opentelemetry.proto.collector.trace.v1.TraceService/Export`), carrying
  `rpc.system.name=grpc`, `rpc.method`, string `rpc.response.status_code`.
  Server spans fail only on server-fault codes; client spans on any non-OK.
  CLIENT spans also carry `server.address`/`server.port` (the resolved
  target, from service discovery); SERVER spans carry
  `network.peer.address`/`network.peer.port` (the connecting socket, from
  `tonic::Request::remote_addr()`) when available.
- **Outbound HTTP**: CLIENT spans named `{method} {url}` for a single
  outbound HTTP request — today the router's OIDC relying party calling its
  provider's discovery, token, and JWKS endpoints — carrying
  `http.request.method`, `url.full`, and `http.response.status_code` per the
  HTTP client semantic conventions. A response `>= 400` sets span status
  Error with `error.type` the status code; a transport failure with no status
  records the error directly. The factory (`http_client_span`) requires the
  `url` to be free of query-string secrets, which the OIDC endpoints it backs
  never carry.
- **SQL catalog**: CLIENT spans `{verb} signaldb-catalog` with
  `db.system.name` / `db.operation.name` / `db.namespace` /
  `db.query.text` (literal-sanitized, same `?`-placeholder convention as
  the query stages below — sqlx binds values rather than interpolating
  them, so there's normally nothing to strip).
- **Query stages**: `signaldb.query.plan` / `signaldb.query.execute`
  INTERNAL spans with `signaldb.query.rows`/`batches`; recorded query text
  is always literal-sanitized (`… WHERE name = ?`). A `graph` result runs
  under a `signaldb.query.graph` INTERNAL span. It logs a warning with
  `signaldb.graph.dropped_nodes`/`max_nodes` when the node cap drops nodes,
  and with `signaldb.graph.max_rows` when a sub-query reaches the row cap.
- For **Parquet scans**, IR and raw SQL queries emit a `signaldb.query.scan`
  child span for each executed Parquet partition, including Iceberg data
  files. Compare `signaldb.query.scan.elapsed_ns` with the execute span to
  identify slow reads. It includes scan startup, I/O waits and decoding,
  excluding time downstream operators spend between batches. The span
  itself covers the stream lifetime and can include those gaps. Parallel
  scans overlap, so their times do not add up to query latency.
  `signaldb.query.scan.bytes` reports DataFusion's `bytes_scanned` and
  `signaldb.query.scan.files` counts distinct files with positive reads
  within that partition. A split file can count in several partitions.
  Early termination reports work observed before the stream closed.
- **Discovery reads**: `discovery {kind}` INTERNAL span around
  `describe: fields` / `describe: values` and `GET /api/v1/query/sources`,
  with `signaldb.discovery.kind` (`fields`/`values`/`sources`),
  `signaldb.discovery.source`, and `signaldb.discovery.cost_mode`
  (`metadata`, or `sampled_scan` for a sampled `describe: values`, the one
  discovery read that reaches a querier).
- **Background jobs**: `compaction`, `retention_enforcement`,
  `orphan_cleanup` root INTERNAL spans with `signaldb.tenant.id` /
  `signaldb.dataset.id` / `signaldb.table` and affected-object counts
  (`signaldb.job.partitions_dropped`, `…snapshots_expired`,
  `…files_deleted`, `…bytes_reclaimed`).

  Orphan cleanup carries enough to reconstruct a pass without reading the
  source: why it declined a table (`signaldb.job.skip_reason`,
  `…estimated_live_files` against `…live_files_threshold`), what it saw
  (`…live_files`, `…total_files`, `…scanned_metadata_files`,
  `…candidates`, `…grace_period_hours`), and what it did
  (`…files_deleted`, `…bytes_reclaimed`, `…deletion_failures`,
  `…dry_run`). Counts are emitted as `i64` — the registry types them as
  `int`, and `usize`/`u64` would otherwise bridge to OpenTelemetry as
  strings and break numeric queries. Per-file deletion detail stays in
  plain logs: a path per file is unbounded cardinality and does not belong
  in span attributes.

- **WAL fan-in**: the writer's batch span **links** to every distinct
  source ingest trace (one link per origin, never a parent).
- **Telemetry processors**: the acceptor wraps applying a tenant's matching
  OTTL processors in one INTERNAL `processors.apply` span
  (`signaldb.tenant.id`, `signaldb.dataset.id`, `signaldb.signal`,
  `signaldb.processors.count`), plus per-statement counters for statements
  applied and errored and a counter of requests rejected by
  `error_mode: propagate` — see `docs/users/processors.md`.
- **MCP tool calls** (the `signaldb-mcp` sidecar, when its
  `[self_monitoring]` is enabled): every `tools/call` runs in one INTERNAL
  span named `tools/call {tool}` (`mcp.method.name=tools/call`,
  `gen_ai.tool.name`, `mcp.session.id`, `signaldb.tenant.id`,
  `signaldb.dataset.id`), parented to the client's `traceparent` when the
  HTTP request carried one. Status is Error + `error.type` only for a
  failed call — a router `4xx` (denied) or throttled outcome leaves it
  unset. Arguments and results are never recorded. The MCP HTTP requests
  themselves are `POST /mcp` SERVER spans like every other HTTP boundary.
  The pinned semconv snapshot keeps the MCP and GenAI attribute names only
  as deprecated shells (moved to the GenAI conventions repository);
  `otel/registry/` references `mcp.session.id` and declares the
  `signaldb.mcp.outcome` label, and the factory pins all names to the
  semconv crate. Alongside the span, each call emits one audit event
  (`signaldb_mcp::audit`: `tool`, `tenant_id`, `dataset`, `session_id`,
  `outcome`, `duration_ms`, `error.type`) and records the
  `signaldb.mcp.tool_calls` counter (by `gen_ai.tool.name` and
  `signaldb.mcp.outcome`: `ok | truncated | denied | throttled | error`)
  and the `signaldb.mcp.tool_call.duration` histogram (seconds, by tool) —
  Prometheus `signaldb_mcp_tool_calls_total` /
  `signaldb_mcp_tool_call_duration_seconds`. See
  [MCP server](../users/mcp.md#audit-and-observability).

Trace continuity: a caller-supplied W3C `traceparent` is honored at every
boundary, and the sampler is parent-based by default (an unrecognized
`OTEL_TRACES_SAMPLER` value also falls back to parent-based).

The HTTP middleware also returns the server span's context to the caller on
every response (`Server-Timing: traceparent;desc="..."` + `traceresponse`,
plus `dur` stage timings), with the trace flags reflecting the sampling
decision. Headers are omitted when self-monitoring is disabled and on
`_system` tenant requests. Caller-facing reference:
[Trace Context on HTTP Responses](../users/response-trace-context.md).

## Flight exceptions

When the querier records a Flight error with `record_span_exception`, it marks
the span as failed and writes one `ERROR` log with the error text as its body.
Set `OTEL_SEMCONV_EXCEPTION_SIGNAL_OPT_IN` on the querier (or monolith) before
starting it to choose where the structured exception appears.

| Value | Span event | Log record |
| --- | --- | --- |
| Unset or unrecognized | `exception` with `exception.message` | Plain error log |
| `logs/dup` | `exception` with `exception.message` | `exception` with `exception.message` |
| `logs` | None | `exception` with `exception.message` |

For a [phased migration](https://opentelemetry.io/docs/specs/semconv/exceptions/exceptions-logs/),
start with `logs/dup` and verify that the log's trace and span IDs match the
failed span. Switch dashboards and alerts to the log record before setting
`logs`. Counting both signals during the transition counts each failure twice.

## Renames (breaking for dashboards)

| Old                                                       | New                                                   |
| --------------------------------------------------------- | ----------------------------------------------------- |
| span `flight_do_get`                                      | `arrow.flight.protocol.FlightService/DoGet <verb>`    |
| span `flight_do_put`                                      | `arrow.flight.protocol.FlightService/DoPut`           |
| span `compaction_job`                                     | `compaction`                                          |
| field `tenant_id`                                         | `signaldb.tenant.id`                                  |
| field `dataset_id` / `dataset`                            | `signaldb.dataset.id`                                 |
| field `table` / `table_name`                              | `signaldb.table`                                      |
| field `entry_count`                                       | `signaldb.wal.entry_count`                            |
| field `operation` / `data_size` / `entry_id` (WAL spans)  | `signaldb.wal.operation` / `…data_size` / `…entry_id` |
| field `wal_dir`                                           | `signaldb.wal.dir`                                    |
| field `address` / `addr` (listener startup)               | `signaldb.service.address`                            |
| field `service_type` / `service_id` (bootstrap)           | `signaldb.service.type` / `service.instance.id`       |
| field `dsn`                                               | `signaldb.catalog.dsn` (object store: `url.full`)     |
| field `limit` (concurrent-query rejection)                | `signaldb.querier.max_concurrent_queries`             |
| field `catalog` (querier catalog registration)            | `signaldb.catalog.name`                               |
| field `memory_limit_mb` / `memory_pool_fraction`          | `signaldb.querier.memory_limit_mb` / `…pool_fraction` |
| field `total_ram_bytes`                                   | `signaldb.querier.host_memory_bytes`                  |
| field `candidates_identified` (orphan-cleanup summary)    | `signaldb.job.candidates`                             |
| field `bytes_freed` (orphan-cleanup summary)              | `signaldb.job.bytes_reclaimed`                        |
| field `cleanup_skipped_threshold`                         | `signaldb.job.tables_skipped`                         |
| field `datasets_checked` / … (reconcile pass)             | `signaldb.job.datasets_checked` / …                   |
| resource `deployment.environment` (= `"self-monitoring"`) | `deployment.environment.name` (config-sourced)        |

## Conventions registry and enforcement

The `signaldb.*` attributes are declared in `otel/registry/` (an OTel
Weaver registry layered on upstream semconv v1.43.0). CI validates the
registry (`weaver registry check`), pins code↔registry drift
(`registry_pins` test), enforces span-construction rules (no bare
`#[tracing::instrument]`; `otel.kind` only in the span factories), and the
**Weaver Live Check** workflow boots the monolithic binary against a
`weaver registry live-check` listener. The check fails on violation-level
findings, or if it receives no spans or no logs. It also reports
`registry_coverage` per PR.

After editing the registry, run `scripts/weaver-registry.sh generate` and
commit the regenerated `src/common/src/self_monitoring/attribute.rs`. The
script uses Docker with Weaver v0.26.1 and local rustfmt. Set `WEAVER_BIN`
to a local Weaver v0.26.1 executable to run without Docker. CI regenerates
the constants and rejects drift. Span factory tests check the declared
fields and exported values against those constants.

Run `scripts/weaver-registry.sh diff` with release tags and full history
available. The registry follows the common crate, so the baseline is the
nearest reachable `common-v*` release. CI checks Weaver's registry diff
and compares resolved types because Weaver can omit type changes. New
keys are allowed. Removing or retyping a released `signaldb.*` key fails
the check. To migrate consumers, add a new key and retain the old one.
An incompatible migration requires an explicit reviewed change to the gate.

Spans carry only registry-declared attributes. The tracing→OTel bridge's
convenience attributes (`busy_ns`, `idle_ns`, `target`, `code.*`) are
disabled at construction (`common::self_monitoring::otel_span_layer`,
pinned by the `otel_bridge_attrs` test) — don't build dashboards on them.

Three bridge-emitted attribute families cannot be disabled and are instead
whitelisted for live-check via finding filters in the repo-root
`.weaver.toml`: `thread.id`/`thread.name` on spans (upstream semconv at
`development` stability — kept deliberately), `level`/`target` on span
events (stamped unconditionally by tracing-opentelemetry's event bridge),
and the `not_stable` advice for our own `signaldb.*` attributes (the
SignalDB registry is `development` by design). `info!`/`warn!` events
become span events inside instrumented spans and OTel log records
everywhere, so their fields must be declared in the resolved registry —
`signaldb.*` for SignalDB-specific fields, or an upstream semconv attribute (e.g. `file.path`) where one
fits. Per-item developer detail belongs at `debug!`, which the default
`info` level keeps out of telemetry.

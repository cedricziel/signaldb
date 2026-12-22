---
name: architecture
description: SignalDB architecture reference - FDAP stack, write/query data flow, service components, deployment models, and dual catalog system. Use when understanding how components fit together, data flow, or system design.
user-invocable: false
sources:
  - src/router/src/endpoints/flight_decode.rs
  - docs/architecture/overview.md
  - src/signaldb-bin/src/**
  - src/query-ir/src/**
  - src/querier/src/query/ir_planner.rs
  - src/router/src/endpoints/query.rs
  - Cargo.toml
---

# SignalDB Architecture Reference

Read `docs/architecture/overview.md` for the workspace crate table, the
write/query data flow (telemetry processors, per-`(tenant, dataset, signal)`
WALs, the typed attribute split, the writer's table reconciler), per-service
ports/capabilities, the router's query surfaces and UI/session/OIDC endpoints,
the compactor's lifecycle tasks and per-table locking, deployment models,
multi-tenancy, and the dual catalog system (service catalog vs. Iceberg
catalog, the latter on SQLite or PostgreSQL).

Read `docs/architecture/fdap.md` for what each of Flight/DataFusion/Arrow/
Parquet does and where SignalDB deviates from canonical FDAP (Iceberg table
format, WAL in front of the columnar path, semconv-based semantics).

The monolith reserves all listener sockets before registration. See
`src/signaldb-bin/src/listeners.rs` for supervision and shutdown ordering.

The monolith shares the router's service catalog across all registrations.
Each service keeps its own heartbeat. The Iceberg catalog is separate.

For the native Query IR (`POST /api/v1/query`), read
`docs/users/querying-ir.md` (document shape, single trace lookup without a range, pipeline stages, envelopes,
multi-query formulas, pagination) and
`docs/architecture/flight-communication.md`'s "Query IR Execution Notes"
(the `query_ir` Flight ticket and `src/querier/src/query/ir_planner.rs`
lowering internals: Metric Series via `metric_ops`, `safe_ident` result
aliasing, exception-event UDF resolution, physical-name rejection).

The router resolves browser frames after it decodes Flight rows. Log and
trace queries opt in by projecting both `exception.stacktrace` and
`resource.attributes`. Filters, grouping and stored telemetry retain the
original stack. See `src/router/src/endpoints/sourcemaps.rs`.

Tempo metrics also use the `query_ir` Flight ticket. For the path from a
TraceQL spanset to a time-bucketed aggregate, see `traceql_metrics_to_ir`
in `src/ql-ir/src/traceql_lower.rs` and the compatibility response handling
in `src/router/src/endpoints/tempo.rs`.

Schema evolution, the logical schema, and the declared sort order live in
`docs/architecture/storage-layout.md`; signal-table provisioning (the writer's
reconciler) lives in `docs/operations/table-provisioning.md`; compactor
behavior in `docs/operations/compactor/`.

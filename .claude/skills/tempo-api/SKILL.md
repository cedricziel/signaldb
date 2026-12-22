---
name: tempo-api
description: SignalDB Tempo API compatibility - implemented/stub endpoints, query flow, admin API, Grafana native plugin, and built-in Tempo datasource support. Use when working with HTTP API, Grafana integration, or query endpoints.
user-invocable: false
sources:
  - src/router/src/endpoints/flight_decode.rs
  - src/router/src/endpoints/tempo.rs
  - src/router/src/endpoints/tenants.rs
  - src/router/src/endpoints/pyroscope.rs
  - src/querier/src/query/trace.rs
  - src/querier/src/query/tags_to_ir.rs
  - src/querier/src/query/ir_planner.rs
  - src/ql-ir/**
  - src/querier/src/flight.rs
  - src/grafana-plugin/src/**
  - src/grafana-plugin/backend/src/**
---

# SignalDB Tempo API Compatibility

Read `docs/users/tempo-api-reference.md` for the endpoint list, status
(implemented/partial/501), the TraceQL subset and its 400-vs-501 rejection
classes, tag-discovery time-window semantics, span-field extras, error
mapping, and the standalone Tempo gRPC querier protocol (`tempopb.Querier` on
the Flight port). Read `docs/users/grafana-datasource.md` for wiring Grafana's
built-in Tempo/Loki datasources and building/installing the native SignalDB
plugin (pnpm, `pnpm run build:backend`). When Grafana omits the signal type,
the plugin defaults to traces.
Native trace queries use tenant-scoped
`search_traces` tickets with TraceQL, a time window and a limit. Native log
and metric tickets still return empty placeholder results.

Tempo lookups without either time hint share the optional trace index
path with bare Query IR trace requests. Keep the final trace ID equality
and bypass the index if either time hint is present.

For instant and range queries, see “TraceQL metrics” in the Tempo API
reference. Both endpoints accept `rate()`, `count_over_time()` and
`quantile_over_time(duration, q)`. Unsupported metrics functions return
400. The 501 distinction above applies to search.

Admin API and tenant self-service API endpoints are the `multi-tenancy`
skill's domain. Flight ticket grammar (`find_trace:...`, `search_traces:...`,
`query_ir:...`) and the querier's DataFusion session options and optimizer rules
(`querier::flight::session_context_with_limits`) are documented in
`docs/architecture/flight-communication.md`.

Use `common::flight::trace_tag_values::TraceTagValuesTicket` on both sides
of Tempo tag-value lookups. Preserve literal colons in keys such as
`http:route` after stripping the optional scope.

SignalDB's native, non-dialect query surface is the Query IR
(`POST /api/v1/query`, `docs/users/querying-ir.md`; the supported `irVersion`
range is `MAX_IR_VERSION` in `src/query-ir/src/version.rs`) — Tempo/LogQL/
Prometheus are compatibility dialects that sit alongside it. They are
projections onto the same logical schema: `ql-ir` lowers TraceQL, LogQL and
numeric PromQL to IR documents, Tempo `tags` lower through
`querier/query/tags_to_ir.rs`, and the querier's `ir_planner` runs them all;
LogQL keeps a fallback lowering only for what `ql-ir` refuses.

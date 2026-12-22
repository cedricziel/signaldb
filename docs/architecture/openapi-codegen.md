---
audience: contributor
type: explanation
status: living
sources:
  - src/router/src/openapi.rs
  - src/signaldb-sdk/src/ir.rs
  - src/query-ir/src/openapi.rs
  - src/router/src/endpoints/tenants.rs
  - src/router/src/endpoints/management.rs
  - src/router/src/endpoints/tenant.rs
  - src/signaldb-api/src/**
  - src/common/src/tenant_api.rs
  - xtask/src/main.rs
  - src/ui/eslint.config.js
  - src/ui/src/api/session.ts
  - xtask/src/tempopb.rs
  - src/ui/openapi-ts.config.ts
  - api/signaldb-api.json
  - tests-integration/tests/query_parity.rs
  - tests-integration/tests/query_parity/deferrals.rs
---

# Code-First OpenAPI & Client Generation

SignalDB's HTTP admin, tenant-management, and trace-query API is **code-first**:
the Rust handlers and their data types are the single source of truth, and the
OpenAPI spec plus every client are generated from them. Nothing is hand-authored
downstream of the code, so the spec cannot drift from what the router actually
serves.

```mermaid
flowchart LR
    A["#[utoipa::path] handlers<br/>#[derive(ToSchema)] DTOs"] --> B["ApiDoc<br/>(router::openapi)"]
    B -->|golden test| C["api/signaldb-api.json<br/>(OpenAPI 3.1)"]
    B -->|served at| S["/api/v1/openapi.json"]
    C -->|progenitor<br/>+ 3.1→3.0 downconvert| D["signaldb-sdk<br/>(Rust client, CLI)"]
    C -->|@hey-api/openapi-ts| E["src/ui/src/api/gen<br/>(TS client, UI)"]
```

## Source of truth

- **DTOs** live in [`signaldb-api`](../../src/signaldb-api/src/schemas.rs) as
  hand-written structs deriving `utoipa::ToSchema` (the instance-admin
  tenant/user DTOs under `/api/v1`) and, for the management
  surface, in `src/router/src/endpoints/management.rs`. Membership requests
  can replace `dataset_grants`. The generated clients distinguish an omitted
  field (preserve) from an empty array (clear).
  Field names and serde attributes define the JSON wire format; `ToSchema`
  makes each struct an OpenAPI component. `TenantResponse`,
  `ListTenantsResponse`, and `CreateTenantRequest` are handler-local structs
  defined directly in `endpoints/tenants.rs`, distinct from the DTOs
  `signaldb-api` exports.
- **Operations** are declared with `#[utoipa::path(...)]` on the handlers in
  `endpoints/tenants.rs` (`/api/v1/...`, instance-admin
  tenant/user management — reachable by an instance-admin session or the
  break-glass admin key with no tenant), `endpoints/management.rs`
  (`/api/v1/...`, including the API-key `POST`/`PATCH` bodies with
  their required `scopes`), `endpoints/tempo.rs` (the Tempo-compatible trace
  query endpoints under `/tempo/api/...`, whose DTOs live in `tempo-api`),
  `endpoints/query.rs` (the native Query IR endpoint `POST /api/v1/query`, whose
  request/response DTOs — including the response envelope's `QueryWarning`
  entries — are defined in that module), `endpoints/discovery.rs` (the
  metadata branch of that endpoint, with `MetadataResult` in
  `common::discovery` and entity observations in `common::entity_materialization`), the PromQL/LogQL
  instant and range query endpoints plus their label-discovery endpoints in
  `endpoints/promql.rs` (`/prometheus/api/v1/query{,_range}`, `/labels`,
  `/label/{name}/values`) and `endpoints/logql.rs`
  (`/loki/api/v1/query{,_range}`, `/labels`, `/label/{name}/values`), the operational-control endpoints in
  `endpoints/ops.rs` (`/api/v1/ops/compact{,/status,/dry-run}`, admin-authenticated,
  proxied to the compactor's Flight `do_action` surface), `endpoints/oauth.rs`
  (the session-authed OAuth consent surface the explore-UI consumes —
  `GET /oauth/consent/context` and `POST /oauth/authorize/decision`),
  `endpoints/session.rs` and `endpoints/oidc.rs` (the login page's
  surface — the unauthenticated `GET /ui/session/config` and
  `POST /ui/session` (login), the cookie-only `GET /ui/session`, and
  `DELETE /ui/session` (logout, cookie optional), with their nullable
  fields marked `required` so the generated clients type them as
  `T | null` rather than optional — plus the SSO redirect endpoints
  `GET /ui/session/oidc/{start,callback}`, so the UI reads the SSO
  offering and the `granted_by` membership source through generated
  types — change: oidc-login; and `GET /api/v1/whoami`, whose
  `WhoamiIdentityResponse` is the handler's own response type, so it lists
  every field served, `user`/`memberships`/`datasets`/`default_dataset`
  included), `endpoints/github.rs` (the GitHub App
  installation surface — `start_github_link`,
  `list_github_installations`, `remove_github_installation`,
  `attach_github_installation` (attaches an installation that already
  exists on GitHub directly, for when a second tenant on the same GitHub
  account can't complete the OAuth install flow — change:
  github-installation-direct-attach) under
  `/api/v1/tenants/{id}/github-installations`, plus the
  unauthenticated `GET /ui/github/callback` install redirect declared with an
  empty security requirement — change: github-app-source-context),
  `endpoints/source_context.rs` (the stack-frame source lookup —
  `source_context` on `POST /api/v1/tenants/{id}/source-context`, always
  `200` with an available/unavailable status, and its `GET` sibling
  `source_context_availability`; the tenant self-service prefix, not the
  management one, since any signal reader may call it), and
  `endpoints/schema.rs` (the schema registry: `/api/v1/schema/registries`
  CRUD + `:validate`, and attribute/entity/metric resolution and prefix search
  under `/api/v1/schema/{attributes,entities,metrics}`; its resolved-definition
  DTOs derive `ToSchema` in `common::schema_registry` and `schema-model`, and
  the raw registry document is typed as an opaque object), and
  `endpoints/tenant.rs` (tenant tables and schemas:
  `GET`/`POST /api/v1/tenants/{id}/tables{,/create}`, `GET /api/v1/tenants/{id}/schemas`,
  `GET /api/v1/schemas/available`, response DTOs in `common::tenant_api`,
  including `DatasetTables` for `ListTablesResponse`'s per-dataset grouping).
  Paths are absolute, and operationIds are plain `<verb>_<resource>` names
  (`list_tenants`, `create_dataset`); `endpoints/tenants.rs` owns the merged
  tenant and user handlers. A few management DTOs that would collide with
  `signaldb_api` types by bare name are aliased `Manage*` via
  `#[schema(as = ...)]`.
  The same technique disambiguates the Tempo v1/v2 tag
  types in `tempo-api` (`tempo_api::TagSearchResponse` vs.
  `tempo_api::v2::TagSearchResponse`, …): utoipa registers schemas by bare
  type name, so the v2 module's types carry `#[schema(as =
tempo_api::v2::TagSearchResponse)]` etc. to keep their own component
  entries instead of colliding with v1's. The PromQL/LogQL handlers set
  explicit `operation_id`s (`promql_query`, `logql_query`, …) because their
  bare handler names collide.
- `src/router/src/openapi.rs` assembles everything into the `ApiDoc`
  (`#[derive(OpenApi)]`) — info, `servers`, the `bearerAuth` security scheme,
  tags, the path list, and the component schemas. The
  `openapi_tag_names_are_unique` test checks the assembled tag list.
  Schema introspection and registry operations share one `schema` tag.

The router serves this document live at `/api/v1/openapi.json`
(`openapi_document()`), so the served spec is always exactly the code.

### Route-vs-OpenAPI drift guard

axum 0.8 has no public route-introspection API, so `router::openapi`'s tests
(`known_routes_match_router_fn_source`, `every_known_route_has_an_openapi_operation`)
extract the route literals straight out of the endpoint `router()` fn source
for the modules whose `router()` is a plain list of `.route(...)` calls under
one fixed mount prefix, and diff them against a hand-maintained
`KNOWN_ROUTES`/`ALLOWLISTED_ROUTES` pair — catching both directions of drift
(a route added to source without an OpenAPI operation, or a stale list
entry). Public/infra routes (`/health`, the spec endpoint itself, the
`/ui/session` routes, OAuth) are trusted by inspection instead of extracted. Pre-existing Tempo v2/echo/metrics, Loki `series`/`detected_fields`,
and Prometheus `label_stats`/`series` routes are `ALLOWLISTED_ROUTES` (not yet
in the OpenAPI contract, tracked separately) rather than annotated.

The [source map upload](../users/explore-ui.md#publish-browser-source-maps)
operation uses a `text/plain` body so the generated SDK sends the map file
verbatim. Both `signaldb-cli sourcemaps upload` and the MCP tool
`upload_sourcemap` pass the release and bundle as query parameters through
that SDK operation. The parity manifest checks both entry points.

Cross-cutting response headers that apply to every operation — the
`Server-Timing`/`traceresponse` trace-context headers the shared middleware
adds — are documented once in `info.description`, not repeated as per-response
header schemas on each path.

## The spec artifact and its golden test

`api/signaldb-api.json` is the committed OpenAPI 3.1 document. A golden test in
`router::openapi` regenerates it from `ApiDoc` and fails if the checked-in file
drifts:

```bash
# Refresh the committed spec after changing annotations:
UPDATE_OPENAPI=1 cargo test -p router openapi_spec_is_up_to_date
# CI runs the same test without the env var, so a stale spec fails the build.
```

## What xtask generates

`cargo xtask generate` produces every committed generated artifact;
`cargo xtask check` verifies they are current and is what CI gates on. Two
groups, sharing one `write_or_check` contract — generate to a scratch
location, then either write the file or fail with a diff:

| Artifact                                                           | From                                                                    |
| ------------------------------------------------------------------ | ----------------------------------------------------------------------- |
| Rust SDK (`signaldb-sdk`)                                          | `api/signaldb-api.json`                                                 |
| TypeScript client (`src/ui/src/api/gen`)                           | `api/signaldb-api.json`                                                 |
| `tempo-api` protobuf bindings (`src/tempo-api/src/generated/*.rs`) | `src/tempo-api/proto/tempo.proto` + the `opentelemetry-proto` submodule |

The protobuf half lives here rather than in a build script because a build
script may only write into `OUT_DIR`, and these outputs are committed. The
previous `src/tempo-api/build.rs` wrote into the package directory and read a
submodule outside the crate root, which meant `tempo-api` could never package
at all; see `xtask/src/tempopb.rs`. Regenerating it needs
`git submodule update --init opentelemetry-proto` and `protoc`, neither of
which an ordinary `cargo build` requires any more.

## Downstream clients

The two OpenAPI-derived clients:

- **Rust SDK** (`signaldb-sdk`, consumed by `signaldb-cli` and `mcp-server`)
  via progenitor. xtask sets `with_inner_type(crate::retry::RetryPolicy)`, so
  the generated `Client::new`/`new_with_client` take the retry policy and
  carry it as the client's inner value; the hand-written
  `impl ClientHooks<RetryPolicy> for Client` in `src/signaldb-sdk/src/retry.rs`
  overrides progenitor's `exec` — the single choke point every generated
  operation goes through — with `signaldb_sdk::retry::execute` (the shared
  retry-on-throttle policy and W3C trace-context injection; see
  `docs/users/client-retry.md`). This uses progenitor's documented auto-ref
  specialization (the generated code implements the hooks only for
  `&Client`, so an impl for `Client` wins method resolution); no
  post-processing of progenitor's output is involved, and
  `signaldb-sdk/tests/retry.rs` guards both halves. Consumers construct
  clients through `signaldb_sdk::ClientBuilder`, never `reqwest` directly
  (source-scan tests in both crates enforce it).
  progenitor parses through the `openapiv3` crate, which only understands
  OpenAPI 3.0, so xtask downconverts _its input only_ (`downconvert_nullable_types`
  in `xtask/src/main.rs`), handling both 3.1 nullable encodings utoipa emits:
  nullable `type` arrays (`["string","null"]`) become `type` + `nullable:
true`; `"oneOf": [X, {"type": "null"}]` (emitted for `Option<T>` where `T`
  is a `$ref` — a struct or enum DTO; the null branch is found in either
  position) has the null branch dropped and `X`'s
  fields merged onto the parent object plus `nullable: true`. The IR version
  is pinned to `3.0.3`. The served spec and `signaldb-api.json` stay 3.1.
- **TypeScript client** (`src/ui/src/api/gen`, consumed by the web UI) via
  `@hey-api/openapi-ts` (config in `src/ui/openapi-ts.config.ts`), which
  consumes 3.1 directly. In `check` mode xtask regenerates into a temp directory
  and compares, so it never mutates the tree.

xtask also appends `pub const OPERATIONS: &[&str]` to the end of
`generated.rs` — every operation id in the document, alphabetized, extracted
from the same (pre-downconversion) spec value the Rust client is generated
from. `signaldb-sdk`'s own test asserts it matches `api/signaldb-api.json`
directly, independent of the generation step. This is the manifest
`tests-integration/tests/query_parity.rs` iterates for the whole-SDK
surface-parity check (`client-surface-parity` spec). Each operation needs
one `MANIFEST` row naming its CLI command and MCP tool, or a reviewed
`EXCLUDED` entry explaining the exception.

The CLI’s `--trace-id` and MCP’s `get_trace` both use `query_ir` through
`signaldb_sdk::trace_view`. The generated request makes `range` optional
because it cannot express the [single trace exception](../users/querying-ir.md#single-trace-lookup)
through a required property. Keep supplying a range for all other queries.
The external Tempo operation `query_single_trace`
is excluded from the manifest. A separate parity test checks that both
trace lookup commands remain available.

For a temporary gap, keep the operation in `MANIFEST` with its intended
command and tool. Add `(operation, surface, issue_number)` to `DEFERRED`
in `tests-integration/tests/query_parity/deferrals.rs`. Use `Surface::Cli`,
`Surface::Mcp` or `Surface::Ui` and a positive SignalDB issue number.
Only the named surface is deferred. CLI and MCP checks flag a deferral
as soon as its command or tool exists. UI adoption is tracked through the
issue since the test does not inspect UI components.

**Check & Lint** lists the deferrals and fails on closed issues, pull
requests and failed lookups. Remove the entry when the work ships.
Routine Cargo tests check the manifest offline. To run the live check
locally with an authenticated GitHub CLI, use

```sh
cargo test -p tests-integration --test integration deferred_issues_are_open -- --ignored --nocapture
```

xtask also owns two non-OpenAPI vendoring tasks. `cargo xtask vendor-semconv`
copies the OpenTelemetry semantic-conventions `model/` tree at the version
pinned by `common::self_monitoring::SEMCONV_SCHEMA_URL` into
`vendor/otel-semconv/` (the source of the bundled `otel` schema registry). It
is run by hand when the pin is bumped; a `common` test fails if the vendored
`VERSION` and the pin disagree. `cargo xtask vendor-semconv-genai <commit>`
does the same for the GenAI conventions (`vendor/otel-semconv-genai/`, the
bundled `otel-genai` registry) at a full commit SHA, since that repository has
no release tag yet, and repins `otel/registry-genai/manifest.yaml` to the
same commit; the build fails if the two ever differ.

Because the annotated paths are absolute, generated client URLs are absolute
too — the CLI's admin client and the UI client are both configured with the
router root as their base URL.

## Adding or changing an endpoint

1. Add/adjust the `ToSchema` DTOs and the `#[utoipa::path]` annotation on the
   handler; register new paths/schemas in `router::openapi::ApiDoc`.
2. `UPDATE_OPENAPI=1 cargo test -p router openapi_spec_is_up_to_date` to refresh
   `api/signaldb-api.json`.
3. `cargo xtask generate` to regenerate the Rust and TypeScript clients. The
   TypeScript half shells out to `@hey-api/openapi-ts` through pnpm, so a
   fresh worktree needs `pnpm install --frozen-lockfile` run once at the
   repository root before this step works (otherwise `run_openapi_ts` fails
   fast with a message naming the missing `node_modules` directory and the
   fix, rather than pnpm's opaque `ERR_PNPM_RECURSIVE_EXEC_FIRST_FAIL`).
4. Consume the endpoint through the generated clients — the UI must not issue
   raw HTTP against the API (see the DoD in `openspec/config.yaml`). The UI's
   ESLint config enforces this: a bare `fetch()`, `window.fetch()`, or
   `globalThis.fetch()` outside `src/api/gen/**` fails
   `pnpm --filter ./src/ui lint`. The few real transports (the generated
   client's `retryingFetch`, the service worker) disable the rule inline with
   a reason.
5. Commit the code, the spec, and the regenerated clients together.

CI enforces all of this: the golden test gates spec-vs-code in the Test Suite
job, and the `codegen` job runs `cargo xtask check` to gate the clients.

## Known gaps

- **The Query IR stages are typed, with caveats.** The `/api/v1/query`
  request's `pipeline` is a list of `IrStage`, and the stage grammar is
  published as typed `Ir*` components (`IrStage`, `IrPredicate`,
  `IrAggregate`, …), derived from the `query-ir` types under its `openapi`
  feature, with every variant closed to unknown keys. The router still
  takes the stages as raw JSON and the querier validates them, so a client
  built from an older document sees a new stage rejected client-side, not by
  the server. `IrMatch.spansets` key order is significant (declaration
  order), which a generated `HashMap` loses: `cargo xtask generate`
  substitutes the hand-written `signaldb_sdk::ir::IrMatch` for progenitor's,
  so there is no generated `types::IrMatch` (or `builder::IrMatch`), and
  fails if the spec loses the `IrMatch` schema or the output stops using
  the replacement.
  `IrPredicate`'s leaf/`and`/`or`/`not` shape is hand-written because
  `Predicate` has custom serde.
- **A nullable `$ref` (struct or enum) used to break the Rust SDK
  generator.** `Option<T>` where `T` derives `ToSchema` makes utoipa emit
  `"oneOf": [{"$ref": "..."}, {"type": "null"}]` (utoipa 5 put the null
  branch first), which progenitor's
  schema-to-Rust generator panicked on (`not yet implemented: invalid type:
null`, in `to_schema.rs`) — the panic was in client generation, so
  `cargo xtask check`'s spec-golden-test analog passed even though codegen
  itself couldn't complete. `downconvert_nullable_types` in `xtask/src/main.rs`
  now flattens this `oneOf` shape before handing the spec to progenitor (see
  above), so `Option<T>` for a `$ref` DTO works like any other optional
  field — no per-field workaround needed. `ManageLogicalField::level` in
  `endpoints/management.rs` still converts `AttributeLevel` to a plain
  `Option<String>` at the handler boundary, but that's no longer required to
  avoid this panic; it predates the fix and can be revisited independently.
- **An operation with more than one distinct non-2xx body type breaks the
  Rust SDK generator.** progenitor's `extract_responses` asserts
  `response_types.len() <= 1` when building a method's signature — it can't
  express "one of several possible error shapes" (a `TODO` in
  `progenitor-impl` acknowledges this needs an enum type it doesn't
  generate). The router's shared `429` rate-limit response
  (`components.responses.RateLimited`, body `ApiErrorBody`) collides with
  this whenever an operation's other declared errors use a different type
  (e.g. `management.rs`'s `ManageError`, `schema.rs`'s `SchemaError`), or
  whenever a previously-error-free operation gets its first typed error at
  all — the latter would silently flip the generated method's `Error<E>`
  from `Error<()>` to something concrete, breaking hand-written
  `signaldb-sdk` callers (`mcp-server`, `signaldb-cli`) that use bare `?`.
  `homogenize_error_response_bodies` in `xtask/src/main.rs` fixes this for
  progenitor's input only (never the served spec or the committed
  `api/signaldb-api.json`, and never the TypeScript client, which has no
  such limitation): it retargets an operation's `429` to reuse an
  already-homogeneous sibling error type where one exists, so existing
  callers see no signature change, and otherwise strips the `429` body
  (keeping its headers) so the operation's error type stays exactly what it
  was.
- **An operation with more than one distinct 2xx body type breaks it too**,
  by the same assertion (`DELETE /ui/session` answers `200` with a body or
  `204` without one). `homogenize_success_response_bodies` strips the 2xx
  bodies of such an operation in progenitor's input only, so its Rust SDK
  method returns `ResponseValue<()>`; the served spec and the TypeScript
  client keep the typed body.
- The Tempo (trace), Loki (LogQL), and Prometheus (PromQL) instant/range query
  endpoints are all annotated. Tempo responses are **typed** (`SearchResult`,
  `Trace`, …). The PromQL and LogQL responses, however, are declared with a
  **loose `serde_json::Value` body** rather than typed schemas: their
  `[timestamp, "value"]` tuple sample shapes need extra schema handling, so the
  generated clients see an opaque JSON value and pass the native Loki/Prometheus
  response through unchanged. Tightening those two response schemas is a
  follow-up (epic #620, Phase A). The Loki/Prometheus label-discovery endpoints
  (`labels`, `label_values`) share the same loose-body treatment — they return
  a flat `{status, data}` shape simple enough that a typed schema adds no value.
- The polymorphic Tempo attribute `Value` (a serde-tagged union of
  string/int/bool/double) serializes as an untyped object in the schema, so the
  generated clients see it as an arbitrary JSON value rather than a typed enum.
- The Pyroscope-compatible query endpoints (`/pyroscope/...`,
  `/api/profiles/...`) are annotated and in the code-first spec (change:
  `pyroscope-openapi-parity`). Their responses are **typed**
  (`pyroscope_api::RenderResponse`, `LabelsResponse`, `ProfileType`,
  `tempo_api::ProfileSummary`) — `pyroscope-api`'s types derive `ToSchema`
  alongside their existing `Serialize`/`Deserialize`, and router fixture
  tests pin the wire JSON so the schema addition can't silently change the
  serialized shape. Single renders accept `max_nodes` as a timeline point
  target. The generated clients reuse the discovery `ProfileType` schema
  for the optional `metadata.profileType` field, including `periodType`
  and `periodUnit` when available.

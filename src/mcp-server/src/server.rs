//! # MCP server handler
//!
//! Exposes SignalDB's read/query surface over the Model Context Protocol. Tools
//! are thin wrappers over the generated [`signaldb_sdk`] query methods,
//! forwarding the caller's credential (the handler holds no key of its own).
//!
//! Tools (every authenticated tenant session, no role gating):
//! - `server_info` — connectivity + resolved tenant
//! - `connection_info` — this deployment's public ingest/query endpoints,
//!   headers, required API-key scopes, and ready-to-paste OTel env vars
//! - `discover_datasets` — the tenant and datasets your credential can
//!   access, as a nested Markdown list, marking the session's current
//!   default dataset
//! - `search_traces` — TraceQL search
//! - `get_trace` — single trace by ID
//! - `get_profile` — single profile's flamegraph by ID (wraps the native
//!   Query IR `flamegraph` envelope)
//! - `get_source_context` — source-code snippet around a stack-frame
//!   location (`path`/`line`), through the tenant's linked GitHub App
//!   installation(s); `status: "unavailable"` with a `reason` is a normal
//!   answer, not an error
//! - `search_trace_groups` — grouped RED-metrics (rate/errors/duration) view,
//!   the same aggregate the UI's traces-tab group table builds
//! - `get_service_map` — service dependency graph (nodes per service/external
//!   dependency, edges for the calls between them), optionally scoped to one
//!   service's neighbourhood, wraps the native Query IR `graph` envelope
//! - `discover_attributes` — queryable attribute/label names or values,
//!   signal-aware (`traces` via Tempo tags, `logs` via Loki labels,
//!   `metrics` via Prometheus labels)
//! - `discover_metrics` — distinct metric names for the tenant
//! - `query_metrics` — PromQL query (native Prometheus result), instant or
//!   range (`start`/`end`/`step`)
//! - `search_logs` — LogQL query (native Loki result), instant or range
//! - `query_ir` — native Query IR document (structured query surface)
//! - `list_skills` / `get_skill` — the longer-form guidance docs also served
//!   as `skill://` resources (see below)
//! - `compact_run` / `compact_status` / `compact_dry_run` — operational
//!   compaction control (admin-authenticated)
//! - `list_schema_registries`, `get_schema_registry`, `resolve_attribute` /
//!   `resolve_entity` / `resolve_metric`, `search_schema` — schema-registry
//!   lookup: what an attribute key, entity type, or metric name *means*,
//!   precedence-ordered across the tenant's visible registries (custom →
//!   signaldb → otel-genai → otel), so a model can learn the vocabulary before building a
//!   query
//! - `create_schema_registry` / `replace_schema_registry` /
//!   `delete_schema_registry` / `validate_schema_registry` — custom-registry
//!   management (`schema:write`)
//!
//! Read/discovery tools also take an optional `tenant` argument (alongside
//! the existing optional `dataset` where applicable): a confirmation check
//! against the tenant the auth middleware already resolved for the request,
//! not a way to target a different tenant — one MCP session, and the
//! credential behind it, is permanently bound to exactly one tenant (see
//! `mcp_auth_middleware` in `lib.rs`). A mismatch fails the call before any
//! request reaches the router; call `discover_datasets` first if unsure.
//!
//! Management tools come in two families that differ only in which
//! credential the router expects (design D1); neither is hidden from
//! `tools/list` — a call the router does not authorize returns a clean
//! access-denied error:
//! - **Platform-admin** (unprefixed, admin API, requires the administrative
//!   credential): `list_tenants` / `get_tenant` / `create_tenant` /
//!   `update_tenant` / `delete_tenant`, `create_user`, `list_api_keys` /
//!   `create_api_key` / `update_api_key_scopes` / `revoke_api_key`,
//!   `list_datasets` / `create_dataset` / `delete_dataset`. Keys carry
//!   explicit scopes from the shared vocabulary (`common::auth::API_KEY_SCOPES`).
//! - **Tenant self-management** (`tenant_`-prefixed, acts as the caller's own
//!   identity within its tenant). Two sub-groups by transport:
//!   - Tenant tables/schemas (tenant self-service API, works with a plain
//!     tenant API key — the CLI's `tenant table` group reaches these too):
//!     `tenant_list_tables` / `tenant_create_tables` /
//!     `tenant_list_table_schemas`, and the
//!     tenant-scoped-but-credential-agnostic `list_available_table_schemas`.
//!   - The tenant self view (`tenant_info`, tenant self-service API, any
//!     valid key of the tenant — the CLI's `tenant show`).
//!   - Datasets/API-keys/memberships/schema (management API,
//!     `authorize_tenant`-gated): `tenant_list_datasets` /
//!     `tenant_create_dataset` / `tenant_delete_dataset`,
//!     `tenant_list_api_keys` / `tenant_create_api_key` /
//!     `tenant_update_api_key` / `tenant_revoke_api_key`,
//!     `tenant_list_memberships` / `tenant_upsert_membership` /
//!     `tenant_remove_membership`, `tenant_get_schema`,
//!     `tenant_start_github_link` / `tenant_attach_github_installation` /
//!     `tenant_list_github_installations` /
//!     `tenant_remove_github_installation`. The router accepts
//!     a human principal (browser session or OAuth access token) holding
//!     the tenant-admin role or instance-admin flag, or an API key that
//!     explicitly carries the `tenant:manage` scope. Ingest-only keys and
//!     legacy unscoped keys get a clean access-denied error (management is
//!     opt-in; `router::endpoints::management::authorize_tenant`).
//!     `tenant_attach_github_installation` is the one exception: it
//!     requires instance-admin specifically, not just `tenant:manage` —
//!     see its own tool description. The
//!     CLI's `tenant dataset|api-key|membership|schema|github` verbs reach
//!     the same endpoints — see `signaldb_cli::commands::tenant_self`.
//!
//! Tools that delete or revoke carry the MCP destructive annotation and
//! require a `confirm` argument equal to the identifier being destroyed;
//! read-only tools carry the read-only annotation. `create_api_key` /
//! `tenant_create_api_key` return key material exactly once, in that
//! response; the `list_*` tools never return key material.
//!
//! Raw SQL is served over Arrow Flight (gRPC) rather than the router HTTP API;
//! this server is an HTTP forwarder and holds no Flight client, so SQL stays a
//! CLI-only capability (see the `client-surface-parity` spec).
//!
//! `get_trace` additionally ships an interactive waterfall view, `get_profile`
//! an interactive flamegraph view, and `get_service_map` an interactive graph
//! view, via the MCP Apps extension; see [`crate::apps`].
//!
//! Skill resources (`skill://<name>/SKILL.md`, `resources/read`, see
//! [`crate::docs`]) are longer-form guidance a client fetches on demand
//! rather than the tool descriptions or [`ServerHandler::get_info`]
//! instructions carrying it upfront — currently just `query-ir`, on when the
//! native `query_ir` tool covers more than `search_traces`/`search_logs`/
//! `query_metrics`. `skill://index.json` lists every registered skill.
//! `list_skills`/`get_skill` mirror the same catalog as tools, for clients
//! that don't read MCP resources on their own.
//!
//! Prompts (`prompts/list` / `prompts/get`, see [`crate::prompts`]) are
//! static, argument-only templates that seed an investigation using the
//! tools above — `investigate_trace`, `find_recent_errors`,
//! `build_promql_query`. `completion/complete` offers live autocompletion for
//! two of their arguments (`find_recent_errors`'s `service` and
//! `build_promql_query`'s `metric`, both backed by the Query IR `describe`
//! stage); every other reference/argument pair returns
//! no suggestions rather than an error, since completions are advisory.

use axum::http::request::Parts;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::schemars::JsonSchema;
use rmcp::service::RequestContext;
use rmcp::{
    ErrorData, RoleServer, ServerHandler,
    handler::server::tool::Extension,
    model::{
        CacheScope, CallToolResult, CompleteRequestParams, CompleteResult, CompletionInfo,
        ContentBlock, GetPromptRequestParams, GetPromptResponse, ListPromptsResult,
        ListResourcesResult, ListToolsResult, PaginatedRequestParams, ReadResourceRequestParams,
        ReadResourceResponse, ReadResourceResult, Reference, ServerCapabilities, ServerConfig,
    },
    tool, tool_handler, tool_router,
};
use serde::Deserialize;

use crate::apps;
use crate::audit::{
    self, AuditContext, DEFAULT_MAX_CONCURRENT_TOOL_CALLS, Outcome, PERMIT_WAIT,
    concurrency_limit_error, deadline_exceeded_error, with_http_status,
};
use crate::docs;
use crate::prompts;
use crate::sdk_client_for;
use crate::services;
use crate::trace_view;
use crate::ui_links;

/// The SignalDB MCP server handler. One instance is created per session by the
/// transport's service factory; it holds only the router base URL used to build
/// per-session forwarding clients — no credential of its own — plus that
/// session's tool-call permits.
#[derive(Clone)]
pub struct McpServer {
    router_base_url: String,
    /// Overall timeout for each forwarded request, so a hung router fails the
    /// tool call instead of hanging it indefinitely (issue #885).
    router_timeout: std::time::Duration,
    /// Bound on tool calls in flight for this session. One handler instance
    /// serves one session (the transport builds a fresh one per session; stdio
    /// has exactly one), so a per-instance semaphore is a per-session bound
    /// that is dropped with the session — no registry to evict from.
    tool_permits: std::sync::Arc<tokio::sync::Semaphore>,
    max_concurrent_tool_calls: usize,
    /// Total deadline for one `tools/call`, defaulting to
    /// [`crate::tool_call_deadline`] of `router_timeout`; see
    /// [`Self::with_tool_call_deadline`].
    tool_call_deadline: std::time::Duration,
    /// Base URL of the SignalDB UI (default: unset); see
    /// [`Self::with_ui_base_url`].
    ui_base_url: Option<String>,
}

/// Parameters for `search_traces`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct SearchTracesParams {
    /// TraceQL query, e.g. `{ .service.name = "api" && status = error }`. When
    /// omitted, returns recent traces within the time range.
    #[serde(default)]
    query: Option<String>,
    /// Legacy `key=value` tag filter (alternative to a TraceQL query).
    #[serde(default)]
    tags: Option<String>,
    /// Start of the search window, unix seconds.
    #[serde(default)]
    start: Option<i32>,
    /// End of the search window, unix seconds.
    #[serde(default)]
    end: Option<i32>,
    /// Maximum number of traces to return.
    #[serde(default)]
    limit: Option<i32>,
    /// Minimum trace duration, milliseconds.
    #[serde(default)]
    min_duration: Option<i32>,
    /// Maximum trace duration, milliseconds.
    #[serde(default)]
    max_duration: Option<i32>,
    /// Spans-per-spanset cap on returned spans.
    #[serde(default)]
    spss: Option<i32>,
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset to query. Required: one MCP session may span several
    /// datasets, so there is no implicit session default; see
    /// `discover_datasets`. The router validates access; an inaccessible
    /// dataset returns an access-denied error.
    dataset: String,
}

/// Parameters for `get_trace`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct GetTraceParams {
    /// Trace ID to fetch.
    trace_id: String,
    /// Optional start-of-range hint, unix seconds, to prune the scan.
    /// Defaults to 30 days before now.
    #[serde(default)]
    start: Option<i64>,
    /// Optional end-of-range hint, unix seconds, to prune the scan.
    /// Defaults to now.
    #[serde(default)]
    end: Option<i64>,
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset to query. Required: one MCP session may span several
    /// datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
}

/// Parameters for `get_service_map`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct GetServiceMapParams {
    /// Restrict the graph to this service's neighbourhood. Omit for the
    /// whole-system graph.
    #[serde(default)]
    service: Option<String>,
    /// Hops from `service` (1-3, default 1). Only legal alongside `service`.
    #[serde(default)]
    depth: Option<i64>,
    /// Start of the window, unix seconds. Defaults to one hour before now.
    #[serde(default)]
    start: Option<i64>,
    /// End of the window, unix seconds. Defaults to now.
    #[serde(default)]
    end: Option<i64>,
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset to query. Required: one MCP session may span several
    /// datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
}

/// What one `search_trace_groups` group row counts.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(rename_all = "lowercase")]
enum GroupGrain {
    /// One row per trace, via a root-span predicate — `count` and the
    /// duration percentiles describe end-to-end trace duration.
    #[default]
    Traces,
    /// Every matching span, agreeing with span-level volume.
    Spans,
}

impl GroupGrain {
    fn is_traces(self) -> bool {
        matches!(self, GroupGrain::Traces)
    }
}

/// Parameters for `list_services`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct ListServicesParams {
    /// Start of the window, unix seconds. Defaults to 24 hours before now.
    #[serde(default)]
    start: Option<i64>,
    /// End of the window, unix seconds. Defaults to now.
    #[serde(default)]
    end: Option<i64>,
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`).
    tenant: String,
    /// Dataset to list the services of (see `discover_datasets`).
    dataset: String,
}

/// Parameters for `search_trace_groups`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct SearchTraceGroupsParams {
    /// Dimensions to group by, e.g. `["span.name"]` or `["service.name",
    /// "span.name"]`. Defaults to `["span.name"]`.
    #[serde(default = "SearchTraceGroupsParams::default_group_by")]
    group_by: Vec<String>,
    /// What one group row counts: `traces` (default) restricts the scan to
    /// one record per trace via a root-span predicate, so `count` and the
    /// duration percentiles describe end-to-end trace duration; `spans`
    /// counts every matching span instead, agreeing with span-level volume.
    #[serde(default)]
    grain: GroupGrain,
    /// Start of the aggregation window, unix seconds. Defaults to one hour
    /// before now.
    #[serde(default)]
    start: Option<i64>,
    /// End of the aggregation window, unix seconds. Defaults to now.
    #[serde(default)]
    end: Option<i64>,
    /// Maximum number of groups to return. Defaults to 500 (matching the
    /// UI's group table budget), capped at 500 regardless of the requested
    /// value. Must be positive.
    #[serde(default = "SearchTraceGroupsParams::default_limit")]
    limit: i32,
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset to query. Required: one MCP session may span several
    /// datasets, so there is no implicit session default; see
    /// `discover_datasets`. The router validates access; an inaccessible
    /// dataset returns an access-denied error.
    dataset: String,
}

impl SearchTraceGroupsParams {
    fn default_group_by() -> Vec<String> {
        vec!["span.name".to_string()]
    }

    fn default_limit() -> i32 {
        500
    }
}

/// Parameters for `connection_info`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct ConnectionInfoParams {
    /// Tenant to fill into the returned headers and env vars. Required for a
    /// multi-tenant OAuth credential (pick one of `server_info`'s granted
    /// tenants); a single-tenant credential needs none.
    tenant: Option<String>,
    /// Dataset to fill into the returned headers and env vars. Defaults to
    /// the credential's own dataset.
    dataset: Option<String>,
}

/// Parameters for `get_skill`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct GetSkillParams {
    /// Skill name, e.g. `"query-ir"` or `"query-ir/aggregate"` (see `list_skills`).
    name: String,
}

/// Parameters for `list_api_keys`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct ListApiKeysParams {
    /// Tenant whose keys to list.
    tenant_id: String,
}

/// Parameters for `create_api_key`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct CreateApiKeyParams {
    /// Tenant the key belongs to.
    tenant_id: String,
    /// Optional human-readable key name.
    #[serde(default)]
    name: Option<String>,
    /// Scopes the key carries (required, at least one). Vocabulary:
    /// `metrics:write`, `logs:write`, `traces:write`, `profiles:write`,
    /// `traces:read`, `logs:read`, `metrics:read`, `profiles:read`,
    /// `schema:read`, `schema:write`, `processors:read`, `processors:write`,
    /// `evals:read`, `evals:write`, `dataset:manage:<name>`, `tenant:manage` (manage the key's own
    /// tenant — datasets, API keys, memberships, schema — through the
    /// management API; explicit only, never implied by an unscoped key).
    scopes: Vec<String>,
    /// Dataset set the key is restricted to (non-empty; a bare empty array
    /// is rejected). Omitted or `null` creates an unrestricted key.
    #[serde(default)]
    dataset_ids: Option<Vec<String>>,
    /// Browser origin set the key is restricted to for CORS on ingest
    /// requests (non-empty; a bare empty array is rejected). Omitted or
    /// `null` creates a key unrestricted by origin.
    #[serde(default)]
    allowed_origins: Option<Vec<String>>,
}

/// Parameters for `update_api_key_scopes`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct UpdateApiKeyScopesParams {
    /// Tenant the key belongs to.
    tenant_id: String,
    /// Key to update (the `id` from `list_api_keys` / `create_api_key`).
    key_id: String,
    /// Replacement scope list (non-empty). Omit to keep the current scopes.
    #[serde(default)]
    scopes: Option<Vec<String>>,
    /// Replacement dataset set (non-empty; a bare empty array is rejected).
    /// Omit to keep the current restriction. Mutually exclusive with
    /// `clear_dataset_restriction: true`.
    #[serde(default)]
    dataset_ids: Option<Vec<String>>,
    /// Clear an existing dataset restriction back to unrestricted. Must not
    /// be combined with a non-empty `dataset_ids`.
    #[serde(default)]
    clear_dataset_restriction: bool,
    /// Replacement browser-origin set for CORS on ingest requests (non-empty;
    /// a bare empty array is rejected). Omit to keep the current restriction.
    /// Mutually exclusive with `clear_allowed_origins: true`.
    #[serde(default)]
    allowed_origins: Option<Vec<String>>,
    /// Clear an existing allowed-origins restriction back to unrestricted.
    /// Must not be combined with a non-empty `allowed_origins`.
    #[serde(default)]
    clear_allowed_origins: bool,
}

/// Parameters for `get_profile`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct GetProfileParams {
    /// Profile ID to fetch.
    profile_id: String,
    /// Optional start-of-range hint, unix seconds, to prune the scan.
    /// Defaults to 30 days before now.
    #[serde(default)]
    start: Option<i64>,
    /// Optional end-of-range hint, unix seconds, to prune the scan.
    /// Defaults to now.
    #[serde(default)]
    end: Option<i64>,
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset to query. Required: one MCP session may span several
    /// datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
}

/// Which signal `discover_attributes` targets: the Query IR source it describes.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(rename_all = "lowercase")]
enum Signal {
    /// Trace attributes.
    #[default]
    Traces,
    /// Log attributes.
    Logs,
    /// Metric attributes.
    Metrics,
    /// Profile attributes.
    Profiles,
}

impl Signal {
    fn source(self) -> &'static str {
        match self {
            Signal::Traces => "traces",
            Signal::Logs => "logs",
            Signal::Metrics => "metrics",
            Signal::Profiles => "profiles",
        }
    }
}

/// Parameters for `discover_profile_types`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct DiscoverProfileTypesParams {
    /// Range start: unix seconds, unix milliseconds, or `now[-<N><s|m|h|d>]`.
    /// Omit for the server's default window.
    #[serde(default)]
    from: Option<String>,
    /// Range end, same forms as `from`.
    #[serde(default)]
    until: Option<String>,
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset to query. Required: one MCP session may span several
    /// datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
}

/// Parameters for `search_profiles`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct SearchProfilesParams {
    /// Pyroscope-style selector, e.g.
    /// `process_cpu:cpu:nanoseconds{service_name="checkout"}`.
    query: String,
    /// Range start: unix seconds, unix milliseconds, or `now[-<N><s|m|h|d>]`.
    #[serde(default)]
    from: Option<String>,
    /// Range end, same forms as `from`.
    #[serde(default)]
    until: Option<String>,
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset to query. Required: one MCP session may span several
    /// datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
}

/// Parameters for `compare_profiles`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct CompareProfilesParams {
    /// Pyroscope selector shared by both ranges.
    query: String,
    /// Baseline range start.
    #[serde(default)]
    left_from: Option<String>,
    /// Baseline range end.
    #[serde(default)]
    left_until: Option<String>,
    /// Comparison range start.
    #[serde(default)]
    right_from: Option<String>,
    /// Comparison range end.
    #[serde(default)]
    right_until: Option<String>,
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset to query. Required: one MCP session may span several
    /// datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
}

/// Parameters for `profiles_for_trace`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct ProfilesForTraceParams {
    /// Trace ID to fetch correlated profiles for.
    trace_id: String,
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset to query. Required: one MCP session may span several
    /// datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
}

/// Parameters for `get_source_context`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct GetSourceContextParams {
    /// `owner/name`, or a GitHub URL naming the repository
    /// (`https://github.com/owner/name`, `owner/name.git`, ...). Omit it to
    /// probe every repository covered by the tenant's linked GitHub App
    /// installations by path alone.
    #[serde(default)]
    repository: Option<String>,
    /// The ref (branch, tag, or commit SHA) to read the file at. Omit it to
    /// read the repository's default branch. Sent on the wire as `ref`.
    #[serde(default, rename = "ref")]
    git_ref: Option<String>,
    /// The file path within the repository.
    path: String,
    /// The 1-based line number to center the snippet on.
    line: u32,
    /// Lines of context on each side of `line`. Omit for the router's
    /// default; the router clamps an oversized value.
    #[serde(default)]
    context_lines: Option<u32>,
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
}

/// Parameters for `discover_attributes`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct DiscoverAttributesParams {
    /// Which signal to discover attributes for: `traces` (default), `logs`,
    /// `metrics`, or `profiles`.
    #[serde(default)]
    signal: Signal,
    /// When set, returns the known values for this tag/label; when omitted,
    /// returns the list of queryable tag/label names.
    #[serde(default)]
    tag: Option<String>,
    /// Narrow trace discovery to one attribute level: `resource`, `span`, or
    /// `intrinsic` (declared fields with no level). Lists only the fields at
    /// that level, or with `tag` looks up the level-qualified field
    /// (`resource.<tag>` / `span.<tag>`; not valid for `intrinsic`). Only valid
    /// with `signal: "traces"`. Limits: untyped keys (no attribute level) and
    /// scope-level attributes are never listed under a scope; `limit` counts
    /// the scoped fields; a qualified tag
    /// can land on an intrinsic (`span.kind`).
    #[serde(default)]
    scope: Option<TraceTagScope>,
    /// Range start: RFC3339, `now-1h` (default), or epoch nanoseconds. Only a
    /// `sample` read is bounded by it.
    #[serde(default = "default_discovery_from")]
    from: String,
    /// Range end. Defaults to `now`.
    #[serde(default = "default_discovery_to")]
    to: String,
    /// Maximum fields or values to return.
    #[serde(default)]
    limit: Option<u64>,
    /// With `tag`: read the range's data to answer whenever no declared value
    /// set covers the field, rather than answering from maintained statistics
    /// (which cover one compacted partition, not the range). Leave false (the
    /// default) to get statistics or a `hint` instead of paying for a scan.
    #[serde(default)]
    sample: bool,
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset to query. Required: one MCP session may span several
    /// datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
}

/// Attribute level `discover_attributes` narrows trace discovery to
/// (`signal: "traces"` only).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(rename_all = "lowercase")]
enum TraceTagScope {
    Resource,
    Span,
    Intrinsic,
}

impl TraceTagScope {
    /// Whether a described field belongs to this scope: `resource` is the
    /// resource level, `span` the record level, and `intrinsic` a declared
    /// field that carries no attribute level.
    fn keeps(self, field: &signaldb_sdk::types::DiscoveredField) -> bool {
        use signaldb_sdk::types::{AttributeLevel, FieldOrigin};
        match self {
            TraceTagScope::Resource => field.level == Some(AttributeLevel::Resource),
            TraceTagScope::Span => field.level == Some(AttributeLevel::Record),
            TraceTagScope::Intrinsic => {
                field.origin == FieldOrigin::Declared && field.level.is_none()
            }
        }
    }

    /// The field a tag names at this scope: the level-qualified name the
    /// server lists when a key is typed at two levels. Intrinsics have no
    /// level to qualify by, so they have none.
    fn qualify(self, tag: &str) -> Option<String> {
        match self {
            TraceTagScope::Resource => Some(format!("resource.{tag}")),
            TraceTagScope::Span => Some(format!("span.{tag}")),
            TraceTagScope::Intrinsic => None,
        }
    }
}

/// Drops the fields of a `describe: fields` response outside `scope`, then
/// applies `limit`, so the limit counts scoped fields only.
fn retain_scope(
    response: &mut signaldb_sdk::types::QueryIrResponse,
    scope: TraceTagScope,
    limit: Option<u64>,
) {
    if let Some(metadata) = response.metadata.as_mut() {
        metadata.fields.retain(|f| scope.keeps(f));
        if let Some(limit) = limit.and_then(|l| usize::try_from(l).ok())
            && metadata.fields.len() > limit
        {
            metadata.fields.truncate(limit);
            metadata.truncated = true;
        }
    }
}

/// Parameters for `discover_metrics`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct DiscoverMetricsParams {
    /// Range start: RFC3339, `now-1h` (default), or epoch nanoseconds. Metrics
    /// with no points in the range are not listed.
    #[serde(default = "default_discovery_from")]
    from: String,
    /// Range end. Defaults to `now`.
    #[serde(default = "default_discovery_to")]
    to: String,
    /// Maximum metric names to return.
    #[serde(default)]
    limit: Option<u64>,
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset to query. Required: one MCP session may span several
    /// datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
}

/// Parameters for `query_metrics`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct QueryMetricsParams {
    /// PromQL expression, e.g. `rate(http_requests_total[5m])`.
    query: String,
    /// Evaluation timestamp, unix seconds or RFC3339. Omit to evaluate at
    /// "now". Ignored (and superseded by `start`/`end`) for a range query.
    #[serde(default)]
    time: Option<String>,
    /// Range query start (unix seconds or RFC3339). Providing `start` or
    /// `end` switches from an instant query to a range query.
    #[serde(default)]
    start: Option<String>,
    /// Range query end (unix seconds or RFC3339). See `start`.
    #[serde(default)]
    end: Option<String>,
    /// Range query resolution step (Go duration or seconds). Only used with
    /// `start`/`end`.
    #[serde(default)]
    step: Option<String>,
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset to query. Required: one MCP session may span several
    /// datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
}

/// Parameters for `search_logs`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct SearchLogsParams {
    /// LogQL query, e.g. `{service_name="api"} |= "error"`.
    query: String,
    /// Maximum number of log entries to return.
    #[serde(default)]
    limit: Option<i64>,
    /// Log ordering: `forward` or `backward`.
    #[serde(default)]
    direction: Option<String>,
    /// Range query start (unix ns/s or RFC3339). Providing `start` or `end`
    /// switches from an instant query to a range query.
    #[serde(default)]
    start: Option<String>,
    /// Range query end (unix ns/s or RFC3339). See `start`.
    #[serde(default)]
    end: Option<String>,
    /// Range query evaluation interval for metric queries. Only used with
    /// `start`/`end`.
    #[serde(default)]
    step: Option<String>,
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset to query. Required: one MCP session may span several
    /// datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
}

/// Parameters for `query_ir`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct QueryIrParams {
    /// The native Query IR document (the structured, versioned query surface).
    #[schemars(schema_with = "query_ir_document_schema")]
    #[serde(deserialize_with = "deserialize_query_ir_document")]
    query: serde_json::Value,
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset to query. Required: one MCP session may span several
    /// datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
    /// Page a `rows`/`trace` result this many rows (or traces) at a time
    /// (`irVersion` 14+). The response's `page.next_cursor` continues it.
    #[serde(default)]
    page_size: Option<u32>,
    /// The previous response's `page.next_cursor`: resubmit the same
    /// `query` with it to get the next page.
    #[serde(default)]
    cursor: Option<String>,
    /// Live-tail the document (`irVersion` 15, `range.to` of `now`): pass
    /// `{}` to start, then the response's `tail.cursor` as `{"cursor": ...}`
    /// on the next call. Each call returns what arrived since; poll again
    /// at once while `tail.caught_up` is false.
    #[serde(default)]
    tail: Option<TailParams>,
}

/// `query_ir`'s `tail` input.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct TailParams {
    /// The previous call's `tail.cursor`; omit on the first call.
    #[serde(default)]
    cursor: Option<String>,
    /// How far behind the clock to read, e.g. `"10s"` (server-clamped).
    #[serde(default)]
    settle: Option<String>,
}

impl QueryIrParams {
    /// The document with `page_size`/`cursor` merged into its `page`.
    fn request(&self) -> Result<signaldb_sdk::types::QueryIrRequest, ErrorData> {
        let mut request = <signaldb_sdk::types::QueryIrRequest as serde::Deserialize>::deserialize(
            &self.query,
        )
        .map_err(|e| ErrorData::invalid_params(query_ir_parse_error(&self.query, e), None))?;
        if self.page_size.is_some() || self.cursor.is_some() {
            let page = request.page.get_or_insert_with(Default::default);
            if let Some(size) = self.page_size {
                let size = i32::try_from(size).ok().filter(|s| *s > 0).ok_or_else(|| {
                    ErrorData::invalid_params(
                        format!("page_size must be between 1 and {}", i32::MAX),
                        None,
                    )
                })?;
                page.size = Some(size);
            }
            if let Some(cursor) = &self.cursor {
                page.cursor = Some(cursor.clone());
            }
        }
        if let Some(tail) = &self.tail {
            request.tail = Some(signaldb_sdk::types::IrTail {
                cursor: tail.cursor.clone(),
                settle: tail.settle.clone(),
            });
        }
        Ok(request)
    }
}

/// Advertises `query` as a JSON object in the tool's schema. A bare
/// `serde_json::Value` renders with no `"type"` at all, and at least one MCP
/// client relies on the declared type to decide how to serialize a nested
/// argument — without it, it stringifies the document instead of sending it
/// as a nested object (issue #1113).
fn query_ir_document_schema(
    _generator: &mut rmcp::schemars::SchemaGenerator,
) -> rmcp::schemars::Schema {
    rmcp::schemars::json_schema!({ "type": "object" })
}

/// Accepts `query` as a native JSON object, and — as a fallback for clients
/// that stringify it despite the advertised object schema (issue #1113) — a
/// JSON-encoded string.
fn deserialize_query_ir_document<'de, D>(deserializer: D) -> Result<serde_json::Value, D::Error>
where
    D: serde::Deserializer<'de>,
{
    match serde_json::Value::deserialize(deserializer)? {
        serde_json::Value::String(s) => serde_json::from_str(&s).map_err(serde::de::Error::custom),
        other => Ok(other),
    }
}

/// Parameters for `discover_fields`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct DiscoverFieldsParams {
    /// Signal source: `logs` (default), `traces`, `profiles`, `metrics`, or
    /// `exemplars`.
    #[serde(default = "default_discovery_source")]
    source: String,
    /// Range start: RFC3339, a relative anchor like `now-1h` (default), or
    /// epoch nanoseconds.
    #[serde(default = "default_discovery_from")]
    from: String,
    /// Range end. Defaults to `now`.
    #[serde(default = "default_discovery_to")]
    to: String,
    /// Maximum fields to return.
    #[serde(default)]
    limit: Option<u64>,
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset to query. Required: one MCP session may span several
    /// datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
}

/// Parameters for `discover_field_values`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct DiscoverFieldValuesParams {
    /// Signal source the field belongs to. Defaults to `logs`.
    #[serde(default = "default_discovery_source")]
    source: String,
    /// The logical field to suggest values for, as a dotted OTel name
    /// (`http.route`, `span.kind`).
    field: String,
    /// Range start: RFC3339, `now-1h` (default), or epoch nanoseconds.
    #[serde(default = "default_discovery_from")]
    from: String,
    /// Range end. Defaults to `now`.
    #[serde(default = "default_discovery_to")]
    to: String,
    /// Maximum values to return.
    #[serde(default)]
    limit: Option<u64>,
    /// Read the range's data to answer whenever no declared value set covers
    /// the field, rather than answering from maintained statistics (which
    /// cover one compacted partition, not the range). Leave false (the
    /// default) to get statistics or be told what would answer it instead of
    /// paying for a scan.
    #[serde(default)]
    sample: bool,
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset to query. Required: one MCP session may span several
    /// datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
}

/// Parameters for `discover_sources`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct DiscoverSourcesParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset to query. Required: one MCP session may span several
    /// datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
}

fn default_discovery_source() -> String {
    "logs".to_string()
}

fn default_discovery_from() -> String {
    "now-1h".to_string()
}

fn default_discovery_to() -> String {
    "now".to_string()
}

/// The IR document for one `describe` request, built exactly as the Query IR
/// reference documents it.
fn describe_document(
    source: &str,
    from: &str,
    to: &str,
    stage: serde_json::Value,
) -> serde_json::Value {
    serde_json::json!({
        "irVersion": 4,
        "from": source,
        "range": { "from": from, "to": to },
        "result": "metadata",
        "pipeline": [ { "describe": stage } ]
    })
}

/// The `describe` stage: a field's values when `field` is given, else the
/// source's fields.
fn describe_stage(field: Option<&str>, limit: Option<u64>, sample: bool) -> serde_json::Value {
    let mut stage = match field {
        Some(field) => serde_json::json!({ "target": "values", "field": field }),
        None => serde_json::json!({ "target": "fields" }),
    };
    if let Some(limit) = limit {
        stage["limit"] = serde_json::json!(limit);
    }
    if sample {
        stage["sample"] = serde_json::json!(true);
    }
    stage
}

/// Parameters for `resolve_attribute`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct ResolveAttributeParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Attribute wire key, e.g. `k8s.pod.uid` or `service.name`.
    key: String,
}

/// Parameters for `resolve_entity`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct ResolveEntityParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Entity type name, e.g. `k8s.pod` or `service`.
    name: String,
}

/// Parameters for `resolve_metric`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct ResolveMetricParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Metric name, e.g. `k8s.pod.cpu.time`.
    name: String,
}

/// Which definition kind `search_schema` targets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(rename_all = "lowercase")]
enum SchemaKind {
    /// Attribute keys (`k8s.pod.uid`, `http.request.method`, ...).
    Attribute,
    /// Entity types (`k8s.pod`, `service`, `host`, ...).
    Entity,
    /// Metric names (`k8s.pod.cpu.time`, `http.server.request.duration`, ...).
    Metric,
}

/// Parameters for `search_schema`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct SearchSchemaParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// What to search: `attribute`, `entity`, or `metric`.
    kind: SchemaKind,
    /// Name prefix, e.g. `k8s.pod.`. Omit or leave empty to list from the top.
    #[serde(default)]
    prefix: Option<String>,
    /// Maximum hits (server default 50, max 200).
    #[serde(default)]
    limit: Option<u64>,
    /// Comma-separated exact names to resolve in one call instead of a
    /// prefix search (`kind: attribute` or `kind: metric` only; capped at
    /// 200). When set, `prefix`/`limit` are ignored.
    #[serde(default)]
    keys: Option<String>,
}

/// Parameters for `create_schema_registry`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct CreateSchemaRegistryParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// The registry document in the OpenTelemetry Weaver semantic-convention
    /// model, as a JSON object: `name`, `version`, optional `schema_url` /
    /// `description` / `dependencies`, and `groups` (attribute_group, entity,
    /// metric). YAML must be converted to JSON first.
    #[schemars(schema_with = "json_object_schema")]
    #[serde(deserialize_with = "deserialize_json_object_or_string")]
    document: serde_json::Value,
}

/// Parameters for `replace_schema_registry`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct ReplaceSchemaRegistryParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Registry namespace (the document's `name`).
    namespace: String,
    /// Registry version (the document's `version`).
    version: String,
    /// The replacement registry document (Weaver model) as a JSON object; its
    /// `name`/`version` must match `namespace`/`version`.
    #[schemars(schema_with = "json_object_schema")]
    #[serde(deserialize_with = "deserialize_json_object_or_string")]
    document: serde_json::Value,
}

/// Parameters for `delete_schema_registry`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct DeleteSchemaRegistryParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Registry namespace.
    namespace: String,
    /// Registry version.
    version: String,
}

/// Advertises a nested-document parameter as a JSON object; identical to
/// [`query_ir_document_schema`], kept as its own name for readability at the
/// `#[schemars(schema_with = ...)]` call sites.
fn json_object_schema(generator: &mut rmcp::schemars::SchemaGenerator) -> rmcp::schemars::Schema {
    query_ir_document_schema(generator)
}

/// Accepts a nested document as a native JSON object, or — for clients that
/// stringify nested arguments (issue #1113) — a JSON-encoded string.
fn deserialize_json_object_or_string<'de, D>(deserializer: D) -> Result<serde_json::Value, D::Error>
where
    D: serde::Deserializer<'de>,
{
    deserialize_query_ir_document(deserializer)
}

/// The registry document a schema mutation submits, as the JSON object the
/// API takes; anything but an object is a parameter error.
fn registry_document(
    document: serde_json::Value,
) -> Result<serde_json::Map<String, serde_json::Value>, ErrorData> {
    match document {
        serde_json::Value::Object(map) => Ok(map),
        _ => Err(ErrorData::invalid_params(
            "`document` must be a JSON object (the Weaver-model registry document: name, version, groups)",
            None,
        )),
    }
}

/// Enforces design D2's confirmation rule for destructive tools: `confirm`
/// must equal the identifier being destroyed, or the call is refused before
/// any downstream request.
fn require_confirm(confirm: &str, expected: &str, what: &str) -> Result<(), ErrorData> {
    if confirm != expected {
        return Err(ErrorData::invalid_params(
            format!("`confirm` must equal the {what} being deleted/revoked (\"{expected}\")"),
            None,
        ));
    }
    Ok(())
}

/// Confirms the required `tenant` tool argument is one this credential may
/// actually act as for this call. For a single-tenant credential (API key or
/// single-tenant OAuth grant, `audit::CallerTenant`), this is an equality
/// check against the tenant the auth middleware resolved. For a multi-tenant
/// OAuth credential (`audit::CallerTenants`), it is set membership: any
/// tenant in the credential's own granted set is a valid selection for this
/// call (see `mcp-server` spec's "multi-tenant OAuth session may select a
/// different granted tenant per call"). No tool can actually target a tenant
/// outside what its credential is authorized for (see `mcp_auth_middleware`
/// in `lib.rs`, and `scoped_router_client`, which forwards this same value to
/// the router) — so this exists purely to fail an agent's wrong assumption
/// loudly (e.g. after `discover_datasets`) instead of silently running the
/// call against the wrong tenant, or reaching the router at all.
fn check_tenant_scope(parts: &Parts, expected: &str) -> Result<(), ErrorData> {
    if let Some(grants) = parts.extensions.get::<audit::CallerTenants>() {
        return if grants.0.iter().any(|g| g.tenant_id == expected) {
            Ok(())
        } else {
            Err(ErrorData::invalid_params(
                format!(
                    "`tenant` (\"{expected}\") is not among the credential's granted tenants ({})",
                    grants
                        .0
                        .iter()
                        .map(|g| g.tenant_id.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                None,
            ))
        };
    }
    match parts.extensions.get::<audit::CallerTenant>() {
        Some(actual) if actual.0 == expected => Ok(()),
        Some(actual) => Err(ErrorData::invalid_params(
            format!(
                "`tenant` (\"{expected}\") does not match the authenticated tenant (\"{}\")",
                actual.0
            ),
            None,
        )),
        None => Ok(()),
    }
}

/// Render one tenant's `discover_datasets` Markdown block: a tenant line
/// followed by its (D10-filtered) datasets, each with its provisioned
/// signal-table count and, when `current_dataset` names it, a `(current)`
/// marker. Shared by the single- and multi-tenant `discover_datasets` paths
/// — the latter has no single "current" dataset, so it passes `None`.
fn tenant_datasets_markdown(
    tenant_name: &str,
    tenant_id: &str,
    current_dataset: Option<&str>,
    restriction: Option<&[String]>,
    datasets: &[signaldb_sdk::types::DatasetTables],
) -> String {
    let visible_datasets: Vec<_> = datasets
        .iter()
        .filter(|dataset| dataset_visible(restriction, &dataset.dataset))
        .collect();
    let mut markdown = format!("- Tenant: **{tenant_name}** (`{tenant_id}`)\n");
    if visible_datasets.is_empty() {
        markdown.push_str("  - (no datasets provisioned yet)\n");
    } else {
        for dataset in visible_datasets {
            let current = if current_dataset == Some(dataset.dataset.as_str()) {
                " (current)"
            } else {
                ""
            };
            let count = dataset.tables.len();
            markdown.push_str(&format!(
                "  - Dataset: `{}`{current} — {count} table{}\n",
                dataset.dataset,
                if count == 1 { "" } else { "s" },
            ));
        }
    }
    markdown
}

/// The dataset-set restriction that applies to `tenant` for this call —
/// design D10, generalized to a multi-tenant OAuth grant
/// (mcp-multi-tenant-oauth-grants). A single-tenant credential (API key or
/// single-tenant OAuth grant) carries one restriction for its one tenant
/// (`audit::CallerDatasetIds`, set by the auth middleware), returned as-is
/// regardless of `tenant`. A multi-tenant OAuth credential
/// (`audit::CallerTenants`) carries its own restriction *per granted
/// tenant* instead — `CallerDatasetIds` is never inserted for this
/// credential shape (see its own doc comment), so this looks up the grant
/// entry matching `tenant` and returns that entry's own `dataset_ids`,
/// mirroring what `discover_datasets` already does per grant rather than
/// reading a single global value. This only decides what an
/// already-authorized listing displays — `check_tenant_scope` (called
/// first by every caller of this) is what actually rejects a `tenant`
/// outside the grant set, so a tenant absent from `CallerTenants` here is
/// unreachable in practice, not a way to widen access.
fn dataset_restriction_for(parts: &Parts, tenant: &str) -> Option<Vec<String>> {
    if let Some(grants) = parts.extensions.get::<audit::CallerTenants>() {
        return grants
            .0
            .iter()
            .find(|grant| grant.tenant_id == tenant)
            .and_then(|grant| grant.dataset_ids.clone());
    }
    parts
        .extensions
        .get::<audit::CallerDatasetIds>()
        .and_then(|restriction| restriction.0.clone())
}

/// Whether `dataset` is visible to a credential carrying `restriction`
/// (`None` = unrestricted, every dataset visible) — design D10. Local to
/// this crate rather than reusing `common::auth::dataset_allowed`: this
/// server holds no auth dependency (see the `common` dependency comment in
/// `Cargo.toml`), it only forwards the caller's credential to the router.
/// This filters an already-authorized listing for display; it enforces
/// nothing the router itself does not already enforce on the data path.
fn dataset_visible(restriction: Option<&[String]>, dataset: &str) -> bool {
    match restriction {
        None => true,
        Some(allowed) => allowed.iter().any(|d| d == dataset),
    }
}

/// Reject an empty `scopes` list on API-key creation (platform-admin and
/// tenant-management variants share this validation).
fn require_nonempty_scopes(scopes: &[String]) -> Result<(), ErrorData> {
    if scopes.is_empty() {
        return Err(ErrorData::invalid_params(
            "at least one scope is required",
            None,
        ));
    }
    Ok(())
}

/// Reject an API-key update with none of `scopes`, `dataset_ids`,
/// `clear_dataset_restriction`, `allowed_origins`, or `clear_allowed_origins`
/// set (platform-admin and tenant-management variants share this
/// validation).
fn require_any_update(
    scopes: &Option<Vec<String>>,
    dataset_ids: &Option<Vec<String>>,
    clear_dataset_restriction: bool,
    allowed_origins: &Option<Vec<String>>,
    clear_allowed_origins: bool,
) -> Result<(), ErrorData> {
    if scopes.is_none()
        && dataset_ids.is_none()
        && !clear_dataset_restriction
        && allowed_origins.is_none()
        && !clear_allowed_origins
    {
        return Err(ErrorData::invalid_params(
            "nothing to update: pass `scopes`, `dataset_ids`, `clear_dataset_restriction`, \
             `allowed_origins`, and/or `clear_allowed_origins`",
            None,
        ));
    }
    Ok(())
}

/// Reject `clear_dataset_restriction: true` combined with a non-empty
/// `dataset_ids` in the same update request (D1a) — checked before any
/// router request is made, since the server-side validation this mirrors
/// would otherwise be the only thing catching a contradictory request the
/// client should never have sent in the first place.
fn require_no_contradictory_dataset_update(
    dataset_ids: &Option<Vec<String>>,
    clear_dataset_restriction: bool,
) -> Result<(), ErrorData> {
    if clear_dataset_restriction && dataset_ids.as_ref().is_some_and(|ids| !ids.is_empty()) {
        return Err(ErrorData::invalid_params(
            "`clear_dataset_restriction: true` cannot be combined with a non-empty `dataset_ids`",
            None,
        ));
    }
    Ok(())
}

/// Reject `clear_allowed_origins: true` combined with a non-empty
/// `allowed_origins` in the same update request, mirroring
/// [`require_no_contradictory_dataset_update`] exactly.
fn require_no_contradictory_origin_update(
    allowed_origins: &Option<Vec<String>>,
    clear_allowed_origins: bool,
) -> Result<(), ErrorData> {
    if clear_allowed_origins
        && allowed_origins
            .as_ref()
            .is_some_and(|origins| !origins.is_empty())
    {
        return Err(ErrorData::invalid_params(
            "`clear_allowed_origins: true` cannot be combined with a non-empty `allowed_origins`",
            None,
        ));
    }
    Ok(())
}

// ---- Platform-admin tool parameters (admin API; administrative credential) ----

/// Parameters for `get_tenant`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct TenantIdParams {
    /// Tenant identifier.
    tenant_id: String,
}

/// Parameters for `create_tenant`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct CreateTenantParams {
    /// Unique tenant identifier.
    id: String,
    /// Human-readable tenant name.
    name: String,
    /// Default dataset name.
    #[serde(default)]
    default_dataset: Option<String>,
}

/// Parameters for `update_tenant`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct UpdateTenantParams {
    /// Tenant identifier.
    tenant_id: String,
    /// Replacement tenant name. Omit to keep the current name.
    #[serde(default)]
    name: Option<String>,
    /// Replacement default dataset. Omit to keep the current one.
    #[serde(default)]
    default_dataset: Option<String>,
}

/// Parameters for `delete_tenant`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct DeleteTenantParams {
    /// Tenant identifier to delete.
    tenant_id: String,
    /// Must equal `tenant_id`, confirming the deletion.
    confirm: String,
}

/// Parameters for `create_user`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct CreateUserParams {
    /// Login email address.
    email: String,
    /// Optional display name.
    #[serde(default)]
    display_name: Option<String>,
    /// Tenant to grant the initial membership in.
    tenant: String,
    /// Initial tenant role: `admin`, `member`, or `viewer`. Defaults to `admin`.
    #[serde(default)]
    role: Option<String>,
    /// Grant instance-administrator status.
    #[serde(default)]
    instance_admin: Option<bool>,
    /// Password (at least 12 characters; hashed server-side).
    password: String,
}

/// Parameters for `list_datasets` / `tenant_list_datasets`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct ListDatasetsParams {
    /// Tenant whose datasets to list.
    tenant_id: String,
}

/// Parameters for `create_dataset` / `tenant_create_dataset`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct CreateDatasetParams {
    /// Tenant the dataset belongs to.
    tenant_id: String,
    /// Dataset name.
    name: String,
}

/// Parameters for `delete_dataset` (admin API; the router's delete route
/// identifies a dataset by name, like the management API's
/// `tenant_delete_dataset` — see [`TenantDeleteDatasetParams`]).
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct DeleteDatasetParams {
    /// Tenant the dataset belongs to.
    tenant_id: String,
    /// Dataset name to delete.
    dataset_name: String,
    /// Must equal `dataset_name`, confirming the deletion.
    confirm: String,
}

/// Parameters for `revoke_api_key` (platform-admin; `tenant_revoke_api_key`
/// has its own params below).
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct RevokeApiKeyParams {
    /// Tenant the key belongs to.
    tenant_id: String,
    /// API key ID to revoke.
    key_id: String,
    /// Must equal `key_id`, confirming the revocation.
    confirm: String,
}

// ---- Tenant self-management tool parameters (management API; the caller's
// own tenant credential) ----

/// Parameters for the tenant self-management tools that take only a tenant.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct TenantOnlyParams {
    /// The tenant to act on. Must be a tenant the credential is granted.
    tenant_id: String,
}

/// Parameters for `tenant_delete_dataset`. The management API identifies a
/// dataset by name (`dataset_name`), unlike the admin API's `dataset_id`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct TenantDeleteDatasetParams {
    /// The caller's own tenant. Must match the authenticated tenant.
    tenant_id: String,
    /// Dataset name to delete.
    dataset_name: String,
    /// Must equal `dataset_name`, confirming the deletion.
    confirm: String,
}

/// Parameters for `tenant_create_api_key`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct TenantCreateApiKeyParams {
    /// The caller's own tenant. Must match the authenticated tenant.
    tenant_id: String,
    /// Optional human-readable key name.
    #[serde(default)]
    name: Option<String>,
    /// Scopes the key carries (required, at least one). Vocabulary:
    /// `metrics:write`, `logs:write`, `traces:write`, `profiles:write`,
    /// `traces:read`, `logs:read`, `metrics:read`, `profiles:read`,
    /// `schema:read`, `schema:write`, `processors:read`, `processors:write`,
    /// `evals:read`, `evals:write`, `dataset:manage:<name>`, `tenant:manage` (manage this tenant's
    /// datasets, API keys, memberships, and schema view; explicit only).
    scopes: Vec<String>,
    /// Dataset set the key is restricted to (non-empty; a bare empty array
    /// is rejected). Omitted or `null` creates an unrestricted key.
    #[serde(default)]
    dataset_ids: Option<Vec<String>>,
    /// Browser origin set the key is restricted to for CORS on ingest
    /// requests (non-empty; a bare empty array is rejected). Omitted or
    /// `null` creates a key unrestricted by origin.
    #[serde(default)]
    allowed_origins: Option<Vec<String>>,
}

/// Parameters for `tenant_revoke_api_key`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct TenantRevokeApiKeyParams {
    /// The caller's own tenant. Must match the authenticated tenant.
    tenant_id: String,
    /// API key ID to revoke.
    key_id: String,
    /// Must equal `key_id`, confirming the revocation.
    confirm: String,
}

/// Parameters for `tenant_update_api_key`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct TenantUpdateApiKeyParams {
    /// The caller's own tenant. Must match the authenticated tenant.
    tenant_id: String,
    /// Key to update.
    key_id: String,
    /// Replacement scope list (non-empty). Omit to keep the current scopes.
    #[serde(default)]
    scopes: Option<Vec<String>>,
    /// Replacement dataset set (non-empty; a bare empty array is rejected).
    /// Omit to keep the current restriction. Mutually exclusive with
    /// `clear_dataset_restriction: true`.
    #[serde(default)]
    dataset_ids: Option<Vec<String>>,
    /// Clear an existing dataset restriction back to unrestricted. Must not
    /// be combined with a non-empty `dataset_ids`.
    #[serde(default)]
    clear_dataset_restriction: bool,
    /// Replacement browser-origin set for CORS on ingest requests (non-empty;
    /// a bare empty array is rejected). Omit to keep the current restriction.
    /// Mutually exclusive with `clear_allowed_origins: true`.
    #[serde(default)]
    allowed_origins: Option<Vec<String>>,
    /// Clear an existing allowed-origins restriction back to unrestricted.
    /// Must not be combined with a non-empty `allowed_origins`.
    #[serde(default)]
    clear_allowed_origins: bool,
}

/// Tenant membership role, shared by `tenant_upsert_membership`.
#[derive(Debug, Clone, Copy, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(rename_all = "lowercase")]
enum TenantMembershipRole {
    Admin,
    Member,
    Viewer,
}

/// Parameters for `tenant_upsert_membership`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct TenantUpsertMembershipParams {
    /// The caller's own tenant. Must match the authenticated tenant.
    tenant_id: String,
    /// The member's login email.
    email: String,
    /// Role to grant.
    role: TenantMembershipRole,
    /// Replace the member's dataset:manage:<name> grants. Omit to keep or send [] to clear.
    dataset_grants: Option<Vec<String>>,
}

/// Parameters for `tenant_remove_membership`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct TenantRemoveMembershipParams {
    /// The caller's own tenant. Must match the authenticated tenant.
    tenant_id: String,
    /// User ID to remove.
    user_id: String,
    /// Must equal `user_id`, confirming the removal.
    confirm: String,
}

/// Parameters for `tenant_remove_github_installation`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct TenantRemoveGithubInstallationParams {
    /// The caller's own tenant. Must match the authenticated tenant.
    tenant_id: String,
    /// GitHub App installation ID to remove.
    installation_id: i64,
    /// Must equal `installation_id` as a string, confirming the removal.
    confirm: String,
}

/// Parameters for `tenant_attach_github_installation`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct TenantAttachGithubInstallationParams {
    /// The caller's own tenant. Must match the authenticated tenant.
    tenant_id: String,
    /// A GitHub App installation ID that already exists for this App — e.g.
    /// one already linked to another tenant on the same GitHub account, or
    /// read off GitHub's own installation settings page.
    installation_id: i64,
}

// ---- Schema-registry lookup parameters (tenant credential) ----

/// Parameters for `get_schema_registry`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct GetSchemaRegistryParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Registry namespace (e.g. `otel`, `signaldb`, or a custom name).
    namespace: String,
    /// Registry version (e.g. `1.43.0`).
    version: String,
}

/// Parameters for `validate_schema_registry`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct ValidateSchemaRegistryParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// The registry document to validate (Weaver model) as a JSON object;
    /// nothing is stored.
    #[schemars(schema_with = "json_object_schema")]
    #[serde(deserialize_with = "deserialize_json_object_or_string")]
    document: serde_json::Value,
}

/// Parameters for `list_schema_registries`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct ListSchemaRegistriesParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
}

// ---- Tenant OTTL processor parameters (tenant credential) ----

/// Parameters for `list_processors`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct ListProcessorsParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
}

/// Parameters for `get_processor`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct GetProcessorParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Processor name.
    name: String,
}

/// Parameters for `validate_processor`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct ValidateProcessorParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Signal the statements target: `traces`, `logs`, or `metrics`.
    signal: String,
    /// OTTL statements to compile (the supported subset: `set`/`keep_keys`/
    /// `delete_key` editors over resource/scope/record attributes, guarded
    /// by `where`; see the telemetry-processors spec for the exact
    /// grammar). Nothing is stored.
    statements: Vec<String>,
}

/// Parameters for `test_processor`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct TestProcessorParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Signal the payload contains: `traces`, `logs`, or `metrics`.
    signal: String,
    /// Dataset to test against, or omit for the tenant-wide processor set.
    #[serde(default)]
    dataset: Option<String>,
    /// Processors to apply, in order. Omit to use the tenant's stored
    /// processors for `signal`/`dataset` instead.
    #[serde(default)]
    processors: Option<Vec<ProcessorSpecParam>>,
    /// The OTLP export request (OTLP/JSON) to run the processors against.
    /// Never touches the WAL or catalog.
    payload: serde_json::Value,
}

/// One processor definition inline in a `test_processor` call — mirrors the
/// router's `ProcessorSpec` request body.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct ProcessorSpecParam {
    name: String,
    #[serde(default)]
    dataset: Option<String>,
    signal: String,
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    priority: Option<i32>,
    #[serde(default)]
    error_mode: Option<String>,
    #[serde(default)]
    description: Option<String>,
    statements: Vec<String>,
}

impl From<ProcessorSpecParam> for signaldb_sdk::types::ProcessorSpec {
    fn from(p: ProcessorSpecParam) -> Self {
        signaldb_sdk::types::ProcessorSpec {
            name: p.name,
            dataset: p.dataset,
            signal: p.signal,
            enabled: p.enabled,
            priority: p.priority,
            error_mode: p.error_mode,
            description: p.description,
            statements: p.statements,
        }
    }
}

/// Parameters for `create_processor` and `replace_processor`, which share
/// the same fields (a replace additionally scopes by the existing `name`
/// in the path, taken from this same `name` field).
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct WriteProcessorParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Processor name.
    name: String,
    /// Signal the processor applies to: `traces`, `logs`, or `metrics`.
    signal: String,
    /// Dataset the processor applies to, or omit for a tenant-wide rule.
    #[serde(default)]
    dataset: Option<String>,
    /// OTTL statements to compile and store (the supported subset: `set`/
    /// `keep_keys`/`delete_key` editors over resource/scope/record
    /// attributes, guarded by `where`; see the telemetry-processors spec).
    /// Rejected up front if any statement fails to compile.
    statements: Vec<String>,
    /// Evaluation priority (lower runs first). Defaults to 100.
    #[serde(default)]
    priority: Option<i32>,
    /// `"ignore"` (default) or `"propagate"`: how a per-record OTTL error
    /// is handled at apply time.
    #[serde(default)]
    error_mode: Option<String>,
    /// Whether the processor is active. Defaults to `true`.
    #[serde(default)]
    enabled: Option<bool>,
    /// Human-readable description.
    #[serde(default)]
    description: Option<String>,
}

impl From<&WriteProcessorParams> for signaldb_sdk::types::ProcessorSpec {
    fn from(p: &WriteProcessorParams) -> Self {
        signaldb_sdk::types::ProcessorSpec {
            name: p.name.clone(),
            dataset: p.dataset.clone(),
            signal: p.signal.clone(),
            enabled: p.enabled,
            priority: p.priority,
            error_mode: p.error_mode.clone(),
            description: p.description.clone(),
            statements: p.statements.clone(),
        }
    }
}

/// Parameters for `delete_processor`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct DeleteProcessorParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Processor name to delete.
    name: String,
}

// ---- Agent eval set parameters (tenant credential) ----

/// Parameters for `list_eval_sets`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct ListEvalSetsParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset whose eval sets to list. Required: one MCP session may span
    /// several datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
}

/// Default and ceiling for `get_eval_set`'s `limit`: large enough for a
/// typical set in one call, small enough that a page stays well under the
/// tool payload cap.
const EVAL_CASES_DEFAULT_LIMIT: usize = 200;
const EVAL_CASES_MAX_LIMIT: usize = 1000;

/// Parameters for `get_eval_set`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct GetEvalSetParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset the eval set lives in. Required: one MCP session may span
    /// several datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
    /// Eval set name.
    name: String,
    /// Index of the first case to return. Default 0.
    #[serde(default)]
    offset: Option<usize>,
    /// Maximum number of cases to return. Default 200, at most 1000.
    #[serde(default)]
    limit: Option<usize>,
}

/// Parameters for `delete_eval_set`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct DeleteEvalSetParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset the eval set lives in. Required: one MCP session may span
    /// several datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
    /// Eval set name.
    name: String,
}

/// JSON-schema mirror of the SDK's `EvalCase`: the tool parameters
/// deserialize straight into the SDK type (`#[schemars(with)]`), so this only
/// describes the wire shape to the client.
#[derive(JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[expect(
    dead_code,
    reason = "schema-only mirror of signaldb_sdk::types::EvalCase"
)]
struct EvalCaseParam {
    /// Case id, unique within the set; 1-128 characters.
    id: String,
    /// The input the agent under test receives.
    input: String,
    /// Tool names the agent should call, in order. Omit to leave the
    /// trajectory unchecked.
    #[serde(default)]
    expected_tools: Vec<String>,
    /// Reference answer, for evaluators that compare against one.
    #[serde(default)]
    reference: Option<String>,
    /// Free-form labels.
    #[serde(default)]
    tags: Vec<String>,
    /// Where the case came from. Defaults to `hand_written`.
    #[serde(default)]
    source: Option<EvalCaseSourceParam>,
}

/// JSON-schema mirror of the SDK's `EvalCaseSource`
/// (`{"kind": "trace", "trace_id": "…"}`, `{"kind": "upload"}`,
/// `{"kind": "hand_written"}`).
#[derive(JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(tag = "kind", rename_all = "snake_case")]
#[expect(
    dead_code,
    reason = "schema-only mirror of signaldb_sdk::types::EvalCaseSource"
)]
enum EvalCaseSourceParam {
    /// Captured from a production trace.
    Trace {
        /// The 32-hex-character trace id.
        trace_id: String,
    },
    /// Imported from an uploaded file.
    Upload,
    /// Written by hand.
    HandWritten,
}

/// Parameters for `create_eval_set` and `replace_eval_set`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct WriteEvalSetParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset the eval set lives in. Required: one MCP session may span
    /// several datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
    /// Eval set name: lowercase letters, digits, `-`, `_` and `.`, starting
    /// with a letter or digit; 1-128 characters. `replace_eval_set` replaces
    /// the existing set of this name.
    name: String,
    /// The agent the set evaluates (`gen_ai.agent.name`). Must not be empty.
    agent: String,
    /// Human-readable description.
    #[serde(default)]
    description: Option<String>,
    /// Cases, in order (at most 10,000). A replace swaps in exactly these.
    #[serde(default)]
    #[schemars(with = "Vec<EvalCaseParam>")]
    cases: Vec<signaldb_sdk::types::EvalCase>,
}

impl From<WriteEvalSetParams> for signaldb_sdk::types::EvalSetSpec {
    fn from(p: WriteEvalSetParams) -> Self {
        signaldb_sdk::types::EvalSetSpec {
            name: p.name,
            agent: p.agent,
            description: p.description,
            cases: p.cases,
        }
    }
}

/// Parameters for `append_eval_cases`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct AppendEvalCasesParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset the eval set lives in. Required: one MCP session may span
    /// several datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
    /// Eval set name.
    name: String,
    /// Cases to append. Ids the set already holds are skipped and reported,
    /// never overwritten.
    #[schemars(with = "Vec<EvalCaseParam>")]
    cases: Vec<signaldb_sdk::types::EvalCase>,
}

fn default_eval_traces_from() -> String {
    "now-7d".to_string()
}

/// Parameters for `append_eval_cases_from_traces`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct AppendEvalCasesFromTracesParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset the eval set and the traces live in. Required: one MCP
    /// session may span several datasets, so there is no implicit session
    /// default; see `discover_datasets`.
    dataset: String,
    /// Eval set name.
    name: String,
    /// Window start: RFC3339, a relative anchor (`now-7d`) or epoch
    /// nanoseconds. Defaults to `now-7d`.
    #[serde(default = "default_eval_traces_from")]
    from: String,
    /// Window end. Defaults to `now`.
    #[serde(default = "default_discovery_to")]
    to: String,
    /// `gen_ai.agent.name` of the agent span. Defaults to the set's agent.
    #[serde(default)]
    agent: Option<String>,
    /// `gen_ai.operation.name` of the agent span. Defaults to `invoke_agent`.
    #[serde(default)]
    operation: Option<String>,
    /// Extra Query IR predicates the agent span must satisfy, e.g.
    /// `{"field": "deployment.environment", "op": "eq", "value": "prod"}`.
    #[serde(default)]
    filters: Vec<serde_json::Map<String, serde_json::Value>>,
    /// Keep only traces with at least one failing result of this evaluator
    /// (`gen_ai.evaluation.name`) in the window. Evaluator errors never
    /// count as failures.
    #[serde(default)]
    failing_evaluator: Option<String>,
    /// How many new cases to add, 1-1000. Defaults to 50.
    #[serde(default)]
    sample: Option<std::num::NonZeroU32>,
    /// Use each trace's `execute_tool` calls, in order, as the case's
    /// expected tools.
    #[serde(default)]
    expected_tools: bool,
    /// Use the agent's answer as the case's reference.
    #[serde(default)]
    reference_from_answer: bool,
    /// Tags put on every new case.
    #[serde(default)]
    tags: Vec<String>,
}

impl From<AppendEvalCasesFromTracesParams> for signaldb_sdk::types::AppendCasesFromTracesRequest {
    fn from(p: AppendEvalCasesFromTracesParams) -> Self {
        signaldb_sdk::types::AppendCasesFromTracesRequest {
            range: signaldb_sdk::types::QueryRange {
                from: p.from,
                to: p.to,
            },
            agent: p.agent,
            operation: p.operation,
            filters: p.filters,
            failing_evaluator: p.failing_evaluator,
            sample: p.sample,
            expected_tools: Some(p.expected_tools),
            reference_from_answer: Some(p.reference_from_answer),
            tags: p.tags,
        }
    }
}

/// File format of `upload_eval_results`.
#[derive(Debug, Clone, Copy, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(rename_all = "lowercase")]
enum EvalResultsFormatParam {
    /// CSV with a header row.
    Csv,
    /// One JSON object per line.
    Jsonl,
}

impl From<EvalResultsFormatParam> for signaldb_sdk::types::EvalResultsFormat {
    fn from(format: EvalResultsFormatParam) -> Self {
        match format {
            EvalResultsFormatParam::Csv => Self::Csv,
            EvalResultsFormatParam::Jsonl => Self::Jsonl,
        }
    }
}

/// Publish a browser source map in the selected dataset.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct UploadSourcemapParams {
    tenant: String,
    dataset: String,
    /// Exact service.version of the deployed bundle.
    release: String,
    /// HTTP(S) URL or root-relative bundle path.
    bundle: String,
    /// Flat v3 source map JSON, without source contents.
    content: String,
}

/// Parameters for `upload_eval_results`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct UploadEvalResultsParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset to write the results to. Required: one MCP session may span
    /// several datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
    /// The results file's text: one row per evaluator result. Columns
    /// (CSV header or JSONL keys): `case_id`, `name` (the evaluator)
    /// required; `score`, `label`, `explanation`, `trace_id` (32 hex),
    /// `span_id` (16 hex), `evaluator`, `error`, `trial` optional; each row
    /// needs a score, a label or an error.
    content: String,
    /// `csv` or `jsonl`.
    format: EvalResultsFormatParam,
    /// The agent the run evaluated (`gen_ai.agent.name`).
    agent: String,
    /// The agent version under test (`gen_ai.agent.version`).
    version: String,
    /// The eval set the run replayed (a valid eval set name; the set need
    /// not exist).
    set: String,
    /// Run id. Generated when omitted (and named in an error). Re-using one
    /// with a different file adds to that run; re-sending the same file
    /// under the same run id (a retry) is not written twice.
    #[serde(default)]
    run_id: Option<String>,
}

fn default_eval_runs_from() -> String {
    "now-7d".to_string()
}

fn default_eval_compare_from() -> String {
    common::evals::runs::LATEST_LOOKBACK.to_string()
}

/// Default and ceiling for the `limit` of `list_eval_runs` (runs) and
/// `compare_eval_runs` (regressed cases).
const EVAL_RUNS_DEFAULT_LIMIT: usize = 50;
const EVAL_RUNS_MAX_LIMIT: usize = 500;

/// Parameters for `list_eval_runs`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct ListEvalRunsParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset the eval results live in. Required: one MCP session may span
    /// several datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
    /// Window start: RFC3339, a relative anchor (`now-7d`) or epoch
    /// nanoseconds. Defaults to `now-7d`.
    #[serde(default = "default_eval_runs_from")]
    from: String,
    /// Window end. Defaults to `now`.
    #[serde(default = "default_discovery_to")]
    to: String,
    /// Only runs of this agent (`gen_ai.agent.name`, or `service.name` when
    /// a result doesn't name its agent).
    #[serde(default)]
    agent: Option<String>,
    /// Only runs of this agent version (`gen_ai.agent.version`, or
    /// `service.version`).
    #[serde(default)]
    version: Option<String>,
    /// Only runs of this eval set (`signaldb.eval.set`).
    #[serde(default)]
    set: Option<String>,
    /// Most runs to return, newest first. Default 50, at most 500.
    #[serde(default)]
    limit: Option<usize>,
}

/// Parameters for `compare_eval_runs`.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
struct CompareEvalRunsParams {
    /// Tenant to query — must match the credential's authenticated tenant
    /// for this call (see `discover_datasets`). Required: one MCP session
    /// may hold credentials for several tenants across calls, so there is no
    /// single implicit default to fall back to; a mismatch fails the call
    /// before any router request is made.
    tenant: String,
    /// Dataset the eval results live in. Required: one MCP session may span
    /// several datasets, so there is no implicit session default; see
    /// `discover_datasets`.
    dataset: String,
    /// The run to compare against: a run id, or `latest:<version>` for the
    /// newest run of that agent version on the same eval set.
    baseline: String,
    /// The run under test: a run id, or `latest:<version>`.
    candidate: String,
    /// Agent for resolving `latest:<version>`. Defaults to the other side's
    /// run's agent; needed when both sides are `latest:`.
    #[serde(default)]
    agent: Option<String>,
    /// Eval set for resolving `latest:<version>`. Defaults to the other
    /// side's run's set; needed when both sides are `latest:`.
    #[serde(default)]
    set: Option<String>,
    /// Window both runs' results are read from: RFC3339, a relative anchor
    /// or epoch nanoseconds. Defaults to `now-30d`.
    #[serde(default = "default_eval_compare_from")]
    from: String,
    /// Window end. Defaults to `now`.
    #[serde(default = "default_discovery_to")]
    to: String,
    /// Most regressed cases to list, largest drop first. Default 50, at
    /// most 500. The counts always cover every case.
    #[serde(default)]
    limit: Option<usize>,
    /// Add each listed regression's tool trajectory: the candidate's
    /// `execute_tool` calls marked against the baseline's (`same`,
    /// `skipped`, `reordered`, `repeated`, `new`). Reads the runs' traces,
    /// so it needs `traces:read` too.
    #[serde(default)]
    include_tools: bool,
}

/// `common::evals::runs`'s Query IR reads, sent through the router as the
/// caller (`POST /api/v1/query`).
struct RouterIr<'a> {
    client: &'a signaldb_sdk::Client,
    what: &'static str,
}

impl common::evals::runs::IrSource for RouterIr<'_> {
    type Error = ErrorData;

    async fn query(
        &self,
        document: &common::evals::runs::Document,
    ) -> Result<common::evals::runs::IrTable, ErrorData> {
        let request: signaldb_sdk::types::QueryIrRequest = serde_json::to_value(document)
            .and_then(serde_json::from_value)
            .map_err(|e| {
                ErrorData::internal_error(format!("{}: bad IR document: {e}", self.what), None)
            })?;
        let response = self
            .client
            .query_ir()
            .body(request)
            .send()
            .await
            .map_err(|e| map_api_error_body(e, self.what))?
            .into_inner();
        Ok(common::evals::runs::IrTable {
            columns: response.columns.into_iter().map(|c| c.name).collect(),
            rows: response.rows,
        })
    }
}

/// A run read failure as a tool error: the IR request's own error, or an
/// invalid-params error naming what could not be resolved.
fn map_eval_read_err(err: common::evals::runs::ReadError<ErrorData>) -> ErrorData {
    match err {
        common::evals::runs::ReadError::Query(e) => e,
        other => ErrorData::invalid_params(other.to_string(), None),
    }
}

#[tool_router]
impl McpServer {
    /// Construct a handler that forwards to `router_base_url`, bounding each
    /// forwarded request by `router_timeout`.
    pub fn new(router_base_url: String, router_timeout: std::time::Duration) -> Self {
        Self::with_max_concurrent_tool_calls(
            router_base_url,
            router_timeout,
            DEFAULT_MAX_CONCURRENT_TOOL_CALLS,
        )
    }

    /// [`Self::new`] with an explicit per-session bound on tool calls in
    /// flight (`[mcp].max_concurrent_tool_calls`). A bound of `0` is treated
    /// as `1` so the session can still make progress.
    pub fn with_max_concurrent_tool_calls(
        router_base_url: String,
        router_timeout: std::time::Duration,
        max_concurrent_tool_calls: usize,
    ) -> Self {
        let max_concurrent_tool_calls = max_concurrent_tool_calls.max(1);
        Self {
            router_base_url,
            router_timeout,
            tool_permits: std::sync::Arc::new(tokio::sync::Semaphore::new(
                max_concurrent_tool_calls,
            )),
            max_concurrent_tool_calls,
            tool_call_deadline: crate::tool_call_deadline(router_timeout),
            ui_base_url: None,
        }
    }

    /// Override the total per-`tools/call` deadline (default
    /// `crate::tool_call_deadline(router_timeout)`). Mainly for tests that
    /// need to observe a deadline-exceeded error without waiting out the
    /// full default (`router_timeout + RetryPolicy::default().total_cap`).
    pub fn with_tool_call_deadline(mut self, deadline: std::time::Duration) -> Self {
        self.tool_call_deadline = deadline;
        self
    }

    /// Set the base URL of the SignalDB UI (default: unset). When set, tool
    /// results that map to a UI view carry a `_links.ui` deep link.
    pub fn with_ui_base_url(mut self, ui_base_url: Option<String>) -> Self {
        self.ui_base_url = ui_base_url;
        self
    }

    /// Run one tool call under the session's concurrency bound: wait up to
    /// [`PERMIT_WAIT`] for a permit, then dispatch through the tool router.
    /// The permit is released when the call finishes, whether it succeeded or
    /// failed.
    async fn dispatch_tool(
        &self,
        request: rmcp::model::CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<rmcp::model::CallToolResponse, ErrorData> {
        let _permit = match tokio::time::timeout(PERMIT_WAIT, self.tool_permits.acquire()).await {
            Ok(Ok(permit)) => permit,
            Ok(Err(_closed)) => {
                return Err(ErrorData::internal_error(
                    "tool-call permits closed for this session",
                    None,
                ));
            }
            Err(_timeout) => return Err(concurrency_limit_error(self.max_concurrent_tool_calls)),
        };
        let tcc = rmcp::handler::server::tool::ToolCallContext::new(self, request, context);
        Self::cached_tool_router().call(tcc).await
    }

    /// [`Self::tool_router`], built once and reused. The `#[tool_router]`
    /// macro generates that method as a plain constructor, so calling it
    /// directly reallocates the whole ~60-entry route map on every
    /// `tools/call`, `tools/list`, and lookup; the router itself is
    /// immutable once built, so it is safe to cache for the process
    /// lifetime.
    fn cached_tool_router() -> &'static rmcp::handler::server::router::tool::ToolRouter<Self> {
        static ROUTER: std::sync::OnceLock<
            rmcp::handler::server::router::tool::ToolRouter<McpServer>,
        > = std::sync::OnceLock::new();
        ROUTER.get_or_init(Self::tool_router)
    }

    /// Build the per-request forwarding client, surfacing a construction
    /// failure as a clean MCP error instead of silently dropping the caller's
    /// credential headers.
    fn router_client(
        &self,
        parts: &Parts,
        dataset_override: Option<&str>,
    ) -> Result<signaldb_sdk::Client, ErrorData> {
        self.build_router_client(parts, None, dataset_override)
    }

    /// Build the per-request forwarding client for a tool whose `tenant`
    /// argument has already been validated against the credential's grant by
    /// `check_tenant_scope`. Adds an explicit `X-Tenant-ID: tenant` override
    /// only when the credential's grant spans more than one tenant
    /// (`CallerTenants` present, so the inbound request carries no tenant
    /// header at all); a single-tenant credential (API key or single-tenant
    /// OAuth) needs none — the router resolves it from the credential alone,
    /// or from the forwarded `X-Tenant-ID` for an API key, exactly as today.
    fn scoped_router_client(
        &self,
        parts: &Parts,
        tenant: &str,
        dataset_override: Option<&str>,
    ) -> Result<signaldb_sdk::Client, ErrorData> {
        let tenant_override = parts
            .extensions
            .get::<audit::CallerTenants>()
            .map(|_| tenant);
        self.build_router_client(parts, tenant_override, dataset_override)
    }

    /// Sends one `describe` document through the Query IR and returns the
    /// response, so every discovery tool answers from the same native surface.
    async fn describe(
        &self,
        parts: &Parts,
        tenant: &str,
        dataset: &str,
        (source, from, to): (&str, &str, &str),
        stage: serde_json::Value,
        tool: &str,
    ) -> Result<signaldb_sdk::types::QueryIrResponse, ErrorData> {
        let document = describe_document(source, from, to, stage);
        self.run_ir_document(parts, tenant, dataset, document, tool)
            .await
    }

    /// Submit one Query IR document for `tenant`/`dataset`, naming `tool` in
    /// any error.
    async fn run_ir_document(
        &self,
        parts: &Parts,
        tenant: &str,
        dataset: &str,
        document: serde_json::Value,
        tool: &str,
    ) -> Result<signaldb_sdk::types::QueryIrResponse, ErrorData> {
        let request: signaldb_sdk::types::QueryIrRequest = serde_json::from_value(document)
            .map_err(|e| ErrorData::internal_error(format!("failed to build query: {e}"), None))?;
        let client = self.scoped_router_client(parts, tenant, Some(dataset))?;
        let resp = client
            .query_ir()
            .body(request)
            .send()
            .await
            .map_err(|e| map_api_error_body(e, tool))?;
        Ok(resp.into_inner())
    }

    fn build_router_client(
        &self,
        parts: &Parts,
        tenant_override: Option<&str>,
        dataset_override: Option<&str>,
    ) -> Result<signaldb_sdk::Client, ErrorData> {
        sdk_client_for(
            parts,
            &self.router_base_url,
            tenant_override,
            dataset_override,
            self.router_timeout,
        )
        .map_err(|e| ErrorData::internal_error(format!("failed to build router client: {e}"), None))
    }

    #[tool(
        description = "Report the SignalDB MCP server identity and the authenticated tenant/dataset for this session. Use this to confirm connectivity and which tenant your credential resolves to. For a multi-tenant OAuth credential, reports every granted tenant instead of a single `tenant`/`dataset` pair — pass one of them as the `tenant` argument to other tools."
    )]
    async fn server_info(
        &self,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        // A multi-tenant OAuth credential has no single tenant to call
        // `whoami()` as (the router requires a selector; see D4) — the auth
        // middleware's own introspection already reported the full grant
        // set, stashed as `CallerTenants`, so report that directly instead
        // of an arbitrary one tenant.
        if let Some(grants) = parts.extensions.get::<audit::CallerTenants>() {
            let info = serde_json::json!({
                "server": "signaldb-mcp",
                "version": env!("CARGO_PKG_VERSION"),
                "tenants": grants.0,
            });
            return json_result(&info);
        }
        let identity = self
            .router_client(&parts, None)?
            .whoami()
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "server_info"))?
            .into_inner();
        let info = serde_json::json!({
            "server": "signaldb-mcp",
            "version": env!("CARGO_PKG_VERSION"),
            "tenant": identity.tenant.id,
            "dataset": identity.dataset,
        });
        json_result(&info)
    }

    #[tool(
        description = "Return everything needed to send data to and query this SignalDB deployment: public OTLP gRPC/HTTP endpoints, Prometheus remote-write, the query API base, required headers with your tenant and dataset filled in, the API-key scopes ingest needs, and ready-to-paste OTEL_EXPORTER_* env vars. A multi-tenant credential must pass `tenant` (one of its granted tenants); `dataset` is optional. Call this first when configuring or auto-instrumenting an application; then mint an ingest credential with `tenant_create_api_key` (scopes traces:write, logs:write, metrics:write, profiles:write) and substitute it for `<api-key>`.",
        annotations(read_only_hint = true)
    )]
    async fn connection_info(
        &self,
        Parameters(p): Parameters<ConnectionInfoParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        let client = match p.tenant.as_deref() {
            Some(tenant) => {
                check_tenant_scope(&parts, tenant)?;
                self.scoped_router_client(&parts, tenant, p.dataset.as_deref())?
            }
            // A multi-tenant credential has no default tenant to resolve
            // the response's headers against, and any one of its tenants
            // would be a wrong guess — ask for one instead of letting the
            // router reject the call.
            None if parts.extensions.get::<audit::CallerTenants>().is_some() => {
                return Err(ErrorData::invalid_params(
                    "`tenant` is required: this credential spans more than one tenant (see `server_info` for the granted tenants)",
                    None,
                ));
            }
            None => self.router_client(&parts, p.dataset.as_deref())?,
        };
        let resp = client
            .connection_info()
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "connection_info"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Search traces with TraceQL. Provide `query` as a TraceQL expression (e.g. `{ .service.name = \"api\" && status = error }`) and optionally `start`/`end` (unix seconds) and `limit`. Supported: one `{ ... }` spanset of `&&`-joined matchers using `=`, `!=`, `=~` or `!~` (regexes match the whole value) on `name`, `status`, `kind`, `span.<key>`, `resource.<key>` or `.<key>`. Not supported yet: `||`, `>`/`<`/`>=`/`<=`, `duration`, pipelines and aggregates; an unsupported query fails with an error naming the construct. Returns matching traces scoped to your tenant."
    )]
    async fn search_traces(
        &self,
        Parameters(p): Parameters<SearchTracesParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        let links = ui_links::as_link(ui_links::traces_search_url(
            self.ui_base_url.as_deref(),
            &p.tenant,
            &p.dataset,
            p.query.as_deref(),
            p.start.map(i64::from),
            p.end.map(i64::from),
        ));
        let mut req = client.search();
        if let Some(v) = p.query {
            req = req.q(v);
        }
        if let Some(v) = p.tags {
            req = req.tags(v);
        }
        if let Some(v) = p.start {
            req = req.start(v);
        }
        if let Some(v) = p.end {
            req = req.end(v);
        }
        if let Some(v) = p.limit {
            req = req.limit(v);
        }
        if let Some(v) = p.min_duration {
            req = req.min_duration(v);
        }
        if let Some(v) = p.max_duration {
            req = req.max_duration(v);
        }
        if let Some(v) = p.spss {
            req = req.spss(v);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| map_api_error_body(e, "search_traces"))?;
        json_result_ext(&resp.into_inner(), false, links)
    }

    #[tool(
        description = "Fetch a single trace by its ID, scoped to your tenant, over the native Query IR. Optional `start`/`end` (unix seconds) hints prune the scan; the range defaults to the last 30 days when omitted, since a trace opened by pasting its ID may be much older than a short default window. Each span carries its span kind. When the trace's actual root span hasn't been stored yet (still in flight, or lost), the root falls back to the earliest orphan span rather than reporting \"unknown\". Returns a not-found error when the trace does not exist."
    )]
    async fn get_trace(
        &self,
        Parameters(p): Parameters<GetTraceParams>,
        Extension(parts): Extension<Parts>,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        let links = ui_links::as_link(ui_links::trace_url(
            self.ui_base_url.as_deref(),
            &p.tenant,
            &p.dataset,
            &p.trace_id,
        ));
        let document = trace_view::trace_document(&p.trace_id, p.start, p.end);
        let request: signaldb_sdk::types::QueryIrRequest = serde_json::from_value(document)
            .map_err(|e| ErrorData::internal_error(format!("failed to build query: {e}"), None))?;
        let resp = client
            .query_ir()
            .body(request)
            .send()
            .await
            .map_err(|e| map_api_error_body(e, "get_trace"))?;
        // The waterfall app renders from `structuredContent`, which the host
        // forwards to the iframe without adding it to the model's context;
        // it is attached only for UI-capable clients so a plain client is
        // not sent the same trace twice.
        let trace =
            trace_view::trace_from_response(&p.trace_id, resp.into_inner()).ok_or_else(|| {
                ErrorData::resource_not_found("get_trace: not found".to_string(), None)
            })?;
        json_result_ext(&trace, client_supports_ui(&context), links)
    }

    #[tool(
        description = "Return the service dependency graph — nodes for each service (request rate, error rate, p95 duration) and external dependency, edges for the calls between them — built from the Query IR `graph` envelope. Optional `service` restricts to that service's neighbourhood, `depth` (1-3, default 1, requires `service`) how many hops out. `start`/`end` (unix seconds) default to the last hour. Returns the graph plus a short summary naming the busiest edges and the edges with the highest error rate; clients with the MCP Apps extension additionally get an interactive map, and the result carries a web UI link to the same map."
    )]
    async fn get_service_map(
        &self,
        Parameters(p): Parameters<GetServiceMapParams>,
        Extension(parts): Extension<Parts>,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        if p.depth.is_some() && p.service.is_none() {
            return Err(ErrorData::invalid_params(
                "`depth` requires `service`".to_string(),
                None,
            ));
        }
        if let Some(depth) = p.depth
            && !(1..=3).contains(&depth)
        {
            return Err(ErrorData::invalid_params(
                format!("`depth` must be between 1 and 3, got {depth}"),
                None,
            ));
        }
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        let links = ui_links::as_link(ui_links::service_map_url(
            self.ui_base_url.as_deref(),
            &p.tenant,
            &p.dataset,
            p.service.as_deref(),
        ));
        let document = service_map_document(p.service.as_deref(), p.depth, p.start, p.end);
        let request: signaldb_sdk::types::QueryIrRequest = serde_json::from_value(document)
            .map_err(|e| ErrorData::internal_error(format!("failed to build query: {e}"), None))?;
        let resp = client
            .query_ir()
            .body(request)
            .send()
            .await
            .map_err(|e| map_api_error_body(e, "get_service_map"))?;
        let graph = resp
            .into_inner()
            .graph
            .unwrap_or_else(|| signaldb_sdk::types::ServiceGraph {
                dropped_nodes: None,
                edges: Vec::new(),
                nodes: Vec::new(),
            });
        let summary = service_map_summary(&graph);
        let payload = serde_json::json!({ "graph": graph, "summary": summary });
        json_result_ext(&payload, client_supports_ui(&context), links)
    }

    #[tool(
        description = "List what is sending data into a dataset: one entry per `service.name` with its namespaces, versions, row count and first/last seen (unix nanoseconds), overall and per signal (traces, logs, metrics, profiles). `start`/`end` (unix seconds) default to the last 24 hours. Counts and times are exact for the returned `window` when `exact` is true; a signal that could not be read is listed under `errors` and makes `exact` false. Reads the data itself (one aggregate per signal), not statistics.",
        annotations(read_only_hint = true)
    )]
    async fn list_services(
        &self,
        Parameters(p): Parameters<ListServicesParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let (from, to) = range_bounds_ns(p.start, p.end, "now-24h");
        let mut answers =
            futures::future::join_all(services::SIGNALS.iter().map(|&(signal, time_field)| {
                let document = services::document(signal, time_field, &from, &to);
                let parts = &parts;
                let (tenant, dataset) = (&p.tenant, &p.dataset);
                async move {
                    let answer = self
                        .run_ir_document(parts, tenant, dataset, document, signal)
                        .await;
                    (signal, answer)
                }
            }))
            .await;
        // Nothing readable at all: one signal's error says why (usually
        // access), with its own classification.
        if answers.iter().all(|(_, answer)| answer.is_err())
            && let Some((_, Err(err))) = answers.pop()
        {
            return Err(err);
        }
        let answers = answers
            .into_iter()
            .map(|(signal, answer)| (signal, answer.map_err(|e| e.message.into_owned())))
            .collect();
        json_result(&services::merge(answers))
    }

    #[tool(
        description = "Return the grouped RED-metrics view — count, error count, p50/p95 duration, last-seen — the UI's traces-tab \"group by\" table shows, grouped along `group_by` dimensions (default `[\"span.name\"]`). `grain` selects `\"traces\"` (default, one row per trace) or `\"spans\"` (every matching span). `start`/`end` (unix seconds) default to the last hour. `limit` caps the number of groups returned (default and max 500). There is no free-text query filter yet: this tool covers the default no-filter case; for scoped filtering, or a custom aggregate, use `query_ir` directly."
    )]
    async fn search_trace_groups(
        &self,
        Parameters(p): Parameters<SearchTraceGroupsParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        if p.limit <= 0 {
            return Err(ErrorData::invalid_params(
                format!("`limit` must be positive, got {}", p.limit),
                None,
            ));
        }
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        let limit = p.limit.min(500);
        let links = ui_links::as_link(ui_links::trace_group_url(
            self.ui_base_url.as_deref(),
            &p.tenant,
            &p.dataset,
            &p.group_by,
        ));
        let document = trace_group_document(&p.group_by, p.grain, p.start, p.end, limit);
        let request: signaldb_sdk::types::QueryIrRequest = serde_json::from_value(document)
            .map_err(|e| ErrorData::internal_error(format!("failed to build query: {e}"), None))?;
        let resp = client
            .query_ir()
            .body(request)
            .send()
            .await
            .map_err(|e| map_api_error_body(e, "search_trace_groups"))?;
        let groups =
            trace_groups_from_response(resp.into_inner(), p.group_by.len(), limit as usize);
        json_result_ext(&groups, false, links)
    }

    #[tool(
        description = "Fetch a single profile's actual payload — its aggregated flamegraph (function names, per-level frame data, total/max-self sample values) — by `profile_id`, scoped to your tenant. Optional `start`/`end` (unix seconds) hints prune the scan; defaults to the last 30 days. Returns a not-found error when the profile does not exist."
    )]
    async fn get_profile(
        &self,
        Parameters(p): Parameters<GetProfileParams>,
        Extension(parts): Extension<Parts>,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        // The native Query IR's `flamegraph` envelope (profiles source only)
        // does the actual retrieval — this tool is a thin, single-ID wrapper
        // over the same `query_ir` path the generic tool exposes.
        let document = profile_flamegraph_document(&p.profile_id, p.start, p.end);
        let request: signaldb_sdk::types::QueryIrRequest = serde_json::from_value(document)
            .map_err(|e| ErrorData::internal_error(format!("failed to build query: {e}"), None))?;
        let resp = client
            .query_ir()
            .body(request)
            .send()
            .await
            .map_err(|e| map_api_error_body(e, "get_profile"))?;
        let flamegraph = flamegraph_or_not_found(resp.into_inner())?;
        // The flamegraph app renders from `structuredContent`, mirroring
        // `get_trace`'s waterfall.
        json_result_for_app(&flamegraph, client_supports_ui(&context))
    }

    #[tool(
        description = "Discover the profile types with data for your tenant (e.g. CPU, heap): the distinct `sample.type`/`sample.unit` pairs on the `profiles` source, read through the Query IR. Optional `from`/`until` narrow the window (unix seconds/milliseconds, or `now[-<N><s|m|h|d>]`; `from` defaults to the start of all history and `until` to now, like `/pyroscope/profile-types`). Use this to construct a `search_profiles` selector.",
        annotations(read_only_hint = true)
    )]
    async fn discover_profile_types(
        &self,
        Parameters(p): Parameters<DiscoverProfileTypesParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let document = serde_json::json!({
            "irVersion": 1,
            "from": "profiles",
            "range": pyroscope_range(
                Some(
                    p.from
                        .as_deref()
                        .filter(|v| !v.trim().is_empty())
                        .unwrap_or("0"),
                ),
                p.until.as_deref(),
                0,
                PyroscopeTime::Relative(0),
            )?,
            "result": "table",
            "pipeline": [{ "aggregate": {
                "by": ["sample.type", "sample.unit"],
                "aggs": [{ "fn": "count", "as": "profiles" }]
            } }]
        });
        let response = self
            .run_ir_document(
                &parts,
                &p.tenant,
                &p.dataset,
                document,
                "discover_profile_types",
            )
            .await?;
        json_result(&profile_types(&response))
    }

    #[tool(
        description = "Search profiles with a Pyroscope-style selector (e.g. `process_cpu:cpu:nanoseconds{service_name=\"checkout\"}`) and a time range (`from`/`until`: unix seconds/milliseconds or `now[-<N><s|m|h|d>]`; `until` defaults to now and `from` to one hour before `until`). The selector's second `:` segment (or a bare name) filters `sample.type`; the only supported label is `service_name`, with `=`, `!=`, `=~` or `!~` (regexes are fully anchored); any other label is rejected. Returns the aggregated flame graph (flamebearer encoding, plus `truncated` when more than 1,000 profiles matched and only the newest were aggregated) for your tenant, read through the Query IR `flamegraph` envelope.",
        annotations(read_only_hint = true)
    )]
    async fn search_profiles(
        &self,
        Parameters(p): Parameters<SearchProfilesParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let document = serde_json::json!({
            "irVersion": 1,
            "from": "profiles",
            "range": pyroscope_range(
                p.from.as_deref(),
                p.until.as_deref(),
                HOUR_SECS,
                PyroscopeTime::Relative(0),
            )?,
            "result": "flamegraph",
            "pipeline": profile_selector_where(&p.query)?
        });
        let response = self
            .run_ir_document(&parts, &p.tenant, &p.dataset, document, "search_profiles")
            .await?;
        json_result(&flamebearer(response.flamegraph, p.query, false))
    }

    #[tool(
        description = "Compare profiles between two time ranges with a shared Pyroscope-style selector (see `search_profiles`). `left_from`/`left_until` is the baseline (default two hours ago to one hour ago), `right_from`/`right_until` the comparison (default the last hour); a missing `*_from` defaults to one hour before its `*_until`. The two sides are not normalized for window length. Returns the differential flame graph (baseline vs comparison) for your tenant, read through the Query IR `flamegraph` envelope's `baseline`.",
        annotations(read_only_hint = true)
    )]
    async fn compare_profiles(
        &self,
        Parameters(p): Parameters<CompareProfilesParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let document = serde_json::json!({
            "irVersion": 13,
            "from": "profiles",
            "range": pyroscope_range(
                p.right_from.as_deref(),
                p.right_until.as_deref(),
                HOUR_SECS,
                PyroscopeTime::Relative(0),
            )?,
            "baseline": pyroscope_range(
                p.left_from.as_deref(),
                p.left_until.as_deref(),
                HOUR_SECS,
                PyroscopeTime::Relative(HOUR_SECS),
            )?,
            "result": "flamegraph",
            "pipeline": profile_selector_where(&p.query)?
        });
        let response = self
            .run_ir_document(&parts, &p.tenant, &p.dataset, document, "compare_profiles")
            .await?;
        json_result(&flamebearer(response.flamegraph, p.query, true))
    }

    #[tool(
        description = "List the profiles correlated with a hex trace ID (`trace.id` on the `profiles` source, last 30 days, newest first, at most 1,000), scoped to your tenant.",
        annotations(read_only_hint = true)
    )]
    async fn profiles_for_trace(
        &self,
        Parameters(p): Parameters<ProfilesForTraceParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        if p.trace_id.is_empty() || !p.trace_id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(ErrorData::invalid_params(
                format!("trace_id `{}` is not a hex trace id", p.trace_id),
                None,
            ));
        }
        let document = serde_json::json!({
            "irVersion": 1,
            "from": "profiles",
            "range": { "from": "now-30d", "to": "now" },
            "result": "rows",
            "fields": PROFILE_SUMMARY_FIELDS,
            "pipeline": [
                { "where": { "field": "trace.id", "op": "eq", "value": p.trace_id.to_ascii_lowercase() } },
                { "order": [{ "of": "timestamp", "dir": "desc" }] },
                { "limit": PROFILES_FOR_TRACE_LIMIT }
            ]
        });
        let response = self
            .run_ir_document(
                &parts,
                &p.tenant,
                &p.dataset,
                document,
                "profiles_for_trace",
            )
            .await?;
        json_result(&profile_summaries(&response))
    }

    #[tool(
        description = "Fetch a source-code snippet around a stack-frame location — file `path` and 1-based `line` — through the tenant's linked GitHub App installation(s), for rendering alongside a trace span or profile frame. `repository` may be omitted to probe every repository covered by the tenant's linked installations by path alone; `ref` may be omitted to read the repository's default branch. Always succeeds for a well-formed request: `status: \"unavailable\"` with a `reason` (e.g. `not_configured`, `no_installation`, `not_found`) is a normal answer, not an error — render the frame without a source panel rather than treat it as a failure.",
        annotations(read_only_hint = true)
    )]
    async fn get_source_context(
        &self,
        Parameters(p): Parameters<GetSourceContextParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, None)?;
        let resp = client
            .source_context()
            .tenant_id(&p.tenant)
            .body(signaldb_sdk::types::SourceContextRequest {
                repository: p.repository,
                ref_: p.git_ref,
                path: p.path,
                line: p.line as i32,
                context_lines: p.context_lines.map(|v| v as i32),
            })
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "get_source_context"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Discover queryable attributes for your tenant, through the Query IR `describe` stage. Call with no arguments to list the trace fields; pass `tag` to list the known values for that field. Pass `signal: \"logs\"`, `signal: \"metrics\"`, or `signal: \"profiles\"` to describe that source instead. With `signal: \"traces\"`, pass `scope: \"resource\"|\"span\"|\"intrinsic\"` to narrow to one attribute level (with `tag`, the level-qualified field `resource.<tag>` / `span.<tag>`; `intrinsic` cannot be combined with `tag`). A scope lists only typed keys at that level: untyped keys (no attribute level) and scope-level attributes are never listed, `limit` counts the scoped fields, and a qualified tag can land on an intrinsic such as `span.kind`. Listing fields reads no signal data. Values come from a declared set or maintained statistics; a field nothing covers returns no values plus a `hint`. Statistics are built from one compacted partition, so they can miss values: `cost.analyzed` says what they were built from and `cost.partial: true` means they do not span the requested range (cardinalities are then lower bounds). Pass `sample: true` to read the range instead, bounded by `from`/`to`/`limit`; only a declared value set skips the read. Names are logical dotted OTel names and the response is the `describe` result (`discover_fields` / `discover_field_values` with a signal-selected source). Use this to construct valid `query_ir` documents.",
        annotations(read_only_hint = true)
    )]
    async fn discover_attributes(
        &self,
        Parameters(p): Parameters<DiscoverAttributesParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        if p.scope.is_some() && !matches!(p.signal, Signal::Traces) {
            return Err(ErrorData::invalid_params(
                "discover_attributes: `scope` is only valid with signal: \"traces\"".to_string(),
                None,
            ));
        }
        if p.tag.as_deref().is_some_and(|t| t.trim().is_empty()) {
            return Err(ErrorData::invalid_params(
                "discover_attributes: `tag` must name a field".to_string(),
                None,
            ));
        }
        let field = match (p.tag.as_deref(), p.scope) {
            (Some(tag), Some(scope)) => Some(scope.qualify(tag).ok_or_else(|| {
                ErrorData::invalid_params(
                    "discover_attributes: `scope: \"intrinsic\"` cannot be combined with `tag`"
                        .to_string(),
                    None,
                )
            })?),
            (Some(tag), None) => Some(tag.to_string()),
            (None, _) => None,
        };
        let scoped_listing = p.scope.is_some() && p.tag.is_none();
        let stage_limit = if scoped_listing { None } else { p.limit };
        let stage = describe_stage(field.as_deref(), stage_limit, p.sample);
        let range = (p.signal.source(), p.from.as_str(), p.to.as_str());
        let mut response = self
            .describe(
                &parts,
                &p.tenant,
                &p.dataset,
                range,
                stage,
                "discover_attributes",
            )
            .await?;
        if let (Some(scope), None) = (p.scope, &p.tag) {
            retain_scope(&mut response, scope, p.limit);
        }
        json_result(&response)
    }

    #[tool(
        description = "Discover metric names for your tenant: the values of the `metric.name` field on the `metrics` source, through the Query IR `describe` stage. No declared set or maintained statistic covers metric names, so this samples stored metric data in the range (`from`/`to`, default the last hour; bounded by `limit`) and lists the names that have points in it. Names are often OTel dotted form (e.g. `signaldb.wal.entries_pending`); `query_metrics` accepts these bare, or written as `{\"a.b.c\"}` / `{__name__=\"a.b.c\"}`. Use this to construct valid `query_metrics` queries.",
        annotations(read_only_hint = true)
    )]
    async fn discover_metrics(
        &self,
        Parameters(p): Parameters<DiscoverMetricsParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let stage = describe_stage(Some("metric.name"), p.limit, true);
        let range = ("metrics", p.from.as_str(), p.to.as_str());
        let response = self
            .describe(
                &parts,
                &p.tenant,
                &p.dataset,
                range,
                stage,
                "discover_metrics",
            )
            .await?;
        json_result(&response)
    }

    #[tool(
        description = "Query metrics with PromQL. Provide `query` as a PromQL expression (e.g. `rate(http_requests_total[5m])`) and optionally `time` (unix seconds or RFC3339) for an instant query. Provide `start`/`end` (and optionally `step`) instead of `time` for a range query. A metric name in OTel dotted form (e.g. `signaldb.wal.entries_pending`) may be used bare, or written as `{\"signaldb.wal.entries_pending\"}` or `{__name__=\"signaldb.wal.entries_pending\"}`. Returns the native Prometheus result scoped to your tenant.",
        annotations(read_only_hint = true)
    )]
    async fn query_metrics(
        &self,
        Parameters(p): Parameters<QueryMetricsParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        if p.start.is_some() || p.end.is_some() {
            let mut req = client.promql_query_range().query(p.query);
            if let Some(v) = p.start {
                req = req.start(v);
            }
            if let Some(v) = p.end {
                req = req.end(v);
            }
            if let Some(v) = p.step {
                req = req.step(v);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| map_sdk_err(e, "query_metrics"))?;
            json_result(&resp.into_inner())
        } else {
            let mut req = client.promql_query().query(p.query);
            if let Some(v) = p.time {
                req = req.time(v);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| map_sdk_err(e, "query_metrics"))?;
            json_result(&resp.into_inner())
        }
    }

    #[tool(
        description = "Search logs with LogQL. Provide `query` as a LogQL expression (e.g. `{service_name=\"api\"} |= \"error\"`) and optionally `limit` and `direction` (`forward`/`backward`) for an instant query. Provide `start`/`end` (and optionally `step`) for a range query. Returns the native Loki result scoped to your tenant.",
        annotations(read_only_hint = true)
    )]
    async fn search_logs(
        &self,
        Parameters(p): Parameters<SearchLogsParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        let links = ui_links::as_link(ui_links::logs_search_url(
            self.ui_base_url.as_deref(),
            &p.tenant,
            &p.dataset,
            Some(p.query.as_str()),
        ));
        if p.start.is_some() || p.end.is_some() {
            let mut req = client.logql_query_range().query(p.query);
            if let Some(v) = p.limit {
                req = req.limit(v);
            }
            if let Some(v) = p.direction {
                req = req.direction(v);
            }
            if let Some(v) = p.start {
                req = req.start(v);
            }
            if let Some(v) = p.end {
                req = req.end(v);
            }
            if let Some(v) = p.step {
                req = req.step(v);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| map_sdk_err(e, "search_logs"))?;
            json_result_ext(&resp.into_inner(), false, links)
        } else {
            let mut req = client.logql_query().query(p.query);
            if let Some(v) = p.limit {
                req = req.limit(v);
            }
            if let Some(v) = p.direction {
                req = req.direction(v);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| map_sdk_err(e, "search_logs"))?;
            json_result_ext(&resp.into_inner(), false, links)
        }
    }

    #[tool(
        description = "List the queryable fields of a signal source, as logical dotted OTel names with their canonical type. Answered from the declared schema, the type authority's committed attribute types and maintained statistics — it reads no signal data — so call it freely before building a `query_ir` document. An attribute's type is the type authority's canonical type, the one a predicate on it is coerced to. Each field carries `origin` (declared/authority/registry/observed), and where statistics exist, `coverage` (the fraction of records carrying it) and an approximate `cardinality`. The response's `cost.as_of` says how recent those statistics are; `cost.window_scoped: false` means the range did not narrow the answer. Statistics are built from one compacted partition: `cost.analyzed` names its rows and time span, and `cost.partial: true` means it does not span the requested range, so fields seen only elsewhere can be missing and every `cardinality` is a lower bound (`at_least: true`).",
        annotations(read_only_hint = true)
    )]
    async fn discover_fields(
        &self,
        Parameters(p): Parameters<DiscoverFieldsParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let stage = describe_stage(None, p.limit, false);
        let range = (p.source.as_str(), p.from.as_str(), p.to.as_str());
        let response = self
            .describe(
                &parts,
                &p.tenant,
                &p.dataset,
                range,
                stage,
                "discover_fields",
            )
            .await?;
        json_result(&response)
    }

    #[tool(
        description = "Suggest values for one logical field. A declared value set (a registry enumeration, or span kind / status code) is returned exactly and reads no data. Otherwise, without `sample`, the answer comes from maintained statistics: a sketch built from one compacted partition, with `cost.analyzed` saying which rows and time span it saw and `cost.partial: true` when that does not span the requested range — treat such a list as incomplete. When nothing covers the field the result has no values, `cost.mode: \"none\"`, and a `hint` naming the query that would compute the answer. Pass `sample: true` to run that query instead of using statistics: it reads data bounded by the range and limit and reports `cost.mode: \"sampled_scan\"`.",
        annotations(read_only_hint = true)
    )]
    async fn discover_field_values(
        &self,
        Parameters(p): Parameters<DiscoverFieldValuesParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        if p.field.trim().is_empty() {
            return Err(ErrorData::invalid_params(
                "discover_field_values: `field` must name a logical field".to_string(),
                None,
            ));
        }
        let stage = describe_stage(Some(&p.field), p.limit, p.sample);
        let range = (p.source.as_str(), p.from.as_str(), p.to.as_str());
        let response = self
            .describe(
                &parts,
                &p.tenant,
                &p.dataset,
                range,
                stage,
                "discover_field_values",
            )
            .await?;
        json_result(&response)
    }

    #[tool(
        description = "List the signal sources available to your tenant (`logs`, `traces`, `profiles`, `metrics`, `exemplars`) with whether each is queryable. Use it to pick a valid `from` for a `query_ir` document or a `discover_fields` call.",
        annotations(read_only_hint = true)
    )]
    async fn discover_sources(
        &self,
        Parameters(p): Parameters<DiscoverSourcesParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        let resp = client
            .query_sources()
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "discover_sources"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Discover the tenant(s) and datasets your credential can access, as a nested Markdown list: each tenant (marking the session's current default dataset, for a single-tenant credential), then its datasets, with each dataset's provisioned signal-table count. For a multi-tenant OAuth credential this lists every granted tenant, each with its own datasets. Call this before passing an explicit `dataset` argument to another tool, or a `tenant` argument to confirm your assumption.",
        annotations(read_only_hint = true)
    )]
    async fn discover_datasets(
        &self,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        // A multi-tenant OAuth credential has no single tenant `whoami()`
        // could resolve without a selector (D4) — fan out `list_tenant_tables`
        // once per granted tenant instead, each with its own tenant override
        // and its own `dataset_ids` restriction (never a shared/merged one).
        if let Some(grants) = parts.extensions.get::<audit::CallerTenants>().cloned() {
            // Each tenant is fetched independently and a failure on one
            // (e.g. a granted tenant deleted since consent, D3) renders as
            // its own "unavailable" line rather than aborting the whole
            // listing — an agent must still learn about the tenants that
            // still work, not lose them because one entry in the grant
            // went stale.
            let fetches = grants.0.iter().map(|grant| {
                let client = self.scoped_router_client(&parts, &grant.tenant_id, None);
                async move {
                    let result: Result<_, ErrorData> = async {
                        Ok(client?
                            .list_tenant_tables()
                            .tenant_id(&grant.tenant_id)
                            .send()
                            .await
                            .map_err(|e| map_sdk_err(e, "discover_datasets"))?
                            .into_inner())
                    }
                    .await;
                    match result {
                        Ok(tables) => tenant_datasets_markdown(
                            &grant.tenant_id,
                            &grant.tenant_id,
                            None,
                            grant.dataset_ids.as_deref(),
                            &tables.datasets,
                        ),
                        Err(err) => format!(
                            "- Tenant: **{}** (`{}`)\n  - (unavailable: {})\n",
                            grant.tenant_id, grant.tenant_id, err.message
                        ),
                    }
                }
            });
            let markdown: String = futures::future::join_all(fetches).await.concat();
            return Ok(capped_text_result(markdown));
        }

        let client = self.router_client(&parts, None)?;
        // The tenant id is already known from the auth middleware's own
        // `whoami()` call (stashed as `audit::CallerTenant`), so this
        // handler's `whoami()` — needed only for display fields
        // (`tenant.name`, the current default dataset) — can run alongside
        // `list_tenant_tables()` instead of gating it.
        let (identity, tables) = match parts.extensions.get::<audit::CallerTenant>() {
            Some(caller_tenant) => {
                let tenant_id = caller_tenant.0.clone();
                let (whoami, tables) = tokio::join!(
                    client.whoami().send(),
                    client.list_tenant_tables().tenant_id(&tenant_id).send()
                );
                (
                    whoami
                        .map_err(|e| map_sdk_err(e, "discover_datasets"))?
                        .into_inner(),
                    tables
                        .map_err(|e| map_sdk_err(e, "discover_datasets"))?
                        .into_inner(),
                )
            }
            None => {
                let identity = client
                    .whoami()
                    .send()
                    .await
                    .map_err(|e| map_sdk_err(e, "discover_datasets"))?
                    .into_inner();
                let tables = client
                    .list_tenant_tables()
                    .tenant_id(&identity.tenant.id)
                    .send()
                    .await
                    .map_err(|e| map_sdk_err(e, "discover_datasets"))?
                    .into_inner();
                (identity, tables)
            }
        };

        let markdown = tenant_datasets_markdown(
            &identity.tenant.name,
            &identity.tenant.id,
            Some(&identity.dataset),
            identity.dataset_ids.as_deref(),
            &tables.datasets,
        );
        Ok(capped_text_result(markdown))
    }

    #[tool(
        description = "Execute a native Query IR document (the structured, versioned query surface). Provide `query` as the IR JSON object. Returns the enveloped result scoped to your tenant. Reach for this over search_traces/search_logs/query_metrics when you need a pipeline stage those dialects can't express (topk/bottomk, extract, a multi-stage aggregate with step, or — at `irVersion` 8 — a `correlate` stage joining each span to its parent so you can group by caller and callee service) or you're building from discover_sources/discover_fields/discover_field_values. A large `rows`/`trace` result can be paged (`irVersion` 14): pass `page_size`, then call again with the same `query` and `cursor` set to the response's `page.next_cursor` until it is absent. To follow new rows (`irVersion` 15, `range.to: \"now\"`), pass `tail: {}`, then `tail: {\"cursor\": <tail.cursor>}` on each later call: one call per invocation, returning only what arrived since; the smallest complete document is `{\"irVersion\": 9, \"from\": \"traces\", \"range\": {\"from\": \"now-1h\", \"to\": \"now\"}, \"result\": \"table\", \"pipeline\": [{\"aggregate\": {\"by\": [\"service.name\"], \"aggs\": [{\"fn\": \"count\", \"as\": \"spans\"}, {\"fn\": \"count_distinct\", \"of\": \"trace.id\", \"as\": \"traces\"}]}}]}` (irVersion, from, range and result are required). `get_skill(\"query-ir\")` indexes the reference; read one section with `get_skill(\"query-ir/<section>\")`, e.g. `query-ir/aggregate`, and a validation error names the section to read."
    )]
    async fn query_ir(
        &self,
        Parameters(p): Parameters<QueryIrParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let request = p.request()?;
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        let resp = client
            .query_ir()
            .body(request)
            .send()
            .await
            .map_err(|e| with_query_ir_section_hint(map_api_error_body(e, "query_ir")))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "List the longer-form guidance documents (\"skills\") this server exposes beyond the tool descriptions, e.g. the full Query IR reference. Each entry names the document `get_skill` reads. Also served as `skill://index.json`.",
        annotations(read_only_hint = true)
    )]
    async fn list_skills(&self) -> Result<CallToolResult, ErrorData> {
        json_result(&docs::skill_summaries())
    }

    #[tool(
        description = "Read one guidance document by name (see `list_skills`), e.g. \"query-ir\" (the Query IR index) or one of its sections such as \"query-ir/aggregate\". Also served as the `skill://<name>/SKILL.md` resource.",
        annotations(read_only_hint = true)
    )]
    async fn get_skill(
        &self,
        Parameters(p): Parameters<GetSkillParams>,
    ) -> Result<CallToolResult, ErrorData> {
        match docs::skill_text(&p.name) {
            Some(text) => Ok(CallToolResult::success(vec![ContentBlock::text(text)])),
            None => Err(ErrorData::invalid_params(
                format!(
                    "unknown skill `{}`; known skills: {}",
                    p.name,
                    docs::skill_names().join(", ")
                ),
                None,
            )),
        }
    }

    #[tool(
        description = "Trigger a compaction pass now (operational control). Requires administrative credentials. Returns the run summary."
    )]
    async fn compact_run(
        &self,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        let client = self.router_client(&parts, None)?;
        let resp = client
            .ops_compact()
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "compact_run"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Show active compaction leases and metrics (operational control). Requires administrative credentials."
    )]
    async fn compact_status(
        &self,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        let client = self.router_client(&parts, None)?;
        let resp = client
            .ops_compact_status()
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "compact_status"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Plan compaction candidates without executing (read-only preview; operational control). Requires administrative credentials."
    )]
    async fn compact_dry_run(
        &self,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        let client = self.router_client(&parts, None)?;
        let resp = client
            .ops_compact_dry_run()
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "compact_dry_run"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "List a tenant's API keys with their scopes and dataset restriction (admin API; requires administrative credentials). Raw secrets are never returned.",
        annotations(read_only_hint = true)
    )]
    async fn list_api_keys(
        &self,
        Extension(parts): Extension<Parts>,
        Parameters(p): Parameters<ListApiKeysParams>,
    ) -> Result<CallToolResult, ErrorData> {
        let client = self.router_client(&parts, None)?;
        let resp = client
            .list_api_keys()
            .tenant_id(&p.tenant_id)
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "list_api_keys"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Create an API key for a tenant carrying exactly the given `scopes` (required, at least one; e.g. traces:write, schema:read, processors:read), optionally restricted to a set of datasets via `dataset_ids`, and optionally restricted to a set of browser origins for CORS on ingest requests via `allowed_origins` (admin API; requires administrative credentials). The raw secret is returned once."
    )]
    async fn create_api_key(
        &self,
        Extension(parts): Extension<Parts>,
        Parameters(p): Parameters<CreateApiKeyParams>,
    ) -> Result<CallToolResult, ErrorData> {
        require_nonempty_scopes(&p.scopes)?;
        let client = self.router_client(&parts, None)?;
        let resp = client
            .create_api_key()
            .tenant_id(&p.tenant_id)
            .body(signaldb_sdk::types::ManageCreateApiKeyRequest {
                name: p.name,
                scopes: p.scopes,
                dataset_ids: p.dataset_ids,
                allowed_origins: p.allowed_origins,
            })
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "create_api_key"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Update the scopes, dataset restriction, and/or allowed-origins restriction of a live API key without rotating its secret (admin API; requires administrative credentials). `dataset_ids` replaces the dataset restriction (non-empty, or omit to leave it unchanged); `clear_dataset_restriction: true` removes it back to unrestricted and must not be combined with a non-empty `dataset_ids`. `allowed_origins` replaces the browser-origin (CORS) restriction the same way; `clear_allowed_origins: true` removes it and must not be combined with a non-empty `allowed_origins`. Revoked keys cannot be updated; the change applies to the key's next request."
    )]
    async fn update_api_key_scopes(
        &self,
        Extension(parts): Extension<Parts>,
        Parameters(p): Parameters<UpdateApiKeyScopesParams>,
    ) -> Result<CallToolResult, ErrorData> {
        require_no_contradictory_dataset_update(&p.dataset_ids, p.clear_dataset_restriction)?;
        require_no_contradictory_origin_update(&p.allowed_origins, p.clear_allowed_origins)?;
        require_any_update(
            &p.scopes,
            &p.dataset_ids,
            p.clear_dataset_restriction,
            &p.allowed_origins,
            p.clear_allowed_origins,
        )?;
        let client = self.router_client(&parts, None)?;
        let resp = client
            .update_api_key()
            .tenant_id(&p.tenant_id)
            .key_id(&p.key_id)
            .body(signaldb_sdk::types::ManageUpdateApiKeyRequest {
                scopes: p.scopes,
                dataset_ids: p.dataset_ids,
                clear_dataset_restriction: Some(p.clear_dataset_restriction),
                allowed_origins: p.allowed_origins,
                clear_allowed_origins: Some(p.clear_allowed_origins),
            })
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "update_api_key_scopes"))?;
        json_result(&resp.into_inner())
    }

    // ---- Platform-admin tools (admin API; requires the administrative
    // credential). Read-only tools carry `read_only_hint`; `delete_tenant`,
    // `delete_dataset`, and `revoke_api_key` are destructive and require
    // `confirm` to equal the identifier being destroyed (design D2). ----

    #[tool(
        description = "List every configured tenant (admin API; requires the administrative credential).",
        annotations(read_only_hint = true)
    )]
    async fn list_tenants(
        &self,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        let client = self.router_client(&parts, None)?;
        let resp = client
            .list_tenants()
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "list_tenants"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Get one tenant's details by ID (admin API; requires the administrative credential).",
        annotations(read_only_hint = true)
    )]
    async fn get_tenant(
        &self,
        Parameters(p): Parameters<TenantIdParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        let client = self.router_client(&parts, None)?;
        let resp = client
            .get_tenant()
            .tenant_id(&p.tenant_id)
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "get_tenant"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Create a new tenant (admin API; requires the administrative credential). `id` must be unique."
    )]
    async fn create_tenant(
        &self,
        Parameters(p): Parameters<CreateTenantParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        let client = self.router_client(&parts, None)?;
        let resp = client
            .create_tenant()
            .body(signaldb_sdk::types::CreateTenantRequest {
                id: p.id,
                name: p.name,
                default_dataset: p.default_dataset,
            })
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "create_tenant"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Update a tenant's name and/or default dataset (admin API; requires the administrative credential). Absent fields are left unchanged."
    )]
    async fn update_tenant(
        &self,
        Parameters(p): Parameters<UpdateTenantParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        let client = self.router_client(&parts, None)?;
        let resp = client
            .update_tenant()
            .tenant_id(&p.tenant_id)
            .body(signaldb_sdk::types::UpdateTenantRequest {
                name: p.name,
                default_dataset: p.default_dataset,
            })
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "update_tenant"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Delete a tenant and everything under it (admin API; requires the administrative credential). Requires `confirm` equal to `tenant_id`.",
        annotations(destructive_hint = true, read_only_hint = false)
    )]
    async fn delete_tenant(
        &self,
        Parameters(p): Parameters<DeleteTenantParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        require_confirm(&p.confirm, &p.tenant_id, "tenant_id")?;
        let client = self.router_client(&parts, None)?;
        client
            .delete_tenant()
            .tenant_id(&p.tenant_id)
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "delete_tenant"))?;
        json_result(&serde_json::json!({ "deleted": true, "tenant_id": p.tenant_id }))
    }

    #[tool(
        description = "List human users visible to the caller: every user for an instance admin or the admin key, otherwise just the caller's own user record.",
        annotations(read_only_hint = true)
    )]
    async fn list_users(
        &self,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        let client = self.router_client(&parts, None)?;
        let resp = client
            .list_users()
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "list_users"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Create a human user and grant an initial tenant membership (admin API; requires the administrative credential). Password must be at least 12 characters."
    )]
    async fn create_user(
        &self,
        Parameters(p): Parameters<CreateUserParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        if p.password.len() < 12 {
            return Err(ErrorData::invalid_params(
                "password must be at least 12 characters",
                None,
            ));
        }
        let client = self.router_client(&parts, None)?;
        let resp = client
            .create_user()
            .body(signaldb_sdk::types::CreateUserRequest {
                email: p.email,
                display_name: p.display_name,
                tenant: p.tenant,
                role: p.role,
                instance_admin: p.instance_admin,
                password: p.password,
            })
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "create_user"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "List a tenant's datasets (admin API; requires the administrative credential).",
        annotations(read_only_hint = true)
    )]
    async fn list_datasets(
        &self,
        Parameters(p): Parameters<ListDatasetsParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        let client = self.router_client(&parts, None)?;
        let resp = client
            .list_datasets()
            .tenant_id(&p.tenant_id)
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "list_datasets"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Create a dataset for a tenant (admin API; requires the administrative credential)."
    )]
    async fn create_dataset(
        &self,
        Parameters(p): Parameters<CreateDatasetParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        let client = self.router_client(&parts, None)?;
        let resp = client
            .create_dataset()
            .tenant_id(&p.tenant_id)
            .body(signaldb_sdk::types::ManageCreateDatasetRequest { name: p.name })
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "create_dataset"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Delete a tenant's dataset by name (admin API; requires the administrative credential). Requires `confirm` equal to `dataset_name`.",
        annotations(destructive_hint = true, read_only_hint = false)
    )]
    async fn delete_dataset(
        &self,
        Parameters(p): Parameters<DeleteDatasetParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        require_confirm(&p.confirm, &p.dataset_name, "dataset_name")?;
        let client = self.router_client(&parts, None)?;
        client
            .delete_dataset()
            .tenant_id(&p.tenant_id)
            .dataset_name(&p.dataset_name)
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "delete_dataset"))?;
        json_result(&serde_json::json!({ "deleted": true, "dataset_name": p.dataset_name }))
    }

    #[tool(
        description = "Revoke a tenant's API key by ID (admin API; requires the administrative credential). Requires `confirm` equal to `key_id`.",
        annotations(destructive_hint = true, read_only_hint = false)
    )]
    async fn revoke_api_key(
        &self,
        Parameters(p): Parameters<RevokeApiKeyParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        require_confirm(&p.confirm, &p.key_id, "key_id")?;
        let client = self.router_client(&parts, None)?;
        client
            .revoke_api_key()
            .tenant_id(&p.tenant_id)
            .key_id(&p.key_id)
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "revoke_api_key"))?;
        json_result(&serde_json::json!({ "revoked": true, "key_id": p.key_id }))
    }

    // ---- Tenant self-management tools (management API; act as the caller's
    // own identity within its tenant — `tenant_id` must match the
    // authenticated tenant).
    //
    // Every tool in this block wraps an endpoint gated by
    // `authorize_tenant` (or the same rule for `tenant_get_schema`): the
    // router accepts a human principal (browser session or OAuth token)
    // with the tenant-admin role or instance-admin flag, or an API key that
    // explicitly carries `tenant:manage`. An ingest-only or legacy unscoped
    // key gets a clean access-denied error, per the `mcp-tool-surface`
    // spec's "Unauthorized management call is denied cleanly" scenario. ----

    #[tool(
        description = "List the caller's own tenant's datasets (requires tenant admin, `tenant:manage`, or a matching `dataset:manage:<name>` grant).",
        annotations(read_only_hint = true)
    )]
    async fn tenant_list_datasets(
        &self,
        Parameters(p): Parameters<TenantOnlyParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant_id)?;
        let client = self.scoped_router_client(&parts, &p.tenant_id, None)?;
        let resp = client
            .list_datasets()
            .tenant_id(&p.tenant_id)
            .send()
            .await
            .map_err(|e| map_manage_err(e, "tenant_list_datasets"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Create a dataset for the caller's own tenant (requires tenant admin, `tenant:manage`, or a matching `dataset:manage:<name>` grant)."
    )]
    async fn tenant_create_dataset(
        &self,
        Parameters(p): Parameters<CreateDatasetParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant_id)?;
        let client = self.scoped_router_client(&parts, &p.tenant_id, None)?;
        let resp = client
            .create_dataset()
            .tenant_id(&p.tenant_id)
            .body(signaldb_sdk::types::ManageCreateDatasetRequest { name: p.name })
            .send()
            .await
            .map_err(|e| map_manage_err(e, "tenant_create_dataset"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Delete a dataset from the caller's own tenant, by name (requires tenant admin, `tenant:manage`, or a matching `dataset:manage:<name>` grant). Requires `confirm` equal to `dataset_name`.",
        annotations(destructive_hint = true, read_only_hint = false)
    )]
    async fn tenant_delete_dataset(
        &self,
        Parameters(p): Parameters<TenantDeleteDatasetParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant_id)?;
        require_confirm(&p.confirm, &p.dataset_name, "dataset_name")?;
        let client = self.scoped_router_client(&parts, &p.tenant_id, None)?;
        client
            .delete_dataset()
            .tenant_id(&p.tenant_id)
            .dataset_name(&p.dataset_name)
            .send()
            .await
            .map_err(|e| map_manage_err(e, "tenant_delete_dataset"))?;
        json_result(&serde_json::json!({ "deleted": true, "dataset_name": p.dataset_name }))
    }

    #[tool(
        description = "List the caller's own tenant's API keys with their scopes (management API; tenant-admin session or an API key carrying `tenant:manage`). Raw secrets are never returned.",
        annotations(read_only_hint = true)
    )]
    async fn tenant_list_api_keys(
        &self,
        Parameters(p): Parameters<TenantOnlyParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant_id)?;
        let client = self.scoped_router_client(&parts, &p.tenant_id, None)?;
        let resp = client
            .list_api_keys()
            .tenant_id(&p.tenant_id)
            .send()
            .await
            .map_err(|e| map_manage_err(e, "tenant_list_api_keys"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Create an API key for the caller's own tenant, carrying exactly the given `scopes` (required, at least one), optionally restricted to a set of datasets via `dataset_ids`, and optionally restricted to a set of browser origins for CORS on ingest requests via `allowed_origins` (management API; tenant-admin session or an API key carrying `tenant:manage`). The raw secret is returned once."
    )]
    async fn tenant_create_api_key(
        &self,
        Parameters(p): Parameters<TenantCreateApiKeyParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant_id)?;
        require_nonempty_scopes(&p.scopes)?;
        let client = self.scoped_router_client(&parts, &p.tenant_id, None)?;
        let resp = client
            .create_api_key()
            .tenant_id(&p.tenant_id)
            .body(signaldb_sdk::types::ManageCreateApiKeyRequest {
                name: p.name,
                scopes: p.scopes,
                dataset_ids: p.dataset_ids,
                allowed_origins: p.allowed_origins,
            })
            .send()
            .await
            .map_err(|e| map_manage_err(e, "tenant_create_api_key"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Revoke one of the caller's own tenant's API keys (management API; tenant-admin session or an API key carrying `tenant:manage`). Requires `confirm` equal to `key_id`.",
        annotations(destructive_hint = true, read_only_hint = false)
    )]
    async fn tenant_revoke_api_key(
        &self,
        Parameters(p): Parameters<TenantRevokeApiKeyParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant_id)?;
        require_confirm(&p.confirm, &p.key_id, "key_id")?;
        let client = self.scoped_router_client(&parts, &p.tenant_id, None)?;
        client
            .revoke_api_key()
            .tenant_id(&p.tenant_id)
            .key_id(&p.key_id)
            .send()
            .await
            .map_err(|e| map_manage_err(e, "tenant_revoke_api_key"))?;
        json_result(&serde_json::json!({ "revoked": true, "key_id": p.key_id }))
    }

    #[tool(
        description = "Update the scopes, dataset restriction, and/or allowed-origins restriction of one of the caller's own tenant's API keys, without rotating its secret (management API; tenant-admin session or an API key carrying `tenant:manage`). `dataset_ids` replaces the dataset restriction (non-empty, or omit to leave it unchanged); `clear_dataset_restriction: true` removes it back to unrestricted and must not be combined with a non-empty `dataset_ids`. `allowed_origins` replaces the browser-origin (CORS) restriction the same way; `clear_allowed_origins: true` removes it and must not be combined with a non-empty `allowed_origins`."
    )]
    async fn tenant_update_api_key(
        &self,
        Parameters(p): Parameters<TenantUpdateApiKeyParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant_id)?;
        require_no_contradictory_dataset_update(&p.dataset_ids, p.clear_dataset_restriction)?;
        require_no_contradictory_origin_update(&p.allowed_origins, p.clear_allowed_origins)?;
        require_any_update(
            &p.scopes,
            &p.dataset_ids,
            p.clear_dataset_restriction,
            &p.allowed_origins,
            p.clear_allowed_origins,
        )?;
        let client = self.scoped_router_client(&parts, &p.tenant_id, None)?;
        let resp = client
            .update_api_key()
            .tenant_id(&p.tenant_id)
            .key_id(&p.key_id)
            .body(signaldb_sdk::types::ManageUpdateApiKeyRequest {
                scopes: p.scopes,
                dataset_ids: p.dataset_ids,
                clear_dataset_restriction: Some(p.clear_dataset_restriction),
                allowed_origins: p.allowed_origins,
                clear_allowed_origins: Some(p.clear_allowed_origins),
            })
            .send()
            .await
            .map_err(|e| map_manage_err(e, "tenant_update_api_key"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "List the caller's own tenant's memberships (management API; tenant-admin session or an API key carrying `tenant:manage`).",
        annotations(read_only_hint = true)
    )]
    async fn tenant_list_memberships(
        &self,
        Parameters(p): Parameters<TenantOnlyParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant_id)?;
        let client = self.scoped_router_client(&parts, &p.tenant_id, None)?;
        let resp = client
            .list_memberships()
            .tenant_id(&p.tenant_id)
            .send()
            .await
            .map_err(|e| map_manage_err(e, "tenant_list_memberships"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Create or update a member's role in the caller's own tenant (management API; tenant-admin session or an API key carrying `tenant:manage`)."
    )]
    async fn tenant_upsert_membership(
        &self,
        Parameters(p): Parameters<TenantUpsertMembershipParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant_id)?;
        let role = match p.role {
            TenantMembershipRole::Admin => signaldb_sdk::types::MembershipRole::Admin,
            TenantMembershipRole::Member => signaldb_sdk::types::MembershipRole::Member,
            TenantMembershipRole::Viewer => signaldb_sdk::types::MembershipRole::Viewer,
        };
        let client = self.scoped_router_client(&parts, &p.tenant_id, None)?;
        let resp = client
            .upsert_membership()
            .tenant_id(&p.tenant_id)
            .body(signaldb_sdk::types::UpsertMembershipRequest {
                email: p.email,
                dataset_grants: p.dataset_grants,
                role,
            })
            .send()
            .await
            .map_err(|e| map_manage_err(e, "tenant_upsert_membership"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Remove a member from the caller's own tenant (management API; tenant-admin session or an API key carrying `tenant:manage`). Requires `confirm` equal to `user_id`.",
        annotations(destructive_hint = true, read_only_hint = false)
    )]
    async fn tenant_remove_membership(
        &self,
        Parameters(p): Parameters<TenantRemoveMembershipParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant_id)?;
        require_confirm(&p.confirm, &p.user_id, "user_id")?;
        let client = self.scoped_router_client(&parts, &p.tenant_id, None)?;
        client
            .remove_membership()
            .tenant_id(&p.tenant_id)
            .user_id(&p.user_id)
            .send()
            .await
            .map_err(|e| map_manage_err(e, "tenant_remove_membership"))?;
        json_result(&serde_json::json!({ "removed": true, "user_id": p.user_id }))
    }

    #[tool(
        description = "Start linking a GitHub App installation to the caller's own tenant (management API; tenant-admin session or an API key carrying `tenant:manage`). Returns `install_url` (GitHub's install page, carrying a single-use state token) and `expires_at`. The returned `install_url` must be opened in a browser that is signed in to SignalDB as an admin of this tenant — the callback that completes the link runs against that browser session, not this MCP session. The link expires at `expires_at`; call this tool again to get a fresh one."
    )]
    async fn tenant_start_github_link(
        &self,
        Parameters(p): Parameters<TenantOnlyParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant_id)?;
        let client = self.scoped_router_client(&parts, &p.tenant_id, None)?;
        let resp = client
            .start_github_link()
            .tenant_id(&p.tenant_id)
            .send()
            .await
            .map_err(|e| map_manage_err(e, "tenant_start_github_link"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Attach a GitHub App installation that already exists (e.g. linked to another tenant on the same GitHub account) to the caller's own tenant directly, without the OAuth install flow. Requires instance-admin — a `tenant:manage` grant alone is NOT enough, because this path skips the OAuth flow's GitHub-side ownership check (there is no user token to verify the installation actually belongs to an account the caller controls), so a lower grant would let any tenant admin attach, and so read the source of, any other org that installed this deployment's App. GitHub allows only one App installation per account, so once one tenant has linked it, GitHub's install-flow URL for a second tenant skips straight to its own installation-management page instead of redirecting back to SignalDB — this tool is the instance-admin's fix for that dead end. Re-runs the same read-only-permission check the install flow performs and refuses an installation carrying any write-capable permission.",
        annotations(read_only_hint = false)
    )]
    async fn tenant_attach_github_installation(
        &self,
        Parameters(p): Parameters<TenantAttachGithubInstallationParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant_id)?;
        let client = self.scoped_router_client(&parts, &p.tenant_id, None)?;
        let resp = client
            .attach_github_installation()
            .tenant_id(&p.tenant_id)
            .body(signaldb_sdk::types::AttachGitHubInstallationRequest {
                installation_id: p.installation_id,
            })
            .send()
            .await
            .map_err(|e| map_manage_err(e, "tenant_attach_github_installation"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "List the caller's own tenant's linked GitHub App installations (management API; tenant-admin session or an API key carrying `tenant:manage`). Reports whether GitHub integration is configured at all (`configured`), the App's URL slug, and each installation's covered repositories, whether its repository list is `stale`, and its GitHub-hosted `manage_url`.",
        annotations(read_only_hint = true)
    )]
    async fn tenant_list_github_installations(
        &self,
        Parameters(p): Parameters<TenantOnlyParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant_id)?;
        let client = self.scoped_router_client(&parts, &p.tenant_id, None)?;
        let resp = client
            .list_github_installations()
            .tenant_id(&p.tenant_id)
            .send()
            .await
            .map_err(|e| map_manage_err(e, "tenant_list_github_installations"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Remove a linked GitHub App installation from the caller's own tenant; SignalDB stops minting tokens for it immediately (management API; tenant-admin session or an API key carrying `tenant:manage`). Requires `confirm` equal to `installation_id` (as a string).",
        annotations(destructive_hint = true, read_only_hint = false)
    )]
    async fn tenant_remove_github_installation(
        &self,
        Parameters(p): Parameters<TenantRemoveGithubInstallationParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant_id)?;
        require_confirm(
            &p.confirm,
            &p.installation_id.to_string(),
            "installation_id",
        )?;
        let client = self.scoped_router_client(&parts, &p.tenant_id, None)?;
        client
            .remove_github_installation()
            .tenant_id(&p.tenant_id)
            .installation_id(p.installation_id)
            .send()
            .await
            .map_err(|e| map_manage_err(e, "tenant_remove_github_installation"))?;
        json_result(&serde_json::json!({
            "removed": true,
            "installation_id": p.installation_id
        }))
    }

    #[tool(
        description = "The registered logical (client-visible) and physical (storage) schema for every signal source (management API; tenant-admin session or an API key carrying `tenant:manage`).",
        annotations(read_only_hint = true)
    )]
    async fn tenant_get_schema(
        &self,
        Parameters(p): Parameters<TenantOnlyParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant_id)?;
        let client = self.scoped_router_client(&parts, &p.tenant_id, None)?;
        let resp = client
            .get_schema()
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "tenant_get_schema"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "The caller's own tenant: id, enabled flag, and schema configuration (tenant self-service API; any valid key of the tenant).",
        annotations(read_only_hint = true)
    )]
    async fn tenant_info(
        &self,
        Parameters(p): Parameters<TenantOnlyParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant_id)?;
        let client = self.scoped_router_client(&parts, &p.tenant_id, None)?;
        let resp = client
            .get_tenant()
            .tenant_id(&p.tenant_id)
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "tenant_info"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "List the caller's own tenant's provisioned signal tables (tenant self-service API; the caller's tenant credential). Filtered to the caller's own dataset restriction, if any (D10): a dataset outside it never appears here.",
        annotations(read_only_hint = true)
    )]
    async fn tenant_list_tables(
        &self,
        Parameters(p): Parameters<TenantOnlyParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant_id)?;
        let client = self.scoped_router_client(&parts, &p.tenant_id, None)?;
        let mut tables = client
            .list_tenant_tables()
            .tenant_id(&p.tenant_id)
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "tenant_list_tables"))?
            .into_inner();
        // D10: hide any dataset outside the caller's own restriction for
        // this tenant — `dataset_visible` no-ops both `retain` calls below
        // when the caller is unrestricted.
        let restriction = dataset_restriction_for(&parts, &p.tenant_id);
        let restriction = restriction.as_deref();
        tables
            .datasets
            .retain(|dataset| dataset_visible(restriction, &dataset.dataset));
        tables.tables.retain(|table| {
            table
                .dataset
                .as_deref()
                .is_none_or(|dataset| dataset_visible(restriction, dataset))
        });
        json_result(&tables)
    }

    #[tool(
        description = "Provision (create) the caller's own tenant's enabled signal tables — the manual trigger from the table-provisioning docs (tenant self-service API; the caller's tenant credential)."
    )]
    async fn tenant_create_tables(
        &self,
        Parameters(p): Parameters<TenantOnlyParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant_id)?;
        let client = self.scoped_router_client(&parts, &p.tenant_id, None)?;
        let resp = client
            .create_tenant_tables()
            .tenant_id(&p.tenant_id)
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "tenant_create_tables"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "List the caller's own tenant's configured table schema types (tenant self-service API; the caller's tenant credential). Distinct from `tenant_list_tables`, which lists what is actually provisioned.",
        annotations(read_only_hint = true)
    )]
    async fn tenant_list_table_schemas(
        &self,
        Parameters(p): Parameters<TenantOnlyParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant_id)?;
        let client = self.scoped_router_client(&parts, &p.tenant_id, None)?;
        let resp = client
            .list_tenant_schemas()
            .tenant_id(&p.tenant_id)
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "tenant_list_table_schemas"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "List every table schema type SignalDB knows how to provision, regardless of tenant configuration (tenant self-service API; any authenticated tenant credential).",
        annotations(read_only_hint = true)
    )]
    async fn list_available_table_schemas(
        &self,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        // This response never varies by tenant (it lists what SignalDB
        // itself knows how to provision, not any tenant's configuration),
        // but the router still requires a resolvable tenant for a
        // multi-tenant OAuth credential (no `X-Tenant-ID` to fall back on)
        // — any one of the credential's granted tenants is therefore a safe
        // anchor, unlike `tenant_get_schema`, whose answer is per-tenant.
        let anchor_tenant = parts
            .extensions
            .get::<audit::CallerTenants>()
            .and_then(|grants| grants.0.first())
            .map(|grant| grant.tenant_id.as_str());
        let client = self.build_router_client(&parts, anchor_tenant, None)?;
        let resp = client
            .list_available_schemas()
            .send()
            .await
            .map_err(|e| map_sdk_err(e, "list_available_table_schemas"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "List the schema registries visible to your tenant, in precedence order (custom tenant registries first, then the bundled `signaldb`, OpenTelemetry GenAI `otel-genai`, and OpenTelemetry `otel` semantic conventions), with attribute/entity/metric counts. Use `resolve_attribute`, `resolve_entity`, `resolve_metric`, or `search_schema` to look up what a specific name means."
    )]
    async fn list_schema_registries(
        &self,
        Parameters(p): Parameters<ListSchemaRegistriesParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, None)?;
        let resp = client
            .schema_list_registries()
            .send()
            .await
            .map_err(|e| map_schema_err(e, "list_schema_registries"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Look up what an attribute key means BEFORE filtering or grouping by it: returns every definition of `key` (e.g. `k8s.pod.uid`, `service.name`) across your tenant's visible schema registries, precedence-ordered with the tenant's own convention as `primary` and the OpenTelemetry definition as an alternative. Each hit carries the namespace, type, brief, examples, enum members, deprecation/replacement, and the entities the key identifies. Empty `hits` means the key is not in any registry (it may still exist in the data — see `discover_attributes`)."
    )]
    async fn resolve_attribute(
        &self,
        Parameters(p): Parameters<ResolveAttributeParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, None)?;
        let resp = client
            .schema_resolve_attribute()
            .key(p.key)
            .send()
            .await
            .map_err(|e| map_schema_err(e, "resolve_attribute"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Look up what an entity type means (e.g. `k8s.pod`, `service`, `host`) before building a query about it: returns every definition across your tenant's visible schema registries, precedence-ordered with `primary` first, including the identifying and descriptive attributes, the entity it extends, and the metrics associated with it. Use the identifying attributes as the keys to filter or group by."
    )]
    async fn resolve_entity(
        &self,
        Parameters(p): Parameters<ResolveEntityParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, None)?;
        let resp = client
            .schema_resolve_entity()
            .name(p.name)
            .send()
            .await
            .map_err(|e| map_schema_err(e, "resolve_entity"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Look up what a metric means (e.g. `k8s.pod.cpu.time`) before writing a PromQL query for it: returns every definition across your tenant's visible schema registries, precedence-ordered with `primary` first, including instrument, unit, brief, the attributes it is recorded with, and the entities it describes. Combine with `discover_metrics` to see which metric names actually have data."
    )]
    async fn resolve_metric(
        &self,
        Parameters(p): Parameters<ResolveMetricParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, None)?;
        let resp = client
            .schema_resolve_metric()
            .name(p.name)
            .send()
            .await
            .map_err(|e| map_schema_err(e, "resolve_metric"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Search the schema registries by name prefix to find the right vocabulary before building a query: `kind` is `attribute`, `entity`, or `metric`; `prefix` narrows by name (e.g. `k8s.pod.`), `limit` caps the hits (max 200). Each hit is namespace-tagged with its brief, so you can pick the correct attribute key, entity type, or metric name and then call the matching `resolve_*` tool for the full definition. When you already know the exact name set (`kind: attribute` or `kind: metric`), pass `keys` (comma-separated, capped at 200) instead of `prefix` to batch-resolve definitions in one call."
    )]
    async fn search_schema(
        &self,
        Parameters(p): Parameters<SearchSchemaParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        if p.kind == SchemaKind::Entity && p.keys.as_deref().is_some_and(|k| !k.trim().is_empty()) {
            return Err(ErrorData::invalid_params(
                "search_schema: `keys` is only valid with kind: \"attribute\" or kind: \"metric\"; entity search does not support it".to_string(),
                None,
            ));
        }
        let client = self.scoped_router_client(&parts, &p.tenant, None)?;
        let prefix = p.prefix.unwrap_or_default();
        // Each kind has its own generated response type, so each arm sends and
        // serializes its own result; the shape is the HTTP response, unchanged.
        match p.kind {
            SchemaKind::Attribute => {
                let mut req = client.schema_search_attributes().prefix(prefix);
                if let Some(limit) = p.limit {
                    req = req.limit(limit);
                }
                if let Some(keys) = p.keys {
                    req = req.keys(keys);
                }
                let resp = req
                    .send()
                    .await
                    .map_err(|e| map_schema_err(e, "search_schema"))?;
                json_result(&resp.into_inner())
            }
            SchemaKind::Entity => {
                let mut req = client.schema_search_entities().prefix(prefix);
                if let Some(limit) = p.limit {
                    req = req.limit(limit);
                }
                let resp = req
                    .send()
                    .await
                    .map_err(|e| map_schema_err(e, "search_schema"))?;
                json_result(&resp.into_inner())
            }
            SchemaKind::Metric => {
                let mut req = client.schema_search_metrics().prefix(prefix);
                if let Some(limit) = p.limit {
                    req = req.limit(limit);
                }
                if let Some(keys) = p.keys {
                    req = req.keys(keys);
                }
                let resp = req
                    .send()
                    .await
                    .map_err(|e| map_schema_err(e, "search_schema"))?;
                json_result(&resp.into_inner())
            }
        }
    }

    #[tool(
        description = "Create a custom schema registry for your tenant from a Weaver-model document (JSON object with `name`, `version`, `groups`; convert YAML first). Requires a credential with the `schema:write` scope. The tenant's own definitions take precedence over the bundled OpenTelemetry conventions in every `resolve_*` result. Validation errors come back with document paths."
    )]
    async fn create_schema_registry(
        &self,
        Parameters(p): Parameters<CreateSchemaRegistryParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let document = registry_document(p.document)?;
        let client = self.scoped_router_client(&parts, &p.tenant, None)?;
        let resp = client
            .schema_create_registry()
            .body(document)
            .send()
            .await
            .map_err(|e| map_schema_err(e, "create_schema_registry"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Replace an existing custom schema registry (`namespace`/`version`) with a new Weaver-model document whose `name`/`version` match. Requires the `schema:write` scope. Bundled registries (`otel`, `signaldb`) are read-only and refuse replacement."
    )]
    async fn replace_schema_registry(
        &self,
        Parameters(p): Parameters<ReplaceSchemaRegistryParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let document = registry_document(p.document)?;
        let client = self.scoped_router_client(&parts, &p.tenant, None)?;
        let resp = client
            .schema_replace_registry()
            .namespace(p.namespace)
            .version(p.version)
            .body(document)
            .send()
            .await
            .map_err(|e| map_schema_err(e, "replace_schema_registry"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Delete a custom schema registry (`namespace`/`version`) from your tenant. Requires the `schema:write` scope. Bundled registries (`otel`, `signaldb`) are read-only and refuse deletion."
    )]
    async fn delete_schema_registry(
        &self,
        Parameters(p): Parameters<DeleteSchemaRegistryParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, None)?;
        client
            .schema_delete_registry()
            .namespace(&p.namespace)
            .version(&p.version)
            .send()
            .await
            .map_err(|e| map_schema_err(e, "delete_schema_registry"))?;
        json_result(&serde_json::json!({
            "deleted": true,
            "namespace": p.namespace,
            "version": p.version,
        }))
    }

    #[tool(
        description = "Fetch one schema registry's summary and full document by `namespace`/`version`. Use `list_schema_registries` to discover which namespace/version pairs are visible to your tenant.",
        annotations(read_only_hint = true)
    )]
    async fn get_schema_registry(
        &self,
        Parameters(p): Parameters<GetSchemaRegistryParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, None)?;
        let resp = client
            .schema_get_registry()
            .namespace(&p.namespace)
            .version(&p.version)
            .send()
            .await
            .map_err(|e| map_schema_err(e, "get_schema_registry"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Validate a Weaver-model registry document without storing it. Errors come back with document paths, so this is the way to check a document before `create_schema_registry`/`replace_schema_registry`.",
        annotations(read_only_hint = true)
    )]
    async fn validate_schema_registry(
        &self,
        Parameters(p): Parameters<ValidateSchemaRegistryParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let document = registry_document(p.document)?;
        let client = self.scoped_router_client(&parts, &p.tenant, None)?;
        let resp = client
            .schema_validate_registry()
            .body(document)
            .send()
            .await
            .map_err(|e| map_schema_err(e, "validate_schema_registry"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "List your tenant's OTTL processors (tenant-wide and per-dataset editors that rewrite resource/scope/record attributes on traces/logs/metrics at ingest). Each row carries a compiled `status`. Requires the `processors:read` scope.",
        annotations(read_only_hint = true)
    )]
    async fn list_processors(
        &self,
        Parameters(p): Parameters<ListProcessorsParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, None)?;
        let resp = client
            .processors_list()
            .send()
            .await
            .map_err(|e| map_processor_err(e, "list_processors"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Fetch one of your tenant's OTTL processors by name, including its compiled `status`. Requires the `processors:read` scope.",
        annotations(read_only_hint = true)
    )]
    async fn get_processor(
        &self,
        Parameters(p): Parameters<GetProcessorParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, None)?;
        let resp = client
            .processors_get()
            .name(&p.name)
            .send()
            .await
            .map_err(|e| map_processor_err(e, "get_processor"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Compile a set of OTTL statements for `signal` without storing anything — the supported subset is `set`/`keep_keys`/`delete_key` editors over resource/scope/record attributes, guarded by `where` (see the telemetry-processors spec). Returns positional compile errors, if any. Requires the `processors:read` scope.",
        annotations(read_only_hint = true)
    )]
    async fn validate_processor(
        &self,
        Parameters(p): Parameters<ValidateProcessorParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, None)?;
        let resp = client
            .processors_validate()
            .body(signaldb_sdk::types::ValidateRequest {
                signal: p.signal,
                statements: p.statements,
            })
            .send()
            .await
            .map_err(|e| map_processor_err(e, "validate_processor"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Dry-run OTTL processors against an inline OTLP/JSON payload — never touches the WAL or catalog, and never stores anything. Pass `processors` to test specific definitions, or omit it to use your tenant's stored processors for `signal`/`dataset`. Requires the `processors:read` scope.",
        annotations(read_only_hint = true)
    )]
    async fn test_processor(
        &self,
        Parameters(p): Parameters<TestProcessorParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, None)?;
        let resp = client
            .processors_test()
            .body(signaldb_sdk::types::TestRequest {
                signal: p.signal,
                dataset: p.dataset,
                processors: p
                    .processors
                    .map(|ps| ps.into_iter().map(Into::into).collect()),
                payload: p.payload,
            })
            .send()
            .await
            .map_err(|e| map_processor_err(e, "test_processor"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Create an OTTL processor for your tenant — statements are compiled and rejected up front if invalid. Once created, it applies to new ingest within the processor cache's reload interval (`applies_within_seconds` in the response), never retroactively. Requires the `processors:write` scope.",
        annotations(destructive_hint = false)
    )]
    async fn create_processor(
        &self,
        Parameters(p): Parameters<WriteProcessorParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, None)?;
        let spec: signaldb_sdk::types::ProcessorSpec = (&p).into();
        let resp = client
            .processors_create()
            .body(spec)
            .send()
            .await
            .map_err(|e| map_processor_err(e, "create_processor"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Replace an existing OTTL processor (by `name`) with a new definition — statements are compiled and rejected up front if invalid. The replacement applies to new ingest within the processor cache's reload interval (`applies_within_seconds` in the response), never retroactively. Requires the `processors:write` scope.",
        annotations(destructive_hint = false)
    )]
    async fn replace_processor(
        &self,
        Parameters(p): Parameters<WriteProcessorParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, None)?;
        let spec: signaldb_sdk::types::ProcessorSpec = (&p).into();
        let resp = client
            .processors_replace()
            .name(&p.name)
            .body(spec)
            .send()
            .await
            .map_err(|e| map_processor_err(e, "replace_processor"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Delete an OTTL processor from your tenant by name. The deletion takes effect for new ingest within the processor cache's reload interval, never retroactively. Requires the `processors:write` scope.",
        annotations(destructive_hint = true, read_only_hint = false)
    )]
    async fn delete_processor(
        &self,
        Parameters(p): Parameters<DeleteProcessorParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, None)?;
        client
            .processors_delete()
            .name(&p.name)
            .send()
            .await
            .map_err(|e| map_processor_err(e, "delete_processor"))?;
        json_result(&serde_json::json!({
            "deleted": true,
            "name": p.name,
        }))
    }

    #[tool(
        description = "List the agent eval sets in a dataset, without their cases: name, agent, case count, description, timestamps. An eval set is a named, ordered list of test cases (input, expected tool trajectory, reference answer) that an offline eval harness runs one agent over. Requires the `evals:read` scope.",
        annotations(read_only_hint = true)
    )]
    async fn list_eval_sets(
        &self,
        Parameters(p): Parameters<ListEvalSetsParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        let resp = client
            .list_eval_sets()
            .send()
            .await
            .map_err(|e| map_api_error_body(e, "list_eval_sets"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Fetch one agent eval set by name with a page of its cases in order (id, input, expected_tools, reference, tags, source). Returns the set header plus `total_cases`, `offset`, `returned` and `has_more`; page through a large set with `offset`/`limit` (default 200 cases, at most 1000). Requires the `evals:read` scope.",
        annotations(read_only_hint = true)
    )]
    async fn get_eval_set(
        &self,
        Parameters(p): Parameters<GetEvalSetParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        let set = client
            .get_eval_set()
            .name(&p.name)
            .send()
            .await
            .map_err(|e| map_api_error_body(e, "get_eval_set"))?
            .into_inner();
        json_result(&eval_set_page(set, p.offset, p.limit))
    }

    #[tool(
        description = "Create an agent eval set (a named, ordered list of test cases for one agent) in a dataset. Fails if the name is taken; use `append_eval_cases` to add cases to an existing set. Requires the `evals:write` scope.",
        annotations(destructive_hint = false)
    )]
    async fn create_eval_set(
        &self,
        Parameters(p): Parameters<WriteEvalSetParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        let resp = client
            .create_eval_set()
            .body(signaldb_sdk::types::EvalSetSpec::from(p))
            .send()
            .await
            .map_err(|e| map_api_error_body(e, "create_eval_set"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Replace an existing agent eval set (by `name`): its agent, description and every case are swapped for the ones given; cases not listed are dropped. Never creates a set. Requires the `evals:write` scope.",
        annotations(destructive_hint = true)
    )]
    async fn replace_eval_set(
        &self,
        Parameters(p): Parameters<WriteEvalSetParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        let spec = signaldb_sdk::types::EvalSetSpec::from(p);
        let resp = client
            .replace_eval_set()
            .name(&spec.name)
            .body(spec)
            .send()
            .await
            .map_err(|e| map_api_error_body(e, "replace_eval_set"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Delete an agent eval set and all its cases by name. Requires the `evals:write` scope.",
        annotations(destructive_hint = true, read_only_hint = false)
    )]
    async fn delete_eval_set(
        &self,
        Parameters(p): Parameters<DeleteEvalSetParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        client
            .delete_eval_set()
            .name(&p.name)
            .send()
            .await
            .map_err(|e| map_api_error_body(e, "delete_eval_set"))?;
        json_result(&serde_json::json!({
            "deleted": true,
            "name": p.name,
        }))
    }

    #[tool(
        description = "Append cases to an existing agent eval set. Case ids the set already holds are skipped and reported, never overwritten; the result gives `added`/`already_present` counts and ids. Requires the `evals:write` scope.",
        annotations(destructive_hint = false)
    )]
    async fn append_eval_cases(
        &self,
        Parameters(p): Parameters<AppendEvalCasesParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        let resp = client
            .append_eval_cases()
            .name(&p.name)
            .body(signaldb_sdk::types::AppendEvalCasesRequest { cases: p.cases })
            .send()
            .await
            .map_err(|e| map_api_error_body(e, "append_eval_cases"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Build eval cases from production traces: append one case per matching agent trace (a `gen_ai.operation.name` = `invoke_agent` span of the agent, in the window, matching `filters`) that the eval set does not hold yet, newest first, up to `sample` (default 50). With `failing_evaluator`, only traces holding a failing result of that evaluator count. A case's input is the agent span's last user message, its source the trace; optionally its expected tools are the trace's tool calls and its reference the agent's answer. Returns `matches`, `already_present`, `added` and `added_ids`. Requires the `evals:write` and `traces:read` scopes (plus `logs:read` with `failing_evaluator`).",
        annotations(destructive_hint = false)
    )]
    async fn append_eval_cases_from_traces(
        &self,
        Parameters(p): Parameters<AppendEvalCasesFromTracesParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        let name = p.name.clone();
        let resp = client
            .append_eval_cases_from_traces()
            .name(&name)
            .body(signaldb_sdk::types::AppendCasesFromTracesRequest::from(p))
            .send()
            .await
            .map_err(|e| map_api_error_body(e, "append_eval_cases_from_traces"))?;
        json_result(&resp.into_inner())
    }

    #[tool(
        description = "Publish or replace a browser source map. Requires tenant:manage. To read symbolicated exception stacks, use query_ir with exception.stacktrace and resource.attributes in the same rows projection.",
        annotations(destructive_hint = true, read_only_hint = false)
    )]
    async fn upload_sourcemap(
        &self,
        Parameters(p): Parameters<UploadSourcemapParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        client
            .upload_sourcemap()
            .release(p.release)
            .bundle(p.bundle)
            .body(p.content)
            .send()
            .await
            .map_err(|e| map_api_error_body(e, "upload_sourcemap"))?;
        json_result(&serde_json::json!({"uploaded":true}))
    }

    #[tool(
        description = "Upload agent eval results as one offline run, for harnesses that do not export OpenTelemetry: `content` is a JSONL or CSV file with one row per evaluator result. The whole file is validated first; any invalid row rejects it and every problem is listed (row, column, reason), nothing written. Each row becomes a `gen_ai.evaluation.result` log record with the run attributes, so the run appears on the Evaluate pages and in `query_ir` like one sent over OTLP (queryable once the writer commits, typically within seconds). Returns the run id and, per evaluator, results, errors, mean and pass rate. Requires the `evals:write` scope.",
        annotations(destructive_hint = false)
    )]
    async fn upload_eval_results(
        &self,
        Parameters(p): Parameters<UploadEvalResultsParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        // Chosen here rather than by the server so the error can name it: a
        // retry with the same run id and content is deduplicated.
        let run_id = p
            .run_id
            .filter(|id| !id.trim().is_empty())
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let resp = client
            .upload_eval_results()
            .agent(p.agent)
            .version(p.version)
            .set(p.set)
            .run_id(&run_id)
            .format(signaldb_sdk::types::EvalResultsFormat::from(p.format))
            .body(p.content)
            .send()
            .await
            .map_err(|e| {
                // A 4xx wrote nothing; anything else may have landed.
                let rejected = matches!(&e, signaldb_sdk::Error::ErrorResponse(r)
                    if r.status().is_client_error());
                let mut err = map_api_error_body(e, "upload_eval_results");
                if !rejected {
                    err.message = format!(
                        "{} (run_id `{run_id}`: retrying with the same run_id and content is safe)",
                        err.message
                    )
                    .into();
                }
                err
            })?;
        json_result(&resp.into_inner())
    }
    #[tool(
        description = "List offline agent eval runs (one run = the results sharing a `signaldb.eval.run_id`), newest first: run_id, eval set, agent, version, started_at/last_result_at, status (`running` while results arrived in the last 10 minutes, then `complete`, or `partial` with evaluator errors or results without trace context), results, cases, errors, unlinked, overall pass rate, per-evaluator mean and pass rate, and `previous_run_id` (the newest earlier run of the same eval set: the natural baseline for `compare_eval_runs`). Use it to find the runs to compare, or to answer \"how did version X score\". Window defaults to the last 7 days; filter by `agent`, `version`, `set`; at most `limit` runs (default 50, max 500) with `total_runs` and `truncated` saying when more matched. Reads `gen_ai.evaluation.result` log records through the Query IR, so it needs the `logs:read` scope.",
        annotations(read_only_hint = true)
    )]
    async fn list_eval_runs(
        &self,
        Parameters(p): Parameters<ListEvalRunsParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        let source = RouterIr {
            client: &client,
            what: "list_eval_runs",
        };
        let window = common::evals::runs::Window {
            from: p.from,
            to: p.to,
        };
        let filter = common::evals::runs::RunFilter {
            agent: p.agent.filter(|a| !a.is_empty()),
            version: p.version.filter(|v| !v.is_empty()),
            set: p.set.filter(|s| !s.is_empty()),
            run_ids: Vec::new(),
        };
        let limit = p
            .limit
            .unwrap_or(EVAL_RUNS_DEFAULT_LIMIT)
            .clamp(1, EVAL_RUNS_MAX_LIMIT);
        let runs = common::evals::runs::list_runs(
            &source,
            &window,
            &filter,
            limit,
            common::evals::runs::now_ms(),
        )
        .await
        .map_err(map_eval_read_err)?;
        json_result(&runs)
    }

    #[tool(
        description = "Compare two offline agent eval runs case by case — \"did version B get worse than A, where and why\". Give `baseline` and `candidate` as run ids (see `list_eval_runs`) or `latest:<version>` (the newest run of that version of the same agent on the same eval set). Cases join on `signaldb.eval.case_id`; per evaluator a case got worse on pass→fail or a mean drop of at least 0.05 (better the other way); a case is a regression if any evaluator got worse, else an improvement if any got better, else unchanged; a candidate-only case that fails is a regression with `no_baseline`. Returns both runs' summaries, per-evaluator baseline/candidate mean and pass rate with the delta and how many cases moved, counts of regressions/improvements/unchanged, and the regressed cases (largest drop first, at most `limit`, default 50) with the evaluators that got worse (baseline and candidate mean, pass rate, verdict) and both trace ids for `get_trace`. `include_tools=true` adds each listed regression's tool-call diff (skipped, reordered, repeated, new calls). Reads through the Query IR: needs `logs:read`, plus `traces:read` with `include_tools`.",
        annotations(read_only_hint = true)
    )]
    async fn compare_eval_runs(
        &self,
        Parameters(p): Parameters<CompareEvalRunsParams>,
        Extension(parts): Extension<Parts>,
    ) -> Result<CallToolResult, ErrorData> {
        check_tenant_scope(&parts, &p.tenant)?;
        let invalid = |e: String| ErrorData::invalid_params(e, None);
        let request = common::evals::runs::CompareRequest {
            baseline: common::evals::runs::RunRef::parse_named("baseline", &p.baseline)
                .map_err(invalid)?,
            candidate: common::evals::runs::RunRef::parse_named("candidate", &p.candidate)
                .map_err(invalid)?,
            agent: p.agent.filter(|a| !a.is_empty()),
            set: p.set.filter(|s| !s.is_empty()),
            window: common::evals::runs::Window {
                from: p.from,
                to: p.to,
            },
            limit: p
                .limit
                .unwrap_or(EVAL_RUNS_DEFAULT_LIMIT)
                .clamp(1, EVAL_RUNS_MAX_LIMIT),
            include_tools: p.include_tools,
        };
        let client = self.scoped_router_client(&parts, &p.tenant, Some(&p.dataset))?;
        let source = RouterIr {
            client: &client,
            what: "compare_eval_runs",
        };
        let comparison =
            common::evals::runs::compare_runs(&source, &request, common::evals::runs::now_ms())
                .await
                .map_err(map_eval_read_err)?;
        json_result(&comparison)
    }
}

/// One page of an eval set for `get_eval_set`: the set header with
/// `cases[offset..offset + limit]` and the paging fields, so a large set
/// never reaches the tool payload cap.
fn eval_set_page(
    set: signaldb_sdk::types::EvalSetResponse,
    offset: Option<usize>,
    limit: Option<usize>,
) -> serde_json::Value {
    let signaldb_sdk::types::EvalSetResponse {
        agent,
        cases,
        created_at,
        dataset,
        description,
        links,
        name,
        tenant_id,
        updated_at,
        case_count: _,
    } = set;
    let total_cases = cases.len();
    let offset = offset.unwrap_or(0).min(total_cases);
    let limit = limit
        .unwrap_or(EVAL_CASES_DEFAULT_LIMIT)
        .clamp(1, EVAL_CASES_MAX_LIMIT);
    let page: Vec<_> = cases.into_iter().skip(offset).take(limit).collect();
    let returned = page.len();
    serde_json::json!({
        "name": name,
        "agent": agent,
        "description": description,
        "dataset": dataset,
        "tenant_id": tenant_id,
        "created_at": created_at,
        "updated_at": updated_at,
        "total_cases": total_cases,
        "offset": offset,
        "returned": returned,
        "has_more": offset + returned < total_cases,
        "cases": page,
        "_links": links,
    })
}

impl McpServer {
    /// Whether a tool named `name` is registered. Exposed for cross-surface
    /// parity checks (see the `client-surface-parity` spec).
    pub fn has_tool(name: &str) -> bool {
        Self::cached_tool_router().has_route(name)
    }

    /// Argument autocompletion, forwarding to the router when `parts` carries
    /// a credential. Every failure mode — no credential available (e.g. a
    /// transport that never attaches one), an unrecognized reference or
    /// argument, or a downstream error — degrades to an empty completion list
    /// rather than an error: completions are advisory, so a typeahead miss
    /// must never surface as a JSON-RPC error to the user still typing.
    async fn complete_impl(
        &self,
        request: CompleteRequestParams,
        parts: Option<Parts>,
    ) -> CompleteResult {
        let Reference::Prompt(prompt_ref) = &request.r#ref else {
            return CompleteResult::default();
        };
        let Some(source) =
            CompletionSource::for_prompt_argument(&prompt_ref.name, &request.argument.name)
        else {
            return CompleteResult::default();
        };
        let Some(parts) = parts else {
            return CompleteResult::default();
        };
        let Ok(client) = self.router_client(&parts, None) else {
            return CompleteResult::default();
        };

        let values = match source.fetch(&client).await {
            Ok(values) => values,
            Err(error) => {
                tracing::warn!(
                    %error,
                    argument = %request.argument.name,
                    "completion lookup failed; returning no suggestions"
                );
                return CompleteResult::default();
            }
        };

        let prefix = request.argument.value.as_str();
        let matches: Vec<String> = values
            .into_iter()
            .filter(|v| v.starts_with(prefix))
            .take(CompletionInfo::MAX_VALUES)
            .collect();
        match CompletionInfo::with_all_values(matches) {
            Ok(info) => CompleteResult::new(info),
            // Unreachable: bounded by `take(MAX_VALUES)` above.
            Err(_) => CompleteResult::default(),
        }
    }
}

/// A live data source [`McpServer::complete_impl`] can query for a prompt
/// argument's suggestions.
enum CompletionSource {
    /// `find_recent_errors`'s `service` argument — `service.name` on `traces`.
    ServiceName,
    /// `build_promql_query`'s `metric` argument — `metric.name` on `metrics`.
    MetricName,
}

impl CompletionSource {
    /// The source for a given prompt name + argument name, or `None` when
    /// this server has no live data for that pair.
    fn for_prompt_argument(prompt_name: &str, argument_name: &str) -> Option<Self> {
        match (prompt_name, argument_name) {
            ("find_recent_errors", "service") => Some(Self::ServiceName),
            ("build_promql_query", "metric") => Some(Self::MetricName),
            _ => None,
        }
    }

    /// The field's values, through the Query IR `describe` stage, bounded to
    /// [`CompletionInfo::MAX_VALUES`]. `service.name` is answered from
    /// maintained statistics when they cover it; otherwise, and always for
    /// `metric.name` (no statistic covers it), the last hour of stored data is
    /// sampled, so a name absent from that hour is not suggested.
    async fn fetch(&self, client: &signaldb_sdk::Client) -> anyhow::Result<Vec<String>> {
        let (source, field, try_statistics) = match self {
            Self::ServiceName => ("traces", "service.name", true),
            Self::MetricName => ("metrics", "metric.name", false),
        };
        if try_statistics {
            let values = Self::describe_values(client, source, field, false).await?;
            if !values.is_empty() {
                return Ok(values);
            }
        }
        Self::describe_values(client, source, field, true).await
    }

    async fn describe_values(
        client: &signaldb_sdk::Client,
        source: &str,
        field: &str,
        sample: bool,
    ) -> anyhow::Result<Vec<String>> {
        let document = describe_document(
            source,
            &default_discovery_from(),
            &default_discovery_to(),
            describe_stage(Some(field), Some(CompletionInfo::MAX_VALUES as u64), sample),
        );
        let request: signaldb_sdk::types::QueryIrRequest = serde_json::from_value(document)?;
        let response = client
            .query_ir()
            .body(request)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        Ok(response
            .into_inner()
            .metadata
            .map(|metadata| metadata.values.into_iter().map(|v| v.value).collect())
            .unwrap_or_default())
    }
}

/// SEP-2549 cache TTL for `tools/list`: short-lived because `_meta.ui` varies
/// with the connecting client's negotiated capabilities.
const TOOL_LIST_CACHE_TTL_MS: u64 = 30_000;

/// SEP-2549 cache TTL for the compiled-in, client-independent UI resources
/// (`resources/list` and `resources/read`).
const STATIC_RESOURCE_CACHE_TTL_MS: u64 = 3_600_000;

/// Whether the client on this request negotiated the MCP Apps extension.
///
/// `peer_info` is `None` before `initialize` completes; treat that as no UI,
/// which is the conservative answer (plain text works everywhere).
fn client_supports_ui(context: &RequestContext<RoleServer>) -> bool {
    context
        .peer
        .peer_info()
        .is_some_and(|info| apps::client_supports_ui(&info.capabilities))
}

#[tool_handler]
impl ServerHandler for McpServer {
    fn get_info(&self) -> ServerConfig {
        // `resources` covers both the MCP Apps UI documents (`ui://`) and the
        // longer-form skill documents (`skill://`) served over `resources/read`.
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_resources()
                .enable_prompts()
                .enable_completions()
                .build(),
        )
        .with_instructions(
            "SignalDB is an observability suite for metrics, logs, traces, and profiles. Start \
             with `server_info` to confirm your tenant, then `discover_datasets` to see what's \
             queryable. Query with `search_traces` / `get_trace`, `search_logs`, `query_metrics`, \
             `get_profile`, or the native `query_ir` (see its own tool description for when it \
             covers more than the signal-specific tools). Before filtering or grouping by an \
             attribute, entity, or metric name, check what it means \
             for this tenant via `resolve_attribute` / `resolve_entity` / `resolve_metric` (or \
             `search_schema`) — its own schema-registry conventions take precedence over \
             OpenTelemetry's. `prompts/list` has ready-made investigation templates, and clients \
             with the MCP Apps extension get `get_trace`/`get_profile` rendered as interactive \
             waterfalls/flamegraphs. Longer guides are available on demand via `list_skills` / \
             `get_skill` (also as `skill://` resources) — read `query-ir` (a minimal document \
             and an index of its sections) before building a `query_ir` document.",
        )
    }

    /// The one dispatch wrapper every tool call goes through (issue #629):
    /// opens the `tools/call {tool}` span (parented to the caller's W3C
    /// context when the HTTP request carried one), holds the session's
    /// concurrency permit, times the call, classifies the outcome, emits
    /// exactly one audit event, and records the metrics. Tools themselves
    /// stay untouched. Replaces the `#[tool_handler]` default, which the macro
    /// skips when the method is present.
    async fn call_tool(
        &self,
        request: rmcp::model::CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<rmcp::model::CallToolResponse, ErrorData> {
        use tracing::Instrument as _;

        let audit = AuditContext::capture(&request, &context);
        let span = common::self_monitoring::spans::mcp_tool_span(
            &audit.tool,
            &audit.tenant_id,
            audit.dataset.as_deref(),
            &audit.session_id,
        );
        if let Some(parts) = context.extensions.get::<Parts>() {
            // Parent must be adopted before the span is first entered.
            common::flight::trace_context::set_parent_from_http_headers(&span, &parts.headers);
        }
        let started = std::time::Instant::now();
        // Bound the whole call, not just one downstream HTTP attempt:
        // `sdk_client_for` times out each retry attempt individually, so
        // without this the retry policy's up-to-4-attempts-plus-sleeps could
        // otherwise keep a call alive far longer than any one attempt's
        // timeout suggests (see `tool_call_deadline`).
        let deadline = self.tool_call_deadline;
        let result = match tokio::time::timeout(deadline, self.dispatch_tool(request, context))
            .instrument(span.clone())
            .await
        {
            Ok(result) => result,
            Err(_elapsed) => Err(deadline_exceeded_error(deadline)),
        };
        let duration = started.elapsed();
        let outcome = Outcome::of(&result);
        if let Some(error_type) = outcome.error_type() {
            common::self_monitoring::spans::record_span_error(&span, error_type);
        }
        audit.finish(&outcome, duration);
        result
    }

    /// List tools, attaching `_meta.ui.resourceUri` to UI-backed tools when the
    /// client negotiated the MCP Apps extension. Clients that did not ask for
    /// apps get exactly the tool surface they got before.
    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let mut tools = Self::cached_tool_router().list_all();
        if client_supports_ui(&context) {
            for tool in &mut tools {
                if let Some(uri) = apps::tool_ui_uri(&tool.name) {
                    tool.meta = Some(apps::tool_ui_meta(uri));
                }
            }
        }
        // SEP-2549 (protocol 2026-07-28) requires `ttlMs`/`cacheScope` on this
        // result; rmcp leaves them optional for older clients, but a
        // conformant 2026-07-28 client rejects a response that omits them.
        // `_meta.ui.resourceUri` above depends on the connecting client's
        // negotiated capabilities, so this response is not safe for an
        // intermediary to serve to a different client — mark it private.
        Ok(ListToolsResult::with_all_items(tools)
            .with_ttl_ms(TOOL_LIST_CACHE_TTL_MS)
            .with_cache_scope(CacheScope::Private))
    }

    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        // Static, compiled-in UI apps and skill docs — identical for every
        // client, so a long TTL and public scope are safe. See the
        // `list_tools` comment for why these fields must be set at all
        // (SEP-2549).
        let mut resources = apps::ui_resources();
        resources.extend(docs::skill_resources());
        Ok(ListResourcesResult::with_all_items(resources)
            .with_ttl_ms(STATIC_RESOURCE_CACHE_TTL_MS)
            .with_cache_scope(CacheScope::Public))
    }

    /// Serve a UI app (`ui://`) or skill doc (`skill://`) resource. The
    /// compiled-in resources in [`apps`] and [`docs`] are the only ones this
    /// server holds — anything else is a not-found.
    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        match apps::read_ui_resource(&request.uri)
            .or_else(|| docs::read_skill_resource(&request.uri))
        {
            Some(contents) => Ok(ReadResourceResult::new(vec![contents])
                .with_ttl_ms(STATIC_RESOURCE_CACHE_TTL_MS)
                .with_cache_scope(CacheScope::Public)
                .into()),
            None => Err(ErrorData::resource_not_found(
                format!("no resource at `{}`", request.uri),
                None,
            )),
        }
    }

    /// List the static prompt catalog; see [`crate::prompts`].
    async fn list_prompts(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListPromptsResult, ErrorData> {
        // Static, compiled-in templates — identical for every client, so a
        // long TTL and public scope are safe, same as `list_resources`.
        Ok(ListPromptsResult::with_all_items(prompts::list())
            .with_ttl_ms(STATIC_RESOURCE_CACHE_TTL_MS)
            .with_cache_scope(CacheScope::Public))
    }

    /// Render a prompt template. Rendering is pure argument substitution (no
    /// router call), so this works even before this session's router
    /// credential has been validated.
    async fn get_prompt(
        &self,
        request: GetPromptRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<GetPromptResponse, ErrorData> {
        Ok(prompts::get(&request.name, request.arguments)?.into())
    }

    /// Argument autocompletion. See [`Self::complete_impl`] for the actual
    /// logic — this override only threads the caller's forwarding credential
    /// through from the request context.
    async fn complete(
        &self,
        request: CompleteRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CompleteResult, ErrorData> {
        let parts = context.extensions.get::<Parts>().cloned();
        Ok(self.complete_impl(request, parts).await)
    }
}

/// Byte budget for a single tool result. A tool call must not blow an agent's
/// context window, so an oversized downstream result is not streamed verbatim.
const MAX_TOOL_PAYLOAD_BYTES: usize = 256 * 1024;

/// Bound a text tool result at [`MAX_TOOL_PAYLOAD_BYTES`]. When `text`
/// exceeds the budget, the tool returns valid JSON marked `truncated` with a
/// narrowing hint instead of the oversized payload, so clients detect the cap
/// from the flag. Shared by every tool that returns a text block, whether
/// JSON ([`json_result_for_app`]) or plain Markdown (`discover_datasets`).
fn capped_text_result(text: String) -> CallToolResult {
    if text.len() > MAX_TOOL_PAYLOAD_BYTES {
        let notice = serde_json::json!({
            "truncated": true,
            "bytes": text.len(),
            "limit_bytes": MAX_TOOL_PAYLOAD_BYTES,
            "hint": "Result exceeded the size cap; narrow the time range or lower `limit`, then retry.",
        });
        return audit::mark_truncated(CallToolResult::success(vec![ContentBlock::text(
            notice.to_string(),
        )]));
    }
    CallToolResult::success(vec![ContentBlock::text(text)])
}

/// Serialize a value into a single-text-block tool result, bounded at
/// [`MAX_TOOL_PAYLOAD_BYTES`]. When the serialized result exceeds the budget,
/// the tool returns valid JSON marked `truncated` with a narrowing hint instead
/// of the oversized payload, so clients detect the cap from the flag.
fn json_result<T: serde::Serialize>(value: &T) -> Result<CallToolResult, ErrorData> {
    json_result_ext(value, false, None)
}

/// [`json_result`], additionally attaching the value as `structuredContent`
/// when `with_structured` is set.
///
/// A UI-capable host forwards `structuredContent` to the app's iframe without
/// adding it to the model's context, so the app gets typed data while the text
/// block stays the model's (and every other client's) view of the result. The
/// same size cap governs both: an oversized result carries neither.
fn json_result_for_app<T: serde::Serialize>(
    value: &T,
    with_structured: bool,
) -> Result<CallToolResult, ErrorData> {
    json_result_ext(value, with_structured, None)
}

/// [`json_result_for_app`], additionally merging `links` under the `_links`
/// key of the serialized result object when `value` serializes to a JSON
/// object. Only an in-budget result carries `_links`: it is merged in before
/// the size check, so an oversized result — which returns the `truncated`
/// notice instead of `value`'s own JSON — never carries it.
fn json_result_ext<T: serde::Serialize>(
    value: &T,
    with_structured: bool,
    links: Option<serde_json::Value>,
) -> Result<CallToolResult, ErrorData> {
    let json = serde_json::to_value(value)
        .map_err(|e| ErrorData::internal_error(format!("failed to serialize result: {e}"), None))?;
    // `_links` is merged into a copy used for the text block only.
    // `structured_content` — the MCP Apps iframe's input — must stay exactly
    // what the SDK returned, so a UI-capable client's app never sees a key
    // that a plain client's context doesn't render as text.
    let text = match links {
        Some(links) => {
            let mut with_links = json.clone();
            if let Some(object) = with_links.as_object_mut() {
                object.insert("_links".to_string(), links);
            }
            with_links.to_string()
        }
        None => json.to_string(),
    };
    let truncated = text.len() > MAX_TOOL_PAYLOAD_BYTES;
    let mut result = capped_text_result(text);
    if with_structured && !truncated {
        result.structured_content = Some(json);
    }
    Ok(result)
}

const HOUR_SECS: i64 = 3_600;
const DAY_SECS: i64 = 24 * HOUR_SECS;

/// A Pyroscope time parameter: an absolute instant in nanoseconds, or a
/// number of seconds before the server's `now`.
#[derive(Debug, Clone, Copy, PartialEq)]
enum PyroscopeTime {
    Absolute(i64),
    Relative(i64),
}

impl PyroscopeTime {
    /// Parse unix seconds, unix milliseconds (above 1e11, the router's
    /// Pyroscope cut-over) or `now[-<N><s|m|h|d>]`; blank is unset.
    fn parse(value: Option<&str>) -> Result<Option<Self>, ErrorData> {
        let Some(value) = value.map(str::trim).filter(|v| !v.is_empty()) else {
            return Ok(None);
        };
        let invalid = || {
            ErrorData::invalid_params(
                format!(
                    "invalid time `{value}`: expected unix seconds or milliseconds, or now[-<N><s|m|h|d>]"
                ),
                None,
            )
        };
        if let Ok(number) = value.parse::<i64>() {
            let per_unit = if number > 100_000_000_000 {
                1_000_000
            } else {
                1_000_000_000
            };
            return number
                .checked_mul(per_unit)
                .map(|ns| Some(Self::Absolute(ns)))
                .ok_or_else(invalid);
        }
        let rest = value.strip_prefix("now").ok_or_else(invalid)?;
        if rest.is_empty() {
            return Ok(Some(Self::Relative(0)));
        }
        let rest = rest
            .strip_prefix('-')
            .filter(|r| r.is_ascii())
            .ok_or_else(invalid)?;
        let (amount, unit) = rest.split_at(rest.len().saturating_sub(1));
        let unit_secs = match unit {
            "s" => 1,
            "m" => 60,
            "h" => HOUR_SECS,
            "d" => DAY_SECS,
            _ => return Err(invalid()),
        };
        amount
            .parse::<i64>()
            .ok()
            .and_then(|amount| amount.checked_mul(unit_secs))
            .filter(|secs| *secs >= 0 && secs.checked_mul(1_000_000_000).is_some())
            .map(|secs| Some(Self::Relative(secs)))
            .ok_or_else(invalid)
    }

    /// `secs` earlier.
    fn before(self, secs: i64) -> Option<Self> {
        match self {
            Self::Absolute(ns) => secs
                .checked_mul(1_000_000_000)
                .and_then(|delta| ns.checked_sub(delta))
                .map(Self::Absolute),
            Self::Relative(ago) => ago.checked_add(secs).map(Self::Relative),
        }
    }

    fn literal(self) -> String {
        match self {
            Self::Absolute(ns) => ns.to_string(),
            Self::Relative(0) => "now".to_string(),
            Self::Relative(ago) => format!("now-{ago}s"),
        }
    }
}

/// The IR `range` for optional Pyroscope `from`/`until` parameters: `until`
/// falls back to `default_until` (or `now` when only `from` is given), and
/// `from` to `span_secs` before `until`. A window whose `from` is not before
/// its `to` is rejected when the two are comparable here.
fn pyroscope_range(
    from: Option<&str>,
    until: Option<&str>,
    span_secs: i64,
    default_until: PyroscopeTime,
) -> Result<serde_json::Value, ErrorData> {
    let from = PyroscopeTime::parse(from)?;
    let until = match (PyroscopeTime::parse(until)?, from) {
        (Some(until), _) => until,
        (None, Some(_)) => PyroscopeTime::Relative(0),
        (None, None) => default_until,
    };
    let from = match from {
        Some(from) => from,
        None => until.before(span_secs).ok_or_else(|| {
            ErrorData::invalid_params("time range out of bounds".to_string(), None)
        })?,
    };
    let inverted = match (from, until) {
        (PyroscopeTime::Absolute(from), PyroscopeTime::Absolute(until)) => from >= until,
        (PyroscopeTime::Relative(from), PyroscopeTime::Relative(until)) => from <= until,
        _ => false,
    };
    if inverted {
        return Err(ErrorData::invalid_params(
            "`from` must be before `until`".to_string(),
            None,
        ));
    }
    Ok(serde_json::json!({ "from": from.literal(), "to": until.literal() }))
}

/// The `where` stages for a Pyroscope selector `type{matchers}`. The
/// profile type's second `:` segment (or the whole id when it has none) is
/// the `sample.type`; `service_name` is the only label, with `=`, `!=`, `=~`
/// or `!~` (regexes anchored, as in Prometheus). Anything else is rejected.
fn profile_selector_where(selector: &str) -> Result<Vec<serde_json::Value>, ErrorData> {
    let invalid = |reason: String| {
        ErrorData::invalid_params(format!("invalid selector `{selector}`: {reason}"), None)
    };
    let selector = selector.trim();
    let (id, matchers) = match selector.split_once('{') {
        Some((id, rest)) => (
            id.trim(),
            rest.trim_end()
                .strip_suffix('}')
                .ok_or_else(|| invalid("missing closing `}`".to_string()))?,
        ),
        None => (selector, ""),
    };
    let sample_type = id
        .split(':')
        .nth(1)
        .filter(|segment| !segment.is_empty())
        .unwrap_or(id);
    let mut stages = Vec::new();
    if !sample_type.is_empty() {
        stages.push(where_stage("sample.type", "eq", sample_type));
    }
    let mut rest = matchers.trim();
    while !rest.is_empty() {
        let name_end = rest
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(rest.len());
        let (label, after) = rest.split_at(name_end);
        let after = after.trim_start();
        let (op, after) = ["!~", "=~", "!=", "="]
            .into_iter()
            .find_map(|op| after.strip_prefix(op).map(|after| (op, after.trim_start())))
            .ok_or_else(|| invalid(format!("expected an operator after `{label}`")))?;
        if label != "service_name" {
            return Err(invalid(format!(
                "unsupported label `{label}` (only `service_name` is supported)"
            )));
        }
        let (value, after) = quoted(after)
            .ok_or_else(|| invalid(format!("unterminated or unquoted value for `{label}`")))?;
        stages.push(match op {
            "=" => where_stage("service.name", "eq", &value),
            "!=" => where_stage("service.name", "ne", &value),
            "=~" => where_stage("service.name", "regex", &format!("^(?:{value})$")),
            _ => serde_json::json!({ "where": { "not": {
                "field": "service.name", "op": "regex", "value": format!("^(?:{value})$")
            } } }),
        });
        rest = after.trim_start();
        if let Some(next) = rest.strip_prefix(',') {
            rest = next.trim_start();
        } else if !rest.is_empty() {
            return Err(invalid(format!("unexpected `{rest}`")));
        }
    }
    Ok(stages)
}

fn where_stage(field: &str, op: &str, value: &str) -> serde_json::Value {
    serde_json::json!({ "where": { "field": field, "op": op, "value": value } })
}

/// A leading double-quoted string (with `\` escapes) and the text after it.
fn quoted(text: &str) -> Option<(String, &str)> {
    let mut chars = text.strip_prefix('"')?.char_indices();
    let mut value = String::new();
    while let Some((i, c)) = chars.next() {
        match c {
            '"' => return Some((value, &text[i + 2..])),
            '\\' => value.push(chars.next()?.1),
            c => value.push(c),
        }
    }
    None
}

/// A flamegraph envelope in the Pyroscope render shape these tools have
/// always returned, `double` (with `leftTicks`/`rightTicks`, zero when empty)
/// for a diff, plus the IR's `truncated` flag.
fn flamebearer(
    flamegraph: Option<signaldb_sdk::types::FlamegraphResult>,
    query: String,
    diff: bool,
) -> serde_json::Value {
    let f = flamegraph.unwrap_or_else(|| signaldb_sdk::types::FlamegraphResult {
        names: Vec::new(),
        levels: Vec::new(),
        total: 0,
        max_self: 0,
        baseline_total: None,
        comparison_total: None,
        truncated: false,
        locations: Vec::new(),
    });
    let mut render = serde_json::json!({
        "flamebearer": {
            "names": f.names,
            "levels": f.levels,
            "numTicks": f.total,
            "maxSelf": f.max_self,
        },
        "metadata": {
            "format": if diff { "double" } else { "single" },
            "sampleRate": 100,
            "units": "samples",
            "name": query,
        },
        "truncated": f.truncated,
    });
    if diff {
        render["leftTicks"] = serde_json::json!(f.baseline_total.unwrap_or(0));
        render["rightTicks"] = serde_json::json!(f.comparison_total.unwrap_or(0));
    }
    render
}

/// The cell of `row` under column `name` in a `rows`/`table` response. The
/// server names columns physically (`sample.type` comes back as
/// `sample_type`), so `name` is the physical name.
fn cell<'a>(
    response: &signaldb_sdk::types::QueryIrResponse,
    row: &'a [serde_json::Value],
    name: &str,
) -> Option<&'a serde_json::Value> {
    let index = response.columns.iter().position(|c| c.name == name)?;
    row.get(index)
}

/// Profile types in the `/pyroscope/profile-types` shape, from the
/// `sample.type`/`sample.unit` grouping, sorted by id.
fn profile_types(response: &signaldb_sdk::types::QueryIrResponse) -> Vec<serde_json::Value> {
    let mut types: Vec<_> = response
        .rows
        .iter()
        .filter_map(|row| {
            let sample_type = cell(response, row, "sample_type")?
                .as_str()
                .filter(|t| !t.is_empty())?;
            let sample_unit = cell(response, row, "sample_unit")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            Some(serde_json::json!({
                "ID": format!("{sample_type}:{sample_type}:{sample_unit}"),
                "name": sample_type,
                "sampleType": sample_type,
                "sampleUnit": sample_unit,
            }))
        })
        .collect();
    types.sort_by(|a, b| a["ID"].as_str().cmp(&b["ID"].as_str()));
    types
}

/// The most profiles `profiles_for_trace` lists, newest first.
const PROFILES_FOR_TRACE_LIMIT: u64 = 1_000;

/// The `profiles` fields a `profiles_for_trace` summary is built from.
const PROFILE_SUMMARY_FIELDS: [&str; 7] = [
    "profile.id",
    "timestamp",
    "duration",
    "sample.type",
    "sample.unit",
    "service.name",
    "span.id",
];

/// Profile rows in the `/api/profiles/trace/{id}` summary shape.
fn profile_summaries(response: &signaldb_sdk::types::QueryIrResponse) -> Vec<serde_json::Value> {
    response
        .rows
        .iter()
        .map(|row| {
            let text = |name| {
                cell(response, row, name)
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_string()
            };
            let number = |name| match cell(response, row, name) {
                Some(serde_json::Value::Number(n)) => n.as_i64().unwrap_or(0).to_string(),
                Some(serde_json::Value::String(s)) if s.parse::<i64>().is_ok() => s.clone(),
                _ => "0".to_string(),
            };
            let mut summary = serde_json::json!({
                "profileID": text("profile_id"),
                "timeUnixNano": number("timestamp"),
                "durationNano": number("duration_nano"),
                "sampleType": text("sample_type"),
                "sampleUnit": text("sample_unit"),
                "serviceName": text("service_name"),
            });
            let span_id = text("span_id");
            if !span_id.is_empty() {
                summary["spanID"] = serde_json::json!(span_id);
            }
            summary
        })
        .collect()
}

/// Build the Query IR document `get_profile` submits: a `flamegraph`-enveloped
/// `profiles` query filtered to one `profile.id`, defaulting to the last 30
/// days when no `start`/`end` hint is given. Pure and synchronous, so it's
/// directly unit-testable without a router/session.
/// Convert optional unix-seconds bounds to the IR's nanosecond range strings,
/// falling back to `default_from` (a relative `"now-<duration>"` expression)
/// and `"now"` when a bound is absent. Shared by every tool that builds a
/// Query IR document from an optional `start`/`end` hint.
pub(crate) fn range_bounds_ns(
    start: Option<i64>,
    end: Option<i64>,
    default_from: &'static str,
) -> (String, String) {
    let range_from = start
        .map(|secs| secs.saturating_mul(1_000_000_000).to_string())
        .unwrap_or_else(|| default_from.to_string());
    let range_to = end
        .map(|secs| secs.saturating_mul(1_000_000_000).to_string())
        .unwrap_or_else(|| "now".to_string());
    (range_from, range_to)
}

fn profile_flamegraph_document(
    profile_id: &str,
    start: Option<i64>,
    end: Option<i64>,
) -> serde_json::Value {
    let (range_from, range_to) = range_bounds_ns(start, end, "now-30d");
    serde_json::json!({
        "irVersion": 1,
        "from": "profiles",
        "range": { "from": range_from, "to": range_to },
        "result": "flamegraph",
        "pipeline": [
            { "where": { "field": "profile.id", "op": "eq", "value": profile_id } }
        ]
    })
}

/// Extract the flamegraph from a `get_profile` query response, or a clean
/// "not found" error when no profile matched. `flamegraph` is `Some` for
/// every `result: "flamegraph"` response, including a zero-match one (see
/// the router's `QueryIrResponse.flamegraph` doc comment) — `get_profile`
/// filters on exactly one `profile.id`, so an empty flamegraph (`names`
/// carries nothing) means that id matched nothing, not that the field was
/// omitted. The generic `flamegraph` envelope has no dedicated 404 of its
/// own; this tool's not-found signal is its own interpretation of "empty",
/// specific to a single-ID lookup.
fn flamegraph_or_not_found(
    response: signaldb_sdk::types::QueryIrResponse,
) -> Result<signaldb_sdk::types::FlamegraphResult, ErrorData> {
    match response.flamegraph {
        Some(flamegraph) if !flamegraph.names.is_empty() => Ok(flamegraph),
        _ => Err(ErrorData::resource_not_found(
            "get_profile: not found".to_string(),
            None,
        )),
    }
}

/// Build the Query IR document `get_service_map` submits: a `graph`-enveloped
/// `traces` query (IR v8+), defaulting to the last hour. `service`/`depth`
/// set the top-level `focus`/`depth` scoping fields the `graph` envelope
/// reads (see `docs/users/querying-ir.md`'s graph section); `depth` is
/// included only alongside `service`, matching the envelope's own rule that
/// it is illegal without `focus`. Pure and synchronous, so it's directly
/// unit-testable without a router/session.
fn service_map_document(
    service: Option<&str>,
    depth: Option<i64>,
    start: Option<i64>,
    end: Option<i64>,
) -> serde_json::Value {
    let (range_from, range_to) = range_bounds_ns(start, end, "now-1h");
    let mut document = serde_json::json!({
        "irVersion": 8,
        "from": "traces",
        "range": { "from": range_from, "to": range_to },
        "result": "graph",
        "pipeline": [],
    });
    if let Some(service) = service {
        document["focus"] = serde_json::json!(service);
        document["depth"] = serde_json::json!(depth.unwrap_or(1));
    }
    document
}

/// Build `get_service_map`'s text summary: the busiest edges by call rate,
/// then the edges with the highest error rate (omitted when none error),
/// naming both endpoints by their display `name` — external dependencies by
/// the same name the graph gives them, never their internal node `id`.
fn service_map_summary(graph: &signaldb_sdk::types::ServiceGraph) -> String {
    if graph.nodes.is_empty() {
        return "No service traffic in this window.".to_string();
    }
    if graph.edges.is_empty() {
        return "No service-to-service calls in this window.".to_string();
    }

    let name_of = |id: &str| -> String {
        graph
            .nodes
            .iter()
            .find(|node| node.id == id)
            .map(|node| node.name.clone())
            .unwrap_or_else(|| id.to_string())
    };

    let mut lines = vec!["Busiest edges:".to_string()];
    let mut busiest: Vec<&signaldb_sdk::types::GraphEdge> = graph.edges.iter().collect();
    busiest.sort_by(|a, b| b.rate.total_cmp(&a.rate));
    for edge in busiest.iter().take(3) {
        lines.push(format!(
            "- {} → {}: {:.2} req/s",
            name_of(&edge.source),
            name_of(&edge.target),
            edge.rate
        ));
    }

    let mut by_error: Vec<&signaldb_sdk::types::GraphEdge> = graph
        .edges
        .iter()
        .filter(|edge| edge.error_rate > 0.0)
        .collect();
    if !by_error.is_empty() {
        by_error.sort_by(|a, b| b.error_rate.total_cmp(&a.error_rate));
        lines.push("Highest-error edges:".to_string());
        for edge in by_error.iter().take(3) {
            lines.push(format!(
                "- {} → {}: {:.0}% errors",
                name_of(&edge.source),
                name_of(&edge.target),
                edge.error_rate * 100.0
            ));
        }
    }

    if let Some(dropped) = graph.dropped_nodes.filter(|count| *count > 0) {
        lines.push(format!(
            "{dropped} node(s) dropped by the server-side node cap."
        ));
    }

    lines.join("\n")
}

/// Build the Query IR document `search_trace_groups` submits: the same
/// grouped RED-metrics aggregate the UI's traces-tab group table builds
/// (`src/ui/src/api/traceGroups.ts`'s `buildGroupDoc`), always sorted by
/// count descending — this tool has no user-selectable sort. At
/// `GroupGrain::Traces` a root-span predicate restricts the scan to one
/// record per trace, so `count` counts traces and the percentiles measure
/// end-to-end trace duration; `GroupGrain::Spans` counts every matching span
/// instead. Pure and synchronous, so it's directly unit-testable without a
/// router/session.
fn trace_group_document(
    group_by: &[String],
    grain: GroupGrain,
    start: Option<i64>,
    end: Option<i64>,
    limit: i32,
) -> serde_json::Value {
    let (range_from, range_to) = range_bounds_ns(start, end, "now-1h");

    let mut pipeline = Vec::new();
    if grain.is_traces() {
        pipeline.push(serde_json::json!({
            "where": {
                "field": "parent_span_id",
                "op": "eq",
                "value": "0000000000000000"
            }
        }));
    }
    pipeline.push(serde_json::json!({
        "aggregate": {
            "by": group_by,
            "aggs": [
                { "fn": "count", "as": "n" },
                {
                    "fn": "count",
                    "as": "errors",
                    "where": {
                        "field": "status.code",
                        "op": "regex",
                        "value": "(?i)error"
                    }
                },
                { "fn": "quantile", "of": "duration", "arg": 0.5, "as": "p50" },
                { "fn": "quantile", "of": "duration", "arg": 0.95, "as": "p95" },
                { "fn": "max", "of": "start_time_unix_nano", "as": "last" }
            ]
        }
    }));
    pipeline.push(serde_json::json!({ "order": [{ "of": "n", "dir": "desc" }] }));
    // One more than requested, so truncation is detectable, mirroring the
    // UI's `GROUP_BUDGET + 1`.
    pipeline.push(serde_json::json!({ "limit": limit.saturating_add(1) }));

    serde_json::json!({
        "irVersion": 1,
        "from": "traces",
        "range": { "from": range_from, "to": range_to },
        "result": "table",
        "pipeline": pipeline
    })
}

/// Decode a `search_trace_groups` Query IR `table` response into the RED
/// metrics group list, mirroring `groupsFromIrResponse`
/// (`src/ui/src/api/traceGroups.ts`): each row's cells are read
/// positionally — the grouping dimensions first, then count/errors/p50/p95/
/// last in the order `trace_group_document`'s aggregate declared them. A
/// missing or non-numeric measure cell decodes to `0`; a `null` dimension
/// cell stays JSON `null`. `truncated` is set from the row count *before*
/// slicing to `limit`.
fn trace_groups_from_response(
    response: signaldb_sdk::types::QueryIrResponse,
    dimension_count: usize,
    limit: usize,
) -> serde_json::Value {
    fn as_int_or_zero(cell: Option<&serde_json::Value>) -> serde_json::Value {
        match cell.and_then(|v| v.as_i64().or_else(|| v.as_f64().map(|f| f as i64))) {
            Some(n) => serde_json::json!(n),
            None => serde_json::json!(0),
        }
    }
    fn as_ms_or_zero(cell: Option<&serde_json::Value>) -> f64 {
        cell.and_then(|v| v.as_f64()).unwrap_or(0.0) / 1_000_000.0
    }

    let rows = response.rows;
    let truncated = rows.len() > limit;
    let groups: Vec<serde_json::Value> = rows
        .into_iter()
        .take(limit)
        .map(|cells| {
            let values: Vec<serde_json::Value> =
                cells.iter().take(dimension_count).cloned().collect();
            let last = cells
                .get(dimension_count + 4)
                .filter(|v| !v.is_null())
                .cloned()
                .unwrap_or_else(|| serde_json::json!(0));
            serde_json::json!({
                "values": values,
                "count": as_int_or_zero(cells.get(dimension_count)),
                "errors": as_int_or_zero(cells.get(dimension_count + 1)),
                "p50Ms": as_ms_or_zero(cells.get(dimension_count + 2)),
                "p95Ms": as_ms_or_zero(cells.get(dimension_count + 3)),
                "lastNs": last,
            })
        })
        .collect();
    serde_json::json!({ "groups": groups, "truncated": truncated })
}

/// Map a downstream router/SDK error onto an actionable MCP tool error, so
/// agents see "not found" / "invalid query" / "access denied" / "rate limited"
/// rather than an opaque transport failure.
fn map_sdk_err<E: std::fmt::Debug>(err: signaldb_sdk::Error<E>, what: &str) -> ErrorData {
    let status = err.status().map(|s| s.as_u16());
    let mapped = match status {
        Some(400) | Some(422) | Some(501) => {
            ErrorData::invalid_params(format!("{what}: invalid request: {err}"), None)
        }
        Some(401) => ErrorData::invalid_request(
            format!("{what}: credential expired or was revoked; re-authenticate the session"),
            None,
        ),
        Some(403) => ErrorData::invalid_request(
            format!("{what}: access denied for the requested tenant/dataset"),
            None,
        ),
        Some(404) => ErrorData::resource_not_found(format!("{what}: not found"), None),
        // Retries are exhausted by the time a 429 reaches here (the SDK's
        // policy absorbed the brief ones): report a distinct throttled error
        // naming the server-stated wait, with `retryAfterMs` in `data`.
        Some(429) => throttled_error(what, signaldb_sdk::retry::retry_after(&err)),
        _ => ErrorData::internal_error(format!("{what}: {err}"), None),
    };
    // Carry the downstream status so the audit wrapper classifies denied /
    // throttled / failed calls from data, not message text.
    match status {
        Some(status) => with_http_status(mapped, status),
        None => mapped,
    }
}

/// The distinct throttled tool error: message prefix `throttled:` plus a
/// structured `retryAfterMs` so an agent can wait or narrow the query. Kept
/// JSON-RPC-safe by reusing the internal-error code; distinctness is by
/// prefix and data (the audit wrapper classifies it as `throttled`).
fn throttled_error(what: &str, retry_after: Option<std::time::Duration>) -> ErrorData {
    let message = match retry_after {
        Some(wait) => format!(
            "throttled: {what} was rate limited; the server asked to retry in {}s",
            wait.as_secs_f64().ceil() as u64
        ),
        None => format!("throttled: {what} was rate limited; retry shortly"),
    };
    ErrorData::internal_error(
        message,
        Some(serde_json::json!({
            "retryAfterMs": retry_after.map(|w| w.as_millis() as u64),
        })),
    )
}

/// Map a management-API error to an MCP error, keeping the router's typed
/// `error` text on a `403` so a model learns *why* it was denied — the
/// message names the required role or `tenant:manage` scope; other statuses
/// fall back to [`map_sdk_err`].
fn map_manage_err(
    err: signaldb_sdk::Error<signaldb_sdk::types::ManageError>,
    what: &str,
) -> ErrorData {
    match err {
        signaldb_sdk::Error::ErrorResponse(response) if response.status().as_u16() == 403 => {
            let body = response.into_inner();
            with_http_status(
                ErrorData::invalid_request(format!("{what}: access denied: {}", body.error), None),
                403,
            )
        }
        other => map_sdk_err(other, what),
    }
}

/// The `QueryIrRequest` fields with neither `Option<_>` nor `#[serde(default)]`
/// (see `src/signaldb-sdk/src/generated.rs`) — a document missing any of
/// these fails to deserialize.
const QUERY_IR_REQUIRED_FIELDS: &[&str] = &["irVersion", "from", "range", "result"];

/// Turn a `QueryIrRequest` deserialization failure into a message that names
/// every missing required top-level field in one shot, not just the first
/// one serde reports — so a model doesn't burn a call per field.
fn query_ir_parse_error(query: &serde_json::Value, e: serde_json::Error) -> String {
    let missing: Vec<&str> = match query.as_object() {
        Some(obj) => QUERY_IR_REQUIRED_FIELDS
            .iter()
            .copied()
            .filter(|key| !obj.contains_key(*key))
            .collect(),
        None => QUERY_IR_REQUIRED_FIELDS.to_vec(),
    };
    if missing.is_empty() {
        // The SDK's untagged enums report only "did not match any variant";
        // the native parser names the offending key or operator (#2204).
        let e = serde_json::from_value::<query_ir::Document>(query.clone())
            .err()
            .map_or_else(|| e.to_string(), |native| native.to_string());
        let message = format!("invalid IR document: {e}");
        let hint = docs::query_ir_section_hint(&message);
        format!("{message}{hint}")
    } else {
        format!(
            "invalid IR document: {e} (missing required field{}: {}; see get_skill(\"query-ir/document\"))",
            if missing.len() == 1 { "" } else { "s" },
            missing.join(", ")
        )
    }
}

/// Point a rejected `query_ir` document at the reference section that covers
/// what the router objected to.
fn with_query_ir_section_hint(mut err: ErrorData) -> ErrorData {
    if err.code == rmcp::model::ErrorCode::INVALID_PARAMS {
        let hint = docs::query_ir_section_hint(&err.message);
        err.message = format!("{}{hint}", err.message).into();
    }
    err
}

/// Map a schema-API error to an MCP error, keeping the router's typed body
/// (`error` plus per-path validation `errors`) in the message so a model can
/// fix an invalid registry document; other failures fall back to
/// [`map_sdk_err`].
fn map_schema_err(
    err: signaldb_sdk::Error<signaldb_sdk::types::SchemaError>,
    what: &str,
) -> ErrorData {
    let signaldb_sdk::Error::ErrorResponse(response) = err else {
        return map_sdk_err(err.into_untyped(), what);
    };
    let status = response.status().as_u16();
    let retry_after = signaldb_sdk::retry::retry_after_from_headers(response.headers());
    let body = response.into_inner();
    let mut message = format!("{what}: {}", body.error);
    if !body.errors.is_empty() {
        let details: Vec<String> = body
            .errors
            .iter()
            .map(|e| format!("{}: {}", e.path, e.message))
            .collect();
        message.push_str(" [");
        message.push_str(&details.join("; "));
        message.push(']');
    }
    status_to_error(status, what, message, retry_after)
}

/// Map a processors-API error to an MCP error, keeping the router's typed
/// body (`error` plus positional compile `errors`) in the message so a model
/// can fix an invalid OTTL statement; other failures fall back to
/// [`map_sdk_err`].
fn map_processor_err(
    err: signaldb_sdk::Error<signaldb_sdk::types::ProcessorError>,
    what: &str,
) -> ErrorData {
    let signaldb_sdk::Error::ErrorResponse(response) = err else {
        return map_sdk_err(err.into_untyped(), what);
    };
    let status = response.status().as_u16();
    let retry_after = signaldb_sdk::retry::retry_after_from_headers(response.headers());
    let body = response.into_inner();
    let mut message = format!("{what}: {}", body.error);
    if !body.errors.is_empty() {
        let details: Vec<String> = body
            .errors
            .iter()
            .map(|e| format!("statement {}: {}", e.statement, e.message))
            .collect();
        message.push_str(" [");
        message.push_str(&details.join("; "));
        message.push(']');
    }
    status_to_error(status, what, message, retry_after)
}

/// Map an error carrying the router's shared `ApiErrorBody` envelope (the
/// query and eval-sets APIs) to an MCP error, keeping its `error` text in the
/// message so a model can fix the request (an invalid IR document, a bad
/// eval set name, duplicate case ids, a taken name); other failures fall
/// back to [`map_sdk_err`].
fn map_api_error_body(
    err: signaldb_sdk::Error<signaldb_sdk::types::ApiErrorBody>,
    what: &str,
) -> ErrorData {
    let signaldb_sdk::Error::ErrorResponse(response) = err else {
        return map_sdk_err(err.into_untyped(), what);
    };
    let status = response.status().as_u16();
    let header_wait = signaldb_sdk::retry::retry_after_from_headers(response.headers());
    let body = response.into_inner();
    let retry_after = body
        .retry_after_ms
        .and_then(|ms| u64::try_from(ms).ok())
        .map(std::time::Duration::from_millis)
        .or(header_wait);
    // Problems the router listed one by one (e.g. an upload's invalid rows).
    let details: String = body
        .details
        .iter()
        .flatten()
        .map(|d| match (d.row, &d.column) {
            (Some(row), Some(column)) => format!("\n- row {row}, `{column}`: {}", d.reason),
            (Some(row), None) => format!("\n- row {row}: {}", d.reason),
            (None, _) => format!("\n- {}", d.reason),
        })
        .collect();
    status_to_error(
        status,
        what,
        format!("{what}: {}{details}", body.error),
        retry_after,
    )
}

/// The status mapping shared by the typed-body mappers: `message` carries
/// the router's error text, except on a `401` (a fixed re-authenticate hint)
/// and a `429` (the throttled error, naming `retry_after`).
fn status_to_error(
    status: u16,
    what: &str,
    message: String,
    retry_after: Option<std::time::Duration>,
) -> ErrorData {
    let mapped = match status {
        400 | 413 | 422 | 501 => ErrorData::invalid_params(message, None),
        401 => ErrorData::invalid_request(
            format!("{what}: credential expired or was revoked; re-authenticate the session"),
            None,
        ),
        403 | 409 => ErrorData::invalid_request(message, None),
        404 => ErrorData::resource_not_found(message, None),
        429 => throttled_error(what, retry_after),
        _ => ErrorData::internal_error(message, None),
    };
    with_http_status(mapped, status)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::header::AUTHORIZATION;
    use axum::http::request::Builder as RequestBuilder;

    // profile-payload-access task 4.1 — `get_profile`'s pure request/response
    // logic, tested directly since it needs no router/session: the tool
    // method itself (`Extension<Parts>` + `RequestContext`) can only be
    // exercised through a real transport, which the in-memory duplex
    // transport used elsewhere in this crate's tests does not populate with
    // HTTP `Parts` — the same limitation `get_trace` has (it has no
    // live-invocation test either). `profile_flamegraph_document` and
    // `flamegraph_or_not_found` are extracted specifically so the request
    // shape and the not-found branch are still directly verifiable.

    #[test]
    fn profile_flamegraph_document_defaults_to_the_last_30_days() {
        let doc = profile_flamegraph_document("abc123", None, None);
        assert_eq!(doc["range"]["from"], "now-30d");
        assert_eq!(doc["range"]["to"], "now");
        assert_eq!(doc["from"], "profiles");
        assert_eq!(doc["result"], "flamegraph");
    }

    #[test]
    fn profile_flamegraph_document_converts_start_end_hints_to_nanoseconds() {
        let doc = profile_flamegraph_document("abc123", Some(10), Some(20));
        assert_eq!(doc["range"]["from"], "10000000000");
        assert_eq!(doc["range"]["to"], "20000000000");
    }

    #[test]
    fn profile_flamegraph_document_filters_by_profile_id() {
        let doc = profile_flamegraph_document("abc123", None, None);
        let leaf = &doc["pipeline"][0]["where"];
        assert_eq!(leaf["field"], "profile.id");
        assert_eq!(leaf["op"], "eq");
        assert_eq!(leaf["value"], "abc123");
    }

    fn query_ir_response(body: serde_json::Value) -> signaldb_sdk::types::QueryIrResponse {
        serde_json::from_value(body).expect("response parses")
    }

    #[test]
    fn flamegraph_or_not_found_returns_the_flamegraph_when_present() {
        let response = query_ir_response(serde_json::json!({
            "result": "flamegraph",
            "window": { "start_ns": 0, "end_ns": 1 },
            "flamegraph": {
                "names": ["main"], "levels": [[0, 10, 10, 0]],
                "total": 10, "max_self": 10, "truncated": false, "locations": [null]
            }
        }));
        let flamegraph = flamegraph_or_not_found(response).expect("flamegraph is present");
        assert_eq!(flamegraph.total, 10);
        assert_eq!(flamegraph.names, vec!["main".to_string()]);
    }

    /// The realistic not-found case: the router always sets `flamegraph:
    /// Some(..)` for a `result: "flamegraph"` response, even when the
    /// filtered `profile.id` matched nothing — so `Some` with empty `names`
    /// is what `get_profile` actually sees for a missing profile, not `None`.
    #[test]
    fn flamegraph_or_not_found_errors_when_the_flamegraph_is_empty() {
        let response = query_ir_response(serde_json::json!({
            "result": "flamegraph",
            "window": { "start_ns": 0, "end_ns": 1 },
            "flamegraph": {
                "names": [], "levels": [], "total": 0, "max_self": 0, "truncated": false,
                "locations": []
            }
        }));
        let err = flamegraph_or_not_found(response).expect_err("empty flamegraph means not found");
        assert!(err.message.contains("not found"), "got {}", err.message);
    }

    /// Defensive case: the field is absent entirely (e.g. an older or
    /// malformed response). Still treated as not-found rather than a panic.
    #[test]
    fn flamegraph_or_not_found_errors_when_the_field_is_absent() {
        let response = query_ir_response(serde_json::json!({
            "result": "flamegraph",
            "window": { "start_ns": 0, "end_ns": 1 }
        }));
        let err = flamegraph_or_not_found(response).expect_err("no flamegraph means not found");
        assert!(err.message.contains("not found"), "got {}", err.message);
    }

    // ---- `query_ir_parse_error` ----

    #[test]
    fn query_ir_parse_error_names_every_missing_required_field() {
        let query = serde_json::json!({ "irVersion": 2 });
        let e = serde_json::from_value::<signaldb_sdk::types::QueryIrRequest>(query.clone())
            .expect_err("missing fields should fail to parse");
        let message = query_ir_parse_error(&query, e);
        for field in ["from", "range", "result"] {
            assert!(message.contains(field), "expected `{field}` in {message}");
        }
        assert!(
            !message.contains("irVersion"),
            "irVersion was present, should not be listed as missing: {message}"
        );
        assert!(message.contains("query-ir"), "got {message}");
    }

    #[test]
    fn query_ir_parse_error_points_at_the_document_section() {
        let query = serde_json::json!({ "irVersion": 9 });
        let e = serde_json::from_value::<signaldb_sdk::types::QueryIrRequest>(query.clone())
            .expect_err("missing fields should fail to parse");
        let message = query_ir_parse_error(&query, e);
        assert!(message.contains("query-ir/document"), "got {message}");
    }

    #[test]
    fn a_rejected_query_ir_document_names_the_section_to_read() {
        let err = with_query_ir_section_hint(ErrorData::invalid_params(
            "query_ir: aggregate: unknown function 'median'",
            None,
        ));
        assert!(
            err.message
                .ends_with("(see get_skill(\"query-ir/aggregate\"))"),
            "got {}",
            err.message
        );
    }

    #[test]
    fn a_query_ir_server_error_gets_no_section_hint() {
        let err = with_query_ir_section_hint(ErrorData::internal_error("query_ir: boom", None));
        assert_eq!(err.message, "query_ir: boom");
    }

    #[test]
    fn the_query_ir_description_carries_the_minimal_example() {
        serde_json::from_str::<signaldb_sdk::types::QueryIrRequest>(docs::QUERY_IR_MINIMAL_EXAMPLE)
            .expect("the minimal example is a valid document");
        let tool = McpServer::tool_router()
            .list_all()
            .into_iter()
            .find(|tool| tool.name == "query_ir")
            .expect("query_ir is registered");
        let description = tool.description.expect("query_ir has a description");
        assert!(
            description.contains(docs::QUERY_IR_MINIMAL_EXAMPLE),
            "the description must quote docs::QUERY_IR_MINIMAL_EXAMPLE verbatim"
        );
    }

    /// A malformed stage gets the native parser's message, which names the
    /// bad key or operator, not the SDK's bare "did not match any variant".
    #[test]
    fn a_malformed_stage_error_names_what_is_wrong() {
        for (stage, expected) in [
            (
                serde_json::json!({ "where": { "field": "service.name", "op": "=", "value": "api" } }),
                "unknown variant `=`",
            ),
            (
                serde_json::json!({ "filter": { "field": "service.name", "op": "eq", "value": "api" } }),
                "unknown field `field`",
            ),
        ] {
            let query = serde_json::json!({
                "irVersion": 9, "from": "traces",
                "range": { "from": "now-1h", "to": "now" }, "result": "rows",
                "pipeline": [stage]
            });
            let e = serde_json::from_value::<signaldb_sdk::types::QueryIrRequest>(query.clone())
                .expect_err("the document should fail to parse");
            let message = query_ir_parse_error(&query, e);
            assert!(message.contains(expected), "got {message}");
            assert!(!message.contains("untagged enum"), "got {message}");
        }
    }

    #[test]
    fn query_ir_parse_error_keeps_serdes_message_for_a_bad_type() {
        let query = serde_json::json!({
            "irVersion": "not-a-number",
            "from": "traces",
            "range": { "from": "now-1h", "to": "now" },
            "result": "rows",
        });
        let e = serde_json::from_value::<signaldb_sdk::types::QueryIrRequest>(query.clone())
            .expect_err("wrong type should fail to parse");
        let serde_message = e.to_string();
        let message = query_ir_parse_error(&query, e);
        assert!(
            message.contains(&serde_message),
            "expected serde's own message in {message}"
        );
    }

    // ---- `search_trace_groups` (mirrors `src/ui/src/api/traceGroups.ts`) ----

    #[test]
    fn trace_group_document_at_traces_grain_scopes_to_root_spans() {
        let doc = trace_group_document(
            &["span.name".to_string()],
            GroupGrain::Traces,
            None,
            None,
            500,
        );
        assert_eq!(doc["from"], "traces");
        assert_eq!(doc["result"], "table");
        let scope = &doc["pipeline"][0]["where"];
        assert_eq!(scope["field"], "parent_span_id");
        assert_eq!(scope["op"], "eq");
        assert_eq!(scope["value"], "0000000000000000");

        let aggregate = &doc["pipeline"][1]["aggregate"];
        assert_eq!(aggregate["by"], serde_json::json!(["span.name"]));
        let aggs = aggregate["aggs"].as_array().expect("aggs is an array");
        assert_eq!(aggs.len(), 5);
        assert_eq!(aggs[0]["fn"], "count");
        assert_eq!(aggs[0]["as"], "n");
        assert_eq!(aggs[1]["fn"], "count");
        assert_eq!(aggs[1]["as"], "errors");
        assert_eq!(aggs[1]["where"]["field"], "status.code");
        assert_eq!(aggs[1]["where"]["op"], "regex");
        assert_eq!(aggs[1]["where"]["value"], "(?i)error");
        assert_eq!(aggs[2]["fn"], "quantile");
        assert_eq!(aggs[2]["of"], "duration");
        assert_eq!(aggs[2]["arg"], 0.5);
        assert_eq!(aggs[2]["as"], "p50");
        assert_eq!(aggs[3]["fn"], "quantile");
        assert_eq!(aggs[3]["arg"], 0.95);
        assert_eq!(aggs[3]["as"], "p95");
        assert_eq!(aggs[4]["fn"], "max");
        assert_eq!(aggs[4]["of"], "start_time_unix_nano");
        assert_eq!(aggs[4]["as"], "last");

        assert_eq!(
            doc["pipeline"][2]["order"],
            serde_json::json!([{ "of": "n", "dir": "desc" }])
        );
        assert_eq!(doc["pipeline"][3]["limit"], 501);
    }

    #[test]
    fn trace_group_document_at_spans_grain_omits_the_root_span_scope() {
        let doc = trace_group_document(
            &["span.name".to_string()],
            GroupGrain::Spans,
            None,
            None,
            500,
        );
        // No root-span `where` stage: the aggregate stage comes first.
        assert!(doc["pipeline"][0].get("aggregate").is_some());
        assert!(doc["pipeline"][0].get("where").is_none());
    }

    #[test]
    fn trace_group_document_reflects_custom_group_by_dimensions() {
        let dims = vec!["service.name".to_string(), "span.name".to_string()];
        let doc = trace_group_document(&dims, GroupGrain::Traces, None, None, 500);
        assert_eq!(
            doc["pipeline"][1]["aggregate"]["by"],
            serde_json::json!(["service.name", "span.name"])
        );
    }

    #[test]
    fn trace_group_document_limit_stage_is_limit_plus_one() {
        let doc = trace_group_document(
            &["span.name".to_string()],
            GroupGrain::Traces,
            None,
            None,
            42,
        );
        assert_eq!(doc["pipeline"][3]["limit"], 43);
    }

    #[test]
    fn trace_group_document_defaults_to_the_last_hour() {
        let doc = trace_group_document(
            &["span.name".to_string()],
            GroupGrain::Traces,
            None,
            None,
            500,
        );
        assert_eq!(doc["range"]["from"], "now-1h");
        assert_eq!(doc["range"]["to"], "now");
    }

    #[test]
    fn trace_group_document_converts_start_end_to_nanoseconds() {
        let doc = trace_group_document(
            &["span.name".to_string()],
            GroupGrain::Traces,
            Some(10),
            Some(20),
            500,
        );
        assert_eq!(doc["range"]["from"], "10000000000");
        assert_eq!(doc["range"]["to"], "20000000000");
    }

    #[test]
    fn service_map_document_defaults_to_the_last_hour_with_no_focus() {
        let doc = service_map_document(None, None, None, None);
        assert_eq!(doc["irVersion"], 8);
        assert_eq!(doc["from"], "traces");
        assert_eq!(doc["result"], "graph");
        assert_eq!(doc["range"]["from"], "now-1h");
        assert_eq!(doc["range"]["to"], "now");
        assert!(doc.get("focus").is_none());
        assert!(doc.get("depth").is_none());
    }

    #[test]
    fn service_map_document_sets_focus_and_depth() {
        let doc = service_map_document(Some("checkout"), Some(2), None, None);
        assert_eq!(doc["focus"], "checkout");
        assert_eq!(doc["depth"], 2);
    }

    #[test]
    fn service_map_document_defaults_depth_to_one_with_focus() {
        let doc = service_map_document(Some("checkout"), None, None, None);
        assert_eq!(doc["depth"], 1);
    }

    #[test]
    fn service_map_document_converts_start_end_hints_to_nanoseconds() {
        let doc = service_map_document(None, None, Some(10), Some(20));
        assert_eq!(doc["range"]["from"], "10000000000");
        assert_eq!(doc["range"]["to"], "20000000000");
    }

    fn graph_node(
        id: &str,
        name: &str,
        kind: signaldb_sdk::types::GraphNodeKind,
    ) -> signaldb_sdk::types::GraphNode {
        signaldb_sdk::types::GraphNode {
            dependency_kind: None,
            error_rate: None,
            id: id.to_string(),
            kind,
            name: name.to_string(),
            p95_ns: None,
            request_rate: None,
        }
    }

    fn graph_edge(
        source: &str,
        target: &str,
        rate: f64,
        error_rate: f64,
    ) -> signaldb_sdk::types::GraphEdge {
        signaldb_sdk::types::GraphEdge {
            count: (rate * 60.0) as i64,
            error_rate,
            p95_ns: None,
            rate,
            source: source.to_string(),
            target: target.to_string(),
        }
    }

    #[test]
    fn service_map_summary_reports_no_traffic_for_an_empty_graph() {
        let graph = signaldb_sdk::types::ServiceGraph {
            dropped_nodes: None,
            edges: vec![],
            nodes: vec![],
        };
        assert_eq!(
            service_map_summary(&graph),
            "No service traffic in this window."
        );
    }

    #[test]
    fn service_map_summary_reports_no_calls_when_nodes_have_no_edges() {
        let graph = signaldb_sdk::types::ServiceGraph {
            dropped_nodes: None,
            edges: vec![],
            nodes: vec![graph_node(
                "service:checkout",
                "checkout",
                signaldb_sdk::types::GraphNodeKind::Service,
            )],
        };
        assert_eq!(
            service_map_summary(&graph),
            "No service-to-service calls in this window."
        );
    }

    #[test]
    fn service_map_summary_names_busiest_and_highest_error_edges_by_display_name() {
        let graph = signaldb_sdk::types::ServiceGraph {
            dropped_nodes: Some(3),
            edges: vec![
                graph_edge("service:frontend", "service:checkout", 5.0, 0.0),
                graph_edge("service:checkout", "external:database:orders-db", 1.0, 0.5),
            ],
            nodes: vec![
                graph_node(
                    "service:frontend",
                    "frontend",
                    signaldb_sdk::types::GraphNodeKind::Service,
                ),
                graph_node(
                    "service:checkout",
                    "checkout",
                    signaldb_sdk::types::GraphNodeKind::Service,
                ),
                graph_node(
                    "external:database:orders-db",
                    "orders-db",
                    signaldb_sdk::types::GraphNodeKind::External,
                ),
            ],
        };
        let summary = service_map_summary(&graph);
        assert!(summary.contains("frontend → checkout"), "{summary}");
        assert!(
            summary.contains("checkout → orders-db"),
            "external node is named by its display name, not its id: {summary}"
        );
        assert!(summary.contains("Highest-error edges"), "{summary}");
        assert!(summary.contains("3 node(s) dropped"), "{summary}");
    }

    #[test]
    fn service_map_summary_omits_error_section_when_no_edge_errors() {
        let graph = signaldb_sdk::types::ServiceGraph {
            dropped_nodes: None,
            edges: vec![graph_edge("service:a", "service:b", 1.0, 0.0)],
            nodes: vec![
                graph_node(
                    "service:a",
                    "a",
                    signaldb_sdk::types::GraphNodeKind::Service,
                ),
                graph_node(
                    "service:b",
                    "b",
                    signaldb_sdk::types::GraphNodeKind::Service,
                ),
            ],
        };
        assert!(!service_map_summary(&graph).contains("Highest-error edges"));
    }

    #[test]
    fn trace_groups_from_response_decodes_dimensions_and_measures() {
        let response = query_ir_response(serde_json::json!({
            "result": "table",
            "window": { "start_ns": 0, "end_ns": 1 },
            "rows": [
                ["GET /", 12, 3, 50_000_000, 95_000_000, 1_700_000_000_000_000_000_u64],
            ]
        }));
        let value = trace_groups_from_response(response, 1, 500);
        assert_eq!(value["groups"][0]["values"], serde_json::json!(["GET /"]));
        assert_eq!(value["groups"][0]["count"], 12);
        assert_eq!(value["groups"][0]["errors"], 3);
        assert_eq!(value["groups"][0]["p50Ms"], 50.0);
        assert_eq!(value["groups"][0]["p95Ms"], 95.0);
        assert_eq!(
            value["groups"][0]["lastNs"],
            serde_json::json!(1_700_000_000_000_000_000_u64)
        );
        assert_eq!(value["truncated"], false);
    }

    #[test]
    fn trace_groups_from_response_marks_truncated_and_drops_the_extra_row() {
        let response = query_ir_response(serde_json::json!({
            "result": "table",
            "window": { "start_ns": 0, "end_ns": 1 },
            "rows": [
                ["a", 3, 0, 1_000_000, 2_000_000, 1],
                ["b", 2, 0, 1_000_000, 2_000_000, 2],
            ]
        }));
        let value = trace_groups_from_response(response, 1, 1);
        let groups = value["groups"].as_array().expect("groups is an array");
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0]["values"], serde_json::json!(["a"]));
        assert_eq!(value["truncated"], true);
    }

    #[test]
    fn trace_groups_from_response_treats_a_missing_measure_cell_as_zero() {
        let response = query_ir_response(serde_json::json!({
            "result": "table",
            "window": { "start_ns": 0, "end_ns": 1 },
            "rows": [
                ["a"],
            ]
        }));
        let value = trace_groups_from_response(response, 1, 500);
        assert_eq!(value["groups"][0]["count"], 0);
        assert_eq!(value["groups"][0]["errors"], 0);
        assert_eq!(value["groups"][0]["p50Ms"], 0.0);
        assert_eq!(value["groups"][0]["p95Ms"], 0.0);
    }

    #[test]
    fn trace_groups_from_response_decodes_a_null_dimension_as_json_null() {
        let response = query_ir_response(serde_json::json!({
            "result": "table",
            "window": { "start_ns": 0, "end_ns": 1 },
            "rows": [
                [null, 1, 0, 0, 0, 0],
            ]
        }));
        let value = trace_groups_from_response(response, 1, 500);
        assert_eq!(value["groups"][0]["values"], serde_json::json!([null]));
    }

    fn search_trace_groups_params(limit: i32) -> SearchTraceGroupsParams {
        SearchTraceGroupsParams {
            group_by: vec!["span.name".to_string()],
            grain: GroupGrain::Traces,
            start: None,
            end: None,
            limit,
            tenant: "acme".to_string(),
            dataset: "production".to_string(),
        }
    }

    #[tokio::test]
    // No mock router needed: a non-positive `limit` must be rejected before
    // any request is sent.
    async fn search_trace_groups_rejects_a_non_positive_limit() {
        let server = McpServer::new(
            "http://router.invalid".to_string(),
            std::time::Duration::from_secs(1),
        );

        let err = server
            .search_trace_groups(
                Parameters(search_trace_groups_params(0)),
                Extension(valid_parts()),
            )
            .await
            .expect_err("limit: 0 must be rejected, not silently clamped");

        assert!(err.message.contains("limit"), "got {}", err.message);
    }

    /// An unrecognized `grain` is rejected by deserialization itself — the
    /// field is a closed `GroupGrain` enum, not a hand-validated string.
    #[test]
    fn search_trace_groups_params_rejects_an_unrecognized_grain() {
        let err = serde_json::from_value::<SearchTraceGroupsParams>(serde_json::json!({
            "tenant": "acme",
            "dataset": "production",
            "grain": "Spans",
        }))
        .expect_err("an unrecognized grain must fail to deserialize");
        assert!(
            err.to_string().contains("traces") && err.to_string().contains("spans"),
            "got {err}"
        );
    }

    // ---- Pyroscope profile tools (change: pyroscope-openapi-parity) ----

    /// A `Parts` carrying a bearer credential, as if forwarded from a real
    /// session (mirrors the `server_info`/`completion` tests below).
    fn valid_parts() -> axum::http::request::Parts {
        RequestBuilder::new()
            .header(AUTHORIZATION, "Bearer valid-token")
            .body(())
            .expect("build request")
            .into_parts()
            .0
    }

    /// Spawn a one-shot mock router that asserts the request line starts
    /// with `expected_prefix`, replies with `body` as a 200 JSON response,
    /// and returns the base URL to point an `McpServer` at plus the task
    /// handle to await for a clean shutdown.
    async fn mock_json_router(
        expected_prefix: &'static str,
        body: &'static str,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock router");
        let addr = listener.local_addr().expect("mock router address");
        let handle = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept request");
            let mut request = [0_u8; 4096];
            let request_len = socket.read(&mut request).await.expect("read request");
            assert!(
                std::str::from_utf8(&request[..request_len])
                    .expect("request is UTF-8")
                    .starts_with(expected_prefix),
                "unexpected request, wanted prefix {expected_prefix:?}: {:?}",
                std::str::from_utf8(&request[..request_len])
            );
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .expect("write response headers");
            socket.write_all(body.as_bytes()).await.expect("write body");
        });
        (format!("http://{addr}"), handle)
    }

    fn text_json(result: &CallToolResult) -> serde_json::Value {
        let ContentBlock::Text(text) = &result.content[0] else {
            panic!("expected a text content block");
        };
        serde_json::from_str(&text.text).expect("tool result is JSON")
    }

    /// Like [`mock_json_router`], but returns the full raw HTTP request text
    /// (headers + body) it received instead of only asserting a prefix, so a
    /// test can inspect the JSON body the client actually sent — e.g. proving
    /// a parameter was forwarded rather than dropped.
    async fn mock_capturing_router(
        expected_prefix: &'static str,
        status: u16,
        response_body: &'static str,
    ) -> (String, tokio::task::JoinHandle<String>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock router");
        let addr = listener.local_addr().expect("mock router address");
        let handle = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept request");
            let mut request = [0_u8; 8192];
            let request_len = socket.read(&mut request).await.expect("read request");
            let request = std::str::from_utf8(&request[..request_len])
                .expect("request is UTF-8")
                .to_string();
            assert!(
                request.starts_with(expected_prefix),
                "unexpected request, wanted prefix {expected_prefix:?}: {request}"
            );
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        response_body.len()
                    )
                    .as_bytes(),
                )
                .await
                .expect("write response headers");
            socket
                .write_all(response_body.as_bytes())
                .await
                .expect("write body");
            request
        });
        (format!("http://{addr}"), handle)
    }

    /// Extract and parse the JSON body from a request captured by
    /// [`mock_capturing_router`].
    fn captured_json_body(request: &str) -> serde_json::Value {
        let body = request
            .split_once("\r\n\r\n")
            .map(|(_, body)| body)
            .expect("request has a body");
        serde_json::from_str(body).expect("request body is JSON")
    }

    #[tokio::test]
    async fn discover_profile_types_groups_profiles_by_sample_type_and_unit() {
        let (base_url, router) = mock_capturing_router(
            "POST /api/v1/query",
            200,
            r#"{"result":"table","window":{"start_ns":0,"end_ns":1},"columns":[{"name":"sample_type","type":"string"},{"name":"sample_unit","type":"string"},{"name":"profiles","type":"int64"}],"rows":[["samples","count",2],["cpu","nanoseconds",5],["","count",1]]}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        let result = server
            .discover_profile_types(
                Parameters(DiscoverProfileTypesParams {
                    from: Some("1700000000".to_string()),
                    until: None,
                    tenant: "acme".to_string(),
                    dataset: "production".to_string(),
                }),
                Extension(valid_parts()),
            )
            .await
            .expect("discover_profile_types succeeds");

        let document = captured_json_body(&router.await.expect("mock router task panicked"));
        assert_eq!(document["from"], "profiles");
        assert_eq!(document["result"], "table");
        assert_eq!(
            document["range"],
            serde_json::json!({"from": "1700000000000000000", "to": "now"})
        );
        assert_eq!(
            document["pipeline"][0]["aggregate"]["by"],
            serde_json::json!(["sample.type", "sample.unit"])
        );
        assert_eq!(
            text_json(&result),
            serde_json::json!([
                {"ID": "cpu:cpu:nanoseconds", "name": "cpu", "sampleType": "cpu", "sampleUnit": "nanoseconds"},
                {"ID": "samples:samples:count", "name": "samples", "sampleType": "samples", "sampleUnit": "count"}
            ])
        );
    }

    #[tokio::test]
    async fn discover_profile_types_without_a_window_reads_all_history() {
        let (base_url, router) = mock_capturing_router(
            "POST /api/v1/query",
            200,
            r#"{"result":"table","window":{"start_ns":0,"end_ns":1},"columns":[{"name":"sample_type","type":"string"},{"name":"sample_unit","type":"string"},{"name":"profiles","type":"int64"}],"rows":[]}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        server
            .discover_profile_types(
                Parameters(DiscoverProfileTypesParams {
                    from: None,
                    until: None,
                    tenant: "acme".to_string(),
                    dataset: "production".to_string(),
                }),
                Extension(valid_parts()),
            )
            .await
            .expect("discover_profile_types succeeds");

        let document = captured_json_body(&router.await.expect("mock router task panicked"));
        assert_eq!(
            document["range"],
            serde_json::json!({"from": "0", "to": "now"})
        );
    }

    #[tokio::test]
    async fn search_profiles_renders_the_ir_flamegraph_as_a_flamebearer() {
        let (base_url, router) = mock_capturing_router(
            "POST /api/v1/query",
            200,
            r#"{"result":"flamegraph","window":{"start_ns":0,"end_ns":1},"flamegraph":{"names":["total"],"levels":[[0,10,0,0]],"total":10,"max_self":10,"truncated":false,"locations":[null]}}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        let result = server
            .search_profiles(
                Parameters(SearchProfilesParams {
                    query: r#"process_cpu:cpu:nanoseconds{service_name="checkout"}"#.to_string(),
                    from: Some("now-1h".to_string()),
                    until: None,
                    tenant: "acme".to_string(),
                    dataset: "production".to_string(),
                }),
                Extension(valid_parts()),
            )
            .await
            .expect("search_profiles succeeds");

        let document = captured_json_body(&router.await.expect("mock router task panicked"));
        assert_eq!(document["result"], "flamegraph");
        assert_eq!(
            document["range"],
            serde_json::json!({"from": "now-3600s", "to": "now"})
        );
        assert_eq!(
            document["pipeline"],
            serde_json::json!([
                { "where": { "field": "sample.type", "op": "eq", "value": "cpu" } },
                { "where": { "field": "service.name", "op": "eq", "value": "checkout" } }
            ])
        );
        let flamegraph = text_json(&result);
        assert_eq!(flamegraph["flamebearer"]["numTicks"], 10);
        assert_eq!(
            flamegraph["flamebearer"]["levels"],
            serde_json::json!([[0, 10, 0, 0]])
        );
        assert_eq!(flamegraph["metadata"]["format"], "single");
        assert_eq!(flamegraph["truncated"], false);
        assert!(flamegraph.get("leftTicks").is_none());
    }

    #[tokio::test]
    async fn compare_profiles_sends_the_left_range_as_the_baseline() {
        let (base_url, router) = mock_capturing_router(
            "POST /api/v1/query",
            200,
            r#"{"result":"flamegraph","window":{"start_ns":0,"end_ns":1},"flamegraph":{"names":["total"],"levels":[[0,5,5,0,10,10,0]],"total":15,"max_self":10,"baseline_total":5,"comparison_total":10,"truncated":false,"locations":[null]}}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        let result = server
            .compare_profiles(
                Parameters(CompareProfilesParams {
                    query: "cpu".to_string(),
                    left_from: Some("now-2h".to_string()),
                    left_until: Some("now-1h".to_string()),
                    right_from: Some("now-1h".to_string()),
                    right_until: Some("now".to_string()),
                    tenant: "acme".to_string(),
                    dataset: "production".to_string(),
                }),
                Extension(valid_parts()),
            )
            .await
            .expect("compare_profiles succeeds");

        let document = captured_json_body(&router.await.expect("mock router task panicked"));
        assert_eq!(document["irVersion"], 13);
        assert_eq!(
            document["range"],
            serde_json::json!({"from": "now-3600s", "to": "now"})
        );
        assert_eq!(
            document["baseline"],
            serde_json::json!({"from": "now-7200s", "to": "now-3600s"})
        );
        let diff = text_json(&result);
        assert_eq!(diff["leftTicks"], 5);
        assert_eq!(diff["rightTicks"], 10);
        assert_eq!(diff["metadata"]["format"], "double");
        assert_eq!(diff["flamebearer"]["numTicks"], 15);
    }

    #[tokio::test]
    async fn profiles_for_trace_rejects_a_non_hex_trace_id() {
        let server = McpServer::new(
            "http://127.0.0.1:9".to_string(),
            std::time::Duration::from_secs(1),
        );
        for trace_id in ["", "abc-123", "zz"] {
            let err = server
                .profiles_for_trace(
                    Parameters(ProfilesForTraceParams {
                        trace_id: trace_id.to_string(),
                        tenant: "acme".to_string(),
                        dataset: "production".to_string(),
                    }),
                    Extension(valid_parts()),
                )
                .await
                .expect_err("a non-hex trace id is rejected before any request");
            assert_eq!(
                err.code,
                rmcp::model::ErrorCode::INVALID_PARAMS,
                "{trace_id:?}"
            );
        }
    }

    #[tokio::test]
    async fn profiles_for_trace_reads_profile_rows_for_the_trace() {
        let (base_url, router) = mock_capturing_router(
            "POST /api/v1/query",
            200,
            r#"{"result":"rows","window":{"start_ns":0,"end_ns":1},"columns":[{"name":"profile_id","type":"string"},{"name":"timestamp","type":"timestamp_ns"},{"name":"duration_nano","type":"int64"},{"name":"sample_type","type":"string"},{"name":"sample_unit","type":"string"},{"name":"service_name","type":"string"},{"name":"span_id","type":"string"}],"rows":[["p1","1",2,"cpu","nanoseconds","checkout",null]]}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        let result = server
            .profiles_for_trace(
                Parameters(ProfilesForTraceParams {
                    trace_id: "ABC123".to_string(),
                    tenant: "acme".to_string(),
                    dataset: "production".to_string(),
                }),
                Extension(valid_parts()),
            )
            .await
            .expect("profiles_for_trace succeeds");

        let document = captured_json_body(&router.await.expect("mock router task panicked"));
        assert_eq!(document["result"], "rows");
        assert_eq!(
            document["pipeline"],
            serde_json::json!([
                { "where": { "field": "trace.id", "op": "eq", "value": "abc123" } },
                { "order": [{ "of": "timestamp", "dir": "desc" }] },
                { "limit": 1000 }
            ])
        );
        assert_eq!(
            text_json(&result),
            serde_json::json!([{
                "profileID": "p1", "timeUnixNano": "1", "durationNano": "2",
                "sampleType": "cpu", "sampleUnit": "nanoseconds", "serviceName": "checkout"
            }])
        );
    }

    #[test]
    fn pyroscope_windows_default_and_convert_their_bounds() {
        let hour = 3_600;
        let now = PyroscopeTime::Relative(0);
        let window = |from, until| pyroscope_range(from, until, hour, now);
        assert_eq!(
            window(None, Some(" ")).unwrap(),
            serde_json::json!({"from": "now-3600s", "to": "now"})
        );
        assert_eq!(
            window(Some("1700000000"), None).unwrap(),
            serde_json::json!({"from": "1700000000000000000", "to": "now"})
        );
        assert_eq!(
            window(None, Some("1700000000123")).unwrap(),
            serde_json::json!({"from": "1699996400123000000", "to": "1700000000123000000"})
        );
        assert_eq!(
            window(None, Some("now-2h")).unwrap(),
            serde_json::json!({"from": "now-10800s", "to": "now-7200s"})
        );
        assert_eq!(
            pyroscope_range(None, None, hour, PyroscopeTime::Relative(hour)).unwrap(),
            serde_json::json!({"from": "now-7200s", "to": "now-3600s"})
        );
    }

    #[test]
    fn inverted_or_unparseable_pyroscope_windows_are_invalid_params() {
        let now = PyroscopeTime::Relative(0);
        for (from, until) in [
            (Some("now-1h"), Some("now-2h")),
            (Some("1700000100"), Some("1700000000")),
            (Some("now"), Some("now")),
            (Some("yesterday"), None),
            (Some("99999999999999999"), None),
            (Some("now-99999999999999999d"), None),
        ] {
            let err = pyroscope_range(from, until, 3_600, now).unwrap_err();
            assert_eq!(
                err.code,
                rmcp::model::ErrorCode::INVALID_PARAMS,
                "{from:?} {until:?}"
            );
        }
    }

    #[test]
    fn selectors_translate_the_profile_type_and_service_name_matchers() {
        assert_eq!(
            profile_selector_where("cpu").unwrap(),
            vec![where_stage("sample.type", "eq", "cpu")]
        );
        assert!(profile_selector_where("  ").unwrap().is_empty());
        assert_eq!(
            profile_selector_where(r#"process_cpu:cpu:nanoseconds{service_name!="api"}"#).unwrap(),
            vec![
                where_stage("sample.type", "eq", "cpu"),
                where_stage("service.name", "ne", "api")
            ]
        );
        assert_eq!(
            profile_selector_where(r#"{service_name=~"api.*"}"#).unwrap(),
            vec![where_stage("service.name", "regex", "^(?:api.*)$")]
        );
        assert_eq!(
            profile_selector_where(r#"{service_name!~"a,b"}"#).unwrap(),
            vec![serde_json::json!({ "where": { "not": {
                "field": "service.name", "op": "regex", "value": "^(?:a,b)$"
            } } })]
        );
    }

    #[test]
    fn unsupported_or_malformed_selectors_are_invalid_params() {
        for (selector, named) in [
            (r#"cpu{env="prod"}"#, "env"),
            (r#"cpu{service_name="api""#, "}"),
            (r#"cpu{service_name>"api"}"#, "service_name"),
            (r#"cpu{service_name="api}"#, "unterminated"),
        ] {
            let err = profile_selector_where(selector).unwrap_err();
            assert_eq!(
                err.code,
                rmcp::model::ErrorCode::INVALID_PARAMS,
                "{selector}"
            );
            assert!(err.message.contains(named), "{selector}: {}", err.message);
        }
    }

    #[tokio::test]
    async fn compare_profiles_renders_an_empty_diff_as_double() {
        let (base_url, router) = mock_capturing_router(
            "POST /api/v1/query",
            200,
            r#"{"result":"flamegraph","window":{"start_ns":0,"end_ns":1},"flamegraph":{"names":[],"levels":[],"total":0,"max_self":0,"truncated":true,"locations":[]}}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        let result = server
            .compare_profiles(
                Parameters(CompareProfilesParams {
                    query: "cpu".to_string(),
                    left_from: None,
                    left_until: None,
                    right_from: None,
                    right_until: None,
                    tenant: "acme".to_string(),
                    dataset: "production".to_string(),
                }),
                Extension(valid_parts()),
            )
            .await
            .expect("compare_profiles succeeds");

        let document = captured_json_body(&router.await.expect("mock router task panicked"));
        assert_eq!(
            document["range"],
            serde_json::json!({"from": "now-3600s", "to": "now"})
        );
        assert_eq!(
            document["baseline"],
            serde_json::json!({"from": "now-7200s", "to": "now-3600s"})
        );
        let diff = text_json(&result);
        assert_eq!(diff["metadata"]["format"], "double");
        assert_eq!(diff["leftTicks"], 0);
        assert_eq!(diff["rightTicks"], 0);
        assert_eq!(diff["truncated"], true);
    }

    const DESCRIBE_FIELDS_RESPONSE: &str = r#"{"result":"metadata","window":{"start_ns":0,"end_ns":1},"metadata":{"kind":"fields","fields":[],"truncated":false,"cost":{"mode":"metadata","window_scoped":false,"sampled":false,"approximate":false,"partial":false}}}"#;

    /// A `describe: fields` answer for `traces` as the server lists it: declared
    /// intrinsics carry no level, keys the type authority has typed are
    /// `authority` with a level, a key typed at two levels is listed with
    /// source-aware qualifiers, and an untyped key is observed with no level.
    const TRACE_FIELDS_RESPONSE: &str = r#"{"result":"metadata","window":{"start_ns":0,"end_ns":1},"metadata":{"kind":"fields","truncated":false,
        "cost":{"mode":"metadata","window_scoped":false,"sampled":false,"approximate":false,"partial":false},
        "fields":[
          {"name":"trace_id","type":"string","filterable":true,"origin":"declared"},
          {"name":"duration","type":"duration_ns","filterable":true,"origin":"declared"},
          {"name":"service.name","type":"string","filterable":true,"origin":"authority","level":"resource"},
          {"name":"http.route","type":"string","filterable":true,"origin":"authority","level":"record"},
          {"name":"resource.env","type":"string","filterable":true,"origin":"authority","level":"resource"},
          {"name":"span.env","type":"string","filterable":true,"origin":"authority","level":"record"},
          {"name":"untyped.key","type":"string","filterable":true,"origin":"observed"}
        ]}}"#;

    fn attributes_params(
        signal: Signal,
        tag: Option<&str>,
        scope: Option<TraceTagScope>,
    ) -> DiscoverAttributesParams {
        DiscoverAttributesParams {
            signal,
            tag: tag.map(str::to_string),
            scope,
            from: default_discovery_from(),
            to: default_discovery_to(),
            limit: None,
            sample: false,
            tenant: "acme".to_string(),
            dataset: "production".to_string(),
        }
    }

    /// Runs `discover_attributes` against a capturing router that answers with
    /// `status` and `body`; returns the tool result and the raw request.
    async fn call_discover_attributes(
        params: DiscoverAttributesParams,
        status: u16,
        body: &'static str,
    ) -> (Result<CallToolResult, ErrorData>, String) {
        let (base_url, router) = mock_capturing_router("POST /api/v1/query", status, body).await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));
        let result = server
            .discover_attributes(Parameters(params), Extension(valid_parts()))
            .await;
        (result, router.await.expect("mock router task panicked"))
    }

    /// The names a `discover_attributes` call returned.
    fn listed_names(result: &CallToolResult) -> Vec<String> {
        text_json(result)["metadata"]["fields"]
            .as_array()
            .expect("fields")
            .iter()
            .map(|f| f["name"].as_str().expect("name").to_string())
            .collect()
    }

    /// The IR document a discovery tool sent, asserting it is a version-4
    /// `describe` over the default one-hour range.
    fn sent_describe(request: &str, source: &str) -> serde_json::Value {
        let body = captured_json_body(request);
        assert_eq!(body["irVersion"], 4);
        assert_eq!(body["from"], source);
        assert_eq!(body["result"], "metadata");
        assert_eq!(
            body["range"],
            serde_json::json!({"from": "now-1h", "to": "now"})
        );
        body["pipeline"][0]["describe"].clone()
    }

    #[tokio::test]
    async fn discover_attributes_without_a_tag_describes_each_signals_fields() {
        for (signal, source) in [
            (Signal::Traces, "traces"),
            (Signal::Logs, "logs"),
            (Signal::Metrics, "metrics"),
            (Signal::Profiles, "profiles"),
        ] {
            let (result, request) = call_discover_attributes(
                attributes_params(signal, None, None),
                200,
                DESCRIBE_FIELDS_RESPONSE,
            )
            .await;
            result.expect("discover_attributes succeeds");
            assert_eq!(
                sent_describe(&request, source),
                serde_json::json!({"target": "fields"})
            );
        }
    }

    #[tokio::test]
    async fn discover_attributes_with_a_tag_describes_values_and_only_samples_on_request() {
        let (result, request) = call_discover_attributes(
            attributes_params(Signal::Traces, Some("service.name"), None),
            200,
            DESCRIBE_FIELDS_RESPONSE,
        )
        .await;
        result.expect("discover_attributes succeeds");
        assert_eq!(
            sent_describe(&request, "traces"),
            serde_json::json!({"target": "values", "field": "service.name"})
        );

        let mut params = attributes_params(Signal::Traces, Some("service.name"), None);
        params.sample = true;
        params.limit = Some(5);
        let (result, request) =
            call_discover_attributes(params, 200, DESCRIBE_FIELDS_RESPONSE).await;
        result.expect("discover_attributes succeeds");
        assert_eq!(
            sent_describe(&request, "traces"),
            serde_json::json!({"target": "values", "field": "service.name", "limit": 5, "sample": true})
        );
    }

    #[tokio::test]
    async fn discover_attributes_scope_narrows_the_listed_trace_fields_by_level() {
        for (scope, expected) in [
            (
                TraceTagScope::Resource,
                vec!["service.name", "resource.env"],
            ),
            (TraceTagScope::Span, vec!["http.route", "span.env"]),
            (TraceTagScope::Intrinsic, vec!["trace_id", "duration"]),
        ] {
            let (result, _) = call_discover_attributes(
                attributes_params(Signal::Traces, None, Some(scope)),
                200,
                TRACE_FIELDS_RESPONSE,
            )
            .await;
            let result = result.expect("discover_attributes succeeds");
            assert_eq!(listed_names(&result), expected, "{scope:?}");
        }
    }

    #[tokio::test]
    async fn discover_attributes_scope_limit_counts_scoped_fields() {
        let mut params = attributes_params(Signal::Traces, None, Some(TraceTagScope::Resource));
        params.limit = Some(1);
        let (result, request) = call_discover_attributes(params, 200, TRACE_FIELDS_RESPONSE).await;
        let result = result.expect("discover_attributes succeeds");
        assert_eq!(
            sent_describe(&request, "traces"),
            serde_json::json!({"target": "fields"})
        );
        assert_eq!(listed_names(&result), vec!["service.name"]);
        let body = serde_json::to_value(&result).expect("result serializes");
        assert!(body.to_string().contains(r#"\"truncated\":true"#), "{body}");
    }

    #[tokio::test]
    async fn discover_attributes_scope_with_a_tag_qualifies_the_field() {
        for (scope, field) in [
            (TraceTagScope::Resource, "resource.env"),
            (TraceTagScope::Span, "span.env"),
        ] {
            let (result, request) = call_discover_attributes(
                attributes_params(Signal::Traces, Some("env"), Some(scope)),
                200,
                DESCRIBE_FIELDS_RESPONSE,
            )
            .await;
            result.expect("discover_attributes succeeds");
            assert_eq!(sent_describe(&request, "traces")["field"], field);
        }
    }

    #[tokio::test]
    async fn discover_attributes_forwards_the_dataset_header() {
        let (result, request) = call_discover_attributes(
            attributes_params(Signal::Logs, None, None),
            200,
            DESCRIBE_FIELDS_RESPONSE,
        )
        .await;
        result.expect("discover_attributes succeeds");
        assert!(
            request
                .to_ascii_lowercase()
                .contains("x-dataset-id: production"),
            "{request}"
        );
    }

    #[tokio::test]
    async fn discover_attributes_maps_a_403_to_access_denied_with_the_http_status() {
        let (result, _) = call_discover_attributes(
            attributes_params(Signal::Logs, None, None),
            403,
            r#"{"error":"forbidden","errorType":"forbidden","status":"error"}"#,
        )
        .await;
        let err = result.expect_err("a 403 is an error");
        assert_eq!(err.code.0, -32600);
        assert_eq!(err.data.as_ref().expect("data")["http_status"], 403);
    }

    #[tokio::test]
    async fn discover_metrics_describes_the_metric_name_values() {
        let (base_url, router) =
            mock_capturing_router("POST /api/v1/query", 200, DESCRIBE_FIELDS_RESPONSE).await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));
        server
            .discover_metrics(
                Parameters(DiscoverMetricsParams {
                    from: default_discovery_from(),
                    to: default_discovery_to(),
                    limit: Some(50),
                    tenant: "acme".to_string(),
                    dataset: "production".to_string(),
                }),
                Extension(valid_parts()),
            )
            .await
            .expect("discover_metrics succeeds");
        let request = router.await.expect("mock router task panicked");
        assert_eq!(
            sent_describe(&request, "metrics"),
            serde_json::json!({"target": "values", "field": "metric.name", "limit": 50, "sample": true})
        );
    }

    #[tokio::test]
    async fn discover_attributes_rejects_intrinsic_scope_with_a_tag_and_a_blank_tag() {
        // No request is sent for either.
        let server = McpServer::new(
            "http://router.invalid".to_string(),
            std::time::Duration::from_secs(1),
        );
        for (tag, scope) in [
            (Some("kind"), Some(TraceTagScope::Intrinsic)),
            (Some("  "), None),
        ] {
            let err = server
                .discover_attributes(
                    Parameters(attributes_params(Signal::Traces, tag, scope)),
                    Extension(valid_parts()),
                )
                .await
                .expect_err("must be rejected before any request");
            assert_eq!(err.code.0, -32602, "{}", err.message);
        }
    }

    #[tokio::test]
    async fn discover_attributes_scope_on_a_non_traces_signal_is_rejected() {
        // No mock router needed: the tool must reject before any request is
        // sent, since `scope` has no meaning for logs/metrics.
        let server = McpServer::new(
            "http://router.invalid".to_string(),
            std::time::Duration::from_secs(1),
        );

        let err = server
            .discover_attributes(
                Parameters(attributes_params(
                    Signal::Logs,
                    None,
                    Some(TraceTagScope::Resource),
                )),
                Extension(valid_parts()),
            )
            .await
            .expect_err("scope on signal: logs must be rejected");
        assert!(err.message.contains("traces"), "got {}", err.message);
    }

    #[tokio::test]
    async fn server_info_rejects_a_credential_the_router_rejects() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock router");
        let addr = listener.local_addr().expect("mock router address");
        let router = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept request");
            let mut request = [0_u8; 4096];
            let request_len = socket.read(&mut request).await.expect("read request");
            assert!(request_len > 0, "mock router received an empty request");
            socket
                .write_all(
                    b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .expect("write rejection");
        });
        let parts = RequestBuilder::new()
            .header(AUTHORIZATION, "Bearer expired-token")
            .body(())
            .expect("build request")
            .into_parts()
            .0;
        let server = McpServer::new(format!("http://{addr}"), std::time::Duration::from_secs(1));

        let error = server
            .server_info(Extension(parts))
            .await
            .expect_err("server_info must reject a credential rejected by the router");

        assert!(
            error.message.contains("credential expired or was revoked"),
            "unexpected error: {}",
            error.message
        );
        router.await.expect("mock router task panicked");
    }

    #[tokio::test]
    async fn server_info_reports_identity_resolved_by_the_router() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock router");
        let addr = listener.local_addr().expect("mock router address");
        let router = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept request");
            let mut request = [0_u8; 4096];
            let request_len = socket.read(&mut request).await.expect("read request");
            assert!(
                std::str::from_utf8(&request[..request_len])
                    .expect("request is UTF-8")
                    .starts_with("GET /api/v1/whoami "),
                "server_info must validate through the router whoami endpoint"
            );
            let body = b"{\"user_id\":\"user-a\",\"tenant\":{\"id\":\"acme\",\"slug\":\"acme\",\"name\":\"Acme\"},\"dataset\":\"production\",\"memberships\":[],\"datasets\":[],\"default_dataset\":null,\"granted_tenants\":[{\"tenant_id\":\"acme\"}]}";
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .expect("write response headers");
            socket.write_all(body).await.expect("write identity");
        });
        let parts = RequestBuilder::new()
            .header(AUTHORIZATION, "Bearer valid-token")
            .body(())
            .expect("build request")
            .into_parts()
            .0;
        let server = McpServer::new(format!("http://{addr}"), std::time::Duration::from_secs(1));

        let result = server
            .server_info(Extension(parts))
            .await
            .expect("router accepted credential");

        let ContentBlock::Text(text) = &result.content[0] else {
            panic!("server_info returns a text result");
        };
        let identity: serde_json::Value =
            serde_json::from_str(&text.text).expect("server_info returns JSON");
        assert_eq!(identity["tenant"], "acme");
        assert_eq!(identity["dataset"], "production");
        router.await.expect("mock router task panicked");
    }

    /// For a multi-tenant OAuth credential, `server_info` reports the full
    /// granted set rather than an arbitrary single tenant/dataset — and
    /// makes no router call at all, since the middleware's own introspection
    /// already supplied everything it needs (task 5.8).
    #[tokio::test]
    async fn server_info_reports_the_full_grant_set_for_a_multi_tenant_credential() {
        // No mock router: a multi-tenant credential's server_info must not
        // call whoami() (the router would reject it for lacking a selector).
        let server = McpServer::new(
            "http://router.invalid".to_string(),
            std::time::Duration::from_secs(1),
        );
        let parts = multi_tenant_parts(vec![
            unrestricted_grant("acme"),
            unrestricted_grant("globex"),
        ]);

        let result = server
            .server_info(Extension(parts))
            .await
            .expect("server_info succeeds for a multi-tenant credential");

        let ContentBlock::Text(text) = &result.content[0] else {
            panic!("server_info returns a text result");
        };
        let info: serde_json::Value =
            serde_json::from_str(&text.text).expect("server_info returns JSON");
        assert!(info.get("tenant").is_none(), "got {info}");
        assert!(info.get("dataset").is_none(), "got {info}");
        let tenants: Vec<&str> = info["tenants"]
            .as_array()
            .expect("tenants array")
            .iter()
            .map(|t| t["tenant_id"].as_str().expect("tenant_id"))
            .collect();
        assert_eq!(tenants, vec!["acme", "globex"], "got {info}");
    }

    #[tokio::test]
    async fn discover_datasets_lists_the_tenant_and_its_datasets_as_markdown() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock router");
        let addr = listener.local_addr().expect("mock router address");
        let router = tokio::spawn(async move {
            // First request: whoami.
            let (mut socket, _) = listener.accept().await.expect("accept whoami request");
            let mut request = [0_u8; 4096];
            let request_len = socket.read(&mut request).await.expect("read request");
            assert!(
                std::str::from_utf8(&request[..request_len])
                    .expect("request is UTF-8")
                    .starts_with("GET /api/v1/whoami "),
                "discover_datasets must call whoami first"
            );
            let body = br#"{"user_id":"user-a","tenant":{"id":"acme","slug":"acme","name":"Acme Corp"},"dataset":"production","memberships":[],"datasets":[],"default_dataset":null,"granted_tenants":[{"tenant_id":"acme"}]}"#;
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .expect("write whoami response headers");
            socket.write_all(body).await.expect("write whoami body");
            drop(socket);

            // Second request: list_tenant_tables, on its own connection.
            let (mut socket, _) = listener.accept().await.expect("accept tables request");
            let mut request = [0_u8; 4096];
            let request_len = socket.read(&mut request).await.expect("read request");
            assert!(
                std::str::from_utf8(&request[..request_len])
                    .expect("request is UTF-8")
                    .starts_with("GET /api/v1/tenants/acme/tables"),
                "discover_datasets must call list_tenant_tables for the resolved tenant"
            );
            let body = br#"{"tenant_id":"acme","tables":[],"datasets":[{"dataset":"production","tables":[{"name":"traces","schema_type":"traces","description":"d"}]},{"dataset":"staging","tables":[]}]}"#;
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .expect("write tables response headers");
            socket.write_all(body).await.expect("write tables body");
        });
        let server = McpServer::new(format!("http://{addr}"), std::time::Duration::from_secs(1));

        let result = server
            .discover_datasets(Extension(valid_parts()))
            .await
            .expect("discover_datasets succeeds");

        let ContentBlock::Text(text) = &result.content[0] else {
            panic!("discover_datasets returns a text result");
        };
        assert!(
            text.text.contains("Acme Corp") && text.text.contains("acme"),
            "missing tenant line: {}",
            text.text
        );
        assert!(
            text.text.contains("`production` (current)"),
            "missing current-dataset marker: {}",
            text.text
        );
        assert!(
            text.text.contains("`staging`") && !text.text.contains("`staging` (current)"),
            "staging must not be marked current: {}",
            text.text
        );
        assert!(
            text.text.contains("`production` (current) — 1 table"),
            "wrong production table count: {}",
            text.text
        );
        assert!(
            text.text.contains("`staging` — 0 tables"),
            "wrong staging table count: {}",
            text.text
        );
        router.await.expect("mock router task panicked");
    }

    /// D10: a dataset-restricted credential's `discover_datasets` listing
    /// never names a dataset outside its restriction, even one that is
    /// provisioned in the tenant.
    #[tokio::test]
    async fn discover_datasets_hides_datasets_outside_the_callers_restriction() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock router");
        let addr = listener.local_addr().expect("mock router address");
        let router = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept whoami request");
            let mut request = [0_u8; 4096];
            let _request_len = socket.read(&mut request).await.expect("read request");
            let body = br#"{"user_id":"","tenant":{"id":"acme","slug":"acme","name":"Acme Corp"},"dataset":"production","memberships":[],"datasets":[],"default_dataset":null,"dataset_ids":["production"],"granted_tenants":[{"tenant_id":"acme","dataset_ids":["production"]}]}"#;
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .expect("write whoami response headers");
            socket.write_all(body).await.expect("write whoami body");
            drop(socket);

            let (mut socket, _) = listener.accept().await.expect("accept tables request");
            let mut request = [0_u8; 4096];
            let _request_len = socket.read(&mut request).await.expect("read request");
            let body = br#"{"tenant_id":"acme","tables":[],"datasets":[{"dataset":"production","tables":[{"name":"traces","schema_type":"traces","description":"d"}]},{"dataset":"staging","tables":[{"name":"logs","schema_type":"logs","description":"d"}]}]}"#;
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .expect("write tables response headers");
            socket.write_all(body).await.expect("write tables body");
        });
        let server = McpServer::new(format!("http://{addr}"), std::time::Duration::from_secs(1));

        let result = server
            .discover_datasets(Extension(valid_parts()))
            .await
            .expect("discover_datasets succeeds");

        let ContentBlock::Text(text) = &result.content[0] else {
            panic!("discover_datasets returns a text result");
        };
        assert!(
            text.text.contains("`production`"),
            "the restricted dataset must still be listed: {}",
            text.text
        );
        assert!(
            !text.text.contains("staging"),
            "a dataset outside the restriction must not appear, even by name: {}",
            text.text
        );
        router.await.expect("mock router task panicked");
    }

    /// For a multi-tenant OAuth credential, `discover_datasets` lists one
    /// top-level entry per granted tenant, each with that tenant's own
    /// datasets nested beneath it (task 5.7).
    #[tokio::test]
    async fn discover_datasets_lists_one_entry_per_granted_tenant_with_its_own_datasets() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock router");
        let addr = listener.local_addr().expect("mock router address");
        let router = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.expect("accept tables request");
                let mut request = [0_u8; 4096];
                let request_len = socket.read(&mut request).await.expect("read request");
                let request = std::str::from_utf8(&request[..request_len])
                    .expect("request is UTF-8")
                    .to_string();
                let body = if request.starts_with("GET /api/v1/tenants/acme/tables") {
                    r#"{"tenant_id":"acme","tables":[],"datasets":[{"dataset":"production","tables":[{"name":"traces","schema_type":"traces","description":"d"}]}]}"#
                } else if request.starts_with("GET /api/v1/tenants/globex/tables") {
                    r#"{"tenant_id":"globex","tables":[],"datasets":[{"dataset":"staging","tables":[]}]}"#
                } else {
                    panic!("unexpected tables request: {request}");
                };
                socket
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .expect("write response headers");
                socket
                    .write_all(body.as_bytes())
                    .await
                    .expect("write response body");
            }
        });
        let server = McpServer::new(format!("http://{addr}"), std::time::Duration::from_secs(1));
        let parts = multi_tenant_parts(vec![
            unrestricted_grant("acme"),
            unrestricted_grant("globex"),
        ]);

        let result = server
            .discover_datasets(Extension(parts))
            .await
            .expect("discover_datasets succeeds for a multi-tenant credential");

        let ContentBlock::Text(text) = &result.content[0] else {
            panic!("discover_datasets returns a text result");
        };
        assert!(
            text.text.contains("`acme`"),
            "missing acme tenant: {}",
            text.text
        );
        assert!(
            text.text.contains("`globex`"),
            "missing globex tenant: {}",
            text.text
        );
        assert!(
            text.text.contains("`production`"),
            "missing acme's own dataset: {}",
            text.text
        );
        assert!(
            text.text.contains("`staging`"),
            "missing globex's own dataset: {}",
            text.text
        );
        router.await.expect("mock router task panicked");
    }

    /// Regression test (CodeRabbit finding on this PR): one granted tenant
    /// failing to resolve (e.g. deleted since consent, D3) must not discard
    /// every other tenant's successful listing — `discover_datasets` is the
    /// tool an agent is told to call first to learn what's reachable, so it
    /// must degrade to a per-tenant failure line, not fail the whole call.
    #[tokio::test]
    async fn discover_datasets_reports_one_tenant_unavailable_without_losing_the_others() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock router");
        let addr = listener.local_addr().expect("mock router address");
        let router = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.expect("accept tables request");
                let mut request = [0_u8; 4096];
                let request_len = socket.read(&mut request).await.expect("read request");
                let request = std::str::from_utf8(&request[..request_len])
                    .expect("request is UTF-8")
                    .to_string();
                let (status, body) = if request.starts_with("GET /api/v1/tenants/acme/tables") {
                    (
                        "403 Forbidden",
                        r#"{"error":"tenant acme is no longer reachable"}"#,
                    )
                } else if request.starts_with("GET /api/v1/tenants/globex/tables") {
                    (
                        "200 OK",
                        r#"{"tenant_id":"globex","tables":[],"datasets":[{"dataset":"staging","tables":[]}]}"#,
                    )
                } else {
                    panic!("unexpected tables request: {request}");
                };
                socket
                    .write_all(
                        format!(
                            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .expect("write response headers");
                socket
                    .write_all(body.as_bytes())
                    .await
                    .expect("write response body");
            }
        });
        let server = McpServer::new(format!("http://{addr}"), std::time::Duration::from_secs(1));
        let parts = multi_tenant_parts(vec![
            unrestricted_grant("acme"),
            unrestricted_grant("globex"),
        ]);

        let result = server
            .discover_datasets(Extension(parts))
            .await
            .expect("one failing tenant must not fail the whole call");

        let ContentBlock::Text(text) = &result.content[0] else {
            panic!("discover_datasets returns a text result");
        };
        assert!(
            text.text.contains("`acme`") && text.text.to_lowercase().contains("unavailable"),
            "acme must be reported as unavailable, not silently dropped: {}",
            text.text
        );
        assert!(
            text.text.contains("`globex`") && text.text.contains("`staging`"),
            "globex must still be listed even though acme failed: {}",
            text.text
        );
        router.await.expect("mock router task panicked");
    }

    /// D10, for the multi-tenant path specifically: each granted tenant's
    /// own `dataset_ids` restriction is applied to its own datasets, never a
    /// merged/shared one and never the first tenant's restriction reused for
    /// every tenant. `acme`'s restriction (`production` only) would hide
    /// `globex`'s entire dataset list if it leaked across tenants, since
    /// `globex` provisions no `production` dataset at all — this is exactly
    /// the bug class the router-layer equivalent test already guards.
    #[tokio::test]
    async fn discover_datasets_applies_each_grants_own_distinct_dataset_restriction() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock router");
        let addr = listener.local_addr().expect("mock router address");
        let router = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.expect("accept tables request");
                let mut request = [0_u8; 4096];
                let request_len = socket.read(&mut request).await.expect("read request");
                let request = std::str::from_utf8(&request[..request_len])
                    .expect("request is UTF-8")
                    .to_string();
                // Both tenants provision a dataset named `staging`, but each
                // is expected to hide it for its own (different) reason —
                // proving the restriction applied is tenant-specific, not
                // shared state that happens to hide the same name twice.
                let body = if request.starts_with("GET /api/v1/tenants/acme/tables") {
                    r#"{"tenant_id":"acme","tables":[],"datasets":[{"dataset":"production","tables":[{"name":"traces","schema_type":"traces","description":"d"}]},{"dataset":"staging","tables":[]}]}"#
                } else if request.starts_with("GET /api/v1/tenants/globex/tables") {
                    r#"{"tenant_id":"globex","tables":[],"datasets":[{"dataset":"billing","tables":[{"name":"logs","schema_type":"logs","description":"d"}]},{"dataset":"staging","tables":[]}]}"#
                } else {
                    panic!("unexpected tables request: {request}");
                };
                socket
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .expect("write response headers");
                socket
                    .write_all(body.as_bytes())
                    .await
                    .expect("write response body");
            }
        });
        let server = McpServer::new(format!("http://{addr}"), std::time::Duration::from_secs(1));
        let parts = multi_tenant_parts(vec![
            audit::GrantedTenant {
                tenant_id: "acme".to_string(),
                dataset_ids: Some(vec!["production".to_string()]),
            },
            audit::GrantedTenant {
                tenant_id: "globex".to_string(),
                dataset_ids: Some(vec!["billing".to_string()]),
            },
        ]);

        let result = server
            .discover_datasets(Extension(parts))
            .await
            .expect("discover_datasets succeeds for a multi-tenant credential");

        let ContentBlock::Text(text) = &result.content[0] else {
            panic!("discover_datasets returns a text result");
        };
        assert!(
            text.text.contains("`production`"),
            "acme's own permitted dataset must be visible: {}",
            text.text
        );
        assert!(
            text.text.contains("`billing`"),
            "globex's own permitted dataset must be visible — a leaked acme \
             restriction (production only) would incorrectly hide it: {}",
            text.text
        );
        assert!(
            !text.text.contains("`staging`"),
            "staging is outside both tenants' own restrictions and must not \
             appear under either: {}",
            text.text
        );
        router.await.expect("mock router task panicked");
    }

    /// D10: `tenant_list_tables` filters both the flat `tables` list and the
    /// per-dataset `datasets` grouping to the caller's restriction — an
    /// unlisted dataset must not appear in either shape.
    #[tokio::test]
    async fn tenant_list_tables_hides_datasets_outside_the_callers_restriction() {
        let (base_url, router) = mock_json_router(
            "GET /api/v1/tenants/acme/tables",
            r#"{"tenant_id":"acme","tables":[
                {"name":"traces","schema_type":"traces","description":"d","dataset":"production"},
                {"name":"logs","schema_type":"logs","description":"d","dataset":"staging"}
            ],"datasets":[
                {"dataset":"production","tables":[{"name":"traces","schema_type":"traces","description":"d","dataset":"production"}]},
                {"dataset":"staging","tables":[{"name":"logs","schema_type":"logs","description":"d","dataset":"staging"}]}
            ]}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));
        let mut parts = valid_parts();
        parts.extensions.insert(audit::CallerDatasetIds(Some(vec![
            "production".to_string(),
        ])));

        let result = server
            .tenant_list_tables(
                Parameters(TenantOnlyParams {
                    tenant_id: "acme".to_string(),
                }),
                Extension(parts),
            )
            .await
            .expect("tenant_list_tables succeeds");

        let body = text_json(&result);
        let datasets: Vec<&str> = body["datasets"]
            .as_array()
            .expect("datasets array")
            .iter()
            .map(|d| d["dataset"].as_str().expect("dataset name"))
            .collect();
        assert_eq!(datasets, vec!["production"], "got {body}");
        let tables: Vec<&str> = body["tables"]
            .as_array()
            .expect("tables array")
            .iter()
            .map(|t| t["dataset"].as_str().expect("table dataset"))
            .collect();
        assert_eq!(tables, vec!["production"], "got {body}");
        router.await.expect("mock router task panicked");
    }

    /// An unrestricted credential's `tenant_list_tables` result is unchanged
    /// — every dataset the router reports is still listed.
    #[tokio::test]
    async fn tenant_list_tables_is_unfiltered_for_an_unrestricted_credential() {
        let (base_url, router) = mock_json_router(
            "GET /api/v1/tenants/acme/tables",
            r#"{"tenant_id":"acme","tables":[
                {"name":"traces","schema_type":"traces","description":"d","dataset":"production"},
                {"name":"logs","schema_type":"logs","description":"d","dataset":"staging"}
            ],"datasets":[
                {"dataset":"production","tables":[{"name":"traces","schema_type":"traces","description":"d","dataset":"production"}]},
                {"dataset":"staging","tables":[{"name":"logs","schema_type":"logs","description":"d","dataset":"staging"}]}
            ]}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        let result = server
            .tenant_list_tables(
                Parameters(TenantOnlyParams {
                    tenant_id: "acme".to_string(),
                }),
                Extension(valid_parts()),
            )
            .await
            .expect("tenant_list_tables succeeds");

        let body = text_json(&result);
        assert_eq!(
            body["datasets"].as_array().expect("datasets array").len(),
            2
        );
        assert_eq!(body["tables"].as_array().expect("tables array").len(), 2);
        router.await.expect("mock router task panicked");
    }

    #[tokio::test]
    async fn check_tenant_scope_rejects_a_tenant_argument_that_does_not_match_the_credential() {
        // No mock router needed: the mismatch must be caught before any
        // request is sent.
        let server = McpServer::new(
            "http://router.invalid".to_string(),
            std::time::Duration::from_secs(1),
        );
        let mut parts = valid_parts();
        parts
            .extensions
            .insert(audit::CallerTenant("acme".to_string()));

        let err = server
            .discover_sources(
                Parameters(DiscoverSourcesParams {
                    tenant: "other".to_string(),
                    dataset: "production".to_string(),
                }),
                Extension(parts),
            )
            .await
            .expect_err("a `tenant` argument mismatching the credential must be rejected");

        assert!(err.message.contains("acme"), "got {}", err.message);
        assert!(err.message.contains("other"), "got {}", err.message);
    }

    #[tokio::test]
    async fn check_tenant_scope_allows_a_tenant_argument_that_matches_the_credential() {
        let (base_url, router) = mock_json_router(
            "GET /api/v1/query/sources",
            r#"{"result":"rows","window":{"start_ns":0,"end_ns":1},"rows":[["logs"]]}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));
        let mut parts = valid_parts();
        parts
            .extensions
            .insert(audit::CallerTenant("acme".to_string()));

        let result = server
            .discover_sources(
                Parameters(DiscoverSourcesParams {
                    tenant: "acme".to_string(),
                    dataset: "production".to_string(),
                }),
                Extension(parts),
            )
            .await
            .expect("a `tenant` argument matching the credential passes through");

        let sources = text_json(&result);
        assert_eq!(sources["rows"][0][0], "logs");
        router.await.expect("mock router task panicked");
    }

    /// `Parts` carrying a multi-tenant OAuth credential's grant set (as the
    /// auth middleware would stash it), for the `check_tenant_scope`/
    /// `scoped_router_client` set-membership tests below.
    fn multi_tenant_parts(grants: Vec<audit::GrantedTenant>) -> axum::http::request::Parts {
        let mut parts = valid_parts();
        parts.extensions.insert(audit::CallerTenants(grants));
        parts
    }

    fn unrestricted_grant(tenant_id: &str) -> audit::GrantedTenant {
        audit::GrantedTenant {
            tenant_id: tenant_id.to_string(),
            dataset_ids: None,
        }
    }

    #[test]
    fn dataset_restriction_for_reads_caller_dataset_ids_for_a_single_tenant_credential() {
        let mut parts = valid_parts();
        parts.extensions.insert(audit::CallerDatasetIds(Some(vec![
            "production".to_string(),
        ])));

        // The single-tenant path ignores `tenant` entirely — there is only
        // ever one restriction to report for this credential shape.
        assert_eq!(
            dataset_restriction_for(&parts, "acme"),
            Some(vec!["production".to_string()])
        );
        assert_eq!(
            dataset_restriction_for(&parts, "anything-else"),
            Some(vec!["production".to_string()])
        );
    }

    #[test]
    fn dataset_restriction_for_is_none_for_an_unrestricted_single_tenant_credential() {
        let mut parts = valid_parts();
        parts.extensions.insert(audit::CallerDatasetIds(None));
        assert_eq!(dataset_restriction_for(&parts, "acme"), None);
    }

    #[test]
    fn dataset_restriction_for_is_none_with_neither_extension_present() {
        // Neither `CallerDatasetIds` nor `CallerTenants` set (should not
        // happen in production — the auth middleware always inserts one —
        // but the helper must not panic).
        assert_eq!(dataset_restriction_for(&valid_parts(), "acme"), None);
    }

    /// The bug this helper fixes: a multi-tenant OAuth credential's
    /// restriction must come from the *matching* grant entry, not a single
    /// global value (`CallerDatasetIds` is never populated for this
    /// credential shape at all — see its own doc comment).
    #[test]
    fn dataset_restriction_for_reads_the_matching_grants_own_restriction_for_a_multi_tenant_credential()
     {
        let parts = multi_tenant_parts(vec![
            audit::GrantedTenant {
                tenant_id: "acme".to_string(),
                dataset_ids: Some(vec!["production".to_string()]),
            },
            unrestricted_grant("globex"),
        ]);

        assert_eq!(
            dataset_restriction_for(&parts, "acme"),
            Some(vec!["production".to_string()]),
            "acme's own restriction must apply"
        );
        assert_eq!(
            dataset_restriction_for(&parts, "globex"),
            None,
            "globex's own (unrestricted) grant must not inherit acme's restriction"
        );
    }

    #[test]
    fn dataset_restriction_for_is_none_for_a_tenant_absent_from_the_grant_set() {
        // Not reachable in practice — `check_tenant_scope` rejects this
        // `tenant` before any caller gets here — but the helper itself must
        // fail safe (unrestricted reads as "nothing to show", never as
        // "show everything").
        let parts = multi_tenant_parts(vec![unrestricted_grant("acme")]);
        assert_eq!(dataset_restriction_for(&parts, "initech"), None);
    }

    #[tokio::test]
    async fn check_tenant_scope_rejects_a_tenant_outside_a_multi_tenant_grant() {
        // No mock router needed: a tenant outside the grant set must be
        // caught before any request is sent (task 5.3).
        let server = McpServer::new(
            "http://router.invalid".to_string(),
            std::time::Duration::from_secs(1),
        );
        let parts = multi_tenant_parts(vec![
            unrestricted_grant("acme"),
            unrestricted_grant("globex"),
        ]);

        let err = server
            .discover_sources(
                Parameters(DiscoverSourcesParams {
                    tenant: "initech".to_string(),
                    dataset: "production".to_string(),
                }),
                Extension(parts),
            )
            .await
            .expect_err("a tenant outside the grant set must be rejected");

        assert!(err.message.contains("initech"), "got {}", err.message);
    }

    /// Spawn a mock router that accepts `responses.len()` sequential
    /// connections, each replying with the corresponding body, and returns
    /// the raw request text received for each — so a test can assert
    /// per-call headers (e.g. `X-Tenant-ID`) across successive tool calls.
    async fn mock_json_router_sequence(
        responses: Vec<(&'static str, &'static str)>,
    ) -> (String, tokio::task::JoinHandle<Vec<String>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock router");
        let addr = listener.local_addr().expect("mock router address");
        let handle = tokio::spawn(async move {
            let mut seen = Vec::with_capacity(responses.len());
            for (expected_prefix, body) in responses {
                let (mut socket, _) = listener.accept().await.expect("accept request");
                let mut request = [0_u8; 4096];
                let request_len = socket.read(&mut request).await.expect("read request");
                let request = std::str::from_utf8(&request[..request_len])
                    .expect("request is UTF-8")
                    .to_string();
                assert!(
                    request.starts_with(expected_prefix),
                    "unexpected request, wanted prefix {expected_prefix:?}: {request}"
                );
                socket
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .expect("write response headers");
                socket.write_all(body.as_bytes()).await.expect("write body");
                seen.push(request);
            }
            seen
        });
        (format!("http://{addr}"), handle)
    }

    #[tokio::test]
    async fn multi_tenant_oauth_session_selects_a_different_granted_tenant_per_call() {
        // A session bound to a multi-tenant OAuth credential may select any
        // tenant from its own granted set on each call, independently (task
        // 5.2), and the router receives the exact tenant that call selected
        // as an explicit `X-Tenant-ID` (task 5.6).
        let (base_url, router) = mock_json_router_sequence(vec![
            (
                "GET /api/v1/query/sources",
                r#"{"result":"rows","window":{"start_ns":0,"end_ns":1},"rows":[["logs"]]}"#,
            ),
            (
                "GET /api/v1/query/sources",
                r#"{"result":"rows","window":{"start_ns":0,"end_ns":1},"rows":[["metrics"]]}"#,
            ),
        ])
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));
        let grants = vec![unrestricted_grant("acme"), unrestricted_grant("globex")];

        let first = server
            .discover_sources(
                Parameters(DiscoverSourcesParams {
                    tenant: "acme".to_string(),
                    dataset: "production".to_string(),
                }),
                Extension(multi_tenant_parts(grants.clone())),
            )
            .await
            .expect("selecting the first granted tenant succeeds");
        assert_eq!(text_json(&first)["rows"][0][0], "logs");

        let second = server
            .discover_sources(
                Parameters(DiscoverSourcesParams {
                    tenant: "globex".to_string(),
                    dataset: "production".to_string(),
                }),
                Extension(multi_tenant_parts(grants)),
            )
            .await
            .expect("selecting the second granted tenant on a later call also succeeds");
        assert_eq!(text_json(&second)["rows"][0][0], "metrics");

        let requests = router.await.expect("mock router task panicked");
        assert!(
            requests[0].to_lowercase().contains("x-tenant-id: acme"),
            "{}",
            requests[0]
        );
        assert!(
            requests[1].to_lowercase().contains("x-tenant-id: globex"),
            "{}",
            requests[1]
        );
    }

    /// The tenant self-management tools (`tenant_list_datasets`,
    /// `tenant_create_api_key`, etc.) take a `tenant_id` argument but,
    /// before this fix, never checked it against the caller's grant or
    /// forwarded it as `X-Tenant-ID` — for a multi-tenant OAuth credential
    /// (which carries no `X-Tenant-ID` at all) every one of them was
    /// unusable regardless of `tenant_id`. `tenant_list_datasets` and
    /// `tenant_create_api_key` stand in for the whole family.
    #[tokio::test]
    async fn tenant_list_datasets_allows_a_granted_tenant_for_a_multi_tenant_credential() {
        let (base_url, router) = mock_capturing_router(
            "GET /api/v1/tenants/acme/datasets",
            200,
            r#"[{"id":"production","name":"production"}]"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));
        let parts = multi_tenant_parts(vec![
            unrestricted_grant("acme"),
            unrestricted_grant("globex"),
        ]);

        let result = server
            .tenant_list_datasets(
                Parameters(TenantOnlyParams {
                    tenant_id: "acme".to_string(),
                }),
                Extension(parts),
            )
            .await
            .expect("a granted tenant succeeds for a multi-tenant credential");

        let body = text_json(&result);
        assert_eq!(body[0]["id"], "production", "got {body}");
        let request = router.await.expect("mock router task panicked");
        assert!(
            request.to_lowercase().contains("x-tenant-id: acme"),
            "expected the selected tenant forwarded as X-Tenant-ID: {request}"
        );
    }

    #[tokio::test]
    async fn tenant_create_api_key_rejects_a_tenant_outside_a_multi_tenant_grant() {
        // No mock router needed: the mismatch must be caught before any
        // request is sent.
        let server = McpServer::new(
            "http://router.invalid".to_string(),
            std::time::Duration::from_secs(1),
        );
        let parts = multi_tenant_parts(vec![
            unrestricted_grant("acme"),
            unrestricted_grant("globex"),
        ]);

        let err = server
            .tenant_create_api_key(
                Parameters(TenantCreateApiKeyParams {
                    tenant_id: "initech".to_string(),
                    name: None,
                    scopes: vec!["traces:read".to_string()],
                    dataset_ids: None,
                    allowed_origins: None,
                }),
                Extension(parts),
            )
            .await
            .expect_err("a tenant outside the grant set must be rejected");

        assert!(err.message.contains("initech"), "got {}", err.message);
    }

    /// `list_available_table_schemas` takes no tenant argument at all (its
    /// answer is tenant-agnostic), but the router still needs a resolvable
    /// tenant for a multi-tenant OAuth credential — the first granted tenant
    /// is used as a safe anchor purely for that purpose.
    #[tokio::test]
    async fn list_available_table_schemas_uses_the_first_granted_tenant_as_an_anchor() {
        let (base_url, router) = mock_capturing_router(
            "GET /api/v1/schemas/available",
            200,
            r#"{"schemas":[{"name":"traces","schema_type":"traces","description":"d"}]}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));
        let parts = multi_tenant_parts(vec![
            unrestricted_grant("acme"),
            unrestricted_grant("globex"),
        ]);

        let result = server
            .list_available_table_schemas(Extension(parts))
            .await
            .expect("succeeds for a multi-tenant credential");

        let body = text_json(&result);
        assert_eq!(body["schemas"][0]["name"], "traces", "got {body}");
        let request = router.await.expect("mock router task panicked");
        assert!(
            request.to_lowercase().contains("x-tenant-id: acme"),
            "expected the first granted tenant used as the anchor: {request}"
        );
    }

    const CONNECTION_BODY: &str = r#"{
        "tenant_id": "acme", "dataset_id": "production", "public_endpoints_configured": false,
        "headers": {"authorization": "Bearer <api-key>", "x-tenant-id": "acme", "x-dataset-id": "production"},
        "ingest": {
            "otlp_grpc": {"url": "http://localhost:4317", "authority": "localhost:4317", "tls": false, "protocol": "grpc", "signals": ["traces"]},
            "otlp_http": {"url": "http://localhost:4318", "tls": false, "protocol": "http/protobuf", "paths": {"traces": "/v1/traces", "logs": "/v1/logs", "metrics": "/v1/metrics", "profiles": "/v1development/profiles"}},
            "prometheus_remote_write": "http://localhost:4318/api/v1/write"
        },
        "query": {"api_url": "http://localhost:3000", "query_ir": "/api/v1/query", "openapi": "/api/v1/openapi.json",
                  "compat": {"tempo": "/tempo/api", "loki": "/loki/api/v1", "prometheus": "/prometheus/api/v1", "pyroscope": "/pyroscope"}},
        "required_scopes": {"ingest": ["traces:write"], "query": ["traces:read"]},
        "otel_env": {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://localhost:4317", "OTEL_EXPORTER_OTLP_PROTOCOL": "grpc", "OTEL_EXPORTER_OTLP_HEADERS": "x"},
        "notes": []
    }"#;

    /// `connection_info` passed no tenant, so a multi-tenant OAuth credential
    /// (no `X-Tenant-ID` to fall back on) always drew a router 400.
    #[tokio::test]
    async fn connection_info_forwards_selected_tenant_and_dataset() {
        let (base_url, router) =
            mock_capturing_router("GET /api/v1/connection", 200, CONNECTION_BODY).await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));
        let parts = multi_tenant_parts(vec![
            unrestricted_grant("acme"),
            unrestricted_grant("globex"),
        ]);

        server
            .connection_info(
                Parameters(ConnectionInfoParams {
                    tenant: Some("globex".to_string()),
                    dataset: Some("apps".to_string()),
                }),
                Extension(parts),
            )
            .await
            .expect("a granted tenant succeeds for a multi-tenant credential");

        let request = router
            .await
            .expect("mock router task panicked")
            .to_lowercase();
        assert!(request.contains("x-tenant-id: globex"), "got {request}");
        assert!(request.contains("x-dataset-id: apps"), "got {request}");
    }

    #[tokio::test]
    async fn connection_info_asks_a_multi_tenant_credential_to_name_a_tenant() {
        // No mock router needed: the missing tenant must be caught before any
        // request is sent.
        let server = McpServer::new(
            "http://router.invalid".to_string(),
            std::time::Duration::from_secs(1),
        );
        let parts = multi_tenant_parts(vec![
            unrestricted_grant("acme"),
            unrestricted_grant("globex"),
        ]);

        let err = server
            .connection_info(
                Parameters(ConnectionInfoParams {
                    tenant: None,
                    dataset: None,
                }),
                Extension(parts),
            )
            .await
            .expect_err("a multi-tenant credential must name a tenant");

        assert!(err.message.contains("`tenant`"), "got {}", err.message);
    }

    #[tokio::test]
    async fn connection_info_rejects_a_tenant_outside_a_multi_tenant_grant() {
        let server = McpServer::new(
            "http://router.invalid".to_string(),
            std::time::Duration::from_secs(1),
        );
        let parts = multi_tenant_parts(vec![unrestricted_grant("acme")]);

        let err = server
            .connection_info(
                Parameters(ConnectionInfoParams {
                    tenant: Some("initech".to_string()),
                    dataset: None,
                }),
                Extension(parts),
            )
            .await
            .expect_err("a tenant outside the grant set must be rejected");

        assert!(err.message.contains("initech"), "got {}", err.message);
    }

    #[tokio::test]
    async fn tenant_get_schema_forwards_the_selected_tenant_for_a_multi_tenant_credential() {
        let (base_url, router) = mock_capturing_router(
            "GET /api/v1/schema",
            200,
            r#"{"logical":[],"logical_schema_version":"1","physical":[]}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));
        let parts = multi_tenant_parts(vec![
            unrestricted_grant("acme"),
            unrestricted_grant("globex"),
        ]);

        server
            .tenant_get_schema(
                Parameters(TenantOnlyParams {
                    tenant_id: "globex".to_string(),
                }),
                Extension(parts),
            )
            .await
            .expect("a granted tenant succeeds for a multi-tenant credential");

        let request = router.await.expect("mock router task panicked");
        assert!(
            request.to_lowercase().contains("x-tenant-id: globex"),
            "expected the selected tenant forwarded as X-Tenant-ID: {request}"
        );
    }

    #[tokio::test]
    async fn get_schema_registry_rejects_a_tenant_argument_that_does_not_match_the_credential() {
        // The schema-registry admin/lookup tools (create/replace/delete/get/
        // validate) take the same `tenant` confirmation as every other tool
        // in this family; `get_schema_registry` must not be the one
        // exception that silently ignores it.
        let server = McpServer::new(
            "http://router.invalid".to_string(),
            std::time::Duration::from_secs(1),
        );
        let mut parts = valid_parts();
        parts
            .extensions
            .insert(audit::CallerTenant("acme".to_string()));

        let err = server
            .get_schema_registry(
                Parameters(GetSchemaRegistryParams {
                    tenant: "other".to_string(),
                    namespace: "otel".to_string(),
                    version: "1.43.0".to_string(),
                }),
                Extension(parts),
            )
            .await
            .expect_err("a `tenant` argument mismatching the credential must be rejected");

        assert!(err.message.contains("acme"), "got {}", err.message);
        assert!(err.message.contains("other"), "got {}", err.message);
    }

    #[test]
    fn tenant_and_dataset_are_required_by_the_json_schema_not_just_by_rust_defaults() {
        // Every other field on `SearchTracesParams` is optional, so an empty
        // object only fails on the two now-mandatory arguments — proving the
        // MCP client sees a hard requirement, not a Rust-level default.
        let err = serde_json::from_value::<SearchTracesParams>(serde_json::json!({}))
            .expect_err("omitting `tenant`/`dataset` must fail deserialization");
        let message = err.to_string();
        assert!(
            message.contains("tenant") || message.contains("dataset"),
            "expected the error to name the missing field, got: {message}"
        );
    }

    /// Text is what the model (and every non-UI client) reads, so it is present
    /// either way; `structuredContent` is what the app renders from, so it
    /// appears only when the caller negotiated apps. Sending both to a client
    /// that cannot use the second would put the trace in its context twice.
    #[test]
    fn structured_content_is_attached_only_for_ui_clients() {
        let trace = serde_json::json!({ "traceID": "abc", "durationMs": 24 });

        let with_ui = json_result_for_app(&trace, true).expect("serializes");
        assert_eq!(
            with_ui.structured_content.as_ref().map(|v| &v["traceID"]),
            Some(&serde_json::json!("abc"))
        );
        assert!(
            !with_ui.content.is_empty(),
            "the text block always survives"
        );

        let without_ui = json_result_for_app(&trace, false).expect("serializes");
        assert!(without_ui.structured_content.is_none());
        assert!(!without_ui.content.is_empty());
    }

    /// The size cap governs both representations: an oversized result must not
    /// smuggle the full payload through `structuredContent`.
    #[test]
    fn oversized_result_carries_neither_representation() {
        let bulky = serde_json::json!({ "blob": "x".repeat(MAX_TOOL_PAYLOAD_BYTES + 1) });

        let result = json_result_for_app(&bulky, true).expect("serializes");
        assert!(
            result.structured_content.is_none(),
            "the cap must apply to structuredContent too"
        );
        let ContentBlock::Text(text) = &result.content[0] else {
            panic!("the truncation notice is a text block");
        };
        let notice: serde_json::Value =
            serde_json::from_str(&text.text).expect("the notice is valid JSON");
        assert_eq!(notice["truncated"], true);
    }

    /// `_links` is merged in before the size check, so an oversized result —
    /// which returns the truncation notice instead of the value's own JSON —
    /// must not carry it either.
    #[test]
    fn oversized_result_never_carries_links() {
        let bulky = serde_json::json!({ "blob": "x".repeat(MAX_TOOL_PAYLOAD_BYTES + 1) });
        let links = Some(serde_json::json!({"ui": "https://ui.example.com/traces"}));

        let result = json_result_ext(&bulky, false, links).expect("serializes");
        let ContentBlock::Text(text) = &result.content[0] else {
            panic!("the truncation notice is a text block");
        };
        let notice: serde_json::Value =
            serde_json::from_str(&text.text).expect("the notice is valid JSON");
        assert_eq!(notice["truncated"], true);
        assert!(
            notice.get("_links").is_none(),
            "a truncated result must not carry _links: {notice}"
        );
    }

    /// An in-budget result does carry `_links` when given one.
    #[test]
    fn in_budget_result_carries_links() {
        let value = serde_json::json!({ "traces": [] });
        let links = Some(serde_json::json!({"ui": "https://ui.example.com/traces"}));

        let result = json_result_ext(&value, false, links).expect("serializes");
        let ContentBlock::Text(text) = &result.content[0] else {
            panic!("the result is a text block");
        };
        let body: serde_json::Value =
            serde_json::from_str(&text.text).expect("the result is valid JSON");
        assert_eq!(body["_links"]["ui"], "https://ui.example.com/traces");
    }

    /// `_links` is a text-block-only affordance: a UI-capable client's app
    /// reads `structuredContent` directly (see `get_trace`), and must see
    /// exactly what the SDK returned — never a `_links` key a plain client
    /// wouldn't get either.
    #[test]
    fn structured_content_never_carries_links() {
        let trace = serde_json::json!({ "traceID": "abc", "durationMs": 24 });
        let links = Some(serde_json::json!({"ui": "https://ui.example.com/traces/abc"}));

        let result = json_result_ext(&trace, true, links).expect("serializes");

        let structured = result
            .structured_content
            .as_ref()
            .expect("with_structured=true attaches structuredContent");
        assert!(
            structured.get("_links").is_none(),
            "structuredContent must not carry _links: {structured}"
        );

        let ContentBlock::Text(text) = &result.content[0] else {
            panic!("the result is a text block");
        };
        let body: serde_json::Value =
            serde_json::from_str(&text.text).expect("the result is valid JSON");
        assert_eq!(body["_links"]["ui"], "https://ui.example.com/traces/abc");
    }

    #[test]
    fn read_tools_are_registered() {
        let router = McpServer::tool_router();
        for name in [
            "server_info",
            "search_traces",
            "get_trace",
            "get_source_context",
            "search_trace_groups",
            "list_services",
            "get_service_map",
            "discover_attributes",
            "discover_metrics",
            "discover_fields",
            "discover_field_values",
            "discover_sources",
            "query_metrics",
            "search_logs",
            "query_ir",
            "compact_run",
            "compact_status",
            "compact_dry_run",
            "list_schema_registries",
            "resolve_attribute",
            "resolve_entity",
            "resolve_metric",
            "search_schema",
            "create_schema_registry",
            "replace_schema_registry",
            "delete_schema_registry",
        ] {
            assert!(router.has_route(name), "tool `{name}` must be registered");
        }
    }

    /// Discovery must not become a way to schedule scans by accident: the
    /// value tool has to say that reading data is opt-in, and the field tool
    /// has to say that it reads none.
    #[test]
    fn discovery_tool_descriptions_state_what_they_cost() {
        let tools = McpServer::tool_router().list_all();
        let describe = |name: &str| -> String {
            tools
                .iter()
                .find(|t| t.name == name)
                .unwrap_or_else(|| panic!("tool `{name}` is listed"))
                .description
                .as_deref()
                .unwrap_or_default()
                .to_string()
        };
        let fields = describe("discover_fields");
        assert!(
            fields.contains("reads no signal data"),
            "`discover_fields` must say it is free: {fields}"
        );
        let values = describe("discover_field_values");
        assert!(
            values.contains("sample: true") && values.contains("reads data"),
            "`discover_field_values` must say reading data is opt-in: {values}"
        );
        let attributes = describe("discover_attributes");
        assert!(
            attributes.contains("reads no signal data")
                && attributes.contains("sample: true")
                && attributes.contains("hint"),
            "`discover_attributes` must say values read data only with `sample`: {attributes}"
        );
        let metrics = describe("discover_metrics");
        assert!(
            metrics.contains("samples stored metric data"),
            "`discover_metrics` must say it reads data: {metrics}"
        );
    }

    /// The schema tools exist so a model looks up meaning before querying;
    /// their descriptions must say so.
    #[test]
    fn schema_tool_descriptions_steer_resolve_before_query() {
        let tools = McpServer::tool_router().list_all();
        for name in [
            "resolve_attribute",
            "resolve_entity",
            "resolve_metric",
            "search_schema",
        ] {
            let tool = tools
                .iter()
                .find(|t| t.name == name)
                .unwrap_or_else(|| panic!("tool `{name}` is listed"));
            let description = tool.description.as_deref().unwrap_or_default();
            assert!(
                description.contains("before") || description.contains("BEFORE"),
                "`{name}` must steer resolving before querying: {description}"
            );
            assert!(
                description.contains("precedence") || description.contains("namespace"),
                "`{name}` must explain namespace-tagged, precedence-ordered hits: {description}"
            );
        }
    }

    #[test]
    fn search_schema_kind_is_a_closed_lowercase_enum() {
        let attr: SearchSchemaParams = serde_json::from_value(serde_json::json!({
            "kind": "attribute", "prefix": "k8s.", "tenant": "acme", "dataset": "production"
        }))
        .unwrap();
        assert_eq!(attr.kind, SchemaKind::Attribute);
        assert_eq!(attr.prefix.as_deref(), Some("k8s."));
        assert!(attr.limit.is_none());
        assert!(
            serde_json::from_value::<SearchSchemaParams>(serde_json::json!({
                "kind": "span", "tenant": "acme", "dataset": "production"
            }))
            .is_err()
        );
        // The advertised schema names every kind (as `enum` or `oneOf`
        // consts), so a client can offer them without guessing.
        let schema = rmcp::schemars::schema_for!(SearchSchemaParams).to_value();
        let text = schema.to_string();
        for kind in ["\"attribute\"", "\"entity\"", "\"metric\""] {
            assert!(text.contains(kind), "schema names {kind}: {text}");
        }
    }

    #[tokio::test]
    async fn search_schema_rejects_keys_for_entity_kind() {
        // No mock router needed: the tool must reject before any request is
        // sent, since `search_entities` ignores `keys` and would otherwise
        // silently run an unrelated prefix search.
        let server = McpServer::new(
            "http://router.invalid".to_string(),
            std::time::Duration::from_secs(1),
        );

        let err = server
            .search_schema(
                Parameters(SearchSchemaParams {
                    tenant: "acme".to_string(),
                    kind: SchemaKind::Entity,
                    prefix: None,
                    limit: None,
                    keys: Some("k8s.pod,service".to_string()),
                }),
                Extension(valid_parts()),
            )
            .await
            .expect_err("keys with kind: entity must be rejected");
        assert!(err.message.contains("keys"), "got {}", err.message);
        assert!(err.message.contains("entity"), "got {}", err.message);
    }

    #[test]
    fn schema_registry_document_accepts_object_or_json_string() {
        let doc = serde_json::json!({ "name": "acme", "version": "1.0.0", "groups": [] });
        let native: CreateSchemaRegistryParams =
            serde_json::from_value(serde_json::json!({ "tenant": "acme", "document": doc }))
                .unwrap();
        assert_eq!(native.document, doc);
        let stringified: CreateSchemaRegistryParams = serde_json::from_value(serde_json::json!({
            "tenant": "acme",
            "document": doc.to_string()
        }))
        .unwrap();
        assert_eq!(stringified.document, doc);
        assert!(registry_document(doc).is_ok());
        assert!(registry_document(serde_json::json!([1, 2])).is_err());

        let schema = rmcp::schemars::schema_for!(ReplaceSchemaRegistryParams);
        assert_eq!(
            schema
                .pointer("/properties/document/type")
                .and_then(|t| t.as_str()),
            Some("object")
        );
    }

    #[test]
    fn exhausted_429_maps_to_a_throttled_error_naming_the_wait() {
        let response = axum::http::Response::builder()
            .status(429)
            .header("retry-after", "30")
            .body("")
            .unwrap();
        let err: signaldb_sdk::Error<()> =
            signaldb_sdk::Error::UnexpectedResponse(reqwest::Response::from(response));
        let mapped = map_sdk_err(err, "search_logs");
        assert!(
            mapped.message.starts_with("throttled:"),
            "distinct prefix: {}",
            mapped.message
        );
        assert!(
            mapped.message.contains("retry in 30s"),
            "names the wait: {}",
            mapped.message
        );
        let data = mapped.data.expect("structured data");
        assert_eq!(data["retryAfterMs"], 30_000);
        assert_eq!(
            data["http_status"], 429,
            "audit classifier still sees the status"
        );
    }

    #[test]
    fn exhausted_429_without_retry_after_still_reads_as_throttled() {
        let response = axum::http::Response::builder()
            .status(429)
            .body("")
            .unwrap();
        let err: signaldb_sdk::Error<()> =
            signaldb_sdk::Error::UnexpectedResponse(reqwest::Response::from(response));
        let mapped = map_sdk_err(err, "search_logs");
        assert!(mapped.message.starts_with("throttled:"));
        let data = mapped.data.expect("structured data");
        assert!(data["retryAfterMs"].is_null());
        assert_eq!(data["http_status"], 429);
    }

    #[test]
    fn schema_errors_keep_validation_paths_in_the_message() {
        let body = signaldb_sdk::types::SchemaError {
            error: "registry document is invalid".to_string(),
            errors: vec![signaldb_sdk::types::ValidationError {
                path: "groups[0].attributes[1].type".to_string(),
                message: "unknown attribute type `strng`".to_string(),
            }],
        };
        let err = signaldb_sdk::Error::ErrorResponse(signaldb_sdk::ResponseValue::new(
            body,
            reqwest::StatusCode::UNPROCESSABLE_ENTITY,
            reqwest::header::HeaderMap::new(),
        ));
        let mapped = map_schema_err(err, "create_schema_registry");
        assert_eq!(mapped.code, ErrorData::invalid_params("", None).code);
        assert!(
            mapped.message.contains("groups[0].attributes[1].type"),
            "{}",
            mapped.message
        );
    }

    #[test]
    fn query_ir_400_surfaces_the_router_error_message() {
        let body = signaldb_sdk::types::ApiErrorBody {
            status: "error".to_string(),
            error_type: "bad_data".to_string(),
            error: "invalid IR document: unknown field `all`, expected one of `traces`, `logs`, \
                     `metrics`, `profiles`"
                .to_string(),
            retry_after_ms: None,
            details: None,
        };
        let err = signaldb_sdk::Error::ErrorResponse(signaldb_sdk::ResponseValue::new(
            body,
            reqwest::StatusCode::BAD_REQUEST,
            reqwest::header::HeaderMap::new(),
        ));
        let mapped = map_api_error_body(err, "query_ir");
        assert_eq!(mapped.code, ErrorData::invalid_params("", None).code);
        assert!(
            mapped.message.contains("unknown field `all`"),
            "router error text should reach the MCP client: {}",
            mapped.message
        );
    }

    #[test]
    fn query_ir_413_is_invalid_params_naming_the_router_error() {
        let body = signaldb_sdk::types::ApiErrorBody {
            status: "error".to_string(),
            error_type: "payload_too_large".to_string(),
            error: "result exceeds the row limit".to_string(),
            retry_after_ms: None,
            details: None,
        };
        let err = signaldb_sdk::Error::ErrorResponse(signaldb_sdk::ResponseValue::new(
            body,
            reqwest::StatusCode::PAYLOAD_TOO_LARGE,
            reqwest::header::HeaderMap::new(),
        ));
        let mapped = map_api_error_body(err, "query_ir");
        assert_eq!(mapped.code, ErrorData::invalid_params("", None).code);
        assert!(mapped.message.contains("row limit"), "{}", mapped.message);
    }

    #[test]
    fn eval_set_409_is_an_invalid_request_naming_the_router_error() {
        let body = signaldb_sdk::types::ApiErrorBody {
            status: "error".to_string(),
            error_type: "conflict".to_string(),
            error: "eval set `refunds` already exists".to_string(),
            retry_after_ms: None,
            details: None,
        };
        let err = signaldb_sdk::Error::ErrorResponse(signaldb_sdk::ResponseValue::new(
            body,
            reqwest::StatusCode::CONFLICT,
            reqwest::header::HeaderMap::new(),
        ));
        let mapped = map_api_error_body(err, "create_eval_set");
        assert_eq!(mapped.code, ErrorData::invalid_request("", None).code);
        assert!(
            mapped.message.contains("already exists"),
            "{}",
            mapped.message
        );
    }

    #[test]
    fn generic_query_ir_tool_parameters_accept_a_v2_heatmap_document() {
        let params: QueryIrParams = serde_json::from_value(serde_json::json!({
            "query": {
                "irVersion": 2, "from": "traces", "range": { "from": "now-1h", "to": "now" },
                "result": "heatmap", "pipeline": [{ "heatmap": {
                    "x": { "step": "1m", "align": "epoch" },
                    "y": { "of": "duration", "bounds": ["1ms"], "overflow": true },
                    "value": { "fn": "count", "as": "count" }
                }}]
            },
            "tenant": "acme", "dataset": "production"
        }))
        .unwrap();
        let request: signaldb_sdk::types::QueryIrRequest =
            serde_json::from_value(params.query).unwrap();
        assert_eq!(request.ir_version, 2);
        assert_eq!(request.result, "heatmap");
        assert!(
            request.pipeline.len() == 1
                && matches!(
                    request.pipeline[0],
                    signaldb_sdk::types::IrStage::Heatmap(_)
                ),
            "the heatmap stage must survive the conversion: {:?}",
            request.pipeline
        );
    }

    #[test]
    fn generic_query_ir_tool_parameters_accept_a_v8_correlate_document() {
        let params: QueryIrParams = serde_json::from_value(serde_json::json!({
            "query": {
                "irVersion": 8, "from": "traces", "range": { "from": "now-1h", "to": "now" },
                "result": "table",
                "pipeline": [
                    { "correlate": { "to": "parent", "kind": "inner" } },
                    { "aggregate": {
                        "by": ["parent.service.name", "service.name"],
                        "aggs": [{ "fn": "count", "as": "n" }]
                    } }
                ]
            },
            "tenant": "acme", "dataset": "production"
        }))
        .unwrap();
        let request: signaldb_sdk::types::QueryIrRequest =
            serde_json::from_value(params.query).unwrap();
        assert_eq!(request.ir_version, 8);
        assert!(
            matches!(
                request.pipeline[0],
                signaldb_sdk::types::IrStage::Correlate(_)
            ),
            "the correlate stage must survive the conversion: {:?}",
            request.pipeline
        );
    }

    #[test]
    fn generic_query_ir_tool_parameters_accept_a_profiles_document() {
        let params: QueryIrParams = serde_json::from_value(serde_json::json!({
            "query": {
                "irVersion": 1, "from": "profiles",
                "range": { "from": "now-1h", "to": "now" },
                "result": "rows", "pipeline": []
            },
            "tenant": "acme", "dataset": "production"
        }))
        .unwrap();
        let request: signaldb_sdk::types::QueryIrRequest =
            serde_json::from_value(params.query).unwrap();
        assert_eq!(request.from, "profiles");
    }

    #[test]
    fn query_ir_tool_parameters_accept_a_json_encoded_string_query() {
        // Some MCP clients stringify nested-object arguments when the
        // advertised schema doesn't declare an explicit type (issue #1113).
        // The tool must still accept the document in that shape.
        let ir_document = serde_json::json!({
            "irVersion": 1, "from": "traces",
            "range": { "from": "now-1h", "to": "now" },
            "result": "rows", "pipeline": []
        });
        let params: QueryIrParams = serde_json::from_value(serde_json::json!({
            "query": ir_document.to_string(),
            "tenant": "acme", "dataset": "production"
        }))
        .unwrap();
        assert_eq!(params.query, ir_document);
    }

    #[test]
    fn query_ir_tool_merges_page_size_and_cursor_into_the_document() {
        let params: QueryIrParams = serde_json::from_value(serde_json::json!({
            "query": {
                "irVersion": 14, "from": "logs",
                "range": { "from": "now-1h", "to": "now" },
                "result": "rows", "pipeline": [], "page": { "size": 10 }
            },
            "tenant": "acme", "dataset": "production",
            "page_size": 50, "cursor": "sdbc1.a.b"
        }))
        .unwrap();
        let page = params.request().unwrap().page.expect("page");
        assert_eq!(page.size, Some(50));
        assert_eq!(page.cursor.as_deref(), Some("sdbc1.a.b"));

        let plain: QueryIrParams = serde_json::from_value(serde_json::json!({
            "query": { "irVersion": 1, "from": "logs",
                       "range": { "from": "now-1h", "to": "now" },
                       "result": "rows", "pipeline": [] },
            "tenant": "acme", "dataset": "production"
        }))
        .unwrap();
        assert!(plain.request().unwrap().page.is_none());

        let zero: QueryIrParams = serde_json::from_value(serde_json::json!({
            "query": { "irVersion": 14, "from": "logs",
                       "range": { "from": "now-1h", "to": "now" },
                       "result": "rows", "pipeline": [] },
            "tenant": "acme", "dataset": "production", "page_size": 0
        }))
        .unwrap();
        assert!(
            zero.request().is_err(),
            "an out-of-range page_size is a tool error"
        );
    }

    #[test]
    fn query_ir_tool_passes_a_tail_cursor_through() {
        let params: QueryIrParams = serde_json::from_value(serde_json::json!({
            "query": { "irVersion": 15, "from": "logs",
                       "range": { "from": "now-15m", "to": "now" },
                       "result": "rows", "pipeline": [] },
            "tenant": "acme", "dataset": "production",
            "tail": { "cursor": "sdbc1.t.u", "settle": "5s" }
        }))
        .unwrap();
        let tail = params.request().unwrap().tail.expect("tail");
        assert_eq!(tail.cursor.as_deref(), Some("sdbc1.t.u"));
        assert_eq!(tail.settle.as_deref(), Some("5s"));
    }

    #[test]
    fn query_ir_tool_schema_declares_query_as_an_object() {
        // A bare `serde_json::Value` field renders with no "type" at all,
        // which is what let a strict MCP client stringify the argument in
        // the first place (issue #1113).
        let schema = rmcp::schemars::schema_for!(QueryIrParams);
        let query_type = schema
            .pointer("/properties/query/type")
            .and_then(|t| t.as_str());
        assert_eq!(query_type, Some("object"));
    }

    // `complete_impl` is exercised directly (like `server_info` above) rather
    // than through a client<->server transport: the crate's in-memory duplex
    // test transport carries no HTTP layer, so nothing would ever populate
    // the `Extension<Parts>` a router-forwarding completion needs. See
    // `tests/prompts_and_completions.rs` for the completions that need no
    // credential, which *are* tested over a real transport.

    /// Run `complete_impl` for one prompt argument against a mock router that
    /// answers `POST /api/v1/query` with `response_body`, returning the
    /// suggestions and the IR document the completion sent.
    async fn complete_against_ir(
        prompt: &str,
        argument: &str,
        prefix: &str,
        response_body: &'static str,
    ) -> (Vec<String>, serde_json::Value) {
        let (base_url, router) =
            mock_capturing_router("POST /api/v1/query", 200, response_body).await;
        let parts = RequestBuilder::new()
            .header(AUTHORIZATION, "Bearer valid-token")
            .body(())
            .expect("build request")
            .into_parts()
            .0;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        let result = server
            .complete_impl(
                rmcp::model::CompleteRequestParams::new(
                    Reference::for_prompt(prompt),
                    rmcp::model::ArgumentInfo::new(argument, prefix),
                ),
                Some(parts),
            )
            .await;

        let request = router.await.expect("mock router task panicked");
        (result.completion.values, captured_json_body(&request))
    }

    #[tokio::test]
    async fn completion_suggests_service_names_from_maintained_statistics() {
        const VALUES: &str = r#"{"result":"metadata","window":{"start_ns":0,"end_ns":1},"metadata":{"kind":"values","values":[{"value":"checkout","count":3,"origin":"statistics"},{"value":"checkout-worker","count":2,"origin":"statistics"},{"value":"payments","count":1,"origin":"statistics"}],"truncated":false,"cost":{"mode":"metadata","window_scoped":false,"sampled":false,"approximate":true,"partial":false}}}"#;

        let (values, document) =
            complete_against_ir("find_recent_errors", "service", "checkout", VALUES).await;

        assert_eq!(values, vec!["checkout", "checkout-worker"]);
        assert_eq!(document["from"], "traces");
        assert_eq!(document["result"], "metadata");
        assert_eq!(
            document["pipeline"][0]["describe"],
            serde_json::json!({"target": "values", "field": "service.name", "limit": 100})
        );
    }

    #[tokio::test]
    async fn completion_samples_service_names_when_no_statistics_cover_them() {
        const UNCOVERED: &str = r#"{"result":"metadata","window":{"start_ns":0,"end_ns":1},"metadata":{"kind":"values","truncated":false,"hint":"sample","cost":{"mode":"none","window_scoped":false,"sampled":false,"approximate":false,"partial":false}}}"#;
        const SAMPLED: &str = r#"{"result":"metadata","window":{"start_ns":0,"end_ns":1},"metadata":{"kind":"values","values":[{"value":"checkout","count":3,"origin":"sampled"}],"truncated":false,"cost":{"mode":"sampled_scan","window_scoped":true,"sampled":true,"approximate":true,"partial":false}}}"#;
        let (base_url, router) = mock_json_router_sequence(vec![
            ("POST /api/v1/query", UNCOVERED),
            ("POST /api/v1/query", SAMPLED),
        ])
        .await;
        let parts = RequestBuilder::new()
            .header(AUTHORIZATION, "Bearer valid-token")
            .body(())
            .expect("build request")
            .into_parts()
            .0;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        let result = server
            .complete_impl(
                rmcp::model::CompleteRequestParams::new(
                    Reference::for_prompt("find_recent_errors"),
                    rmcp::model::ArgumentInfo::new("service", "check"),
                ),
                Some(parts),
            )
            .await;

        assert_eq!(result.completion.values, vec!["checkout"]);
        let requests = router.await.expect("mock router task panicked");
        assert_eq!(
            captured_json_body(&requests[1])["pipeline"][0]["describe"],
            serde_json::json!({"target": "values", "field": "service.name", "limit": 100, "sample": true})
        );
    }

    #[tokio::test]
    async fn completion_suggests_matching_metric_names() {
        const VALUES: &str = r#"{"result":"metadata","window":{"start_ns":0,"end_ns":1},"metadata":{"kind":"values","values":[{"value":"http_requests_total","count":9,"origin":"sampled"},{"value":"http_request_duration_seconds","count":4,"origin":"sampled"},{"value":"process_cpu_seconds_total","count":1,"origin":"sampled"}],"truncated":false,"cost":{"mode":"sampled_scan","window_scoped":true,"sampled":true,"approximate":true,"partial":false}}}"#;

        let (values, document) =
            complete_against_ir("build_promql_query", "metric", "http_request", VALUES).await;

        assert_eq!(
            values,
            vec!["http_requests_total", "http_request_duration_seconds"]
        );
        assert_eq!(document["from"], "metrics");
        assert_eq!(
            document["pipeline"][0]["describe"],
            serde_json::json!({"target": "values", "field": "metric.name", "limit": 100, "sample": true})
        );
    }

    #[tokio::test]
    async fn completion_is_empty_without_a_credential() {
        let server = McpServer::new(
            "http://router.invalid".to_string(),
            std::time::Duration::from_secs(1),
        );

        let result = server
            .complete_impl(
                rmcp::model::CompleteRequestParams::new(
                    Reference::for_prompt("build_promql_query"),
                    rmcp::model::ArgumentInfo::new("metric", "http"),
                ),
                None,
            )
            .await;

        assert!(result.completion.values.is_empty());
    }

    #[tokio::test]
    async fn completion_degrades_to_empty_when_the_router_is_unreachable() {
        let parts = RequestBuilder::new()
            .header(AUTHORIZATION, "Bearer valid-token")
            .body(())
            .expect("build request")
            .into_parts()
            .0;
        // Port 1 is a reserved, never-listening port.
        let server = McpServer::new(
            "http://127.0.0.1:1".to_string(),
            std::time::Duration::from_secs(1),
        );

        let result = server
            .complete_impl(
                rmcp::model::CompleteRequestParams::new(
                    Reference::for_prompt("build_promql_query"),
                    rmcp::model::ArgumentInfo::new("metric", "http"),
                ),
                Some(parts),
            )
            .await;

        assert!(
            result.completion.values.is_empty(),
            "a downstream failure must degrade to no suggestions, not an error"
        );
    }

    // ---- API-key tool dataset_ids / clear_dataset_restriction (phase 5.1
    // of multi-dataset-key-restriction) ----

    #[tokio::test]
    async fn create_api_key_forwards_dataset_ids() {
        let (base_url, router) = mock_capturing_router(
            "POST /api/v1/tenants/acme/api-keys",
            201,
            r#"{"created_at":"2024-01-01T00:00:00Z","id":"key-1","key":"secret","scopes":["traces:read"],"dataset_ids":["production","staging"]}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        server
            .create_api_key(
                Extension(valid_parts()),
                Parameters(CreateApiKeyParams {
                    tenant_id: "acme".to_string(),
                    name: None,
                    scopes: vec!["traces:read".to_string()],
                    dataset_ids: Some(vec!["production".to_string(), "staging".to_string()]),
                    allowed_origins: None,
                }),
            )
            .await
            .expect("create_api_key succeeds");

        let request = router.await.expect("mock router task panicked");
        let body = captured_json_body(&request);
        assert_eq!(
            body["dataset_ids"],
            serde_json::json!(["production", "staging"])
        );
    }

    #[tokio::test]
    async fn membership_tool_forwards_and_displays_dataset_grants() {
        let (base_url, router) = mock_capturing_router(
            "PUT /api/v1/tenants/acme/memberships",
            200,
            r#"{"user_id":"u1","email":"dev@example.com","role":"viewer","granted_by":"local","dataset_grants":["dataset:manage:staging"]}"#,
        ).await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));
        let result = server
            .tenant_upsert_membership(
                Parameters(TenantUpsertMembershipParams {
                    tenant_id: "acme".into(),
                    email: "dev@example.com".into(),
                    role: TenantMembershipRole::Viewer,
                    dataset_grants: Some(vec!["dataset:manage:staging".into()]),
                }),
                Extension(valid_parts()),
            )
            .await
            .unwrap();
        let body = captured_json_body(&router.await.unwrap());
        assert_eq!(
            body["dataset_grants"],
            serde_json::json!(["dataset:manage:staging"])
        );
        assert_eq!(text_json(&result)["dataset_grants"], body["dataset_grants"]);
    }

    #[tokio::test]
    async fn tenant_create_api_key_forwards_dataset_ids() {
        let (base_url, router) = mock_capturing_router(
            "POST /api/v1/tenants/acme/api-keys",
            201,
            r#"{"id":"key-1","key":"secret","scopes":["traces:read"],"dataset_ids":["production"]}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        server
            .tenant_create_api_key(
                Parameters(TenantCreateApiKeyParams {
                    tenant_id: "acme".to_string(),
                    name: None,
                    scopes: vec!["traces:read".to_string()],
                    dataset_ids: Some(vec!["production".to_string()]),
                    allowed_origins: None,
                }),
                Extension(valid_parts()),
            )
            .await
            .expect("tenant_create_api_key succeeds");

        let request = router.await.expect("mock router task panicked");
        let body = captured_json_body(&request);
        assert_eq!(body["dataset_ids"], serde_json::json!(["production"]));
    }

    #[tokio::test]
    async fn update_api_key_scopes_forwards_dataset_ids_and_clear_flag() {
        let (base_url, router) = mock_capturing_router(
            "PATCH /api/v1/tenants/acme/api-keys/key-1",
            200,
            r#"{"created_at":"2024-01-01T00:00:00Z","id":"key-1","revoked":false}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        server
            .update_api_key_scopes(
                Extension(valid_parts()),
                Parameters(UpdateApiKeyScopesParams {
                    tenant_id: "acme".to_string(),
                    key_id: "key-1".to_string(),
                    scopes: None,
                    dataset_ids: Some(vec!["production".to_string()]),
                    clear_dataset_restriction: false,
                    allowed_origins: None,
                    clear_allowed_origins: false,
                }),
            )
            .await
            .expect("update_api_key_scopes succeeds");

        let request = router.await.expect("mock router task panicked");
        let body = captured_json_body(&request);
        assert_eq!(body["dataset_ids"], serde_json::json!(["production"]));
    }

    #[tokio::test]
    async fn update_api_key_scopes_forwards_clear_dataset_restriction() {
        let (base_url, router) = mock_capturing_router(
            "PATCH /api/v1/tenants/acme/api-keys/key-1",
            200,
            r#"{"created_at":"2024-01-01T00:00:00Z","id":"key-1","revoked":false}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        server
            .update_api_key_scopes(
                Extension(valid_parts()),
                Parameters(UpdateApiKeyScopesParams {
                    tenant_id: "acme".to_string(),
                    key_id: "key-1".to_string(),
                    scopes: None,
                    dataset_ids: None,
                    clear_dataset_restriction: true,
                    allowed_origins: None,
                    clear_allowed_origins: false,
                }),
            )
            .await
            .expect("update_api_key_scopes succeeds");

        let request = router.await.expect("mock router task panicked");
        let body = captured_json_body(&request);
        assert_eq!(body["clear_dataset_restriction"], serde_json::json!(true));
    }

    #[tokio::test]
    async fn tenant_update_api_key_forwards_dataset_ids_and_clear_flag() {
        let (base_url, router) = mock_capturing_router(
            "PATCH /api/v1/tenants/acme/api-keys/key-1",
            200,
            r#"{"created_at":"2024-01-01T00:00:00Z","id":"key-1","revoked":false}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        server
            .tenant_update_api_key(
                Parameters(TenantUpdateApiKeyParams {
                    tenant_id: "acme".to_string(),
                    key_id: "key-1".to_string(),
                    scopes: None,
                    dataset_ids: Some(vec!["staging".to_string()]),
                    clear_dataset_restriction: false,
                    allowed_origins: None,
                    clear_allowed_origins: false,
                }),
                Extension(valid_parts()),
            )
            .await
            .expect("tenant_update_api_key succeeds");

        let request = router.await.expect("mock router task panicked");
        let body = captured_json_body(&request);
        assert_eq!(body["dataset_ids"], serde_json::json!(["staging"]));
    }

    #[tokio::test]
    async fn tenant_update_api_key_forwards_clear_dataset_restriction() {
        let (base_url, router) = mock_capturing_router(
            "PATCH /api/v1/tenants/acme/api-keys/key-1",
            200,
            r#"{"created_at":"2024-01-01T00:00:00Z","id":"key-1","revoked":false}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        server
            .tenant_update_api_key(
                Parameters(TenantUpdateApiKeyParams {
                    tenant_id: "acme".to_string(),
                    key_id: "key-1".to_string(),
                    scopes: None,
                    dataset_ids: None,
                    clear_dataset_restriction: true,
                    allowed_origins: None,
                    clear_allowed_origins: false,
                }),
                Extension(valid_parts()),
            )
            .await
            .expect("tenant_update_api_key succeeds");

        let request = router.await.expect("mock router task panicked");
        let body = captured_json_body(&request);
        assert_eq!(body["clear_dataset_restriction"], serde_json::json!(true));
    }

    /// D1a: `clear_dataset_restriction: true` together with a non-empty
    /// `dataset_ids` is contradictory and must be rejected before any router
    /// request is made — the router base URL is deliberately invalid so the
    /// test fails loudly if the handler tries to reach it anyway.
    #[tokio::test]
    async fn update_api_key_scopes_rejects_contradictory_dataset_update_without_calling_router() {
        let server = McpServer::new(
            "http://router.invalid".to_string(),
            std::time::Duration::from_secs(1),
        );

        let err = server
            .update_api_key_scopes(
                Extension(valid_parts()),
                Parameters(UpdateApiKeyScopesParams {
                    tenant_id: "acme".to_string(),
                    key_id: "key-1".to_string(),
                    scopes: None,
                    dataset_ids: Some(vec!["production".to_string()]),
                    clear_dataset_restriction: true,
                    allowed_origins: None,
                    clear_allowed_origins: false,
                }),
            )
            .await
            .expect_err("a contradictory dataset_ids + clear_dataset_restriction must be rejected");

        assert!(
            err.message.contains("dataset_ids")
                && err.message.contains("clear_dataset_restriction"),
            "got {}",
            err.message
        );
    }

    #[tokio::test]
    async fn tenant_update_api_key_rejects_contradictory_dataset_update_without_calling_router() {
        let server = McpServer::new(
            "http://router.invalid".to_string(),
            std::time::Duration::from_secs(1),
        );

        let err = server
            .tenant_update_api_key(
                Parameters(TenantUpdateApiKeyParams {
                    tenant_id: "acme".to_string(),
                    key_id: "key-1".to_string(),
                    scopes: None,
                    dataset_ids: Some(vec!["production".to_string(), "staging".to_string()]),
                    clear_dataset_restriction: true,
                    allowed_origins: None,
                    clear_allowed_origins: false,
                }),
                Extension(valid_parts()),
            )
            .await
            .expect_err("a contradictory dataset_ids + clear_dataset_restriction must be rejected");

        assert!(
            err.message.contains("dataset_ids")
                && err.message.contains("clear_dataset_restriction"),
            "got {}",
            err.message
        );
    }

    // ---- API-key tool allowed_origins / clear_allowed_origins ----

    #[tokio::test]
    async fn create_api_key_forwards_allowed_origins() {
        let (base_url, router) = mock_capturing_router(
            "POST /api/v1/tenants/acme/api-keys",
            201,
            r#"{"created_at":"2024-01-01T00:00:00Z","id":"key-1","key":"secret","scopes":["traces:read"],"allowed_origins":["https://a.example","https://b.example"]}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        server
            .create_api_key(
                Extension(valid_parts()),
                Parameters(CreateApiKeyParams {
                    tenant_id: "acme".to_string(),
                    name: None,
                    scopes: vec!["traces:read".to_string()],
                    dataset_ids: None,
                    allowed_origins: Some(vec![
                        "https://a.example".to_string(),
                        "https://b.example".to_string(),
                    ]),
                }),
            )
            .await
            .expect("create_api_key succeeds");

        let request = router.await.expect("mock router task panicked");
        let body = captured_json_body(&request);
        assert_eq!(
            body["allowed_origins"],
            serde_json::json!(["https://a.example", "https://b.example"])
        );
    }

    #[tokio::test]
    async fn tenant_create_api_key_forwards_allowed_origins() {
        let (base_url, router) = mock_capturing_router(
            "POST /api/v1/tenants/acme/api-keys",
            201,
            r#"{"id":"key-1","key":"secret","scopes":["traces:read"],"allowed_origins":["https://a.example"]}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        server
            .tenant_create_api_key(
                Parameters(TenantCreateApiKeyParams {
                    tenant_id: "acme".to_string(),
                    name: None,
                    scopes: vec!["traces:read".to_string()],
                    dataset_ids: None,
                    allowed_origins: Some(vec!["https://a.example".to_string()]),
                }),
                Extension(valid_parts()),
            )
            .await
            .expect("tenant_create_api_key succeeds");

        let request = router.await.expect("mock router task panicked");
        let body = captured_json_body(&request);
        assert_eq!(
            body["allowed_origins"],
            serde_json::json!(["https://a.example"])
        );
    }

    #[tokio::test]
    async fn update_api_key_scopes_forwards_allowed_origins_and_clear_flag() {
        let (base_url, router) = mock_capturing_router(
            "PATCH /api/v1/tenants/acme/api-keys/key-1",
            200,
            r#"{"created_at":"2024-01-01T00:00:00Z","id":"key-1","revoked":false}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        server
            .update_api_key_scopes(
                Extension(valid_parts()),
                Parameters(UpdateApiKeyScopesParams {
                    tenant_id: "acme".to_string(),
                    key_id: "key-1".to_string(),
                    scopes: None,
                    dataset_ids: None,
                    clear_dataset_restriction: false,
                    allowed_origins: Some(vec!["https://a.example".to_string()]),
                    clear_allowed_origins: false,
                }),
            )
            .await
            .expect("update_api_key_scopes succeeds");

        let request = router.await.expect("mock router task panicked");
        let body = captured_json_body(&request);
        assert_eq!(
            body["allowed_origins"],
            serde_json::json!(["https://a.example"])
        );
    }

    #[tokio::test]
    async fn update_api_key_scopes_forwards_clear_allowed_origins() {
        let (base_url, router) = mock_capturing_router(
            "PATCH /api/v1/tenants/acme/api-keys/key-1",
            200,
            r#"{"created_at":"2024-01-01T00:00:00Z","id":"key-1","revoked":false}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        server
            .update_api_key_scopes(
                Extension(valid_parts()),
                Parameters(UpdateApiKeyScopesParams {
                    tenant_id: "acme".to_string(),
                    key_id: "key-1".to_string(),
                    scopes: None,
                    dataset_ids: None,
                    clear_dataset_restriction: false,
                    allowed_origins: None,
                    clear_allowed_origins: true,
                }),
            )
            .await
            .expect("update_api_key_scopes succeeds");

        let request = router.await.expect("mock router task panicked");
        let body = captured_json_body(&request);
        assert_eq!(body["clear_allowed_origins"], serde_json::json!(true));
    }

    #[tokio::test]
    async fn tenant_update_api_key_forwards_allowed_origins_and_clear_flag() {
        let (base_url, router) = mock_capturing_router(
            "PATCH /api/v1/tenants/acme/api-keys/key-1",
            200,
            r#"{"created_at":"2024-01-01T00:00:00Z","id":"key-1","revoked":false}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        server
            .tenant_update_api_key(
                Parameters(TenantUpdateApiKeyParams {
                    tenant_id: "acme".to_string(),
                    key_id: "key-1".to_string(),
                    scopes: None,
                    dataset_ids: None,
                    clear_dataset_restriction: false,
                    allowed_origins: Some(vec!["https://a.example".to_string()]),
                    clear_allowed_origins: false,
                }),
                Extension(valid_parts()),
            )
            .await
            .expect("tenant_update_api_key succeeds");

        let request = router.await.expect("mock router task panicked");
        let body = captured_json_body(&request);
        assert_eq!(
            body["allowed_origins"],
            serde_json::json!(["https://a.example"])
        );
    }

    #[tokio::test]
    async fn tenant_update_api_key_forwards_clear_allowed_origins() {
        let (base_url, router) = mock_capturing_router(
            "PATCH /api/v1/tenants/acme/api-keys/key-1",
            200,
            r#"{"created_at":"2024-01-01T00:00:00Z","id":"key-1","revoked":false}"#,
        )
        .await;
        let server = McpServer::new(base_url, std::time::Duration::from_secs(1));

        server
            .tenant_update_api_key(
                Parameters(TenantUpdateApiKeyParams {
                    tenant_id: "acme".to_string(),
                    key_id: "key-1".to_string(),
                    scopes: None,
                    dataset_ids: None,
                    clear_dataset_restriction: false,
                    allowed_origins: None,
                    clear_allowed_origins: true,
                }),
                Extension(valid_parts()),
            )
            .await
            .expect("tenant_update_api_key succeeds");

        let request = router.await.expect("mock router task panicked");
        let body = captured_json_body(&request);
        assert_eq!(body["clear_allowed_origins"], serde_json::json!(true));
    }

    /// `clear_allowed_origins: true` together with a non-empty
    /// `allowed_origins` is contradictory and must be rejected before any
    /// router request is made — the router base URL is deliberately invalid
    /// so the test fails loudly if the handler tries to reach it anyway.
    #[tokio::test]
    async fn update_api_key_scopes_rejects_contradictory_origin_update_without_calling_router() {
        let server = McpServer::new(
            "http://router.invalid".to_string(),
            std::time::Duration::from_secs(1),
        );

        let err = server
            .update_api_key_scopes(
                Extension(valid_parts()),
                Parameters(UpdateApiKeyScopesParams {
                    tenant_id: "acme".to_string(),
                    key_id: "key-1".to_string(),
                    scopes: None,
                    dataset_ids: None,
                    clear_dataset_restriction: false,
                    allowed_origins: Some(vec!["https://a.example".to_string()]),
                    clear_allowed_origins: true,
                }),
            )
            .await
            .expect_err("a contradictory allowed_origins + clear_allowed_origins must be rejected");

        assert!(
            err.message.contains("allowed_origins")
                && err.message.contains("clear_allowed_origins"),
            "got {}",
            err.message
        );
    }

    #[tokio::test]
    async fn tenant_update_api_key_rejects_contradictory_origin_update_without_calling_router() {
        let server = McpServer::new(
            "http://router.invalid".to_string(),
            std::time::Duration::from_secs(1),
        );

        let err = server
            .tenant_update_api_key(
                Parameters(TenantUpdateApiKeyParams {
                    tenant_id: "acme".to_string(),
                    key_id: "key-1".to_string(),
                    scopes: None,
                    dataset_ids: None,
                    clear_dataset_restriction: false,
                    allowed_origins: Some(vec![
                        "https://a.example".to_string(),
                        "https://b.example".to_string(),
                    ]),
                    clear_allowed_origins: true,
                }),
                Extension(valid_parts()),
            )
            .await
            .expect_err("a contradictory allowed_origins + clear_allowed_origins must be rejected");

        assert!(
            err.message.contains("allowed_origins")
                && err.message.contains("clear_allowed_origins"),
            "got {}",
            err.message
        );
    }
}

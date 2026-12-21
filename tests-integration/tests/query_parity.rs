//! Whole-SDK cross-surface parity (see the `client-surface-parity` spec,
//! design D3 of `mcp-admin-tool-parity`).
//!
//! Every operation `signaldb_sdk::OPERATIONS` lists (derived from the OpenAPI
//! document by `cargo xtask generate`) must be reachable through a CLI
//! command and an MCP tool, unless excluded or temporarily deferred. Two
//! narrower rules from the original query-language-only version of this test
//! are kept as explicit assertions: every query language has a CLI `query`
//! flag, and SQL — served over Arrow Flight, which the MCP server (an HTTP
//! forwarder with no Flight client) cannot reach — stays CLI-only.

// This file is both a standalone test crate and a module of the integration suite.
#[path = "query_parity/deferrals.rs"]
mod deferrals;

use clap::CommandFactory;
use deferrals::{DEFERRED, Surface};
use std::collections::HashSet;

use mcp_server::server::McpServer;

/// Operations intentionally reachable from only one surface (or from
/// neither CLI nor MCP), with the reason. Every entry must still name an
/// operation `signaldb_sdk::OPERATIONS` actually has — `stale_exclusions_are_rejected`
/// below fails the moment one doesn't.
const EXCLUDED: &[(&str, &str)] = &[
    (
        "query_single_trace",
        "external Tempo compatibility endpoint. Both --trace-id and get_trace use query_ir for full span detail",
    ),
    (
        "oauth_consent_context",
        "browser OAuth 2.1 consent flow, authenticated by the session cookie — no CLI or MCP surface makes sense",
    ),
    (
        "oauth_consent_decision",
        "browser OAuth 2.1 consent flow, authenticated by the session cookie — no CLI or MCP surface makes sense",
    ),
    (
        "login_config",
        "the browser login page's credential probe (which sign-in methods to offer) — the CLI and MCP have no login page (dedicated-login-page)",
    ),
    (
        "current_session",
        "browser session introspection authenticated by the session cookie alone — no CLI or MCP surface makes sense (dedicated-login-page)",
    ),
    (
        "create_session",
        "browser password login that mints the UI session cookie — the CLI and MCP authenticate with API keys, not sessions",
    ),
    (
        "delete_session",
        "browser logout that revokes the UI session cookie — the CLI and MCP hold no session to end",
    ),
    (
        "session_oidc_start",
        "browser OIDC SSO redirect flow (change: oidc-login) — UI/HTTP-only, no CLI command or MCP tool makes sense",
    ),
    (
        "session_oidc_callback",
        "browser OIDC SSO redirect flow (change: oidc-login) — UI/HTTP-only, no CLI command or MCP tool makes sense",
    ),
    (
        "session_oidc_provider_start",
        "browser OIDC SSO redirect flow for one of several providers (change: oidc-multiple-providers) — UI/HTTP-only, no CLI command or MCP tool makes sense",
    ),
    (
        "session_oidc_provider_callback",
        "browser OIDC SSO redirect flow for one of several providers (change: oidc-multiple-providers) — UI/HTTP-only, no CLI command or MCP tool makes sense",
    ),
    (
        "session_oidc_backchannel_logout",
        "OIDC back-channel logout called by the identity provider with a signed logout token (change: oidc-backchannel-logout) — no CLI command or MCP tool makes sense",
    ),
    (
        "github_callback",
        "browser redirect completing the GitHub App install flow, bound to the admin's session cookie (change: github-app-source-context) — no CLI command or MCP tool makes sense",
    ),
    (
        "source_context_availability",
        "the Explore UI's read-level probe for whether to offer \"View source\" (change: github-app-source-context); the lookup itself already answers not_configured/no_installation, so no CLI or MCP surface is owed",
    ),
    (
        "search_tags",
        "compat metadata endpoint for external clients; first parties use query_ir describe",
    ),
    (
        "search_tag_values",
        "compat metadata endpoint for external clients; first parties use query_ir describe",
    ),
    (
        "search_tags_v2",
        "compat metadata endpoint for external clients; first parties use query_ir describe",
    ),
    (
        "search_tag_values_v2",
        "compat metadata endpoint for external clients; first parties use query_ir describe",
    ),
    (
        "logql_labels",
        "compat metadata endpoint for external clients; first parties use query_ir describe",
    ),
    (
        "logql_label_values",
        "compat metadata endpoint for external clients; first parties use query_ir describe",
    ),
    (
        "promql_labels",
        "compat metadata endpoint for external clients; first parties use query_ir describe",
    ),
    (
        "promql_label_values",
        "compat metadata endpoint for external clients; first parties use query_ir describe",
    ),
    (
        "pyroscope_label_names",
        "compat metadata endpoint for external clients; the CLI `profiles labels`/`label-values` still call it, while the MCP server reaches profile labels through `discover_attributes` (query_ir describe)",
    ),
    (
        "pyroscope_render",
        "compat profile endpoint for external clients; the CLI `profiles render` still calls it, while the MCP `search_profiles` reads the query_ir flamegraph envelope",
    ),
    (
        "pyroscope_render_diff",
        "compat profile endpoint for external clients; the CLI `profiles diff` still calls it, while the MCP `compare_profiles` reads the query_ir flamegraph envelope with a baseline",
    ),
    (
        "pyroscope_profile_types",
        "compat profile endpoint for external clients; the CLI `profiles types` still calls it, while the MCP `discover_profile_types` groups the query_ir profiles source",
    ),
    (
        "profiles_by_trace",
        "the CLI `profiles by-trace` still calls it, while the MCP `profiles_for_trace` reads query_ir profile rows filtered on trace.id",
    ),
    (
        "pyroscope_label_values",
        "compat metadata endpoint for external clients; the CLI `profiles labels`/`label-values` still call it, while the MCP server reaches profile labels through `discover_attributes` (query_ir describe)",
    ),
];

/// How an operation is reached through the CLI: either a subcommand path
/// (`["admin", "tenant", "list"]`) or a flag id on the `query` command
/// (`--promql`, `--ir`, `--trace-id`, ...).
#[derive(Clone, Copy)]
enum CliSurface {
    Path(&'static [&'static str]),
    QueryFlag(&'static str),
}

/// `(operation, CLI surface, MCP tool name)`. Every non-excluded operation in
/// `signaldb_sdk::OPERATIONS` must appear here exactly once; stale entries
/// (naming an operation that no longer exists) fail loudly, same as a
/// missing one.
const MANIFEST: &[(&str, CliSurface, &str)] = &[
    // ---- Admin (platform-admin, admin API) ----
    (
        "list_tenants",
        CliSurface::Path(&["admin", "tenant", "list"]),
        "list_tenants",
    ),
    (
        "get_tenant",
        CliSurface::Path(&["admin", "tenant", "get"]),
        "get_tenant",
    ),
    (
        "create_tenant",
        CliSurface::Path(&["admin", "tenant", "create"]),
        "create_tenant",
    ),
    (
        "update_tenant",
        CliSurface::Path(&["admin", "tenant", "update"]),
        "update_tenant",
    ),
    (
        "delete_tenant",
        CliSurface::Path(&["admin", "tenant", "delete"]),
        "delete_tenant",
    ),
    (
        "list_users",
        CliSurface::Path(&["user", "list"]),
        "list_users",
    ),
    (
        "create_user",
        CliSurface::Path(&["user", "create"]),
        "create_user",
    ),
    (
        "list_datasets",
        CliSurface::Path(&["admin", "dataset", "list"]),
        "list_datasets",
    ),
    (
        "create_dataset",
        CliSurface::Path(&["admin", "dataset", "create"]),
        "create_dataset",
    ),
    (
        "delete_dataset",
        CliSurface::Path(&["admin", "dataset", "delete"]),
        "delete_dataset",
    ),
    (
        "list_api_keys",
        CliSurface::Path(&["admin", "api-key", "list"]),
        "list_api_keys",
    ),
    (
        "create_api_key",
        CliSurface::Path(&["admin", "api-key", "create"]),
        "create_api_key",
    ),
    (
        "update_api_key",
        CliSurface::Path(&["admin", "api-key", "update"]),
        "update_api_key_scopes",
    ),
    (
        "revoke_api_key",
        CliSurface::Path(&["admin", "api-key", "revoke"]),
        "revoke_api_key",
    ),
    // ---- Tenant-scoped resources (issue #1561: `list_datasets`,
    // `create_dataset`, `list_api_keys`, etc. no longer split into a
    // separate `manage_`-prefixed operation for the tenant's own view —
    // every caller (instance admin, break-glass admin key, or a
    // `tenant:manage` credential for that tenant) hits the one operation
    // above; the CLI's `tenant ...` subtree and `admin ...` subtree both
    // call it, differing only in which credential they authenticate with)
    // ----
    (
        "list_memberships",
        CliSurface::Path(&["tenant", "membership", "list"]),
        "tenant_list_memberships",
    ),
    (
        "upsert_membership",
        CliSurface::Path(&["tenant", "membership", "set"]),
        "tenant_upsert_membership",
    ),
    (
        "remove_membership",
        CliSurface::Path(&["tenant", "membership", "remove"]),
        "tenant_remove_membership",
    ),
    (
        "get_schema",
        CliSurface::Path(&["tenant", "schema", "get"]),
        "tenant_get_schema",
    ),
    // ---- Tenant signal tables (tenant self-service API) ----
    (
        "list_tenant_tables",
        CliSurface::Path(&["tenant", "table", "list"]),
        "tenant_list_tables",
    ),
    (
        "create_tenant_tables",
        CliSurface::Path(&["tenant", "table", "provision"]),
        "tenant_create_tables",
    ),
    (
        "list_tenant_schemas",
        CliSurface::Path(&["tenant", "table", "schemas"]),
        "tenant_list_table_schemas",
    ),
    (
        "list_available_schemas",
        CliSurface::Path(&["tenant", "table", "available-schemas"]),
        "list_available_table_schemas",
    ),
    // ---- Tenant GitHub App installations (management API) ----
    (
        "start_github_link",
        CliSurface::Path(&["tenant", "github", "link"]),
        "tenant_start_github_link",
    ),
    (
        "list_github_installations",
        CliSurface::Path(&["tenant", "github", "list"]),
        "tenant_list_github_installations",
    ),
    (
        "remove_github_installation",
        CliSurface::Path(&["tenant", "github", "remove"]),
        "tenant_remove_github_installation",
    ),
    (
        "attach_github_installation",
        CliSurface::Path(&["tenant", "github", "attach"]),
        "tenant_attach_github_installation",
    ),
    // ---- Source context (tenant self-service API; any valid key of the
    // tenant that can read a signal, not `tenant:manage`) ----
    (
        "source_context",
        CliSurface::Path(&["tenant", "source-context"]),
        "get_source_context",
    ),
    // ---- Operational control ----
    (
        "ops_compact",
        CliSurface::Path(&["ops", "compact", "run"]),
        "compact_run",
    ),
    (
        "ops_compact_status",
        CliSurface::Path(&["ops", "compact", "status"]),
        "compact_status",
    ),
    (
        "ops_compact_dry_run",
        CliSurface::Path(&["ops", "compact", "dry-run"]),
        "compact_dry_run",
    ),
    // ---- Schema registry ----
    (
        "schema_list_registries",
        CliSurface::Path(&["schema", "registry", "list"]),
        "list_schema_registries",
    ),
    (
        "schema_get_registry",
        CliSurface::Path(&["schema", "registry", "get"]),
        "get_schema_registry",
    ),
    (
        "schema_create_registry",
        CliSurface::Path(&["admin", "schema", "create"]),
        "create_schema_registry",
    ),
    (
        "schema_replace_registry",
        CliSurface::Path(&["admin", "schema", "replace"]),
        "replace_schema_registry",
    ),
    (
        "schema_delete_registry",
        CliSurface::Path(&["admin", "schema", "delete"]),
        "delete_schema_registry",
    ),
    (
        "schema_validate_registry",
        CliSurface::Path(&["admin", "schema", "validate"]),
        "validate_schema_registry",
    ),
    (
        "schema_resolve_attribute",
        CliSurface::Path(&["schema", "attribute", "get"]),
        "resolve_attribute",
    ),
    (
        "schema_search_attributes",
        CliSurface::Path(&["schema", "attribute", "search"]),
        "search_schema",
    ),
    (
        "schema_resolve_entity",
        CliSurface::Path(&["schema", "entity", "get"]),
        "resolve_entity",
    ),
    (
        "schema_search_entities",
        CliSurface::Path(&["schema", "entity", "search"]),
        "search_schema",
    ),
    (
        "schema_resolve_metric",
        CliSurface::Path(&["schema", "metric", "get"]),
        "resolve_metric",
    ),
    (
        "schema_search_metrics",
        CliSurface::Path(&["schema", "metric", "search"]),
        "search_schema",
    ),
    // ---- Telemetry processors ----
    (
        "processors_list",
        CliSurface::Path(&["processors", "list"]),
        "list_processors",
    ),
    (
        "processors_get",
        CliSurface::Path(&["processors", "get"]),
        "get_processor",
    ),
    (
        "processors_validate",
        CliSurface::Path(&["processors", "validate"]),
        "validate_processor",
    ),
    (
        "processors_test",
        CliSurface::Path(&["processors", "test"]),
        "test_processor",
    ),
    (
        "processors_create",
        CliSurface::Path(&["admin", "processors", "create"]),
        "create_processor",
    ),
    (
        "processors_replace",
        CliSurface::Path(&["admin", "processors", "replace"]),
        "replace_processor",
    ),
    (
        "processors_delete",
        CliSurface::Path(&["admin", "processors", "delete"]),
        "delete_processor",
    ),
    // ---- Eval sets ----
    (
        "list_eval_sets",
        CliSurface::Path(&["eval-sets", "list"]),
        "list_eval_sets",
    ),
    (
        "get_eval_set",
        CliSurface::Path(&["eval-sets", "get"]),
        "get_eval_set",
    ),
    (
        "create_eval_set",
        CliSurface::Path(&["admin", "eval-sets", "create"]),
        "create_eval_set",
    ),
    (
        "replace_eval_set",
        CliSurface::Path(&["admin", "eval-sets", "replace"]),
        "replace_eval_set",
    ),
    (
        "delete_eval_set",
        CliSurface::Path(&["admin", "eval-sets", "delete"]),
        "delete_eval_set",
    ),
    (
        "append_eval_cases",
        CliSurface::Path(&["admin", "eval-sets", "append"]),
        "append_eval_cases",
    ),
    (
        "append_eval_cases_from_traces",
        CliSurface::Path(&["admin", "eval-sets", "add-traces"]),
        "append_eval_cases_from_traces",
    ),
    (
        "upload_sourcemap",
        CliSurface::Path(&["sourcemaps", "upload"]),
        "upload_sourcemap",
    ),
    (
        "upload_eval_results",
        CliSurface::Path(&["evals", "upload"]),
        "upload_eval_results",
    ),
    // ---- Query languages (also covered by the language-specific assertions
    // below) ----
    ("search", CliSurface::QueryFlag("traceql"), "search_traces"),
    (
        "promql_query",
        CliSurface::QueryFlag("promql"),
        "query_metrics",
    ),
    (
        "promql_query_range",
        CliSurface::QueryFlag("promql"),
        "query_metrics",
    ),
    ("logql_query", CliSurface::QueryFlag("logql"), "search_logs"),
    (
        "logql_query_range",
        CliSurface::QueryFlag("logql"),
        "search_logs",
    ),
    ("query_ir", CliSurface::QueryFlag("ir"), "query_ir"),
    // `query_sources` is the discovery surface's only GET: an IR document must
    // name a `from`, and "which sources exist" has none. Fields and values ride
    // the `query_ir` operation above as `describe` documents, so this is the one
    // discovery operation with a manifest row of its own.
    (
        "query_sources",
        CliSurface::Path(&["discover", "sources"]),
        "discover_sources",
    ),
    // ---- Identity ----
    ("whoami", CliSurface::Path(&["whoami"]), "server_info"),
    (
        "connection_info",
        CliSurface::Path(&["connection"]),
        "connection_info",
    ),
];

/// Walks `cmd`'s subcommand tree along `path`, returning whether every
/// segment resolves to a nested subcommand.
fn subcommand_path_exists(cmd: &clap::Command, path: &[&str]) -> bool {
    let mut current = cmd;
    for segment in path {
        match current.get_subcommands().find(|c| c.get_name() == *segment) {
            Some(next) => current = next,
            None => return false,
        }
    }
    true
}

/// Whether the CLI's `query` subcommand declares an argument with this id.
fn query_flag_exists(cmd: &clap::Command, flag: &str) -> bool {
    let Some(query) = cmd.get_subcommands().find(|c| c.get_name() == "query") else {
        return false;
    };
    query.get_arguments().any(|a| a.get_id() == flag)
}

fn cli_covers(cmd: &clap::Command, surface: CliSurface) -> bool {
    match surface {
        CliSurface::Path(path) => subcommand_path_exists(cmd, path),
        CliSurface::QueryFlag(flag) => query_flag_exists(cmd, flag),
    }
}

#[test]
fn manifest_is_total_over_operations_minus_excluded() {
    let operations: HashSet<&str> = signaldb_sdk::OPERATIONS.iter().copied().collect();
    let excluded: HashSet<&str> = EXCLUDED.iter().map(|(op, _)| *op).collect();
    let names: Vec<_> = MANIFEST.iter().map(|(op, _, _)| *op).collect();
    let manifest: HashSet<&str> = names.iter().copied().collect();
    assert_eq!(names.len(), manifest.len(), "duplicate MANIFEST operation");
    if let Err(error) = deferrals::validate(DEFERRED, &names) {
        panic!("{error}");
    }

    // Every excluded name must be a real, current operation — otherwise the
    // exclusion list is rotting (D3's "stale exclusion" scenario).
    let mut stale_exclusions: Vec<&str> = excluded
        .iter()
        .filter(|op| !operations.contains(*op))
        .copied()
        .collect();
    stale_exclusions.sort();
    assert!(
        stale_exclusions.is_empty(),
        "EXCLUDED names operations that no longer exist in signaldb_sdk::OPERATIONS: {stale_exclusions:?}"
    );

    // Every manifest entry must also be a real, current operation.
    let mut stale_manifest: Vec<&str> = manifest
        .iter()
        .filter(|op| !operations.contains(*op))
        .copied()
        .collect();
    stale_manifest.sort();
    assert!(
        stale_manifest.is_empty(),
        "MANIFEST names operations that no longer exist in signaldb_sdk::OPERATIONS: {stale_manifest:?}"
    );

    // Excluded and mapped must not overlap.
    let mut both: Vec<&str> = excluded.intersection(&manifest).copied().collect();
    both.sort();
    assert!(
        both.is_empty(),
        "operations both excluded and mapped (pick one): {both:?}"
    );

    // Every operation must be excluded or mapped — nothing falls through.
    let mut uncovered: Vec<&str> = operations
        .iter()
        .filter(|op| !excluded.contains(*op) && !manifest.contains(*op))
        .copied()
        .collect();
    uncovered.sort();
    assert!(
        uncovered.is_empty(),
        "operations with neither a MANIFEST entry nor an EXCLUDED reason: {uncovered:?}"
    );
}

#[test]
fn every_manifest_surface_is_present_or_deferred() {
    let cmd = signaldb_cli::commands::Cli::command();
    let mut errors = Vec::new();
    for &(operation, cli_surface, mcp_tool) in MANIFEST {
        for (surface, present) in [
            (Surface::Cli, cli_covers(&cmd, cli_surface)),
            (Surface::Mcp, McpServer::has_tool(mcp_tool)),
        ] {
            if let Err(error) = deferrals::check_surface(DEFERRED, operation, surface, present) {
                errors.push(error);
            }
        }
    }
    assert!(errors.is_empty(), "{}", errors.join("\n"));
}

/// SQL is intentionally absent from `signaldb_sdk::OPERATIONS` (it is served
/// over Arrow Flight, which OpenAPI cannot describe — see
/// `query::QueryClient`), so it can never appear in `MANIFEST`/`EXCLUDED`.
/// This is the explicit boundary assertion the whole-SDK check cannot derive
/// on its own: SQL has a CLI flag, and no MCP tool may claim it.
#[test]
fn sql_is_cli_only_by_design() {
    let cmd = signaldb_cli::commands::Cli::command();
    assert!(
        query_flag_exists(&cmd, "sql"),
        "CLI `query` is missing the --sql flag"
    );
    assert!(
        !signaldb_sdk::OPERATIONS.contains(&"sql"),
        "SQL is Flight-transport and must never gain an OpenAPI operation"
    );
    assert!(
        !McpServer::has_tool("sql") && !McpServer::has_tool("query_sql"),
        "SQL must stay CLI-only — the HTTP-forwarding MCP server holds no Flight client"
    );
}

/// Every query language keeps its own explicit CLI-flag assertion (the
/// original, narrower shape of this test), independent of the whole-SDK
/// walk above.
#[test]
fn every_language_has_a_cli_flag() {
    let cmd = signaldb_cli::commands::Cli::command();
    for flag in ["sql", "promql", "logql", "traceql", "ir"] {
        assert!(
            query_flag_exists(&cmd, flag),
            "CLI `query` is missing the --{flag} flag"
        );
    }
}

/// Every HTTP query language additionally needs an MCP tool (SQL is the sole,
/// explicitly asserted exception above).
#[test]
fn http_languages_have_mcp_tools() {
    for tool in ["search_traces", "query_metrics", "search_logs", "query_ir"] {
        assert!(
            McpServer::has_tool(tool),
            "MCP tool `{tool}` is missing for an HTTP query language"
        );
    }
}

/// The profile operations sit in `EXCLUDED` because the MCP tools read the
/// Query IR rather than calling them; the tools themselves must stay.
#[test]
fn profile_tools_still_exist() {
    for tool in [
        "discover_profile_types",
        "search_profiles",
        "compare_profiles",
        "profiles_for_trace",
    ] {
        assert!(McpServer::has_tool(tool), "MCP tool `{tool}` is missing");
    }
}

#[test]
fn trace_detail_is_available_through_both_ir_clients() {
    assert!(cli_covers(
        &signaldb_cli::commands::Cli::command(),
        CliSurface::QueryFlag("trace_id")
    ));
    assert!(McpServer::has_tool("get_trace"));
}

//! Code-first OpenAPI document for the SignalDB HTTP API.
//!
//! The document is assembled from the `#[utoipa::path]` annotations on the
//! tenant-resource handlers — every resource lives at one regular path
//! (`/api/v1/tenants/...`, `/api/v1/users`, `/api/v1/schema`; no
//! privilege-scope path segment) — plus the `ToSchema`-deriving DTOs in
//! [`signaldb_api`], this crate's `tenants`/`management` modules, and
//! [`common::catalog::MembershipRole`]. The generated spec is checked into
//! `api/signaldb-api.json` and kept current by the golden test in this
//! module.

use utoipa::{
    Modify, OpenApi,
    openapi::security::{
        ApiKey, ApiKeyValue, Http, HttpAuthScheme, SecurityRequirement, SecurityScheme,
    },
};

/// Registers the `bearerAuth` HTTP bearer security scheme and requires it
/// globally, so every operation (admin and management) is documented as
/// authenticated. Admin handlers also restate it per-path; management handlers
/// inherit this default. Also registers `sessionCookie` (the
/// `signaldb_session` HttpOnly cookie), a distinct mechanism from
/// `bearerAuth` that cookie-only endpoints like `GET /ui/session` restate
/// per-path via `security(("sessionCookie" = []))` rather than inheriting
/// this default. And `adminApiKey`: the break-glass `[auth].admin_api_key`
/// bearer, accepted with no tenant at all by the tenant-identity and
/// tenant-scoped-admin operations that restate it alongside `bearerAuth` as
/// an alternative (issue #1561) — an OR, not an AND: either credential
/// authorizes on its own.
struct SecurityAddon;

impl Modify for SecurityAddon {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        let components = openapi
            .components
            .get_or_insert_with(utoipa::openapi::Components::default);
        components.add_security_scheme(
            "bearerAuth",
            SecurityScheme::Http(Http::new(HttpAuthScheme::Bearer)),
        );
        components.add_security_scheme(
            "sessionCookie",
            SecurityScheme::ApiKey(ApiKey::Cookie(ApiKeyValue::new("signaldb_session"))),
        );
        components.add_security_scheme(
            "adminApiKey",
            SecurityScheme::Http(Http::new(HttpAuthScheme::Bearer)),
        );
        openapi.security = Some(vec![SecurityRequirement::new(
            "bearerAuth",
            Vec::<String>::new(),
        )]);
    }
}

/// Closes the IR's externally tagged enums' single-key wrappers to unknown
/// keys, as the IR parser does; the derive cannot express it.
struct ClosedIrVariants;

impl Modify for ClosedIrVariants {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        let Some(components) = openapi.components.as_mut() else {
            return;
        };
        for name in ["IrStage", "IrLabels"] {
            if let Some(schema) = components.schemas.get_mut(name) {
                common::query_ir::openapi::close_object_variants(schema);
            }
        }
    }
}

#[derive(OpenApi)]
#[openapi(
    info(
        title = "SignalDB API",
        version = "1.0.0",
        description = "SignalDB admin, tenant-management, and query HTTP API\n\nEvery response whose request was traced carries the server's W3C trace context back to the caller: `Server-Timing: traceparent;desc=\"00-<trace-id>-<span-id>-<flags>\"` (readable in browsers via the Performance API) and the equivalent `traceresponse` header, plus `Server-Timing` `dur` entries with server-side stage timings (always `total`, endpoint-specific stages where available) and `Timing-Allow-Origin: *` so cross-origin pages can read the timing entries. The headers are omitted when self-monitoring tracing is disabled."
    ),
    servers((url = "/")),
    modifiers(&SecurityAddon, &ClosedIrVariants),
    tags(
        (name = "tenants", description = "Tenant lifecycle operations"),
        (name = "api-keys", description = "API key management"),
        (name = "datasets", description = "Dataset management"),
        (name = "users", description = "Human user management"),
        (name = "memberships", description = "Tenant membership management"),
        (name = "schema", description = "Logical and physical schema introspection, semantic-convention registries, and attribute, entity and metric resolution"),
        (name = "traces", description = "Tempo-compatible trace search and retrieval"),
        (name = "query", description = "Native structured Query IR"),
        (name = "metrics", description = "Prometheus-compatible metrics query (PromQL)"),
        (name = "logs", description = "Loki-compatible log query (LogQL)"),
        (name = "ops", description = "Operational control (compaction)"),
        (name = "profiles", description = "Pyroscope-compatible continuous-profiling query (flame graphs, trace correlation)"),
        (name = "oauth", description = "OAuth 2.1 connector consent flow"),
        (name = "session", description = "Browser session login for the embedded UI"),
        (name = "github", description = "GitHub App installations linked to a tenant"),
        (name = "processors", description = "Tenant OTTL processors applied at ingest"),
        (name = "eval-sets", description = "Named lists of test cases for offline agent evaluation"),
        (name = "evals", description = "Offline agent evaluation results"),
    ),
    paths(
        // Tenant identity resource (change: no-scope-prefixed-paths)
        crate::endpoints::tenants::list_tenants,
        crate::endpoints::tenants::get_tenant,
        crate::endpoints::tenants::create_tenant,
        crate::endpoints::tenants::update_tenant,
        crate::endpoints::tenants::delete_tenant,
        crate::endpoints::tenants::list_users,
        crate::endpoints::tenants::create_user,
        // Tenant self-service endpoints (the caller's own tenant, via API key)
        crate::endpoints::tenant::list_tenant_tables,
        crate::endpoints::tenant::create_tenant_tables,
        crate::endpoints::tenant::list_tenant_schemas,
        crate::endpoints::tenant::list_available_schemas,
        crate::endpoints::management::list_datasets,
        crate::endpoints::management::create_dataset,
        crate::endpoints::management::delete_dataset,
        crate::endpoints::management::list_api_keys,
        crate::endpoints::management::create_api_key,
        crate::endpoints::management::revoke_api_key,
        crate::endpoints::management::update_api_key,
        crate::endpoints::management::list_memberships,
        crate::endpoints::management::upsert_membership,
        crate::endpoints::management::remove_membership,
        crate::endpoints::schema::get_schema,
        crate::endpoints::github::start_github_link,
        crate::endpoints::github::list_github_installations,
        crate::endpoints::github::remove_github_installation,
        crate::endpoints::github::attach_github_installation,
        crate::endpoints::github::callback,
        crate::endpoints::source_context::source_context,
        crate::endpoints::source_context::source_context_availability,
        crate::endpoints::session::whoami,
        crate::endpoints::oidc::start,
        crate::endpoints::oidc::callback,
        crate::endpoints::oidc::provider_start,
        crate::endpoints::oidc::provider_callback,
        crate::endpoints::oidc::provider_backchannel_logout,
        crate::endpoints::session::connection_info,
        crate::endpoints::session::login_config,
        crate::endpoints::session::create_session,
        crate::endpoints::session::delete_session,
        crate::endpoints::session::current_session,
        // Tempo-compatible trace query endpoints
        crate::endpoints::tempo::search,
        crate::endpoints::tempo::query_single_trace,
        crate::endpoints::tempo::search_tags,
        crate::endpoints::tempo::search_tag_values,
        crate::endpoints::tempo::search_tags_v2,
        crate::endpoints::tempo::search_tag_values_v2,
        // Native Query IR
        crate::endpoints::query::query_ir,
        crate::endpoints::discovery::query_sources,
        // Prometheus-compatible metrics query endpoints (PromQL)
        crate::endpoints::promql::query,
        crate::endpoints::promql::query_range,
        crate::endpoints::promql::labels,
        crate::endpoints::promql::label_values,
        // Loki-compatible log query endpoints (LogQL)
        crate::endpoints::logql::query,
        crate::endpoints::logql::query_range,
        crate::endpoints::logql::labels,
        crate::endpoints::logql::label_values,
        // Operational control (compaction) endpoints
        crate::endpoints::ops::compact,
        crate::endpoints::ops::compact_status,
        crate::endpoints::ops::compact_dry_run,
        // Pyroscope-compatible profile query endpoints
        crate::endpoints::pyroscope::render,
        crate::endpoints::pyroscope::render_diff,
        crate::endpoints::pyroscope::label_names,
        crate::endpoints::pyroscope::label_values,
        crate::endpoints::pyroscope::profile_types,
        crate::endpoints::pyroscope::profiles_by_trace,
        // OAuth 2.1 connector consent flow (change: mcp-oauth-dcr)
        crate::endpoints::oauth::consent_context,
        crate::endpoints::oauth::authorize_decision,
        // Schema registry (change: schema-registry)
        crate::endpoints::schema::list_registries,
        crate::endpoints::schema::create_registry,
        crate::endpoints::schema::validate_registry,
        crate::endpoints::schema::get_registry,
        crate::endpoints::schema::replace_registry,
        crate::endpoints::schema::delete_registry,
        crate::endpoints::schema::search_attributes,
        crate::endpoints::schema::resolve_attribute,
        crate::endpoints::schema::search_entities,
        crate::endpoints::schema::resolve_entity,
        crate::endpoints::schema::search_metrics,
        crate::endpoints::schema::resolve_metric,
        crate::endpoints::processors::list_processors,
        crate::endpoints::processors::create_processor,
        crate::endpoints::processors::validate_processor,
        crate::endpoints::processors::get_processor,
        crate::endpoints::processors::replace_processor,
        crate::endpoints::processors::delete_processor,
        crate::endpoints::processors::test_processor,
        crate::endpoints::eval_sets::list_eval_sets,
        crate::endpoints::eval_sets::create_eval_set,
        crate::endpoints::eval_sets::get_eval_set,
        crate::endpoints::eval_sets::replace_eval_set,
        crate::endpoints::eval_sets::delete_eval_set,
        crate::endpoints::eval_sets::append_eval_cases,
        crate::endpoints::eval_sets::append_eval_cases_from_traces,
        crate::endpoints::evals::upload_eval_results,
        crate::endpoints::sourcemaps::upload_sourcemap,
    ),
    components(schemas(
        // signaldb-api DTOs shared by the tenant identity resource
        signaldb_api::ApiError,
        signaldb_api::UpdateTenantRequest,
        signaldb_api::CreateUserRequest,
        signaldb_api::UserResponse,
        // Tenant identity resource (change: no-scope-prefixed-paths)
        crate::endpoints::tenants::TenantResponse,
        crate::endpoints::tenants::ListTenantsResponse,
        crate::endpoints::tenants::CreateTenantRequest,
        crate::endpoints::tenants::ListUsersResponse,
        // Tenant self-service DTOs
        common::tenant_api::TableInfo,
        common::tenant_api::DatasetTables,
        common::tenant_api::ListTablesResponse,
        crate::endpoints::tenant::CreateTenantTablesResponse,
        crate::endpoints::tenant::AvailableSchemasResponse,
        // tenant-scoped resource (datasets/api-keys/memberships) DTOs
        crate::endpoints::management::ManageError,
        crate::endpoints::management::DatasetResponse,
        crate::endpoints::management::CreateDatasetRequest,
        crate::endpoints::management::CreateApiKeyRequest,
        crate::endpoints::management::UpdateApiKeyRequest,
        crate::endpoints::management::ApiKeyResponse,
        crate::endpoints::management::ManageCreatedApiKey,
        crate::endpoints::management::MembershipResponse,
        crate::endpoints::management::UpsertMembershipRequest,
        crate::endpoints::schema::LogicalField,
        crate::endpoints::schema::PhysicalField,
        crate::endpoints::schema::PhysicalSchema,
        crate::endpoints::schema::SchemaResponse,
        crate::endpoints::github::GitHubLinkStartResponse,
        crate::endpoints::github::GitHubInstallationResponse,
        crate::endpoints::github::GitHubInstallationsResponse,
        crate::endpoints::github::AttachGitHubInstallationRequest,
        // Source-context snippet lookup (change: github-app-source-context)
        crate::endpoints::source_context::SourceContextRequest,
        crate::endpoints::source_context::SourceContextResponse,
        crate::endpoints::source_context::SourceContextAvailability,
        crate::endpoints::source_context::SourceContextStatus,
        crate::source_context::SourceSnippet,
        crate::source_context::UnavailableReason,
        common::schema::logical::LogicalType,
        common::schema::logical::Filterability,
        common::schema::logical::LogicalFieldKind,
        // authenticated identity
        crate::endpoints::session::WhoamiIdentityResponse,
        crate::endpoints::session::WhoamiTenant,
        crate::endpoints::session::WhoamiUser,
        crate::endpoints::session::WhoamiMembership,
        crate::endpoints::session::WhoamiDataset,
        // connection details
        crate::endpoints::session::ConnectionInfoResponse,
        crate::endpoints::session::ConnectionHeaders,
        crate::endpoints::session::OtlpGrpcEndpoint,
        crate::endpoints::session::OtlpHttpEndpoint,
        crate::endpoints::session::OtlpHttpPaths,
        crate::endpoints::session::ConnectionIngest,
        crate::endpoints::session::ConnectionCompat,
        crate::endpoints::session::ConnectionQuery,
        crate::endpoints::session::ConnectionMcp,
        crate::endpoints::session::ConnectionScopes,
        crate::endpoints::session::ConnectionOtelEnv,
        // Login-page probe and session introspection (change: dedicated-login-page)
        crate::endpoints::session::LoginConfigResponse,
        crate::endpoints::oidc::BackchannelLogoutForm,
        crate::endpoints::session::OidcLoginConfig,
        crate::endpoints::session::CurrentSessionResponse,
        crate::endpoints::session::SessionUser,
        crate::endpoints::session::SessionMembership,
        crate::endpoints::session::CreateSessionRequest,
        crate::endpoints::session::CreateSessionResponse,
        crate::endpoints::session::SessionErrorBody,
        crate::endpoints::session::DeleteSessionResponse,
        // shared enums
        common::catalog::MembershipRole,
        // Tempo-compatible trace query DTOs
        tempo_api::SearchResult,
        tempo_api::Trace,
        tempo_api::SpanSet,
        tempo_api::Span,
        tempo_api::SpanEvent,
        tempo_api::Attribute,
        tempo_api::ProfileSummary,
        tempo_api::TagScope,
        tempo_api::TagSearchResponse,
        tempo_api::TagValuesResponse,
        tempo_api::v2::TagSearchResponse,
        tempo_api::v2::TagSearchScope,
        tempo_api::v2::TagValuesResponse,
        tempo_api::v2::TagWithValue,
        // Native Query IR request/response DTOs
        crate::endpoints::query::QueryIrRequest,
        crate::endpoints::query::QueryRange,
        crate::endpoints::query::QueryIrResponse,
        crate::endpoints::query::QueryPage,
        crate::endpoints::query::QueryTail,
        common::query_ir::Page,
        common::query_ir::Tail,
        common::query_ir::Stage,
        common::discovery::MetadataResult,
        common::discovery::MetadataKind,
        common::entity_materialization::Observation,
        common::discovery::DiscoveredField,
        common::discovery::DiscoveredValue,
        common::discovery::DiscoveredSource,
        common::discovery::DiscoveryCost,
        common::discovery::CostMode,
        common::discovery::FieldOrigin,
        common::discovery::ValueOrigin,
        common::discovery::CardinalityEstimate,
        crate::endpoints::query::ResolvedWindow,
        crate::endpoints::query::ResultColumn,
        crate::endpoints::query::ResultSeries,
        crate::endpoints::query::HeatmapAxisX,
        crate::endpoints::query::HeatmapAxisY,
        crate::endpoints::query::HeatmapCell,
        crate::endpoints::query::HeatmapResult,
        crate::endpoints::query::QueryWarning,
        common::profile::FrameLocation,
        // OAuth 2.1 connector consent DTOs
        crate::endpoints::oauth::ConsentDecision,
        crate::endpoints::oauth::ConsentDecisionResponse,
        crate::endpoints::oauth::ConsentContextResponse,
        crate::endpoints::oauth::ConsentTenant,
        // Schema registry DTOs
        crate::endpoints::schema::SchemaError,
        crate::endpoints::schema::RegistryListResponse,
        crate::endpoints::schema::RegistryResponse,
        crate::endpoints::schema::AttributeSearchResponse,
        crate::endpoints::schema::EntitySearchResponse,
        crate::endpoints::schema::MetricSearchResponse,
        crate::endpoints::schema::AttributeResolution,
        crate::endpoints::schema::EntityResolution,
        crate::endpoints::schema::MetricResolution,
        common::schema::type_authority::AttributeTypeRecord,
        common::schema::type_authority::CanonicalType,
        common::schema::type_authority::TypeSource,
        common::processors::ProcessorRecord,
        common::processors::ProcessorSpec,
        crate::endpoints::processors::ProcessorError,
        crate::endpoints::processors::StatementError,
        crate::endpoints::processors::ProcessorResponse,
        crate::endpoints::processors::ProcessorListResponse,
        crate::endpoints::processors::ProcessorWriteResponse,
        crate::endpoints::processors::ValidateRequest,
        crate::endpoints::processors::ValidateResponse,
        crate::endpoints::processors::TestRequest,
        crate::endpoints::processors::TestResponse,
        crate::endpoints::processors::TestStatementResult,
        common::eval_sets::EvalCase,
        common::eval_sets::EvalCaseSource,
        common::eval_sets::EvalCaseSourceCounts,
        common::eval_sets::EvalSetSpec,
        common::eval_sets::EvalSetRecord,
        common::eval_sets::EvalSetSummary,
        common::eval_sets::AppendCasesOutcome,
        crate::endpoints::links::Link,
        crate::endpoints::eval_sets::EvalSetLinks,
        crate::endpoints::eval_sets::EvalSetListLinks,
        crate::endpoints::eval_sets::EvalSetResponse,
        crate::endpoints::eval_sets::EvalSetSummaryResponse,
        crate::endpoints::eval_sets::EvalSetListResponse,
        crate::endpoints::eval_sets::AppendEvalCasesRequest,
        common::evals::upload::UploadSummary,
        common::evals::upload::EvaluatorSummary,
        common::evals::upload::ResultsFormat,
        crate::endpoints::evals::EvalResultsUploadLinks,
        crate::endpoints::evals::EvalResultsUploadResponse,
        crate::endpoints::eval_sets::AppendCasesFromTracesRequest,
        crate::endpoints::eval_sets::AppendCasesFromTracesOutcome,
        common::schema_registry::RegistrySource,
        common::schema_registry::RegistrySummary,
        common::schema_registry::ValidationReport,
        common::schema_registry::AttributeHit,
        common::schema_registry::QualifiedEntityRole,
        common::schema_registry::EntityHit,
        common::schema_registry::MetricHit,
        schema_model::ValidationError,
        schema_model::DeprecatedInfo,
        schema_model::AttributeDef,
        schema_model::EntityAttribute,
        schema_model::EntityDef,
        schema_model::MetricAttribute,
        schema_model::MetricDef,
        schema_model::EnumMember,
        schema_model::Role,
        // Rate-limit rejection envelope (change: query-throttle-signalling)
        crate::endpoints::api_error::ApiErrorBody,
        crate::endpoints::api_error::ApiErrorDetail,
        // Pyroscope-compatible profile query DTOs
        pyroscope_api::RenderResponse,
        pyroscope_api::Flamebearer,
        pyroscope_api::FlamebearerMetadata,
        pyroscope_api::Timeline,
        pyroscope_api::ProfileType,
        pyroscope_api::LabelsResponse,
    ), responses(
        crate::endpoints::api_error::RateLimited,
    )),
)]
struct ApiDoc;

/// Returns the assembled OpenAPI document for the SignalDB HTTP API.
pub fn openapi_document() -> utoipa::openapi::OpenApi {
    ApiDoc::openapi()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn openapi_tag_names_are_unique() {
        let tags = openapi_document().tags.unwrap();
        let mut names = std::collections::HashSet::new();
        for tag in tags {
            assert!(names.insert(tag.name.clone()), "duplicate tag {}", tag.name);
        }
        assert!(names.contains("schema"));
    }

    /// The tenant self-service endpoints (`endpoints/tenant.rs`) used to have
    /// no `#[utoipa::path]` annotations at all, so they were invisible to the
    /// OpenAPI document and therefore to every generated client (SDK, CLI,
    /// MCP, UI). This is the failing-test-first guard for
    /// `mcp-admin-tool-parity` task 1.1: every one of the six routes must have
    /// an operation in the document.
    #[test]
    fn tenant_self_service_routes_are_in_openapi_document() {
        let doc = openapi_document();
        let paths = &doc.paths.paths;

        for path in [
            "/api/v1/tenants",
            "/api/v1/tenants/{tenant_id}",
            "/api/v1/tenants/{tenant_id}/tables",
            "/api/v1/tenants/{tenant_id}/tables/create",
            "/api/v1/tenants/{tenant_id}/schemas",
            "/api/v1/schemas/available",
            "/api/v1/connection",
        ] {
            assert!(
                paths.contains_key(path),
                "OpenAPI document is missing operation for {path}"
            );
        }
    }

    /// `GET /api/v1/schema/entities` ignores `keys=` (only attribute and
    /// metric search resolve an exact name set), so its documented
    /// parameters must not advertise one — a caller reading the spec should
    /// not be led to send a parameter the endpoint silently drops.
    #[test]
    fn entity_search_params_do_not_advertise_keys() {
        let spec: serde_json::Value =
            serde_json::from_str(&openapi_document().to_pretty_json().unwrap()).unwrap();

        let names = |path: &str| -> Vec<String> {
            spec.pointer(&format!(
                "/paths/{}/get/parameters",
                path.replace('/', "~1")
            ))
            .and_then(|v| v.as_array())
            .unwrap_or_else(|| panic!("{path}: missing GET parameters"))
            .iter()
            .filter_map(|p| p.get("name").and_then(|n| n.as_str()).map(str::to_string))
            .collect()
        };

        assert!(
            !names("/api/v1/schema/entities").contains(&"keys".to_string()),
            "entity search must not document a keys parameter it ignores"
        );
        for path in ["/api/v1/schema/attributes", "/api/v1/schema/metrics"] {
            assert!(
                names(path).contains(&"keys".to_string()),
                "{path} must document the keys parameter it resolves"
            );
        }
    }

    /// The IR's own stage grammar is published as `IrStage` (externally
    /// tagged: one single-key object per stage), so the generated clients
    /// carry a variant per stage. The IR schemas take an `Ir` prefix:
    /// unprefixed, `HeatmapAxisX`/`Y` collide with the response DTOs and one
    /// silently replaces the other.
    #[test]
    fn ir_stage_schemas_are_published() {
        let spec: serde_json::Value =
            serde_json::from_str(&openapi_document().to_pretty_json().unwrap()).unwrap();

        assert_eq!(
            spec.pointer("/components/schemas/QueryIrRequest/properties/pipeline/items/$ref"),
            Some(&serde_json::json!("#/components/schemas/IrStage")),
            "the /api/v1/query pipeline must be typed by the stage grammar"
        );
        let variants = spec
            .pointer("/components/schemas/IrStage/oneOf")
            .and_then(|v| v.as_array())
            .expect("IrStage must be a oneOf");
        let mut tags: Vec<&str> = variants
            .iter()
            .filter_map(|v| v.pointer("/required/0").and_then(|t| t.as_str()))
            .collect();
        tags.sort_unstable();
        let mut expected = [
            "where",
            "extract",
            "aggregate",
            "topk",
            "bottomk",
            "order",
            "limit",
            "heatmap",
            "histogram_quantile",
            "describe",
            "correlate",
            "sample",
            "scalar",
            "vector",
            "reduce",
            "map",
            "labels",
            "filter",
            "sort",
            "absent",
            "over_time",
            "binop",
            "histogram_fraction",
            "match",
            "histogram_avg",
            "histogram_stddev",
            "histogram_stdvar",
        ];
        expected.sort_unstable();
        assert_eq!(tags, expected);

        // The server rejects unknown keys in a stage wrapper and a predicate;
        // the published shapes say so.
        let closed = |pointer: &str| {
            let schemas = spec
                .pointer(pointer)
                .and_then(|v| v.as_array())
                .unwrap_or_else(|| panic!("{pointer} must be a oneOf"));
            for schema in schemas {
                assert_eq!(
                    schema.get("additionalProperties"),
                    Some(&serde_json::json!(false)),
                    "{pointer}: open variant {schema}"
                );
            }
        };
        closed("/components/schemas/IrStage/oneOf");
        closed("/components/schemas/IrPredicate/oneOf");

        assert_eq!(
            spec.pointer(
                "/components/schemas/IrMatch/properties/spansets/additionalProperties/$ref"
            ),
            Some(&serde_json::json!("#/components/schemas/IrPredicate")),
        );
        let spansets_doc = spec
            .pointer("/components/schemas/IrMatch/properties/spansets/description")
            .and_then(|d| d.as_str())
            .unwrap_or_default();
        assert!(
            spansets_doc.contains("order"),
            "IrMatch.spansets must document that key order is significant"
        );
        let correlate_to = spec
            .pointer("/components/schemas/IrCorrelate/properties/to")
            .expect("IrCorrelate.to");
        assert_eq!(correlate_to.get("type"), Some(&serde_json::json!("string")));
        assert!(
            correlate_to
                .get("description")
                .and_then(|d| d.as_str())
                .is_some_and(|d| d.contains("parent")),
            "IrCorrelate.to must document the `parent` target"
        );
        assert_eq!(
            spec.pointer("/components/schemas/IrHeatmap/properties/x/$ref"),
            Some(&serde_json::json!("#/components/schemas/IrHeatmapAxisX")),
        );
    }

    /// `dedicated-login-page` change, section 1, and `oidc-login` task 4.1:
    /// `GET /ui/session/config` (the login-configuration probe) and the two
    /// OIDC endpoints require no credential at all and must be published
    /// unauthenticated (`security: [{}]`, matching what `security(())`
    /// emits for `oauth_consent_context`). `GET /ui/session` (tenant-less
    /// session introspection) *does* require a credential — the
    /// `signaldb_session` HttpOnly cookie, checked by `resolve_session_user`
    /// (401 with no cookie, see `current_session_without_cookie_is_401`) —
    /// so it must instead require the `sessionCookie` security scheme
    /// rather than being left as an empty requirement that reads as
    /// anonymous. `LoginConfigResponse.oidc` must be schema-nullable (not
    /// merely optional) so the generated clients type it as `T | null`
    /// rather than an omittable field.
    #[test]
    fn login_page_endpoints_are_published_unauthenticated_and_oidc_is_nullable() {
        let spec: serde_json::Value =
            serde_json::from_str(&openapi_document().to_pretty_json().unwrap()).unwrap();

        let empty_security = serde_json::json!([{}]);
        for (path, method) in [
            ("/ui/session/config", "get"),
            ("/ui/session/oidc/start", "get"),
            ("/ui/session/oidc/callback", "get"),
            ("/ui/session/oidc/{provider}/backchannel-logout", "post"),
        ] {
            let operation = spec
                .pointer(&format!("/paths/{}/{method}", path.replace('/', "~1")))
                .unwrap_or_else(|| panic!("{method} {path}: missing from OpenAPI document"));
            assert_eq!(
                operation.get("security"),
                Some(&empty_security),
                "{method} {path}: expected an empty security requirement"
            );
        }

        let cookie_security = serde_json::json!([{ "sessionCookie": [] }]);
        let current_session_op = spec
            .pointer("/paths/~1ui~1session/get")
            .unwrap_or_else(|| panic!("get /ui/session: missing from OpenAPI document"));
        assert_eq!(
            current_session_op.get("security"),
            Some(&cookie_security),
            "get /ui/session: expected the sessionCookie security requirement"
        );
        assert_eq!(
            spec.pointer("/components/securitySchemes/sessionCookie"),
            Some(&serde_json::json!({
                "type": "apiKey",
                "in": "cookie",
                "name": "signaldb_session",
            })),
            "sessionCookie security scheme must be registered"
        );

        // A nullable-but-always-serialized field must appear in both its
        // schema's `required` array (never omittable) and its own schema
        // must still admit `null` (a `oneOf` null branch or a `type` array
        // containing `"null"`) — the generated clients type these as
        // `T | null`, never `T | undefined`.
        let schema_field_is_nullable = |schema: &serde_json::Value| -> bool {
            let oneof_null =
                schema
                    .get("oneOf")
                    .and_then(|v| v.as_array())
                    .is_some_and(|variants| {
                        variants
                            .iter()
                            .any(|v| v.get("type").and_then(|t| t.as_str()) == Some("null"))
                    });
            let type_array_null = schema
                .get("type")
                .and_then(|v| v.as_array())
                .is_some_and(|types| types.iter().any(|t| t.as_str() == Some("null")));
            oneof_null || type_array_null
        };

        for (schema_name, field) in [
            ("LoginConfigResponse", "oidc"),
            ("CurrentSessionResponse", "tenant"),
            ("CurrentSessionResponse", "dataset"),
            ("SessionUser", "display_name"),
            ("CreateSessionResponse", "tenant"),
            ("CreateSessionResponse", "dataset"),
            ("WhoamiUser", "display_name"),
            ("WhoamiIdentityResponse", "default_dataset"),
        ] {
            let field_schema = spec
                .pointer(&format!(
                    "/components/schemas/{schema_name}/properties/{field}"
                ))
                .unwrap_or_else(|| panic!("{schema_name}.{field} schema present"));
            assert!(
                schema_field_is_nullable(field_schema),
                "{schema_name}.{field} must be nullable: {field_schema}"
            );

            let required = spec
                .pointer(&format!("/components/schemas/{schema_name}/required"))
                .and_then(|v| v.as_array())
                .unwrap_or_else(|| panic!("{schema_name}.required present"));
            assert!(
                required.iter().any(|v| v.as_str() == Some(field)),
                "{schema_name}.{field} must be required (always serialized, \
                 never omitted): {required:?}"
            );
        }

        let required = spec
            .pointer("/components/schemas/LoginConfigResponse/required")
            .and_then(|v| v.as_array())
            .expect("LoginConfigResponse.required present");
        assert!(
            required
                .iter()
                .any(|v| v.as_str() == Some("password_enabled")),
            "LoginConfigResponse.password_enabled must be required: {required:?}"
        );
        assert!(
            required
                .iter()
                .any(|v| v.as_str() == Some("oidc_providers")),
            "LoginConfigResponse.oidc_providers must be required: {required:?}"
        );
    }

    /// The UI's login and logout reach the router through the generated
    /// client, so `POST`/`DELETE /ui/session` need operations with stable
    /// ids and their real bodies. Login takes no credential; logout works
    /// with or without a session cookie (it's a no-op without one).
    #[test]
    fn session_login_and_logout_are_published() {
        let spec: serde_json::Value =
            serde_json::from_str(&openapi_document().to_pretty_json().unwrap()).unwrap();

        let login = spec
            .pointer("/paths/~1ui~1session/post")
            .expect("post /ui/session: missing from OpenAPI document");
        assert_eq!(login["operationId"], "create_session");
        assert_eq!(login["security"], serde_json::json!([{}]));
        assert_eq!(
            login.pointer("/requestBody/content/application~1json/schema/$ref"),
            Some(&serde_json::json!(
                "#/components/schemas/CreateSessionRequest"
            ))
        );
        assert_eq!(
            login.pointer("/responses/200/content/application~1json/schema/$ref"),
            Some(&serde_json::json!(
                "#/components/schemas/CreateSessionResponse"
            ))
        );
        for status in ["400", "401", "403"] {
            assert_eq!(
                login.pointer(&format!(
                    "/responses/{status}/content/application~1json/schema/$ref"
                )),
                Some(&serde_json::json!("#/components/schemas/SessionErrorBody")),
                "post /ui/session {status}: expected a SessionErrorBody body"
            );
        }

        let logout = spec
            .pointer("/paths/~1ui~1session/delete")
            .expect("delete /ui/session: missing from OpenAPI document");
        assert_eq!(logout["operationId"], "delete_session");
        assert_eq!(
            logout["security"],
            serde_json::json!([{}, { "sessionCookie": [] }])
        );
        assert!(logout.pointer("/responses/204").is_some());

        let whoami = spec
            .pointer("/paths/~1api~1v1~1whoami/get")
            .expect("get /api/v1/whoami: missing from OpenAPI document");
        for status in ["404", "500"] {
            assert_eq!(
                whoami.pointer(&format!(
                    "/responses/{status}/content/application~1json/schema/$ref"
                )),
                Some(&serde_json::json!("#/components/schemas/SessionErrorBody")),
                "get /api/v1/whoami {status}: expected a SessionErrorBody body"
            );
        }
    }

    /// Route-vs-OpenAPI drift guard (design D4). axum 0.8 does not expose a
    /// public route-introspection API, so this mirrors the route nesting
    /// declared in `lib.rs::create_router` by hand for the endpoint modules
    /// whose `router()` function is a plain, greppable list of
    /// `.route("path", ...)` calls under one fixed mount prefix.
    /// `known_routes_match_router_fn_source` below extracts the actual route
    /// paths straight out of those source files and cross-checks them
    /// against `KNOWN_ROUTES` / `ALLOWLISTED_ROUTES` bidirectionally, so a
    /// route added to one of those files without updating this list fails
    /// loudly instead of silently escaping the guard. The
    /// public/infra routes (`/health`, `/api/v1/openapi.json`, session,
    /// OAuth) are out of scope for the extraction and are trusted by
    /// inspection instead. `endpoints/pyroscope.rs` mounts two separate
    /// routers (`router()` at `/pyroscope`, `profiles_router()` at
    /// `/api/profiles`) from one file, so its extraction in
    /// `known_routes_match_router_fn_source` scopes to each function body
    /// rather than the whole file (see `extract_fn_body`).
    const KNOWN_ROUTES: &[&str] = &[
        // endpoints/tempo.rs, mounted at /tempo
        "/tempo/api/search",
        "/tempo/api/traces/{trace_id}",
        "/tempo/api/search/tags",
        "/tempo/api/search/tag/{tag_name}/values",
        "/tempo/api/v2/search/tags",
        "/tempo/api/v2/search/tag/{tag_name}/values",
        // endpoints/loki (logql.rs), mounted at /loki
        "/loki/api/v1/query",
        "/loki/api/v1/query_range",
        "/loki/api/v1/labels",
        "/loki/api/v1/label/{name}/values",
        // endpoints/promql.rs, mounted at /prometheus
        "/prometheus/api/v1/query",
        "/prometheus/api/v1/query_range",
        "/prometheus/api/v1/labels",
        "/prometheus/api/v1/label/{name}/values",
        // endpoints/tenants.rs, merged at /api/v1
        "/api/v1/tenants",
        "/api/v1/tenants/{tenant_id}",
        "/api/v1/users",
        // endpoints/ops.rs, mounted at /api/v1/ops
        "/api/v1/ops/compact",
        "/api/v1/ops/compact/status",
        "/api/v1/ops/compact/dry-run",
        // endpoints/pyroscope.rs::router, mounted at /pyroscope
        "/pyroscope/render",
        "/pyroscope/render-diff",
        "/pyroscope/label-names",
        "/pyroscope/label-values",
        "/pyroscope/profile-types",
        // endpoints/pyroscope.rs::profiles_router, mounted at /api/profiles
        "/api/profiles/trace/{trace_id}",
        // endpoints/tenant.rs, mounted at /api/v1
        "/api/v1/tenants/{tenant_id}/tables",
        "/api/v1/tenants/{tenant_id}/tables/create",
        "/api/v1/tenants/{tenant_id}/schemas",
        "/api/v1/schemas/available",
        // endpoints/source_context.rs, mounted at /api/v1
        "/api/v1/tenants/{tenant_id}/source-context",
        "/api/v1/sourcemaps",
        // endpoints/query.rs, mounted at /api/v1
        "/api/v1/query",
        // endpoints/discovery.rs, mounted alongside it
        "/api/v1/query/sources",
        // endpoints/management.rs, merged at /api/v1
        "/api/v1/tenants/{tenant_id}/datasets",
        "/api/v1/tenants/{tenant_id}/datasets/{dataset_name}",
        "/api/v1/tenants/{tenant_id}/api-keys",
        "/api/v1/tenants/{tenant_id}/api-keys/{key_id}",
        "/api/v1/tenants/{tenant_id}/memberships",
        "/api/v1/tenants/{tenant_id}/memberships/{user_id}",
        // endpoints/github.rs::manage_router, merged at /api/v1
        "/api/v1/tenants/{tenant_id}/github-installations/link",
        "/api/v1/tenants/{tenant_id}/github-installations",
        "/api/v1/tenants/{tenant_id}/github-installations/{installation_id}",
        "/api/v1/tenants/{tenant_id}/github-installations/attach",
        // endpoints/schema.rs, mounted at /api/v1/schema
        "/api/v1/schema/registries",
        "/api/v1/schema/registries:validate",
        "/api/v1/schema/registries/{namespace}/{version}",
        "/api/v1/schema/attributes",
        "/api/v1/schema/attributes/{key}",
        "/api/v1/schema/entities",
        "/api/v1/schema/entities/{name}",
        "/api/v1/schema/metrics",
        "/api/v1/schema/metrics/{name}",
        // endpoints/processors.rs, merged at /api/v1
        "/api/v1/processors",
        "/api/v1/processors:validate",
        "/api/v1/processors:test",
        "/api/v1/processors/{name}",
        // endpoints/eval_sets.rs, merged at /api/v1
        "/api/v1/eval-sets",
        "/api/v1/eval-sets/{name}",
        "/api/v1/eval-sets/{name}/cases",
        "/api/v1/eval-sets/{name}/cases/from-traces",
    ];

    /// Routes registered by the auto-extracted files (see
    /// `known_routes_match_router_fn_source`) that are deliberately outside
    /// the OpenAPI document: pre-existing Tempo/Loki/Prometheus compat
    /// surface not yet in the API contract (tracked separately — not part of
    /// this change's scope). Session login/logout, OAuth 2.1 endpoints,
    /// `/health`, and `/api/v1/openapi.json` are outside the extraction
    /// entirely (assembled directly in `lib.rs`, not through one of the
    /// extracted `router()` functions) and need no allowlist entry. The
    /// Pyroscope-compatible routes (`/pyroscope/**`, `/api/profiles/**`) used
    /// to be here too — they now have OpenAPI operations and live in
    /// `KNOWN_ROUTES` instead (change: `pyroscope-openapi-parity`).
    const ALLOWLISTED_ROUTES: &[&str] = &[
        "/tempo/api/echo",
        "/tempo/api/v2/traces/{trace_id}",
        "/tempo/api/metrics/query",
        "/tempo/api/metrics/query_range",
        "/loki/api/v1/series",
        "/loki/api/v1/detected_fields",
        "/prometheus/api/v1/label_stats",
        "/prometheus/api/v1/series",
    ];

    /// Extracts the literal path strings passed to `.route(` in a router
    /// source file, e.g. `.route("/tenants", get(...))` or the multi-line
    /// form `.route(\n    "/tenants/{id}",\n    get(...),\n)`. Chained verbs
    /// (`.route("/x", get(a).post(b))`) contribute the path once, matching
    /// how axum treats them as one route with multiple methods.
    fn extract_route_paths(content: &str) -> Vec<String> {
        let mut paths = Vec::new();
        let mut rest = content;
        while let Some(idx) = rest.find(".route(") {
            let after = &rest[idx + ".route(".len()..];
            let quote_start = after.find('"').unwrap_or_else(|| {
                panic!("`.route(` not followed by a quoted path literal near: {after:.80}")
            });
            let after_quote = &after[quote_start + 1..];
            let quote_end = after_quote
                .find('"')
                .expect("unterminated string literal after `.route(`");
            paths.push(after_quote[..quote_end].to_string());
            rest = &after_quote[quote_end + 1..];
        }
        paths
    }

    /// Slices `content` down to one `fn {fn_name}` body (from its opening to
    /// its matching closing brace), for source files that assemble more than
    /// one router under different mount prefixes — `extract_route_paths`
    /// otherwise can't tell which `.route(...)` call belongs to which prefix.
    fn extract_fn_body<'a>(content: &'a str, fn_name: &str) -> &'a str {
        let marker = format!("fn {fn_name}");
        let start = content
            .find(&marker)
            .unwrap_or_else(|| panic!("`fn {fn_name}` not found in source"));
        let after = &content[start..];
        let brace_start = after
            .find('{')
            .unwrap_or_else(|| panic!("no fn body found for `fn {fn_name}`"));
        let bytes = after.as_bytes();
        let mut depth: i32 = 0;
        for (i, &b) in bytes.iter().enumerate().skip(brace_start) {
            if b == b'{' {
                depth += 1;
            } else if b == b'}' {
                depth -= 1;
                if depth == 0 {
                    return &after[..=i];
                }
            }
        }
        panic!("unbalanced braces while extracting `fn {fn_name}` body")
    }

    /// Cross-checks `KNOWN_ROUTES`/`ALLOWLISTED_ROUTES` against the actual
    /// `.route(...)` calls in the endpoint modules whose `router()` function
    /// registers routes under one fixed mount prefix, catching drift in both
    /// directions: a route added to source without a list entry, or a list
    /// entry for a route that no longer exists.
    #[test]
    fn known_routes_match_router_fn_source() {
        let manifest_dir = env!("CARGO_MANIFEST_DIR");
        // (file, mount prefix, Some(fn name) to scope extraction to one
        // function body when the file assembles more than one router).
        let files_with_prefix: [(&str, &str, Option<&str>); 16] = [
            ("src/endpoints/tempo.rs", "/tempo", None),
            ("src/endpoints/logql.rs", "/loki", None),
            ("src/endpoints/promql.rs", "/prometheus", None),
            ("src/endpoints/ops.rs", "/api/v1/ops", None),
            ("src/endpoints/tenant.rs", "/api/v1", None),
            ("src/endpoints/tenants.rs", "/api/v1", None),
            ("src/endpoints/source_context.rs", "/api/v1", None),
            ("src/endpoints/sourcemaps.rs", "/api/v1", None),
            ("src/endpoints/query.rs", "/api/v1", None),
            ("src/endpoints/management.rs", "/api/v1", None),
            ("src/endpoints/github.rs", "/api/v1", Some("manage_router")),
            ("src/endpoints/schema.rs", "/api/v1/schema", None),
            ("src/endpoints/processors.rs", "/api/v1", None),
            ("src/endpoints/eval_sets.rs", "/api/v1", Some("router")),
            ("src/endpoints/pyroscope.rs", "/pyroscope", Some("router")),
            (
                "src/endpoints/pyroscope.rs",
                "/api/profiles",
                Some("profiles_router"),
            ),
        ];

        let known: std::collections::HashSet<&str> = KNOWN_ROUTES.iter().copied().collect();
        let allowlisted: std::collections::HashSet<&str> =
            ALLOWLISTED_ROUTES.iter().copied().collect();

        let mut actual: std::collections::HashSet<String> = std::collections::HashSet::new();
        for (file, prefix, fn_name) in files_with_prefix {
            let path = format!("{manifest_dir}/{file}");
            let content = std::fs::read_to_string(&path)
                .unwrap_or_else(|e| panic!("failed to read {path}: {e}"));
            let scoped = match fn_name {
                Some(name) => extract_fn_body(&content, name),
                None => content.as_str(),
            };
            for relative in extract_route_paths(scoped) {
                actual.insert(format!("{prefix}{relative}"));
            }
        }

        let mut undeclared: Vec<&String> = actual
            .iter()
            .filter(|route| {
                !known.contains(route.as_str()) && !allowlisted.contains(route.as_str())
            })
            .collect();
        undeclared.sort();
        assert!(
            undeclared.is_empty(),
            "routes registered in source but missing from KNOWN_ROUTES/ALLOWLISTED_ROUTES \
             (add an OpenAPI operation and a KNOWN_ROUTES entry, or an ALLOWLISTED_ROUTES entry \
             with a reason): {undeclared:?}"
        );

        let mut stale: Vec<&str> = known
            .iter()
            .chain(allowlisted.iter())
            .filter(|route| !actual.contains(**route))
            .copied()
            .collect();
        stale.sort();
        assert!(
            stale.is_empty(),
            "KNOWN_ROUTES/ALLOWLISTED_ROUTES entries no longer present in source: {stale:?}"
        );
    }

    /// OAuth 2.1 connector endpoints, `/health`, and `/api/v1/openapi.json`
    /// itself are deliberately outside the OpenAPI document: they are public
    /// infrastructure endpoints the SDK has no business calling (OAuth
    /// redirects, the spec document itself). The `/ui/session` routes are in
    /// the document but outside this list (see
    /// `session_login_and_logout_are_published`). Routes in
    /// `ALLOWLISTED_ROUTES` are pre-existing gaps out of this change's scope,
    /// not required to have an operation. The
    /// Pyroscope-compatible routes (`/pyroscope/**`, `/api/profiles/**`) are
    /// part of the tenant HTTP contract and are in `KNOWN_ROUTES`, so this
    /// test does hold them to having an operation.
    #[test]
    fn every_known_route_has_an_openapi_operation() {
        let doc = openapi_document();
        let paths = &doc.paths.paths;

        let mut missing = Vec::new();
        for route in KNOWN_ROUTES {
            if !paths.contains_key(*route) {
                missing.push(*route);
            }
        }
        assert!(
            missing.is_empty(),
            "routes registered in the router but missing an OpenAPI operation: {missing:?}"
        );
    }

    #[test]
    fn openapi_spec_is_up_to_date() {
        let generated = openapi_document().to_pretty_json().unwrap() + "\n";
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../api/signaldb-api.json");
        if std::env::var("UPDATE_OPENAPI").is_ok() {
            std::fs::write(path, &generated).unwrap();
        } else {
            let on_disk = std::fs::read_to_string(path).expect(
                "api/signaldb-api.json missing — run UPDATE_OPENAPI=1 cargo test -p router openapi_spec_is_up_to_date",
            );
            assert_eq!(
                on_disk, generated,
                "api/signaldb-api.json is stale — run UPDATE_OPENAPI=1 cargo test -p router openapi_spec_is_up_to_date"
            );
        }
    }

    /// Drift guard (change: query-throttle-signalling): every operation
    /// mounted behind the router's rate limiters — the query budget
    /// (`query_rate_layer`, see `lib.rs`) — must declare a `429` response
    /// carrying at least the `Retry-After` header, so a new rate-limited
    /// endpoint can't silently ship without the retry contract.
    #[test]
    fn every_rate_limited_path_declares_429_with_retry_after() {
        let spec: serde_json::Value =
            serde_json::from_str(&openapi_document().to_pretty_json().unwrap()).unwrap();
        let components_responses = spec
            .pointer("/components/responses")
            .cloned()
            .unwrap_or(serde_json::Value::Null);

        // (path, method) pairs mounted under `query_rate_layer` in
        // `create_router` (tempo/pyroscope/loki/prometheus/api-profiles and
        // the `/api/v1` tenant-scoped nest: query IR, whoami, connection,
        // management, schema).
        let rate_limited: &[(&str, &str)] = &[
            ("/tempo/api/search", "get"),
            ("/tempo/api/traces/{trace_id}", "get"),
            ("/tempo/api/search/tags", "get"),
            ("/tempo/api/search/tag/{tag_name}/values", "get"),
            ("/prometheus/api/v1/query", "get"),
            ("/prometheus/api/v1/query_range", "get"),
            ("/prometheus/api/v1/labels", "get"),
            ("/prometheus/api/v1/label/{name}/values", "get"),
            ("/loki/api/v1/query", "get"),
            ("/loki/api/v1/query_range", "get"),
            ("/loki/api/v1/labels", "get"),
            ("/loki/api/v1/label/{name}/values", "get"),
            ("/pyroscope/render", "get"),
            ("/pyroscope/render-diff", "get"),
            ("/pyroscope/label-names", "get"),
            ("/pyroscope/label-values", "get"),
            ("/pyroscope/profile-types", "get"),
            ("/api/profiles/trace/{trace_id}", "get"),
            ("/api/v1/query", "post"),
            ("/api/v1/query/sources", "get"),
            ("/api/v1/whoami", "get"),
            ("/api/v1/connection", "get"),
            ("/api/v1/tenants/{tenant_id}/source-context", "post"),
            ("/api/v1/eval-sets", "get"),
            ("/api/v1/eval-sets", "post"),
            ("/api/v1/eval-sets/{name}", "get"),
            ("/api/v1/eval-sets/{name}", "put"),
            ("/api/v1/eval-sets/{name}", "delete"),
            ("/api/v1/eval-sets/{name}/cases", "post"),
        ];

        for (path, method) in rate_limited {
            let response = spec
                .pointer(&format!(
                    "/paths/{}/{method}/responses/429",
                    path.replace('/', "~1")
                ))
                .unwrap_or_else(|| panic!("{method} {path}: no 429 response declared"));
            let resolved = match response.get("$ref").and_then(|v| v.as_str()) {
                Some(r) => {
                    let name = r.rsplit('/').next().unwrap();
                    components_responses
                        .get(name)
                        .unwrap_or_else(|| panic!("{method} {path}: unresolved $ref {r}"))
                }
                None => response,
            };
            assert!(
                resolved.pointer("/headers/Retry-After").is_some(),
                "{method} {path}: 429 response is missing the Retry-After header"
            );
        }
    }
}

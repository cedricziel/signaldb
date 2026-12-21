//! # Semconv span factories
//!
//! The single sanctioned construction path for boundary spans. Each factory
//! writes the OpenTelemetry semantic-convention attribute names exactly once
//! (as the literal field names `tracing` macros require) and encodes the
//! convention's span-name, kind, and status rules, so a call site cannot get
//! them wrong. Conformance is pinned by
//! `tests/span_factories_semconv.rs`; the literals are pinned against the
//! upstream and generated SignalDB constants by unit tests below.
//!
//! Boundary spans (RPC server/client, DB client, background jobs) MUST be
//! opened through these factories; free-form `#[instrument(skip_all, ...)]`
//! spans remain fine for in-process (INTERNAL) work.

use std::net::SocketAddr;

use tracing::Span;
use tracing::field::Empty;

/// Fully-qualified logical method names for the Arrow Flight protocol.
/// Flight has no semantic convention of its own; it is modeled as plain gRPC.
pub const FLIGHT_DO_GET: &str = "arrow.flight.protocol.FlightService/DoGet";
pub const FLIGHT_DO_PUT: &str = "arrow.flight.protocol.FlightService/DoPut";
pub const FLIGHT_DO_ACTION: &str = "arrow.flight.protocol.FlightService/DoAction";
pub const FLIGHT_GET_FLIGHT_INFO: &str = "arrow.flight.protocol.FlightService/GetFlightInfo";

/// Extract the low-cardinality verb from a Flight ticket for span naming.
/// Raw-SQL tickets have no `op:` prefix, so their first `:`-segment is query
/// text — only short lowercase identifiers qualify, keeping SQL and other
/// high-cardinality content out of span names.
pub fn ticket_verb(ticket: &str) -> Option<&str> {
    ticket.split(':').next().filter(|v| {
        !v.is_empty() && v.len() <= 32 && v.chars().all(|c| c.is_ascii_lowercase() || c == '_')
    })
}

/// Record `otel.name` (and, when present, `signaldb.flight.ticket_verb`) on a
/// freshly-created RPC span: `{rpc_method} {detail}` when a low-cardinality
/// detail (e.g. the Flight ticket verb) is available, else `rpc_method`
/// alone. Shared by [`rpc_server_span`] and [`rpc_client_span`].
fn record_span_name(span: &Span, rpc_method: &str, detail: Option<&str>) {
    match detail {
        Some(detail) => {
            span.record("otel.name", format!("{rpc_method} {detail}").as_str());
            span.record("signaldb.flight.ticket_verb", detail);
        }
        None => {
            span.record("otel.name", rpc_method);
        }
    }
}

/// Which side of an RPC a span describes — determines the status mapping.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RpcBoundary {
    Server,
    Client,
}

/// SERVER span for an inbound gRPC/Flight call, per the RPC semantic
/// conventions (post-1.39 names): named by the fully-qualified logical
/// method, optionally disambiguated by a low-cardinality detail such as the
/// Flight ticket verb (the RPC naming rules explicitly permit
/// system-specific formats).
///
/// The caller is responsible for parent adoption
/// ([`crate::flight::trace_context`], before first enter) and for recording
/// the outcome via [`record_rpc_result`].
pub fn rpc_server_span(rpc_method: &str, detail: Option<&str>) -> Span {
    let span = tracing::info_span!(
        "rpc.server",
        otel.name = Empty,
        otel.kind = "server",
        otel.status_code = Empty,
        otel.status_message = Empty,
        rpc.system.name = "grpc",
        rpc.method = %rpc_method,
        rpc.response.status_code = Empty,
        error.r#type = Empty,
        server.address = Empty,
        server.port = Empty,
        network.peer.address = Empty,
        network.peer.port = Empty,
        signaldb.flight.ticket_verb = Empty,
    );
    record_span_name(&span, rpc_method, detail);
    span
}

/// CLIENT span wrapping an outbound gRPC/Flight call (the whole logical
/// call, retries included). `detail` is the same low-cardinality
/// disambiguator server spans use (e.g. the ticket verb);
/// `server_address` is `host:port` when known.
///
/// Record the outcome via [`record_rpc_result`]; per RPC semconv, clients
/// treat every non-OK status as an error (unlike servers).
pub fn rpc_client_span(
    rpc_method: &str,
    detail: Option<&str>,
    server_address: Option<&str>,
) -> Span {
    let span = tracing::info_span!(
        "rpc.client",
        otel.name = Empty,
        otel.kind = "client",
        otel.status_code = Empty,
        otel.status_message = Empty,
        rpc.system.name = "grpc",
        rpc.method = %rpc_method,
        rpc.response.status_code = Empty,
        error.r#type = Empty,
        server.address = Empty,
        server.port = Empty,
        signaldb.flight.ticket_verb = Empty,
    );
    record_span_name(&span, rpc_method, detail);
    if let Some(addr) = server_address {
        match addr.rsplit_once(':') {
            Some((host, port)) if port.chars().all(|c| c.is_ascii_digit()) => {
                span.record("server.address", host);
                if let Ok(port) = port.parse::<i64>() {
                    span.record("server.port", port);
                }
            }
            _ => {
                span.record("server.address", addr);
            }
        }
    }
    span
}

/// Record the `network.peer.address` and `network.peer.port` attributes on a
/// span from a `SocketAddr`. Typically called with the result of
/// `tonic::Request::remote_addr()`. No-op when `addr` is `None`.
///
/// Per the RPC semconv, this identifies the *immediate* TCP peer — which for
/// gRPC is the same host as `client.address` on server spans, but may differ
/// when a proxy terminates the connection.
pub fn record_network_peer_from_addr(span: &Span, addr: Option<SocketAddr>) {
    let Some(addr) = addr else { return };
    span.record("network.peer.address", addr.ip().to_string().as_str());
    span.record("network.peer.port", addr.port() as i64);
}

/// Record an RPC outcome on a factory span: the string gRPC status code
/// always, and — per the RPC semconv asymmetry — span status Error plus
/// `error.type` only when the code is a failure *for this boundary*:
/// servers fail only on server-fault codes (a `NOT_FOUND` is the caller's
/// problem), clients fail on every non-OK code.
pub fn record_rpc_result(span: &Span, boundary: RpcBoundary, code: tonic::Code) {
    let code_str = grpc_code_name(code);
    span.record("rpc.response.status_code", code_str);

    let is_error = match boundary {
        RpcBoundary::Server => matches!(
            code,
            tonic::Code::Unknown
                | tonic::Code::DeadlineExceeded
                | tonic::Code::Unimplemented
                | tonic::Code::Internal
                | tonic::Code::Unavailable
                | tonic::Code::DataLoss
        ),
        RpcBoundary::Client => code != tonic::Code::Ok,
    };
    if is_error {
        span.record("otel.status_code", "ERROR");
        span.record("error.type", code_str);
    }
}

/// Canonical gRPC status-code name, as `rpc.response.status_code` wants it.
pub fn grpc_code_name(code: tonic::Code) -> &'static str {
    match code {
        tonic::Code::Ok => "OK",
        tonic::Code::Cancelled => "CANCELLED",
        tonic::Code::Unknown => "UNKNOWN",
        tonic::Code::InvalidArgument => "INVALID_ARGUMENT",
        tonic::Code::DeadlineExceeded => "DEADLINE_EXCEEDED",
        tonic::Code::NotFound => "NOT_FOUND",
        tonic::Code::AlreadyExists => "ALREADY_EXISTS",
        tonic::Code::PermissionDenied => "PERMISSION_DENIED",
        tonic::Code::ResourceExhausted => "RESOURCE_EXHAUSTED",
        tonic::Code::FailedPrecondition => "FAILED_PRECONDITION",
        tonic::Code::Aborted => "ABORTED",
        tonic::Code::OutOfRange => "OUT_OF_RANGE",
        tonic::Code::Unimplemented => "UNIMPLEMENTED",
        tonic::Code::Internal => "INTERNAL",
        tonic::Code::Unavailable => "UNAVAILABLE",
        tonic::Code::DataLoss => "DATA_LOSS",
        tonic::Code::Unauthenticated => "UNAUTHENTICATED",
    }
}

/// CLIENT span for a SQL-catalog operation, per the stable database
/// semantic conventions. Named `{db.operation.name} {db.namespace}`.
/// `db.query.text` starts empty; callers that know the statement text
/// record it via `Span::record` — see `common::self_monitoring::sanitize`
/// (semconv requires literals sanitized out of non-parameterized text; our
/// sqlx call sites bind values rather than interpolate them, so there's
/// nothing to strip, but callers sanitize anyway as a defensive default).
pub fn db_client_span(system: &str, operation: &str, namespace: &str) -> Span {
    tracing::info_span!(
        "db.client",
        otel.name = %format!("{operation} {namespace}"),
        otel.kind = "client",
        otel.status_code = Empty,
        otel.status_message = Empty,
        db.system.name = %system,
        db.operation.name = %operation,
        db.namespace = %namespace,
        db.query.text = Empty,
        error.r#type = Empty,
    )
}

/// Root INTERNAL span for a background job run (compactor lifecycle, writer
/// batch processing). Named by the low-cardinality job kind; tenancy and
/// affected-object detail live in `signaldb.*` attributes. Callers add
/// WAL-origin links via [`crate::flight::trace_context::add_link_from_fields`].
pub fn job_span(job_kind: &str, tenant_id: &str, dataset_id: &str, table: Option<&str>) -> Span {
    let span = tracing::info_span!(
        "signaldb.job",
        otel.name = %job_kind,
        otel.kind = "internal",
        otel.status_code = Empty,
        otel.status_message = Empty,
        error.r#type = Empty,
        signaldb.job.kind = %job_kind,
        signaldb.tenant.id = %tenant_id,
        signaldb.dataset.id = %dataset_id,
        signaldb.table = Empty,
        signaldb.job.partitions_dropped = Empty,
        signaldb.job.snapshots_expired = Empty,
        signaldb.job.files_deleted = Empty,
    );
    if let Some(table) = table {
        span.record("signaldb.table", table);
    }
    span
}

/// INTERNAL span for applying a tenant's OTTL processors to one ingest
/// request (change: tenant-ottl-processors, design D9). Bounded fields
/// only: tenancy, the signal, and how many processors matched.
pub fn processors_apply_span(tenant_id: &str, dataset_id: &str, signal: &str) -> Span {
    tracing::info_span!(
        "processors.apply",
        otel.name = "processors.apply",
        otel.kind = "internal",
        otel.status_code = Empty,
        otel.status_message = Empty,
        error.r#type = Empty,
        signaldb.tenant.id = %tenant_id,
        signaldb.dataset.id = %dataset_id,
        signaldb.signal = %signal,
        signaldb.processors.count = Empty,
    )
}

/// INTERNAL span for one discovery read — `describe: fields`/`describe:
/// values` on `POST /api/v1/query`, or `GET /api/v1/query/sources` (change
/// `query-field-discovery`). The metadata-tier counterpart to the querier's
/// `signaldb.query.execute`: it makes the cost of answering "what can I
/// query" visible in self-monitoring next to an ordinary query read, though
/// most discovery reads never reach a querier (only a sampled `describe:
/// values` does). Exported as `discovery {kind}`. Bounded fields only:
/// tenancy, which discovery question was asked, the source it was asked
/// about (absent for `sources`, which names none), and — once the answer is
/// known — which cost tier produced it.
pub fn discovery_span(kind: &str, tenant_id: &str, dataset_id: &str, source: Option<&str>) -> Span {
    let span = tracing::info_span!(
        "signaldb.discovery",
        otel.name = %format!("discovery {kind}"),
        otel.kind = "internal",
        otel.status_code = Empty,
        otel.status_message = Empty,
        error.r#type = Empty,
        signaldb.tenant.id = %tenant_id,
        signaldb.dataset.id = %dataset_id,
        signaldb.discovery.kind = %kind,
        signaldb.discovery.source = Empty,
        signaldb.discovery.cost_mode = Empty,
    );
    if let Some(source) = source {
        span.record("signaldb.discovery.source", source);
    }
    span
}

/// INTERNAL span for one MCP tool call, per the MCP semantic conventions
/// (now maintained in the GenAI conventions repository): named
/// `{mcp.method.name} {gen_ai.tool.name}`, i.e. `tools/call {tool}`, and
/// carrying the session identity plus SignalDB tenancy. `error.type` starts
/// empty; the dispatch wrapper records it (and status Error, via
/// [`record_span_error`]) only for a failed call — a denied or throttled
/// outcome is the caller's problem and leaves the status unset. Tool
/// arguments and results are never recorded.
///
/// The pinned semconv snapshot keeps `mcp.method.name`, `gen_ai.tool.name`,
/// and `mcp.session.id` only as deprecated shells (moved to the GenAI
/// conventions repository); `otel/registry/signaldb.yaml` references what
/// it can and the unit tests below pin the literals to the semconv crate.
pub fn mcp_tool_span(
    tool: &str,
    tenant_id: &str,
    dataset_id: Option<&str>,
    session_id: &str,
) -> Span {
    let span = tracing::info_span!(
        "mcp.tool",
        otel.name = %format!("tools/call {tool}"),
        otel.kind = "internal",
        otel.status_code = Empty,
        otel.status_message = Empty,
        error.r#type = Empty,
        mcp.method.name = "tools/call",
        gen_ai.tool.name = %tool,
        mcp.session.id = %session_id,
        signaldb.tenant.id = %tenant_id,
        signaldb.dataset.id = Empty,
    );
    if let Some(dataset_id) = dataset_id {
        span.record("signaldb.dataset.id", dataset_id);
    }
    span
}

/// CLIENT span wrapping a single outbound HTTP request (e.g. one call to an
/// OIDC provider's discovery/token/JWKS endpoint), per the HTTP client
/// semantic conventions. Named `{method} {url}`; callers must only pass a
/// `url` free of query-string secrets (the OIDC discovery/token/JWKS
/// endpoints this backs never carry any).
///
/// Record the outcome via [`record_http_client_result`] when a response
/// came back, or [`record_span_error`] for a transport failure that never
/// produced a status code.
pub fn http_client_span(method: &str, url: &str) -> Span {
    tracing::info_span!(
        "http.client",
        otel.name = %format!("{method} {url}"),
        otel.kind = "client",
        otel.status_code = Empty,
        otel.status_message = Empty,
        http.request.method = %method,
        url.full = %url,
        http.response.status_code = Empty,
        error.r#type = Empty,
    )
}

/// Record an HTTP client outcome: the numeric status always, and — per HTTP
/// semconv's client rule (every non-2xx/3xx response is the client's
/// problem) — span status Error plus `error.type` set to the status code
/// text whenever the response is `>= 400`.
pub fn record_http_client_result(span: &Span, status: u16) {
    span.record("http.response.status_code", status as i64);
    if status >= 400 {
        span.record("otel.status_code", "ERROR");
        span.record("error.type", status.to_string().as_str());
    }
}

/// Mark a factory span as failed: status Error plus the classified
/// `error.type`. Callers decide *whether* an outcome is a failure for their
/// boundary (see the per-factory docs); this only encodes *how* it is
/// recorded.
pub fn record_span_error(span: &Span, error_type: &str) {
    span.record("otel.status_code", "ERROR");
    span.record("error.type", error_type);
}

#[cfg(test)]
mod tests {
    use opentelemetry_semantic_conventions::attribute;

    /// The macro field names above must be literals; these pins keep them
    /// from drifting apart from the semconv crate's constants.
    #[test]
    fn literal_field_names_match_semconv_constants() {
        assert_eq!("rpc.system.name", attribute::RPC_SYSTEM_NAME);
        assert_eq!("rpc.method", attribute::RPC_METHOD);
        assert_eq!(
            "rpc.response.status_code",
            attribute::RPC_RESPONSE_STATUS_CODE
        );
        assert_eq!("error.type", attribute::ERROR_TYPE);
        assert_eq!("server.address", attribute::SERVER_ADDRESS);
        assert_eq!("server.port", attribute::SERVER_PORT);
        assert_eq!("db.system.name", attribute::DB_SYSTEM_NAME);
        assert_eq!("db.operation.name", attribute::DB_OPERATION_NAME);
        assert_eq!("db.namespace", attribute::DB_NAMESPACE);
        assert_eq!("db.query.text", attribute::DB_QUERY_TEXT);
        assert_eq!("http.request.method", attribute::HTTP_REQUEST_METHOD);
        assert_eq!(
            "http.response.status_code",
            attribute::HTTP_RESPONSE_STATUS_CODE
        );
        assert_eq!("url.full", attribute::URL_FULL);
    }

    #[test]
    fn factory_fields_match_signaldb_registry() {
        use crate::self_monitoring::attribute::*;

        fn pin(span: tracing::Span, keys: &[&str]) {
            let fields = span.metadata().unwrap().fields();
            for key in keys {
                assert!(fields.field(*key).is_some(), "missing {key} on {span:?}");
            }
        }

        tracing::subscriber::with_default(tracing_subscriber::registry(), || {
            pin(
                super::rpc_server_span(super::FLIGHT_DO_GET, None),
                &[SIGNALDB_FLIGHT_TICKET_VERB],
            );
            pin(
                super::rpc_client_span(super::FLIGHT_DO_GET, None, None),
                &[SIGNALDB_FLIGHT_TICKET_VERB],
            );
            pin(
                super::mcp_tool_span("test", "tenant", None, "session"),
                &[SIGNALDB_TENANT_ID, SIGNALDB_DATASET_ID],
            );
            pin(
                super::job_span("test", "tenant", "dataset", None),
                &[
                    SIGNALDB_JOB_KIND,
                    SIGNALDB_TENANT_ID,
                    SIGNALDB_DATASET_ID,
                    SIGNALDB_TABLE,
                    SIGNALDB_JOB_PARTITIONS_DROPPED,
                    SIGNALDB_JOB_SNAPSHOTS_EXPIRED,
                    SIGNALDB_JOB_FILES_DELETED,
                ],
            );
            pin(
                super::processors_apply_span("tenant", "dataset", "logs"),
                &[
                    SIGNALDB_TENANT_ID,
                    SIGNALDB_DATASET_ID,
                    SIGNALDB_SIGNAL,
                    SIGNALDB_PROCESSORS_COUNT,
                ],
            );
            pin(
                super::discovery_span("test", "tenant", "dataset", None),
                &[
                    SIGNALDB_TENANT_ID,
                    SIGNALDB_DATASET_ID,
                    SIGNALDB_DISCOVERY_KIND,
                    SIGNALDB_DISCOVERY_SOURCE,
                    SIGNALDB_DISCOVERY_COST_MODE,
                ],
            );
        });
    }

    /// The MCP/GenAI constants are marked deprecated in the pinned crate
    /// (moved to the GenAI conventions repository, not renamed); the names
    /// are still the ones to emit and are mirrored in otel/registry.
    #[test]
    #[allow(deprecated)]
    fn mcp_literal_field_names_match_semconv_constants() {
        assert_eq!("mcp.method.name", attribute::MCP_METHOD_NAME);
        assert_eq!("mcp.session.id", attribute::MCP_SESSION_ID);
        assert_eq!("gen_ai.tool.name", attribute::GEN_AI_TOOL_NAME);
    }

    #[test]
    fn flight_methods_are_fully_qualified() {
        for m in [
            super::FLIGHT_DO_GET,
            super::FLIGHT_DO_PUT,
            super::FLIGHT_DO_ACTION,
            super::FLIGHT_GET_FLIGHT_INFO,
        ] {
            assert!(m.starts_with("arrow.flight.protocol.FlightService/"));
        }
    }
}

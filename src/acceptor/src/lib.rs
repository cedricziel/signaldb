//! # Acceptor
//!
//! OTLP ingestion service: the gRPC (`serve_otlp_grpc`) and HTTP
//! (`serve_otlp_http`) servers that terminate traces, logs, metrics, and
//! profiles exports, plus Prometheus remote_write. Every ingest surface
//! follows the same shape: authenticate ([`middleware`]), enforce
//! per-tenant rate limits and storage quotas, decode the wire payload,
//! hand off to a per-signal [`handler`] that writes it to the WAL and
//! forwards it to a writer via Flight, and answer once the data is
//! durable — not once it's forwarded (WAL-before-ACK; see
//! `handler::forward` and `handler::wal_retry` for the retry path when a
//! forward fails after durability).
//!
//! [`services`] holds the four generated gRPC service implementations;
//! this module builds their HTTP/2 server and the routers for the HTTP
//! surface.

pub mod attribute_limits;
pub mod cli;
pub mod handler;
pub mod middleware;
pub mod services;
pub mod type_warning;

use std::{net::SocketAddr, sync::Arc};

use anyhow::Context;
use axum::{
    Extension, Router,
    routing::{get, post},
};
use opentelemetry_proto::tonic::collector::{
    logs::v1::logs_service_server::LogsServiceServer,
    metrics::v1::metrics_service_server::MetricsServiceServer,
    profiles::v1development::profiles_service_server::ProfilesServiceServer,
    trace::v1::trace_service_server::TraceServiceServer,
};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::codec::CompressionEncoding;
// Service bootstrap and configuration
use common::config::Configuration;
use common::service_bootstrap::{ServiceBootstrap, ServiceType};
// Flight protocol and transport
use common::flight::transport::InMemoryFlightTransport;
// WAL for durability
use common::wal::WalConfig;

use crate::handler::otlp_grpc::TraceHandler;
use crate::handler::otlp_log_handler::LogHandler;
use crate::handler::otlp_metrics_handler::MetricsHandler;
use crate::handler::otlp_profiles_handler::ProfileHandler;
use crate::handler::{PrometheusHandler, PrometheusHandlerState};
use crate::handler::{WalManager, WalRetryConsumer};
use crate::middleware::auth_middleware;
use crate::services::{
    otlp_log_service::LogAcceptorService, otlp_metric_service::MetricsAcceptorService,
    otlp_profile_service::ProfileAcceptorService, otlp_trace_service::TraceAcceptorService,
};
use common::auth::Authenticator;

/// Shared resources for acceptor services (gRPC and HTTP)
#[derive(Clone)]
pub struct AcceptorResources {
    pub flight_transport: Arc<InMemoryFlightTransport>,
    pub wal_manager: Arc<WalManager>,
    pub authenticator: Arc<Authenticator>,
    pub rate_limiter: Arc<common::ratelimit::TenantRateLimiter>,
    pub storage_usage: Arc<common::storage_usage::StorageUsageTracker>,
    pub processor_registry: Arc<common::processors::ProcessorRegistry>,
    /// Resend-dedup cache shared by every ingest handler on both servers
    pub retry_dedup: Arc<handler::RetryDedup>,
    /// Per-record attribute guardrails from `[acceptor.attribute_limits]`
    pub attribute_limits: Arc<attribute_limits::TenantAttributeLimits>,
    /// Read-only cache of each (tenant, dataset, signal)'s canonical
    /// attribute types, established by the writer. Used only to warn
    /// senders of off-type values via `partial_success`; the acceptor
    /// never places values or writes `attribute_types` itself.
    pub type_snapshots: Arc<common::schema::type_authority::TypeSnapshots>,
}

/// Initialize shared resources for acceptor services
pub async fn init_acceptor_resources(
    config: Configuration,
    grpc_addr: std::net::SocketAddr,
    wal_dir: std::path::PathBuf,
) -> Result<AcceptorResources, anyhow::Error> {
    // Initialize service bootstrap for catalog-based discovery
    let service_bootstrap =
        ServiceBootstrap::from_bind_addr(config, ServiceType::Acceptor, grpc_addr)
            .await
            .map_err(|e| anyhow::anyhow!("Failed to initialize service bootstrap: {e}"))?;

    init_acceptor_resources_with_bootstrap(service_bootstrap, wal_dir).await
}

/// Build both OTLP servers' resources from an existing acceptor registration.
pub async fn init_acceptor_resources_with_bootstrap(
    service_bootstrap: ServiceBootstrap,
    wal_dir: std::path::PathBuf,
) -> Result<AcceptorResources, anyhow::Error> {
    // Keep a copy for the storage usage refresher, which needs the full
    // configuration to open the Iceberg catalog.
    let full_config = service_bootstrap.config().clone();
    let processors_config = full_config.processors.clone();
    let attribute_limits = Arc::new(attribute_limits::TenantAttributeLimits::new(
        &full_config.acceptor,
        &full_config.auth,
    ));
    let retry_dedup = Arc::new(handler::RetryDedup::new(
        full_config.acceptor.retry_dedup_window,
    ));

    // Extract catalog and auth config BEFORE moving service_bootstrap into InMemoryFlightTransport
    let catalog = Arc::new(service_bootstrap.catalog().clone());
    let auth_config = service_bootstrap.config().auth.clone();
    let wal_settings = service_bootstrap.config().wal.clone();

    // Initialize Flight transport with catalog-aware discovery
    let flight_transport = Arc::new(InMemoryFlightTransport::new(service_bootstrap));

    // Start background connection cleanup
    flight_transport.start_connection_cleanup(std::time::Duration::from_secs(60));

    // Initialize WalManager with separate base configurations per signal
    // type, tuned for that signal's typical volume and payload size.
    fn wal_config(
        wal_dir: &std::path::Path,
        max_segment_mb: u64,
        max_buffer_entries: usize,
        flush_interval_secs: u64,
    ) -> WalConfig {
        let mut config = WalConfig::with_defaults(wal_dir.to_path_buf());
        config.max_segment_size = max_segment_mb * 1024 * 1024;
        config.max_buffer_entries = max_buffer_entries;
        config.flush_interval_secs = flush_interval_secs;
        config
    }

    let wal_manager = Arc::new(
        WalManager::new(
            // traces - baseline configuration
            wal_config(&wal_dir, 64, 1000, 30),
            // logs - higher volume, more frequent flushes
            wal_config(&wal_dir, 64, 2000, 15),
            // metrics - highest volume, most aggressive flushing
            wal_config(&wal_dir, 128, 5000, 10),
            // profiles - large payloads, lower entry count
            wal_config(&wal_dir, 256, 500, 60),
        )
        .with_flush_runtime(tokio::runtime::Handle::current())
        .with_max_instances(wal_settings.max_instances)
        .with_role("acceptor"),
    );

    tracing::info!(
        signaldb.wal.dir = %wal_dir.display(),
        "Initialized WalManager for multi-tenant WAL isolation"
    );

    // Open WALs left on disk by previous runs so their unprocessed entries
    // get retried even before new traffic arrives for those tenants.
    match wal_manager.discover_existing_wals().await {
        Ok(discovered) if discovered > 0 => {
            tracing::info!(discovered, "Discovered existing WALs from previous runs");
        }
        Ok(_) => {}
        Err(e) => {
            tracing::warn!(error = %e, "Failed to discover existing WALs");
        }
    }
    wal_manager.warn_if_fd_headroom_thin("acceptor").await;

    // Background retry consumer: re-forwards unprocessed WAL entries whose
    // inline forward to the writer failed, and marks them processed so
    // segments can be reclaimed.
    WalRetryConsumer::new(wal_manager.clone(), flight_transport.clone()).spawn();
    tracing::info!("Started WAL retry consumer");

    // Per-tenant ingest rate limiter (unlimited unless configured via
    // [auth].default_limits / [[auth.tenants]].limits)
    let rate_limiter = Arc::new(common::ratelimit::TenantRateLimiter::from_auth_config(
        &auth_config,
    ));

    // Per-tenant storage quota enforcement. The tracker itself is a cheap
    // cache; the Iceberg-metadata accounting loop only runs when at least
    // one max_storage_bytes quota is configured.
    let storage_usage =
        Arc::new(common::storage_usage::StorageUsageTracker::from_auth_config(&auth_config));
    if storage_usage.quotas_configured() {
        let refresh_interval = full_config.auth.storage_usage_refresh_interval;
        // Failing to build the catalog here must fail startup: the
        // configuration promises storage quotas, and starting without
        // accounting would silently not enforce them.
        let catalog_manager = Arc::new(
            common::catalog_manager::CatalogManager::new(full_config)
                .await
                .map_err(|e| {
                    anyhow::anyhow!(
                        "max_storage_bytes is configured but the Iceberg catalog for \
                         storage usage accounting could not be initialized: {e:#}"
                    )
                })?,
        );
        common::storage_usage::spawn_usage_refresher(
            catalog_manager,
            storage_usage.clone(),
            refresh_interval,
        );
        tracing::info!(
            refresh_interval = ?refresh_interval,
            "Started per-tenant storage usage refresher for quota enforcement"
        );
    }

    // Tenant OTTL processors (change: tenant-ottl-processors): compiled and
    // cached per tenant, refreshed on the configured TTL.
    let processor_registry = Arc::new(common::processors::ProcessorRegistry::new(
        catalog.clone(),
        &processors_config,
    ));

    // Read-only cache of canonical attribute types (change:
    // otel-native-schema): the acceptor only looks these up to warn
    // senders of off-type values, never establishes or writes them.
    let type_snapshots = Arc::new(common::schema::type_authority::TypeSnapshots::new(
        (*catalog).clone(),
        std::time::Duration::from_secs(30),
    ));

    // Create Authenticator for multi-tenant authentication
    let authenticator = Arc::new(Authenticator::new(auth_config, catalog));

    tracing::info!("Initialized Authenticator for multi-tenant authentication");

    Ok(AcceptorResources {
        flight_transport,
        wal_manager,
        authenticator,
        rate_limiter,
        storage_usage,
        processor_registry,
        retry_dedup,
        attribute_limits,
        type_snapshots,
    })
}

/// Configuration for the gRPC acceptor server
pub struct GrpcAcceptorConfig {
    pub addr: SocketAddr,
    pub resources: AcceptorResources,
    /// `max_decoding_message_size` applied to every OTLP/gRPC service.
    /// Shared with the HTTP body limit via `[acceptor].max_request_body_bytes`
    /// so the two transports enforce the same ceiling.
    pub max_decoding_message_size: usize,
}

pub async fn serve_otlp_grpc(
    config: GrpcAcceptorConfig,
    init_tx: oneshot::Sender<()>,
    shutdown_rx: oneshot::Receiver<()>,
    stopped_tx: oneshot::Sender<()>,
) -> Result<(), anyhow::Error> {
    let listener = tokio::net::TcpListener::bind(config.addr)
        .await
        .with_context(|| format!("Failed to bind OTLP/gRPC listener on {}", config.addr))?;
    serve_otlp_grpc_on(listener, config, init_tx, shutdown_rx, stopped_tx).await
}

/// Serve on a socket reserved before the monolith registered with discovery.
pub async fn serve_otlp_grpc_on(
    listener: TcpListener,
    config: GrpcAcceptorConfig,
    init_tx: oneshot::Sender<()>,
    shutdown_rx: oneshot::Receiver<()>,
    stopped_tx: oneshot::Sender<()>,
) -> Result<(), anyhow::Error> {
    tracing::info!(signaldb.service.address = %config.addr, "Starting OTLP/gRPC acceptor");

    let max_decoding_message_size = config.max_decoding_message_size;

    let AcceptorResources {
        flight_transport,
        wal_manager,
        authenticator,
        rate_limiter,
        storage_usage,
        processor_registry,
        retry_dedup,
        attribute_limits,
        type_snapshots,
    } = config.resources;

    // Set up OTLP/gRPC services with handler pattern and WAL Manager
    // integration. Authentication is a single tower layer applied once
    // around the whole server below (crate::middleware::GrpcAuthLayer),
    // not a per-service interceptor.
    let log_handler = Arc::new(
        LogHandler::new(
            flight_transport.clone(),
            wal_manager.clone(),
            processor_registry.clone(),
        )
        .with_retry_dedup(retry_dedup.clone())
        .with_attribute_limits(attribute_limits.clone()),
    );
    let log_service = LogAcceptorService::new(log_handler.clone())
        .with_rate_limiter(rate_limiter.clone())
        .with_storage_quota(storage_usage.clone())
        .with_type_snapshots(type_snapshots.clone());
    let log_server = LogsServiceServer::new(log_service)
        .accept_compressed(CompressionEncoding::Gzip)
        .accept_compressed(CompressionEncoding::Zstd)
        .max_decoding_message_size(max_decoding_message_size);

    // Shares `log_handler` so a `gen_ai.evaluation.result` span event is
    // written through the same log ingest path (WAL, forward, dedup) as an
    // ordinary OTLP log export.
    let trace_handler = TraceHandler::new(
        flight_transport.clone(),
        wal_manager.clone(),
        processor_registry.clone(),
    )
    .with_retry_dedup(retry_dedup.clone())
    .with_attribute_limits(attribute_limits.clone())
    .with_evaluation_logs(log_handler.clone());
    let trace_service = TraceAcceptorService::new(trace_handler)
        .with_rate_limiter(rate_limiter.clone())
        .with_storage_quota(storage_usage.clone())
        .with_type_snapshots(type_snapshots.clone());
    let trace_server = TraceServiceServer::new(trace_service)
        .accept_compressed(CompressionEncoding::Gzip)
        .accept_compressed(CompressionEncoding::Zstd)
        .max_decoding_message_size(max_decoding_message_size);

    let metrics_handler = MetricsHandler::new(
        flight_transport.clone(),
        wal_manager.clone(),
        processor_registry.clone(),
    )
    .with_retry_dedup(retry_dedup.clone())
    .with_attribute_limits(attribute_limits.clone());
    let metrics_service = MetricsAcceptorService::new(metrics_handler)
        .with_rate_limiter(rate_limiter.clone())
        .with_storage_quota(storage_usage.clone())
        .with_type_snapshots(type_snapshots.clone());
    let metric_server = MetricsServiceServer::new(metrics_service)
        .accept_compressed(CompressionEncoding::Gzip)
        .accept_compressed(CompressionEncoding::Zstd)
        .max_decoding_message_size(max_decoding_message_size);

    let profile_handler = ProfileHandler::new(flight_transport.clone(), wal_manager.clone())
        .with_retry_dedup(retry_dedup.clone())
        .with_attribute_limits(attribute_limits.clone());
    let profile_service = ProfileAcceptorService::new(profile_handler)
        .with_rate_limiter(rate_limiter.clone())
        .with_storage_quota(storage_usage.clone())
        .with_type_snapshots(type_snapshots.clone());
    let profile_server = ProfilesServiceServer::new(profile_service)
        .accept_compressed(CompressionEncoding::Gzip)
        .accept_compressed(CompressionEncoding::Zstd)
        .max_decoding_message_size(max_decoding_message_size);

    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);

    // A dropped receiver means the CLI already gave up waiting on us — most
    // often because the *other* server (gRPC/HTTP) failed to start first and
    // the CLI's sequential `grpc_init_rx.await?` / `http_init_rx.await?`
    // returned early, dropping this receiver before we got here. That is a
    // real (if unlikely) race, not a programming error, so it must not
    // panic: propagate it like any other startup failure.
    init_tx.send(()).map_err(|_| {
        anyhow::anyhow!("Unable to send init signal for OTLP/gRPC: receiver dropped")
    })?;

    tonic::transport::Server::builder()
        .layer(crate::middleware::GrpcTraceLayer)
        .layer(crate::middleware::GrpcAuthLayer::new(authenticator))
        .add_service(log_server)
        .add_service(trace_server)
        .add_service(metric_server)
        .add_service(profile_server)
        .serve_with_incoming_shutdown(incoming, async {
            shutdown_rx.await.ok();
            tracing::info!("Shutting down OTLP/gRPC acceptor");
        })
        .await
        .context("OTLP/gRPC server error")?;

    stopped_tx
        .send(())
        .expect("Unable to send stopped signal for OTLP/gRPC");
    Ok(())
}

pub fn acceptor_router() -> Router {
    Router::new()
        .route("/health", get(health))
        .layer(axum::middleware::from_fn(
            common::self_monitoring::http_metrics_middleware,
        ))
        .layer(axum::middleware::from_fn(
            common::self_monitoring::http_trace_context_middleware,
        ))
}

/// Create a router for Prometheus remote_write endpoint with authentication
///
/// This router handles:
/// - POST /api/v1/write - Prometheus remote_write ingestion
///
/// Authentication is handled by middleware that extracts tenant context from headers.
///
/// # Example
///
/// ```ignore
/// let authenticator = Arc::new(Authenticator::new(auth_config, catalog));
/// let prometheus_handler = Arc::new(PrometheusHandler::new(flight_transport, wal_manager));
/// let router = prometheus_router(authenticator, prometheus_handler);
/// ```
pub fn prometheus_router(
    authenticator: Arc<Authenticator>,
    prometheus_handler: Arc<PrometheusHandler>,
) -> Router {
    use axum::middleware;

    let state = PrometheusHandlerState {
        handler: prometheus_handler,
    };

    // Use Extension instead of State for simpler type handling
    Router::new()
        .route(
            common::endpoints::PROMETHEUS_REMOTE_WRITE_PATH,
            post(handle_prometheus_write_with_ext),
        )
        .layer(Extension(state))
        .layer(middleware::from_fn(move |req, next| {
            let auth = authenticator.clone();
            async move { auth_middleware(auth, req, next).await }
        }))
        .layer(middleware::from_fn(
            common::self_monitoring::http_metrics_middleware,
        ))
        .layer(middleware::from_fn(
            common::self_monitoring::http_trace_context_middleware,
        ))
}

/// Shared per-signal state for OTLP/HTTP export endpoints
pub struct OtlpHttpState<H> {
    pub handler: Arc<H>,
    pub rate_limiter: Arc<common::ratelimit::TenantRateLimiter>,
    pub storage_quota: Arc<common::storage_usage::StorageUsageTracker>,
}

// Manual impl: `#[derive(Clone)]` would require `H: Clone`, but only the
// `Arc`s are cloned.
impl<H> Clone for OtlpHttpState<H> {
    fn clone(&self) -> Self {
        Self {
            handler: self.handler.clone(),
            rate_limiter: self.rate_limiter.clone(),
            storage_quota: self.storage_quota.clone(),
        }
    }
}

/// Shared state for the OTLP/HTTP traces endpoint
pub type TracesHandlerState = OtlpHttpState<TraceHandler>;
/// Shared state for the OTLP/HTTP logs endpoint
pub type LogsHandlerState = OtlpHttpState<LogHandler>;
/// Shared state for the OTLP/HTTP metrics endpoint
pub type MetricsHandlerState = OtlpHttpState<MetricsHandler>;
/// Shared state for the OTLP/HTTP profiles endpoint
pub type ProfilesHandlerState = OtlpHttpState<ProfileHandler>;

/// Mount a single OTLP/HTTP export route behind the shared auth middleware
/// and HTTP self-monitoring metrics.
/// Build the CORS layer that answers a browser's preflight before auth runs.
///
/// The browser sends `Authorization` + `X-Tenant-ID` / `X-Dataset-ID`, which
/// make the export a non-simple request; the browser first issues an
/// unauthenticated `OPTIONS` preflight. This layer sits outermost so it
/// answers that preflight before the auth middleware can reject it for
/// missing credentials.
///
/// Preflight grants no authority by itself — the browser still can't read a
/// response without a matching `Access-Control-Allow-Origin` on the *actual*
/// request — so this layer permissively mirrors whatever `Origin` the
/// preflight carries, for every request, always mounted (not gated on
/// `self_monitoring.frontend.enabled`). Real per-key origin enforcement, and
/// the `Access-Control-Allow-Origin`/`Vary` headers on the actual response,
/// happen post-auth in [`crate::middleware::auth_middleware`] — this layer's
/// `allow_origin` predicate only ever fires for `OPTIONS`, so it never adds a
/// CORS header to an actual (non-preflight) response, and can't accidentally
/// paper over that middleware's 403.
fn otlp_cors_layer() -> tower_http::cors::CorsLayer {
    use axum::http::{HeaderName, Method, header};
    use tower_http::cors::{AllowOrigin, CorsLayer};

    CorsLayer::new()
        .allow_methods([Method::POST, Method::OPTIONS])
        .allow_headers([
            header::AUTHORIZATION,
            header::CONTENT_TYPE,
            HeaderName::from_static("x-tenant-id"),
            HeaderName::from_static("x-dataset-id"),
        ])
        .allow_origin(AllowOrigin::predicate(|_origin, parts| {
            parts.method == Method::OPTIONS
        }))
        // tower_http would otherwise add `Vary: Origin` to every response
        // (preflight or not) since `allow_origin` varies with the request.
        // That's this layer's only other footprint on an actual response;
        // suppressing it keeps the "never touches an actual response"
        // guarantee (and its own test) literally true — `auth_middleware`
        // sets `Vary: Origin` itself, once, only when it also sets
        // `Access-Control-Allow-Origin`.
        .vary(Vec::<HeaderName>::new())
}

fn otlp_signal_router<H: Send + Sync + 'static>(
    path: &str,
    method_router: axum::routing::MethodRouter,
    authenticator: Arc<Authenticator>,
    state: OtlpHttpState<H>,
) -> Router {
    use axum::middleware;

    Router::new()
        .route(path, method_router)
        .layer(Extension(state))
        .layer(middleware::from_fn(move |req, next| {
            let auth = authenticator.clone();
            async move { auth_middleware(auth, req, next).await }
        }))
        .layer(middleware::from_fn(
            common::self_monitoring::http_metrics_middleware,
        ))
        .layer(middleware::from_fn(
            common::self_monitoring::http_trace_context_middleware,
        ))
}

/// Create a router for the OTLP/HTTP traces ingestion endpoint with authentication
///
/// Handles `POST /v1/traces` with protobuf (`application/x-protobuf`) or JSON
/// (`application/json`, protojson encoding with hex trace/span ids) request
/// bodies, matching the OTLP/HTTP specification. Per-tenant ingest rate
/// limits and storage quotas are enforced with HTTP 429; both are unlimited
/// unless configured.
pub fn traces_http_router(
    authenticator: Arc<Authenticator>,
    trace_handler: Arc<TraceHandler>,
    rate_limiter: Arc<common::ratelimit::TenantRateLimiter>,
    storage_quota: Arc<common::storage_usage::StorageUsageTracker>,
) -> Router {
    otlp_signal_router(
        common::endpoints::OTLP_HTTP_TRACES_PATH,
        post(handle_http_traces),
        authenticator,
        OtlpHttpState {
            handler: trace_handler,
            rate_limiter,
            storage_quota,
        },
    )
}

/// Create a router for the OTLP/HTTP logs ingestion endpoint with authentication
///
/// Handles `POST /v1/logs` with protobuf (`application/x-protobuf`) or JSON
/// (`application/json`, protojson encoding) request bodies, matching the
/// OTLP/HTTP specification. Per-tenant ingest rate limits and storage quotas
/// are enforced with HTTP 429; both are unlimited unless configured.
pub fn logs_http_router(
    authenticator: Arc<Authenticator>,
    log_handler: Arc<LogHandler>,
    rate_limiter: Arc<common::ratelimit::TenantRateLimiter>,
    storage_quota: Arc<common::storage_usage::StorageUsageTracker>,
) -> Router {
    otlp_signal_router(
        common::endpoints::OTLP_HTTP_LOGS_PATH,
        post(handle_http_logs),
        authenticator,
        OtlpHttpState {
            handler: log_handler,
            rate_limiter,
            storage_quota,
        },
    )
}

/// Create a router for the OTLP/HTTP metrics ingestion endpoint with authentication
///
/// Handles `POST /v1/metrics` with protobuf (`application/x-protobuf`) or
/// JSON (`application/json`, protojson encoding) request bodies, matching the
/// OTLP/HTTP specification. Per-tenant ingest rate limits and storage quotas
/// are enforced with HTTP 429; both are unlimited unless configured.
pub fn metrics_http_router(
    authenticator: Arc<Authenticator>,
    metrics_handler: Arc<MetricsHandler>,
    rate_limiter: Arc<common::ratelimit::TenantRateLimiter>,
    storage_quota: Arc<common::storage_usage::StorageUsageTracker>,
) -> Router {
    otlp_signal_router(
        common::endpoints::OTLP_HTTP_METRICS_PATH,
        post(handle_http_metrics),
        authenticator,
        OtlpHttpState {
            handler: metrics_handler,
            rate_limiter,
            storage_quota,
        },
    )
}

/// Create a router for the OTLP/HTTP profiles ingestion endpoint with authentication
///
/// Handles `POST /v1development/profiles` (the OTLP development endpoint for
/// the profiles signal) with protobuf or JSON request bodies, matching the
/// OTLP/HTTP specification like every other signal — including answering in
/// the request's own encoding (finding M4: this used to always answer with
/// `application/json`, breaking OTLP/HTTP's same-encoding rule for
/// protobuf requests). Per-tenant ingest rate limits and storage quotas are
/// enforced with HTTP 429; both are unlimited unless configured.
pub fn profiles_http_router(
    authenticator: Arc<Authenticator>,
    profile_handler: Arc<ProfileHandler>,
    rate_limiter: Arc<common::ratelimit::TenantRateLimiter>,
    storage_quota: Arc<common::storage_usage::StorageUsageTracker>,
) -> Router {
    otlp_signal_router(
        common::endpoints::OTLP_HTTP_PROFILES_PATH,
        post(handle_http_profiles),
        authenticator,
        OtlpHttpState {
            handler: profile_handler,
            rate_limiter,
            storage_quota,
        },
    )
}

/// Shared OTLP/HTTP export plumbing: enforce per-tenant rate limits and
/// storage quotas, decode the body by content type (protobuf or protojson),
/// dispatch to the per-signal handler (WAL durability + Flight forward), and
/// answer with the `Export*ServiceResponse` in the request's encoding —
/// exactly `{}` / an empty protobuf message when nothing was off-type
/// (existing clients see byte-identical responses), or a hand-built
/// protojson object / a `partial_success`-carrying protobuf message
/// otherwise. `type_snapshots` is `None` when the caller (a test, or a
/// route that never had the extension layered onto it) has none — the
/// off-type check then never fires, matching "no warning".
#[allow(clippy::too_many_arguments)]
async fn handle_otlp_http_export<Req, Resp, F, Fut>(
    signal: &'static str,
    rate_limiter: &common::ratelimit::TenantRateLimiter,
    storage_quota: &common::storage_usage::StorageUsageTracker,
    tenant_context: &common::auth::TenantContext,
    type_snapshots: Option<&Arc<common::schema::type_authority::TypeSnapshots>>,
    headers: &axum::http::HeaderMap,
    body: axum::body::Bytes,
    dispatch: F,
) -> axum::response::Response<axum::body::Body>
where
    Req: prost::Message
        + Default
        + serde::de::DeserializeOwned
        + crate::type_warning::OffTypeAttributes,
    Resp: crate::type_warning::WithOffTypeWarning,
    F: FnOnce(Req) -> Fut,
    Fut: std::future::Future<Output = Result<(), crate::handler::IngestError>>,
{
    // Per-tenant ingest rate limiting (HTTP 429 with the reason)
    if let Err(e) = rate_limiter.check_ingest(&tenant_context.tenant_id, body.len()) {
        return otlp_http_rate_limit_error(&e);
    }

    // Per-tenant storage quota: a tenant at or over max_storage_bytes
    // must free space (or get a raised quota) before ingesting more.
    if let Err(e) = storage_quota.check_ingest(&tenant_context.tenant_id) {
        return otlp_http_error(axum::http::StatusCode::TOO_MANY_REQUESTS, e.to_string());
    }

    let is_json = otlp_http_content_type_is_json(headers);

    let request = if is_json {
        match serde_json::from_slice::<Req>(&body) {
            Ok(request) => request,
            Err(e) => {
                return otlp_http_error(
                    axum::http::StatusCode::BAD_REQUEST,
                    format!("invalid OTLP/JSON {signal} payload: {e}"),
                );
            }
        }
    } else {
        match Req::decode(body.as_ref()) {
            Ok(request) => request,
            Err(e) => {
                return otlp_http_error(
                    axum::http::StatusCode::BAD_REQUEST,
                    format!("invalid OTLP/protobuf {signal} payload: {e}"),
                );
            }
        }
    };

    // Read-only off-type check against the writer's established canonical
    // types, computed before `request` is moved into `dispatch` and
    // surfaced via `partial_success` only if the export succeeds.
    let warning =
        crate::type_warning::off_type_warning(type_snapshots, tenant_context, signal, &request);

    match dispatch(request).await {
        Ok(()) => {
            let builder = axum::response::Response::builder().status(axum::http::StatusCode::OK);
            let response = if is_json {
                // Existing clients must see the exact same body as before
                // this feature existed: a literal `{}` when nothing was
                // off-type. `rejected_*` is the proto3 default (0) and is
                // omitted from protojson, so only `errorMessage` appears.
                let body = match &warning {
                    None => "{}".to_string(),
                    Some(message) => {
                        serde_json::json!({ "partialSuccess": { "errorMessage": message } })
                            .to_string()
                    }
                };
                builder
                    .header(axum::http::header::CONTENT_TYPE, "application/json")
                    .body(axum::body::Body::from(body))
            } else {
                let response_body = Resp::with_off_type_warning(warning);
                builder
                    .header(axum::http::header::CONTENT_TYPE, "application/x-protobuf")
                    .body(axum::body::Body::from(response_body.encode_to_vec()))
            };
            match response {
                Ok(response) => response,
                Err(e) => {
                    tracing::error!(error = %e, signal, "Failed to build OTLP/HTTP export response");
                    otlp_http_error(
                        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                        "failed to build export response".to_string(),
                    )
                }
            }
        }
        // Classify the failure (finding M3): a deterministic conversion
        // failure is 400 Bad Request (retrying the same bytes will fail
        // again), while a WAL/durability failure stays 503 Service
        // Unavailable so the client retries instead of dropping its copy.
        Err(crate::handler::IngestError::Invalid(e)) => {
            tracing::warn!(error = %e, signal, "Rejecting export via HTTP: invalid payload");
            otlp_http_error(
                axum::http::StatusCode::BAD_REQUEST,
                format!("invalid {signal} payload: {e:#}"),
            )
        }
        Err(crate::handler::IngestError::Unavailable(e)) => {
            tracing::error!(error = %e, signal, "Failed to durably accept export via HTTP");
            otlp_http_error(
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                format!("failed to durably accept {signal} export: {e:#}"),
            )
        }
    }
}

/// The read-only canonical-type snapshot cache, extracted as an axum
/// extension when the production HTTP app layers one on
/// ([`serve_otlp_http`]); `None` for any router built without that layer
/// (every test in this crate), so off-type warnings are simply never
/// computed there — no test needs to know this feature exists to compile.
type TypeSnapshotsExtension =
    Option<axum::Extension<Arc<common::schema::type_authority::TypeSnapshots>>>;

/// OTLP/HTTP traces export: decode by content type, hand off to the
/// trace handler (WAL durability + Flight forward), and answer with an
/// `ExportTraceServiceResponse` in the request's encoding.
#[tracing::instrument(
    skip_all,
    fields(
        signaldb.tenant.id = %tenant_context.tenant_id,
        signaldb.dataset.id = %tenant_context.dataset_id
    )
)]
async fn handle_http_traces(
    Extension(state): Extension<TracesHandlerState>,
    headers: axum::http::HeaderMap,
    crate::middleware::TenantContextExtractor(tenant_context): crate::middleware::TenantContextExtractor,
    type_snapshots: TypeSnapshotsExtension,
    body: axum::body::Bytes,
) -> axum::response::Response<axum::body::Body> {
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceResponse;

    handle_otlp_http_export::<_, ExportTraceServiceResponse, _, _>(
        "traces",
        &state.rate_limiter,
        &state.storage_quota,
        &tenant_context,
        type_snapshots.as_deref(),
        &headers,
        body,
        |request| {
            state
                .handler
                .handle_grpc_otlp_traces(&tenant_context, request)
        },
    )
    .await
}

/// OTLP/HTTP logs export: decode by content type, hand off to the
/// log handler (WAL durability + Flight forward), and answer with an
/// `ExportLogsServiceResponse` in the request's encoding.
#[tracing::instrument(
    skip_all,
    fields(
        signaldb.tenant.id = %tenant_context.tenant_id,
        signaldb.dataset.id = %tenant_context.dataset_id
    )
)]
async fn handle_http_logs(
    Extension(state): Extension<LogsHandlerState>,
    headers: axum::http::HeaderMap,
    crate::middleware::TenantContextExtractor(tenant_context): crate::middleware::TenantContextExtractor,
    type_snapshots: TypeSnapshotsExtension,
    body: axum::body::Bytes,
) -> axum::response::Response<axum::body::Body> {
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceResponse;

    handle_otlp_http_export::<_, ExportLogsServiceResponse, _, _>(
        "logs",
        &state.rate_limiter,
        &state.storage_quota,
        &tenant_context,
        type_snapshots.as_deref(),
        &headers,
        body,
        |request| {
            state
                .handler
                .handle_grpc_otlp_logs(&tenant_context, request)
        },
    )
    .await
}

/// OTLP/HTTP metrics export: decode by content type, hand off to the
/// metrics handler (WAL durability + Flight forward), and answer with an
/// `ExportMetricsServiceResponse` in the request's encoding.
#[tracing::instrument(
    skip_all,
    fields(
        signaldb.tenant.id = %tenant_context.tenant_id,
        signaldb.dataset.id = %tenant_context.dataset_id
    )
)]
async fn handle_http_metrics(
    Extension(state): Extension<MetricsHandlerState>,
    headers: axum::http::HeaderMap,
    crate::middleware::TenantContextExtractor(tenant_context): crate::middleware::TenantContextExtractor,
    type_snapshots: TypeSnapshotsExtension,
    body: axum::body::Bytes,
) -> axum::response::Response<axum::body::Body> {
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceResponse;

    handle_otlp_http_export::<_, ExportMetricsServiceResponse, _, _>(
        "metrics",
        &state.rate_limiter,
        &state.storage_quota,
        &tenant_context,
        type_snapshots.as_deref(),
        &headers,
        body,
        |request| {
            state
                .handler
                .handle_grpc_otlp_metrics(&tenant_context, request)
        },
    )
    .await
}

/// Whether an OTLP/HTTP request body is JSON-encoded.
///
/// OTLP/HTTP defaults to protobuf when no content type is present.
fn otlp_http_content_type_is_json(headers: &axum::http::HeaderMap) -> bool {
    headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/x-protobuf")
        .starts_with("application/json")
}

/// OTLP/HTTP profiles export: decode by content type, hand off to the
/// profile handler (WAL durability + Flight forward), and answer with an
/// `ExportProfilesServiceResponse` in the request's encoding — same shared
/// plumbing as traces/logs/metrics (finding M4: this used to hand-roll its
/// own request/response handling and always answered `application/json`
/// with an empty `{}` body, which is a protobuf-encoding response to a
/// protobuf-encoded request, violating the OTLP/HTTP same-encoding rule).
#[tracing::instrument(
    skip_all,
    fields(
        signaldb.tenant.id = %tenant_context.tenant_id,
        signaldb.dataset.id = %tenant_context.dataset_id
    )
)]
async fn handle_http_profiles(
    Extension(state): Extension<ProfilesHandlerState>,
    headers: axum::http::HeaderMap,
    crate::middleware::TenantContextExtractor(tenant_context): crate::middleware::TenantContextExtractor,
    type_snapshots: TypeSnapshotsExtension,
    body: axum::body::Bytes,
) -> axum::response::Response<axum::body::Body> {
    use opentelemetry_proto::tonic::collector::profiles::v1development::ExportProfilesServiceResponse;

    handle_otlp_http_export::<_, ExportProfilesServiceResponse, _, _>(
        "profiles",
        &state.rate_limiter,
        &state.storage_quota,
        &tenant_context,
        type_snapshots.as_deref(),
        &headers,
        body,
        |request| {
            state
                .handler
                .handle_grpc_otlp_profiles(&tenant_context, request)
        },
    )
    .await
}

fn otlp_http_error(
    status: axum::http::StatusCode,
    message: String,
) -> axum::response::Response<axum::body::Body> {
    axum::response::Response::builder()
        .status(status)
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(
            serde_json::json!({ "message": message }).to_string(),
        ))
        .expect("error response must build")
}

/// A `429` for an ingest rate-limit rejection: same body shape as
/// [`otlp_http_error`], plus the `Retry-After` / `X-RateLimit-Limit` /
/// `X-RateLimit-Burst` headers computed from the rejected bucket's actual
/// state (`common::ratelimit::retry_headers`, shared with the router so
/// every SignalDB 429 answers identically). Also records the
/// `signaldb_rate_limit_rejections_total{surface="otlp_http",kind}` counter.
fn otlp_http_rate_limit_error(
    err: &common::ratelimit::RateLimitExceeded,
) -> axum::response::Response<axum::body::Body> {
    common::self_monitoring::record_rate_limit_rejection("otlp_http", err.kind.as_str());
    let mut response = otlp_http_error(axum::http::StatusCode::TOO_MANY_REQUESTS, err.to_string());
    let headers = response.headers_mut();
    for (name, value) in common::ratelimit::retry_headers(err) {
        headers.insert(name, value);
    }
    response
}

/// Handler variant using Extension instead of State for simpler router composition
#[tracing::instrument(
    skip_all,
    fields(
        signaldb.tenant.id = %tenant_context.tenant_id,
        signaldb.dataset.id = %tenant_context.dataset_id
    )
)]
async fn handle_prometheus_write_with_ext(
    Extension(state): Extension<PrometheusHandlerState>,
    headers: axum::http::HeaderMap,
    crate::middleware::TenantContextExtractor(tenant_context): crate::middleware::TenantContextExtractor,
    body: axum::body::Bytes,
) -> Result<axum::http::StatusCode, crate::handler::prometheus_handler::PrometheusError> {
    state
        .handler
        .handle_remote_write(&tenant_context, body, &headers)
        .await?;

    Ok(axum::http::StatusCode::NO_CONTENT)
}

async fn health() -> &'static str {
    "ok"
}

/// Configuration for the HTTP acceptor server
pub struct HttpAcceptorConfig {
    pub addr: SocketAddr,
    pub flight_transport: Arc<InMemoryFlightTransport>,
    pub wal_manager: Arc<WalManager>,
    pub authenticator: Arc<Authenticator>,
    pub rate_limiter: Arc<common::ratelimit::TenantRateLimiter>,
    pub storage_usage: Arc<common::storage_usage::StorageUsageTracker>,
    pub processor_registry: Arc<common::processors::ProcessorRegistry>,
    /// Resend-dedup cache, shared with the gRPC server's handlers
    pub retry_dedup: Arc<handler::RetryDedup>,
    /// Per-record attribute guardrails, shared with the gRPC server's handlers
    pub attribute_limits: Arc<attribute_limits::TenantAttributeLimits>,
    /// Maximum decoded request body size, in bytes, for every OTLP/HTTP and
    /// Prometheus remote_write route. From `[acceptor].max_request_body_bytes`,
    /// shared with the gRPC side's `max_decoding_message_size`.
    pub max_request_body_bytes: usize,
    /// Read-only canonical-type snapshot cache, shared with the gRPC
    /// server's services.
    pub type_snapshots: Arc<common::schema::type_authority::TypeSnapshots>,
}

/// Apply the acceptor's OTLP/HTTP transport limits to a router: accept
/// gzip/zstd-encoded request bodies, then cap the decoded body size.
///
/// The OTel Collector's `otlphttp` exporter defaults to `compression:
/// gzip`, so without decompression support a default-configured collector
/// gets a 400 and drops the batch permanently (acceptor whole-crate review,
/// finding H1). `RequestDecompressionLayer` must sit *outside*
/// `DefaultBodyLimit` (added first here, so it is the inner layer): the
/// limit is enforced against the decompressed byte stream, not the wire
/// size, so a small compressed body cannot bypass it (zip-bomb guard,
/// finding H2). Everything downstream of these layers — including the
/// per-tenant rate limiter's `body.len()` ingest accounting in
/// `handle_otlp_http_export` — therefore sees decompressed bytes, which is
/// the deliberate choice: it matches the WAL/Iceberg bytes the tenant is
/// actually charged for, not the bytes that happened to cross the wire.
///
/// Exposed (not just inlined into [`serve_otlp_http`]) so integration tests
/// can exercise the exact same wiring production uses.
pub fn with_http_transport_limits(app: Router, max_request_body_bytes: usize) -> Router {
    app.layer(axum::extract::DefaultBodyLimit::max(max_request_body_bytes))
        .layer(tower_http::decompression::RequestDecompressionLayer::new())
}

pub async fn serve_otlp_http(
    config: HttpAcceptorConfig,
    init_tx: oneshot::Sender<()>,
    shutdown_rx: oneshot::Receiver<()>,
    stopped_tx: oneshot::Sender<()>,
) -> Result<(), anyhow::Error> {
    let listener = TcpListener::bind(config.addr).await?;
    serve_otlp_http_on(listener, config, init_tx, shutdown_rx, stopped_tx).await
}

/// Serve on a socket reserved before the monolith registered with discovery.
pub async fn serve_otlp_http_on(
    listener: TcpListener,
    config: HttpAcceptorConfig,
    init_tx: oneshot::Sender<()>,
    shutdown_rx: oneshot::Receiver<()>,
    stopped_tx: oneshot::Sender<()>,
) -> Result<(), anyhow::Error> {
    tracing::info!(signaldb.service.address = %config.addr, "Starting OTLP/HTTP acceptor");

    // Create Prometheus handler with shared resources
    let prometheus_handler = Arc::new(
        PrometheusHandler::new(config.flight_transport.clone(), config.wal_manager.clone())
            .with_body_limit(config.max_request_body_bytes)
            .with_retry_dedup(config.retry_dedup.clone())
            .with_rate_limiter(config.rate_limiter.clone())
            .with_storage_quota(config.storage_usage.clone()),
    );

    // Create profiles handler with shared resources
    let profile_handler = Arc::new(
        ProfileHandler::new(config.flight_transport.clone(), config.wal_manager.clone())
            .with_retry_dedup(config.retry_dedup.clone())
            .with_attribute_limits(config.attribute_limits.clone()),
    );

    // Create log handler with shared resources (same WAL + Flight path as gRPC)
    let log_handler = Arc::new(
        LogHandler::new(
            config.flight_transport.clone(),
            config.wal_manager.clone(),
            config.processor_registry.clone(),
        )
        .with_retry_dedup(config.retry_dedup.clone())
        .with_attribute_limits(config.attribute_limits.clone()),
    );

    // Create trace handler with shared resources (same WAL + Flight path as
    // gRPC), sharing `log_handler` so a `gen_ai.evaluation.result` span
    // event is written through the same log ingest path as an ordinary
    // OTLP log export.
    let trace_handler = Arc::new(
        TraceHandler::new(
            config.flight_transport.clone(),
            config.wal_manager.clone(),
            config.processor_registry.clone(),
        )
        .with_retry_dedup(config.retry_dedup.clone())
        .with_attribute_limits(config.attribute_limits.clone())
        .with_evaluation_logs(log_handler.clone()),
    );

    // Create metrics handler with shared resources (same WAL + Flight path as gRPC)
    let metrics_handler = Arc::new(
        MetricsHandler::new(
            config.flight_transport.clone(),
            config.wal_manager.clone(),
            config.processor_registry.clone(),
        )
        .with_retry_dedup(config.retry_dedup.clone())
        .with_attribute_limits(config.attribute_limits.clone()),
    );

    // Build combined router with health, traces, logs, metrics, Prometheus,
    // and profiles endpoints
    let app = acceptor_router()
        .merge(traces_http_router(
            config.authenticator.clone(),
            trace_handler,
            config.rate_limiter.clone(),
            config.storage_usage.clone(),
        ))
        .merge(logs_http_router(
            config.authenticator.clone(),
            log_handler,
            config.rate_limiter.clone(),
            config.storage_usage.clone(),
        ))
        .merge(metrics_http_router(
            config.authenticator.clone(),
            metrics_handler,
            config.rate_limiter.clone(),
            config.storage_usage.clone(),
        ))
        .merge(profiles_http_router(
            config.authenticator.clone(),
            profile_handler,
            config.rate_limiter.clone(),
            config.storage_usage.clone(),
        ))
        // Layered once here (not threaded through the router-builder
        // signatures): every OTLP/HTTP handler reads it as an optional
        // `Extension`, so a router built without this layer (every test in
        // this crate) simply never sees one.
        .layer(Extension(config.type_snapshots.clone()));

    // The OTLP decompressor rejects Content-Encoding: snappy before the
    // remote_write handler can decode its block-format protobuf.
    let remote_write = prometheus_router(config.authenticator.clone(), prometheus_handler).layer(
        axum::extract::DefaultBodyLimit::max(config.max_request_body_bytes),
    );
    let app = with_http_transport_limits(app, config.max_request_body_bytes).merge(remote_write);

    // Browser telemetry export is cross-origin (UI on the router, ingest on
    // the acceptor), so CORS is mounted outermost, unconditionally — it must
    // answer the preflight before auth runs. It only ever answers OPTIONS;
    // real per-key origin enforcement lives in the auth middleware.
    let app = app.layer(otlp_cors_layer());

    tracing::info!("OTLP traces endpoint enabled at POST /v1/traces");
    tracing::info!("OTLP logs endpoint enabled at POST /v1/logs");
    tracing::info!("OTLP metrics endpoint enabled at POST /v1/metrics");
    tracing::info!("Prometheus remote_write endpoint enabled at POST /api/v1/write");
    tracing::info!("OTLP profiles endpoint enabled at POST /v1development/profiles");

    // A dropped receiver means the CLI already gave up waiting on us — see
    // the matching comment in serve_otlp_grpc. Propagate, don't panic.
    init_tx.send(()).map_err(|_| {
        anyhow::anyhow!("Unable to send init signal for OTLP/HTTP: receiver dropped")
    })?;

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            shutdown_rx.await.ok();
            tracing::info!("Shutting down OTLP/HTTP acceptor");
        })
        .await?;

    stopped_tx
        .send(())
        .expect("Unable to send stopped signal for OTLP/HTTP");

    Ok(())
}

#[cfg(test)]
mod cors_tests {
    use super::otlp_cors_layer;
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode, header};
    use axum::routing::post;
    use axum::{Router, response::IntoResponse};
    use tower::ServiceExt;

    fn app_with_cors() -> Router {
        // A stand-in for the auth-gated /v1/traces route: it 401s without
        // credentials, exactly like the real endpoint, so the tests prove the
        // CORS layer answers the preflight *before* auth would reject it, and
        // never decorates an *actual* request's response itself (that's the
        // auth middleware's job — see `middleware::auth::origin_tests`).
        async fn guarded() -> impl IntoResponse {
            (StatusCode::UNAUTHORIZED, "missing auth")
        }
        Router::new()
            .route("/v1/traces", post(guarded))
            .layer(otlp_cors_layer())
    }

    fn preflight(origin: &str) -> Request<Body> {
        Request::builder()
            .method(Method::OPTIONS)
            .uri("/v1/traces")
            .header(header::ORIGIN, origin)
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
            .header(
                header::ACCESS_CONTROL_REQUEST_HEADERS,
                "authorization,x-tenant-id",
            )
            .body(Body::empty())
            .unwrap()
    }

    /// Preflight grants no authority by itself, so it's answered permissively
    /// for any origin — including one no API key will ever be restricted to
    /// — without ever reaching the auth-gated route.
    #[tokio::test]
    async fn preflight_is_answered_for_any_origin_without_reaching_auth() {
        for origin in ["http://ui.example:3000", "http://evil.example"] {
            let res = app_with_cors().oneshot(preflight(origin)).await.unwrap();
            assert_ne!(
                res.status(),
                StatusCode::UNAUTHORIZED,
                "preflight for {origin} must be answered by CORS, not forwarded to auth"
            );
            assert_eq!(
                res.headers()
                    .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                    .map(|v| v.to_str().unwrap().to_string()),
                Some(origin.to_string()),
                "preflight must mirror whatever origin it carries"
            );
        }
    }

    /// An actual (non-preflight) request gets no CORS decoration from this
    /// layer at all, allowed or not — `Access-Control-Allow-Origin` on the
    /// real response (or its absence on a rejection) is entirely the auth
    /// middleware's responsibility, so this layer can never accidentally
    /// paper over a per-key origin rejection.
    #[tokio::test]
    async fn actual_request_gets_no_cors_header_from_this_layer() {
        let request = Request::builder()
            .method(Method::POST)
            .uri("/v1/traces")
            .header(header::ORIGIN, "http://ui.example:3000")
            .body(Body::empty())
            .unwrap();
        let res = app_with_cors().oneshot(request).await.unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        assert!(
            res.headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .is_none(),
            "the outer CORS layer must never decorate an actual response"
        );
        assert!(
            res.headers().get(header::VARY).is_none(),
            "the outer CORS layer must not add its own Vary header either — \
             auth_middleware owns Vary: Origin entirely"
        );
    }
}

/// Finding M3: `handle_otlp_http_export` must classify `IngestError`
/// into the right HTTP status — Invalid to 400, Unavailable to 503 — not
/// flatten every handler failure into 503.
#[cfg(test)]
mod otlp_http_export_classification_tests {
    use std::sync::Arc;

    use super::handle_otlp_http_export;
    use crate::handler::IngestError;
    use common::config::AuthConfig;
    use common::ratelimit::TenantRateLimiter;
    use common::storage_usage::StorageUsageTracker;
    use opentelemetry_proto::tonic::collector::trace::v1::{
        ExportTraceServiceRequest, ExportTraceServiceResponse,
    };
    use prost::Message;

    fn test_tenant_context() -> common::auth::TenantContext {
        common::auth::TenantContext {
            tenant_id: "test-tenant".to_string(),
            dataset_id: "test-dataset".to_string(),
            tenant_slug: "test-tenant".to_string(),
            dataset_slug: "test-dataset".to_string(),
            api_key_name: Some("test-key".to_string()),
            api_key_scopes: None,
            api_key_dataset_ids: None,
            oauth_tenant_grants: None,
            api_key_allowed_origins: None,
            user_id: None,
            role: None,
            is_instance_admin: false,
            session_id: None,
            source: common::auth::TenantSource::Config,
        }
    }

    /// Runs `handle_otlp_http_export` for a trace export with default rate
    /// limits and quotas.
    async fn export<F, Fut>(
        type_snapshots: Option<&Arc<common::schema::type_authority::TypeSnapshots>>,
        headers: axum::http::HeaderMap,
        body: axum::body::Bytes,
        dispatch: F,
    ) -> axum::response::Response<axum::body::Body>
    where
        F: FnOnce(ExportTraceServiceRequest) -> Fut,
        Fut: std::future::Future<Output = Result<(), IngestError>>,
    {
        let rate_limiter = TenantRateLimiter::from_auth_config(&AuthConfig::default());
        let storage_quota = StorageUsageTracker::from_auth_config(&AuthConfig::default());
        handle_otlp_http_export::<ExportTraceServiceRequest, ExportTraceServiceResponse, _, _>(
            "traces",
            &rate_limiter,
            &storage_quota,
            &test_tenant_context(),
            type_snapshots,
            &headers,
            body,
            dispatch,
        )
        .await
    }

    fn default_request_body() -> axum::body::Bytes {
        axum::body::Bytes::from(ExportTraceServiceRequest::default().encode_to_vec())
    }

    #[tokio::test]
    async fn invalid_payload_maps_to_400() {
        let response = export(
            None,
            Default::default(),
            default_request_body(),
            |_req| async {
                Err(IngestError::Invalid(anyhow::anyhow!(
                    "OTLP to Arrow conversion failed"
                )))
            },
        )
        .await;

        assert_eq!(response.status(), axum::http::StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn unavailable_backend_maps_to_503() {
        let response = export(
            None,
            Default::default(),
            default_request_body(),
            |_req| async { Err(IngestError::Unavailable(anyhow::anyhow!("WAL unavailable"))) },
        )
        .await;

        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
    }

    /// A clean export answers exactly as before: `{}` for JSON (serializing
    /// the response struct would emit `{"partialSuccess":null}`) and an
    /// empty protobuf message.
    #[tokio::test]
    async fn clean_export_keeps_the_pre_feature_body_in_both_encodings() {
        let mut json_headers = axum::http::HeaderMap::new();
        json_headers.insert(
            axum::http::header::CONTENT_TYPE,
            "application/json".parse().unwrap(),
        );
        let response = export(
            None,
            json_headers,
            axum::body::Bytes::from("{}"),
            |_req| async { Ok(()) },
        )
        .await;
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(&bytes[..], b"{}");

        let response = export(
            None,
            Default::default(),
            default_request_body(),
            |_req| async { Ok(()) },
        )
        .await;
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(bytes.is_empty());
    }

    #[tokio::test]
    async fn off_type_json_export_answers_with_a_partial_success_warning() {
        use common::schema::logical::{AttributeLevel, LogicalFieldId};
        use common::schema::type_authority::{
            CanonicalType, Resolution, TypeSnapshots, TypeSource,
        };

        let tenant_context = test_tenant_context();
        let catalog = common::catalog::Catalog::new_in_memory().await.unwrap();
        catalog
            .establish_attribute_type(
                &tenant_context.tenant_id,
                &tenant_context.dataset_id,
                &LogicalFieldId {
                    source: "traces".to_string(),
                    level: Some(AttributeLevel::Record),
                    name: "http.status_code".to_string(),
                },
                Resolution {
                    canonical: CanonicalType::Int64,
                    source: TypeSource::Observed,
                    hint_schema_url: None,
                },
            )
            .await
            .unwrap();
        let snapshots = Arc::new(TypeSnapshots::new(
            catalog,
            std::time::Duration::from_secs(30),
        ));
        snapshots
            .refresh(
                &tenant_context.tenant_id,
                &tenant_context.dataset_id,
                "traces",
            )
            .await;

        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            axum::http::header::CONTENT_TYPE,
            "application/json".parse().unwrap(),
        );
        let body = serde_json::json!({"resourceSpans": [{"scopeSpans": [{"spans": [{
            "traceId": "0102030405060708090a0b0c0d0e0f10",
            "spanId": "0102030405060708",
            "name": "s",
            "attributes": [{"key": "http.status_code", "value": {"stringValue": "404"}}]
        }]}]}]});
        let response = export(
            Some(&snapshots),
            headers,
            axum::body::Bytes::from(body.to_string()),
            |_req| async { Ok(()) },
        )
        .await;

        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let message = json["partialSuccess"]["errorMessage"].as_str().unwrap();
        assert!(message.contains("http.status_code"), "{message}");
        assert!(json["partialSuccess"].get("rejectedSpans").is_none());
    }
}

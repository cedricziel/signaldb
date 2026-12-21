use acceptor::handler::WalManager;
use acceptor::handler::otlp_grpc::TraceHandler;
use acceptor::services::otlp_trace_service::TraceAcceptorService;
use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode},
    middleware,
};
use common::CatalogManager;
use common::auth::auth_middleware;
use common::catalog::Catalog;
use common::config::Configuration;
use common::flight::transport::{InMemoryFlightTransport, ServiceCapability};
use common::service_bootstrap::{ServiceBootstrap, ServiceType};
use common::wal::WalConfig;
use futures::TryStreamExt;
use object_store::ObjectStore;
use opentelemetry_proto::tonic::{
    collector::trace::v1::{ExportTraceServiceRequest, trace_service_server::TraceServiceServer},
    trace::v1::{ResourceSpans, ScopeSpans, Span, Status},
};
use querier::flight::QuerierFlightService;
use router::{RouterAppState, endpoints::tempo};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tests_integration::test_helpers::MinioTestContext;
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout};
use tonic::transport::Server;
use tower::ServiceExt;

/// Test services configuration
struct TestServices {
    pub object_store: Arc<dyn ObjectStore>,
    pub flight_transport: Arc<InMemoryFlightTransport>,
    pub acceptor_addr: std::net::SocketAddr,
    pub _writer_addr: std::net::SocketAddr,
    pub _querier_addr: std::net::SocketAddr,
    pub config: Configuration,
    pub _temp_dir: TempDir,
    pub _minio: Option<MinioTestContext>,
}

/// Set up complete test infrastructure with all services.
async fn setup_test_services() -> TestServices {
    let temp_dir = TempDir::new().unwrap();

    // Use filesystem storage for now due to iceberg-rust S3 URL bug
    // TODO: Switch back to MinIO once the URL construction issue is resolved
    let storage_path = temp_dir.path().join("storage");
    std::fs::create_dir_all(&storage_path).unwrap();
    let storage_dsn = format!("file://{}", storage_path.display());
    println!("✅ Using filesystem storage at: {storage_dsn}");

    // Create object store from filesystem DSN
    let object_store = common::storage::create_object_store_from_dsn(&storage_dsn)
        .expect("Failed to create object store from filesystem DSN");

    // Set up service discovery with shared SQLite database
    let catalog_db_path = temp_dir.path().join("catalog.db");
    let catalog_dsn = format!("sqlite://{}", catalog_db_path.display());

    let mut config = Configuration::default();
    config.discovery = Some(common::config::DiscoveryConfig {
        dsn: catalog_dsn.clone(),
        heartbeat_interval: Duration::from_secs(30),
        poll_interval: Duration::from_secs(60),
        ttl: Duration::from_secs(300),
    });

    // Configure Iceberg catalog to use SQLite
    config.schema = common::config::SchemaConfig {
        catalog_type: "sql".to_string(),
        catalog_uri: catalog_dsn,
        ..Default::default()
    };

    // Configure storage to use filesystem
    config.storage = common::config::StorageConfig {
        dsn: storage_dsn.clone(),
    };

    // Configure single-tenant authentication for test
    config.auth = common::config::AuthConfig {
        tenants: vec![common::config::TenantConfig {
            id: "test-tenant".to_string(),
            slug: "test-tenant".to_string(),
            name: "Test Tenant".to_string(),
            default_dataset: Some("test-dataset".to_string()),
            datasets: vec![common::config::DatasetConfig {
                id: "test-dataset".to_string(),
                slug: "test-dataset".to_string(),
                is_default: true,
                storage: None,
            }],
            api_keys: vec![common::config::ApiKeyConfig {
                key: "test-key-123".to_string(),
                name: Some("test-key".to_string()),
            }],
            schema_config: None,
            limits: None,
        }],
        admin_api_key: None,
        internal_service_key: None,
        oidc: None,
        default_limits: Default::default(),
        storage_usage_refresh_interval: std::time::Duration::from_secs(60),
        dataset_restriction_rollout_complete: false,
    };

    let wal_config = WalConfig {
        wal_dir: PathBuf::from(temp_dir.path()),
        max_segment_size: 1024 * 1024,
        max_buffer_entries: 1,
        flush_interval_secs: 1,
        tenant_id: "test-tenant".to_string(),
        dataset_id: "test-dataset".to_string(),
        retention_secs: 3600,
        cleanup_interval_secs: 300,
        compaction_threshold: 0.5,
    };

    // Create flight transport for service communication
    let acceptor_bootstrap = ServiceBootstrap::new(
        config.clone(),
        ServiceType::Acceptor,
        "127.0.0.1:50058".to_string(),
    )
    .await
    .unwrap();
    let flight_transport = Arc::new(InMemoryFlightTransport::new(acceptor_bootstrap));

    // Start writer Flight service
    let writer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let writer_addr = writer_listener.local_addr().unwrap();
    drop(writer_listener);

    let writer_wal = Arc::new(common::wal::manager::WalManager::uniform(
        tests_integration::test_helpers::writer_wal_config(&wal_config),
    ));

    // Query IR needs the canonical attribute types committed by the writer.
    let catalog = Catalog::new(&config.schema.catalog_uri).await.unwrap();
    catalog.sync_config_tenants(&config.auth).await.unwrap();
    let (catalog_manager, catalog) =
        tests_integration::test_support::catalog_manager_with_tenant_source(
            config.clone(),
            catalog,
        )
        .await
        .expect("catalog manager with tenant source");
    let writer_service =
        tests_integration::test_support::writer_service_with_type_authority_and_catalog(
            catalog_manager.clone(),
            writer_wal.clone(),
            &common::config::WriterConfig::default(),
            catalog,
        );

    // Start background WAL processing
    let _writer_bg_handle = writer_service.start_background_processing();

    let writer_server = Server::builder()
        .add_service(common::flight::flight_service_server(writer_service))
        .serve(writer_addr);
    tokio::spawn(writer_server);

    // Create writer bootstrap for proper service registration
    let writer_bootstrap =
        ServiceBootstrap::new(config.clone(), ServiceType::Writer, writer_addr.to_string())
            .await
            .unwrap();
    let _writer_id = writer_bootstrap.service_id();

    // Pre-create Iceberg namespace so the querier's Mirror cache includes it.
    // The Mirror (in datafusion_iceberg) caches namespaces at construction time
    // and schema_exists() only checks the cache. Without this, the querier
    // cannot resolve "test-tenant.test-dataset" because the namespace doesn't
    // exist until the writer processes data (which happens after querier init).
    {
        use iceberg_rust::catalog::namespace::Namespace;

        let iceberg_catalog = catalog_manager.catalog();
        let namespace =
            Namespace::try_new(&["test-tenant".to_string(), "test-dataset".to_string()]).unwrap();
        iceberg_catalog
            .create_namespace(&namespace, None)
            .await
            .expect("Failed to pre-create Iceberg namespace");
        println!("Pre-created Iceberg namespace: test-tenant.test-dataset");
    }

    // Start querier service with per-tenant catalog registration
    let querier_service = QuerierFlightService::new_with_catalog_manager(
        flight_transport.clone(),
        catalog_manager,
        common::config::QuerierConfig::default(),
    )
    .await
    .map_err(|e| anyhow::anyhow!("Failed to create querier service: {}", e))
    .unwrap();
    let querier_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let querier_addr = querier_listener.local_addr().unwrap();
    drop(querier_listener);

    let querier_server = Server::builder()
        .add_service(common::flight::flight_service_server(querier_service))
        .serve(querier_addr);
    tokio::spawn(querier_server);

    let querier_bootstrap = ServiceBootstrap::new(
        config.clone(),
        ServiceType::Querier,
        querier_addr.to_string(),
    )
    .await
    .unwrap();
    let _querier_id = querier_bootstrap.service_id();

    // Start acceptor with WalManager
    let wal_manager = Arc::new(WalManager::new(
        wal_config.clone(), // traces config
        wal_config.clone(), // logs config
        wal_config.clone(), // metrics config
        wal_config.clone(), // profiles config
    ));
    let processor_catalog = Arc::new(
        Catalog::new(config.discovery.as_ref().unwrap().dsn.as_str())
            .await
            .expect("catalog"),
    );
    let processor_registry = Arc::new(common::processors::ProcessorRegistry::new(
        processor_catalog,
        &common::config::ProcessorsConfig::default(),
    ));
    let trace_handler = TraceHandler::new(
        flight_transport.clone(),
        wal_manager.clone(),
        processor_registry,
    );
    let acceptor_service = TraceAcceptorService::new(trace_handler);
    let acceptor_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let acceptor_addr = acceptor_listener.local_addr().unwrap();
    drop(acceptor_listener);

    // Add test interceptor to inject TenantContext (since tests don't use real auth)
    let acceptor_service_with_auth =
        TraceServiceServer::with_interceptor(acceptor_service, |mut req: tonic::Request<()>| {
            // Add test TenantContext to request extensions
            req.extensions_mut().insert(common::auth::TenantContext {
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
            });
            Ok(req)
        });

    let acceptor_server = Server::builder()
        .add_service(acceptor_service_with_auth)
        .serve(acceptor_addr);
    tokio::spawn(acceptor_server);

    // Wait for service registration
    let mut attempts = 0;
    loop {
        attempts += 1;

        let query_services = flight_transport
            .discover_services_by_capability(ServiceCapability::QueryExecution)
            .await;
        let storage_services = flight_transport
            .discover_services_by_capability(ServiceCapability::Storage)
            .await;
        let ingestion_services = flight_transport
            .discover_services_by_capability(ServiceCapability::TraceIngestion)
            .await;

        if !query_services.is_empty()
            && !storage_services.is_empty()
            && !ingestion_services.is_empty()
        {
            println!("✅ All services registered after {attempts} attempts");
            break;
        }

        if attempts > 50 {
            panic!("Services failed to register after {attempts} attempts");
        }

        sleep(Duration::from_millis(100)).await;
    }

    TestServices {
        object_store,
        flight_transport,
        acceptor_addr,
        _writer_addr: writer_addr,
        _querier_addr: querier_addr,
        config,
        _temp_dir: temp_dir,
        _minio: None, // Using filesystem storage instead
    }
}

/// Create router state connected to the test services
async fn create_router_state(services: &TestServices) -> RouterAppState {
    let catalog_dsn = services.config.discovery.as_ref().unwrap().dsn.clone();
    let catalog = Catalog::new(&catalog_dsn).await.unwrap();

    // Uses the same flight transport as the test services.
    RouterAppState::new_with_flight_transport(
        catalog,
        services.config.clone(),
        (*services.flight_transport).clone(),
    )
}

/// Send a test trace via OTLP
async fn send_test_trace(services: &TestServices, trace_name: &str) -> String {
    let trace_id = vec![0x42; 16];
    let span_id = vec![0x24; 8];

    let trace_request = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: None,
            scope_spans: vec![ScopeSpans {
                scope: None,
                spans: vec![Span {
                    trace_id: trace_id.clone(),
                    span_id: span_id.clone(),
                    parent_span_id: vec![],
                    name: trace_name.to_string(),
                    kind: 1, // Server
                    start_time_unix_nano: 1_000_000_000,
                    end_time_unix_nano: 2_000_000_000,
                    attributes: vec![],
                    dropped_attributes_count: 0,
                    events: vec![],
                    dropped_events_count: 0,
                    links: vec![],
                    dropped_links_count: 0,
                    status: Some(Status {
                        code: 1, // Ok
                        message: "".to_string(),
                    }),
                    trace_state: String::new(),
                    flags: 0,
                }],
                schema_url: "".to_string(),
            }],
            schema_url: "".to_string(),
        }],
    };

    // Send trace
    let endpoint = format!("http://{}", services.acceptor_addr);
    let mut otlp_client = opentelemetry_proto::tonic::collector::trace::v1::trace_service_client::TraceServiceClient::connect(endpoint)
        .await
        .unwrap();

    let _response = timeout(Duration::from_secs(5), otlp_client.export(trace_request))
        .await
        .expect("OTLP export timed out")
        .expect("OTLP export failed");

    // Return trace ID as hex string
    hex::encode(&trace_id)
}

/// Force the writer to commit ingested data, then confirm it landed.
///
/// `do_put` acks after WAL flush and commits asynchronously, so a force-commit
/// is the deterministic read-your-writes barrier (no sleeping on the background
/// loop).
async fn wait_for_data_persistence(services: &TestServices) {
    common::testing::flush_storage_writers(&services.flight_transport, "test-tenant", None)
        .await
        .expect("flush writer");

    let objects: Vec<_> = services
        .object_store
        .list(None)
        .try_collect()
        .await
        .unwrap();

    println!("✅ Found {} objects in object store:", objects.len());
    for obj in &objects {
        println!("  📁 Object: {}", obj.location);
    }
}

/// Test that the tempo router can be created and echo endpoint works
#[tokio::test]
async fn test_tempo_echo_endpoint() {
    // Simple test that doesn't require services
    let catalog = common::catalog::Catalog::new("sqlite::memory:")
        .await
        .unwrap();
    let config = Configuration::default();
    let state = RouterAppState::new(catalog, config);

    let app: Router = tempo::router().with_state(state);

    let request = Request::builder()
        .uri("/api/echo")
        .body(Body::empty())
        .unwrap();

    let response = app.oneshot(request).await.unwrap();

    assert_eq!(response.status(), StatusCode::OK);

    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body_str = std::str::from_utf8(&body).unwrap();
    assert_eq!(body_str, "echo");
}

/// Test complete end-to-end trace querying via Tempo API
#[tokio::test]
async fn test_tempo_endpoints_end_to_end() {
    // Enable debug logging
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .try_init();

    println!("🚀 Starting end-to-end Tempo API test...");

    // Set up all test services
    let services = setup_test_services().await;
    println!("✅ Test services started and registered");

    // Create router state connected to services
    let router_state = create_router_state(&services).await;

    let authenticator = router_state.authenticator().clone();
    let app: Router = tempo::router()
        .with_state(router_state)
        .layer(middleware::from_fn(move |req, next| {
            auth_middleware(authenticator.clone(), req, next)
        }));
    println!("✅ Router state created");

    // Send test trace via OTLP
    let trace_id = send_test_trace(&services, "tempo-test-span").await;
    println!("✅ Test trace sent: {trace_id}");

    // Wait for processing and persistence
    wait_for_data_persistence(&services).await;

    // Add debugging to check if table exists in catalog
    println!("🔍 Checking if traces table exists in Iceberg catalog...");

    // Test trace query endpoint
    println!("🔍 Testing trace query endpoint...");
    let request = Request::builder()
        .uri(format!("/api/traces/{trace_id}"))
        .header("Authorization", "Bearer test-key-123")
        .header("X-Tenant-ID", "test-tenant")
        .body(Body::empty())
        .unwrap();

    let response = app.oneshot(request).await.unwrap();

    // We should only accept 200 OK - the test should verify actual data retrieval
    let status = response.status();
    println!("Trace query response status: {status}");

    if status != StatusCode::OK {
        // Log the error for debugging
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let error_msg = std::str::from_utf8(&body).unwrap_or("Non-UTF8 error");
        println!("❌ Error response: {status}");
        println!("❌ Error body: {error_msg}");
        panic!("Failed to retrieve trace. Expected 200 OK, got: {status}");
    }

    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let trace: tempo_api::Trace = serde_json::from_slice(&body).expect("Should be valid JSON");

    assert_eq!(trace.trace_id, trace_id);
    assert!(!trace.span_sets.is_empty(), "Trace should have spans");
    assert!(trace.duration_ms > 0, "Trace should have non-zero duration");
    println!(
        "✅ Successfully retrieved trace via Tempo API with {} span sets",
        trace.span_sets.len()
    );

    println!("🎯 End-to-end Tempo API test completed successfully!");
}

/// Tempo's `start`/`end` are unix seconds. A client that sends milliseconds
/// used to overflow the seconds->nanos conversion into an `i64::MAX`
/// sentinel, which matched nothing: the caller got a plausible-looking "trace
/// not found" for a trace that exists. It must be an explicit 400 instead,
/// while the same window in seconds still resolves the trace.
#[tokio::test]
async fn test_trace_lookup_rejects_millisecond_time_bounds() {
    let services = setup_test_services().await;
    let router_state = create_router_state(&services).await;

    let authenticator = router_state.authenticator().clone();
    let app: Router = tempo::router()
        .with_state(router_state)
        .layer(middleware::from_fn(move |req, next| {
            auth_middleware(authenticator.clone(), req, next)
        }));

    let trace_id = send_test_trace(&services, "millisecond-bounds-span").await;
    wait_for_data_persistence(&services).await;

    let request = |uri: String| {
        Request::builder()
            .uri(uri)
            .header("Authorization", "Bearer test-key-123")
            .header("X-Tenant-ID", "test-tenant")
            .body(Body::empty())
            .unwrap()
    };

    // Sanity check: a seconds-valued window resolves the trace, so a
    // failure below is about the unit and not about the fixture.
    let seconds_response = app
        .clone()
        .oneshot(request(format!(
            "/api/traces/{trace_id}?start=0&end=4102444800"
        )))
        .await
        .unwrap();
    assert_eq!(
        seconds_response.status(),
        StatusCode::OK,
        "seconds-valued bounds must resolve the trace"
    );

    // The same instant expressed in milliseconds is not a representable
    // unix-second timestamp and must be rejected, not silently emptied.
    let millis_response = app
        .oneshot(request(format!(
            "/api/traces/{trace_id}?start=0&end=4102444800000"
        )))
        .await
        .unwrap();
    // Status only: this handler returns `Result<Json<_>, StatusCode>`, so
    // every error response is bodyless and the querier's "expected seconds"
    // message reaches the server log but not the client. Surfacing these
    // messages to callers is tracked separately.
    assert_eq!(
        millis_response.status(),
        StatusCode::BAD_REQUEST,
        "millisecond-valued `end` must be a 400, not a silent not-found"
    );
}

/// Test search endpoint with proper service setup
#[tokio::test]
async fn test_tempo_search_endpoint() {
    println!("🚀 Testing Tempo search endpoint...");

    let services = setup_test_services().await;
    let router_state = create_router_state(&services).await;

    let authenticator = router_state.authenticator().clone();
    let app: Router = tempo::router()
        .with_state(router_state)
        .layer(axum::middleware::from_fn(move |req, next| {
            common::auth::auth_middleware(authenticator.clone(), req, next)
        }));

    // Send test trace first
    let _trace_id = send_test_trace(&services, "search-test-span").await;
    wait_for_data_persistence(&services).await;

    // Test search endpoint
    let request = Request::builder()
        .uri("/api/search")
        .header("Authorization", "Bearer test-key-123")
        .header("X-Tenant-ID", "test-tenant")
        .body(Body::empty())
        .unwrap();

    let response = app.clone().oneshot(request).await.unwrap();

    // setup_test_services() only returns once the querier, writer, and
    // acceptor are all registered with the service registry, so a search
    // against real, persisted data must succeed outright. Tolerating a 500
    // or 503 here previously let a completely broken search endpoint pass
    // this test.
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        status,
        StatusCode::OK,
        "search endpoint must succeed with a registered querier and persisted data, got {status}: {}",
        std::str::from_utf8(&body).unwrap_or("<non-utf8 body>")
    );
    let search_result: tempo_api::SearchResult =
        serde_json::from_slice(&body).expect("search response should be valid JSON");

    // We sent one trace for this tenant/dataset before querying; the search
    // must actually find it, not just return an empty-but-well-formed body.
    assert!(
        !search_result.traces.is_empty(),
        "search should return the trace sent for this tenant, got 0 traces"
    );
    println!(
        "Search result: {} traces, {} metrics",
        search_result.traces.len(),
        search_result.metrics.len()
    );
    println!("✅ Search endpoint returned valid results");

    // Tag values: real data-backed for every tag now (#1073) — an
    // attribute never observed in the window answers 200 with an empty
    // list, never 501.
    let request = Request::builder()
        .uri("/api/search/tag/service.name/values")
        .header("Authorization", "Bearer test-key-123")
        .header("X-Tenant-ID", "test-tenant")
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "service.name tag values must be served from data"
    );
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let values: tempo_api::TagValuesResponse =
        serde_json::from_slice(&body).expect("tag values should be valid JSON");
    println!("service.name values: {:?}", values.tag_values);

    let request = Request::builder()
        .uri("/api/search/tag/http.method/values")
        .header("Authorization", "Bearer test-key-123")
        .header("X-Tenant-ID", "test-tenant")
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "an attribute never observed in the window is a 200 with an empty list, not 501"
    );
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let values: tempo_api::TagValuesResponse =
        serde_json::from_slice(&body).expect("tag values should be valid JSON");
    assert!(
        values.tag_values.is_empty(),
        "the test trace never set http.method, so its values must be empty: {:?}",
        values.tag_values
    );

    println!("✅ Tempo search endpoint test completed");
}

/// Test the tag search endpoints, backed by the querier's real tag
/// discovery (#1073) — no more hardcoded three-name stub.
#[tokio::test]
async fn test_tempo_tag_endpoints() {
    println!("🚀 Testing Tempo tag endpoints...");

    let services = setup_test_services().await;
    let router_state = create_router_state(&services).await;

    let authenticator = router_state.authenticator().clone();
    let app: Router = tempo::router()
        .with_state(router_state)
        .layer(middleware::from_fn(move |req, next| {
            auth_middleware(authenticator.clone(), req, next)
        }));

    send_test_trace(&services, "tag-endpoints-test-span").await;
    wait_for_data_persistence(&services).await;

    // Test tags endpoint. `send_test_trace` stamps its span at
    // start_time_unix_nano=1e9 (1970-01-01T00:00:01Z) — outside the
    // endpoint's default 1-hour-before-now lookback — so a wide explicit
    // window is required to observe it, not just the fixed intrinsics.
    let request = Request::builder()
        .uri("/api/search/tags?start=0&end=4102444800")
        .header("Authorization", "Bearer test-key-123")
        .header("X-Tenant-ID", "test-tenant")
        .body(Body::empty())
        .unwrap();

    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let tag_response: tempo_api::TagSearchResponse =
        serde_json::from_slice(&body).expect("Should be valid JSON");
    // The searchable tags: service.name (resource, observed on the
    // ingested span), plus the fixed intrinsics. Never fabricated, never
    // an empty stub.
    assert!(
        tag_response.tag_names.contains(&"service.name".to_string()),
        "tags must include service.name (got {:?})",
        tag_response.tag_names
    );
    for intrinsic in [
        "name",
        "status",
        "kind",
        "duration",
        "rootServiceName",
        "rootName",
    ] {
        assert!(
            tag_response.tag_names.contains(&intrinsic.to_string()),
            "tags must include the intrinsic '{intrinsic}' (got {:?})",
            tag_response.tag_names
        );
    }

    println!("✅ Tag endpoints test completed");
}

/// Custom resource and span attributes must be discoverable through the
/// Tempo tag endpoints — v1 and v2 names, and values for both — mirroring
/// the acceptance scenario in the `trace-attribute-discovery` spec (#1073).
#[tokio::test]
async fn test_tag_discovery_reflects_custom_attributes() {
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
    use opentelemetry_proto::tonic::resource::v1::Resource;

    println!("🚀 Testing tag discovery over custom attributes...");

    let services = setup_test_services().await;
    let router_state = create_router_state(&services).await;

    let authenticator = router_state.authenticator().clone();
    let app: Router = tempo::router()
        .with_state(router_state)
        .layer(middleware::from_fn(move |req, next| {
            auth_middleware(authenticator.clone(), req, next)
        }));

    let trace_id_bytes = vec![0xAB; 16];
    let span_id = vec![0xCD; 8];

    let trace_request = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![KeyValue {
                    key_strindex: 0,
                    key: "deployment.environment.name".to_string(),
                    value: Some(AnyValue {
                        value: Some(Value::StringValue("production".to_string())),
                    }),
                }],
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_spans: vec![ScopeSpans {
                scope: None,
                spans: vec![Span {
                    trace_id: trace_id_bytes.clone(),
                    span_id: span_id.clone(),
                    parent_span_id: vec![],
                    name: "tag-discovery-span".to_string(),
                    kind: 1, // Server
                    start_time_unix_nano: 1_000_000_000,
                    end_time_unix_nano: 2_000_000_000,
                    attributes: vec![
                        KeyValue {
                            key_strindex: 0,
                            key: "http.route".to_string(),
                            value: Some(AnyValue {
                                value: Some(Value::StringValue("/api/orders".to_string())),
                            }),
                        },
                        KeyValue {
                            key_strindex: 0,
                            key: "http:route".to_string(),
                            value: Some(AnyValue {
                                value: Some(Value::StringValue("/api/items".to_string())),
                            }),
                        },
                    ],
                    dropped_attributes_count: 0,
                    events: vec![],
                    dropped_events_count: 0,
                    links: vec![],
                    dropped_links_count: 0,
                    status: Some(Status {
                        code: 1, // Ok
                        message: "".to_string(),
                    }),
                    trace_state: String::new(),
                    flags: 0,
                }],
                schema_url: "".to_string(),
            }],
            schema_url: "".to_string(),
        }],
    };

    let endpoint = format!("http://{}", services.acceptor_addr);
    let mut otlp_client =
        opentelemetry_proto::tonic::collector::trace::v1::trace_service_client::TraceServiceClient::connect(endpoint)
            .await
            .unwrap();
    let _response = timeout(Duration::from_secs(5), otlp_client.export(trace_request))
        .await
        .expect("OTLP export timed out")
        .expect("OTLP export failed");

    wait_for_data_persistence(&services).await;

    let get = |uri: String| {
        Request::builder()
            .uri(uri)
            .header("Authorization", "Bearer test-key-123")
            .header("X-Tenant-ID", "test-tenant")
            .body(Body::empty())
            .unwrap()
    };
    // v1 tag names include both custom keys alongside the intrinsics.
    let response = app
        .clone()
        .oneshot(get("/api/search/tags?start=0&end=4102444800".to_string()))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let tags: tempo_api::TagSearchResponse =
        serde_json::from_slice(&body).expect("valid tag search response");
    assert!(
        tags.tag_names
            .contains(&"deployment.environment.name".to_string()),
        "v1 tags must include the resource attribute, got {:?}",
        tags.tag_names
    );

    // v2 places them under their respective scopes.
    let response = app
        .clone()
        .oneshot(get(
            "/api/v2/search/tags?scope=resource&start=0&end=4102444800".to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let scoped: tempo_api::v2::TagSearchResponse =
        serde_json::from_slice(&body).expect("valid v2 tag search response");
    let resource_scope = scoped
        .scopes
        .iter()
        .find(|s| s.scope == "resource")
        .expect("a resource scope entry");
    assert!(
        resource_scope
            .tags
            .contains(&"deployment.environment.name".to_string()),
        "v2 resource scope must include the resource attribute, got {:?}",
        resource_scope.tags
    );

    let response = app
        .clone()
        .oneshot(get(
            "/api/v2/search/tags?scope=span&start=0&end=4102444800".to_string()
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let scoped: tempo_api::v2::TagSearchResponse =
        serde_json::from_slice(&body).expect("valid v2 tag search response");
    let span_scope = scoped
        .scopes
        .iter()
        .find(|s| s.scope == "span")
        .expect("a span scope entry");

    for (key, expected) in [("http.route", "/api/orders"), ("http:route", "/api/items")] {
        assert!(tags.tag_names.iter().any(|name| name == key));
        assert!(span_scope.tags.iter().any(|name| name == key));
        // Values: v1 for the unscoped name, v2 for the scoped name.
        let response = app
            .clone()
            .oneshot(get(format!(
                "/api/search/tag/{key}/values?start=0&end=4102444800"
            )))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let values: tempo_api::TagValuesResponse =
            serde_json::from_slice(&body).expect("valid tag values response");
        assert_eq!(values.tag_values, vec![expected.to_string()]);

        let response = app
            .clone()
            .oneshot(get(format!(
                "/api/v2/search/tag/span.{key}/values?start=0&end=4102444800"
            )))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let scoped_values: tempo_api::v2::TagValuesResponse =
            serde_json::from_slice(&body).expect("valid v2 tag values response");
        assert_eq!(scoped_values.tag_values.len(), 1);
        assert_eq!(scoped_values.tag_values[0].tag, format!("span.{key}"));
        assert_eq!(scoped_values.tag_values[0].value, expected);
    }

    // An unknown/unobserved attribute is an empty list, never an error.
    let response = app
        .clone()
        .oneshot(get(
            "/api/search/tag/no.such.attribute/values?start=0&end=4102444800".to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let values: tempo_api::TagValuesResponse =
        serde_json::from_slice(&body).expect("valid tag values response");
    assert!(values.tag_values.is_empty());

    // Intrinsic enums stay static regardless of data.
    let response = app
        .oneshot(get("/api/search/tag/status/values".to_string()))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let values: tempo_api::TagValuesResponse =
        serde_json::from_slice(&body).expect("valid tag values response");
    assert_eq!(
        values.tag_values,
        vec!["ok".to_string(), "error".to_string(), "unset".to_string()]
    );

    println!("✅ Tag discovery over custom attributes test completed");
}

/// The fixture starts at second 1 and lasts one second.
#[tokio::test]
async fn test_tempo_metrics_endpoints() {
    let services = setup_test_services().await;
    let router_state = create_router_state(&services).await;

    let authenticator = router_state.authenticator().clone();
    let app: Router = tempo::router()
        .with_state(router_state)
        .layer(middleware::from_fn(move |req, next| {
            auth_middleware(authenticator.clone(), req, next)
        }));

    send_test_trace(&services, "metrics-span").await;
    wait_for_data_persistence(&services).await;

    for (path, function, expected) in [
        (
            "query",
            "count_over_time()",
            serde_json::json!({"labels": [], "value": 1.0}),
        ),
        (
            "query",
            "rate()",
            serde_json::json!({"labels": [], "value": 0.1}),
        ),
        (
            "query_range",
            "rate()",
            serde_json::json!({"labels": [], "samples": [{"timestampMs": "1000", "value": 2.0}]}),
        ),
        (
            "query_range",
            "count_over_time()",
            serde_json::json!({"labels": [], "samples": [{"timestampMs": "1000", "value": 1.0}]}),
        ),
        (
            "query",
            "quantile_over_time(duration,0.9)",
            serde_json::json!({"labels": [], "value": 1.0}),
        ),
    ] {
        let request = Request::builder()
            .uri(format!("/api/metrics/{path}?start=0&end=10&step=500ms&q=%7Bname%3D%22metrics-span%22%7D%7C{function}"))
            .header("Authorization", "Bearer test-key-123")
            .header("X-Tenant-ID", "test-tenant")
            .body(Body::empty()).unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(
            status,
            StatusCode::OK,
            "{function}: {}",
            String::from_utf8_lossy(&body)
        );
        let result: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            result["series"],
            serde_json::json!([expected]),
            "{function}"
        );
    }
}

/// Test V2 trace endpoint
#[tokio::test]
async fn test_tempo_v2_trace_endpoint() {
    println!("🚀 Testing Tempo V2 trace endpoint...");

    let catalog = common::catalog::Catalog::new("sqlite::memory:")
        .await
        .unwrap();
    let mut config = Configuration::default();
    config.auth = common::config::AuthConfig {
        tenants: vec![common::config::TenantConfig {
            id: "test-tenant".to_string(),
            slug: "test-tenant".to_string(),
            name: "Test Tenant".to_string(),
            default_dataset: Some("test-dataset".to_string()),
            datasets: vec![common::config::DatasetConfig {
                id: "test-dataset".to_string(),
                slug: "test-dataset".to_string(),
                is_default: true,
                storage: None,
            }],
            api_keys: vec![common::config::ApiKeyConfig {
                key: "test-key-123".to_string(),
                name: Some("test-key".to_string()),
            }],
            schema_config: None,
            limits: None,
        }],
        admin_api_key: None,
        internal_service_key: None,
        oidc: None,
        default_limits: Default::default(),
        storage_usage_refresh_interval: std::time::Duration::from_secs(60),
        dataset_restriction_rollout_complete: false,
    };
    let state = RouterAppState::new(catalog, config);

    let authenticator = state.authenticator().clone();
    let app: Router = tempo::router()
        .with_state(state)
        .layer(axum::middleware::from_fn(move |req, next| {
            common::auth::auth_middleware(authenticator.clone(), req, next)
        }));

    // Test V2 trace endpoint (should work same as V1 for now)
    let request = Request::builder()
        .uri("/api/v2/traces/42424242424242424242424242424242")
        .header("Authorization", "Bearer test-key-123")
        .header("X-Tenant-ID", "test-tenant")
        .body(Body::empty())
        .unwrap();

    let response = app.oneshot(request).await.unwrap();

    // No querier is registered with the service registry, so the v2 trace
    // endpoint must report that dependency as unavailable, not succeed or
    // fail with an internal error.
    assert_eq!(
        response.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "v2 trace endpoint must return 503 when no querier is registered"
    );

    println!("✅ V2 trace endpoint test completed");
}

/// Setup test services with multi-tenant configuration
async fn setup_multi_tenant_test_services() -> TestServices {
    let temp_dir = TempDir::new().unwrap();

    // Use filesystem storage
    let storage_path = temp_dir.path().join("storage");
    std::fs::create_dir_all(&storage_path).unwrap();
    let storage_dsn = format!("file://{}", storage_path.display());
    println!("✅ Using filesystem storage at: {storage_dsn}");

    // Create object store from filesystem DSN
    let object_store = common::storage::create_object_store_from_dsn(&storage_dsn)
        .expect("Failed to create object store from filesystem DSN");

    // Set up service discovery with shared SQLite database
    let catalog_db_path = temp_dir.path().join("catalog.db");
    let catalog_dsn = format!("sqlite://{}", catalog_db_path.display());

    let mut config = Configuration::default();
    config.discovery = Some(common::config::DiscoveryConfig {
        dsn: catalog_dsn.clone(),
        heartbeat_interval: Duration::from_secs(30),
        poll_interval: Duration::from_secs(60),
        ttl: Duration::from_secs(300),
    });

    // Configure Iceberg catalog to use SQLite
    config.schema = common::config::SchemaConfig {
        catalog_type: "sql".to_string(),
        catalog_uri: catalog_dsn.clone(),
        ..Default::default()
    };

    // Configure storage
    config.storage = common::config::StorageConfig {
        dsn: storage_dsn.clone(),
    };

    // Configure multi-tenant authentication
    config.auth = common::config::AuthConfig {
        tenants: vec![
            common::config::TenantConfig {
                id: "acme".to_string(),
                slug: "acme".to_string(),
                name: "Acme Corp".to_string(),
                default_dataset: Some("production".to_string()),
                datasets: vec![common::config::DatasetConfig {
                    id: "production".to_string(),
                    slug: "production".to_string(),
                    is_default: true,
                    storage: None,
                }],
                api_keys: vec![common::config::ApiKeyConfig {
                    key: "acme-key-123".to_string(),
                    name: Some("acme-test-key".to_string()),
                }],
                schema_config: None,
                limits: None,
            },
            common::config::TenantConfig {
                id: "globex".to_string(),
                slug: "globex".to_string(),
                name: "Globex Corporation".to_string(),
                default_dataset: Some("production".to_string()),
                datasets: vec![common::config::DatasetConfig {
                    id: "production".to_string(),
                    slug: "production".to_string(),
                    is_default: true,
                    storage: None,
                }],
                api_keys: vec![common::config::ApiKeyConfig {
                    key: "globex-key-456".to_string(),
                    name: Some("globex-test-key".to_string()),
                }],
                schema_config: None,
                limits: None,
            },
        ],
        admin_api_key: None,
        internal_service_key: None,
        oidc: None,
        default_limits: Default::default(),
        storage_usage_refresh_interval: std::time::Duration::from_secs(60),
        dataset_restriction_rollout_complete: false,
    };

    // Create WAL configs for both tenants
    let acme_wal_dir = temp_dir.path().join("wal-acme");
    std::fs::create_dir_all(&acme_wal_dir).unwrap();
    let acme_wal_config = WalConfig {
        wal_dir: acme_wal_dir,
        max_segment_size: 1024 * 1024,
        max_buffer_entries: 1,
        flush_interval_secs: 1,
        tenant_id: "acme".to_string(),
        dataset_id: "production".to_string(),
        retention_secs: 3600,
        cleanup_interval_secs: 300,
        compaction_threshold: 0.5,
    };

    let globex_wal_dir = temp_dir.path().join("wal-globex");
    std::fs::create_dir_all(&globex_wal_dir).unwrap();
    let _globex_wal_config = WalConfig {
        wal_dir: globex_wal_dir,
        max_segment_size: 1024 * 1024,
        max_buffer_entries: 1,
        flush_interval_secs: 1,
        tenant_id: "globex".to_string(),
        dataset_id: "production".to_string(),
        retention_secs: 3600,
        cleanup_interval_secs: 300,
        compaction_threshold: 0.5,
    };

    // Create flight transport for service communication
    let acceptor_bootstrap = ServiceBootstrap::new(
        config.clone(),
        ServiceType::Acceptor,
        "127.0.0.1:50059".to_string(),
    )
    .await
    .unwrap();
    let flight_transport = Arc::new(InMemoryFlightTransport::new(acceptor_bootstrap));

    // Start writer Flight service with multi-tenant WAL support
    let writer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let writer_addr = writer_listener.local_addr().unwrap();
    drop(writer_listener);

    // Create WAL for writer (we'll use acme's config as default, but writer should handle both)
    let writer_wal = Arc::new(common::wal::manager::WalManager::uniform(
        tests_integration::test_helpers::writer_wal_config(&acme_wal_config),
    ));
    let catalog_manager = Arc::new(
        CatalogManager::new(config.clone())
            .await
            .expect("Failed to create CatalogManager"),
    );

    let writer_service = tests_integration::test_support::writer_service_with_type_authority(
        catalog_manager.clone(),
        writer_wal.clone(),
        &common::config::WriterConfig::default(),
    )
    .await
    .expect("failed to build writer service with type authority");

    let _writer_bg_handle = writer_service.start_background_processing();

    let writer_server = Server::builder()
        .add_service(common::flight::flight_service_server(writer_service))
        .serve(writer_addr);
    tokio::spawn(writer_server);

    let writer_bootstrap =
        ServiceBootstrap::new(config.clone(), ServiceType::Writer, writer_addr.to_string())
            .await
            .unwrap();
    let _writer_id = writer_bootstrap.service_id();

    // Pre-create Iceberg namespaces so the querier's Mirror cache includes them.
    {
        use iceberg_rust::catalog::namespace::Namespace;

        let iceberg_catalog = catalog_manager.catalog();
        for (tenant, dataset) in &[("acme", "production"), ("globex", "production")] {
            let namespace = Namespace::try_new(&[tenant.to_string(), dataset.to_string()]).unwrap();
            iceberg_catalog
                .create_namespace(&namespace, None)
                .await
                .unwrap_or_else(|e| {
                    panic!("Failed to pre-create namespace {tenant}.{dataset}: {e}")
                });
            println!("Pre-created Iceberg namespace: {tenant}.{dataset}");
        }
    }

    // Start querier service with per-tenant catalog registration
    let querier_service = QuerierFlightService::new_with_catalog_manager(
        flight_transport.clone(),
        catalog_manager,
        common::config::QuerierConfig::default(),
    )
    .await
    .map_err(|e| anyhow::anyhow!("Failed to create querier service: {}", e))
    .unwrap();
    let querier_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let querier_addr = querier_listener.local_addr().unwrap();
    drop(querier_listener);

    let querier_server = Server::builder()
        .add_service(common::flight::flight_service_server(querier_service))
        .serve(querier_addr);
    tokio::spawn(querier_server);

    let querier_bootstrap = ServiceBootstrap::new(
        config.clone(),
        ServiceType::Querier,
        querier_addr.to_string(),
    )
    .await
    .unwrap();
    let _querier_id = querier_bootstrap.service_id();

    // Start acceptor with WalManager supporting both tenants
    let wal_manager = Arc::new(WalManager::new(
        acme_wal_config.clone(), // traces config (acme)
        acme_wal_config.clone(), // logs config
        acme_wal_config.clone(), // metrics config
        acme_wal_config.clone(), // profiles config
    ));

    // Create acceptor with gRPC authentication interceptor
    // This injects tenant context from gRPC metadata into request extensions
    let processor_catalog = Arc::new(
        Catalog::new(config.discovery.as_ref().unwrap().dsn.as_str())
            .await
            .expect("catalog"),
    );
    let processor_registry = Arc::new(common::processors::ProcessorRegistry::new(
        processor_catalog,
        &common::config::ProcessorsConfig::default(),
    ));
    let trace_handler = TraceHandler::new(
        flight_transport.clone(),
        wal_manager.clone(),
        processor_registry,
    );
    let acceptor_service = TraceAcceptorService::new(trace_handler);

    // Add authentication interceptor that extracts tenant from gRPC metadata
    let acceptor_service_with_auth =
        TraceServiceServer::with_interceptor(acceptor_service, |mut req: tonic::Request<()>| {
            // Extract tenant context from gRPC metadata (convert to owned strings first)
            let tenant_id = req
                .metadata()
                .get("x-tenant-id")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.to_string())
                .unwrap_or_else(|| "test-tenant".to_string());

            let dataset_id = req
                .metadata()
                .get("x-dataset-id")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.to_string())
                .unwrap_or_else(|| "test-dataset".to_string());

            // Inject tenant context into request extensions
            req.extensions_mut().insert(common::auth::TenantContext {
                tenant_id: tenant_id.clone(),
                dataset_id: dataset_id.clone(),
                tenant_slug: tenant_id,
                dataset_slug: dataset_id,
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
            });

            Ok(req)
        });

    let acceptor_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let acceptor_addr = acceptor_listener.local_addr().unwrap();
    drop(acceptor_listener);

    let acceptor_server = Server::builder()
        .add_service(acceptor_service_with_auth)
        .serve(acceptor_addr);
    tokio::spawn(acceptor_server);

    // Wait for service registration
    let mut attempts = 0;
    loop {
        attempts += 1;

        let query_services = flight_transport
            .discover_services_by_capability(ServiceCapability::QueryExecution)
            .await;
        let storage_services = flight_transport
            .discover_services_by_capability(ServiceCapability::Storage)
            .await;
        let ingestion_services = flight_transport
            .discover_services_by_capability(ServiceCapability::TraceIngestion)
            .await;

        if !query_services.is_empty()
            && !storage_services.is_empty()
            && !ingestion_services.is_empty()
        {
            println!("✅ All services registered after {attempts} attempts");
            break;
        }

        if attempts > 50 {
            panic!("Services failed to register after {attempts} attempts");
        }

        sleep(Duration::from_millis(100)).await;
    }

    TestServices {
        object_store,
        flight_transport,
        acceptor_addr,
        _writer_addr: writer_addr,
        _querier_addr: querier_addr,
        config,
        _temp_dir: temp_dir,
        _minio: None,
    }
}

/// Send a trace for a specific tenant via OTLP with authentication
async fn send_trace_for_tenant(
    services: &TestServices,
    tenant_id: &str,
    trace_name: &str,
    trace_id_bytes: Vec<u8>,
) -> String {
    let span_id = vec![0x24; 8];

    let trace_request = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: None,
            scope_spans: vec![ScopeSpans {
                scope: None,
                spans: vec![Span {
                    trace_id: trace_id_bytes.clone(),
                    span_id: span_id.clone(),
                    parent_span_id: vec![],
                    name: trace_name.to_string(),
                    kind: 1, // Server
                    start_time_unix_nano: 1_000_000_000,
                    end_time_unix_nano: 2_000_000_000,
                    attributes: vec![],
                    dropped_attributes_count: 0,
                    events: vec![],
                    dropped_events_count: 0,
                    links: vec![],
                    dropped_links_count: 0,
                    status: Some(Status {
                        code: 1, // Ok
                        message: "".to_string(),
                    }),
                    trace_state: String::new(),
                    flags: 0,
                }],
                schema_url: "".to_string(),
            }],
            schema_url: "".to_string(),
        }],
    };

    // Create OTLP client with tenant metadata
    let endpoint = format!("http://{}", services.acceptor_addr);

    let mut otlp_client =
        opentelemetry_proto::tonic::collector::trace::v1::trace_service_client::TraceServiceClient::connect(endpoint)
            .await
            .expect("Failed to connect to OTLP acceptor");

    // Create request with tenant metadata in gRPC headers
    let mut request = tonic::Request::new(trace_request);
    request
        .metadata_mut()
        .insert("x-tenant-id", tenant_id.parse().unwrap());
    request
        .metadata_mut()
        .insert("x-dataset-id", "production".parse().unwrap());

    let _response = timeout(Duration::from_secs(5), otlp_client.export(request))
        .await
        .expect("OTLP export timed out")
        .expect("OTLP export failed");

    hex::encode(&trace_id_bytes)
}

/// Test multi-tenant read path isolation
#[tokio::test]
async fn test_read_path_tenant_isolation() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .try_init();

    println!("🚀 Starting multi-tenant read path isolation test...");

    // Setup multi-tenant services
    let services = setup_multi_tenant_test_services().await;
    println!("✅ Multi-tenant test services started");

    // Create router with multi-tenant support
    let router_state = create_router_state(&services).await;

    // Create router with tempo routes (no nesting - routes are at /api/...)
    let authenticator = router_state.authenticator().clone();
    let app: Router = tempo::router()
        .with_state(router_state)
        .layer(middleware::from_fn(move |req, next| {
            auth_middleware(authenticator.clone(), req, next)
        }));

    println!("✅ Router with authentication created");

    // Send traces for both tenants with distinct trace IDs
    let acme_trace_id_bytes = vec![0xAA; 16]; // Acme's trace
    let globex_trace_id_bytes = vec![0xBB; 16]; // Globex's trace

    let acme_trace_id =
        send_trace_for_tenant(&services, "acme", "acme-test-span", acme_trace_id_bytes).await;
    println!("✅ Acme trace sent: {acme_trace_id}");

    let globex_trace_id = send_trace_for_tenant(
        &services,
        "globex",
        "globex-test-span",
        globex_trace_id_bytes,
    )
    .await;
    println!("✅ Globex trace sent: {globex_trace_id}");

    // Wait for data persistence. `wait_for_data_persistence` hardcodes a
    // flush scope of "test-tenant", which doesn't exist in this multi-tenant
    // setup (only "acme" and "globex" are configured) and would silently
    // flush nothing. Flush each tenant's own pending writes explicitly so
    // the self-query assertions below can require success deterministically
    // instead of tolerating 404 as "maybe not committed yet".
    common::testing::flush_storage_writers(&services.flight_transport, "acme", Some("production"))
        .await
        .expect("flush acme writer");
    common::testing::flush_storage_writers(
        &services.flight_transport,
        "globex",
        Some("production"),
    )
    .await
    .expect("flush globex writer");

    // Test 1: Acme can query their own trace
    println!("🔍 Test 1: Acme queries their own trace");
    let request = Request::builder()
        .uri(format!("/api/traces/{acme_trace_id}"))
        .header("Authorization", "Bearer acme-key-123")
        .header("X-Tenant-ID", "acme")
        .body(Body::empty())
        .unwrap();

    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    println!("Acme self-query status: {status}");

    // Data was explicitly flushed above, so the trace must be found. Silently
    // tolerating 404/500 here let this test pass even when the read path
    // couldn't find data that was definitely persisted.
    assert_eq!(
        status,
        StatusCode::OK,
        "Acme should find its own trace after an explicit flush, got {status}: {}",
        std::str::from_utf8(&body).unwrap_or("<non-utf8 body>")
    );
    let acme_trace: tempo_api::Trace =
        serde_json::from_slice(&body).expect("Acme trace response should be valid JSON");
    assert_eq!(acme_trace.trace_id, acme_trace_id);

    // Test 2: Globex can query their own trace
    println!("🔍 Test 2: Globex queries their own trace");
    let request = Request::builder()
        .uri(format!("/api/traces/{globex_trace_id}"))
        .header("Authorization", "Bearer globex-key-456")
        .header("X-Tenant-ID", "globex")
        .body(Body::empty())
        .unwrap();

    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    println!("Globex self-query status: {status}");

    assert_eq!(
        status,
        StatusCode::OK,
        "Globex should find its own trace after an explicit flush, got {status}: {}",
        std::str::from_utf8(&body).unwrap_or("<non-utf8 body>")
    );
    let globex_trace: tempo_api::Trace =
        serde_json::from_slice(&body).expect("Globex trace response should be valid JSON");
    assert_eq!(globex_trace.trace_id, globex_trace_id);

    // Test 3: Acme CANNOT query Globex's trace (tenant isolation)
    println!("🔍 Test 3: Acme attempts to query Globex's trace (should fail)");
    let request = Request::builder()
        .uri(format!("/api/traces/{globex_trace_id}"))
        .header("Authorization", "Bearer acme-key-123")
        .header("X-Tenant-ID", "acme")
        .body(Body::empty())
        .unwrap();

    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    println!("Acme cross-tenant query status: {status}");

    // A 500 does not demonstrate isolation held: an unrelated crash could
    // occur before any leak check, so a regression that leaks data in a 500
    // response body would still pass a test that accepted INTERNAL_SERVER_ERROR.
    // The only status that actually proves Globex's trace is invisible to
    // Acme is a clean 404.
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "Acme must get exactly 404 for Globex's trace (tenant isolation), got: {status}"
    );

    // Test 4: Globex CANNOT query Acme's trace (tenant isolation)
    println!("🔍 Test 4: Globex attempts to query Acme's trace (should fail)");
    let request = Request::builder()
        .uri(format!("/api/traces/{acme_trace_id}"))
        .header("Authorization", "Bearer globex-key-456")
        .header("X-Tenant-ID", "globex")
        .body(Body::empty())
        .unwrap();

    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    println!("Globex cross-tenant query status: {status}");

    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "Globex must get exactly 404 for Acme's trace (tenant isolation), got: {status}"
    );

    println!("✅ Multi-tenant read path isolation test completed!");
}

/// Test authentication failures on read path
#[tokio::test]
async fn test_read_path_authentication_failures() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .try_init();

    println!("🚀 Testing read path authentication failures...");

    let services = setup_multi_tenant_test_services().await;
    let router_state = create_router_state(&services).await;

    // Create router with tempo routes (no nesting - routes are at /api/...)
    let authenticator = router_state.authenticator().clone();
    let app: Router = tempo::router()
        .with_state(router_state)
        .layer(middleware::from_fn(move |req, next| {
            auth_middleware(authenticator.clone(), req, next)
        }));

    // Test 1: Missing Authorization header
    println!("🔍 Test 1: Missing Authorization header");
    let request = Request::builder()
        .uri("/api/traces/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        .header("X-Tenant-ID", "acme")
        .body(Body::empty())
        .unwrap();

    let response = app.clone().oneshot(request).await.unwrap();
    println!("Missing auth header status: {}", response.status());
    assert_eq!(
        response.status(),
        StatusCode::UNAUTHORIZED,
        "Should reject missing Authorization header"
    );

    // Test 2: Missing X-Tenant-ID header
    println!("🔍 Test 2: Missing X-Tenant-ID header");
    let request = Request::builder()
        .uri("/api/traces/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        .header("Authorization", "Bearer acme-key-123")
        .body(Body::empty())
        .unwrap();

    let response = app.clone().oneshot(request).await.unwrap();
    println!("Missing tenant header status: {}", response.status());
    assert_eq!(
        response.status(),
        StatusCode::UNAUTHORIZED,
        "Should reject missing X-Tenant-ID header"
    );

    // Test 3: Invalid API key
    println!("🔍 Test 3: Invalid API key");
    let request = Request::builder()
        .uri("/api/traces/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        .header("Authorization", "Bearer invalid-key-999")
        .header("X-Tenant-ID", "acme")
        .body(Body::empty())
        .unwrap();

    let response = app.clone().oneshot(request).await.unwrap();
    println!("Invalid API key status: {}", response.status());
    assert_eq!(
        response.status(),
        StatusCode::UNAUTHORIZED,
        "Should reject invalid API key"
    );

    // Test 4: Wrong API key for tenant
    println!("🔍 Test 4: Wrong API key for tenant");
    let request = Request::builder()
        .uri("/api/traces/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        .header("Authorization", "Bearer globex-key-456") // Globex key
        .header("X-Tenant-ID", "acme") // Acme tenant
        .body(Body::empty())
        .unwrap();

    let response = app.clone().oneshot(request).await.unwrap();
    println!("Mismatched tenant/key status: {}", response.status());
    assert_eq!(
        response.status(),
        StatusCode::FORBIDDEN,
        "Should reject mismatched tenant/API key with 403 Forbidden (API key belongs to different tenant)"
    );

    // Test 5: Invalid Bearer format
    println!("🔍 Test 5: Invalid Bearer format");
    let request = Request::builder()
        .uri("/api/traces/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        .header("Authorization", "Basic acme-key-123") // Not Bearer
        .header("X-Tenant-ID", "acme")
        .body(Body::empty())
        .unwrap();

    let response = app.clone().oneshot(request).await.unwrap();
    println!("Invalid bearer format status: {}", response.status());
    assert_eq!(
        response.status(),
        StatusCode::BAD_REQUEST,
        "Should reject non-Bearer authorization"
    );

    println!("✅ Authentication failure tests completed!");
}

/// Test that span attributes and resource attributes survive the full query path
#[tokio::test]
async fn test_trace_attributes_round_trip() {
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
    use opentelemetry_proto::tonic::resource::v1::Resource;

    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .try_init();

    println!("Starting trace attributes round-trip test...");

    // Set up all test services
    let services = setup_test_services().await;
    println!("Test services started and registered");

    // Create router state connected to services
    let router_state = create_router_state(&services).await;

    let authenticator = router_state.authenticator().clone();
    let app: Router = tempo::router()
        .with_state(router_state)
        .layer(middleware::from_fn(move |req, next| {
            auth_middleware(authenticator.clone(), req, next)
        }));

    // Send test trace with attributes via OTLP
    let trace_id_bytes = vec![0xCA; 16];
    let span_id = vec![0xFE; 8];

    let trace_request = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![
                    KeyValue {
                        key_strindex: 0,
                        key: "service.name".to_string(),
                        value: Some(AnyValue {
                            value: Some(Value::StringValue("my-test-service".to_string())),
                        }),
                    },
                    KeyValue {
                        key_strindex: 0,
                        key: "deployment.environment".to_string(),
                        value: Some(AnyValue {
                            value: Some(Value::StringValue("test".to_string())),
                        }),
                    },
                ],
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_spans: vec![ScopeSpans {
                scope: None,
                spans: vec![Span {
                    trace_id: trace_id_bytes.clone(),
                    span_id: span_id.clone(),
                    parent_span_id: vec![],
                    name: "attributes-test-span".to_string(),
                    kind: 1, // Server
                    start_time_unix_nano: 1_000_000_000,
                    end_time_unix_nano: 2_000_000_000,
                    attributes: vec![
                        KeyValue {
                            key_strindex: 0,
                            key: "http.method".to_string(),
                            value: Some(AnyValue {
                                value: Some(Value::StringValue("GET".to_string())),
                            }),
                        },
                        KeyValue {
                            key_strindex: 0,
                            key: "http.status_code".to_string(),
                            value: Some(AnyValue {
                                value: Some(Value::IntValue(200)),
                            }),
                        },
                    ],
                    dropped_attributes_count: 0,
                    events: vec![],
                    dropped_events_count: 0,
                    links: vec![],
                    dropped_links_count: 0,
                    status: Some(Status {
                        code: 1, // Ok
                        message: "".to_string(),
                    }),
                    trace_state: String::new(),
                    flags: 0,
                }],
                schema_url: "".to_string(),
            }],
            schema_url: "".to_string(),
        }],
    };

    // Send trace via OTLP
    let endpoint = format!("http://{}", services.acceptor_addr);
    let mut otlp_client =
        opentelemetry_proto::tonic::collector::trace::v1::trace_service_client::TraceServiceClient::connect(endpoint)
            .await
            .unwrap();

    let _response = timeout(Duration::from_secs(5), otlp_client.export(trace_request))
        .await
        .expect("OTLP export timed out")
        .expect("OTLP export failed");

    let trace_id = hex::encode(&trace_id_bytes);
    println!("Test trace with attributes sent: {trace_id}");

    // Wait for processing and persistence
    wait_for_data_persistence(&services).await;

    // Query the trace back via Tempo API
    println!("Querying trace to verify attributes...");
    let request = Request::builder()
        .uri(format!("/api/traces/{trace_id}"))
        .header("Authorization", "Bearer test-key-123")
        .header("X-Tenant-ID", "test-tenant")
        .body(Body::empty())
        .unwrap();

    let response = app.oneshot(request).await.unwrap();
    let status = response.status();
    println!("Trace query response status: {status}");

    if status != StatusCode::OK {
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let error_msg = std::str::from_utf8(&body).unwrap_or("Non-UTF8 error");
        println!("Error response: {status}");
        println!("Error body: {error_msg}");
        panic!("Failed to retrieve trace. Expected 200 OK, got: {status}");
    }

    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let trace: tempo_api::Trace = serde_json::from_slice(&body).expect("Should be valid JSON");

    assert_eq!(trace.trace_id, trace_id);
    assert!(!trace.span_sets.is_empty(), "Trace should have span sets");

    // The Tempo API format has span_sets with spans; each span carries its
    // attributes as HashMap<String, Attribute>, and the router surfaces
    // resource attributes under a "resource." prefix.
    let all_spans: Vec<_> = trace.span_sets.iter().flat_map(|ss| &ss.spans).collect();
    assert!(
        !all_spans.is_empty(),
        "Should have at least one span in results"
    );

    let mut found_http_method = false;
    let mut found_resource_service_name = false;
    for span in &all_spans {
        for (key, attr) in &span.attributes {
            if key == "http.method" || attr.key == "http.method" {
                found_http_method = true;
            }
            if key == "resource.service.name" || attr.key == "resource.service.name" {
                found_resource_service_name = true;
            }
        }
    }

    // Regression guard for the stored-Map read path: attributes ingested on
    // the span and on the resource must survive to the Tempo response, not
    // come back as an empty map.
    assert!(
        found_http_method,
        "span attribute http.method must survive the round trip"
    );
    assert!(
        found_resource_service_name,
        "resource attribute service.name must survive the round trip"
    );

    // The span was ingested with OTLP status Ok (code 1); it must not read
    // back as an error.
    let root = all_spans
        .iter()
        .find(|s| s.span_id == hex::encode(&span_id))
        .expect("root span present in response");
    assert_eq!(
        root.status.as_deref(),
        Some("ok"),
        "OTLP status Ok must map to \"ok\", not \"error\""
    );
}

/// Search filters must actually be applied (issue #551): matching
/// selectors return the trace, non-matching selectors return nothing,
/// unsupported TraceQL yields 501, and malformed tags yield 400 —
/// never silently unfiltered results. Trace search lowers through
/// `ql_ir::traceql_to_ir` + the shared IR planner (`ir-single-lowering`).
#[tokio::test]
async fn test_search_filters_are_applied() {
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
    use opentelemetry_proto::tonic::resource::v1::Resource;

    let services = setup_test_services().await;
    let router_state = create_router_state(&services).await;

    let authenticator = router_state.authenticator().clone();
    let app: Router = tempo::router()
        .with_state(router_state)
        .layer(middleware::from_fn(move |req, next| {
            auth_middleware(authenticator.clone(), req, next)
        }));

    // Trace with a known service name and span attribute.
    let trace_id_bytes = vec![0xAB; 16];
    let trace_request = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![KeyValue {
                    key_strindex: 0,
                    key: "service.name".to_string(),
                    value: Some(AnyValue {
                        value: Some(Value::StringValue("filter-test-service".to_string())),
                    }),
                }],
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_spans: vec![ScopeSpans {
                scope: None,
                spans: vec![Span {
                    trace_id: trace_id_bytes.clone(),
                    span_id: vec![0xBC; 8],
                    parent_span_id: vec![],
                    name: "filter-test-span".to_string(),
                    kind: 1,
                    start_time_unix_nano: 1_000_000_000,
                    end_time_unix_nano: 2_000_000_000,
                    attributes: vec![KeyValue {
                        key_strindex: 0,
                        key: "http.method".to_string(),
                        value: Some(AnyValue {
                            value: Some(Value::StringValue("GET".to_string())),
                        }),
                    }],
                    dropped_attributes_count: 0,
                    events: vec![],
                    dropped_events_count: 0,
                    links: vec![],
                    dropped_links_count: 0,
                    status: Some(Status {
                        code: 1,
                        message: "".to_string(),
                    }),
                    trace_state: String::new(),
                    flags: 0,
                }],
                schema_url: "".to_string(),
            }],
            schema_url: "".to_string(),
        }],
    };

    let endpoint = format!("http://{}", services.acceptor_addr);
    let mut otlp_client =
        opentelemetry_proto::tonic::collector::trace::v1::trace_service_client::TraceServiceClient::connect(endpoint)
            .await
            .unwrap();
    timeout(Duration::from_secs(5), otlp_client.export(trace_request))
        .await
        .expect("OTLP export timed out")
        .expect("OTLP export failed");
    let trace_id = hex::encode(&trace_id_bytes);
    wait_for_data_persistence(&services).await;

    let search = |query: String| {
        let app = app.clone();
        async move {
            let encoded: String = url::form_urlencoded::Serializer::new(String::new())
                .extend_pairs(query.split_once('='))
                .finish();
            let request = Request::builder()
                .uri(format!("/api/search?{encoded}"))
                .header("Authorization", "Bearer test-key-123")
                .header("X-Tenant-ID", "test-tenant")
                .body(Body::empty())
                .unwrap();
            app.oneshot(request).await.unwrap()
        }
    };

    // Matching service.name tag returns the trace.
    let response = search("tags=service.name=filter-test-service".to_string()).await;
    assert_eq!(response.status(), StatusCode::OK, "matching tags search");
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let result: tempo_api::SearchResult = serde_json::from_slice(&body).unwrap();
    assert!(
        result.traces.iter().any(|t| t.trace_id == trace_id),
        "matching search must return the trace (got {:?})",
        result.traces
    );

    // Non-matching service.name returns no traces.
    let response = search("tags=service.name=does-not-exist".to_string()).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let result: tempo_api::SearchResult = serde_json::from_slice(&body).unwrap();
    assert!(
        result.traces.is_empty(),
        "non-matching search must return no traces (got {:?})",
        result.traces
    );

    // TraceQL equality on a span attribute matches.
    let response = search(r#"q={ span.http.method = "GET" }"#.to_string()).await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "TraceQL span-attr search"
    );
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let result: tempo_api::SearchResult = serde_json::from_slice(&body).unwrap();
    assert!(
        result.traces.iter().any(|t| t.trace_id == trace_id),
        "TraceQL attribute search must return the trace"
    );

    // Negation and regex matchers match the trace too.
    for q in [
        r#"q={ span.http.method != "POST" }"#,
        r#"q={ span.http.method =~ "G.*" }"#,
        r#"q={ span.http.method !~ "P.*" }"#,
    ] {
        let response = search(q.to_string()).await;
        assert_eq!(response.status(), StatusCode::OK, "TraceQL search: {q}");
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let result: tempo_api::SearchResult = serde_json::from_slice(&body).unwrap();
        assert!(
            result.traces.iter().any(|t| t.trace_id == trace_id),
            "TraceQL search must return the trace: {q}"
        );
    }

    // Valid TraceQL we do not lower is an explicit 501, not silently
    // unfiltered.
    for q in [
        "q={ duration > 100ms }",
        r#"q={ span.a = "1" || span.b = "2" }"#,
    ] {
        let response = search(q.to_string()).await;
        assert_eq!(
            response.status(),
            StatusCode::NOT_IMPLEMENTED,
            "valid-but-unimplemented TraceQL must be 501: {q}"
        );
    }

    // Input that is not TraceQL at all is the client's mistake, so 400 —
    // answering 501 would leave a client unable to tell a wrong query from
    // one SignalDB cannot yet run.
    for q in ["q=notbraces", "q={ foo }", "q={ zzz = 1 }"] {
        let response = search(q.to_string()).await;
        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "unparseable TraceQL must be 400: {q}"
        );
    }

    // Malformed tags are an explicit 400.
    let response = search("tags=justaword".to_string()).await;
    assert_eq!(
        response.status(),
        StatusCode::BAD_REQUEST,
        "malformed tags must be 400"
    );

    // `q` and `tags` together: both conjoin into one IR document rather
    // than lowering separately, so this exercises that combination end to
    // end. Both narrow to the same ingested trace, so the combination must
    // still match it.
    let search_multi = |pairs: &[(&str, &str)]| {
        let app = app.clone();
        let encoded: String = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(pairs)
            .finish();
        async move {
            let request = Request::builder()
                .uri(format!("/api/search?{encoded}"))
                .header("Authorization", "Bearer test-key-123")
                .header("X-Tenant-ID", "test-tenant")
                .body(Body::empty())
                .unwrap();
            app.oneshot(request).await.unwrap()
        }
    };
    let response = search_multi(&[
        ("tags", "service.name=filter-test-service"),
        ("q", r#"{ span.http.method = "GET" }"#),
    ])
    .await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "q and tags together, both matching"
    );
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let result: tempo_api::SearchResult = serde_json::from_slice(&body).unwrap();
    assert!(
        result.traces.iter().any(|t| t.trace_id == trace_id),
        "q and tags together must return the trace when both match (got {:?})",
        result.traces
    );

    // One of the two narrows to nothing: the combination must exclude the
    // trace too, proving the two conditions are actually conjoined rather
    // than either alone deciding the result.
    let response = search_multi(&[
        ("tags", "service.name=does-not-exist"),
        ("q", r#"{ span.http.method = "GET" }"#),
    ])
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let result: tempo_api::SearchResult = serde_json::from_slice(&body).unwrap();
    assert!(
        result.traces.is_empty(),
        "q and tags together must return nothing when only one matches (got {:?})",
        result.traces
    );

    println!("✅ Search filter test completed");
}

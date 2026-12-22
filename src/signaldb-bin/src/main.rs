use acceptor::{
    GrpcAcceptorConfig, HttpAcceptorConfig, init_acceptor_resources_with_bootstrap,
    serve_otlp_grpc_on, serve_otlp_http_on,
};
use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use common::CatalogManager;
use common::cli::{CommonArgs, CommonCommands, utils};
use common::flight::transport::{InMemoryFlightTransport, ServiceCapability};
use common::service_bootstrap::{ServiceBootstrap, ServiceType};
use common::shutdown::ShutdownSignal;
use common::wal::WalConfig;
use common::wal::manager::WalManager;
use compactor::service::CompactorService;
use listeners::{Listeners, bind};
use querier::QuerierFlightService;
use router::{RouterAppState, create_flight_service, create_router};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::oneshot;
mod listeners;
use writer::IcebergWriterFlightService;

mod wal_cli;

/// The `signaldb` command line: the monolith by default, or one service via
/// its subcommand. The shared options (`--config`, `-v`, `-q`) are global, so
/// `signaldb --config x router` and `signaldb router --config x` are the same.
#[derive(Parser, Debug)]
#[command(name = "signaldb")]
#[command(
    about = "SignalDB - distributed observability signal database (monolithic mode by default; pick a service subcommand to run one service)"
)]
#[command(version)]
pub struct Cli {
    #[command(flatten)]
    pub common: CommonArgs,

    #[command(subcommand)]
    pub command: Option<SignalDbCommands>,
}

#[derive(Subcommand, Debug)]
pub enum SignalDbCommands {
    #[command(flatten)]
    Common(CommonCommands),

    /// Run only the OTLP acceptor (ingest) service
    #[command(version)]
    Acceptor(acceptor::cli::Args),
    /// Run only the router (HTTP API + Flight) service
    #[command(version)]
    Router(router::cli::Args),
    /// Run only the writer (Iceberg persistence) service
    #[command(version)]
    Writer(writer::cli::Args),
    /// Run only the querier (query execution) service
    #[command(version)]
    Querier(querier::cli::Args),
    /// Run only the compactor (compaction, retention, cleanup) service
    #[command(version)]
    Compactor(compactor::cli::Args),
    /// Run only the MCP server sidecar
    #[command(version)]
    Mcp(mcp_server::cli::Args),
    /// Inspect, replay, or purge a WAL's dead-letter directory (operator
    /// tool, not a service — run on the node that owns the WAL directory)
    #[command(version)]
    Wal(wal_cli::Args),
}

impl Default for SignalDbCommands {
    fn default() -> Self {
        Self::Common(CommonCommands::Start)
    }
}

// jemalloc as global allocator: the Linux release/Docker builds enable the
// `jemalloc` feature because musl's (and to a lesser degree glibc's)
// allocator degrades under multithreaded Arrow allocation churn.
// `jemalloc-profiling` implies it and adds heap self-profiling.
#[cfg(feature = "jemalloc")]
#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    // Single-service mode: hand off to that service's own entry point. The
    // service crates no longer have binaries of their own — this is the one
    // executable that ships (see openspec change multi-call-binary).
    let common_cmd = match cli.command.unwrap_or_default() {
        SignalDbCommands::Acceptor(args) => return acceptor::cli::run(&cli.common, args).await,
        SignalDbCommands::Router(args) => return router::cli::run(&cli.common, args).await,
        SignalDbCommands::Writer(args) => return writer::cli::run(&cli.common, args).await,
        SignalDbCommands::Querier(args) => return querier::cli::run(&cli.common, args).await,
        SignalDbCommands::Compactor(args) => {
            return compactor::cli::run(&cli.common, args).await;
        }
        SignalDbCommands::Mcp(args) => return mcp_server::cli::run(&cli.common, args).await,
        SignalDbCommands::Wal(args) => return wal_cli::run(args).await,
        SignalDbCommands::Common(common_cmd) => common_cmd,
    };

    // Load application configuration
    let config = utils::load_config(cli.common.config.as_ref())?;

    // Handle common commands that don't require starting the service
    if utils::handle_common_command(&common_cmd, &config).await? {
        return Ok(()); // Command handled, exit early
    }

    // Initialize self-monitoring telemetry first so the OTel bridge layers
    // can be attached to the tracing subscriber, then initialize logging.
    let (telemetry, telemetry_error) =
        match common::self_monitoring::init_telemetry(&config, "signaldb") {
            Ok(t) => (t, None),
            Err(e) => (None, Some(e)),
        };
    utils::init_logging(&cli.common, telemetry.as_ref());
    if let Some(e) = telemetry_error {
        tracing::warn!("Self-monitoring init failed, continuing without it: {e}");
    } else if let Some(ref t) = telemetry {
        tracing::info!(
            "Self-monitoring telemetry initialized (sampler: {})",
            t.sampler_description()
        );
    }
    let _telemetry = telemetry;

    let _profiling = match common::self_monitoring::init_profiling(&config, "signaldb") {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!(error = %e, "Profiling init failed, continuing without it");
            None
        }
    };

    // Reserve all sockets before publishing any discovery rows or starting heartbeats.
    let addr = |port| SocketAddr::from(([0, 0, 0, 0], port));
    let writer_flight_addr = addr(50051);
    let flight_addr = addr(50053);
    let querier_flight_addr = addr(50054);
    let grpc_addr = addr(common::endpoints::DEFAULT_OTLP_GRPC_PORT);
    let http_addr = addr(common::endpoints::DEFAULT_OTLP_HTTP_PORT);
    let writer_listener = bind("Writer Flight", writer_flight_addr).await?;
    let router_listener = bind("Router Flight", flight_addr).await?;
    let querier_listener = bind("Querier Flight", querier_flight_addr).await?;
    let grpc_listener = bind("OTLP/gRPC", grpc_addr).await?;
    let http_listener = bind("OTLP/HTTP", http_addr).await?;
    let api_listener = bind(
        "HTTP router",
        addr(common::endpoints::DEFAULT_ROUTER_HTTP_PORT),
    )
    .await?;
    let compactor_flight_addr = addr(50055);
    let compactor_listeners = if config.compactor.enabled {
        let flight = bind("Compactor Flight", compactor_flight_addr).await?;
        let metrics = if config.compactor.metrics_addr.is_empty() {
            None
        } else {
            Some(
                bind(
                    "Compactor metrics",
                    config
                        .compactor
                        .metrics_addr
                        .parse()
                        .context("Invalid compactor metrics_addr")?,
                )
                .await?,
            )
        };
        Some((flight, metrics))
    } else {
        None
    };
    let shutdown =
        ShutdownSignal::install().context("Failed to install shutdown signal handlers")?;
    let mut ingress = Listeners::new()?;
    let mut backends = Listeners::new()?;

    let router_bootstrap =
        ServiceBootstrap::from_bind_addr(config.clone(), ServiceType::Router, flight_addr)
            .await
            .context("Failed to initialize router service bootstrap")?;

    // Sync config-defined tenants, API keys, and datasets into the catalog
    router_bootstrap
        .catalog()
        .sync_config_tenants(&config.auth)
        .await
        .context("Failed to sync config tenants to catalog")?;
    tracing::info!(
        "Synced {} config tenant(s) to catalog",
        config.auth.tenants.len()
    );

    // Converge tenants created before the default dataset was materialized at
    // write time: without a dataset row they cannot authenticate and are
    // invisible to compaction, retention, and orphan cleanup (issue #1066).
    // A no-op once converged.
    let materialized = router_bootstrap
        .catalog()
        .backfill_default_datasets()
        .await
        .context("Failed to backfill default dataset rows")?;
    if materialized > 0 {
        tracing::info!("Materialized {materialized} missing default dataset row(s)");
    }

    // Provision/reconcile the read-only demo account (change: demo-mode), if
    // configured. Runs after tenant sync so `[demo].tenant_id` exists.
    // Failure logs and continues rather than blocking startup.
    if let Err(error) =
        common::bootstrap::provision_demo_user(router_bootstrap.catalog(), &config).await
    {
        tracing::error!(error = %error, "Failed to provision demo account");
    }

    // First boot with no tenants at all (none in config, none in the
    // catalog): auto-provision a default tenant and print its API key once.
    if let Some(api_key) =
        common::bootstrap::bootstrap_default_tenant(router_bootstrap.catalog(), &config)
            .await
            .context("Failed to bootstrap default tenant")?
    {
        let otlp_grpc_url = config.public.otlp_grpc_url();
        let otlp_http_url = config.public.otlp_http_url();
        let api_url = config.public.api_url();
        tracing::info!(
            "\n============================================================\n\
             First boot: no tenants were configured or provisioned, so a\n\
             default tenant was created automatically.\n\
             \n\
               Tenant:  default\n\
               Dataset: default\n\
               API key: {api_key}\n\
             \n\
             The key is stored hashed and printed only this once - save it.\n\
             \n\
             Point any OpenTelemetry SDK or Collector at SignalDB:\n\
             \n\
               export OTEL_EXPORTER_OTLP_ENDPOINT={otlp_grpc_url}\n\
               export OTEL_EXPORTER_OTLP_HEADERS=\"authorization=Bearer {api_key},x-tenant-id=default\"\n\
             \n\
             (OTLP/HTTP uses {otlp_http_url} instead.)\n\
             Full connection details: GET {api_url}/api/v1/connection (or the MCP `connection_info` tool).\n\
             To create a UI user: signaldb-cli user create <email> --tenant default\n\
             ============================================================"
        );
    }

    let (otlp_grpc_init_tx, otlp_grpc_init_rx) = oneshot::channel::<()>();
    let (otlp_grpc_stopped_tx, _otlp_grpc_stopped_rx) = oneshot::channel::<()>();

    let (otlp_http_init_tx, otlp_http_init_rx) = oneshot::channel::<()>();
    let (otlp_http_stopped_tx, _otlp_http_stopped_rx) = oneshot::channel::<()>();

    // Create shared catalog manager for consistent metadata across services.
    // Attach the SQL catalog as the tenant source so admin-API (database)
    // tenants are registered for querying alongside config-defined ones.
    let catalog_manager = Arc::new(
        CatalogManager::new(config.clone())
            .await
            .context("Failed to create catalog manager")?
            .with_tenant_source(Arc::new(router_bootstrap.catalog().clone())),
    );
    tracing::info!("Created shared catalog manager");

    // WRITER_WAL_DIR override wins, otherwise [wal].wal_dir + "/writer".
    let writer_wal_dir = config.wal.wal_dir_for_service(
        "writer",
        std::env::var("WRITER_WAL_DIR").ok().map(Into::into),
    );
    let writer_identity = common::service_bootstrap::WriterIdentity::open(&writer_wal_dir)?;
    let writer_wal_config = WalConfig {
        wal_dir: writer_wal_dir,
        ..Default::default()
    };

    // One WAL per tenant/dataset/signal (#932); WALs left by a previous run
    // are opened now so their pending entries drain.
    let writer_wal_manager = Arc::new(
        WalManager::uniform(writer_wal_config)
            .with_flush_runtime(tokio::runtime::Handle::current())
            .with_max_instances(config.wal.max_instances)
            .with_role("writer"),
    );
    writer::cli::open_existing_writer_wals(&writer_wal_manager).await;
    writer_wal_manager.warn_if_fd_headroom_thin("writer").await;

    // Canonical-type resolver for the typed attribute layout (otel-native-schema
    // layer 4.2a): shared across every table writer the WAL processor creates,
    // so a key resolved for one commit group is cached for the next. Mirrors
    // the standalone writer binary's wiring (`writer::cli`) -- the monolith is
    // an independent wiring and does not inherit it for free.
    let writer_type_authority = Arc::new(common::schema::type_authority::TypeAuthority::new(
        router_bootstrap.catalog().clone(),
        common::schema_registry::SchemaResolver::new(router_bootstrap.catalog().clone()),
        Arc::new(config.clone()),
    ));

    // Create Iceberg-based Flight ingestion service with CatalogManager
    let writer_flight_service = IcebergWriterFlightService::with_type_authority(
        catalog_manager.clone(),
        writer_wal_manager.clone(),
        &config.writer,
        writer_type_authority,
    );

    // Seed the ingest-id dedup cache from WAL entries a previous run left on
    // disk, so a restart does not reopen a window an acceptor resend could
    // exploit (#1734 step 2). Must run after `open_existing_writer_wals`.
    writer_flight_service.rebuild_ingest_dedup_from_wal().await;

    // Start background WAL processing for Iceberg writes
    let writer_bg_handle = writer_flight_service.start_background_processing();

    // Converge every registered tenant/dataset on its enabled signal tables.
    // The standalone writer binary and this one are independent wirings, so
    // monolithic mode does not inherit this for free.
    let writer_reconciler_handle = writer_flight_service.start_table_reconciler();

    // Initialize Writer service bootstrap for catalog-based discovery
    // This registers the Writer with Storage capability so the Acceptor can discover it
    let writer_bootstrap = router_bootstrap
        .register_writer_peer(writer_flight_addr, writer_identity)
        .await
        .context("Failed to initialize writer service bootstrap")?;
    tracing::info!(
        "Writer service registered with ID: {}",
        writer_bootstrap.service_id()
    );

    // Initialize Querier service bootstrap for catalog-based discovery
    let querier_bootstrap = router_bootstrap
        .register_peer(ServiceType::Querier, querier_flight_addr)
        .await
        .context("Failed to initialize querier service bootstrap")?;

    // Periodically flush attribute query-demand counters (epic #737, #733)
    // into the catalog's advisory `attribute_stats` table.
    let _demand_flusher = common::attr_demand::spawn_flusher(
        Arc::new(querier_bootstrap.catalog().clone()),
        std::time::Duration::from_secs(60),
    );

    // Create Flight transport and register querier with QueryExecution capability
    let querier_flight_transport = Arc::new(InMemoryFlightTransport::new(querier_bootstrap));
    let querier_service_id = querier_flight_transport
        .register_flight_service(
            ServiceType::Querier,
            querier_flight_addr.ip().to_string(),
            querier_flight_addr.port(),
            vec![ServiceCapability::QueryExecution],
        )
        .await
        .map_err(|e| anyhow::anyhow!("Failed to register querier Flight service: {e}"))?;
    tracing::info!("Querier Flight service registered with ID: {querier_service_id}");

    let state = RouterAppState::new_with_flight_transport(
        router_bootstrap.catalog().clone(),
        config.clone(),
        (*querier_flight_transport).clone(),
    );

    if let Some(discovery) = &config.discovery {
        let poll_interval = discovery.poll_interval;
        state
            .service_registry()
            .start_background_polling(poll_interval)
            .await;
        tracing::info!(
            "Started service registry background polling with interval: {poll_interval:?}"
        );
    }

    // Create QuerierFlightService with shared CatalogManager for per-tenant catalog support.
    let querier_flight_service = QuerierFlightService::new_with_catalog_manager(
        querier_flight_transport.clone(),
        catalog_manager.clone(),
        config.querier.clone(),
    )
    .await
    .context("Failed to create querier flight service")?;

    // Initialize compactor service (optional, controlled by config)
    let compactor_handle = if let Some((flight, metrics)) = compactor_listeners {
        tracing::info!("Compactor enabled, initializing service");

        // Register with the real Flight address so operators can reach the
        // compactor's do_action control surface through the router ops API.
        let compactor_bootstrap = router_bootstrap
            .register_peer(ServiceType::Compactor, compactor_flight_addr)
            .await
            .context("Failed to initialize compactor service bootstrap")?;

        tracing::info!(
            "Compactor service registered with ID: {} (Flight: {compactor_flight_addr})",
            compactor_bootstrap.service_id()
        );

        // Full compactor assembly shared with the standalone binary:
        // planner, executor, leases, retention enforcement, orphan cleanup.
        let compactor_service = CompactorService::new(
            &config,
            catalog_manager.clone(),
            Arc::new(compactor_bootstrap.catalog().clone()),
            compactor_bootstrap.service_id(),
        )
        .context("Failed to assemble compactor service")?;

        let compactor_flight_service = compactor_service.flight_service();
        let compactor_flight_auth = config
            .auth
            .internal_service_key
            .clone()
            .map(common::flight::auth::FlightAuthInterceptor::internal_only);
        // The blanket "Flight ports are UNAUTHENTICATED" startup warning
        // below covers this port too ([auth].internal_service_key gates all
        // in-process Flight servers identically).
        backends.flight(
            "Compactor Flight",
            flight,
            compactor_flight_service,
            compactor_flight_auth,
        );
        if let Some(listener) = metrics {
            let state = compactor_service.observability_state(compactor_bootstrap.service_id());
            backends.spawn("Compactor metrics", |stop| async move {
                axum::serve(listener, compactor::http::router(state))
                    .with_graceful_shutdown(async {
                        let _ = stop.await;
                    })
                    .await?;
                Ok(())
            });
        }

        // The full lifecycle loop: compaction planning AND execution,
        // stale-lease expiry, retention enforcement (partition drops +
        // snapshot expiration), and orphan cleanup. The previous wiring ran
        // only the planner, so monolithic deployments never enforced
        // retention (issue #959).
        let lifecycle = tokio::spawn(compactor_service.run_lifecycle_loop());

        Some((lifecycle, compactor_bootstrap))
    } else {
        tracing::info!("Compactor disabled in configuration");
        None
    };

    // Initialize shared acceptor resources for both gRPC and HTTP servers.
    // ACCEPTOR_WAL_DIR override wins, otherwise [wal].wal_dir + "/acceptor".
    let wal_dir = config.wal.wal_dir_for_service(
        "acceptor",
        std::env::var("ACCEPTOR_WAL_DIR").ok().map(Into::into),
    );
    let acceptor_bootstrap = router_bootstrap
        .register_peer(ServiceType::Acceptor, grpc_addr)
        .await
        .context("Failed to initialize acceptor service bootstrap")?;
    let acceptor_resources = init_acceptor_resources_with_bootstrap(acceptor_bootstrap, wal_dir)
        .await
        .context("Failed to initialize acceptor resources")?;

    // Clone resources for both servers (all fields are Arcs, cheap to clone)
    let grpc_resources = acceptor_resources.clone();
    let http_resources = acceptor_resources.clone();

    // Start OTLP/gRPC server
    let grpc_config = GrpcAcceptorConfig {
        addr: grpc_addr,
        resources: grpc_resources,
        max_decoding_message_size: config.acceptor.max_request_body_bytes as usize,
    };
    ingress.spawn("OTLP/gRPC", |stop| {
        serve_otlp_grpc_on(
            grpc_listener,
            grpc_config,
            otlp_grpc_init_tx,
            stop,
            otlp_grpc_stopped_tx,
        )
    });

    // Start OTLP/HTTP server (with Prometheus remote_write support)
    let http_config = HttpAcceptorConfig {
        addr: http_addr,
        flight_transport: http_resources.flight_transport,
        wal_manager: http_resources.wal_manager,
        authenticator: http_resources.authenticator,
        rate_limiter: http_resources.rate_limiter,
        storage_usage: http_resources.storage_usage,
        processor_registry: http_resources.processor_registry,
        retry_dedup: http_resources.retry_dedup,
        attribute_limits: http_resources.attribute_limits,
        type_snapshots: http_resources.type_snapshots,
        max_request_body_bytes: config.acceptor.max_request_body_bytes as usize,
    };
    ingress.spawn("OTLP/HTTP", |stop| {
        serve_otlp_http_on(
            http_listener,
            http_config,
            otlp_http_init_tx,
            stop,
            otlp_http_stopped_tx,
        )
    });

    // Start HTTP router
    let app = create_router(state.clone());
    ingress.spawn("HTTP router", |stop| async move {
        axum::serve(api_listener, app.into_make_service())
            .with_graceful_shutdown(async {
                let _ = stop.await;
            })
            .await?;
        Ok(())
    });

    // Flight authentication (shared across the router/querier/writer
    // Flight servers when [auth].internal_service_key is configured)
    let internal_service_key = config.auth.internal_service_key.clone();
    if internal_service_key.is_none() {
        tracing::warn!(
            "Flight ports are UNAUTHENTICATED ([auth].internal_service_key is not set); \
             they must be restricted to a trusted network"
        );
        router::cli::warn_unsigned_cursors();
    }
    let tenant_flight_auth = internal_service_key.clone().map(|key| {
        common::flight::auth::FlightAuthInterceptor::new(
            Arc::clone(&acceptor_resources.authenticator),
            key,
        )
    });
    let internal_flight_auth =
        internal_service_key.map(common::flight::auth::FlightAuthInterceptor::internal_only);

    ingress.flight(
        "Router Flight",
        router_listener,
        create_flight_service(state),
        tenant_flight_auth.clone(),
    );
    backends.flight(
        "Writer Flight",
        writer_listener,
        writer_flight_service,
        internal_flight_auth,
    );
    backends.flight(
        "Querier Flight",
        querier_listener,
        querier_flight_service,
        tenant_flight_auth,
    );

    let result = listeners::supervise(
        &mut ingress,
        &mut backends,
        async {
            tokio::try_join!(otlp_grpc_init_rx, otlp_http_init_rx)
                .context("OTLP initialization failed")?;
            Ok(())
        },
        shutdown.recv(),
    )
    .await;

    // Shutdown compactor first (if it was running)
    if let Some((lifecycle, compactor_bootstrap)) = compactor_handle {
        tracing::info!("Stopping compactor tasks");
        lifecycle.abort();
        let _ = lifecycle.await;

        if let Err(e) = compactor_bootstrap.shutdown().await {
            tracing::error!("Failed to shutdown compactor service bootstrap: {e}");
        }
    }

    // Graceful deregistration using service bootstrap
    if let Err(e) = router_bootstrap.shutdown().await {
        tracing::error!("Failed to shutdown router service bootstrap: {e}");
    }
    if let Err(e) = writer_bootstrap.shutdown().await {
        tracing::error!("Failed to shutdown writer service bootstrap: {e}");
    }

    if let Err(e) = querier_flight_transport.stop_registration().await {
        tracing::error!("Failed to unregister querier: {e}");
    }
    if let Err(e) = acceptor_resources
        .flight_transport
        .stop_registration()
        .await
    {
        tracing::error!("Failed to unregister acceptor: {e}");
    }

    // Stop background WAL processing task to release Arc<Wal> reference
    tracing::info!("Stopping background WAL processing task");
    writer_bg_handle.abort();
    let _ = writer_bg_handle.await;
    writer_reconciler_handle.abort();
    let _ = writer_reconciler_handle.await;

    let acceptor_flush = acceptor_resources
        .wal_manager
        .flush_all()
        .await
        .context("Failed to flush acceptor WALs during shutdown");
    let writer_flush = writer_wal_manager
        .flush_all()
        .await
        .context("Failed to flush Writer WALs during shutdown");

    if acceptor_flush.is_ok() && writer_flush.is_ok() {
        tracing::info!("Flushed acceptor and writer WALs");
    }
    if let Some(telemetry) = _telemetry {
        telemetry.shutdown();
    }

    result.and(acceptor_flush).and(writer_flush)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[tokio::test]
    async fn default_monolith_shares_bootstrap_credentials_and_service_registrations() {
        let config = common::config::Configuration::default();
        let addr = |port| SocketAddr::from(([127, 0, 0, 1], port));
        let router =
            ServiceBootstrap::from_bind_addr(config.clone(), ServiceType::Router, addr(50053))
                .await
                .unwrap();
        let key = common::bootstrap::bootstrap_default_tenant(router.catalog(), &config)
            .await
            .unwrap()
            .unwrap();
        let writer_root = tempfile::tempdir().unwrap();
        let writer = router
            .register_writer_peer(
                addr(50051),
                common::service_bootstrap::WriterIdentity::open(writer_root.path()).unwrap(),
            )
            .await
            .unwrap();
        let querier = router
            .register_peer(ServiceType::Querier, addr(50054))
            .await
            .unwrap();
        let compactor = router
            .register_peer(ServiceType::Compactor, addr(50055))
            .await
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let acceptor = router
            .register_peer(ServiceType::Acceptor, addr(4317))
            .await
            .unwrap();
        let resources = init_acceptor_resources_with_bootstrap(acceptor, dir.path().into())
            .await
            .unwrap();
        resources
            .authenticator
            .authenticate(&key, "default", Some("default"))
            .await
            .unwrap();
        for (capability, peer) in [
            (ServiceCapability::Storage, &writer),
            (ServiceCapability::QueryExecution, &querier),
            (ServiceCapability::StorageMaintenance, &compactor),
        ] {
            let peers = resources
                .flight_transport
                .discover_services_by_capability(capability)
                .await;
            assert_eq!(peers.len(), 1);
            assert_eq!(peers[0].service_id, peer.service_id());
            assert!(
                peer.catalog()
                    .get_tenant("default")
                    .await
                    .unwrap()
                    .is_some()
            );
        }
        writer.shutdown().await.unwrap();
        assert!(
            router
                .discover_services_by_capability(ServiceCapability::Storage)
                .await
                .unwrap()
                .is_empty()
        );
    }

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(args).unwrap_or_else(|e| panic!("parse {args:?}: {e}"))
    }

    #[test]
    fn no_subcommand_is_the_monolith() {
        let cli = parse(&["signaldb"]);
        assert!(cli.command.is_none());
        assert!(matches!(
            cli.command.unwrap_or_default(),
            SignalDbCommands::Common(CommonCommands::Start)
        ));
    }

    #[test]
    fn monolith_common_commands_still_parse() {
        assert!(matches!(
            parse(&["signaldb", "config", "--json"]).command,
            Some(SignalDbCommands::Common(CommonCommands::Config {
                json: true
            }))
        ));
        assert!(matches!(
            parse(&["signaldb", "validate"]).command,
            Some(SignalDbCommands::Common(CommonCommands::Validate))
        ));
    }

    #[test]
    fn service_subcommand_selects_that_service() {
        assert!(matches!(
            parse(&["signaldb", "router", "--config", "x.toml"]).command,
            Some(SignalDbCommands::Router(_))
        ));
        assert!(matches!(
            parse(&["signaldb", "writer"]).command,
            Some(SignalDbCommands::Writer(_))
        ));
        assert!(matches!(
            parse(&["signaldb", "querier"]).command,
            Some(SignalDbCommands::Querier(_))
        ));
        assert!(matches!(
            parse(&["signaldb", "compactor"]).command,
            Some(SignalDbCommands::Compactor(_))
        ));
        assert!(matches!(
            parse(&["signaldb", "mcp", "--stdio"]).command,
            Some(SignalDbCommands::Mcp(_))
        ));
    }

    #[test]
    fn wal_dead_letter_subcommand_parses() {
        // Unlike the other service subcommands, `wal` has no default: it
        // always needs `dead-letter <list|replay|purge>` plus the WAL
        // location, so the full invocation is exercised here rather than in
        // `service_subcommand_selects_that_service`.
        assert!(matches!(
            parse(&[
                "signaldb",
                "wal",
                "dead-letter",
                "list",
                "--wal-dir",
                "/data/wal/acceptor",
                "--tenant",
                "acme",
                "--dataset",
                "production",
                "--signal",
                "metrics",
            ])
            .command,
            Some(SignalDbCommands::Wal(_))
        ));
    }

    #[test]
    fn shared_options_work_before_and_after_the_service_name() {
        let before = parse(&["signaldb", "--config", "x.toml", "-v", "router"]);
        let after = parse(&["signaldb", "router", "--config", "x.toml", "-v"]);
        for cli in [before, after] {
            assert_eq!(
                cli.common.config.as_deref(),
                Some(std::path::Path::new("x.toml"))
            );
            assert!(cli.common.verbose);
            assert!(matches!(cli.command, Some(SignalDbCommands::Router(_))));
        }
    }

    #[test]
    fn service_flags_and_common_commands_nest_under_the_service() {
        let cli = parse(&["signaldb", "acceptor", "--grpc-port", "4319", "validate"]);
        let Some(SignalDbCommands::Acceptor(args)) = cli.command else {
            panic!("expected acceptor");
        };
        assert_eq!(args.grpc_port, 4319);
        assert!(matches!(
            args.command,
            Some(acceptor::cli::AcceptorCommands::Common(
                CommonCommands::Validate
            ))
        ));
    }

    #[test]
    fn unknown_subcommand_is_a_usage_error() {
        let err = Cli::try_parse_from(["signaldb", "frobnicate"]).unwrap_err();
        assert_eq!(err.kind(), clap::error::ErrorKind::InvalidSubcommand);
    }

    #[test]
    fn help_lists_every_service_and_service_help_is_its_own() {
        let top = Cli::command().render_long_help().to_string();
        for svc in [
            "acceptor",
            "router",
            "writer",
            "querier",
            "compactor",
            "mcp",
        ] {
            assert!(
                top.contains(&format!("\n  {svc}")),
                "top-level help lacks {svc}:\n{top}"
            );
        }
        // Global options reach the subcommands only once the command is
        // built (which the parser does implicitly).
        let mut cmd = Cli::command();
        cmd.build();
        let acceptor = cmd
            .find_subcommand_mut("acceptor")
            .expect("acceptor subcommand")
            .render_long_help()
            .to_string();
        for flag in [
            "--grpc-port",
            "--http-port",
            "--bind",
            "--wal-dir",
            "--config",
        ] {
            assert!(
                acceptor.contains(flag),
                "acceptor help lacks {flag}:\n{acceptor}"
            );
        }
        assert!(
            !acceptor.contains("--flight-port"),
            "acceptor help leaks router flags"
        );
    }
}

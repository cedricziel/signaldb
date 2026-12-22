use crate::QuerierFlightService;
use anyhow::Context;
use clap::Subcommand;
use common::CatalogManager;
use common::cli::{CommonArgs, CommonCommands, utils};
use common::flight::transport::{InMemoryFlightTransport, ServiceCapability};
use common::service_bootstrap::{ServiceBootstrap, ServiceType};
use common::shutdown::ShutdownSignal;
use std::sync::Arc;
use tempo_api::tempopb::querier_server::QuerierServer;
use tonic::transport::Server;

/// Command-line arguments of the `querier` subcommand (`signaldb querier`).
#[derive(clap::Args, Debug)]
pub struct Args {
    #[command(subcommand)]
    pub command: Option<QuerierCommands>,

    #[arg(long, help = "Arrow Flight server port", default_value = "50054")]
    pub flight_port: u16,

    #[arg(long, help = "Bind address for servers", default_value = "0.0.0.0")]
    pub bind: String,
}

#[derive(Subcommand, Debug)]
pub enum QuerierCommands {
    #[command(flatten)]
    Common(CommonCommands),
}

impl Default for QuerierCommands {
    fn default() -> Self {
        Self::Common(CommonCommands::Start)
    }
}

/// Run the `querier` service with the shared options and its own arguments.
pub async fn run(common: &CommonArgs, args: Args) -> anyhow::Result<()> {
    // Load configuration
    let config = utils::load_config(common.config.as_ref())?;
    // Standalone services need shared discovery/catalog backends; the
    // in-memory defaults only make sense in monolithic mode (issue #554).
    config.validate_for_distributed("querier")?;

    // Handle common commands that don't require starting the service
    let command = args.command.unwrap_or_default();
    let QuerierCommands::Common(ref common_cmd) = command;
    if utils::handle_common_command(common_cmd, &config).await? {
        return Ok(()); // Command handled, exit early
    }

    // Initialize self-monitoring telemetry first so the OTel bridge layers
    // can be attached to the tracing subscriber, then initialize logging.
    let (telemetry, telemetry_error) =
        match common::self_monitoring::init_telemetry(&config, "signaldb-querier") {
            Ok(t) => (t, None),
            Err(e) => (None, Some(e)),
        };
    utils::init_logging(common, telemetry.as_ref());
    if let Some(e) = telemetry_error {
        tracing::warn!(error = %e, "Self-monitoring init failed, continuing without it");
    } else if let Some(ref t) = telemetry {
        tracing::info!(
            sampler = %t.sampler_description(),
            "Self-monitoring telemetry initialized"
        );
    }
    let _telemetry = telemetry;

    let _profiling = match common::self_monitoring::init_profiling(&config, "signaldb-querier") {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!(error = %e, "Profiling init failed, continuing without it");
            None
        }
    };

    let bind_ip = args
        .bind
        .parse::<std::net::IpAddr>()
        .context("Invalid bind address")?;
    let flight_addr = std::net::SocketAddr::new(bind_ip, args.flight_port);

    // Initialize service bootstrap for catalog-based discovery
    let service_bootstrap =
        ServiceBootstrap::from_bind_addr(config.clone(), ServiceType::Querier, flight_addr)
            .await
            .context("Failed to initialize service bootstrap")?;

    // Keep a handle on the SQL catalog for Flight authentication before the
    // bootstrap moves into the transport
    let sql_catalog = Arc::new(service_bootstrap.catalog().clone());

    // Periodically flush attribute query-demand counters (epic #737, #733)
    // into the catalog's advisory `attribute_stats` table.
    let _demand_flusher =
        common::attr_demand::spawn_flusher(sql_catalog.clone(), std::time::Duration::from_secs(60));

    // Create Flight transport and register this querier's Flight service
    let flight_transport = Arc::new(InMemoryFlightTransport::new(service_bootstrap));

    // Register this querier's Flight service with its capabilities
    let service_id = flight_transport
        .register_flight_service(
            ServiceType::Querier,
            flight_addr.ip().to_string(),
            flight_addr.port(),
            vec![ServiceCapability::QueryExecution],
        )
        .await
        .map_err(|e| anyhow::anyhow!("Failed to register Flight service: {}", e))?;

    tracing::info!(service_id = %service_id, "Querier Flight service registered");

    // Create shared catalog manager, attaching the SQL catalog as the tenant
    // source so admin-API (database) tenants are registered for querying
    // alongside config-defined ones.
    let catalog_manager = Arc::new(
        CatalogManager::new(config.clone())
            .await
            .context("Failed to create catalog manager")?
            .with_tenant_source(sql_catalog.clone()),
    );

    // Create Flight query service with CatalogManager for per-tenant catalog support
    tracing::info!(
        memory_limit_mb = ?config.querier.memory_limit_mb,
        max_concurrent_queries_per_tenant = config.querier.max_concurrent_queries_per_tenant,
        query_timeout = ?config.querier.query_timeout,
        max_sql_rows = config.querier.max_sql_rows,
        max_search_limit = config.querier.max_search_limit,
        batch_size = config.querier.datafusion.batch_size,
        sort_spill_reservation_mb = config.querier.datafusion.sort_spill_reservation_mb,
        target_partitions = config.querier.datafusion.target_partitions,
        "Querier resource limits"
    );
    let flight_service = QuerierFlightService::new_with_catalog_manager(
        flight_transport.clone(),
        catalog_manager,
        config.querier.clone(),
    )
    .await
    .context("Failed to create querier flight service with CatalogManager")?;
    let shutdown =
        ShutdownSignal::install().context("Failed to install shutdown signal handlers")?;
    tracing::info!(address = %flight_addr, "Starting Flight query service");
    let flight_auth = config.auth.internal_service_key.clone().map(|key| {
        let authenticator = Arc::new(common::auth::Authenticator::new(
            config.auth.clone(),
            sql_catalog,
        ));
        common::flight::auth::FlightAuthInterceptor::new(authenticator, key)
    });
    if flight_auth.is_none() {
        tracing::warn!(
            "Flight port is UNAUTHENTICATED ([auth].internal_service_key is not set); \
             it must be restricted to a trusted network"
        );
    }
    // Serve Tempo's internal querier gRPC protocol on the same port as
    // Flight, so a Tempo query-frontend can use SignalDB as a querier.
    let tempo_querier = flight_service.tempo_querier();
    let flight_handle = tokio::spawn(async move {
        let serve = match flight_auth {
            Some(interceptor) => {
                let tempo_interceptor = interceptor.clone();
                Server::builder()
                    .add_service(common::flight::flight_service_server_with_interceptor(
                        flight_service,
                        move |req| interceptor.intercept(req),
                    ))
                    .add_service(QuerierServer::with_interceptor(tempo_querier, move |req| {
                        tempo_interceptor.intercept(req)
                    }))
                    .serve(flight_addr)
                    .await
            }
            None => {
                Server::builder()
                    .add_service(common::flight::flight_service_server(flight_service))
                    .add_service(QuerierServer::new(tempo_querier))
                    .serve(flight_addr)
                    .await
            }
        };
        if let Err(e) = serve {
            tracing::error!(error = %e, "Flight server exited with error");
        }
    });

    // Await shutdown signal
    shutdown.recv().await;
    tracing::info!("Shutting down querier service");

    // Graceful shutdown: unregister Flight service
    flight_transport
        .unregister_service(service_id)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to unregister Flight service: {}", e))?;

    // Note: ServiceBootstrap shutdown is handled via drop impl when flight_transport is dropped

    if let Some(telemetry) = _telemetry {
        telemetry.shutdown();
    }

    flight_handle.abort();

    Ok(())
}

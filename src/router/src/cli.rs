use crate::{RouterAppState, create_flight_service, create_router};
use anyhow::{Context, Result};
use clap::Subcommand;
use common::cli::{CommonArgs, CommonCommands, utils};
use common::flight::transport::InMemoryFlightTransport;
use common::service_bootstrap::{ServiceBootstrap, ServiceType};
use std::net::SocketAddr;
use tokio::sync::oneshot;
use tonic::transport::Server;

/// Command-line arguments of the `router` subcommand (`signaldb router`).
#[derive(clap::Args, Debug)]
pub struct Args {
    #[command(subcommand)]
    pub command: Option<RouterCommands>,

    #[arg(long, help = "Arrow Flight server port", default_value = "50053")]
    pub flight_port: u16,

    #[arg(long, help = "HTTP API server port", default_value = "3000")]
    pub http_port: u16,

    #[arg(long, help = "Bind address for servers", default_value = "0.0.0.0")]
    pub bind: String,
}

#[derive(Subcommand, Debug)]
pub enum RouterCommands {
    #[command(flatten)]
    Common(CommonCommands),
}

impl Default for RouterCommands {
    fn default() -> Self {
        Self::Common(CommonCommands::Start)
    }
}

/// Run the `router` service with the shared options and its own arguments.
pub async fn run(common: &CommonArgs, args: Args) -> Result<()> {
    // Load application configuration
    let config = utils::load_config(common.config.as_ref())?;
    // Standalone services need shared discovery/catalog backends; the
    // in-memory defaults only make sense in monolithic mode (issue #554).
    config.validate_for_distributed("router")?;

    // Handle common commands that don't require starting the service
    let command = args.command.unwrap_or_default();
    let RouterCommands::Common(ref common_cmd) = command;
    if utils::handle_common_command(common_cmd, &config).await? {
        return Ok(()); // Command handled, exit early
    }

    // Initialize self-monitoring telemetry first so the OTel bridge layers
    // can be attached to the tracing subscriber, then initialize logging.
    let (telemetry, telemetry_error) =
        match common::self_monitoring::init_telemetry(&config, "signaldb-router") {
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

    let _profiling = match common::self_monitoring::init_profiling(&config, "signaldb-router") {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!(error = %e, "Profiling init failed, continuing without it");
            None
        }
    };

    tracing::info!("Starting SignalDB Router Service");

    // Use CLI-provided ports or defaults
    let bind_ip = args
        .bind
        .parse::<std::net::IpAddr>()
        .context("Invalid bind address")?;
    let flight_addr = SocketAddr::new(bind_ip, args.flight_port);
    let http_addr = SocketAddr::new(bind_ip, args.http_port);

    // Initialize router service bootstrap for catalog-based discovery
    let router_bootstrap =
        ServiceBootstrap::from_bind_addr(config.clone(), ServiceType::Router, flight_addr)
            .await
            .context("Failed to initialize router service bootstrap")?;

    router_bootstrap
        .catalog()
        .sync_config_tenants(&config.auth)
        .await
        .context("Failed to sync config tenants to catalog")?;
    tracing::info!(
        tenant_count = config.auth.tenants.len(),
        "Synced config tenants to catalog"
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
        tracing::info!(
            count = materialized,
            "Materialized missing default dataset rows"
        );
    }

    // Provision/reconcile the read-only demo account (change: demo-mode), if
    // configured. Runs after tenant sync so `[demo].tenant_id` exists.
    // Failure logs and continues rather than blocking startup.
    if let Err(error) =
        common::bootstrap::provision_demo_user(router_bootstrap.catalog(), &config).await
    {
        tracing::error!(error = %error, "Failed to provision demo account");
    }

    // Create router state with catalog access and configuration
    let (state, transport) = standalone_state(router_bootstrap, config.clone());

    // Start background service discovery polling
    if let Some(discovery) = &config.discovery {
        let poll_interval = discovery.poll_interval;
        state
            .service_registry()
            .start_background_polling(poll_interval)
            .await;
        tracing::info!(interval = ?poll_interval, "Started service registry background polling");
    }

    tracing::info!("Router service registered with catalog");

    // Create HTTP router
    let app = create_router(state.clone());
    let (http_shutdown_tx, http_shutdown_rx) = oneshot::channel::<()>();
    let http_handle = tokio::spawn(async move {
        tracing::info!(address = %http_addr, "Starting HTTP router");
        let listener = tokio::net::TcpListener::bind(http_addr)
            .await
            .expect("Failed to bind HTTP router");
        axum::serve(listener, app.into_make_service())
            .with_graceful_shutdown(async {
                http_shutdown_rx.await.ok();
                tracing::info!("HTTP router shutting down gracefully");
            })
            .await
            .expect("HTTP router error");
    });

    // Start Flight service
    let flight_auth = state.config().auth.internal_service_key.clone().map(|key| {
        common::flight::auth::FlightAuthInterceptor::new(state.authenticator().clone(), key)
    });
    if flight_auth.is_none() {
        tracing::warn!(
            "Flight port is UNAUTHENTICATED ([auth].internal_service_key is not set); \
             it must be restricted to a trusted network"
        );
        warn_unsigned_cursors();
    }
    let flight_service = create_flight_service(state);
    let (flight_shutdown_tx, flight_shutdown_rx) = oneshot::channel::<()>();
    let flight_handle = tokio::spawn(async move {
        let shutdown = async {
            let _ = flight_shutdown_rx.await;
        };
        tracing::info!(address = %flight_addr, "Starting Flight service");

        let serve = match flight_auth {
            Some(interceptor) => {
                Server::builder()
                    .add_service(common::flight::flight_service_server_with_interceptor(
                        flight_service,
                        move |req| interceptor.intercept(req),
                    ))
                    .serve_with_shutdown(flight_addr, shutdown)
                    .await
            }
            None => {
                Server::builder()
                    .add_service(common::flight::flight_service_server(flight_service))
                    .serve_with_shutdown(flight_addr, shutdown)
                    .await
            }
        };
        match serve {
            Ok(_) => tracing::info!("Flight service stopped"),
            Err(e) => tracing::error!(error = %e, "Flight service error"),
        }
    });

    let ready = async {
        tracing::info!("Router service started successfully");
        tracing::info!(address = %flight_addr, "Arrow Flight server listening");
        tracing::info!(address = %http_addr, "HTTP API server listening");
        std::future::pending::<()>().await
    };

    // The first poll of ctrl_c() installs the handler, so poll it before
    // reporting readiness.
    tokio::select! {
        biased;
        result = tokio::signal::ctrl_c() => {
            result.context("Failed to listen for ctrl+c signal")?;
        }
        () = ready => {}
    }

    tracing::info!("Shutting down router service...");

    // Graceful deregistration using service bootstrap
    if let Err(e) = transport.stop_registration().await {
        tracing::error!(error = %e, "Failed to shutdown router service bootstrap");
    }

    let _ = http_shutdown_tx.send(());
    let _ = flight_shutdown_tx.send(());

    // Wait for servers to stop
    let _ = http_handle.await;
    let _ = flight_handle.await;

    if let Some(telemetry) = _telemetry {
        telemetry.shutdown();
    }

    tracing::info!("Router service stopped gracefully");

    Ok(())
}

pub(crate) fn standalone_state(
    bootstrap: ServiceBootstrap,
    config: common::config::Configuration,
) -> (RouterAppState, InMemoryFlightTransport) {
    let catalog = bootstrap.catalog().clone();
    let transport = InMemoryFlightTransport::new(bootstrap);
    let state = RouterAppState::new_with_flight_transport(catalog, config, transport.clone());
    (state, transport)
}

/// The startup warning that, without `[auth].internal_service_key`, Query IR
/// page and tail cursors are only checksummed, not signed.
pub fn warn_unsigned_cursors() {
    tracing::warn!(
        "Query IR page and tail cursors are unsigned ([auth].internal_service_key is \
         not set); a client can edit one to reset its walk budget or lifetime"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn standalone_transport_deregisters_only_the_router() {
        let bootstrap = ServiceBootstrap::new_for_test(ServiceType::Router, "127.0.0.1:50053")
            .await
            .unwrap();
        let (state, transport) = standalone_state(bootstrap, Default::default());
        let querier = ServiceBootstrap::new_for_test_with_catalog(
            state.catalog().clone(),
            ServiceType::Querier,
            "127.0.0.1:50054",
        )
        .await
        .unwrap();
        assert_eq!(state.catalog().list_ingesters().await.unwrap().len(), 2);
        transport.stop_registration().await.unwrap();
        let remaining = state.catalog().list_ingesters().await.unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].id, querier.service_id());
    }
}

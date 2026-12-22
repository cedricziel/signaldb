//! Separate binary because the application instruments bind to the process meter.
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use arrow_flight::{Ticket, flight_service_server::FlightService};
use common::{
    CatalogManager,
    flight::transport::InMemoryFlightTransport,
    service_bootstrap::{ServiceBootstrap, ServiceType},
};
use opentelemetry_sdk::metrics::{
    InMemoryMetricExporter, SdkMeterProvider,
    data::{AggregatedMetrics, MetricData},
};
use querier::QuerierFlightService;
use tracing_subscriber::prelude::*;

struct Warnings(Arc<AtomicUsize>);
impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Warnings {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target().ends_with("query::trace_index")
            && *event.metadata().level() == tracing::Level::WARN
        {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[tokio::test]
async fn only_bare_lookups_report_the_unseeded_index() -> anyhow::Result<()> {
    let warnings = Arc::new(AtomicUsize::new(0));
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::registry().with(Warnings(warnings.clone())),
    );
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    opentelemetry::global::set_meter_provider(provider.clone());
    let mut config = common::testing::TestConfigBuilder::new()
        .in_memory()
        .with_tenant("acme", "prod")
        .build();
    config.trace_index.enabled = true;
    let manager = Arc::new(CatalogManager::new(config.clone()).await?);
    manager.ensure_table("acme", "prod", "traces").await?;
    let bootstrap =
        ServiceBootstrap::new(config.clone(), ServiceType::Querier, "localhost:0".into()).await?;
    let service = QuerierFlightService::new_with_catalog_manager(
        Arc::new(InMemoryFlightTransport::new(bootstrap)),
        manager,
        config.querier,
    )
    .await?;
    for hints in [":1:2", ":1:", "::2", ""] {
        let request =
            tonic::Request::new(Ticket::new(format!("find_trace:acme:prod:abc123{hints}")));
        let status = service
            .do_get(request)
            .await
            .err()
            .expect("empty traces table");
        assert_eq!(status.code(), tonic::Code::NotFound, "{status}");
    }
    assert_eq!(warnings.load(Ordering::Relaxed), 1);
    provider.force_flush()?;
    let mut count = 0;
    for resource in exporter.get_finished_metrics()? {
        for scope in resource.scope_metrics() {
            for metric in scope.metrics() {
                if let (
                    "signaldb.query.trace_index_fallbacks",
                    AggregatedMetrics::U64(MetricData::Sum(sum)),
                ) = (metric.name(), metric.data())
                {
                    count += sum.data_points().map(|p| p.value()).sum::<u64>();
                }
            }
        }
    }
    assert_eq!(count, 1);
    Ok(())
}

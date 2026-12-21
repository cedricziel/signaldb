//! # OTLP gRPC Services
//!
//! The four generated `tonic` service implementations
//! (`{Trace,Log,Metric,Profile}Service`) the acceptor's gRPC server
//! exposes. Each delegates to the shared export policy to check the
//! `TenantContext` supplied by [`crate::middleware::GrpcAuthLayer`],
//! enforce signal write scope, per-tenant rate limits and
//! storage quotas, delegate to the matching `crate::handler` for WAL
//! durability + Flight forward, classify the result into the right gRPC
//! status (`INVALID_ARGUMENT` vs `UNAVAILABLE`, see
//! `crate::handler::IngestError`), and record self-monitoring RPC metrics.
//! Each `*HandlerTrait` exists so tests can substitute a fake handler
//! without a real WAL/Flight transport.

pub mod otlp_log_service;
pub mod otlp_metric_service;
pub mod otlp_profile_service;
pub mod otlp_trace_service;

use common::auth::TenantContext;
use common::ratelimit::TenantRateLimiter;
use common::schema::type_authority::TypeSnapshots;
use common::self_monitoring::{self, AppMetrics};
use common::storage_usage::StorageUsageTracker;
use opentelemetry::{KeyValue, metrics::Counter};
use std::sync::Arc;
use tonic::{Request, Response, Status};

use crate::handler::IngestError;
use crate::middleware::get_tenant_context;
use crate::type_warning::{OffTypeAttributes, WithOffTypeWarning, off_type_warning};

trait ExportRequest: prost::Message + OffTypeAttributes {
    const SIGNAL: &'static str;
    const SERVICE: &'static str;
    // The trace endpoint historically reports "trace" in client errors.
    const ERROR_LABEL: &'static str = Self::SIGNAL;
    fn item_count(&self) -> u64;
    fn counter(metrics: &AppMetrics) -> &Counter<u64>;
}

#[derive(Default)]
struct ExportPolicy {
    rate_limiter: Option<Arc<TenantRateLimiter>>,
    storage_quota: Option<Arc<StorageUsageTracker>>,
    type_snapshots: Option<Arc<TypeSnapshots>>,
}

impl ExportPolicy {
    async fn export<Req: ExportRequest, Resp: WithOffTypeWarning>(
        &self,
        request: Request<Req>,
        handle: impl AsyncFnOnce(&TenantContext, Req) -> Result<(), IngestError>,
    ) -> Result<Response<Resp>, Status> {
        let tenant = get_tenant_context(&request)?;
        if !tenant.can_ingest(Req::SIGNAL) {
            return Err(Status::permission_denied(format!(
                "API key requires scope '{}:write'",
                Req::SIGNAL
            )));
        }
        let request = request.into_inner();
        if let Some(limiter) = &self.rate_limiter {
            limiter
                .check_ingest(&tenant.tenant_id, request.encoded_len())
                .map_err(|e| {
                    self_monitoring::record_rate_limit_rejection("otlp_grpc", e.kind.as_str());
                    Status::resource_exhausted(e.to_string())
                })?;
        }
        if let Some(quota) = &self.storage_quota {
            quota
                .check_ingest(&tenant.tenant_id)
                .map_err(|e| Status::resource_exhausted(e.to_string()))?;
        }

        let count = request.item_count();
        let start = std::time::Instant::now();
        let warning =
            off_type_warning(self.type_snapshots.as_ref(), &tenant, Req::SIGNAL, &request);

        // Neither the handler nor the RPC counters should feed the system
        // tenant's own telemetry back into its export pipeline.
        let result = self_monitoring::maybe_suppress_self_telemetry(
            self_monitoring::is_self_monitoring_tenant(&tenant.tenant_id),
            handle(&tenant, request),
        )
        .await;
        let label = Req::ERROR_LABEL;
        result.map_err(|error| match error {
            IngestError::Invalid(err) => {
                tracing::warn!(error = %err, "Rejecting {label} export: invalid payload");
                Status::invalid_argument(format!("invalid {label} payload: {err:#}"))
            }
            IngestError::Unavailable(err) => {
                tracing::error!(error = %err, "Failed to durably accept {label} export");
                Status::unavailable(format!("failed to durably accept {label} export: {err:#}"))
            }
        })?;

        if !self_monitoring::should_count_tenant(&tenant.tenant_id) {
            return Ok(Response::new(Resp::default()));
        }
        let metrics = self_monitoring::app_metrics();
        metrics.rpc_server_duration.record(
            start.elapsed().as_secs_f64() * 1000.0,
            &[
                KeyValue::new("rpc.system", "grpc"),
                KeyValue::new("rpc.service", Req::SERVICE),
                KeyValue::new("rpc.method", "Export"),
            ],
        );
        Req::counter(metrics).add(count, &[KeyValue::new("tenant_id", tenant.tenant_id)]);
        Ok(Response::new(Resp::with_off_type_warning(warning)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::collector::logs::v1::{
        ExportLogsServiceRequest, ExportLogsServiceResponse,
    };

    #[tokio::test]
    async fn only_system_exports_suppress_telemetry_during_dispatch() {
        let policy = ExportPolicy::default();
        for (tenant_id, suppressed) in [("_system", true), ("acme", false)] {
            let mut tenant = crate::handler::test_support::test_tenant_context();
            tenant.tenant_id = tenant_id.into();
            let mut request = Request::new(ExportLogsServiceRequest::default());
            request.extensions_mut().insert(tenant);
            let response: Response<ExportLogsServiceResponse> = policy
                .export(request, async |_, _| {
                    assert_eq!(self_monitoring::self_telemetry_suppressed(), suppressed);
                    Ok(())
                })
                .await
                .unwrap();
            assert!(response.into_inner().partial_success.is_none());
            assert!(!self_monitoring::self_telemetry_suppressed());
        }
    }
}

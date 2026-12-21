//! gRPC `TraceService` implementation — see `services` module docs for the
//! shared shape every OTLP signal's gRPC service follows.

use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse, trace_service_server::TraceService,
};
use tonic::{Request, Response, Status};

use crate::handler::IngestError;
use crate::handler::otlp_grpc::TraceHandler;
use common::auth::TenantContext;
use common::ratelimit::TenantRateLimiter;
use common::schema::type_authority::TypeSnapshots;
use common::storage_usage::StorageUsageTracker;
use std::sync::Arc;

#[async_trait::async_trait]
pub trait TraceHandlerTrait {
    async fn handle_grpc_otlp_traces(
        &self,
        tenant_context: &TenantContext,
        request: ExportTraceServiceRequest,
    ) -> Result<(), IngestError>;
}

#[async_trait::async_trait]
impl TraceHandlerTrait for TraceHandler {
    async fn handle_grpc_otlp_traces(
        &self,
        tenant_context: &TenantContext,
        request: ExportTraceServiceRequest,
    ) -> Result<(), IngestError> {
        self.handle_grpc_otlp_traces(tenant_context, request).await
    }
}

pub struct TraceAcceptorService<H: TraceHandlerTrait> {
    handler: H,
    policy: super::ExportPolicy,
}

impl<H: TraceHandlerTrait> TraceAcceptorService<H> {
    pub fn new(handler: H) -> Self {
        Self {
            handler,
            policy: Default::default(),
        }
    }

    /// Enforce per-tenant ingest rate limits on this service.
    pub fn with_rate_limiter(mut self, rate_limiter: Arc<TenantRateLimiter>) -> Self {
        self.policy.rate_limiter = Some(rate_limiter);
        self
    }

    /// Enforce per-tenant storage quotas on this service.
    pub fn with_storage_quota(mut self, storage_quota: Arc<StorageUsageTracker>) -> Self {
        self.policy.storage_quota = Some(storage_quota);
        self
    }

    /// Warn senders of off-type attribute values via `partial_success`.
    pub fn with_type_snapshots(mut self, type_snapshots: Arc<TypeSnapshots>) -> Self {
        self.policy.type_snapshots = Some(type_snapshots);
        self
    }
}

impl super::ExportRequest for ExportTraceServiceRequest {
    const SIGNAL: &'static str = "traces";
    const SERVICE: &'static str = "opentelemetry.proto.collector.trace.v1.TraceService";
    const ERROR_LABEL: &'static str = "trace";
    fn item_count(&self) -> u64 {
        self.resource_spans
            .iter()
            .flat_map(|rs| rs.scope_spans.iter())
            .map(|ss| ss.spans.len() as u64)
            .sum()
    }

    fn counter(
        metrics: &common::self_monitoring::AppMetrics,
    ) -> &opentelemetry::metrics::Counter<u64> {
        &metrics.ingest_spans_received
    }
}

#[tonic::async_trait]
impl<H: TraceHandlerTrait + Send + Sync + 'static> TraceService for TraceAcceptorService<H> {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        self.policy
            .export(request, async |tenant, request| {
                self.handler.handle_grpc_otlp_traces(tenant, request).await
            })
            .await
    }
}

#[cfg(any(test, feature = "testing"))]
#[async_trait::async_trait]
impl TraceHandlerTrait for crate::handler::otlp_grpc::MockTraceHandler {
    async fn handle_grpc_otlp_traces(
        &self,
        tenant_context: &TenantContext,
        request: ExportTraceServiceRequest,
    ) -> Result<(), IngestError> {
        self.handle_grpc_otlp_traces(tenant_context, request).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handler::otlp_grpc::MockTraceHandler;
    use opentelemetry_proto::tonic::{
        common::v1::{AnyValue, KeyValue, any_value::Value},
        resource::v1::Resource,
        trace::v1::{ResourceSpans, ScopeSpans, Span, Status as SpanStatus, span::SpanKind},
    };

    /// Handler that always fails with a WAL/durability error (transient).
    struct FailingTraceHandler;

    #[async_trait::async_trait]
    impl TraceHandlerTrait for FailingTraceHandler {
        async fn handle_grpc_otlp_traces(
            &self,
            _tenant_context: &TenantContext,
            _request: ExportTraceServiceRequest,
        ) -> Result<(), IngestError> {
            Err(IngestError::Unavailable(anyhow::anyhow!("WAL unavailable")))
        }
    }

    /// Handler that always fails with a deterministic conversion error
    /// (finding M3), distinct from [`FailingTraceHandler`]'s transient
    /// failure.
    struct InvalidPayloadTraceHandler;

    #[async_trait::async_trait]
    impl TraceHandlerTrait for InvalidPayloadTraceHandler {
        async fn handle_grpc_otlp_traces(
            &self,
            _tenant_context: &TenantContext,
            _request: ExportTraceServiceRequest,
        ) -> Result<(), IngestError> {
            Err(IngestError::Invalid(anyhow::anyhow!(
                "OTLP to Arrow conversion failed"
            )))
        }
    }

    fn test_tenant_context() -> TenantContext {
        TenantContext {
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

    #[tokio::test]
    async fn export_checks_context_and_signal_scope_before_dispatch() {
        let service = TraceAcceptorService::new(FailingTraceHandler);
        let status = service
            .export(Request::new(ExportTraceServiceRequest::default()))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::Internal);

        let mut request = Request::new(ExportTraceServiceRequest::default());
        let mut tenant = test_tenant_context();
        tenant.api_key_scopes = Some(vec!["logs:write".into()]);
        request.extensions_mut().insert(tenant);
        let status = service.export(request).await.unwrap_err();
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
        assert_eq!(status.message(), "API key requires scope 'traces:write'");
    }

    #[tokio::test]
    async fn export_rejects_with_unavailable_when_write_path_fails() {
        let service = TraceAcceptorService::new(FailingTraceHandler);

        let mut tonic_request = Request::new(ExportTraceServiceRequest::default());
        tonic_request.extensions_mut().insert(test_tenant_context());

        let status = service
            .export(tonic_request)
            .await
            .expect_err("export must fail when data is not durably accepted");

        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert!(status.message().contains("durably accept"));
    }

    #[tokio::test]
    async fn export_rejects_with_invalid_argument_when_conversion_fails() {
        // Finding M3: a deterministic conversion failure must map to
        // INVALID_ARGUMENT (400), not UNAVAILABLE.
        let service = TraceAcceptorService::new(InvalidPayloadTraceHandler);

        let mut tonic_request = Request::new(ExportTraceServiceRequest::default());
        tonic_request.extensions_mut().insert(test_tenant_context());

        let status = service
            .export(tonic_request)
            .await
            .expect_err("export must fail when the payload cannot be converted");

        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert!(status.message().contains("invalid trace payload"));
    }

    /// Handler that always succeeds (rate-limit tests must fail before it).
    struct NoopTraceHandler;

    #[async_trait::async_trait]
    impl TraceHandlerTrait for NoopTraceHandler {
        async fn handle_grpc_otlp_traces(
            &self,
            _tenant_context: &TenantContext,
            _request: ExportTraceServiceRequest,
        ) -> Result<(), IngestError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn export_rejects_with_resource_exhausted_when_rate_limited() {
        use common::config::{AuthConfig, TenantLimits};

        // One request per second: the first export passes, the second is
        // rejected with the gRPC analog of HTTP 429.
        let limiter = Arc::new(TenantRateLimiter::from_auth_config(&AuthConfig {
            default_limits: TenantLimits {
                max_ingest_requests_per_sec: Some(1),
                burst_seconds: 1.0,
                ..Default::default()
            },
            ..Default::default()
        }));
        let service = TraceAcceptorService::new(NoopTraceHandler).with_rate_limiter(limiter);

        let mut first = Request::new(ExportTraceServiceRequest::default());
        first.extensions_mut().insert(test_tenant_context());
        service
            .export(first)
            .await
            .expect("first request is within budget");

        let mut second = Request::new(ExportTraceServiceRequest::default());
        second.extensions_mut().insert(test_tenant_context());
        let status = service
            .export(second)
            .await
            .expect_err("second request must exceed the 1 rps budget");

        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert!(status.message().contains("request rate"));
    }

    #[tokio::test]
    async fn export_rejects_with_resource_exhausted_when_over_storage_quota() {
        use common::config::{AuthConfig, TenantLimits};
        use common::storage_usage::StorageUsageTracker;
        use std::collections::HashMap;

        let tenant_id = test_tenant_context().tenant_id;
        let tracker = Arc::new(StorageUsageTracker::from_auth_config(&AuthConfig {
            default_limits: TenantLimits {
                max_storage_bytes: Some(1_000),
                ..Default::default()
            },
            ..Default::default()
        }));
        let service =
            TraceAcceptorService::new(NoopTraceHandler).with_storage_quota(tracker.clone());

        // Under quota: export passes.
        tracker.replace_all(HashMap::from([(tenant_id.clone(), 999)]));
        let mut under = Request::new(ExportTraceServiceRequest::default());
        under.extensions_mut().insert(test_tenant_context());
        service
            .export(under)
            .await
            .expect("export under quota must pass");

        // Usage refresh reports the tenant at its cap: export is rejected.
        tracker.replace_all(HashMap::from([(tenant_id, 1_000)]));
        let mut over = Request::new(ExportTraceServiceRequest::default());
        over.extensions_mut().insert(test_tenant_context());
        let status = service
            .export(over)
            .await
            .expect_err("export at quota must be rejected");

        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert!(status.message().contains("quota_exceeded"));
    }

    #[tokio::test]
    async fn test_trace_acceptor_service() {
        let mock_handler = MockTraceHandler::new();

        let service = TraceAcceptorService::new(mock_handler);

        let request = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: Some(Resource {
                    attributes: vec![KeyValue {
                        key_strindex: 0,
                        key: "service.name".to_string(),
                        value: Some(AnyValue {
                            value: Some(Value::StringValue("test-service".to_string())),
                        }),
                    }],
                    dropped_attributes_count: 0,
                    entity_refs: vec![],
                }),
                scope_spans: vec![ScopeSpans {
                    scope: None,
                    spans: vec![Span {
                        trace_id: b"1234567890123456".to_vec(),
                        span_id: b"12345678".to_vec(),
                        trace_state: "".to_string(),
                        parent_span_id: b"".to_vec(),
                        name: "test-span".to_string(),
                        kind: SpanKind::Server as i32,
                        start_time_unix_nano: 1234567890,
                        end_time_unix_nano: 1234567891,
                        attributes: vec![],
                        dropped_attributes_count: 0,
                        events: vec![],
                        dropped_events_count: 0,
                        links: vec![],
                        dropped_links_count: 0,
                        status: Some(SpanStatus {
                            code: 1,
                            message: "OK".to_string(),
                        }),
                        flags: 0,
                    }],
                    schema_url: "".to_string(),
                }],
                schema_url: "".to_string(),
            }],
        };

        // Add TenantContext to request extensions (normally added by auth middleware)
        let mut tonic_request = Request::new(request);
        tonic_request.extensions_mut().insert(TenantContext {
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

        let response = service.export(tonic_request).await;

        assert!(response.is_ok());
    }
}

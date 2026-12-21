//! gRPC `ProfilesService` implementation — see `services` module docs for
//! the shared shape every OTLP signal's gRPC service follows.

use opentelemetry_proto::tonic::collector::profiles::v1development::{
    ExportProfilesServiceRequest, ExportProfilesServiceResponse,
    profiles_service_server::ProfilesService,
};
use tonic::{Request, Response, Status};

use crate::handler::IngestError;
use crate::handler::otlp_profiles_handler::ProfileHandler;
use common::auth::TenantContext;
use common::ratelimit::TenantRateLimiter;
use common::schema::type_authority::TypeSnapshots;
use common::storage_usage::StorageUsageTracker;
use std::sync::Arc;

#[async_trait::async_trait]
pub trait ProfileHandlerTrait {
    async fn handle_grpc_otlp_profiles(
        &self,
        tenant_context: &TenantContext,
        request: ExportProfilesServiceRequest,
    ) -> Result<(), IngestError>;
}

#[async_trait::async_trait]
impl ProfileHandlerTrait for ProfileHandler {
    async fn handle_grpc_otlp_profiles(
        &self,
        tenant_context: &TenantContext,
        request: ExportProfilesServiceRequest,
    ) -> Result<(), IngestError> {
        self.handle_grpc_otlp_profiles(tenant_context, request)
            .await
    }
}

pub struct ProfileAcceptorService<H: ProfileHandlerTrait> {
    handler: H,
    policy: super::ExportPolicy,
}

impl<H: ProfileHandlerTrait> ProfileAcceptorService<H> {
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

    /// Surface off-type attribute warnings (resource/scope only — see
    /// `type_warning::profiles_warning`) via `partial_success`. Read-only:
    /// this service never places values or writes `attribute_types`.
    pub fn with_type_snapshots(mut self, type_snapshots: Arc<TypeSnapshots>) -> Self {
        self.policy.type_snapshots = Some(type_snapshots);
        self
    }
}

impl super::ExportRequest for ExportProfilesServiceRequest {
    const SIGNAL: &'static str = "profiles";
    const SERVICE: &'static str =
        "opentelemetry.proto.collector.profiles.v1development.ProfilesService";

    fn item_count(&self) -> u64 {
        self.resource_profiles
            .iter()
            .flat_map(|rp| rp.scope_profiles.iter())
            .map(|sp| sp.profiles.len() as u64)
            .sum()
    }

    fn counter(
        metrics: &common::self_monitoring::AppMetrics,
    ) -> &opentelemetry::metrics::Counter<u64> {
        &metrics.ingest_profiles_received
    }
}

#[tonic::async_trait]
impl<H: ProfileHandlerTrait + Send + Sync + 'static> ProfilesService for ProfileAcceptorService<H> {
    async fn export(
        &self,
        request: Request<ExportProfilesServiceRequest>,
    ) -> Result<Response<ExportProfilesServiceResponse>, Status> {
        self.policy
            .export(request, async |tenant, request| {
                self.handler
                    .handle_grpc_otlp_profiles(tenant, request)
                    .await
            })
            .await
    }
}

#[cfg(any(test, feature = "testing"))]
#[async_trait::async_trait]
impl ProfileHandlerTrait for crate::handler::otlp_profiles_handler::MockProfileHandler {
    async fn handle_grpc_otlp_profiles(
        &self,
        tenant_context: &TenantContext,
        request: ExportProfilesServiceRequest,
    ) -> Result<(), IngestError> {
        self.handle_grpc_otlp_profiles(tenant_context, request)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handler::otlp_profiles_handler::MockProfileHandler;
    use opentelemetry_proto::tonic::profiles::v1development::{
        Profile, ResourceProfiles, ScopeProfiles,
    };

    #[tokio::test]
    async fn test_profile_acceptor_service() {
        let mock_handler = MockProfileHandler::new();

        let service = ProfileAcceptorService::new(mock_handler);

        let request = ExportProfilesServiceRequest {
            resource_profiles: vec![ResourceProfiles {
                resource: None,
                scope_profiles: vec![ScopeProfiles {
                    scope: None,
                    profiles: vec![Profile {
                        time_unix_nano: 1234567890,
                        profile_id: vec![1; 16],
                        ..Profile::default()
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
            dictionary: None,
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

    #[tokio::test]
    async fn export_rejects_tenant_over_storage_quota() {
        use common::config::{AuthConfig, TenantLimits};
        use std::collections::HashMap;

        // No expectation set: the handler must never run for a rejected export.
        let mock_handler = MockProfileHandler::new();

        let auth = AuthConfig {
            default_limits: TenantLimits {
                max_storage_bytes: Some(1),
                ..Default::default()
            },
            ..Default::default()
        };
        let tracker = Arc::new(StorageUsageTracker::from_auth_config(&auth));
        tracker.replace_all(HashMap::from([("test-tenant".to_string(), 10u64)]));

        let service = ProfileAcceptorService::new(mock_handler).with_storage_quota(tracker);

        let mut tonic_request = Request::new(ExportProfilesServiceRequest::default());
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

        let status = service
            .export(tonic_request)
            .await
            .expect_err("tenant over quota must be rejected");
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert!(status.message().contains("quota_exceeded"));
    }
}

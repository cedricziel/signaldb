//! HTTP test harness with a configurable Flight querier.

use crate::RouterAppState;
use axum::http::StatusCode;
use common::catalog::Catalog;
use datafusion::arrow::array::RecordBatch;
use futures::StreamExt;

type Stream<T> = futures::stream::BoxStream<'static, Result<T, tonic::Status>>;

/// What the stand-in querier answers every `do_get` with.
#[derive(Clone)]
pub(super) enum Reply {
    Batches(Vec<RecordBatch>),
    LogStats(RecordBatch),
    ForTicket(fn(&str) -> Vec<RecordBatch>),
    Error(tonic::Code),
}

/// A querier stand-in that answers every ticket with its [`Reply`].
#[derive(Clone)]
struct FakeQuerier(Reply);

#[tonic::async_trait]
impl arrow_flight::flight_service_server::FlightService for FakeQuerier {
    type HandshakeStream = Stream<arrow_flight::HandshakeResponse>;
    type ListFlightsStream = Stream<arrow_flight::FlightInfo>;
    type DoGetStream = Stream<arrow_flight::FlightData>;
    type DoPutStream = Stream<arrow_flight::PutResult>;
    type DoExchangeStream = Stream<arrow_flight::FlightData>;
    type DoActionStream = Stream<arrow_flight::Result>;
    type ListActionsStream = Stream<arrow_flight::ActionType>;

    async fn do_get(
        &self,
        request: tonic::Request<arrow_flight::Ticket>,
    ) -> Result<tonic::Response<Self::DoGetStream>, tonic::Status> {
        let batches = match &self.0 {
            Reply::Error(code) => return Err(tonic::Status::new(*code, "querier says no")),
            Reply::Batches(batches) => batches.clone(),
            Reply::LogStats(batch) => vec![batch.clone()],
            Reply::ForTicket(reply) => {
                reply(std::str::from_utf8(&request.get_ref().ticket).unwrap())
            }
        };
        let frames = arrow_flight::encode::FlightDataEncoderBuilder::new()
            .build(futures::stream::iter(batches.into_iter().map(Ok)))
            .map(|f| f.map_err(|e| tonic::Status::internal(e.to_string())));
        let mut response = tonic::Response::new(frames.boxed());
        if matches!(self.0, Reply::LogStats(_)) {
            common::flight::LogQueryStats {
                bytes: 1024,
                lines: 12,
                elapsed_secs: 0.25,
            }
            .attach(response.metadata_mut());
        }
        Ok(response)
    }
    async fn handshake(
        &self,
        _: tonic::Request<tonic::Streaming<arrow_flight::HandshakeRequest>>,
    ) -> Result<tonic::Response<Self::HandshakeStream>, tonic::Status> {
        Err(tonic::Status::unimplemented("handshake"))
    }
    async fn list_flights(
        &self,
        _: tonic::Request<arrow_flight::Criteria>,
    ) -> Result<tonic::Response<Self::ListFlightsStream>, tonic::Status> {
        Err(tonic::Status::unimplemented("list_flights"))
    }
    async fn get_flight_info(
        &self,
        _: tonic::Request<arrow_flight::FlightDescriptor>,
    ) -> Result<tonic::Response<arrow_flight::FlightInfo>, tonic::Status> {
        Err(tonic::Status::unimplemented("get_flight_info"))
    }
    async fn poll_flight_info(
        &self,
        _: tonic::Request<arrow_flight::FlightDescriptor>,
    ) -> Result<tonic::Response<arrow_flight::PollInfo>, tonic::Status> {
        Err(tonic::Status::unimplemented("poll_flight_info"))
    }
    async fn get_schema(
        &self,
        _: tonic::Request<arrow_flight::FlightDescriptor>,
    ) -> Result<tonic::Response<arrow_flight::SchemaResult>, tonic::Status> {
        Err(tonic::Status::unimplemented("get_schema"))
    }
    async fn do_put(
        &self,
        _: tonic::Request<tonic::Streaming<arrow_flight::FlightData>>,
    ) -> Result<tonic::Response<Self::DoPutStream>, tonic::Status> {
        Err(tonic::Status::unimplemented("do_put"))
    }
    async fn do_exchange(
        &self,
        _: tonic::Request<tonic::Streaming<arrow_flight::FlightData>>,
    ) -> Result<tonic::Response<Self::DoExchangeStream>, tonic::Status> {
        Err(tonic::Status::unimplemented("do_exchange"))
    }
    async fn do_action(
        &self,
        _: tonic::Request<arrow_flight::Action>,
    ) -> Result<tonic::Response<Self::DoActionStream>, tonic::Status> {
        Err(tonic::Status::unimplemented("do_action"))
    }
    async fn list_actions(
        &self,
        _: tonic::Request<arrow_flight::Empty>,
    ) -> Result<tonic::Response<Self::ListActionsStream>, tonic::Status> {
        Err(tonic::Status::unimplemented("list_actions"))
    }
}

/// GET `uri` as tenant `acme`. With a `querier`, one serving that reply is
/// registered; without, none is.
pub(super) async fn send(uri: &str, querier: Option<Reply>) -> (StatusCode, serde_json::Value) {
    send_with_catalog(uri, querier, Catalog::new_in_memory().await.unwrap()).await
}

pub(super) async fn send_with_catalog(
    uri: &str,
    querier: Option<Reply>,
    catalog: Catalog,
) -> (StatusCode, serde_json::Value) {
    use tower::ServiceExt;
    let mut config = common::config::Configuration::default();
    config.auth.tenants = vec![common::config::TenantConfig {
        id: "acme".into(),
        slug: "acme".into(),
        name: "Acme".into(),
        default_dataset: Some("default".into()),
        datasets: vec![],
        api_keys: vec![common::config::ApiKeyConfig {
            key: "sk-test-key".into(),
            name: Some("test".into()),
        }],
        schema_config: None,
        limits: None,
    }];
    let state = state_with_reply(catalog, config, querier).await;
    let request = axum::http::Request::builder()
        .uri(uri)
        .header("authorization", "Bearer sk-test-key")
        .header("x-tenant-id", "acme")
        .body(axum::body::Body::empty())
        .unwrap();
    let response = crate::create_router(state).oneshot(request).await.unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json =
        serde_json::from_slice(&body).unwrap_or_else(|e| panic!("{uri}: {status} {body:?}: {e}"));
    (status, json)
}

pub(super) async fn state_with_reply(
    catalog: Catalog,
    config: common::config::Configuration,
    querier: Option<Reply>,
) -> RouterAppState {
    use common::service_bootstrap::{ServiceBootstrap, ServiceType};
    match querier {
        None => RouterAppState::new(catalog, config),
        Some(reply) => {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(common::flight::flight_service_server(FakeQuerier(reply)))
                    .serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener)),
            );
            ServiceBootstrap::new_for_test_with_catalog(
                catalog.clone(),
                ServiceType::Querier,
                &address.to_string(),
            )
            .await
            .unwrap();
            let router = ServiceBootstrap::new_for_test_with_catalog(
                catalog.clone(),
                ServiceType::Router,
                "127.0.0.1:0",
            )
            .await
            .unwrap();
            let transport = common::flight::transport::InMemoryFlightTransport::new(router);
            RouterAppState::new_with_flight_transport(catalog, config, transport)
        }
    }
}

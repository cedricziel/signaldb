//! Router Flight metadata over gRPC (#278).

use arrow_flight::FlightDescriptor;
use arrow_flight::flight_service_client::FlightServiceClient;
use common::catalog::Catalog;
use common::config::Configuration;
use datafusion::arrow::ipc::convert::try_schema_from_flatbuffer_bytes;
use router::RouterAppState;
use router::endpoints::flight::SignalDBFlightService;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Server};

async fn router_client() -> FlightServiceClient<Channel> {
    let catalog = Catalog::new("sqlite::memory:").await.unwrap();
    let state = RouterAppState::new(catalog, Configuration::default());
    let service = SignalDBFlightService::new(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
        Server::builder()
            .add_service(common::flight::flight_service_server(service))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let channel = Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    FlightServiceClient::new(channel)
}

#[tokio::test]
async fn flight_info_and_schema_agree_for_each_command() {
    let mut client = router_client().await;
    let mut schemas = std::collections::HashMap::new();
    for (command, field) in [
        ("traces", "span_kind"),
        ("trace_by_id", "span_kind"),
        ("logs", "body"),
        ("metrics", "metric_type"),
    ] {
        let descriptor = FlightDescriptor::new_cmd(command);
        let info = client
            .get_flight_info(descriptor.clone())
            .await
            .unwrap_or_else(|e| panic!("get_flight_info({command}): {e}"))
            .into_inner();
        let schema = client
            .get_schema(descriptor)
            .await
            .unwrap_or_else(|e| panic!("get_schema({command}): {e}"))
            .into_inner()
            .schema;

        assert_eq!(
            info.flight_descriptor.unwrap().cmd.as_ref(),
            command.as_bytes()
        );
        assert_eq!(info.schema, schema, "wire schema mismatch for {command}");
        let decoded = try_schema_from_flatbuffer_bytes(&schema).unwrap();
        assert!(
            decoded.field_with_name(field).is_ok(),
            "{command} missing {field}"
        );
        schemas.insert(command, schema);
    }
    assert_eq!(schemas["traces"], schemas["trace_by_id"]);
}

#[tokio::test]
async fn metadata_rpcs_reject_missing_and_unknown_commands() {
    let mut client = router_client().await;
    for (command, reason) in [
        ("", "No command provided"),
        ("unknown", "Unknown query type"),
    ] {
        let descriptor = FlightDescriptor::new_cmd(command);
        let info_error = client
            .get_flight_info(descriptor.clone())
            .await
            .unwrap_err();
        let schema_error = client.get_schema(descriptor).await.unwrap_err();
        for (rpc, error) in [
            ("get_flight_info", info_error),
            ("get_schema", schema_error),
        ] {
            assert_eq!(
                error.code(),
                tonic::Code::InvalidArgument,
                "{rpc}({command:?})"
            );
            assert!(
                error.message().contains(reason),
                "{rpc}({command:?}): {error}"
            );
        }
    }
}

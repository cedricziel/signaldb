//! Shared execution and decoding of querier Flight responses for the HTTP query endpoints.
//!
//! Endpoints decode each message as it arrives rather than collecting the
//! whole encoded response first, so the router never holds the encoded and
//! decoded result at once (#938). A query whose result set is empty
//! produces a well-formed empty Flight stream: zero messages, not even a
//! schema frame; that decodes to "no rows" rather than a decode failure.
//! Decoding tracks dictionary batches, so a querier response containing
//! dictionary-encoded columns decodes correctly instead of erroring (#951).

use super::api_error::ApiError;
use crate::RouterAppState;
use arrow_flight::{FlightData, Ticket};
use axum::http::StatusCode;
use common::flight::decode::IncrementalFlightDecoder;
use common::flight::{LogQueryStats, QueryReport, transport::ServiceCapability};
use datafusion::arrow::record_batch::RecordBatch;
use futures::StreamExt;
use tracing::Instrument;

/// Upper bound on a single IR query's querier round-trip and result drain.
const IR_QUERY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// Upper bound on the encoded Flight result a single IR query may buffer, so an
/// uncapped query cannot exhaust router memory before the deadline fires.
const MAX_IR_RESULT_BYTES: usize = 256 * 1024 * 1024;

/// The endpoint determines the HTTP error contract and response metadata.
/// Ticket contents already carry the authorized tenant and dataset.
#[derive(Clone, Copy)]
pub(super) enum FlightQuery<'a> {
    Ir,
    Logs,
    Profiles,
    Trace(&'a str),
    Search,
    Tags,
}

pub(super) struct QueryResult {
    pub batches: Vec<RecordBatch>,
    pub report: QueryReport,
    pub stats: Option<LogQueryStats>,
    pub elapsed: std::time::Duration,
}

impl FlightQuery<'_> {
    fn name(self) -> &'static str {
        match self {
            Self::Ir => "query_ir",
            Self::Logs => "logs",
            Self::Profiles => "profiles",
            Self::Trace(_) => "trace",
            Self::Search => "trace_search",
            Self::Tags => "tag_discovery",
        }
    }

    fn error(self, status: tonic::Status) -> ApiError {
        match self {
            Self::Trace(id) => super::tempo::trace_lookup_status_to_http(id, &status),
            Self::Search | Self::Tags => {
                common::self_monitoring::spans::record_rpc_result(
                    &tracing::Span::current(),
                    common::self_monitoring::spans::RpcBoundary::Client,
                    status.code(),
                );
                tracing::error!(error = %status, query_kind = self.name(), "Flight query failed");
                match self {
                    Self::Search => super::tempo::search_status_to_http(&status),
                    _ => ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, status.message()),
                }
            }
            Self::Profiles => super::pyroscope::flight_status_to_http(&status),
            Self::Ir | Self::Logs => ApiError::from_flight(&status, self.name()),
        }
    }

    async fn drain(
        self,
        mut stream: impl futures::Stream<Item = Result<FlightData, tonic::Status>> + Unpin,
    ) -> Result<(Vec<RecordBatch>, QueryReport), ApiError> {
        let mut decoded = DecodedBatches::new(self.name());
        let mut bytes: usize = 0;
        let mut correlate_report = QueryReport::default();
        while let Some(frame) = stream.next().await {
            let fd = frame.map_err(|e| self.error(e))?;
            if matches!(self, Self::Ir) {
                // The trailer the querier appends reporting a `correlate` stage
                // (see `common::flight::correlate_report_trailer`) is a
                // data-free message: recognized and dropped here rather than
                // handed to the decoder, which expects only schema and
                // record-batch messages. A malformed payload only loses
                // the warnings, never the rows already received.
                if let Some(parsed) =
                    common::flight::parse_correlate_report_trailer(&fd.app_metadata)
                {
                    match parsed {
                        Ok(report) => correlate_report = report,
                        Err(e) => tracing::warn!(
                            error = %e,
                            "malformed correlate report trailer; ignoring it"
                        ),
                    }
                    continue;
                }
                bytes = bytes.saturating_add(fd.data_body.len());
                if bytes > MAX_IR_RESULT_BYTES {
                    return Err(ApiError::new(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "IR query result too large; add a `limit` stage or narrow the range",
                    ));
                }
            }
            decoded.push(fd).map_err(|status| match self {
                Self::Tags => ApiError::new(
                    status,
                    "failed to decode tag discovery response returned by the querier",
                ),
                _ => status.into(),
            })?;
        }
        Ok((decoded.finish(), correlate_report))
    }

    pub(super) async fn execute(
        self,
        state: &RouterAppState,
        ticket_content: String,
    ) -> Result<QueryResult, ApiError> {
        let what = self.name();
        let (mut client, server_address) = state
            .service_registry()
            .get_flight_client_and_address_for_capability(ServiceCapability::QueryExecution)
            .await
            .map_err(|e| {
                tracing::error!(error = %e, query_kind = what, "Failed to get Flight client");
                ApiError::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "no querier service available",
                )
            })?;

        let verb = common::self_monitoring::spans::ticket_verb(&ticket_content).map(str::to_owned);
        let ticket = Ticket::new(ticket_content);
        let mut flight_request = tonic::Request::new(ticket);
        let rpc_span = common::flight::trace_context::do_get_client_span(
            verb.as_deref(),
            &mut flight_request,
            Some(&server_address),
        );
        if let Some(key) = &state.config().auth.internal_service_key {
            common::flight::auth::attach_internal_auth(&mut flight_request, key);
        }

        let started = std::time::Instant::now();
        let request = async move {
            let response = client
                .do_get(flight_request)
                .await
                .map_err(|e| self.error(e))?;
            let stats = if matches!(self, Self::Logs) {
                LogQueryStats::read(response.metadata())
            } else {
                None
            };
            let (batches, report) = self.drain(response.into_inner()).await?;
            common::self_monitoring::spans::record_rpc_result(
                &tracing::Span::current(),
                common::self_monitoring::spans::RpcBoundary::Client,
                tonic::Code::Ok,
            );
            Ok(QueryResult {
                batches,
                report,
                stats,
                elapsed: started.elapsed(),
            })
        }
        .instrument(rpc_span);

        if matches!(self, Self::Ir) {
            tokio::time::timeout(IR_QUERY_TIMEOUT, request)
                .await
                .map_err(|_| ApiError::new(StatusCode::GATEWAY_TIMEOUT, "IR query timed out"))?
        } else {
            request.await
        }
    }
}

/// Record batches decoded from a querier response, one message at a time.
struct DecodedBatches {
    decoder: IncrementalFlightDecoder,
    batches: Vec<RecordBatch>,
    what: &'static str,
}

impl DecodedBatches {
    /// `what` names the query kind in the error log.
    fn new(what: &'static str) -> Self {
        Self {
            decoder: IncrementalFlightDecoder::new(),
            batches: Vec::new(),
            what,
        }
    }

    fn push(&mut self, frame: FlightData) -> Result<(), StatusCode> {
        let decoded = self.decoder.push(frame).map_err(|e| {
            tracing::error!(error = %e, query_kind = self.what, "Failed to decode Flight data");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
        self.batches.extend(decoded);
        Ok(())
    }

    fn finish(self) -> Vec<RecordBatch> {
        self.batches
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_flight::utils::batches_to_flight_data;
    use datafusion::arrow::array::StringArray;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    fn sample_batch() -> (Arc<Schema>, RecordBatch) {
        let schema = Arc::new(Schema::new(vec![Field::new("body", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec!["a", "b"]))],
        )
        .expect("batch");
        (schema, batch)
    }

    #[test]
    fn empty_stream_decodes_to_no_batches() {
        assert!(DecodedBatches::new("logs").finish().is_empty());
    }

    #[tokio::test]
    async fn ir_trailer_preserves_rows_and_reports_truncation() {
        let (schema, batch) = sample_batch();
        let mut frames = batches_to_flight_data(&schema, std::slice::from_ref(&batch)).unwrap();
        let report = QueryReport {
            row_limit: true,
            ..Default::default()
        };
        frames.push(common::flight::correlate_report_trailer(&report).unwrap());
        let (rows, received) = FlightQuery::Ir
            .drain(futures::stream::iter(frames.into_iter().map(Ok)))
            .await
            .unwrap();
        assert_eq!(rows, [batch]);
        assert_eq!(received, report);
    }

    #[tokio::test]
    async fn terminal_status_discards_partial_rows_and_uses_the_endpoint_contract() {
        let (schema, batch) = sample_batch();
        let frames = batches_to_flight_data(&schema, &[batch]).unwrap();
        for (query, expected) in [
            (FlightQuery::Trace("abc"), StatusCode::GATEWAY_TIMEOUT),
            (FlightQuery::Search, StatusCode::GATEWAY_TIMEOUT),
            (FlightQuery::Tags, StatusCode::INTERNAL_SERVER_ERROR),
        ] {
            let stream = futures::stream::iter(
                frames
                    .iter()
                    .cloned()
                    .map(Ok)
                    .chain([Err(tonic::Status::cancelled("deadline"))]),
            );
            let error = query.drain(stream).await.unwrap_err();
            assert_eq!(error.status, expected);
            assert_eq!(error.message, "deadline");
        }
    }

    #[test]
    fn frames_decode_to_batches() {
        let (schema, batch) = sample_batch();
        let mut decoded = DecodedBatches::new("logs");
        for frame in batches_to_flight_data(&schema, std::slice::from_ref(&batch)).expect("encode")
        {
            decoded.push(frame).expect("decode");
        }
        let batches = decoded.finish();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 2);
    }

    #[test]
    fn garbage_frames_are_a_500() {
        let bogus = FlightData {
            data_body: vec![1, 2, 3].into(),
            ..Default::default()
        };
        let err = DecodedBatches::new("logs")
            .push(bogus)
            .expect_err("must fail");
        assert_eq!(err, StatusCode::INTERNAL_SERVER_ERROR);
    }
}

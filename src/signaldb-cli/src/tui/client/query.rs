//! Query IR transport and adapters for the terminal's signal panels.
use super::models::{
    MetricFilters, MetricNameInfo, MetricType, SpanInfo, TraceDetail, TraceResult,
};
use crate::tui::state::TimeRange;
use arrow::array::{ArrayRef, Float64Array, StringArray, TimestampNanosecondArray};
use arrow::record_batch::RecordBatch;
use serde_json::{Value, json};
use signaldb_sdk::types::{QueryIrRequest, QueryIrResponse};
use std::sync::Arc;

/// Errors returned by [`SignalClient`].
#[derive(Debug, thiserror::Error)]
pub enum SignalError {
    #[error("connection error: {0}")]
    Connection(String),
    #[error("authentication error: {0}")]
    Auth(String),
    #[error("query error: {0}")]
    Query(String),
}

/// Query IR client for querying SignalDB from the TUI.
#[derive(Debug, Clone)]
pub struct SignalClient {
    url: String,
    api_key: Option<String>,
    tenant_id: Option<String>,
    dataset_id: Option<String>,
}

impl SignalClient {
    pub fn new(
        url: String,
        api_key: Option<String>,
        tenant_id: Option<String>,
        dataset_id: Option<String>,
    ) -> Self {
        Self {
            url,
            api_key,
            tenant_id,
            dataset_id,
        }
    }

    pub fn set_tenant_id(&mut self, tenant_id: Option<String>) {
        self.tenant_id = tenant_id;
    }

    pub fn set_dataset_id(&mut self, dataset_id: Option<String>) {
        self.dataset_id = dataset_id;
    }

    async fn submit(&self, document: Value) -> Result<QueryIrResponse, SignalError> {
        let request: QueryIrRequest = serde_json::from_value(document).map_err(invalid)?;
        let client = crate::commands::query::build_http_client(
            &self.url,
            self.api_key.as_deref(),
            self.tenant_id.as_deref(),
            self.dataset_id.as_deref(),
        )
        .map_err(|e| SignalError::Connection(e.to_string()))?;
        client
            .query_ir()
            .body(request)
            .send()
            .await
            .map(|response| response.into_inner())
            .map_err(|e| match e.status().map(|status| status.as_u16()) {
                Some(401 | 403) => SignalError::Auth(e.to_string()),
                None if matches!(e, signaldb_sdk::Error::CommunicationError(_)) => {
                    SignalError::Connection(e.to_string())
                }
                _ => invalid(e),
            })
    }

    pub async fn search_traces(
        &self,
        text: &str,
        range: &TimeRange,
    ) -> Result<Vec<TraceResult>, SignalError> {
        let mut doc = document("traces", "trace", range, pipeline(text)?);
        doc["fields"] = json!([
            "trace_id",
            "is_root",
            "span.name",
            "service.name",
            "span_kind",
            "start_time_unix_nano",
            "duration"
        ]);
        let response = self.submit(doc).await?;
        let mut results = Vec::new();
        for trace in response.traces.unwrap_or_default() {
            let spans = trace.spans;
            let Some(first) = spans
                .iter()
                .min_by_key(|s| number(&s["start_time_unix_nano"]))
            else {
                continue;
            };
            let root = spans.iter().find(|s| s["is_root"] == true).unwrap_or(first);
            let start = number(&first["start_time_unix_nano"]);
            let end = spans
                .iter()
                .map(|s| {
                    number(&s["start_time_unix_nano"]).saturating_add(number(&s["duration_nanos"]))
                })
                .max()
                .unwrap_or(start);
            results.push(TraceResult {
                trace_id: trace.trace_id,
                root_service: string(&root["service_name"]),
                root_operation: string(&root["span_name"]),
                root_span_kind: string(&root["span_kind"]),
                duration_ms: end.saturating_sub(start) as f64 / 1e6,
                span_count: spans.len() as u32,
                start_time: format_nanos_timestamp(start),
            });
        }
        Ok(results)
    }

    pub async fn get_trace(&self, id: &str) -> Result<TraceDetail, SignalError> {
        let response = self
            .submit(signaldb_sdk::trace_view::bare_trace_document(id))
            .await?;
        let group = response
            .traces
            .into_iter()
            .flatten()
            .find(|group| group.trace_id == id && !group.spans.is_empty())
            .ok_or_else(|| invalid(format!("Trace {id} not found")))?;
        let spans = group.spans.into_iter().map(Value::Object).collect();
        Ok(trace_detail(spans))
    }

    pub async fn discover_metric_names(
        &self,
        range: &TimeRange,
    ) -> Result<Vec<MetricNameInfo>, SignalError> {
        let doc = document(
            "metrics",
            "table",
            range,
            json!([
                {"aggregate":{
                    "by":["metric.name","metric.type","metric.description","metric.unit"],
                    "aggs":[{"fn":"count","as":"samples"}]
                }},
                {"order":[{"of":"metric.name","dir":"asc"}]},
                {"limit":1000}
            ]),
        );
        let response = self.submit(doc).await?;
        Ok(response
            .rows
            .iter()
            .filter_map(|row| {
                let [name, kind, description, unit, ..] = row.as_slice() else {
                    return None;
                };
                let metric_type = MetricType::all()
                    .iter()
                    .find(|t| t.metric_type_value() == kind.as_str().unwrap_or_default())?
                    .clone();
                Some(MetricNameInfo {
                    name: string(name),
                    description: string(description),
                    unit: string(unit),
                    metric_type,
                })
            })
            .collect())
    }

    pub async fn query_metric(
        &self,
        name: &str,
        kind: &MetricType,
        filters: &MetricFilters,
        range: &TimeRange,
    ) -> Result<Vec<RecordBatch>, SignalError> {
        self.rows("metrics", metric_pipeline(name, kind, filters), range)
            .await
    }

    pub async fn query_system_metrics(
        &self,
        stages: Value,
        range: &TimeRange,
    ) -> Result<Vec<RecordBatch>, SignalError> {
        let mut doc = document("metrics", "rows", range, stages);
        doc["fields"] = json!(["service.name", "metric.name", "metric.value"]);
        self.batches(doc).await
    }

    pub async fn query_pipeline(
        &self,
        source: &str,
        text: &str,
        range: &TimeRange,
    ) -> Result<Vec<RecordBatch>, SignalError> {
        self.rows(source, pipeline(text)?, range).await
    }

    async fn rows(
        &self,
        source: &str,
        stages: Value,
        range: &TimeRange,
    ) -> Result<Vec<RecordBatch>, SignalError> {
        let mut doc = document(source, "rows", range, stages);
        if source == "metrics" {
            doc["fields"] = json!([
                "timestamp",
                "metric.name",
                "metric.type",
                "metric.value",
                "service.name",
                "scope.name",
                "point.attributes",
                "scope.attributes",
                "resource.attributes",
                "metric.count",
                "metric.sum",
                "metric.min",
                "metric.max",
                "metric.explicit_bounds",
                "metric.bucket_counts",
                "metric.quantiles",
                "metric.quantile_values"
            ]);
        }
        self.batches(doc).await
    }

    async fn batches(&self, doc: Value) -> Result<Vec<RecordBatch>, SignalError> {
        let response = self.submit(doc).await?;
        if response.rows.is_empty() {
            return Ok(vec![]);
        }
        let arrays = response.columns.iter().enumerate().map(|(i, column)| {
            let values = response
                .rows
                .iter()
                .map(|r| r.get(i).unwrap_or(&Value::Null));
            let array: ArrayRef = match column.name.as_str() {
                "value" => Arc::new(Float64Array::from_iter(values.map(Value::as_f64))),
                "timestamp" | "observed_timestamp" => Arc::new(
                    TimestampNanosecondArray::from_iter(values.map(Value::as_i64)),
                ),
                _ => Arc::new(StringArray::from_iter(
                    values.map(|v| (!v.is_null()).then(|| string(v))),
                )),
            };
            (column.name.as_str(), array)
        });
        Ok(vec![RecordBatch::try_from_iter(arrays).map_err(invalid)?])
    }
}

fn invalid(error: impl std::fmt::Display) -> SignalError {
    SignalError::Query(error.to_string())
}

fn pipeline(text: &str) -> Result<Value, SignalError> {
    serde_json::from_str::<Vec<Value>>(text)
        .map(Value::Array)
        .map_err(|e| invalid(format!("Expected a Query IR pipeline array: {e}")))
}

fn document(source: &str, result: &str, range: &TimeRange, stages: Value) -> Value {
    let (from, to) = match range {
        TimeRange::Relative(d) => (format!("now-{}s", d.as_secs()), "now".to_owned()),
        TimeRange::Absolute { start, end } => (start.to_rfc3339(), end.to_rfc3339()),
    };
    json!({
        "irVersion":12, "from":source, "range":{"from":from,"to":to},
        "result":result, "pipeline":stages
    })
}

fn metric_pipeline(name: &str, kind: &MetricType, filters: &MetricFilters) -> Value {
    let mut predicates = vec![
        json!({"field":"metric.name","op":"eq","value":name}),
        json!({"field":"metric.type","op":"eq","value":kind.metric_type_value()}),
    ];
    if let Some(service) = &filters.service_name {
        predicates.push(json!({"field":"service.name","op":"eq","value":service}));
    }
    json!([
        {"where":{"and":predicates}},
        {"order":[{"of":"timestamp","dir":"desc"}]},
        {"limit":filters.limit}
    ])
}

fn number(v: &Value) -> u64 {
    v.as_u64()
        .or_else(|| v.as_str()?.parse().ok())
        .unwrap_or_default()
}

fn string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        _ => v.to_string(),
    }
}

fn container(v: &Value) -> Value {
    v.as_str()
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_else(|| v.clone())
}

fn trace_detail(mut rows: Vec<Value>) -> TraceDetail {
    rows.sort_by_key(|r| number(&r["start_time_unix_nano"]));
    // The same span may appear in multiple storage tiers.
    let mut seen = std::collections::HashSet::new();
    rows.retain(|row| {
        row["span_id"]
            .as_str()
            .is_none_or(|id| seen.insert(id.to_owned()))
    });
    let start = rows
        .first()
        .map(|r| number(&r["start_time_unix_nano"]))
        .unwrap_or_default();
    TraceDetail {
        spans: rows
            .iter()
            .map(|r| SpanInfo {
                span_id: string(&r["span_id"]),
                parent_span_id: r["parent_span_id"]
                    .as_str()
                    .filter(|s| !s.is_empty() && r["is_root"] != true)
                    .map(str::to_owned),
                operation: string(&r["span_name"]),
                service: string(&r["service_name"]),
                start_time_ms: number(&r["start_time_unix_nano"]).saturating_sub(start) as f64
                    / 1e6,
                duration_ms: number(&r["duration_nanos"]) as f64 / 1e6,
                status: string(&r["status_code"]),
                kind: string(&r["span_kind"]),
                attributes: container(&r["span_attributes"]),
                resource_attributes: container(&r["resource_attributes"]),
                events: container(&r["span_events"]),
                links: container(&r["span_links"]),
            })
            .collect(),
    }
}

fn format_nanos_timestamp(nanos: u64) -> String {
    let secs = (nanos / 1_000_000_000) as i64;
    let nsec = (nanos % 1_000_000_000) as u32;
    chrono::DateTime::from_timestamp(secs, nsec)
        .map(|dt| dt.format("%Y-%m-%d %H:%M:%S%.3f UTC").to_string())
        .unwrap_or_else(|| nanos.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn scoped_query_preserves_values_and_attributes() {
        let mut server = mockito::Server::new_async().await;
        let mock = server.mock("POST", "/api/v1/query")
            .match_header("authorization", "Bearer sk-test")
            .match_header("x-tenant-id", "acme")
            .match_header("x-dataset-id", "prod")
            .match_body(mockito::Matcher::PartialJson(json!({
                "from":"metrics","result":"rows","range":{"from":"now-900s","to":"now"},
                "pipeline":[
                    {"where":{"and":[
                        {"field":"metric.name","op":"eq","value":"cpu's"},
                        {"field":"metric.type","op":"eq","value":"sum"},
                        {"field":"service.name","op":"eq","value":"a'b"}
                    ]}},
                    {"order":[{"of":"timestamp","dir":"desc"}]},
                    {"limit":10}
                ]
            })))
            .with_header("content-type","application/json")
            .with_body(json!({
                "result":"rows","window":{"start_ns":0,"end_ns":1},
                "columns":[{"name":"value","type":"float64"},{"name":"attributes","type":"string"}],
                "rows":[[1.25,{"host":"web"}]]
            }).to_string()).create_async().await;
        let client = SignalClient::new(
            server.url(),
            Some("sk-test".into()),
            Some("acme".into()),
            Some("prod".into()),
        );
        let batches = client
            .query_metric(
                "cpu's",
                &MetricType::Sum,
                &MetricFilters {
                    service_name: Some("a'b".into()),
                    limit: 10,
                },
                &TimeRange::default(),
            )
            .await
            .unwrap();
        mock.assert_async().await;
        assert_eq!(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0),
            1.25
        );
        assert_eq!(
            batches[0]
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            r#"{"host":"web"}"#
        );
    }

    #[tokio::test]
    async fn trace_search_groups_spans_and_uses_the_root_for_labels() {
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/api/v1/query")
            .match_body(mockito::Matcher::PartialJson(json!({
                "from":"traces","result":"trace","pipeline":[{"limit":50}]
            })))
            .with_header("content-type", "application/json")
            .with_body(
                json!({
                    "result":"trace","window":{"start_ns":0,"end_ns":10000000},
                    "traces":[{"trace_id":"abc","spans":[
                        {"start_time_unix_nano":2000000,"duration_nanos":4000000,"is_root":false},
                        {"start_time_unix_nano":1000000,"duration_nanos":2000000,"is_root":true,
                         "span_name":"GET /","service_name":"web","span_kind":"server"}
                    ]}]
                })
                .to_string(),
            )
            .create_async()
            .await;
        let client = SignalClient::new(server.url(), None, None, None);
        let results = client
            .search_traces(r#"[{"limit":50}]"#, &TimeRange::default())
            .await
            .unwrap();
        mock.assert_async().await;
        assert_eq!(results[0].root_service, "web");
        assert_eq!(results[0].root_operation, "GET /");
        assert_eq!(results[0].span_count, 2);
        assert_eq!(results[0].duration_ms, 5.);
    }
    #[tokio::test]
    async fn opening_trace_fetches_the_matching_group_without_a_range() {
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/api/v1/query")
            .match_request(|request| {
                let body: Value = serde_json::from_slice(request.body().unwrap()).unwrap();
                body.get("range").is_none()
                    && body["result"] == "trace"
                    && body["pipeline"][0]["where"]["value"] == "abc123"
            })
            .with_header("content-type", "application/json")
            .with_body(
                json!({
                    "result":"trace", "window":{"start_ns":i64::MIN,"end_ns":i64::MAX},
                    "traces":[
                        {"trace_id":"other","spans":[]},
                        {"trace_id":"abc123","spans":[
                            {"span_id":"1","span_links":[{"trace_id":"linked"}]},
                            {"span_id":"1","span_links":[{"trace_id":"linked"}]}
                        ]}
                    ]
                })
                .to_string(),
            )
            .create_async()
            .await;
        let client = SignalClient::new(server.url(), None, None, None);
        let detail = client.get_trace("abc123").await.unwrap();
        mock.assert_async().await;
        assert_eq!(detail.spans.len(), 1);
        assert_eq!(detail.spans[0].links[0]["trace_id"], "linked");
    }

    #[test]
    fn detail_sorts_spans_and_keeps_links() {
        let detail = trace_detail(vec![
            json!({"span_id":"b","parent_span_id":"a","start_time_unix_nano":2000001,"span_links":"[{\"trace_id\":\"linked\"}]"}),
            json!({"span_id":"a","start_time_unix_nano":1,"resource_attributes":{"env":"dev"}}),
        ]);
        assert_eq!(detail.spans[0].resource_attributes["env"], "dev");
        assert_eq!(detail.spans[1].start_time_ms, 2.);
        assert_eq!(detail.spans[1].links[0]["trace_id"], "linked");
    }

    #[test]
    fn editor_rejects_sql_and_non_pipeline_json() {
        assert!(pipeline("SELECT 1").is_err());
        assert!(pipeline("{}").is_err());
        assert!(pipeline("[]").is_ok());
    }

    #[test]
    fn client_new_stores_fields() {
        let client = SignalClient::new(
            "http://localhost:50053".into(),
            Some("sk-test".into()),
            Some("acme".into()),
            Some("prod".into()),
        );
        assert_eq!(client.url, "http://localhost:50053");
        assert_eq!(client.api_key.as_deref(), Some("sk-test"));
        assert_eq!(client.tenant_id.as_deref(), Some("acme"));
        assert_eq!(client.dataset_id.as_deref(), Some("prod"));
    }

    #[test]
    fn client_new_optional_fields() {
        let client = SignalClient::new("http://localhost:50053".into(), None, None, None);
        assert!(client.api_key.is_none());
        assert!(client.tenant_id.is_none());
        assert!(client.dataset_id.is_none());
    }

    #[test]
    fn error_display_connection() {
        let err = SignalError::Connection("refused".into());
        assert_eq!(err.to_string(), "connection error: refused");
    }

    #[test]
    fn error_display_auth() {
        let err = SignalError::Auth("bad token".into());
        assert_eq!(err.to_string(), "authentication error: bad token");
    }

    #[test]
    fn error_display_query() {
        let err = SignalError::Query("syntax error".into());
        assert_eq!(err.to_string(), "query error: syntax error");
    }

    #[test]
    fn format_timestamp_zero() {
        let s = format_nanos_timestamp(0);
        assert!(s.contains("1970-01-01"));
    }

    #[test]
    fn set_tenant_id_updates_field() {
        let mut client = SignalClient::new("http://localhost:50053".into(), None, None, None);
        assert!(client.tenant_id.is_none());
        client.set_tenant_id(Some("acme".into()));
        assert_eq!(client.tenant_id.as_deref(), Some("acme"));
        client.set_tenant_id(None);
        assert!(client.tenant_id.is_none());
    }

    #[test]
    fn set_dataset_id_updates_field() {
        let mut client = SignalClient::new("http://localhost:50053".into(), None, None, None);
        assert!(client.dataset_id.is_none());
        client.set_dataset_id(Some("prod".into()));
        assert_eq!(client.dataset_id.as_deref(), Some("prod"));
        client.set_dataset_id(None);
        assert!(client.dataset_id.is_none());
    }
}

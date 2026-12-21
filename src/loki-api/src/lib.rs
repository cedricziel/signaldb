//! # Loki API Types
//!
//! Response types for the Loki-compatible HTTP API, mirroring the wire
//! format Grafana's Loki datasource consumes.
//!
//! Query responses wrap a [`QueryData`] whose `resultType` discriminates
//! between log `streams` (raw log lines keyed by nanosecond timestamps)
//! and Prometheus-style `matrix`/`vector` results for LogQL metric
//! queries. Metadata endpoints (`/labels`, `/label/{name}/values`,
//! `/series`) share the flat `{status, data}` envelope.

use std::collections::HashMap;

use serde::de::{self, SeqAccess, Visitor};
use serde::ser::SerializeSeq;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// The `status` field of a successful response envelope.
const STATUS_SUCCESS: &str = "success";

/// Envelope for `/loki/api/v1/query` and `/loki/api/v1/query_range`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueryResponse {
    /// `"success"` or `"error"`.
    pub status: String,
    pub data: QueryData,
    /// Non-fatal issues such as ambiguous attribute aliases.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

impl QueryResponse {
    /// Successful response carrying the given result payload.
    pub fn success(result: QueryResult) -> Self {
        Self {
            status: STATUS_SUCCESS.to_string(),
            warnings: Vec::new(),
            data: QueryData {
                result,
                stats: None,
            },
        }
    }

    /// Include scan totals and count entries after conversion to the wire result.
    pub fn with_stats(mut self, bytes: u64, lines: u64, seconds: f64) -> Self {
        let entries: usize = match &self.data.result {
            QueryResult::Streams(streams) => streams.iter().map(|s| s.values.len()).sum(),
            QueryResult::Matrix(series) => series.iter().map(|s| s.values.len()).sum(),
            QueryResult::Vector(values) => values.len(),
        };
        let rate = |count: u64| {
            if seconds > 0.0 {
                (count as f64 / seconds) as i64
            } else {
                0
            }
        };
        self.data.stats = Some(QueryStatistics {
            summary: SummaryStats {
                bytes_processed_per_second: rate(bytes),
                lines_processed_per_second: rate(lines),
                total_bytes_processed: bytes.try_into().unwrap_or(i64::MAX),
                total_lines_processed: lines.try_into().unwrap_or(i64::MAX),
                exec_time: seconds,
                queue_time: 0.0,
                total_entries_returned: entries.try_into().unwrap_or(i64::MAX),
            },
        });
        self
    }
}

/// The `data` object of a query response: a typed result plus optional
/// execution statistics.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueryData {
    #[serde(flatten)]
    pub result: QueryResult,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stats: Option<QueryStatistics>,
}

/// Query result payload, discriminated by the `resultType` field.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "resultType", content = "result", rename_all = "lowercase")]
pub enum QueryResult {
    /// Log lines grouped by label set (log queries).
    Streams(Vec<Stream>),
    /// Range vectors (metric range queries).
    Matrix(Vec<MetricSeries>),
    /// Instant vectors (metric instant queries).
    Vector(Vec<InstantValue>),
}

/// One log stream: a unique label set and its entries.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Stream {
    /// Stream labels, e.g. `{"service_name": "api"}`.
    pub stream: HashMap<String, String>,
    /// Entries as `[timestamp, line]` pairs, timestamp in nanoseconds
    /// rendered as a decimal string (Loki wire format).
    pub values: Vec<LogEntry>,
}

/// A single log entry: `["<unix epoch ns>", "<log line>"]`, or
/// `["<unix epoch ns>", "<log line>", {"<key>": "<value>", ...}]` when it
/// carries structured metadata.
///
/// Structured metadata (Loki 3.0+) is per-line, unlike stream labels, which
/// are constant across every entry in a [`Stream`]. That distinction matters
/// for columns like `trace_id`/`span_id`: their value varies line to line,
/// so putting them in `stream` would fragment logs into one stream per
/// trace instead of grouping by something stable like `service_name`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct LogEntry {
    pub timestamp_ns: String,
    pub line: String,
    /// Empty by default, serializing as the classic 2-element pair for
    /// exact backward compatibility with pre-3.0 consumers.
    pub metadata: HashMap<String, String>,
}

impl LogEntry {
    /// Build an entry from a nanosecond timestamp and a log line, with no
    /// structured metadata.
    pub fn new(timestamp_ns: i64, line: impl Into<String>) -> Self {
        Self {
            timestamp_ns: timestamp_ns.to_string(),
            line: line.into(),
            metadata: HashMap::new(),
        }
    }

    /// Build an entry carrying structured metadata alongside the line.
    pub fn with_metadata(
        timestamp_ns: i64,
        line: impl Into<String>,
        metadata: HashMap<String, String>,
    ) -> Self {
        Self {
            timestamp_ns: timestamp_ns.to_string(),
            line: line.into(),
            metadata,
        }
    }
}

impl Serialize for LogEntry {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let len = if self.metadata.is_empty() { 2 } else { 3 };
        let mut seq = serializer.serialize_seq(Some(len))?;
        seq.serialize_element(&self.timestamp_ns)?;
        seq.serialize_element(&self.line)?;
        if !self.metadata.is_empty() {
            seq.serialize_element(&self.metadata)?;
        }
        seq.end()
    }
}

impl<'de> Deserialize<'de> for LogEntry {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct LogEntryVisitor;

        impl<'de> Visitor<'de> for LogEntryVisitor {
            type Value = LogEntry;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a [timestamp, line] or [timestamp, line, metadata] tuple")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<LogEntry, A::Error> {
                let timestamp_ns: String = seq
                    .next_element()?
                    .ok_or_else(|| de::Error::invalid_length(0, &self))?;
                let line: String = seq
                    .next_element()?
                    .ok_or_else(|| de::Error::invalid_length(1, &self))?;
                let metadata: HashMap<String, String> = seq.next_element()?.unwrap_or_default();
                Ok(LogEntry {
                    timestamp_ns,
                    line,
                    metadata,
                })
            }
        }

        deserializer.deserialize_seq(LogEntryVisitor)
    }
}

/// One series of a `matrix` result.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct MetricSeries {
    /// Series labels.
    pub metric: HashMap<String, String>,
    /// Samples ordered by timestamp.
    pub values: Vec<Sample>,
}

/// One entry of a `vector` result.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct InstantValue {
    /// Series labels.
    pub metric: HashMap<String, String>,
    /// The sample at the query's evaluation timestamp.
    pub value: Sample,
}

/// A Prometheus-style sample: `[<unix epoch seconds>, "<value>"]`.
///
/// The timestamp is a JSON number (integral seconds serialize without a
/// fractional part, matching Loki), the value a decimal string.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Sample {
    /// Unix timestamp in seconds; may carry sub-second precision.
    pub timestamp: f64,
    /// Sample value rendered as a string, e.g. `"137"`.
    pub value: String,
}

impl Sample {
    pub fn new(timestamp: f64, value: impl Into<String>) -> Self {
        Self {
            timestamp,
            value: value.into(),
        }
    }
}

impl Serialize for Sample {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(2))?;
        // Loki emits whole-second timestamps as integers; only emit a
        // float when there is actual sub-second precision.
        if self.timestamp.fract() == 0.0
            && self.timestamp >= i64::MIN as f64
            && self.timestamp <= i64::MAX as f64
        {
            seq.serialize_element(&(self.timestamp as i64))?;
        } else {
            seq.serialize_element(&self.timestamp)?;
        }
        seq.serialize_element(&self.value)?;
        seq.end()
    }
}

impl<'de> Deserialize<'de> for Sample {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct SampleVisitor;

        impl<'de> Visitor<'de> for SampleVisitor {
            type Value = Sample;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a [timestamp, value] pair")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Sample, A::Error> {
                let timestamp: f64 = seq
                    .next_element()?
                    .ok_or_else(|| de::Error::invalid_length(0, &self))?;
                let value: String = seq
                    .next_element()?
                    .ok_or_else(|| de::Error::invalid_length(1, &self))?;
                Ok(Sample { timestamp, value })
            }
        }

        deserializer.deserialize_seq(SampleVisitor)
    }
}

/// Response of `/loki/api/v1/labels` and `/loki/api/v1/label/{name}/values`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LabelsResponse {
    /// `"success"` or `"error"`.
    pub status: String,
    /// Label names (or values), sorted.
    #[serde(default)]
    pub data: Vec<String>,
}

impl LabelsResponse {
    pub fn success(data: Vec<String>) -> Self {
        Self {
            status: STATUS_SUCCESS.to_string(),
            data,
        }
    }
}

/// Response of `/loki/api/v1/series`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SeriesResponse {
    /// `"success"` or `"error"`.
    pub status: String,
    /// One label set per matching series.
    #[serde(default)]
    pub data: Vec<HashMap<String, String>>,
}

impl SeriesResponse {
    pub fn success(data: Vec<HashMap<String, String>>) -> Self {
        Self {
            status: STATUS_SUCCESS.to_string(),
            data,
        }
    }
}

/// One discovered field in a `/loki/api/v1/detected_fields` response.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DetectedField {
    /// The attribute/field name.
    pub label: String,
    /// Inferred type: `string`, `int`, `float`, or `boolean`.
    #[serde(rename = "type")]
    pub field_type: String,
    /// Approximate distinct-value count over the sampled window.
    pub cardinality: u64,
    /// Parsers needed to extract the field from the line. SignalDB
    /// attributes are the structured-metadata analog, so this is empty.
    #[serde(default)]
    pub parsers: Vec<String>,
}

/// Response of `/loki/api/v1/detected_fields`. Loki returns the bare
/// `fields` + `limit` object (no `status` wrapper).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DetectedFieldsResponse {
    #[serde(default)]
    pub fields: Vec<DetectedField>,
    /// The field limit the response was truncated to.
    pub limit: u32,
}

/// Query execution statistics (`data.stats`).
///
/// SignalDB populates the summary block only; Loki's full statistics
/// tree (querier, ingester, cache breakdowns) is not modeled.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct QueryStatistics {
    pub summary: SummaryStats,
}

/// The `stats.summary` block.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct SummaryStats {
    pub bytes_processed_per_second: i64,
    pub lines_processed_per_second: i64,
    pub total_bytes_processed: i64,
    pub total_lines_processed: i64,
    /// Wall-clock execution time in seconds.
    pub exec_time: f64,
    /// Time spent queued before execution, in seconds.
    pub queue_time: f64,
    pub total_entries_returned: i64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn streams_response_matches_loki_wire_format() {
        let response = QueryResponse::success(QueryResult::Streams(vec![Stream {
            stream: HashMap::from([("service_name".to_string(), "api".to_string())]),
            values: vec![
                LogEntry::new(1_569_266_497_240_578_000, "foo"),
                LogEntry::new(1_569_266_492_548_155_000, "bar"),
            ],
        }]));

        let expected = json!({
            "status": "success",
            "data": {
                "resultType": "streams",
                "result": [
                    {
                        "stream": {"service_name": "api"},
                        "values": [
                            ["1569266497240578000", "foo"],
                            ["1569266492548155000", "bar"]
                        ]
                    }
                ]
            }
        });
        assert_eq!(serde_json::to_value(&response).unwrap(), expected);
    }

    /// An entry's structured metadata is per-line data, distinct from a
    /// stream's labels: two entries in the same stream can carry different
    /// `trace_id`s without splitting into separate streams.
    #[test]
    fn log_entry_with_metadata_appends_a_third_element() {
        let entry = LogEntry::with_metadata(
            1_569_266_497_240_578_000,
            "boom",
            HashMap::from([("trace_id".to_string(), "abc123".to_string())]),
        );

        assert_eq!(
            serde_json::to_value(&entry).unwrap(),
            json!(["1569266497240578000", "boom", {"trace_id": "abc123"}])
        );

        let round_tripped: LogEntry =
            serde_json::from_value(serde_json::to_value(&entry).unwrap()).unwrap();
        assert_eq!(round_tripped, entry);
    }

    /// A bare `[timestamp, line]` pair (no metadata, matching every
    /// pre-3.0 Loki producer) must still deserialize with empty metadata.
    #[test]
    fn log_entry_without_metadata_deserializes_from_a_bare_pair() {
        let entry: LogEntry = serde_json::from_value(json!(["100", "hello"])).unwrap();
        assert_eq!(entry, LogEntry::new(100, "hello"));
        assert!(entry.metadata.is_empty());
    }

    #[test]
    fn matrix_response_matches_loki_wire_format() {
        let response = QueryResponse::success(QueryResult::Matrix(vec![MetricSeries {
            metric: HashMap::from([("level".to_string(), "info".to_string())]),
            values: vec![
                Sample::new(1_588_889_221.0, "137"),
                Sample::new(1_588_889_236.0, "467"),
            ],
        }]));

        let expected = json!({
            "status": "success",
            "data": {
                "resultType": "matrix",
                "result": [
                    {
                        "metric": {"level": "info"},
                        "values": [[1_588_889_221i64, "137"], [1_588_889_236i64, "467"]]
                    }
                ]
            }
        });
        assert_eq!(serde_json::to_value(&response).unwrap(), expected);
    }

    #[test]
    fn vector_response_matches_loki_wire_format() {
        let response = QueryResponse::success(QueryResult::Vector(vec![InstantValue {
            metric: HashMap::new(),
            value: Sample::new(1_588_889_221.0, "1"),
        }]));

        let expected = json!({
            "status": "success",
            "data": {
                "resultType": "vector",
                "result": [{"metric": {}, "value": [1_588_889_221i64, "1"]}]
            }
        });
        assert_eq!(serde_json::to_value(&response).unwrap(), expected);
    }

    #[test]
    fn sample_preserves_subsecond_precision() {
        let sample = Sample::new(1_588_889_221.5, "3");
        assert_eq!(
            serde_json::to_value(&sample).unwrap(),
            json!([1_588_889_221.5, "3"])
        );
    }

    #[test]
    fn query_response_round_trips() {
        let response = QueryResponse::success(QueryResult::Matrix(vec![MetricSeries {
            metric: HashMap::from([("job".to_string(), "worker".to_string())]),
            values: vec![Sample::new(1_588_889_221.0, "42")],
        }]));

        let json = serde_json::to_string(&response).unwrap();
        let parsed: QueryResponse = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, response);
    }

    #[test]
    fn streams_response_round_trips_from_loki_json() {
        let raw = r#"{
            "status": "success",
            "data": {
                "resultType": "streams",
                "result": [
                    {
                        "stream": {"level": "error"},
                        "values": [["1569266497240578000", "boom"]]
                    }
                ],
                "stats": {
                    "summary": {
                        "bytesProcessedPerSecond": 2048,
                        "execTime": 0.25,
                        "totalEntriesReturned": 1
                    }
                }
            }
        }"#;

        let parsed: QueryResponse = serde_json::from_str(raw).unwrap();
        let QueryResult::Streams(streams) = &parsed.data.result else {
            panic!("expected streams result");
        };
        assert_eq!(
            streams[0].values[0],
            LogEntry::new(1_569_266_497_240_578_000, "boom")
        );
        let stats = parsed.data.stats.as_ref().unwrap();
        assert_eq!(stats.summary.bytes_processed_per_second, 2048);
        assert_eq!(stats.summary.exec_time, 0.25);
        assert_eq!(stats.summary.total_entries_returned, 1);
    }

    #[test]
    fn labels_response_matches_loki_wire_format() {
        let response =
            LabelsResponse::success(vec!["level".to_string(), "service_name".to_string()]);
        assert_eq!(
            serde_json::to_value(&response).unwrap(),
            json!({"status": "success", "data": ["level", "service_name"]})
        );
    }

    #[test]
    fn series_response_matches_loki_wire_format() {
        let response = SeriesResponse::success(vec![HashMap::from([(
            "service_name".to_string(),
            "api".to_string(),
        )])]);
        assert_eq!(
            serde_json::to_value(&response).unwrap(),
            json!({"status": "success", "data": [{"service_name": "api"}]})
        );
    }
}

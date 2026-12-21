mod correlate_cap;
pub mod error;
mod graph;
pub mod histogram;
pub mod ir_planner;
pub mod logql;
pub mod logql_metric;
pub(crate) mod logql_stats;
pub mod logs;
pub mod metric_metadata;
pub mod metric_ops;
pub(crate) mod metric_series;
mod page_cut;
mod planner;
pub mod profile;
pub(crate) mod scan;
pub mod search_filter;
pub(crate) mod structural_match;
pub mod table_lookup;
pub mod table_ref;
pub(crate) mod tags_to_ir;
pub mod trace;
pub(crate) mod typed_attrs;
pub(crate) mod warm_index;

/// Parameters carried in the `query_logs` Flight ticket (JSON-encoded).
///
/// Mirrors Loki's range/instant query surface: a LogQL string plus a
/// nanosecond time window, a row limit, and the scan direction.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct LogQueryParams {
    /// The LogQL query string.
    pub query: String,
    /// Inclusive range start, unix epoch nanoseconds.
    pub start: i64,
    /// Inclusive range end, unix epoch nanoseconds.
    pub end: i64,
    /// Maximum rows to return.
    pub limit: u32,
    /// `"forward"` or `"backward"` (default).
    #[serde(default)]
    pub direction: Option<String>,
}

/// Parameters carried in the `query_ir` Flight ticket (JSON-encoded).
///
/// The native Query IR surface: a versioned IR document plus the server-stamped
/// clock the router captured at the ticket boundary. Relative time anchors
/// (`now-1h`) are resolved once against `now_ns`, so every stage of the plan
/// sees identical absolute bounds.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct IrQueryParams {
    /// The IR query document (see `common::query_ir::Document`).
    pub document: serde_json::Value,
    /// Server-received clock, unix epoch nanoseconds, for resolving relative
    /// time anchors deterministically.
    pub now_ns: i64,
    /// Sort, resume and cut the result as one page (`query-result-pagination`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page: Option<common::query_cursor::PageRequest>,
}

/// Parameters carried in the `query_metric` Flight ticket (JSON-encoded).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MetricQueryParams {
    /// The LogQL metric query string.
    pub query: String,
    /// Inclusive range start, unix epoch nanoseconds.
    pub start: i64,
    /// Inclusive range end, unix epoch nanoseconds.
    pub end: i64,
    /// Bucket width in nanoseconds. Absent for a single evaluation at `end`.
    pub step: Option<i64>,
}

/// Parameters shared by the Prometheus metadata Flight tickets.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MetricMetadataParams {
    /// Match any selector. Only label discovery permits an empty list.
    #[serde(alias = "selector", deserialize_with = "deserialize_selectors")]
    pub selectors: Vec<String>,
    /// Inclusive range start, unix epoch nanoseconds.
    pub start: i64,
    /// Inclusive range end, unix epoch nanoseconds.
    pub end: i64,
}

// Older routers sent a single string in series tickets.
fn deserialize_selectors<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
    #[derive(serde::Deserialize)]
    #[serde(untagged)]
    enum Selectors {
        One(String),
        Many(Vec<String>),
    }
    Ok(match <Selectors as serde::Deserialize>::deserialize(d)? {
        Selectors::One(selector) => vec![selector],
        Selectors::Many(selectors) => selectors,
    })
}

/// Parameters carried in the `query_logs_series` Flight ticket.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct LogSeriesParams {
    /// The stream selector, e.g. `{service_name="api"}`.
    pub selector: String,
    /// Inclusive range start, unix epoch nanoseconds.
    pub start: i64,
    /// Inclusive range end, unix epoch nanoseconds.
    pub end: i64,
}

/// Parameters carried in the `query_logs_detected_fields` Flight ticket.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct DetectedFieldsParams {
    /// Optional stream selector restricting the sample, e.g.
    /// `{service_name="api"}`. Empty/absent samples everything in range.
    #[serde(default)]
    pub query: Option<String>,
    /// Inclusive range start, unix epoch nanoseconds.
    pub start: i64,
    /// Inclusive range end, unix epoch nanoseconds.
    pub end: i64,
    /// Maximum number of fields to return.
    pub limit: u32,
}

/// One discovered attribute field: its name, inferred type, and an
/// approximate distinct-value count over the sampled window.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct DetectedField {
    pub label: String,
    #[serde(rename = "type")]
    pub field_type: String,
    pub cardinality: u64,
    /// Parsers Loki would need to extract the field; our attributes are
    /// the structured-metadata analog, so this stays empty.
    pub parsers: Vec<String>,
}

/// Parameters for single-trace lookup.
#[derive(Debug)]
pub struct FindTraceByIdParams {
    pub trace_id: String,
    /// Optional unix-second hint: only consider spans starting at or after this time.
    pub start: Option<i64>,
    /// Optional unix-second hint: only consider spans starting at or before this time.
    pub end: Option<i64>,
}

/// Search parameters carried in the `search_traces` Flight ticket.
///
/// Mirrors the Tempo search API. `spss` (spans per span set) is applied by
/// the router when shaping the HTTP response and is intentionally absent
/// here; unknown JSON fields in the ticket are ignored on deserialization.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct SearchQueryParams {
    pub q: Option<String>,
    pub tags: Option<String>,
    /// Minimum span duration in nanoseconds
    pub min_duration: Option<i64>,
    /// Maximum span duration in nanoseconds
    pub max_duration: Option<i64>,
    pub limit: Option<i32>,
    /// Search window start (unix seconds)
    pub start: Option<i64>,
    /// Search window end (unix seconds)
    pub end: Option<i64>,
}

/// Parameters carried in the `trace_tags` Flight ticket (JSON-encoded).
///
/// Mirrors [`DetectedFieldsParams`]'s shape: an inclusive nanosecond window
/// plus an optional narrowing filter — here the Tempo v2 scope instead of a
/// selector. Omitted (or `None`) `scope` requests all three groups.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct TraceTagsParams {
    /// Inclusive range start, unix epoch nanoseconds.
    pub start: i64,
    /// Inclusive range end, unix epoch nanoseconds.
    pub end: i64,
    #[serde(default)]
    pub scope: Option<tempo_api::TagScope>,
}

/// Parameters carried in the `trace_tag_values` Flight ticket (JSON-encoded).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TraceTagValuesParams {
    /// Inclusive range start, unix epoch nanoseconds.
    pub start: i64,
    /// Inclusive range end, unix epoch nanoseconds.
    pub end: i64,
}

/// Trace attribute tag names discovered in a window, grouped the way the
/// Tempo v2 tag-search endpoint scopes them. The v1 (unscoped) endpoint
/// flattens the three groups into one sorted list via [`Self::flattened`].
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TraceTagNames {
    pub resource: Vec<String>,
    pub span: Vec<String>,
    pub intrinsic: Vec<String>,
}

impl TraceTagNames {
    /// All discovered names across scopes, sorted and de-duplicated.
    pub fn flattened(&self) -> Vec<String> {
        let mut all: Vec<String> = self
            .resource
            .iter()
            .chain(self.span.iter())
            .chain(self.intrinsic.iter())
            .cloned()
            .collect();
        all.sort();
        all.dedup();
        all
    }
}

//! Data model types for TUI client responses.

/// A single trace result from a search query.
#[derive(Debug, Clone)]
pub struct TraceResult {
    /// Hex-encoded trace ID
    pub trace_id: String,
    /// Service name of the root span
    pub root_service: String,
    /// Operation name of the root span
    pub root_operation: String,
    /// Total trace duration in milliseconds
    pub duration_ms: f64,
    /// Number of spans in the trace
    pub span_count: u32,
    /// Human-readable start time
    pub start_time: String,
    /// Span kind of the root span (e.g. `Server`, `Client`)
    pub root_span_kind: String,
}

/// Information about a single span within a trace.
#[derive(Debug, Clone)]
pub struct SpanInfo {
    /// Hex-encoded span ID
    pub span_id: String,
    /// Parent span ID, if any
    pub parent_span_id: Option<String>,
    /// Span operation name
    pub operation: String,
    /// Service that produced this span
    pub service: String,
    /// Start time in milliseconds since trace start
    pub start_time_ms: f64,
    /// Span duration in milliseconds
    pub duration_ms: f64,
    /// Span status (e.g. `Ok`, `Error`)
    pub status: String,
    /// Span kind (e.g. `Server`, `Client`, `Internal`)
    pub kind: String,
    /// Span attributes as a JSON value
    pub attributes: serde_json::Value,
    /// Resource attributes as a JSON value (e.g. service.name, deployment.environment)
    pub resource_attributes: serde_json::Value,
    /// Span events (e.g., exceptions, annotations) as a JSON value
    pub events: serde_json::Value,
    /// Span links (cross-trace references) as a JSON value
    pub links: serde_json::Value,
}

/// Full detail for a single trace, including all spans.
#[derive(Debug, Clone)]
pub struct TraceDetail {
    /// All spans belonging to this trace
    pub spans: Vec<SpanInfo>,
}

/// Metric type enumeration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetricType {
    Gauge,
    Sum,
    Histogram,
    ExponentialHistogram,
    Summary,
}

impl MetricType {
    /// The `metric_type` column value identifying this type's rows in the
    /// wide `metrics` table.
    pub fn metric_type_value(&self) -> &str {
        match self {
            Self::Gauge => "gauge",
            Self::Sum => "sum",
            Self::Histogram => "histogram",
            Self::ExponentialHistogram => "exponential_histogram",
            Self::Summary => "summary",
        }
    }

    /// Get the human-readable label for this metric type.
    pub fn label(&self) -> &str {
        match self {
            Self::Gauge => "Gauge",
            Self::Sum => "Sum",
            Self::Histogram => "Histogram",
            Self::ExponentialHistogram => "Exp. Histogram",
            Self::Summary => "Summary",
        }
    }

    /// Get the single-character badge for this metric type.
    pub fn badge(&self) -> &str {
        match self {
            Self::Gauge => "G",
            Self::Sum => "S",
            Self::Histogram => "H",
            Self::ExponentialHistogram => "E",
            Self::Summary => "Q",
        }
    }

    /// All metric types in discovery order.
    pub fn all() -> &'static [MetricType] {
        &[
            MetricType::Gauge,
            MetricType::Sum,
            MetricType::Histogram,
            MetricType::ExponentialHistogram,
            MetricType::Summary,
        ]
    }
}

/// Information about a metric name.
#[derive(Debug, Clone)]
pub struct MetricNameInfo {
    /// Metric name
    pub name: String,
    /// Metric description
    pub description: String,
    /// Unit of measurement
    pub unit: String,
    /// Metric type
    pub metric_type: MetricType,
}

/// Filters for metric queries.
#[derive(Debug, Clone)]
pub struct MetricFilters {
    /// Filter by service name
    pub service_name: Option<String>,
    /// Maximum number of results
    pub limit: u32,
}

impl Default for MetricFilters {
    fn default() -> Self {
        Self {
            service_name: None,
            limit: 500,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metric_type_values() {
        assert_eq!(MetricType::Gauge.metric_type_value(), "gauge");
        assert_eq!(MetricType::Sum.metric_type_value(), "sum");
        assert_eq!(MetricType::Histogram.metric_type_value(), "histogram");
        assert_eq!(
            MetricType::ExponentialHistogram.metric_type_value(),
            "exponential_histogram"
        );
        assert_eq!(MetricType::Summary.metric_type_value(), "summary");
    }

    #[test]
    fn metric_type_labels() {
        assert_eq!(MetricType::Gauge.label(), "Gauge");
        assert_eq!(MetricType::Sum.label(), "Sum");
        assert_eq!(MetricType::Histogram.label(), "Histogram");
        assert_eq!(MetricType::ExponentialHistogram.label(), "Exp. Histogram");
        assert_eq!(MetricType::Summary.label(), "Summary");
    }

    #[test]
    fn metric_type_badges() {
        assert_eq!(MetricType::Gauge.badge(), "G");
        assert_eq!(MetricType::Sum.badge(), "S");
        assert_eq!(MetricType::Histogram.badge(), "H");
        assert_eq!(MetricType::ExponentialHistogram.badge(), "E");
        assert_eq!(MetricType::Summary.badge(), "Q");
    }

    #[test]
    fn metric_type_all() {
        let all = MetricType::all();
        assert_eq!(all.len(), 5);
        assert_eq!(all[0], MetricType::Gauge);
        assert_eq!(all[1], MetricType::Sum);
        assert_eq!(all[2], MetricType::Histogram);
        assert_eq!(all[3], MetricType::ExponentialHistogram);
        assert_eq!(all[4], MetricType::Summary);
    }

    #[test]
    fn metric_filters_default() {
        let filters = MetricFilters::default();
        assert_eq!(filters.limit, 500);
        assert_eq!(filters.service_name, None);
    }
}

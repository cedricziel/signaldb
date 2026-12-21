//! MCP-specific time hints for the SDK trace projection.

pub(crate) use signaldb_sdk::trace_view::trace_from_response;

/// Build the Query IR document `get_trace` submits: every span of one trace,
/// defaulting to the last 30 days when no `start`/`end` hint is given (a
/// trace opened by pasting its ID may be much older than any short default
/// window).
pub(crate) fn trace_document(
    trace_id: &str,
    start: Option<i64>,
    end: Option<i64>,
) -> serde_json::Value {
    let (range_from, range_to) = crate::server::range_bounds_ns(start, end, "now-30d");
    signaldb_sdk::trace_view::trace_document(trace_id, &range_from, &range_to)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trace_document_defaults_to_the_last_30_days() {
        let doc = trace_document("abc123", None, None);
        assert_eq!(doc["range"]["from"], "now-30d");
        assert_eq!(doc["range"]["to"], "now");
        assert_eq!(doc["from"], "traces");
        assert_eq!(doc["result"], "rows");
    }

    #[test]
    fn trace_document_converts_start_end_hints_to_nanoseconds() {
        let doc = trace_document("abc123", Some(10), Some(20));
        assert_eq!(doc["range"]["from"], "10000000000");
        assert_eq!(doc["range"]["to"], "20000000000");
    }
}

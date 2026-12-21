//! MCP-specific time hints for the SDK trace projection.

pub(crate) use signaldb_sdk::trace_view::trace_from_response;

/// Preserve caller hints and search all retained hours when both are absent.
pub(crate) fn trace_document(
    trace_id: &str,
    start: Option<i64>,
    end: Option<i64>,
) -> serde_json::Value {
    if start.is_none() && end.is_none() {
        return signaldb_sdk::trace_view::bare_trace_document(trace_id);
    }
    let (range_from, range_to) = crate::server::range_bounds_ns(start, end, "now-30d");
    signaldb_sdk::trace_view::trace_document(trace_id, &range_from, &range_to)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trace_document_omits_range_without_hints() {
        let doc = trace_document("abc123", None, None);
        assert!(doc.get("range").is_none());
        assert_eq!(doc["from"], "traces");
        assert_eq!(doc["result"], "trace");
    }

    #[test]
    fn trace_document_converts_start_end_hints_to_nanoseconds() {
        let doc = trace_document("abc123", Some(10), Some(20));
        assert_eq!(doc["range"]["from"], "10000000000");
        assert_eq!(doc["range"]["to"], "20000000000");
    }
}

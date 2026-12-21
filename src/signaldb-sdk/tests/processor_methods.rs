//! Processor write acknowledgments.

/// A write-response body round-trips the `applies_within_seconds` field on
/// the generated write-response type.
#[test]
fn write_response_round_trips_applies_within_seconds() {
    use signaldb_sdk::types::ProcessorWriteResponse;

    let json = serde_json::json!({
        "tenant_id": "acme",
        "name": "redact",
        "signal": "traces",
        "enabled": true,
        "priority": 100,
        "error_mode": "ignore",
        "statements": [],
        "created_at": "2024-01-01T00:00:00Z",
        "updated_at": "2024-01-01T00:00:00Z",
        "status": "ok",
        "applies_within_seconds": 30,
    });
    let response: ProcessorWriteResponse =
        serde_json::from_value(json).expect("write response deserializes");
    assert_eq!(response.applies_within_seconds, 30);
    assert_eq!(response.status, "ok");
}

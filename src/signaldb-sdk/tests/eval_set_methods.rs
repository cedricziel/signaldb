//! Eval-set request and response wire formats.
use signaldb_sdk::types::{AppendCasesOutcome, EvalCaseSource, EvalSetResponse};

/// The generated source enum speaks the server's `kind`-tagged wire format.
#[test]
fn case_source_round_trips_the_kind_tagged_shape() {
    let trace = EvalCaseSource::Trace("4bf92f3577b34da6a3ce929d0e0e4736".to_string());
    let json = serde_json::to_value(&trace).expect("serialize");
    assert_eq!(
        json,
        serde_json::json!({"kind": "trace", "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736"})
    );
    let upload: EvalCaseSource =
        serde_json::from_value(serde_json::json!({"kind": "upload"})).expect("upload");
    assert!(matches!(upload, EvalCaseSource::Upload));
    let hand: EvalCaseSource =
        serde_json::from_value(serde_json::json!({"kind": "hand_written"})).expect("hand");
    assert!(matches!(hand, EvalCaseSource::HandWritten));
}

#[test]
fn responses_deserialize() {
    let set: EvalSetResponse = serde_json::from_value(serde_json::json!({
        "tenant_id": "acme",
        "dataset": "production",
        "name": "triage-golden",
        "agent": "support-triage",
        "case_count": 1,
        "cases": [{"id": "edge-1", "input": "hi", "source": {"kind": "hand_written"}}],
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-01T00:00:00Z",
        "_links": {"self": {"href": "/api/v1/eval-sets/triage-golden"}},
    }))
    .expect("eval set response deserializes");
    assert_eq!(set.case_count, 1);
    assert_eq!(set.cases[0].id, "edge-1");

    let outcome: AppendCasesOutcome = serde_json::from_value(serde_json::json!({
        "added": 1,
        "already_present": 1,
        "added_ids": ["edge-41"],
        "already_present_ids": ["edge-40"],
    }))
    .expect("append outcome deserializes");
    assert_eq!(outcome.added_ids, vec!["edge-41".to_string()]);
}

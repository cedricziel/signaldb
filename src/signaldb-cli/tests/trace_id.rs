use serde_json::{Value, json};
use std::process::Command;

#[test]
fn old_trace_lookup_preserves_tempo_json_and_includes_linked_span_details() {
    let mut server = mockito::Server::new();
    let columns = [
        "span_id",
        "span_name",
        "service_name",
        "start_time_unix_nano",
        "duration_nanos",
        "span_kind",
        "status_code",
        "status_message",
        "span_attributes",
        "span_events",
        "span_links",
    ]
    .map(|name| json!({"name": name, "type": "utf8"}));
    let response = json!({
        "result": "rows",
        "window": {"start_ns": 0, "end_ns": 1700000000000000000i64},
        "columns": columns,
        "rows": [[
            "1", "GET /", "api", "946684800000000000", "5000000",
            "Server", "ERROR", "upstream unavailable", {"http.status_code": 503},
            [{"name":"exception","timestamp_unix_nano":"946684800000000001","attributes":{"retry":true}}],
            [{"trace_id":"abc456","span_id":"2","attributes":{"reason":"retry"}}]
        ]]
    });
    let request = server
        .mock("POST", "/api/v1/query")
        .match_header("authorization", "Bearer sk-test")
        .match_header("x-tenant-id", "acme")
        .match_header("x-dataset-id", "prod")
        .match_body(mockito::Matcher::PartialJson(json!({
            "from": "traces", "result": "rows",
            "range": {"from":"0","to":"now"},
            "pipeline": [{"where":{"field":"trace_id","op":"eq","value":"abc123"}}],
        })))
        .with_header("content-type", "application/json")
        .with_body(response.to_string())
        .create();
    let output = Command::new(env!("CARGO_BIN_EXE_signaldb-cli"))
        .env_clear()
        .args([
            "query",
            "--trace-id",
            "abc123",
            "--url",
            &server.url(),
            "--api-key",
            "sk-test",
            "--tenant-id",
            "acme",
            "--dataset-id",
            "prod",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    request.assert();
    let trace: Value = serde_json::from_slice(&output.stdout).unwrap();
    let legacy: signaldb_sdk::types::Trace = serde_json::from_value(trace.clone()).unwrap();
    assert_eq!(legacy.trace_id, "abc123");
    assert_eq!(legacy.duration_ms, 5);
    assert_eq!(legacy.root_service_name, "api");
    assert_eq!(legacy.start_time_unix_nano, "946684800000000000");
    let span = &trace["spanSets"][0]["spans"][0];
    assert_eq!(
        span["attributes"]["http.status_code"],
        json!({"key":"http.status_code","value":{"intValue":503}})
    );
    assert_eq!(
        span["events"][0]["attributes"]["retry"]["value"]["boolValue"],
        true
    );
    assert_eq!(span["kind"], "Server");
    assert_eq!(span["statusMessage"], "upstream unavailable");
    assert_eq!(
        span["links"][0],
        json!({"traceID":"abc456","spanID":"2","attributes":{"reason":"retry"}})
    );
}

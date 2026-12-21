//! Query wire formats and compatibility routes used by external clients.

mod support;
use signaldb_sdk::Client;
use support::{Scripted, ScriptedServer};

#[tokio::test]
async fn discovery_uses_the_correct_signal_routes() {
    let server = ScriptedServer::start(vec![
        Scripted::ok_json(r#"{"tagNames":["service"]}"#),
        Scripted::ok_json(r#"{"tagValues":["api"]}"#),
        Scripted::ok_json("{}"),
        Scripted::ok_json("{}"),
        Scripted::ok_json("{}"),
        Scripted::ok_json("{}"),
    ])
    .await;
    let client = Client::new(&server.base_url, Default::default()).unwrap();
    let tags = client.search_tags().send().await.unwrap();
    assert_eq!(tags.tag_names, ["service"]);
    let values = client
        .search_tag_values()
        .tag_name("service")
        .send()
        .await
        .unwrap();
    assert_eq!(values.tag_values, ["api"]);
    client.logql_labels().send().await.unwrap();
    client
        .logql_label_values()
        .name("pod")
        .send()
        .await
        .unwrap();
    client.promql_labels().send().await.unwrap();
    client
        .promql_label_values()
        .name("job")
        .send()
        .await
        .unwrap();
    let seen = server.seen();
    assert!(seen.iter().all(|r| r.method == "GET"));
    assert_eq!(
        seen.iter().map(|r| r.path.as_str()).collect::<Vec<_>>(),
        [
            "/tempo/api/search/tags",
            "/tempo/api/search/tag/service/values",
            "/loki/api/v1/labels",
            "/loki/api/v1/label/pod/values",
            "/prometheus/api/v1/labels",
            "/prometheus/api/v1/label/job/values",
        ]
    );
}

#[test]
fn ir_request_round_trips_the_versioned_document() {
    use signaldb_sdk::types::{QueryIrRequest, QueryRange};

    let request = QueryIrRequest {
        ir_version: 1,
        from: "logs".to_string(),
        range: Some(QueryRange {
            from: "now-1h".to_string(),
            to: "now".to_string(),
        }),
        result: "rows".to_string(),
        fields: None,
        focus: None,
        depth: None,
        trace_id: None,
        step: None,
        constant: None,
        baseline: None,
        page: None,
        tail: None,
        pipeline: vec![
            serde_json::from_value(serde_json::json!({
                "where": { "field": "service.name", "op": "eq", "value": "api" }
            }))
            .unwrap(),
        ],
    };
    // Serializes to the versioned IR document shape and back.
    let json = serde_json::to_value(&request).unwrap();
    assert_eq!(json["irVersion"], 1);
    assert_eq!(json["from"], "logs");
    let round: QueryIrRequest = serde_json::from_value(json).unwrap();
    assert_eq!(round.result, "rows");
}

/// A `match` stage's span-set order is significant (it orders each row's
/// `spansets` column), so a document passed through the SDK's typed stages
/// must reach the server with its span-sets in declaration order.
#[test]
fn match_stage_keeps_span_set_declaration_order() {
    use signaldb_sdk::types::IrStage;

    let names = ["zeta", "alpha", "mid", "beta", "omega", "gamma"];
    let spansets: serde_json::Map<String, serde_json::Value> = names
        .iter()
        .map(|n| {
            let leaf = serde_json::json!({ "field": "span.name", "op": "eq", "value": n });
            (n.to_string(), leaf)
        })
        .collect();
    let stage = serde_json::json!({
        "match": {
            "spansets": spansets,
            "relations": [{ "left": "zeta", "op": "child", "right": "alpha" }]
        }
    });

    let typed: IrStage = serde_json::from_value(stage).unwrap();
    let text = serde_json::to_string(&typed).unwrap();
    let positions: Vec<usize> = names
        .iter()
        .map(|n| text.find(&format!("\"{n}\":")).unwrap())
        .collect();
    assert!(positions.is_sorted(), "span-sets reordered: {text}");
}

/// Duplicate span-set names are not the SDK's to resolve: both entries go
/// out in order, and the server rejects the document when it validates it.
#[test]
fn match_stage_keeps_duplicate_span_set_names() {
    let text = r#"{"match":{"spansets":{"a":{"field":"span.name","op":"eq","value":"first"},"a":{"field":"span.name","op":"eq","value":"second"}}}}"#;

    let typed: signaldb_sdk::types::IrStage = serde_json::from_str(text).unwrap();
    let signaldb_sdk::types::IrStage::Match(stage) = &typed else {
        panic!("not a match stage: {typed:?}");
    };
    let names: Vec<&str> = stage.spansets.0.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(names, ["a", "a"]);
    assert_eq!(serde_json::to_string(&typed).unwrap(), text);
}

#[tokio::test]
async fn client_forwards_credentials_via_default_headers() {
    use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};
    let server = ScriptedServer::start(vec![Scripted::ok_json(r#"{"tenants":[]}"#)]).await;
    let mut headers = HeaderMap::new();
    headers.insert(
        AUTHORIZATION,
        HeaderValue::from_static("Bearer sk-tenant-key"),
    );
    headers.insert("x-tenant-id", HeaderValue::from_static("acme"));

    let http = reqwest::Client::builder()
        .default_headers(headers)
        .build()
        .expect("reqwest client builds");

    let client =
        Client::new_with_client(&server.base_url, http, signaldb_sdk::RetryPolicy::default());
    client
        .list_tenants()
        .send()
        .await
        .expect("mock server responds to list_tenants");

    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(
        seen[0].header("authorization"),
        Some("Bearer sk-tenant-key")
    );
    assert_eq!(seen[0].header("x-tenant-id"), Some("acme"));
}

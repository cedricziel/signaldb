//! Schema registry resolution and batch lookup.

mod support;

#[tokio::test]
async fn batch_lookup_sends_keys_as_one_query_parameter() {
    let server =
        support::ScriptedServer::start(vec![support::Scripted::ok_json(r#"{"hits":[]}"#)]).await;
    let client = signaldb_sdk::Client::new(&server.base_url, Default::default()).unwrap();
    client
        .schema_search_attributes()
        .keys("service.name,k8s.pod.uid")
        .send()
        .await
        .unwrap();
    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].method, "GET");
    assert_eq!(
        seen[0].path,
        "/api/v1/schema/attributes?keys=service.name%2Ck8s.pod.uid"
    );
}

/// The resolve envelope (`{ key, primary, hits }`) round-trips through the
/// generated types with namespace-tagged hits in precedence order.
#[test]
fn attribute_resolution_round_trips_precedence_envelope() {
    use signaldb_sdk::types::AttributeResolution;

    let json = serde_json::json!({
        "key": "service.name",
        "primary": hit("acme", "1.0.0", "custom"),
        "hits": [hit("acme", "1.0.0", "custom"), hit("otel", "1.43.0", "bundled")]
    });
    let resolution: AttributeResolution =
        serde_json::from_value(json).expect("resolution deserializes");
    assert_eq!(resolution.key, "service.name");
    assert_eq!(
        resolution.primary.as_ref().map(|h| h.namespace.as_str()),
        Some("acme")
    );
    let namespaces: Vec<&str> = resolution
        .hits
        .iter()
        .map(|h| h.namespace.as_str())
        .collect();
    assert_eq!(namespaces, ["acme", "otel"]);
}

fn hit(namespace: &str, version: &str, source: &str) -> serde_json::Value {
    serde_json::json!({
        "key": "service.name",
        "namespace": namespace,
        "version": version,
        "source": source,
        "group_id": "registry.service",
        "type": "string",
        "brief": "Logical name of the service.",
    })
}

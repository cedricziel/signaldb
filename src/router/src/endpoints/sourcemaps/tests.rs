use super::*;
use crate::endpoints::test_querier::{Reply, state_with_reply};
use axum::{body::Body, http::Request};
use common::auth::TenantSource;
use common::catalog::Catalog;
use common::config::Configuration;
use common::{
    auth::Authenticator,
    config::{DatasetConfig, TenantConfig},
};
use datafusion::arrow::array::{ArrayRef, MapBuilder, RecordBatch, StringArray, StringBuilder};
use serde_json::json;
use tower::ServiceExt;

const MAP: &[u8] = br#"{"version":3,"sources":["src/App.tsx"],"names":["render"],"mappings":";AACEA,K","sourcesContent":["SECRET"]}"#;

fn context(tenant: &str, dataset: &str) -> TenantContext {
    TenantContext::new(
        tenant.into(),
        dataset.into(),
        tenant.into(),
        dataset.into(),
        None,
        TenantSource::Config,
    )
}

#[tokio::test]
async fn upload_and_read_are_scoped_and_fall_back_per_frame() {
    let mut config = Configuration::default();
    config.storage.dsn = "memory://".into();
    config.auth.tenants = vec![TenantConfig {
        id: "one".into(),
        slug: "one".into(),
        name: "One".into(),
        default_dataset: Some("prod".into()),
        datasets: vec![DatasetConfig {
            id: "prod".into(),
            slug: "prod".into(),
            is_default: true,
            storage: None,
        }],
        api_keys: vec![],
        schema_config: None,
        limits: None,
    }];
    let catalog = Catalog::new("sqlite::memory:").await.unwrap();
    catalog.sync_config_tenants(&config.auth).await.unwrap();
    for (name, scope) in [("publisher", "tenant:manage"), ("reader", "logs:read")] {
        catalog
            .upsert_scoped_api_key(
                "one",
                &Authenticator::hash_api_key(name),
                Some(name),
                None,
                None,
                Some(&[scope.into()]),
                None,
            )
            .await
            .unwrap();
    }
    let mut attrs = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    attrs.keys().append_value("service.version");
    attrs.values().append_value("r1");
    attrs.append(true).unwrap();
    let batch = RecordBatch::try_from_iter([
        (
            "exception_stacktrace",
            Arc::new(StringArray::from(vec!["Ci@/assets/a.js:2:1"])) as ArrayRef,
        ),
        ("resource_attributes", Arc::new(attrs.finish()) as ArrayRef),
    ])
    .unwrap();
    let state = state_with_reply(catalog, config, Some(Reply::Batches(vec![batch]))).await;
    let app = crate::create_router(state.clone());
    let upload = |token: &str, bytes: &'static [u8]| {
        app.clone().oneshot(
            Request::post("/api/v1/sourcemaps?release=r1&bundle=%2Fassets%2Fa.js")
                .header("authorization", format!("Bearer {token}"))
                .header("x-tenant-id", "one")
                .header("x-dataset-id", "prod")
                .body(Body::from(bytes))
                .unwrap(),
        )
    };
    assert_eq!(
        upload("reader", MAP).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        upload("publisher", MAP).await.unwrap().status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        upload("publisher", b"{}").await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    let query = json!({
        "irVersion":1,"from":"logs","result":"rows",
        "range":{"from":"now-1h","to":"now"},
        "fields":["exception.stacktrace","resource.attributes"],"pipeline":[]
    });
    let response = app
        .clone()
        .oneshot(
            Request::post("/api/v1/query")
                .header("authorization", "Bearer reader")
                .header("x-tenant-id", "one")
                .header("x-dataset-id", "prod")
                .header("content-type", "application/json")
                .body(Body::from(query.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let body = axum::body::to_bytes(response.into_body(), 65536)
        .await
        .unwrap();
    let result: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(result["rows"][0][0], "render@src/App.tsx:2:3", "{result}");
    let ctx = context("one", "prod");
    let stored = store(&state, &ctx)
        .unwrap()
        .get(&key(&ctx, "r1", "/assets/a.js"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(!std::str::from_utf8(&stored).unwrap().contains("SECRET"));
    let raw = "Error\nCi@https://example.org/assets/a.js?v=2:2:5\n    at Ci (/assets/a.js:2:1)\nCi@/assets/a.js:2:6\nCi@/assets/a.js:3:1\nCi@/other.js:2:1";
    for (tenant, dataset, release, matched) in [
        ("one", "prod", "r1", true),
        ("two", "prod", "r1", false),
        ("one", "dev", "r1", false),
        ("one", "prod", "r2", false),
    ] {
        let mut rows = vec![vec![json!(raw), json!({"service.version":release})]];
        symbolize(&state, &context(tenant, dataset), &mut rows, 0, 1).await;
        let expected = if matched {
            raw.replace(
                "Ci@https://example.org/assets/a.js?v=2:2:5",
                "render@src/App.tsx:2:3",
            )
            .replace("Ci (/assets/a.js:2:1)", "render (src/App.tsx:2:3)")
        } else {
            raw.to_owned()
        };
        assert_eq!(rows[0][0], expected);
    }
}

#[test]
fn rejects_bad_segments_and_unsafe_frame_text() {
    for mappings in [
        "A!",
        "ACAA",
        "AAAAE",
        "g",
        "ggggggggggggggA",
        "AAAA,D",
        "AA",
    ] {
        assert!(
            Map::parse(
                &serde_json::to_vec(&json!({"version":3,"sources":["x"],"mappings":mappings}))
                    .unwrap()
            )
            .is_none(),
            "{mappings}"
        );
    }
    assert!(Map::parse(br#"{"version":3,"sources":["x\ninjected"],"mappings":"AAAA"}"#).is_none());
    assert!(Frame::parse("a@file:///etc/passwd:1:1").is_none());
    assert!(asset_name("/assets/../private.js").is_none());
    assert!(asset_name("/assets/%2e%2e.js").is_none());
}

#[tokio::test]
async fn shipped_assets_only_apply_to_the_configured_frontend_release_and_dataset() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("assets")).unwrap();
    std::fs::write(dir.path().join("assets/index-hash.js.map"), MAP).unwrap();
    let ui = common::config::FrontendMonitoringConfig {
        enabled: true,
        tenant_id: "one".into(),
        dataset_id: "prod".into(),
        ..Default::default()
    };
    let current = env!("CARGO_PKG_VERSION");
    for (tenant, dataset, release, matched) in [
        ("one", "prod", current, true),
        ("two", "prod", current, false),
        ("one", "other", current, false),
        ("one", "prod", "old", false),
    ] {
        let bytes = shipped_map(
            &ui,
            &context(tenant, dataset),
            release,
            "/assets/index-hash.js",
            dir.path(),
        )
        .await;
        assert_eq!(bytes.as_deref(), matched.then_some(MAP));
    }
}

#[test]
fn nullable_sources_keep_their_indices_after_storage() {
    let map =
        Map::parse(br#"{"version":3,"sources":["a.ts",null,"b.ts"],"mappings":"AAAA,CCAA,CCAA"}"#)
            .unwrap();
    let stored = Map::parse(&map.stripped().unwrap()).unwrap();
    assert_eq!(stored.lookup(1, 1), Some(("a.ts:1:1".into(), None)));
    assert_eq!(stored.lookup(1, 2), None);
    assert_eq!(stored.lookup(1, 3), Some(("b.ts:1:1".into(), None)));
    assert!(Map::parse(br#"{"version":3,"sources":[],"names":[null],"mappings":""}"#).is_none());
}

#[test]
fn out_of_order_positions_use_deltas_in_encoded_order() {
    let map = Map::parse(br#"{"version":3,"sources":["a.ts"],"mappings":"CAAA,DAAC"}"#).unwrap();
    assert_eq!(map.lookup(1, 1), Some(("a.ts:1:2".into(), None)));
    assert_eq!(map.lookup(1, 2), Some(("a.ts:1:1".into(), None)));
}

#[test]
fn stripped_map_over_limit_is_a_size_error() {
    let body = br#"{"version":3,"sources":["a.ts"],"mappings":"AAAA"}"#;
    let err = prepare(body, body.len()).unwrap_err();
    assert_eq!(err.status, StatusCode::PAYLOAD_TOO_LARGE);
}

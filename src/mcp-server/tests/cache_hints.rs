//! Regression test for SEP-2549 cache hints on paginated/read results.
//!
//! Protocol version `2026-07-28` requires `ttlMs`/`cacheScope` on
//! `ListToolsResult`, `ListResourcesResult`, and `ReadResourceResult`. rmcp
//! keeps them optional on the Rust side for backwards compatibility, so a
//! server that forgets to set them still round-trips fine against another
//! rmcp client — but a spec-conformant client that negotiates
//! `2026-07-28` rejects the response outright ("Invalid result for
//! tools/list": `ttlMs` missing, `cacheScope` missing). Assert the fields are
//! actually populated, not just that the call succeeds.

mod common;

use mcp_server::apps::TRACE_APP_URI;
use rmcp::model::{CacheScope, ReadResourceRequestParams};

#[tokio::test]
async fn legacy_initialize_omits_cache_hints() {
    let client = common::connect().await;
    let result = client.list_tools(None).await.expect("tools/list succeeds");
    assert_eq!(result.ttl_ms, None);
    assert_eq!(result.cache_scope, None);
    client.cancel().await.ok();
}

#[tokio::test]
async fn list_tools_result_carries_cache_hints() {
    let client = common::connect_discover().await;

    let result = client.list_tools(None).await.expect("tools/list succeeds");
    assert!(
        result.ttl_ms.is_some(),
        "tools/list must set `ttlMs`, required by protocol 2026-07-28 (SEP-2549)"
    );
    assert_eq!(
        result.cache_scope,
        Some(CacheScope::Private),
        "tool metadata (e.g. UI `_meta`) varies per client capability, so the \
         result must not be marked publicly cacheable"
    );

    client.cancel().await.ok();
}

#[tokio::test]
async fn list_resources_result_carries_cache_hints() {
    let client = common::connect_discover().await;

    let result = client
        .list_resources(None)
        .await
        .expect("resources/list succeeds");
    assert!(
        result.ttl_ms.is_some(),
        "resources/list must set `ttlMs`, required by protocol 2026-07-28 (SEP-2549)"
    );
    assert!(
        result.cache_scope.is_some(),
        "resources/list must set `cacheScope`, required by protocol 2026-07-28 (SEP-2549)"
    );

    client.cancel().await.ok();
}

#[tokio::test]
async fn read_resource_result_carries_cache_hints() {
    let client = common::connect_discover().await;

    let result = client
        .read_resource(ReadResourceRequestParams::new(TRACE_APP_URI))
        .await
        .expect("resources/read succeeds");
    assert!(
        result.ttl_ms.is_some(),
        "resources/read must set `ttlMs`, required by protocol 2026-07-28 (SEP-2549)"
    );
    assert!(
        result.cache_scope.is_some(),
        "resources/read must set `cacheScope`, required by protocol 2026-07-28 (SEP-2549)"
    );

    client.cancel().await.ok();
}

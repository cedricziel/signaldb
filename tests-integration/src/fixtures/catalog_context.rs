//! Catalog test context for integration testing
//!
//! Provides both PostgreSQL-backed and in-memory catalog contexts for tests.

use anyhow::Result;
use common::catalog::Catalog;
use common::catalog_manager::CatalogManager;
use std::sync::Arc;

/// Test context for catalog operations
pub struct CatalogTestContext {
    pub catalog_manager: Arc<CatalogManager>,
    _backends: Option<crate::test_helpers::TestBackends>,
}

impl CatalogTestContext {
    /// Creates an in-memory catalog for fast tests
    ///
    /// This is the preferred mode for unit-style integration tests as it's fast
    /// and doesn't require external dependencies.
    pub async fn new_in_memory() -> Result<Self> {
        let catalog_manager = Arc::new(CatalogManager::new_in_memory().await?);

        Ok(Self {
            catalog_manager,
            _backends: None,
        })
    }

    pub async fn new() -> Result<Self> {
        Self::with_source(false).await
    }

    pub(super) async fn with_source(attach: bool) -> Result<Self> {
        let backends = crate::test_helpers::TestBackends::new(None).await?;
        let mut config = common::config::Configuration::default();
        config.schema.catalog_uri = backends.catalog_dsn.clone();
        config.database.dsn = backends.catalog_dsn.clone();
        config.storage.dsn = backends.storage_dsn.clone();
        let mut manager = CatalogManager::new(config).await?;
        if attach {
            let source = Arc::new(Catalog::new(&backends.catalog_dsn).await?);
            manager = manager.with_tenant_source(source);
        }
        Ok(Self {
            catalog_manager: Arc::new(manager),
            _backends: Some(backends),
        })
    }

    /// Creates an in-memory catalog wired with a database `Catalog` as the
    /// additional tenant source, so `list_active_tenants()` (the registry
    /// consumers like the compactor drive lifecycle off) returns the union of
    /// config-defined and database-created tenants. Use this to test
    /// registry-driven behavior for a tenant that exists only in the
    /// database, with no `[[auth.tenants]]` config entry.
    pub async fn new_in_memory_with_tenant_source(tenant_source: Arc<Catalog>) -> Result<Self> {
        let catalog_manager = Arc::new(
            CatalogManager::new_in_memory()
                .await?
                .with_tenant_source(tenant_source),
        );

        Ok(Self {
            catalog_manager,
            _backends: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn tables_in_distinct_namespaces_have_distinct_identities() -> Result<()> {
        let ctx = CatalogTestContext::new().await?;

        // The catalog manager should be able to create and load a table,
        // proving the in-memory catalog is actually wired up and usable
        // rather than merely constructed.
        let table = ctx
            .catalog_manager
            .ensure_table("test_tenant", "test_dataset", "traces")
            .await?;

        assert_eq!(table.identifier().name(), "traces");

        // Same table name under a different tenant/dataset must yield a
        // DISTINCT table identity — a regression that drops or swaps the
        // tenant/dataset namespace would route both to one table while every
        // terminal-name assertion still passes.
        let other = ctx
            .catalog_manager
            .ensure_table("other_tenant", "other_dataset", "traces")
            .await?;
        assert_eq!(other.identifier().name(), "traces");
        assert_ne!(
            table.identifier().namespace(),
            other.identifier().namespace(),
            "same table name under different tenant/dataset must not share a namespace"
        );
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_key_lookups_stay_tenant_scoped_across_two_waves() -> Result<()> {
        check_concurrent_key_lookups(64).await
    }

    #[tokio::test]
    #[ignore = "extended catalog load sweep in the nightly backend matrix"]
    async fn catalog_load_keeps_concurrent_key_lookups_tenant_scoped() -> Result<()> {
        check_concurrent_key_lookups(4096).await
    }

    async fn check_concurrent_key_lookups(requests: usize) -> Result<()> {
        use futures::{StreamExt, TryStreamExt, stream};
        let ctx = CatalogTestContext::with_source(true).await?;
        let catalog = ctx.catalog_manager.tenant_source().unwrap();
        catalog
            .upsert_tenant("one", "One", None, "database")
            .await?;
        catalog
            .upsert_tenant("two", "Two", None, "database")
            .await?;
        catalog.upsert_api_key("one", "first", None).await?;
        catalog.upsert_api_key("two", "second", None).await?;
        stream::iter(
            [("first", "one"), ("second", "two")]
                .into_iter()
                .cycle()
                .take(requests),
        )
        .map(|(key, tenant)| async move {
            let record = catalog.validate_api_key(key).await?.unwrap();
            assert_eq!(record.tenant_id, tenant);
            Ok::<_, sqlx::Error>(())
        })
        .buffer_unordered(32)
        .try_collect::<Vec<_>>()
        .await?;
        Ok(())
    }
}

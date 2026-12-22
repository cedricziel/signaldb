//! Storage test context for integration testing
//!
//! Provides both MinIO (S3-compatible) and in-memory storage contexts for tests.

use anyhow::Result;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use std::sync::Arc;

/// Test context for object storage operations
pub struct StorageTestContext {
    pub object_store: Arc<dyn ObjectStore>,
    _storage_mode: StorageMode,
}

enum StorageMode {
    InMemory,
    CatalogDsn,
    Minio {
        _context: Box<crate::test_helpers::MinioTestContext>,
    },
}

impl StorageTestContext {
    /// Creates in-memory storage for fast tests
    ///
    /// This is the preferred mode for unit-style integration tests.
    pub async fn new_in_memory() -> Result<Self> {
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;

        Ok(Self {
            object_store,
            _storage_mode: StorageMode::InMemory,
        })
    }

    pub async fn new() -> Result<Self> {
        let (_, use_minio) = crate::test_helpers::selected_backends()?;
        if !use_minio {
            return Self::new_in_memory().await;
        }
        let ctx = crate::test_helpers::MinioTestContext::new().await?;
        Ok(Self {
            object_store: common::storage::create_object_store_from_dsn(ctx.dsn.as_str())?,
            _storage_mode: StorageMode::Minio {
                _context: Box::new(ctx),
            },
        })
    }

    pub(super) fn from_catalog(manager: &common::catalog_manager::CatalogManager) -> Result<Self> {
        let dsn = &manager.config().storage.dsn;
        Ok(Self {
            object_store: common::storage::create_object_store_from_dsn(dsn)?,
            _storage_mode: StorageMode::CatalogDsn,
        })
    }

    /// Lists all objects in storage (for verification)
    pub async fn list_all_objects(&self) -> Result<Vec<String>> {
        use futures::TryStreamExt;
        let metas: Vec<_> = self.object_store.list(None).try_collect().await?;
        Ok(metas.into_iter().map(|m| m.location.to_string()).collect())
    }

    /// Gets object count for a specific prefix
    pub async fn count_objects(&self, prefix: &str) -> Result<usize> {
        use futures::TryStreamExt;
        let prefix_path = object_store::path::Path::from(prefix);
        let metas: Vec<_> = self
            .object_store
            .list(Some(&prefix_path))
            .try_collect()
            .await?;
        Ok(metas.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use object_store::ObjectStoreExt;
    use object_store::path::Path;

    #[tokio::test]
    async fn multipart_retry_publishes_only_after_completion() -> Result<()> {
        use common::testing::failing_store::{FailingObjectStore, Operation};
        use object_store::Error;

        let ctx = StorageTestContext::new().await?;
        let store = FailingObjectStore::new(ctx.object_store.clone());
        let path = Path::from("data/rewrite.parquet");
        store.fail_on(
            Operation::Multipart,
            &path,
            1,
            Error::Generic {
                store: "fixture",
                source: "unavailable".into(),
            },
        );
        assert!(matches!(
            store.put_multipart(&path).await,
            Err(Error::Generic {
                store: "fixture",
                ..
            })
        ));

        let mut upload = store.put_multipart(&path).await?;
        upload.put_part("rewritten".into()).await?;
        assert!(matches!(
            ctx.object_store.head(&path).await,
            Err(Error::NotFound { .. })
        ));
        upload.complete().await?;
        assert_eq!(
            ctx.object_store.get(&path).await?.bytes().await?,
            "rewritten"
        );
        Ok(())
    }

    #[tokio::test]
    async fn storage_lists_the_written_object() -> Result<()> {
        let ctx = StorageTestContext::new().await?;

        // Write a test object
        let path = Path::from("test/file.txt");
        let data = Bytes::from("test data");
        ctx.object_store.put(&path, data.into()).await?;

        // Verify we can list it
        let objects = ctx.list_all_objects().await?;
        assert_eq!(objects.len(), 1);
        assert!(objects[0].contains("test/file.txt"));

        Ok(())
    }

    #[tokio::test]
    async fn test_count_objects_with_prefix() -> Result<()> {
        let ctx = StorageTestContext::new().await?;

        // Write multiple objects with different prefixes
        for i in 0..5 {
            let path = Path::from(format!("tenant1/data/{}.parquet", i));
            ctx.object_store
                .put(&path, Bytes::from("data").into())
                .await?;
        }

        for i in 0..3 {
            let path = Path::from(format!("tenant2/data/{}.parquet", i));
            ctx.object_store
                .put(&path, Bytes::from("data").into())
                .await?;
        }

        // Count objects for tenant1
        let tenant1_count = ctx.count_objects("tenant1/").await?;
        assert_eq!(tenant1_count, 5);

        // Count objects for tenant2
        let tenant2_count = ctx.count_objects("tenant2/").await?;
        assert_eq!(tenant2_count, 3);

        Ok(())
    }
}

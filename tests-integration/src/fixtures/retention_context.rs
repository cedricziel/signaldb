//! Retention test context combining catalog, storage, and configuration
//!
//! Provides a complete test environment for retention enforcement testing.

use super::{CatalogTestContext, StorageTestContext};
use anyhow::Result;
use common::catalog::Catalog;
use compactor::metrics::CompactionMetrics;
use compactor::planner::PlannerConfig;
use std::sync::Arc;
use writer::IcebergTableWriter;

/// Complete test context for retention enforcement testing
pub struct RetentionTestContext {
    pub catalog: CatalogTestContext,
    pub storage: StorageTestContext,
    pub planner_config: PlannerConfig,
    pub metrics: CompactionMetrics,
}

/// A table of `files` files at successive instants.
///
/// File `i` holds `rows_per_file` rows spread over
/// `[base_timestamp + i * file_span_ms, base_timestamp + (i + 1) * file_span_ms)`,
/// so no two files overlap in time and the newest rows live in the last file
/// — the layout sequential ingest produces.
#[derive(Debug, Clone)]
pub struct SequentialLayout {
    pub files: usize,
    pub rows_per_file: usize,
    /// Epoch millis of the first file's first row.
    pub base_timestamp: i64,
    pub file_span_ms: i64,
}

impl SequentialLayout {
    /// Rows across every file of the layout.
    pub fn total_rows(&self) -> usize {
        self.files * self.rows_per_file
    }
}

/// Configuration for generating test data
#[derive(Debug, Clone)]
pub struct DataGeneratorConfig {
    /// Number of partitions (days/hours) to generate
    pub partition_count: usize,
    /// Files per partition
    pub files_per_partition: usize,
    /// Rows per file
    pub rows_per_file: usize,
    /// Base timestamp (oldest data) in milliseconds
    pub base_timestamp: i64,
    /// Partition granularity
    pub partition_granularity: PartitionGranularity,
}

#[derive(Debug, Clone, Copy)]
pub enum PartitionGranularity {
    Hour,
    Day,
}

impl PartitionGranularity {
    /// Returns the duration in milliseconds
    pub fn to_millis(self) -> i64 {
        match self {
            Self::Hour => 60 * 60 * 1000,
            Self::Day => 24 * 60 * 60 * 1000,
        }
    }
}

impl Default for DataGeneratorConfig {
    fn default() -> Self {
        Self {
            partition_count: 10,
            files_per_partition: 5,
            rows_per_file: 100,
            base_timestamp: 1700000000000, // Nov 14, 2023
            partition_granularity: PartitionGranularity::Day,
        }
    }
}

/// Information about a generated partition
#[derive(Debug, Clone)]
pub struct PartitionInfo {
    pub partition_id: String,
    pub timestamp_range: (i64, i64),
    pub file_count: usize,
    pub row_count: usize,
}

/// Information about a table created for testing
#[derive(Debug, Clone)]
pub struct TableInfo {
    pub tenant_id: String,
    pub dataset_id: String,
    pub table_name: String,
    pub partitions: Vec<PartitionInfo>,
}

/// The `PlannerConfig` shared by every in-memory `RetentionTestContext`
/// constructor. Tests write data into recent hours and expect it to be
/// compactable immediately; a production lateness allowance would defer
/// every generated partition as still open.
fn test_planner_config() -> PlannerConfig {
    PlannerConfig {
        file_count_threshold: 10,
        max_input_file_size_bytes: 64 * 1024 * 1024,
        target_file_size_bytes: 128 * 1024 * 1024,
        partition_lateness: std::time::Duration::ZERO,
        max_partition_input_bytes: 0,
    }
}

impl RetentionTestContext {
    /// Creates a new retention test context with in-memory implementations
    pub async fn new_in_memory() -> Result<Self> {
        let catalog = CatalogTestContext::new_in_memory().await?;
        let storage = StorageTestContext::new_in_memory().await?;

        Ok(Self {
            catalog,
            storage,
            planner_config: test_planner_config(),
            metrics: CompactionMetrics::new(),
        })
    }

    /// Creates a new retention test context (defaults to in-memory)
    pub async fn new() -> Result<Self> {
        Self::with_source(false).await
    }

    pub async fn with_source(source: bool) -> Result<Self> {
        let catalog = CatalogTestContext::with_source(source).await?;
        let storage = StorageTestContext::from_catalog(&catalog.catalog_manager)?;
        Ok(Self {
            catalog,
            storage,
            planner_config: test_planner_config(),
            metrics: CompactionMetrics::new(),
        })
    }

    /// Creates a retention test context whose `CatalogManager` is wired with
    /// a database `Catalog` as the additional tenant source, so tenants
    /// enumerated through the registry (`list_active_tenants`, the
    /// enumeration the compactor's retention loop drives off) include
    /// database-created tenants alongside config-defined ones.
    pub async fn new_in_memory_with_tenant_source(tenant_source: Arc<Catalog>) -> Result<Self> {
        let catalog = CatalogTestContext::new_in_memory_with_tenant_source(tenant_source).await?;
        let storage = StorageTestContext::new_in_memory().await?;

        Ok(Self {
            catalog,
            storage,
            planner_config: test_planner_config(),
            metrics: CompactionMetrics::new(),
        })
    }

    /// Creates a table and populates it with test data
    ///
    /// This is a helper method that creates an Iceberg table writer and
    /// prepares it for data generation. The actual data generation is handled
    /// by the generators module.
    pub async fn create_table(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        table_name: &str,
    ) -> Result<IcebergTableWriter> {
        let writer = crate::test_support::writer_with_type_authority(
            &self.catalog.catalog_manager,
            tenant_id.to_string(),
            dataset_id.to_string(),
            table_name.to_string(),
        )
        .await?;

        Ok(writer)
    }

    /// Returns a reference to the catalog manager
    pub fn catalog_manager(&self) -> &Arc<common::catalog_manager::CatalogManager> {
        &self.catalog.catalog_manager
    }

    /// Returns a reference to the object store
    pub fn object_store(&self) -> &Arc<dyn object_store::ObjectStore> {
        &self.storage.object_store
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_create_retention_context() -> Result<()> {
        let ctx = RetentionTestContext::new_in_memory().await?;

        // Exercise the context end-to-end by creating a real Iceberg table
        // through it, proving the catalog and storage components are wired
        // together correctly rather than merely constructed.
        let writer = ctx
            .create_table("test_tenant", "test_dataset", "traces")
            .await?;

        assert_eq!(writer.table_identifier().name(), "traces");
        // The writer's table identity must preserve the tenant/dataset
        // namespace, not just the terminal name.
        assert_eq!(
            writer.table_identifier().namespace().to_string(),
            "test_tenant.test_dataset",
            "writer table identity must carry the tenant/dataset namespace"
        );
        Ok(())
    }

    #[test]
    fn test_partition_granularity_millis() {
        assert_eq!(PartitionGranularity::Hour.to_millis(), 60 * 60 * 1000);
        assert_eq!(PartitionGranularity::Day.to_millis(), 24 * 60 * 60 * 1000);
    }

    #[test]
    fn test_data_generator_config_default() {
        let config = DataGeneratorConfig::default();
        assert_eq!(config.partition_count, 10);
        assert_eq!(config.files_per_partition, 5);
        assert_eq!(config.rows_per_file, 100);
    }
}

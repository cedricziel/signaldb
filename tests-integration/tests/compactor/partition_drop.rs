//! Retention decisions checked against the live Iceberg snapshot.

use anyhow::{Context, Result};
use compactor::iceberg::PartitionManager;
use compactor::retention::config::RetentionConfig;
use compactor::retention::enforcer::{RetentionEnforcer, RetentionRunResult};
use compactor::retention::metrics::RetentionMetrics;
use std::time::Duration;
use tests_integration::compaction_helpers::{aligned_hour_start, load_table};
use tests_integration::fixtures::{
    DataGeneratorConfig, PartitionGranularity, RetentionTestContext,
};
use tests_integration::generators;

const TENANT: &str = "test-tenant";
const DATASET: &str = "test-dataset";
const HOUR: i64 = 3_600_000;

async fn enforce(
    ctx: &RetentionTestContext,
    config: RetentionConfig,
) -> Result<RetentionRunResult> {
    let enforcer = RetentionEnforcer::new(
        ctx.catalog_manager().clone(),
        config,
        RetentionMetrics::new(),
    )?;
    let result = enforcer.enforce_retention(TENANT, DATASET).await?;
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    Ok(result)
}

#[tokio::test]
async fn retention_leaves_an_empty_table_untouched() -> Result<()> {
    let ctx = RetentionTestContext::new().await?;
    ctx.create_table(TENANT, DATASET, "traces").await?;
    let result = enforce(
        &ctx,
        RetentionConfig {
            enabled: true,
            dry_run: false,
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(result.table_results.len(), 1);
    assert_eq!(result.total_partitions_dropped, 0);
    assert_eq!(result.total_snapshots_expired, 0);
    Ok(())
}

fn trace_policy() -> RetentionConfig {
    RetentionConfig {
        enabled: true,
        traces: Duration::from_secs(3 * 3600),
        grace_period: Duration::from_secs(3 * 3600),
        dry_run: false,
        ..Default::default()
    }
}

// One expired hour, one protected only by grace, and one recent hour.
// Keep each bucket away from the cutoff even across a clock-hour rollover.
async fn seed_traces(ctx: &RetentionTestContext) -> Result<[i64; 3]> {
    let mut writer = ctx.create_table(TENANT, DATASET, "traces").await?;
    let now = aligned_hour_start(0);
    let hours = [now - 10 * HOUR, now - 4 * HOUR, now - HOUR];
    for base_timestamp in hours {
        generators::generate_traces(
            &mut writer,
            &DataGeneratorConfig {
                partition_count: 1,
                files_per_partition: 2,
                rows_per_file: 2,
                base_timestamp,
                partition_granularity: PartitionGranularity::Hour,
            },
        )
        .await?;
    }
    Ok(hours)
}

#[tokio::test]
async fn retention_commits_only_the_expired_hour_drop() -> Result<()> {
    let ctx = RetentionTestContext::new().await?;
    let [_, protected, recent] = seed_traces(&ctx).await?;
    let before = load_table(ctx.catalog_manager(), TENANT, DATASET, "traces").await?;
    let original = before
        .metadata()
        .current_snapshot_id
        .context("missing seed snapshot")?;

    let result = enforce(&ctx, trace_policy()).await?;
    assert_eq!(result.total_partitions_dropped, 1);
    assert!(result.total_bytes_reclaimed > 0);

    let after = load_table(ctx.catalog_manager(), TENANT, DATASET, "traces").await?;
    let current = after
        .metadata()
        .current_snapshot_id
        .context("missing replacement snapshot")?;
    assert_ne!(current, original);
    assert!(after.metadata().snapshots.contains_key(&original));
    let mut remaining: Vec<_> = PartitionManager::new()
        .list_partitions(&after)
        .await?
        .into_iter()
        .map(|p| p.timestamp.timestamp_millis())
        .collect();
    remaining.sort_unstable();
    assert_eq!(remaining, [protected, recent]);
    Ok(())
}

#[tokio::test]
async fn dry_run_reports_the_drop_without_replacing_the_snapshot() -> Result<()> {
    let ctx = RetentionTestContext::new().await?;
    seed_traces(&ctx).await?;
    let before = load_table(ctx.catalog_manager(), TENANT, DATASET, "traces").await?;
    let original = before
        .metadata()
        .current_snapshot_id
        .context("missing seed snapshot")?;

    let result = enforce(
        &ctx,
        RetentionConfig {
            dry_run: true,
            ..trace_policy()
        },
    )
    .await?;
    assert_eq!(result.total_partitions_dropped, 1);

    let after = load_table(ctx.catalog_manager(), TENANT, DATASET, "traces").await?;
    assert_eq!(after.metadata().current_snapshot_id, Some(original));
    Ok(())
}

#[tokio::test]
async fn each_signal_keeps_its_own_retention_window() -> Result<()> {
    let ctx = RetentionTestContext::new().await?;
    // One point per day, from 7.5 days ago through 0.5 days ago. Each
    // write occupies exactly one Iceberg hour, far from a daily cutoff.
    let config = DataGeneratorConfig {
        partition_count: 8,
        files_per_partition: 1,
        rows_per_file: 1,
        base_timestamp: aligned_hour_start(7 * 24 + 12),
        partition_granularity: PartitionGranularity::Day,
    };
    let mut traces = ctx.create_table(TENANT, DATASET, "traces").await?;
    let mut logs = ctx.create_table(TENANT, DATASET, "logs").await?;
    let mut metrics = ctx.create_table(TENANT, DATASET, "metrics").await?;
    generators::generate_traces(&mut traces, &config).await?;
    generators::generate_logs(&mut logs, &config).await?;
    generators::generate_metrics(&mut metrics, &config).await?;

    let result = enforce(
        &ctx,
        RetentionConfig {
            enabled: true,
            traces: Duration::from_secs(3 * 86400),
            logs: Duration::from_secs(7 * 86400),
            metrics: Duration::from_secs(5 * 86400),
            grace_period: Duration::ZERO,
            dry_run: false,
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(result.tables_processed, 3);
    for (name, keep) in [("traces", 3), ("logs", 7), ("metrics", 5)] {
        let table = load_table(ctx.catalog_manager(), TENANT, DATASET, name).await?;
        let live = PartitionManager::new().list_partitions(&table).await?;
        assert_eq!(live.len(), keep, "remaining hours for {name}");
    }
    Ok(())
}

#[tokio::test]
async fn corrupt_manifest_list_leaves_the_snapshot_intact() -> Result<()> {
    use compactor::iceberg::SnapshotManager;
    use object_store::ObjectStoreExt;
    let ctx = RetentionTestContext::new().await?;
    seed_traces(&ctx).await?;
    let table = load_table(ctx.catalog_manager(), TENANT, DATASET, "traces").await?;
    let current = SnapshotManager::new()
        .get_current_snapshot(&table)?
        .unwrap();
    let path = iceberg_rust::object_store::object_store_path_from_metadata(&current.manifest_list)?;
    let store = table.object_store();
    let valid = store.get(&path).await?.bytes().await?;
    store.put(&path, "invalid Avro".into()).await?;
    let enforcer = RetentionEnforcer::new(
        ctx.catalog_manager().clone(),
        trace_policy(),
        RetentionMetrics::new(),
    )?;
    let result = enforcer.enforce_retention(TENANT, DATASET).await?;
    assert_eq!(result.errors.len(), 1);
    assert!(
        result.errors[0].contains("Failed to drop expired partitions"),
        "{:?}",
        result.errors
    );
    assert_eq!(result.total_partitions_dropped, 0);
    store.put(&path, valid.into()).await?;
    let after = load_table(ctx.catalog_manager(), TENANT, DATASET, "traces").await?;
    assert_eq!(
        after.metadata().current_snapshot_id,
        Some(current.snapshot_id)
    );
    assert_eq!(
        PartitionManager::new().list_partitions(&after).await?.len(),
        3
    );
    Ok(())
}

#[tokio::test]
async fn unavailable_catalog_aborts_retention_before_mutating_the_table() -> Result<()> {
    let ctx = RetentionTestContext::new_in_memory().await?;
    seed_traces(&ctx).await?;
    let before = load_table(ctx.catalog_manager(), TENANT, DATASET, "traces").await?;
    let pool =
        sqlx::SqlitePool::connect(&ctx.catalog_manager().config().schema.catalog_uri).await?;
    // Hide the index only in this test's named SQLite database. The data and
    // metadata remain accessible so recovery can be checked after the outage.
    sqlx::query("ALTER TABLE iceberg_tables RENAME TO offline_tables")
        .execute(&pool)
        .await?;
    let enforcer = RetentionEnforcer::new(
        ctx.catalog_manager().clone(),
        trace_policy(),
        RetentionMetrics::new(),
    )?;
    let error = enforcer
        .enforce_retention(TENANT, DATASET)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("Failed to list tables"),
        "{error:#}"
    );
    sqlx::query("ALTER TABLE offline_tables RENAME TO iceberg_tables")
        .execute(&pool)
        .await?;
    let after = load_table(ctx.catalog_manager(), TENANT, DATASET, "traces").await?;
    assert_eq!(
        after.metadata().current_snapshot_id,
        before.metadata().current_snapshot_id
    );
    assert_eq!(
        PartitionManager::new().list_partitions(&after).await?.len(),
        3
    );
    Ok(())
}

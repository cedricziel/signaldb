//! Snapshot expiration integration tests
//!
//! Tests the snapshot retention system that keeps N most recent snapshots
//! and expires older snapshots to save catalog space.
//!
//! ## DataGenerator Schema Overview
//!
//! The DataGenerator creates schemas matching the production v1 schemas:
//! - Traces: 22 columns (full OTLP trace data with attributes, events, links)
//! - Logs: 18 columns (complete OTLP log records with resource and scope attributes)
//! - Metrics: the wide `metrics` schema (one row per datapoint, typed list columns)

use anyhow::{Context, Result};
use compactor::iceberg::snapshot::SnapshotManager;
use iceberg_rust::catalog::tabular::Tabular;
use tests_integration::fixtures::{
    DataGeneratorConfig, PartitionGranularity, RetentionTestContext,
};
use tests_integration::generators;

/// Test: Snapshot expiration handles no snapshots gracefully
///
/// Verifies that running snapshot expiration on an empty table
/// (with no snapshots) does not produce errors.
#[tokio::test]
async fn test_snapshot_expiration_handles_no_snapshots() -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();

    let ctx = RetentionTestContext::new_in_memory().await?;

    let tenant_id = "test-tenant";
    let dataset_id = "test-dataset";
    let table_name = "metrics";

    // Create table but don't write any data (no snapshots)
    let _writer = ctx.create_table(tenant_id, dataset_id, table_name).await?;

    // Load table
    let table_identifier = ctx
        .catalog_manager()
        .build_table_identifier(tenant_id, dataset_id, table_name);

    let tabular = ctx
        .catalog_manager()
        .catalog()
        .load_tabular(&table_identifier)
        .await
        .context("Failed to load table")?;

    let table = match tabular {
        Tabular::Table(t) => t,
        _ => anyhow::bail!("Expected table"),
    };

    // Run snapshot operations on empty table
    let snapshot_manager = SnapshotManager::new();

    let snapshots = snapshot_manager.list_snapshots(&table)?;
    tracing::info!("Snapshots in empty table: {}", snapshots.len());
    assert_eq!(snapshots.len(), 0, "Empty table should have no snapshots");

    // Get snapshots to expire - should be empty, not error
    let to_expire = snapshot_manager.get_snapshots_to_expire(&table, 3)?;
    assert_eq!(
        to_expire.len(),
        0,
        "Empty table should have no snapshots to expire"
    );

    // Get recent snapshots - should be empty, not error
    let recent = snapshot_manager.get_recent_snapshots(&table, 5)?;
    assert_eq!(
        recent.len(),
        0,
        "Empty table should have no recent snapshots"
    );

    // Get current snapshot - should be None, not error
    let current = snapshot_manager.get_current_snapshot(&table)?;
    assert!(
        current.is_none(),
        "Empty table should have no current snapshot"
    );

    Ok(())
}

/// Test: Snapshot expiration preserves current snapshot
///
/// Verifies that the current snapshot is never expired, even if it would
/// normally be expired by the retention policy.
#[tokio::test]
async fn test_snapshot_expiration_preserves_current_snapshot() -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();

    let ctx = RetentionTestContext::new_in_memory().await?;

    let tenant_id = "test-tenant";
    let dataset_id = "test-dataset";
    let table_name = "traces";
    let mut writer = ctx.create_table(tenant_id, dataset_id, table_name).await?;

    // Create 5 snapshots
    let config = DataGeneratorConfig {
        partition_count: 1,
        files_per_partition: 1,
        rows_per_file: 10,
        base_timestamp: chrono::Utc::now().timestamp_millis() - (5 * 60 * 60 * 1000),
        partition_granularity: PartitionGranularity::Hour,
    };

    tracing::info!("Creating 5 snapshots");
    for i in 0..5 {
        let config_with_offset = DataGeneratorConfig {
            base_timestamp: config.base_timestamp + (i * 60 * 60 * 1000),
            ..config.clone()
        };
        generators::generate_traces(&mut writer, &config_with_offset).await?;
    }

    // Load table
    let table_identifier = ctx
        .catalog_manager()
        .build_table_identifier(tenant_id, dataset_id, table_name);

    let tabular = ctx
        .catalog_manager()
        .catalog()
        .load_tabular(&table_identifier)
        .await
        .context("Failed to load table")?;

    let table = match tabular {
        Tabular::Table(t) => t,
        _ => anyhow::bail!("Expected table"),
    };

    // Get current snapshot
    let snapshot_manager = SnapshotManager::new();
    let current_snapshot_id = snapshot_manager
        .get_current_snapshot_id(&table)?
        .context("Table should have a current snapshot")?;

    tracing::info!("Current snapshot ID: {}", current_snapshot_id);

    // Get snapshots to expire (keep only 1)
    let to_expire = snapshot_manager.get_snapshots_to_expire(&table, 1)?;
    tracing::info!(
        "Snapshots to expire (keep=1): {} snapshots",
        to_expire.len()
    );

    // Verify current snapshot is NOT in the expiration list
    let current_in_expiration_list = to_expire
        .iter()
        .any(|s| s.snapshot_id == current_snapshot_id);

    assert!(
        !current_in_expiration_list,
        "Current snapshot should not be marked for expiration"
    );

    // Get the one snapshot we're keeping
    let kept_snapshots = snapshot_manager.get_recent_snapshots(&table, 1)?;
    assert_eq!(kept_snapshots.len(), 1, "Should keep exactly 1 snapshot");

    // Verify the kept snapshot is the current one
    assert_eq!(
        kept_snapshots[0].snapshot_id, current_snapshot_id,
        "The kept snapshot should be the current snapshot"
    );

    // Verify we have correct total count
    let all_snapshots = snapshot_manager.list_snapshots(&table)?;
    assert_eq!(
        all_snapshots.len(),
        to_expire.len() + kept_snapshots.len(),
        "Total snapshots should equal expired + kept"
    );

    Ok(())
}

/// Test: enforce_retention actually expires snapshots (issue #539)
///
/// Runs the real (non-dry-run) enforcement path and verifies snapshots
/// are removed from table metadata, the current snapshot survives, and
/// the table remains readable.
#[tokio::test]
async fn test_enforce_retention_expires_snapshots_for_real() -> Result<()> {
    use compactor::retention::config::RetentionConfig;
    use compactor::retention::enforcer::RetentionEnforcer;
    use compactor::retention::metrics::RetentionMetrics;
    use std::collections::HashMap;

    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();

    let ctx = RetentionTestContext::new_in_memory().await?;
    let tenant_id = "test-tenant";
    let dataset_id = "test-dataset";
    let table_name = "traces";
    let mut writer = ctx.create_table(tenant_id, dataset_id, table_name).await?;

    // 10 writes -> 10 snapshots, all with recent data (nothing to drop
    // partition-wise: retention window comfortably covers the data).
    let config = DataGeneratorConfig {
        partition_count: 1,
        files_per_partition: 1,
        rows_per_file: 10,
        base_timestamp: chrono::Utc::now().timestamp_millis() - (60 * 60 * 1000),
        partition_granularity: PartitionGranularity::Hour,
    };
    for _ in 0..10 {
        generators::generate_traces(&mut writer, &config).await?;
    }

    let table_identifier = ctx
        .catalog_manager()
        .build_table_identifier(tenant_id, dataset_id, table_name);
    let load_table = || async {
        let tabular = ctx
            .catalog_manager()
            .catalog()
            .load_tabular(&table_identifier)
            .await
            .context("Failed to load table")?;
        match tabular {
            Tabular::Table(t) => Ok(t),
            _ => anyhow::bail!("Expected table but got view"),
        }
    };

    let snapshot_manager = SnapshotManager::new();
    let table_before = load_table().await?;
    let mut before: Vec<_> = snapshot_manager
        .list_snapshots(&table_before)?
        .into_iter()
        .map(|s| s.timestamp_ms)
        .collect();
    assert_eq!(before.len(), 10);
    before.sort_unstable();
    let current_before = table_before.metadata().current_snapshot_id;

    let retention_config = RetentionConfig {
        enabled: true,
        retention_check_interval: std::time::Duration::from_secs(3600),
        traces: std::time::Duration::from_secs(30 * 24 * 3600),
        logs: std::time::Duration::from_secs(30 * 24 * 3600),
        metrics: std::time::Duration::from_secs(30 * 24 * 3600),
        profiles: std::time::Duration::from_secs(30 * 24 * 3600),
        tenant_overrides: HashMap::new(),
        grace_period: std::time::Duration::from_secs(0),
        timezone: "UTC".to_string(),
        dry_run: false,
        snapshots_to_keep: Some(3),
    };
    let enforcer = RetentionEnforcer::new(
        ctx.catalog_manager().clone(),
        retention_config,
        RetentionMetrics::new(),
    )?;

    let result = enforcer.enforce_retention(tenant_id, dataset_id).await?;
    assert!(
        result.errors.is_empty(),
        "Enforcement must not error: {:?}",
        result.errors
    );
    assert_eq!(
        result.total_snapshots_expired, 7,
        "10 snapshots with keep=3 must expire 7"
    );
    assert_eq!(
        result.total_partitions_dropped, 0,
        "Recent data must not be partition-dropped"
    );

    // Reload: metadata now holds only the 3 kept snapshots, current survives.
    let table_after = load_table().await?;
    let snapshots_after = snapshot_manager.list_snapshots(&table_after)?;
    let mut kept: Vec<_> = snapshots_after.iter().map(|s| s.timestamp_ms).collect();
    kept.sort_unstable();
    assert_eq!(kept, before[7..], "keep the three newest snapshots");
    assert_eq!(
        table_after.metadata().current_snapshot_id,
        current_before,
        "The current snapshot must survive expiration"
    );

    // The table is still readable via its current snapshot's manifests.
    let manifests = table_after.manifests(None, None).await?;
    assert!(
        !manifests.is_empty(),
        "Current snapshot must remain readable after expiration"
    );

    Ok(())
}

/// Test: profiles tables get snapshot expiration like every other signal (#1014)
///
/// On hive every signal fell to ≤100 retained snapshots after the #1005/#1007/
/// #1008 stack — except `profiles`, which held 7,305 snapshots and a 4.1 MB
/// metadata.json because the lifecycle's table enumeration matched only
/// traces/logs/metrics*. This drives the real enforcement path against a
/// profiles table: before the fix `enforce_retention` reports zero tables.
#[tokio::test]
async fn test_enforce_retention_covers_profiles_tables() -> Result<()> {
    use compactor::retention::config::RetentionConfig;
    use compactor::retention::enforcer::RetentionEnforcer;
    use compactor::retention::metrics::RetentionMetrics;
    use std::collections::HashMap;

    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();

    let ctx = RetentionTestContext::new_in_memory().await?;
    let tenant_id = "test-tenant";
    let dataset_id = "test-dataset";
    let mut writer = ctx.create_table(tenant_id, dataset_id, "profiles").await?;

    // 10 writes -> 10 snapshots of recent data: nothing to partition-drop,
    // so only snapshot expiration is under test.
    let config = DataGeneratorConfig {
        partition_count: 1,
        files_per_partition: 1,
        rows_per_file: 10,
        base_timestamp: chrono::Utc::now().timestamp_millis() - (60 * 60 * 1000),
        partition_granularity: PartitionGranularity::Hour,
    };
    for _ in 0..10 {
        generators::generate_profiles(&mut writer, &config).await?;
    }

    let table_identifier = ctx
        .catalog_manager()
        .build_table_identifier(tenant_id, dataset_id, "profiles");
    let load_table = || async {
        let tabular = ctx
            .catalog_manager()
            .catalog()
            .load_tabular(&table_identifier)
            .await
            .context("Failed to load table")?;
        match tabular {
            Tabular::Table(t) => Ok(t),
            _ => anyhow::bail!("Expected table but got view"),
        }
    };

    let snapshot_manager = SnapshotManager::new();
    let table_before = load_table().await?;
    let mut before: Vec<_> = snapshot_manager
        .list_snapshots(&table_before)?
        .into_iter()
        .map(|s| s.timestamp_ms)
        .collect();
    assert_eq!(before.len(), 10);
    before.sort_unstable();

    let retention_config = RetentionConfig {
        enabled: true,
        retention_check_interval: std::time::Duration::from_secs(3600),
        traces: std::time::Duration::from_secs(30 * 24 * 3600),
        logs: std::time::Duration::from_secs(30 * 24 * 3600),
        metrics: std::time::Duration::from_secs(30 * 24 * 3600),
        profiles: std::time::Duration::from_secs(30 * 24 * 3600),
        tenant_overrides: HashMap::new(),
        grace_period: std::time::Duration::from_secs(0),
        timezone: "UTC".to_string(),
        dry_run: false,
        snapshots_to_keep: Some(3),
    };
    let enforcer = RetentionEnforcer::new(
        ctx.catalog_manager().clone(),
        retention_config,
        RetentionMetrics::new(),
    )?;

    let result = enforcer.enforce_retention(tenant_id, dataset_id).await?;
    assert!(
        result.errors.is_empty(),
        "Enforcement must not error: {:?}",
        result.errors
    );
    assert_eq!(
        result.tables_processed, 1,
        "The profiles table must be enumerated by retention enforcement"
    );
    assert_eq!(
        result.total_snapshots_expired, 7,
        "10 profiles snapshots with keep=3 must expire 7"
    );

    let snapshots_after = snapshot_manager.list_snapshots(&load_table().await?)?;
    assert_eq!(
        snapshots_after.len(),
        3,
        "Profiles metadata must stop growing without bound"
    );

    Ok(())
}

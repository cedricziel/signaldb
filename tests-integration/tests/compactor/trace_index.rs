use anyhow::Result;
use common::{
    CatalogManager,
    iceberg::trace_index::{self, COMPLETE, SEEDED, TABLE},
};
use std::sync::Arc;
use tests_integration::{
    compaction_helpers::{aligned_hour_start, load_table},
    generators::generate_trace_files_with_ids,
    test_support,
};

#[tokio::test]
async fn trace_index_seeds_future_spans_then_backfills_and_compacts() -> Result<()> {
    let mut config = common::testing::TestConfigBuilder::new()
        .in_memory()
        .with_tenant("acme", "prod")
        .build();
    config.trace_index.enabled = true;
    config.compactor.file_count_threshold = 2;
    let manager = Arc::new(CatalogManager::new(config).await?);
    let mut writer = test_support::writer_with_type_authority(
        &manager,
        "acme".into(),
        "prod".into(),
        "traces".into(),
    )
    .await?;
    let mut index = load_table(&manager, "acme", "prod", TABLE).await?;
    let refresh = manager.config().trace_index.refresh_interval;
    trace_index::set_active(&mut index, false, refresh).await?;
    let ids = vec![vec!["a".repeat(32)]];
    let now = chrono::Utc::now();
    for ago in [-4, 24, 48] {
        generate_trace_files_with_ids(&mut writer, &ids, aligned_hour_start(ago)).await?;
    }
    trace_index::set_active(&mut index, true, refresh).await?;
    let traces = load_table(&manager, "acme", "prod", "traces").await?;
    assert!(!trace_index::covers(&traces, &index));
    for (ago, rows) in [(24, 2), (48, 3)] {
        compactor::trace_index::maintain(&manager, "acme", "prod", now).await?;
        index = load_table(&manager, "acme", "prod", TABLE).await?;
        assert!(trace_index::covers(&traces, &index));
        assert_eq!(index.metadata().properties[SEEDED], "true");
        assert_eq!(
            index.metadata().properties[COMPLETE],
            (aligned_hour_start(ago) * 1000).to_string()
        );
        assert_eq!(
            compactor::ManifestReader::new()
                .get_snapshot_files(&index)
                .await?
                .iter()
                .map(|f| f.record_count)
                .sum::<u64>(),
            rows
        );
    }
    generate_trace_files_with_ids(&mut writer, &ids, aligned_hour_start(24)).await?;
    compactor::trace_index::maintain(
        &manager,
        "acme",
        "prod",
        now + chrono::Duration::minutes(11),
    )
    .await?;
    index = load_table(&manager, "acme", "prod", TABLE).await?;
    let files = compactor::ManifestReader::new()
        .get_snapshot_files(&index)
        .await?;
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].record_count, 3);
    assert_eq!(files[0].sort_order_id, Some(1));
    Ok(())
}

#[tokio::test]
async fn trace_index_retention_leaves_recent_files_and_unindexed_writes_force_reseed() -> Result<()>
{
    let mut config = common::testing::TestConfigBuilder::new()
        .in_memory()
        .with_tenant("acme", "prod")
        .build();
    config.trace_index.enabled = true;
    config.compactor.file_count_threshold = 2;
    config.compactor.retention.snapshots_to_keep = Some(1);
    config.compactor.retention.traces = std::time::Duration::from_secs(86400);
    let manager = Arc::new(CatalogManager::new(config).await?);
    let mut writer = test_support::writer_with_type_authority(
        &manager,
        "acme".into(),
        "prod".into(),
        "traces".into(),
    )
    .await?;
    let ids = vec![vec!["a".repeat(32), "b".repeat(32)]];
    let now = chrono::Utc::now();
    for ago in [72, 12] {
        generate_trace_files_with_ids(&mut writer, &ids, aligned_hour_start(ago)).await?;
    }
    compactor::trace_index::maintain(&manager, "acme", "prod", now).await?;
    let mut index = load_table(&manager, "acme", "prod", TABLE).await?;
    let manifest = compactor::ManifestReader::new();
    assert_eq!(manifest.get_snapshot_files(&index).await?.len(), 6);
    compactor::trace_index::maintain(
        &manager,
        "acme",
        "prod",
        now + chrono::Duration::minutes(11),
    )
    .await?;
    index = load_table(&manager, "acme", "prod", TABLE).await?;
    let files = manifest.get_snapshot_files(&index).await?;
    assert_eq!(files.len(), 2);
    assert!(files.iter().all(|f| f.record_count == 1));
    compactor::trace_index::maintain(
        &manager,
        "acme",
        "prod",
        now + chrono::Duration::minutes(12),
    )
    .await?;
    index = load_table(&manager, "acme", "prod", TABLE).await?;
    assert_eq!(index.metadata().snapshots.len(), 1);
    let before = load_table(&manager, "acme", "prod", "traces").await?;
    assert!(trace_index::covers(&before, &index));
    assert!(index.metadata().properties[COMPLETE].parse::<i64>()? > aligned_hour_start(72) * 1000);
    let pinned = load_table(&manager, "acme", "prod", TABLE).await?;
    trace_index::set_active(
        &mut index,
        false,
        manager.config().trace_index.refresh_interval,
    )
    .await?;
    generate_trace_files_with_ids(&mut writer, &ids, aligned_hour_start(6)).await?;
    let after = load_table(&manager, "acme", "prod", "traces").await?;
    // Even the still-active pinned copy from before deactivation cannot
    // vouch for a later append by a writer that skipped indexing.
    assert!(!trace_index::covers(&after, &pinned));
    let mut old = index;
    trace_index::set_active(
        &mut old,
        true,
        manager.config().trace_index.refresh_interval,
    )
    .await?;
    assert!(!trace_index::covers(&after, &old));
    compactor::trace_index::maintain(&manager, "acme", "prod", now).await?;
    let restored = load_table(&manager, "acme", "prod", TABLE).await?;
    assert!(trace_index::covers(&after, &restored));
    Ok(())
}

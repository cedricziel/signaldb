//! Incremental coverage and settled-file maintenance for the trace ID index.

use crate::{RetentionPolicyResolver, SignalType};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use common::CatalogManager;
use common::iceberg::trace_index::{
    self, ACTIVE, COMPLETE, COVERED, HOUR_US, SEEDED, SOURCE, TABLE,
};
use datafusion::arrow::array::{StringArray, TimestampMicrosecondArray};
use futures::TryStreamExt;
use iceberg_rust::arrow::{read::read, write::write_sorted_parquet_partitioned};
use iceberg_rust::spec::{
    manifest::{Content, DataFile, ManifestEntry},
    values::Value,
};
use iceberg_rust::table::Table;
use std::collections::{BTreeMap, BTreeSet, HashMap};

type Entries = Vec<(String, ManifestEntry)>;

async fn live(table: &Table) -> Result<Entries> {
    let manifests = table.manifests(None, None).await?;
    let entries: Entries = table
        .datafiles(&manifests, None, (None, None))
        .await?
        .try_collect()
        .await?;
    ensure!(
        entries
            .iter()
            .all(|(_, e)| matches!(e.data_file().content(), Content::Data)),
        "unsupported delete files in trace index maintenance"
    );
    Ok(entries)
}

// Read one file at a time. Keep only distinct ID/hour pairs and release
// the full span batch before opening the next file.
async fn collect(
    table: &Table,
    entries: Entries,
    column: &str,
    cutoff: i64,
) -> Result<BTreeSet<(String, i64)>> {
    let mut pairs = BTreeSet::new();
    for (_, entry) in entries {
        let batches = read(std::iter::once(entry), table.object_store()).await;
        futures::pin_mut!(batches);
        while let Some(batch) = batches.try_next().await? {
            let ids = batch
                .column_by_name("trace_id")
                .context("missing trace_id")?
                .as_any()
                .downcast_ref::<StringArray>()
                .context("invalid trace_id")?;
            let times = batch
                .column_by_name(column)
                .context("missing event time")?
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .context("invalid event time")?;
            for (id, time) in ids.iter().zip(times.iter()) {
                let hour = time
                    .context("null event time")?
                    .div_euclid(HOUR_US)
                    .checked_mul(HOUR_US)
                    .context("hour overflow")?;
                if hour >= cutoff {
                    pairs.insert((id.context("null trace ID")?.to_owned(), hour));
                }
            }
        }
    }
    Ok(pairs)
}

async fn stage(index: &Table, pairs: &BTreeSet<(String, i64)>) -> Result<Vec<DataFile>> {
    if pairs.is_empty() {
        return Ok(vec![]);
    }
    let batch = trace_index::posting_batch(pairs)?;
    let files =
        write_sorted_parquet_partitioned(index, futures::stream::iter([Ok(batch)]), None).await?;
    ensure!(!files.is_empty(), "no posting files produced");
    Ok(files)
}

/// Use one lease per dataset because the checkpoint is shared by all shards.
pub(crate) async fn run_leased(
    manager: &CatalogManager,
    leases: &crate::lease::LeaseManager,
    tenant: &str,
    dataset: &str,
) -> Result<()> {
    let candidate = crate::CompactionCandidate {
        tenant_id: tenant.into(),
        dataset_id: dataset.into(),
        table_name: TABLE.into(),
        partition_id: "coverage".into(),
        stats: crate::PartitionStats {
            file_count: 0,
            total_size_bytes: 0,
            avg_file_size_bytes: 0,
        },
    };
    let Some(lease) = leases.try_acquire_default(&candidate).await? else {
        return Ok(());
    };
    let renewal = leases.spawn_renewal(lease.clone());
    let result = maintain(manager, tenant, dataset, Utc::now()).await;
    drop(renewal);
    leases.release(&lease).await?;
    result
}

/// Advance at most one older closed event hour per dataset and cycle.
/// The seed also includes current and future hours from the pinned source.
pub async fn maintain(
    manager: &CatalogManager,
    tenant: &str,
    dataset: &str,
    now: DateTime<Utc>,
) -> Result<()> {
    let config = manager.config();
    if !config.trace_index.enabled {
        return Ok(());
    }
    let id = manager.build_table_identifier(tenant, dataset, TABLE);
    if !manager.catalog().tabular_exists(&id).await? {
        return Ok(());
    }
    let traces = trace_index::load(
        manager.catalog(),
        &manager.build_table_identifier(tenant, dataset, "traces"),
    )
    .await?;
    let Some(snapshot) = traces.metadata().current_snapshot(None)? else {
        return Ok(());
    };
    let mut index = trace_index::load(manager.catalog(), &id).await?;
    let props = &index.metadata().properties;
    if props.get(ACTIVE).is_none_or(String::is_empty) {
        return Ok(());
    }
    ensure!(
        props.get(SOURCE) == Some(&traces.metadata().table_uuid.to_string()),
        "trace index source changed"
    );
    let retention = &config.compactor.retention;
    let cutoff = if retention.enabled && !retention.dry_run {
        RetentionPolicyResolver::new(retention.clone())?
            .compute_cutoff(tenant, dataset, SignalType::Traces)?
            .cutoff_timestamp
            .timestamp_micros()
            .div_euclid(HOUR_US)
            * HOUR_US
    } else {
        i64::MIN
    };
    let current = now.timestamp_micros().div_euclid(HOUR_US) * HOUR_US;
    let seeded = trace_index::covers(&traces, &index);
    let previous = props
        .get(COMPLETE)
        .context("missing coverage boundary")?
        .parse::<i64>()?;
    let boundary = if seeded { previous } else { current };
    let mut by_hour: BTreeMap<i64, Entries> = BTreeMap::new();
    for (path, entry) in live(&traces).await? {
        let Some(Some(Value::Int(hour))) = entry.data_file().partition().get("timestamp_hour")
        else {
            anyhow::bail!("unclassified trace file")
        };
        let hour = i64::from(*hour)
            .checked_mul(HOUR_US)
            .context("hour overflow")?;
        if hour >= cutoff && (!seeded || hour < boundary) {
            by_hour.entry(hour).or_default().push((path, entry));
        }
    }
    let next = by_hour
        .range(..boundary.min(current))
        .next_back()
        .map_or(boundary, |(hour, _)| *hour)
        .max(cutoff);
    let anchor = snapshot.snapshot_id().to_string();
    if !seeded || next != previous || props.get(COVERED) != Some(&anchor) {
        let selected = by_hour.split_off(&next).into_values().flatten().collect();
        let pairs = collect(&traces, selected, "timestamp", next).await?;
        let files = stage(&index, &pairs).await?;
        let mut tx = index.new_transaction(None);
        if !files.is_empty() {
            tx = tx.append_data(files);
        }
        tx.update_properties(vec![
            (SEEDED.into(), "true".into()),
            (COVERED.into(), anchor),
            (COMPLETE.into(), next.to_string()),
        ])
        .commit()
        .await?;
    }
    let mut index = trace_index::load(manager.catalog(), &id).await?;
    // Never discard postings below a new cutoff until the direct-scan
    // boundary has actually landed in the catalog.
    if trace_index::covers(&traces, &index)
        && index
            .metadata()
            .properties
            .get(COMPLETE)
            .context("missing verified coverage boundary")?
            .parse::<i64>()?
            >= cutoff
    {
        compact(
            &mut index,
            now,
            config.compactor.file_count_threshold,
            cutoff,
            retention.snapshots_to_keep.unwrap_or(10),
        )
        .await?;
    }
    Ok(())
}

async fn compact(
    index: &mut Table,
    now: DateTime<Utc>,
    threshold: usize,
    cutoff: i64,
    keep: usize,
) -> Result<()> {
    let mut shards: BTreeMap<String, Entries> = BTreeMap::new();
    let settled = (now - chrono::Duration::minutes(10)).timestamp_millis();
    let mut expire_before = settled;
    for (path, entry) in live(index).await? {
        let Some(snapshot) = entry
            .snapshot_id()
            .and_then(|id| index.metadata().snapshots.get(&id))
        else {
            continue;
        };
        // Preserve the timestamp evidence used for settle-age decisions.
        expire_before = expire_before.min(*snapshot.timestamp_ms());
        if *snapshot.timestamp_ms() > settled {
            continue;
        }
        let Some(Some(Value::String(shard))) = entry.data_file().partition().get("shard") else {
            anyhow::bail!("unclassified index shard")
        };
        shards.entry(shard.clone()).or_default().push((path, entry));
    }
    // Shards can share a manifest. Replace their inputs in a single delta
    // so the first shard cannot invalidate the next shard's manifest path.
    let mut remove: HashMap<String, Vec<String>> = HashMap::new();
    let mut files = Vec::new();
    for entries in shards.into_values() {
        let has_expired = entries.iter().any(|(_, entry)| {
            matches!(
                entry.data_file().lower_bounds().as_ref().and_then(|bounds|bounds.get(&2)),
                Some(Value::Timestamp(hour)) if *hour < cutoff
            )
        });
        if entries.len() < threshold.max(2) && !has_expired {
            continue;
        }
        for (path, entry) in &entries {
            remove
                .entry(path.clone())
                .or_default()
                .push(entry.data_file().file_path().to_owned());
        }
        let pairs = collect(index, entries, "ts_hour", cutoff).await?;
        files.extend(stage(index, &pairs).await?);
    }
    if !remove.is_empty() {
        index
            .new_transaction(None)
            .overwrite(files, remove)
            .commit()
            .await?;
    }
    if cutoff != i64::MIN
        && index.metadata().snapshots.len() > keep
        && index
            .metadata()
            .snapshots
            .values()
            .any(|s| *s.timestamp_ms() < expire_before)
    {
        index
            .new_transaction(None)
            .expire_snapshots(Some(expire_before), Some(keep), false, true, false)
            .commit()
            .await?;
    }
    Ok(())
}

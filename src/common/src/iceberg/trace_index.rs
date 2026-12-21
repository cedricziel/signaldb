//! Dataset-local trace ID postings. Each posting names one UTC event hour.

use std::collections::HashMap;
use std::sync::Arc;

use crate::catalog_manager::CatalogManager;
use crate::schema::SCHEMA_DEFINITIONS;
use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray, TimestampMicrosecondArray};
use iceberg_rust::catalog::{
    Catalog, create::CreateTableBuilder, identifier::Identifier, tabular::Tabular,
};
use iceberg_rust::spec::partition::{PartitionField, PartitionSpecBuilder, Transform};
use iceberg_rust::spec::sort::{NullOrder, SortDirection, SortField, SortOrderBuilder};
use iceberg_rust::table::Table;

/// The companion table shares the signal's namespace.
pub const TABLE: &str = "trace_index";
/// An index is only valid for the incarnation of traces it was built for.
pub const SOURCE: &str = "signaldb.trace_index.source_uuid";
/// Trace snapshot whose full contents have been backfilled.
pub const COVERED: &str = "signaldb.trace_index.covered_snapshot";
/// Trace snapshot summary identifying the index committed before it.
pub const INDEXED: &str = "signaldb.trace_index.index_uuid";
const BLOOM: &str = "write.parquet.bloom-filter-enabled.column.trace_id";

/// Activation time, in Unix microseconds. An empty value deactivates the index.
pub const ACTIVE: &str = "signaldb.trace_index.active_since";
/// Earliest complete event hour, in Unix microseconds.
pub const COMPLETE: &str = "signaldb.trace_index.complete_from";
/// Future-dated and pre-activation writes have been accounted for.
pub const SEEDED: &str = "signaldb.trace_index.seeded";
pub const HOUR_US: i64 = 3_600_000_000;

fn activation(now: i64, refresh: std::time::Duration) -> Result<HashMap<String, String>> {
    let ready = now
        .checked_add(refresh.as_micros().try_into()?)
        .context("trace index refresh interval overflow")?;
    let hour = ready.div_euclid(HOUR_US) + i64::from(ready.rem_euclid(HOUR_US) != 0);
    Ok(HashMap::from([
        (ACTIVE.into(), now.to_string()),
        (
            COMPLETE.into(),
            hour.checked_mul(HOUR_US)
                .context("trace index watermark overflow")?
                .to_string(),
        ),
        (SEEDED.into(), "false".into()),
        (COVERED.into(), String::new()),
    ]))
}

/// Change activation atomically with the coverage reset. A reactivation
/// cannot inherit a seed that predates writes made while inactive.
pub async fn set_active(
    table: &mut Table,
    active: bool,
    refresh: std::time::Duration,
) -> Result<()> {
    anyhow::ensure!(table.identifier().name() == TABLE, "expected trace_index");
    let props = if active {
        activation(chrono::Utc::now().timestamp_micros(), refresh)?
    } else {
        HashMap::from([
            (ACTIVE.into(), String::new()),
            (SEEDED.into(), "false".into()),
            (COVERED.into(), String::new()),
        ])
    };
    table
        .new_transaction(None)
        .update_properties(props.into_iter().collect())
        .commit()
        .await?;
    Ok(())
}

/// Materialize the string partition key because the pinned Arrow writer
/// implements truncate only for integers. Keep arbitrary IDs path-safe.
pub fn prefix(id: &str) -> &str {
    id.get(..1)
        .filter(|s| s.as_bytes()[0].is_ascii_hexdigit())
        .unwrap_or("0")
}

/// Build one sorted posting per distinct trace and UTC hour across a commit.
pub fn postings(batches: &[RecordBatch]) -> Result<RecordBatch> {
    let mut pairs = std::collections::BTreeSet::new();
    for batch in batches {
        let ids = batch
            .column_by_name("trace_id")
            .context("missing trace_id")?
            .as_any()
            .downcast_ref::<StringArray>()
            .context("expected string trace_id")?;
        let times = batch
            .column_by_name("timestamp")
            .context("missing timestamp")?
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .context("expected microsecond timestamp")?;
        for (id, time) in ids.iter().zip(times.iter()) {
            let time = time.context("null trace timestamp")?;
            pairs.insert((
                id.context("null trace ID")?,
                time.div_euclid(HOUR_US)
                    .checked_mul(HOUR_US)
                    .context("hour overflow")?,
            ));
        }
    }
    posting_batch(&pairs)
}

/// Encode an ordered set without losing the order attested on disk.
pub fn posting_batch<S: AsRef<str> + Ord>(
    pairs: &std::collections::BTreeSet<(S, i64)>,
) -> Result<RecordBatch> {
    let (ids, hours): (Vec<_>, Vec<_>) =
        pairs.iter().map(|(id, hour)| (id.as_ref(), *hour)).unzip();
    let prefixes = StringArray::from_iter_values(ids.iter().map(|id| prefix(id)));
    Ok(RecordBatch::try_from_iter_with_nullable([
        (
            "trace_id",
            Arc::new(StringArray::from(ids)) as ArrayRef,
            false,
        ),
        (
            "ts_hour",
            Arc::new(TimestampMicrosecondArray::from(hours)),
            false,
        ),
        ("prefix", Arc::new(prefixes), false),
    ])?)
}

/// Check the pinned traces snapshot against a subsequently loaded index.
/// A rolling upgrade, rollback or lost ancestor invalidates pruning until
/// maintenance can seed a fresh anchor. Event time alone cannot detect this.
pub fn covers(traces: &Table, index: &Table) -> bool {
    let props = &index.metadata().properties;
    if props.get(ACTIVE).is_none_or(String::is_empty)
        || props.get(SEEDED).map(String::as_str) != Some("true")
        || props.get(SOURCE) != Some(&traces.metadata().table_uuid.to_string())
    {
        return false;
    }
    let Some(anchor) = props.get(COVERED).and_then(|s| s.parse::<i64>().ok()) else {
        return false;
    };
    let generation = index.metadata().table_uuid.to_string();
    let metadata = traces.metadata();
    let mut current = metadata.current_snapshot(None).ok().flatten();
    for _ in 0..metadata.snapshots.len() {
        let Some(snapshot) = current else {
            return false;
        };
        if *snapshot.snapshot_id() == anchor {
            return true;
        }
        if snapshot.summary().other.get(INDEXED) != Some(&generation) {
            return false;
        }
        current = snapshot
            .parent_snapshot_id()
            .as_ref()
            .and_then(|id| metadata.snapshots.get(id));
    }
    false
}

/// Load a fresh index snapshot, rejecting a view with the same name.
pub async fn load(catalog: Arc<dyn Catalog>, id: &Identifier) -> Result<Table> {
    match catalog.load_tabular(id).await? {
        Tabular::Table(table) => Ok(table),
        _ => bail!("{id} is not an Iceberg table"),
    }
}

/// Called after the dataset namespace and traces table exist.
pub(crate) async fn ensure(
    manager: &CatalogManager,
    tenant: &str,
    dataset: &str,
    traces: &Table,
) -> Result<()> {
    let id = manager.build_table_identifier(tenant, dataset, TABLE);
    let catalog = manager.catalog();
    if catalog.tabular_exists(&id).await? {
        return Ok(());
    }
    let schema = SCHEMA_DEFINITIONS
        .resolve_table_schema(&SCHEMA_DEFINITIONS.trace_index, "physical-v1")?
        .to_iceberg_schema()?;
    let mut order = SortOrderBuilder::default();
    order.with_order_id(1);
    for source_id in [1, 2] {
        order.with_sort_field(SortField {
            source_id,
            transform: Transform::Identity,
            direction: SortDirection::Ascending,
            null_order: NullOrder::First,
        });
    }
    // The pinned Arrow writer only supports integer truncation.
    let spec = PartitionSpecBuilder::default()
        .with_spec_id(0)
        .with_partition_field(PartitionField::new(3, 1003, "shard", Transform::Identity))
        .build()?;
    let mut properties = activation(
        chrono::Utc::now().timestamp_micros(),
        manager.config().trace_index.refresh_interval,
    )?;
    properties.extend(HashMap::from([
        (BLOOM.into(), "true".into()),
        (SOURCE.into(), traces.metadata().table_uuid.to_string()),
        (
            "write.metadata.delete-after-commit.enabled".into(),
            "true".into(),
        ),
        (
            "write.metadata.previous-versions-max".into(),
            manager
                .config()
                .writer
                .metadata_previous_versions_max
                .to_string(),
        ),
    ]));
    let create = CreateTableBuilder::default()
        .with_name(TABLE)
        .with_schema(schema)
        .with_partition_spec(spec)
        .with_sort_order(order.build()?)
        .with_location(manager.build_table_location(tenant, dataset, TABLE))
        .with_properties(properties)
        .create()?;
    if let Err(error) = catalog.clone().create_table(id.clone(), create).await {
        // Another reconciler may have won the create race.
        if !catalog.tabular_exists(&id).await? {
            return Err(error.into());
        }
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{catalog_manager::CatalogManager, config::Configuration};

    #[test]
    fn trace_index_activation_rounds_up_after_refresh() {
        let ready = activation(
            14 * HOUR_US + 40 * 60_000_000,
            std::time::Duration::from_secs(60),
        )
        .unwrap();
        assert_eq!(ready[COMPLETE], (15 * HOUR_US).to_string());
        assert_eq!(ready[SEEDED], "false");
    }

    #[tokio::test]
    async fn trace_index_provisioning_follows_traces() -> anyhow::Result<()> {
        let mut config = Configuration::default();
        config.schema.catalog_type = "memory".into();
        config.schema.catalog_uri = "memory://".into();
        config.trace_index.enabled = true;
        let manager = CatalogManager::new(config).await?;
        manager.ensure_table("acme", "prod", "traces").await?;
        let index = load(
            manager.catalog(),
            &manager.build_table_identifier("acme", "prod", TABLE),
        )
        .await?;
        let props = &index.metadata().properties;
        assert_eq!(props[BLOOM], "true");
        assert_eq!(
            index
                .metadata()
                .default_sort_order()?
                .fields
                .iter()
                .map(|f| f.source_id)
                .collect::<Vec<_>>(),
            [1, 2]
        );
        assert_eq!(
            index.metadata().default_partition_spec()?.fields(),
            &[PartitionField::new(3, 1003, "shard", Transform::Identity)]
        );
        assert_eq!(index.current_schema()?.fields().len(), 3);
        assert!(
            !manager
                .catalog()
                .tabular_exists(&manager.build_table_identifier("acme", "other", TABLE))
                .await?
        );
        Ok(())
    }
}

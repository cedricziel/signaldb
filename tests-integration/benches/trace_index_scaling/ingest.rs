//! Test-only index-first ingest. Each sample starts with empty Iceberg tables
//! and runs the same sequence of commits, excluding setup from elapsed time.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use common::catalog_manager::CatalogManager;
use common::iceberg::names::build_table_location;
use compactor::ManifestReader;
use criterion::Throughput;
use datafusion::arrow::array::{AsArray, UInt64Array};
use iceberg_rust::arrow::write::write_sorted_parquet_partitioned;
use iceberg_rust::catalog::create::CreateTableBuilder;
use iceberg_rust::spec::partition::{PartitionField, PartitionSpecBuilder, Transform};
use iceberg_rust::spec::schema::Schema as IcebergSchema;
use iceberg_rust::spec::sort::{NullOrder, SortDirection, SortField, SortOrderBuilder};
use iceberg_rust::spec::types::{PrimitiveType, StructField, Type};
use iceberg_rust::table::Table;
use tests_integration::{compaction_helpers::load_table, generators, test_support};

use super::*;

const TENANT: &str = "bench-tenant";
const DATASET: &str = "bench-dataset";
const CYCLES: usize = 10;
const TRACES: usize = 256;
const SPANS: usize = TRACES * 4;
const SHARDS: usize = 16;

pub(super) fn bench_ingest(c: &mut Criterion) {
    let rt = Runtime::new().expect("runtime");
    let batches: Vec<_> = (0..CYCLES)
        .map(|cycle| {
            let ids = (0..SPANS)
                .map(|i| trace_id(cycle * TRACES + i % TRACES))
                .collect::<Vec<_>>();
            let start = BASE_US / 1000 + cycle as i64 * 60_000;
            generators::create_trace_batch_with_ids(start, start + 60_000, &ids).expect("input")
        })
        .collect();
    let mut group = c.benchmark_group("trace_index_ingest");
    group.sample_size(10);
    group.throughput(Throughput::Elements((CYCLES * SPANS) as u64));
    for (name, indexed) in [("spans_only", false), ("index_first", true)] {
        group.bench_function(name, |b| {
            b.iter_custom(|iterations| {
                (0..iterations)
                    .map(|_| {
                        rt.block_on(ingest(&batches, indexed))
                            .expect("commit sequence")
                    })
                    .sum()
            });
        });
    }
    group.finish();
}

async fn ingest(batches: &[RecordBatch], indexed: bool) -> anyhow::Result<Duration> {
    let config = common::testing::TestConfigBuilder::new()
        .in_memory()
        .with_tenant(TENANT, DATASET)
        .build();
    let manager = Arc::new(CatalogManager::new(config).await?);
    let mut writer = test_support::writer_with_type_authority(
        &manager,
        TENANT.into(),
        DATASET.into(),
        "traces".into(),
    )
    .await?;
    let mut index = if indexed {
        Some(create_index(&manager).await?)
    } else {
        None
    };
    let start = Instant::now();
    for spans in batches {
        if let Some(table) = &mut index {
            let batch = postings(spans)?;
            assert_eq!(batch.num_rows(), TRACES);
            let files =
                write_sorted_parquet_partitioned(table, futures::stream::iter([Ok(batch)]), None)
                    .await?;
            assert_eq!(files.len(), SHARDS);
            table
                .new_transaction(None)
                .append_data(files)
                .commit()
                .await?;
        }
        let id = uuid::Uuid::new_v4();
        let outcome = writer
            .append_batches_with_marker("bench", vec![(id, spans.clone())])
            .await?;
        assert_eq!(outcome.committed, [id], "{:?}", outcome.rejected);
    }
    let elapsed = start.elapsed();
    // Verify the live snapshot after stopping the clock. Counting files
    // returned by the writer alone would miss a lost or replaced append.
    for (name, rows) in [("traces", SPANS), ("trace_index", TRACES)] {
        if name == "trace_index" && !indexed {
            continue;
        }
        let table = load_table(&manager, TENANT, DATASET, name).await?;
        let files = ManifestReader::new().get_snapshot_files(&table).await?;
        let total: u64 = files.iter().map(|file| file.record_count).sum();
        assert_eq!(total, (batches.len() * rows) as u64, "{name}");
    }
    Ok(elapsed)
}

fn postings(spans: &RecordBatch) -> anyhow::Result<RecordBatch> {
    let ids = spans
        .column_by_name("trace_id")
        .expect("trace_id")
        .as_string::<i32>();
    let starts = spans
        .column_by_name("start_time_unix_nano")
        .expect("span starts")
        .as_any()
        .downcast_ref::<UInt64Array>()
        .expect("nanoseconds");
    let pairs: BTreeSet<_> = (0..spans.num_rows())
        .map(|i| {
            let micros = (starts.value(i) / 1000) as i64;
            (ids.value(i), micros.div_euclid(HOUR_US) * HOUR_US)
        })
        .collect();
    let (ids, hours): (Vec<_>, Vec<_>) = pairs.into_iter().unzip();
    let prefixes = StringArray::from_iter_values(ids.iter().map(|id| &id[..1]));
    let mut fields = index_schema().fields().to_vec();
    fields.push(Arc::new(Field::new("prefix", DataType::Utf8, false)));
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        vec![
            Arc::new(StringArray::from(ids)),
            Arc::new(TimestampMicrosecondArray::from(hours)),
            Arc::new(prefixes),
        ],
    )?)
}

async fn create_index(manager: &CatalogManager) -> anyhow::Result<Table> {
    let mut schema = IcebergSchema::builder();
    let mut order = SortOrderBuilder::default();
    order.with_order_id(1);
    for (id, name, primitive) in [
        (1, "trace_id", PrimitiveType::String),
        (2, "ts_hour", PrimitiveType::Timestamp),
        (3, "prefix", PrimitiveType::String),
    ] {
        schema.with_struct_field(StructField {
            id,
            name: name.into(),
            required: true,
            field_type: Type::Primitive(primitive),
            doc: None,
            initial_default: None,
            write_default: None,
        });
        if name == "prefix" {
            continue;
        }
        order.with_sort_field(SortField {
            source_id: id,
            transform: Transform::Identity,
            direction: SortDirection::Ascending,
            null_order: NullOrder::First,
        });
    }
    // The pinned writer only supports integer truncate. Materialize
    // the first hex digit to reproduce truncate(1, trace_id) fan-out.
    let spec = PartitionSpecBuilder::default()
        .with_spec_id(0)
        .with_partition_field(PartitionField::new(3, 1003, "shard", Transform::Identity))
        .build()?;
    let name = "trace_index";
    let create = CreateTableBuilder::default()
        .with_name(name)
        .with_schema(schema.build()?)
        .with_partition_spec(spec)
        .with_sort_order(order.build()?)
        .with_location(build_table_location(TENANT, DATASET, name))
        .with_properties(HashMap::from([(
            "write.parquet.bloom-filter-enabled.column.trace_id".into(),
            "true".into(),
        )]))
        .create()?;
    let id = manager.build_table_identifier(TENANT, DATASET, name);
    Ok(manager.catalog().create_table(id, create).await?)
}

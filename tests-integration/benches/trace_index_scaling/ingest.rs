//! Production index-first ingest. Each sample starts with empty Iceberg tables
//! and runs the same sequence of commits, excluding setup from elapsed time.

use std::time::{Duration, Instant};

use common::catalog_manager::CatalogManager;
use compactor::ManifestReader;
use criterion::Throughput;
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
    let mut config = common::testing::TestConfigBuilder::new()
        .in_memory()
        .with_tenant(TENANT, DATASET)
        .build();
    config.trace_index.enabled = indexed;
    let manager = Arc::new(CatalogManager::new(config).await?);
    let mut writer = test_support::writer_with_type_authority(
        &manager,
        TENANT.into(),
        DATASET.into(),
        "traces".into(),
    )
    .await?;
    let start = Instant::now();
    for spans in batches {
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
        if name == "trace_index" {
            assert_eq!(files.len(), SHARDS * batches.len());
        }
        let total: u64 = files.iter().map(|file| file.record_count).sum();
        assert_eq!(total, (batches.len() * rows) as u64, "{name}");
    }
    Ok(elapsed)
}

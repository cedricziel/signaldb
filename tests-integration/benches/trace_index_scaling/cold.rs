//! Cold bare-ID lookup over a month of local Parquet partitions.

use super::*;
use datafusion::prelude::SessionConfig;
use tests_integration::ordering::scan_report;

const HOURS: i64 = 30 * 24;
const START: i64 = BASE_US / HOUR_US;
const TARGET_HOURS: [i64; 3] = [START, START + 49, START + HOURS - 2];

pub(super) fn bench_cold(c: &mut Criterion) {
    let rt = Runtime::new().expect("runtime");
    let dir = tempfile::tempdir().expect("local traces");
    seed(dir.path());
    let mut group = c.benchmark_group("cold_trace_lookup");
    group.sample_size(10);
    for order in ["timestamp", "trace_id"] {
        for indexed in [false, true] {
            let name = format!("{order}/{}", if indexed { "indexed" } else { "full" });
            let (ctx, sql) = rt.block_on(prepare(dir.path(), order, indexed));
            let (report, batches) = rt.block_on(scan_report(&ctx, &sql)).expect("trace scan");
            let mut spans = timestamps(&batches);
            spans.sort_unstable();
            assert_eq!(spans, TARGET_HOURS.map(|h| h * HOUR_US + 128));
            assert_eq!(
                report.files_reached,
                if indexed { 4 } else { HOURS as usize }
            );
            // Statistics run first. Bloom filters can still reject groups
            // whose min/max range straddles the target in either layout.
            if order == "trace_id" {
                assert!(report.pruned_by_statistics >= 3 * report.files_reached);
            } else {
                assert_eq!(report.pruned_by_statistics, 0);
                assert!(report.pruned_by_bloom > 0);
            }
            assert_eq!(
                report.pruned_by_statistics + report.matched_statistics,
                4 * report.files_reached
            );
            eprintln!("{name}: {report}");
            group.bench_function(name, |b| {
                b.to_async(&rt).iter(|| async {
                    let (ctx, sql) = prepare(dir.path(), order, indexed).await;
                    ctx.sql(&sql)
                        .await
                        .expect("plan")
                        .collect()
                        .await
                        .expect("trace scan")
                });
            });
        }
    }
    group.finish();
}

fn span_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("trace_id", DataType::Utf8, false),
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
    ]))
}

fn seed(dir: &Path) {
    let mut shards: HashMap<String, Vec<_>> = HashMap::new();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(64))
        .set_bloom_filter_enabled(true)
        .set_bloom_filter_max_ndv(64)
        .build();
    for hour in START..START + HOURS {
        let mut rows = Vec::new();
        for offset in 0..256 {
            let id = if offset == 128 && TARGET_HOURS.contains(&hour) {
                TARGET.to_owned()
            } else {
                trace_id(((hour - START) * 256 + offset) as usize)
            };
            // The late posting lives only in the append segment.
            if id != TARGET || hour != TARGET_HOURS[1] {
                shards
                    .entry(id[..1].to_owned())
                    .or_default()
                    .push((id.clone(), hour * HOUR_US));
            }
            rows.push((id, hour * HOUR_US + offset));
        }
        let partition = format!("bucket={hour}");
        write_rows(
            &dir.join("timestamp").join(&partition),
            "data",
            rows.clone(),
            span_schema(),
            props.clone(),
        );
        rows.sort_unstable();
        write_rows(
            &dir.join("trace_id").join(partition),
            "data",
            rows,
            span_schema(),
            props.clone(),
        );
    }
    let index = dir.join("index");
    for (prefix, rows) in shards {
        write_shard(&index, &prefix, rows);
    }
    // A replay of the first posting and a late span in a previously unseen hour.
    write_rows(
        &index.join(format!("prefix={}", &TARGET[..1])),
        "append",
        TARGET_HOURS[..2]
            .iter()
            .map(|h| (TARGET.to_owned(), h * HOUR_US))
            .collect(),
        index_schema(),
        props,
    );
}

fn timestamps(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .expect("timestamp")
                .values()
                .iter()
                .copied()
        })
        .collect()
}

async fn prepare(dir: &Path, order: &str, indexed: bool) -> (SessionContext, String) {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_collect_statistics(false));
    register_partitioned(
        &ctx,
        &dir.join(order),
        "spans",
        span_schema(),
        ("bucket", DataType::Int64),
    );
    let mut sql = format!("SELECT timestamp FROM spans WHERE trace_id = '{TARGET}'");
    if indexed {
        register_index(&ctx, &dir.join("index"));
        let postings = ctx
            .sql(&format!(
                "SELECT DISTINCT ts_hour FROM idx WHERE prefix = '{}' AND trace_id = '{TARGET}'",
                &TARGET[..1]
            ))
            .await
            .expect("index plan")
            .collect()
            .await
            .expect("postings");
        let buckets = timestamps(&postings)
            .into_iter()
            .map(|ts| (ts / HOUR_US).to_string())
            .collect::<Vec<_>>()
            .join(",");
        sql.push_str(&format!(
            " AND (bucket IN ({buckets}) OR bucket >= {})",
            START + HOURS - 2
        ));
    }
    (ctx, sql)
}

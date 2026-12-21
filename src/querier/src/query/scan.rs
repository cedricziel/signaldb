//! Trace Parquet partitions after physical optimization, so the wrapper cannot
//! interfere with pushdown, file pruning or the shared footer cache.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    self, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
};
use datafusion::prelude::DataFrame;
use futures::StreamExt;
use tracing::Span;

pub(super) async fn collect(df: DataFrame) -> Result<Vec<RecordBatch>> {
    physical_plan::common::collect(execute_stream(df).await?).await
}

pub(crate) async fn execute_stream(df: DataFrame) -> Result<SendableRecordBatchStream> {
    let parent = Span::current();
    if parent.is_disabled() || common::self_monitoring::self_telemetry_suppressed() {
        return df.execute_stream().await;
    }
    let context = Arc::new(df.task_ctx());
    let plan = df
        .create_physical_plan()
        .await?
        .transform_up(|input| {
            if input
                .downcast_ref::<DataSourceExec>()
                .and_then(|exec| exec.downcast_to_file_source::<ParquetSource>())
                .is_some()
            {
                let traced: Arc<dyn ExecutionPlan> = Arc::new(TraceScan {
                    input,
                    parent: parent.clone(),
                });
                Ok(Transformed::yes(traced))
            } else {
                Ok(Transformed::no(input))
            }
        })?
        .data;
    physical_plan::execute_stream(plan, context)
}

#[derive(Debug)]
struct TraceScan {
    input: Arc<dyn ExecutionPlan>,
    parent: Span,
}

impl DisplayAs for TraceScan {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl ExecutionPlan for TraceScan {
    fn name(&self) -> &str {
        "TraceScan"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            input: children.remove(0),
            parent: self.parent.clone(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let Some(exec) = self.input.downcast_ref::<DataSourceExec>() else {
            return self.input.execute(partition, context);
        };
        // Repartitioning may start this scan on a different Tokio task.
        let span = self
            .parent
            .with_subscriber(|(_, dispatch)| {
                tracing::dispatcher::with_default(dispatch, || {
                    tracing::info_span!(
                        parent: &self.parent,
                        "signaldb.query.scan",
                        signaldb.query.scan.files = tracing::field::Empty,
                        signaldb.query.scan.bytes = tracing::field::Empty,
                        signaldb.query.scan.elapsed_ns = tracing::field::Empty,
                    )
                })
            })
            .unwrap_or_else(Span::none);
        let mut scan = Some(Scan {
            span,
            metrics: exec.data_source().metrics(),
            partition,
            elapsed: Duration::ZERO,
            started: Some(Instant::now()),
        });
        let mut stream = self.input.execute(partition, context)?;
        let traced = futures::stream::poll_fn(move |cx| {
            let Some(active) = &mut scan else {
                return Poll::Ready(None);
            };
            // Include Pending time, but exclude downstream processing between batches.
            let start = *active.started.get_or_insert_with(Instant::now);
            let result = active.span.in_scope(|| stream.poll_next_unpin(cx));
            if let Poll::Ready(batch) = &result {
                active.elapsed += start.elapsed();
                active.started = None;
                if batch.is_none() {
                    scan = None;
                }
            }
            result
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            traced,
        )))
    }
}

struct Scan {
    span: Span,
    metrics: ExecutionPlanMetricsSet,
    partition: usize,
    elapsed: Duration,
    started: Option<Instant>,
}

// LIMIT and client cancellation can drop a stream before EOF.
impl Drop for Scan {
    fn drop(&mut self) {
        let metrics = self.metrics.clone_inner().for_partition(self.partition);
        let mut files = HashSet::new();
        let mut bytes = 0;
        for metric in metrics.iter() {
            let value = metric.value();
            if value.name() == "bytes_scanned" && value.as_usize() > 0 {
                bytes += value.as_usize();
                // files_opened includes files skipped by LIMIT. Count only
                // distinct files with data reads and never export their paths.
                if let Some(label) = metric.labels().iter().find(|l| l.name() == "filename") {
                    files.insert(label.value());
                }
            }
        }
        if let Some(start) = self.started {
            self.elapsed += start.elapsed();
        }
        self.span
            .record("signaldb.query.scan.files", files.len() as i64);
        self.span.record("signaldb.query.scan.bytes", bytes as i64);
        self.span.record(
            "signaldb.query.scan.elapsed_ns",
            self.elapsed.as_nanos() as i64,
        );
    }
}

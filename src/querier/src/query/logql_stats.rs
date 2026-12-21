//! Request-local LogQL counters at the boundary between scans and operators.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, collect,
};
use datafusion::prelude::DataFrame;
use futures::TryStreamExt;

#[derive(Debug, Default)]
struct Counters {
    bytes: AtomicU64,
    lines: AtomicU64,
}

pub(crate) struct ScanStats {
    started: Instant,
    counters: Arc<Counters>,
}

impl Default for ScanStats {
    fn default() -> Self {
        Self {
            started: Instant::now(),
            counters: Arc::default(),
        }
    }
}

impl ScanStats {
    pub(crate) fn report(&self) -> common::flight::LogQueryStats {
        common::flight::LogQueryStats {
            bytes: self.counters.bytes.load(Ordering::Relaxed),
            lines: self.counters.lines.load(Ordering::Relaxed),
            elapsed_secs: self.started.elapsed().as_secs_f64(),
        }
    }

    // Instrument after optimization so pushdown still reaches the data source.
    // Count each leaf once, including both sides of binary metric expressions.
    pub(super) async fn collect(&self, df: DataFrame) -> Result<Vec<RecordBatch>> {
        let context = Arc::new(df.task_ctx());
        let plan = df
            .create_physical_plan()
            .await?
            .transform_up(|input| {
                if input.children().is_empty() {
                    let counted: Arc<dyn ExecutionPlan> = Arc::new(CountScan {
                        input,
                        counters: self.counters.clone(),
                    });
                    Ok(Transformed::yes(counted))
                } else {
                    Ok(Transformed::no(input))
                }
            })?
            .data;
        collect(plan, context).await
    }
}

#[derive(Debug)]
struct CountScan {
    input: Arc<dyn ExecutionPlan>,
    counters: Arc<Counters>,
}

impl DisplayAs for CountScan {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl ExecutionPlan for CountScan {
    fn name(&self) -> &str {
        "CountScan"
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
            counters: self.counters.clone(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let counters = self.counters.clone();
        let stream = self
            .input
            .execute(partition, context)?
            .inspect_ok(move |batch| {
                let bytes: usize = batch
                    .columns()
                    .iter()
                    .map(|column| {
                        column
                            .to_data()
                            .get_slice_memory_size()
                            .unwrap_or_else(|_| column.get_buffer_memory_size())
                    })
                    .sum();
                counters.bytes.fetch_add(bytes as u64, Ordering::Relaxed);
                counters
                    .lines
                    .fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
            });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

//! Serve a descending timestamp limit from the tail of an ascending Parquet scan.
//! Run before PushdownSort: reversing Parquet row groups alone leaves the rows
//! inside each group ascending and invalidates the ordering we need here.

use std::{fmt, sync::Arc};

use datafusion::arrow::array::UInt64Array;
use datafusion::arrow::compute::take_record_batch;
use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, Statistics, internal_err};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::{SendableRecordBatchStream, TaskContext, memory_pool::MemoryConsumer};
use datafusion::physical_expr::{PhysicalExpr, expressions::Column};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use futures::{TryStreamExt, stream};

#[derive(Debug)]
pub(crate) struct RecentFirst;

impl PhysicalOptimizerRule for RecentFirst {
    fn name(&self) -> &str {
        "signaldb_recent_first"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        options: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            if let Some(sort) = plan.downcast_ref::<SortExec>()
                // Keep at most one batch worth of rows per partition.
                // Larger limits can use DataFusion's spillable sort.
                && sort.fetch().is_some_and(|n| n <= options.execution.batch_size.into())
                && let Some(exec) = reverse_limit(sort)
            {
                return Ok(Transformed::yes(Arc::new(exec) as Arc<dyn ExecutionPlan>));
            }
            Ok(Transformed::no(plan))
        })
        .data()
    }
}

fn reverse_limit(sort: &SortExec) -> Option<ReverseLimitExec> {
    let fetch = sort.fetch()?;
    let input = sort.input();
    let scan = input.downcast_ref::<DataSourceExec>()?;
    let (config, _) = scan.downcast_to_file_source::<ParquetSource>()?;
    // A residual filter, deletes, a range split or an earlier limit would
    // invalidate the row counts. Only accept a direct, unfiltered scan.
    if config.limit.is_some()
        || config.file_source.filter().is_some()
        || (!sort.preserve_partitioning() && config.file_groups.len() != 1)
        || sort.expr().len() != 1
        || fetch == 0
    {
        return None;
    }
    let requested = &sort.expr()[0];
    let column = requested.expr.downcast_ref::<Column>()?;
    let leading = &input.output_ordering()?[0];
    if column.name() != "timestamp"
        || !requested.options.descending
        || leading.options.descending
        || !leading.expr.eq(&requested.expr)
    {
        return None;
    }
    let check_nulls = leading.options.nulls_first == requested.options.nulls_first
        && input.schema().field(column.index()).is_nullable();
    let index = config.file_schema().index_of("timestamp").ok()?;
    let projected = config
        .file_source
        .projection()?
        .iter()
        .nth(column.index())?;
    if projected.expr.downcast_ref::<Column>()?.index() != index {
        return None;
    }
    // A NULL in an omitted file could rank ahead of every retained row.
    if check_nulls
        && !config
            .file_groups
            .iter()
            .flat_map(FileGroup::files)
            .all(|file| {
                file.statistics
                    .as_ref()
                    .and_then(|stats| stats.column_statistics.get(index))
                    .is_some_and(|stats| stats.null_count == Precision::Exact(0))
            })
    {
        return None;
    }
    let mut groups = Vec::new();
    let mut rows = Vec::new();
    for group in &config.file_groups {
        let mut count = 0usize;
        let mut start = group.len();
        for file in group.files().iter().rev() {
            let stats = file.statistics.as_ref()?;
            if file.range.is_some() {
                return None;
            }
            let Precision::Exact(n) = stats.num_rows else {
                return None;
            };
            count = count.checked_add(n)?;
            start -= 1;
            if count >= fetch {
                break;
            }
        }
        groups.push(FileGroup::new(group.files()[start..].to_vec()));
        rows.push(count);
    }
    let config = FileScanConfigBuilder::from(config.clone())
        .with_file_groups(groups)
        .with_statistics(Statistics::new_unknown(config.file_schema()))
        .build();
    Some(ReverseLimitExec {
        input: DataSourceExec::from_data_source(config),
        rows,
        fetch,
        properties: Arc::clone(sort.properties()),
    })
}

/// Each input partition is an ascending suffix. The existing sort-preserving
/// merge still chooses the global winners across overlapping partitions.
#[derive(Debug, Clone)]
struct ReverseLimitExec {
    input: Arc<dyn ExecutionPlan>,
    rows: Vec<usize>,
    fetch: usize,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for ReverseLimitExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ReverseLimitExec: fetch={}", self.fetch)
    }
}

impl ExecutionPlan for ReverseLimitExec {
    fn name(&self) -> &str {
        "ReverseLimitExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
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
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children.as_slice() else {
            return internal_err!("ReverseLimitExec requires one child");
        };
        Ok(Arc::new(Self {
            input: Arc::clone(input),
            ..self.as_ref().clone()
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let expected = self.rows[partition];
        let skip = expected.saturating_sub(self.fetch);
        let reservation = MemoryConsumer::new(self.name()).register(context.memory_pool());
        let mut input = self.input.execute(partition, context)?;
        let batches = stream::once(async move {
            let mut seen = 0;
            let mut output = Vec::new();
            while let Some(batch) = input.try_next().await? {
                let first = skip.saturating_sub(seen);
                seen += batch.num_rows();
                if first < batch.num_rows() {
                    let indices = UInt64Array::from_iter_values(
                        (first as u64..batch.num_rows() as u64).rev(),
                    );
                    let reversed = take_record_batch(&batch, &indices)?;
                    reservation.try_grow(reversed.get_array_memory_size())?;
                    output.push(reversed);
                }
            }
            if seen != expected {
                return internal_err!("ReverseLimitExec expected {expected} rows, read {seen}");
            }
            Ok(stream::iter(output.into_iter().rev().map(move |batch| {
                reservation.shrink(batch.get_array_memory_size());
                Ok(batch)
            })))
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            batches,
        )))
    }
}

//! Optional narrowing for bare trace lookups. The caller still applies the
//! original ID equality, so duplicate and stale postings cannot add spans.

use anyhow::{Context, Result, ensure};
use common::{
    config::TraceIndexConfig,
    iceberg::trace_index::{self, COMPLETE, HOUR_US, TABLE},
};
use datafusion::{
    arrow::array::TimestampMicrosecondArray,
    datasource::source_as_provider,
    logical_expr::{Expr, LogicalPlan, col, lit},
    prelude::{DataFrame, SessionContext},
    scalar::ScalarValue,
};
use datafusion_iceberg::DataFusionTable;
use iceberg_rust::{
    catalog::{identifier::Identifier, tabular::Tabular},
    table::Table,
};
use std::{collections::BTreeSet, sync::Arc};

// Bound both the response collected by the planner and the expression tree.
const MAX_HOURS: usize = 64;

fn pinned_traces(df: &DataFrame) -> Result<Table> {
    let LogicalPlan::TableScan(scan) = df.logical_plan() else {
        anyhow::bail!("expected a trace scan")
    };
    let provider = source_as_provider(&scan.source)?;
    let inner = provider
        .downcast_ref::<super::warm_index::WarmIndexTable>()
        .map_or(provider.as_ref(), |warm| warm.inner());
    let inner = inner
        .downcast_ref::<common::attrs::resource_dictionary::ResourceTable>()
        .map_or(inner, |table| table.0.as_ref());
    let iceberg = inner
        .downcast_ref::<DataFusionTable>()
        .context("expected an Iceberg provider")?;
    ensure!(
        iceberg.branch.is_none() && iceberg.snapshot_range == (None, None),
        "historical scan"
    );
    let guard = iceberg
        .tabular
        .read()
        .map_err(|_| anyhow::anyhow!("table lock poisoned"))?;
    let Tabular::Table(table) = &*guard else {
        anyhow::bail!("expected traces table")
    };
    Ok(table.clone())
}

fn timestamp(us: i64) -> Expr {
    lit(ScalarValue::TimestampMicrosecond(Some(us), None))
}

async fn predicate(
    ctx: &SessionContext,
    df: &DataFrame,
    id: &str,
    config: &TraceIndexConfig,
) -> Result<Expr> {
    let traces = pinned_traces(df)?;
    let name = Identifier::new(traces.identifier().namespace(), TABLE);
    let index = trace_index::load(traces.catalog(), &name).await?;
    ensure!(
        trace_index::covers(&traces, &index),
        "index does not cover trace snapshot"
    );
    let complete = index
        .metadata()
        .properties
        .get(COMPLETE)
        .context("missing coverage boundary")?
        .parse::<i64>()?;
    ensure!(
        complete.rem_euclid(HOUR_US) == 0,
        "unaligned coverage boundary"
    );
    let now = chrono::Utc::now().timestamp_micros();
    let hot = now
        .checked_sub(config.hot_window.as_micros().try_into()?)
        .context("hot window overflow")?
        .div_euclid(HOUR_US)
        .checked_mul(HOUR_US)
        .context("hot hour overflow")?;
    if complete >= hot {
        return Ok(lit(true));
    }
    // The pinned provider constructor unwraps schema conversion. Reject a
    // broken companion before constructing it so traces remain readable.
    let _: datafusion::arrow::datatypes::Schema = index.current_schema()?.fields().try_into()?;
    let batches = ctx
        .read_table(Arc::new(DataFusionTable::from(index)))?
        .filter(
            col("prefix")
                .eq(lit(trace_index::prefix(id)))
                .and(col("trace_id").eq(lit(id)))
                .and(col("ts_hour").gt_eq(timestamp(complete)))
                .and(col("ts_hour").lt(timestamp(hot))),
        )?
        .select_columns(&["ts_hour"])?
        .distinct()?
        .limit(0, Some(MAX_HOURS + 1))?
        .collect()
        .await?;
    let mut hours = BTreeSet::new();
    for batch in batches {
        let times = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .context("unexpected posting type")?;
        for time in times.iter() {
            let hour = time.context("null posting")?;
            ensure!(hour.rem_euclid(HOUR_US) == 0, "unaligned posting");
            hours.insert(hour);
        }
    }
    ensure!(hours.len() <= MAX_HOURS, "too many posting hours");
    let mut keep = col("timestamp")
        .lt(timestamp(complete))
        .or(col("timestamp").gt_eq(timestamp(hot)));
    for hour in hours {
        keep = keep.or(col("timestamp")
            .gt_eq(timestamp(hour))
            .and(col("timestamp").lt(timestamp(hour + HOUR_US))));
    }
    Ok(keep)
}

pub(super) async fn prune(
    ctx: &SessionContext,
    df: DataFrame,
    tenant: &str,
    dataset: &str,
    id: &str,
) -> DataFrame {
    let Some(config) = ctx
        .state_ref()
        .read()
        .config()
        .get_extension::<TraceIndexConfig>()
        .filter(|c| c.enabled)
    else {
        return df;
    };
    match predicate(ctx, &df, id, &config)
        .await
        .and_then(|expr| Ok(df.clone().filter(expr)?))
    {
        Ok(filtered) => filtered,
        Err(error) => {
            tracing::warn!(
                signaldb.tenant.id = %tenant,
                signaldb.dataset.id = %dataset,
                error = %error,
                "Trace index unavailable, scanning all retained hours"
            );
            common::self_monitoring::app_metrics()
                .trace_index_fallbacks
                .add(1, &[]);
            df
        }
    }
}

//! # Metric metadata service
//!
//! The Prometheus metadata reads (`labels`, `label/{name}/values`, `series`)
//! over the wide `metrics` table. Sample queries do not live here: they run
//! on the Query IR (`ir_planner`).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::sync::Arc;

use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::functions::core::expr_fn::coalesce;
use datafusion::functions::regex::expr_fn::regexp_like;
use datafusion::logical_expr::{Expr, col, lit, not};
use datafusion::prelude::{DataFrame, SessionContext};
use promql_parser::label::{MatchOp, Matcher};
use promql_parser::parser::{self, Expr as PromExpr, VectorSelector};

use super::error::QuerierError;
use super::table_lookup::{
    LABEL_SCAN_LIMIT, distinct_non_empty, metric_type_filter, optional_table, string_column,
    time_window,
};

const GAUGE_SUM_TYPES: &[&str] = &["gauge", "sum"];

const LOG_ATTRIBUTES: &str = "attributes";
const RESOURCE_ATTRIBUTES: &str = "resource_attributes";

/// Parse a `series` selector such as `up{job="api"}` or `{__name__=~"up.*"}`.
/// Dotted OTel metric names are accepted bare, as on the query path.
fn parse_selector(selector: &str) -> Result<VectorSelector, QuerierError> {
    let rewritten = ql_ir::quote_dotted_metric_names(selector);
    // The expression parser rejects a bare name alongside an explicit
    // __name__ matcher. Metadata selectors intersect both constraints.
    let expr = parser::parse(&rewritten)
        .or_else(|err| {
            if let Some((prefix, rest)) = rewritten.split_once('{')
                && rest.contains("__name__")
                && let Ok(PromExpr::VectorSelector(bare)) = parser::parse(prefix.trim())
                && let Some(name) = bare.name
                && name == prefix.trim()
            {
                return parser::parse(&format!(r#"{{__name__="{name}",{rest}"#));
            }
            Err(err)
        })
        .map_err(|e| QuerierError::InvalidInput(format!("invalid PromQL: {e}")))?;
    let mut expr = &expr;
    while let PromExpr::Paren(p) = expr {
        expr = &p.expr;
    }
    let PromExpr::VectorSelector(vs) = expr else {
        return Err(QuerierError::InvalidInput(
            "series selector must be an instant vector selector".to_string(),
        ));
    };
    Ok(vs.clone())
}

/// Answers the Prometheus metadata endpoints from the `metrics` table.
#[derive(Clone)]
pub struct MetricMetadataService {
    session_context: Arc<SessionContext>,
}

// `SessionContext` isn't `Debug`, so `#[derive(Debug)]` doesn't apply here.
impl Debug for MetricMetadataService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetricMetadataService")
            .field("session_context", &"set")
            .finish()
    }
}

impl MetricMetadataService {
    pub fn new(session_context: SessionContext) -> Self {
        Self {
            session_context: Arc::new(session_context),
        }
    }

    /// Scan gauges and sums matching the window and any supplied selector.
    /// Returns `None` when the dataset has no metrics table.
    async fn scan_metrics(
        &self,
        tenant_slug: &str,
        dataset_slug: &str,
        selectors: &[String],
        start: i64,
        end: i64,
    ) -> Result<Option<DataFrame>, QuerierError> {
        let plans = selectors
            .iter()
            .map(|s| parse_selector(s.trim()))
            .collect::<Result<Vec<_>, _>>()?;
        let Some(df) =
            optional_table(&self.session_context, tenant_slug, dataset_slug, "metrics").await?
        else {
            return Ok(None);
        };
        let df = df
            .filter(metric_type_filter(GAUGE_SUM_TYPES))
            .map_err(QuerierError::QueryFailed)?;
        let df = time_window(df, start, end)?;
        Ok(Some(apply_filters(df, &plans)?))
    }

    /// List the Prometheus label names present in the window: the
    /// well-known ones (`__name__`, `job`) plus attribute keys discovered
    /// in the `attributes`/`resource_attributes` documents.
    pub async fn get_labels(
        &self,
        selectors: &[String],
        start: i64,
        end: i64,
        tenant_slug: &str,
        dataset_slug: &str,
    ) -> Result<Vec<String>, QuerierError> {
        let mut labels: BTreeSet<String> =
            ["__name__", "job"].iter().map(|s| s.to_string()).collect();
        let Some(df) = self
            .scan_metrics(tenant_slug, dataset_slug, selectors, start, end)
            .await?
        else {
            return Ok(Vec::new());
        };
        let df =
            common::attrs::expr::select_attr_columns(df, &[LOG_ATTRIBUTES, RESOURCE_ATTRIBUTES])
                .map_err(QuerierError::QueryFailed)?;
        // Arrow's row format cannot sort Map columns; skip the dedup there.
        let attrs_are_map = df.schema().fields().iter().any(|f| {
            matches!(
                f.data_type(),
                datafusion::arrow::datatypes::DataType::Map(_, _)
            )
        });
        let df = if attrs_are_map {
            df
        } else {
            df.distinct().map_err(QuerierError::QueryFailed)?
        };
        let batches = df
            .limit(0, Some(LABEL_SCAN_LIMIT))
            .map_err(QuerierError::QueryFailed)?
            .collect()
            .await
            .map_err(QuerierError::QueryFailed)?;
        if !selectors.is_empty() && batches.iter().all(|batch| batch.num_rows() == 0) {
            return Ok(Vec::new());
        }
        for batch in &batches {
            for column in [LOG_ATTRIBUTES, RESOURCE_ATTRIBUTES] {
                collect_attribute_keys(batch, column, &mut labels)?;
            }
        }
        Ok(labels.into_iter().collect())
    }

    /// List the distinct values of one Prometheus label in the window.
    pub async fn get_label_values(
        &self,
        label: &str,
        selectors: &[String],
        start: i64,
        end: i64,
        tenant_slug: &str,
        dataset_slug: &str,
    ) -> Result<Vec<String>, QuerierError> {
        if label.is_empty() {
            return Err(QuerierError::InvalidInput(
                "label name must not be empty".to_string(),
            ));
        }
        let Some(df) = self
            .scan_metrics(tenant_slug, dataset_slug, selectors, start, end)
            .await?
        else {
            return Ok(Vec::new());
        };

        if let Some(column) = column_for_label(label) {
            let batches = df
                .select_columns(&[column])
                .map_err(QuerierError::QueryFailed)?
                .distinct()
                .map_err(QuerierError::QueryFailed)?
                .collect()
                .await
                .map_err(QuerierError::QueryFailed)?;
            return distinct_non_empty(&batches, column);
        }

        // Otherwise pull the value out of the attribute documents.
        let df =
            common::attrs::expr::select_attr_columns(df, &[LOG_ATTRIBUTES, RESOURCE_ATTRIBUTES])
                .map_err(QuerierError::QueryFailed)?;
        // Arrow's row format cannot sort Map columns; skip the dedup there.
        let attrs_are_map = df.schema().fields().iter().any(|f| {
            matches!(
                f.data_type(),
                datafusion::arrow::datatypes::DataType::Map(_, _)
            )
        });
        let df = if attrs_are_map {
            df
        } else {
            df.distinct().map_err(QuerierError::QueryFailed)?
        };
        let batches = df
            .limit(0, Some(LABEL_SCAN_LIMIT))
            .map_err(QuerierError::QueryFailed)?
            .collect()
            .await
            .map_err(QuerierError::QueryFailed)?;
        let mut values = BTreeSet::new();
        for batch in &batches {
            for column in [LOG_ATTRIBUTES, RESOURCE_ATTRIBUTES] {
                collect_attribute_values(batch, column, label, &mut values)?;
            }
        }
        Ok(values.into_iter().collect())
    }

    /// List the distinct series (label sets) matching any supplied PromQL selector.
    /// Series identity is `__name__` (metric_name) and `job` (service_name).
    pub async fn get_series(
        &self,
        selectors: &[String],
        start: i64,
        end: i64,
        tenant_slug: &str,
        dataset_slug: &str,
    ) -> Result<Vec<BTreeMap<String, String>>, QuerierError> {
        if selectors.is_empty() {
            return Err(QuerierError::InvalidInput("missing series selector".into()));
        }
        let Some(df) = self
            .scan_metrics(tenant_slug, dataset_slug, selectors, start, end)
            .await?
        else {
            return Ok(Vec::new());
        };

        let batches = df
            .select_columns(&["metric_name", "service_name"])
            .map_err(QuerierError::QueryFailed)?
            .distinct()
            .map_err(QuerierError::QueryFailed)?
            .limit(0, Some(LABEL_SCAN_LIMIT))
            .map_err(QuerierError::QueryFailed)?
            .collect()
            .await
            .map_err(QuerierError::QueryFailed)?;

        let mut series = BTreeSet::new();
        for batch in &batches {
            let name = string_column(batch, "metric_name")?;
            let service = string_column(batch, "service_name")?;
            for i in 0..batch.num_rows() {
                let mut labels = BTreeMap::new();
                if !name.is_null(i) && !name.value(i).is_empty() {
                    labels.insert("__name__".to_string(), name.value(i).to_string());
                }
                if !service.is_null(i) && !service.value(i).is_empty() {
                    labels.insert("job".to_string(), service.value(i).to_string());
                }
                if !labels.is_empty() {
                    series.insert(labels);
                }
            }
        }
        Ok(series.into_iter().collect())
    }
}

/// Add every attribute key from an attribute column (JSON-string or
/// map-typed) to `keys`.
fn collect_attribute_keys(
    batch: &RecordBatch,
    column: &str,
    keys: &mut BTreeSet<String>,
) -> Result<(), QuerierError> {
    for doc in super::logs::attr_documents(batch, column)?
        .into_iter()
        .flatten()
    {
        keys.extend(doc.into_keys());
    }
    Ok(())
}

/// Add the value of `label` from each attribute document (JSON-string or
/// map-typed) to `values`.
fn collect_attribute_values(
    batch: &RecordBatch,
    column: &str,
    label: &str,
    values: &mut BTreeSet<String>,
) -> Result<(), QuerierError> {
    for mut doc in super::logs::attr_documents(batch, column)?
        .into_iter()
        .flatten()
    {
        if let Some(value) = doc.remove(label) {
            values.insert(value);
        }
    }
    Ok(())
}

/// Each selector is a conjunction. Repeated selectors form a union.
fn apply_filters(df: DataFrame, plans: &[VectorSelector]) -> Result<DataFrame, QuerierError> {
    if plans.is_empty() {
        return Ok(df);
    }
    let attr_ctx = super::logql::AttrContext {
        materialized: super::logs::materialized_columns_of(&df),
        map_attrs: common::attrs::expr::is_typed_layout(df.schema().as_arrow(), LOG_ATTRIBUTES),
        schema: Some(df.schema().inner().clone()),
    };
    let mut union = lit(false);
    for plan in plans {
        let conjunction = |group: &[Matcher]| {
            group
                .iter()
                .map(|m| matcher_expr(m, &attr_ctx))
                .reduce(Expr::and)
                .unwrap_or_else(|| lit(true))
        };
        let mut predicate = conjunction(&plan.matchers.matchers);
        if let Some(name) = &plan.name {
            predicate = predicate.and(col("metric_name").eq(lit(name.clone())));
        }
        if let Some(alternatives) = plan
            .matchers
            .or_matchers
            .iter()
            .map(|group| conjunction(group))
            .reduce(Expr::or)
        {
            predicate = predicate.and(alternatives);
        }
        union = union.or(predicate);
    }
    df.filter(union).map_err(QuerierError::QueryFailed)
}

/// Resolve the label before matching. An absent label is the empty string
/// only when neither the point nor the resource supplies a value.
fn matcher_expr(m: &Matcher, ctx: &super::logql::AttrContext) -> Expr {
    let attr = |container: &str| {
        if ctx.map_attrs {
            common::attrs::expr::compat_attr_expr(ctx.schema.as_deref(), container, &m.name)
        } else {
            super::ir_planner::json_field_expr(col(container), &m.name)
        }
    };
    let value = match column_for_label(&m.name).or_else(|| ctx.materialized.column_for(&m.name)) {
        Some(column) => coalesce(vec![col(column), lit("")]),
        None => coalesce(vec![
            attr(LOG_ATTRIBUTES),
            attr(RESOURCE_ATTRIBUTES),
            lit(""),
        ]),
    };
    // The parser supplies the whole-string anchors. As on the query path,
    // a dot also matches a newline.
    match &m.op {
        MatchOp::Equal => value.eq(lit(m.value.clone())),
        MatchOp::NotEqual => value.not_eq(lit(m.value.clone())),
        MatchOp::Re(re) => regexp_like(value, lit(re.as_str()), Some(lit("s"))),
        MatchOp::NotRe(re) => not(regexp_like(value, lit(re.as_str()), Some(lit("s")))),
    }
}

/// Well-known PromQL labels mapped to dedicated columns.
fn column_for_label(label: &str) -> Option<&'static str> {
    match label {
        "__name__" => Some("metric_name"),
        "job" | "service" | "service_name" => Some("service_name"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Float64Array, StringArray, TimestampNanosecondArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion::catalog::memory::MemTable;
    use datafusion::catalog::{
        CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider, SchemaProvider,
    };

    fn selector(q: &str) -> VectorSelector {
        parse_selector(q).unwrap()
    }

    #[test]
    fn selector_parses_name_and_label_matchers() {
        let s = selector(r#"reqs{code="200", env!~"dev.*"}"#);
        assert_eq!(s.name.as_deref(), Some("reqs"));
        assert_eq!(s.matchers.matchers.len(), 2);
        assert!(matches!(s.matchers.matchers[1].op, MatchOp::NotRe(_)));
    }

    #[test]
    fn selector_accepts_bare_dotted_names() {
        assert_eq!(
            selector("signaldb.wal.count"),
            selector(r#"{"signaldb.wal.count"}"#)
        );
    }

    #[test]
    fn selector_rejects_non_selectors() {
        for q in [
            "this is ((not promql",
            "sum(reqs)",
            "reqs[5m]",
            r#"{job=~".*"}"#,
        ] {
            assert!(
                matches!(parse_selector(q), Err(QuerierError::InvalidInput(_))),
                "{q}"
            );
        }
    }

    #[test]
    fn matcher_routes_materialized_label_to_column() {
        let m = Matcher::new(MatchOp::Equal, "namespace", "prod");
        // With the column → exact equality on `label_namespace`.
        let ctx = super::super::logql::AttrContext {
            materialized: common::schema::MaterializedLabels::from_names(["label_namespace"]),
            ..Default::default()
        };
        let rendered = format!("{:?}", matcher_expr(&m, &ctx));
        assert!(rendered.contains("label_namespace"), "{rendered}");
        assert!(!rendered.contains("attributes"), "{rendered}");
    }

    fn register(ctx: &SessionContext, table: Option<Arc<MemTable>>) {
        let schema_provider = Arc::new(MemorySchemaProvider::new());
        if let Some(table) = table {
            schema_provider
                .register_table("metrics".to_string(), table)
                .unwrap();
        }
        let catalog = Arc::new(MemoryCatalogProvider::new());
        catalog.register_schema("d", schema_provider).unwrap();
        ctx.register_catalog("t", catalog);
    }

    /// Three samples over `reqs`: two `api`, one `web`, with a `code`
    /// attribute and an empty `resource_attributes` container each.
    fn service_with_data() -> MetricMetadataService {
        let mut fields: Vec<Field> = vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                false,
            ),
            Field::new("service_name", DataType::Utf8, false),
            Field::new("metric_name", DataType::Utf8, false),
            Field::new("value", DataType::Float64, false),
        ];
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(TimestampNanosecondArray::from(vec![100, 200, 300])),
            Arc::new(StringArray::from(vec!["api", "api", "web"])),
            Arc::new(StringArray::from(vec!["reqs", "reqs", "reqs"])),
            Arc::new(Float64Array::from(vec![1.0, 3.0, 5.0])),
        ];
        let code = |v: &str| Some(serde_json::Map::from_iter([("code".into(), v.into())]));
        let attr_rows = [code("200"), code("500"), code("200")];
        let resource_rows = [
            Some(serde_json::Map::new()),
            Some(serde_json::Map::new()),
            Some(serde_json::Map::new()),
        ];
        for (name, rows) in [
            (LOG_ATTRIBUTES, &attr_rows),
            (RESOURCE_ATTRIBUTES, &resource_rows),
        ] {
            let (typed_fields, typed_arrays) =
                common::testing::typed_attribute_columns_from("metrics", "physical-v4", name, rows);
            fields.extend(typed_fields);
            columns.extend(typed_arrays);
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        let batch = common::testing::to_wide(&batch, "gauge");
        let ctx = SessionContext::new();
        register(
            &ctx,
            Some(Arc::new(
                MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap(),
            )),
        );
        MetricMetadataService::new(ctx)
    }

    /// A `t.d` dataset registered in the catalog but holding no tables.
    fn service_without_metrics_tables() -> MetricMetadataService {
        let ctx = SessionContext::new();
        register(&ctx, None);
        MetricMetadataService::new(ctx)
    }

    #[tokio::test]
    async fn label_names_include_known_and_attribute_keys() {
        let labels = service_with_data()
            .get_labels(&[], 0, 1000, "t", "d")
            .await
            .unwrap();
        assert!(labels.contains(&"__name__".to_string()));
        assert!(labels.contains(&"job".to_string()));
        assert!(labels.contains(&"code".to_string()));
    }

    #[tokio::test]
    async fn label_values_for_name_job_and_attribute() {
        let service = service_with_data();
        for (label, want) in [
            ("__name__", vec!["reqs"]),
            ("job", vec!["api", "web"]),
            ("code", vec!["200", "500"]),
        ] {
            assert_eq!(
                service
                    .get_label_values(label, &[], 0, 1000, "t", "d")
                    .await
                    .unwrap(),
                want,
                "{label}"
            );
        }
    }

    #[tokio::test]
    async fn series_returns_name_and_job_sets() {
        let series = service_with_data()
            .get_series(&["reqs".into()], 0, 1000, "t", "d")
            .await
            .unwrap();
        assert_eq!(series.len(), 2);
        assert!(
            series
                .iter()
                .all(|s| s.get("__name__") == Some(&"reqs".to_string()))
        );
        let jobs: BTreeSet<_> = series
            .iter()
            .filter_map(|s| s.get("job").cloned())
            .collect();
        assert_eq!(jobs, BTreeSet::from(["api".to_string(), "web".to_string()]));
    }

    #[tokio::test]
    async fn series_honours_label_matchers() {
        let series = service_with_data()
            .get_series(&[r#"reqs{job="web"}"#.into()], 0, 1000, "t", "d")
            .await
            .unwrap();
        assert_eq!(series.len(), 1);
        assert_eq!(series[0].get("job"), Some(&"web".to_string()));
    }

    #[tokio::test]
    async fn series_matchers_filter_as_prometheus_does() {
        let service = service_with_data();
        for (query, want) in [
            (r#"reqs{job=~"ap"}"#, 0),
            (r#"reqs{job!~"a"}"#, 2),
            (r#"{__name__=~"re"}"#, 0),
            (r#"{__name__=~"req.*"}"#, 2),
            (r#"{__name__!~"reqs", job="web"}"#, 0),
            (r#"{__name__!~"re", job="web"}"#, 1),
            (r#"reqs{job!="web"}"#, 1),
        ] {
            let series = service
                .get_series(&[query.into()], 0, 1000, "t", "d")
                .await
                .unwrap();
            assert_eq!(series.len(), want, "{query}");
        }
    }

    #[tokio::test]
    async fn absent_labels_match_as_empty_strings() {
        let service = service_with_data();
        for (query, want) in [
            (r#"reqs{env=""}"#, 2),
            (r#"reqs{env!=""}"#, 0),
            (r#"reqs{env=~".*"}"#, 2),
            (r#"reqs{env!~".*"}"#, 0),
            (r#"reqs{code=""}"#, 0),
            (r#"reqs{code=~"20"}"#, 0),
            (r#"reqs{code=~"2.."}"#, 2),
        ] {
            let series = service
                .get_series(&[query.into()], 0, 1000, "t", "d")
                .await
                .unwrap();
            assert_eq!(series.len(), want, "{query}");
        }
    }

    #[tokio::test]
    async fn selectors_intersect_all_name_constraints() {
        let service = service_with_data();
        for (query, want) in [
            (r#"{__name__="reqs",__name__!="reqs"}"#, 0),
            (r#"reqs{__name__="other"}"#, 0),
            (r#"reqs{__name__=~"req.*"}"#, 2),
            (r#"{job="api"}"#, 1),
            (r#"{job="api" or job="other"}"#, 1),
        ] {
            let series = service
                .get_series(&[query.into()], 0, 1000, "t", "d")
                .await
                .unwrap();
            assert_eq!(series.len(), want, "{query}");
        }
    }

    #[tokio::test]
    async fn label_metadata_accepts_nameless_selectors() {
        let service = service_with_data();
        let selectors = [r#"{code=~"5..",env=""}"#.into()];
        assert_eq!(
            service
                .get_label_values("job", &selectors, 0, 1000, "t", "d")
                .await
                .unwrap(),
            ["api"]
        );
        assert!(
            service
                .get_labels(&[r#"{job=~"ap"}"#.into()], 0, 1000, "t", "d")
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn wire_attributes_match_whole_values_across_both_scopes() {
        let batch = RecordBatch::try_from_iter([
            (
                LOG_ATTRIBUTES,
                Arc::new(StringArray::from(vec![r#"{"env":"prod"}"#, "{}", "{}"])) as ArrayRef,
            ),
            (
                RESOURCE_ATTRIBUTES,
                Arc::new(StringArray::from(vec!["{}", r#"{"env":"prod"}"#, "{}"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let df = SessionContext::new().read_batch(batch).unwrap();
        for (query, want) in [
            (r#"{env=~"pro"}"#, 0),
            (r#"{env=~"pr.*"}"#, 2),
            (r#"{env!=""}"#, 2),
        ] {
            let filtered = apply_filters(df.clone(), &[selector(query)]).unwrap();
            assert_eq!(filtered.count().await.unwrap(), want, "{query}");
        }
    }

    #[tokio::test]
    async fn metadata_filters_before_union_and_deduplication() {
        let service = service_with_data();
        let selectors = [
            r#"reqs{code="500"}"#.to_string(),
            r#"reqs{job="web"}"#.to_string(),
            r#"reqs{job="api"}"#.to_string(),
        ];
        assert_eq!(
            service
                .get_label_values("job", &selectors[..1], 0, 1000, "t", "d")
                .await
                .unwrap(),
            ["api"]
        );
        assert_eq!(
            service
                .get_label_values("job", &selectors[..2], 0, 1000, "t", "d")
                .await
                .unwrap(),
            ["api", "web"]
        );
        assert_eq!(
            service
                .get_series(&selectors, 0, 1000, "t", "d")
                .await
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            service
                .get_series(&selectors, 150, 250, "t", "d")
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(
            service
                .get_labels(&["absent".into()], 0, 1000, "t", "d")
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            service
                .get_labels(&selectors[..1], 0, 1000, "t", "d")
                .await
                .unwrap()
                .contains(&"code".to_string())
        );
    }

    #[tokio::test]
    async fn reads_on_absent_tables_are_empty() {
        let service = service_without_metrics_tables();
        assert!(
            service
                .get_labels(&[], 0, i64::MAX, "t", "d")
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            service
                .get_label_values("__name__", &[], 0, i64::MAX, "t", "d")
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            service
                .get_series(&["up".into()], 0, i64::MAX, "t", "d")
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn absence_does_not_swallow_real_errors() {
        let service = service_without_metrics_tables();
        assert!(
            service
                .get_labels(&[], 0, i64::MAX, "nosuchtenant", "d")
                .await
                .is_err(),
            "unknown tenant must not read as empty"
        );
        assert!(matches!(
            service
                .get_series(&["this is ((not promql".into()], 0, 10, "t", "d")
                .await,
            Err(QuerierError::InvalidInput(_))
        ));
        assert!(matches!(
            service.get_label_values("", &[], 0, 10, "t", "d").await,
            Err(QuerierError::InvalidInput(_))
        ));
    }
}

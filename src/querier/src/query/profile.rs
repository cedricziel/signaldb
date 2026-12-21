//! # Profile Query Service
//!
//! DataFusion-backed queries against the tenant-scoped `profiles` Iceberg
//! table: single-profile lookup, time-range search, and the discovery
//! queries (profile types, label names/values) that back the Pyroscope API.
//!
//! Lookup and search return storage-format RecordBatches so the Flight
//! layer can stream them without re-encoding; discovery queries return
//! labels or profile types with sampling periods.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::sync::Arc;

use datafusion::{
    arrow::array::{Array, RecordBatch, StringArray},
    logical_expr::{col, lit},
    prelude::{DataFrame, SessionContext},
    scalar::ScalarValue,
};

use common::model::profile::{Profile, ProfileLink, Sample, Stacktrace, ValueType};
use common::profile::{DiffFlamegraph, ProfileRender, aggregate_profiles_to_diff_flamegraph};

use super::{
    error::QuerierError,
    table_lookup::{LABEL_SCAN_LIMIT, distinct_non_empty, optional_table, string_column},
};

/// Parameters for single-profile lookup.
#[derive(Debug)]
pub struct FindProfileByIdParams {
    /// Hex-encoded profile ID as stored in the profiles table.
    pub profile_id: String,
}

/// Search parameters carried in the `search_profiles` Flight ticket.
/// Unknown JSON fields in the ticket are ignored on deserialization.
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct ProfileSearchParams {
    /// Restrict to a service (`service.name` resource attribute).
    pub service_name: Option<String>,
    /// Restrict to a sample type (e.g. "cpu").
    pub sample_type: Option<String>,
    /// Search window start (unix seconds, inclusive).
    pub start: Option<i64>,
    /// Search window end (unix seconds, inclusive).
    pub end: Option<i64>,
    /// Maximum number of profiles to return.
    pub limit: Option<i32>,
}

/// Time-window parameters shared by the discovery queries
/// (profile types, label names, label values).
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct ProfileDiscoveryParams {
    /// Window start (unix seconds, inclusive).
    pub start: Option<i64>,
    /// Window end (unix seconds, inclusive).
    pub end: Option<i64>,
}

/// Parameters carried in the `profile_diff` Flight ticket: two profile
/// selections to compare.
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct ProfileDiffParams {
    pub baseline: ProfileSearchParams,
    pub comparison: ProfileSearchParams,
}

#[derive(Clone)]
pub struct ProfileService {
    session_context: Arc<SessionContext>,
    /// Upper bound for the client-supplied `limit` on search.
    max_search_limit: usize,
}

impl Debug for ProfileService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProfileService")
            .field("session_context", &"set")
            .field("max_search_limit", &self.max_search_limit)
            .finish()
    }
}

impl ProfileService {
    pub fn new(session_context: SessionContext) -> Self {
        Self {
            session_context: Arc::new(session_context),
            max_search_limit: common::config::QuerierConfig::default().max_search_limit,
        }
    }

    /// Override the clamp applied to client-supplied search limits.
    pub fn with_max_search_limit(mut self, max_search_limit: usize) -> Self {
        self.max_search_limit = max_search_limit;
        self
    }

    /// Resolve the dataset's `profiles` table, or `None` when it has none.
    ///
    /// A dataset that has never received profiles — or whose deployment
    /// disabled the signal — legitimately has no table. Callers turn `None`
    /// into an empty result; errors here mean the tenant or catalog is broken.
    async fn profiles_table(
        &self,
        tenant_slug: &str,
        dataset_slug: &str,
    ) -> Result<Option<DataFrame>, QuerierError> {
        optional_table(&self.session_context, tenant_slug, dataset_slug, "profiles").await
    }

    /// Apply inclusive unix-second window bounds on the `timestamp` column.
    fn apply_time_window(
        df: DataFrame,
        start: Option<i64>,
        end: Option<i64>,
    ) -> Result<DataFrame, QuerierError> {
        let mut df = df;
        if let Some(start) = start {
            let nanos = start.saturating_mul(1_000_000_000);
            df = df
                .filter(
                    col("timestamp")
                        .gt_eq(lit(ScalarValue::TimestampNanosecond(Some(nanos), None))),
                )
                .map_err(QuerierError::QueryFailed)?;
        }
        if let Some(end) = end {
            let nanos = end.saturating_mul(1_000_000_000);
            df = df
                .filter(
                    col("timestamp")
                        .lt_eq(lit(ScalarValue::TimestampNanosecond(Some(nanos), None))),
                )
                .map_err(QuerierError::QueryFailed)?;
        }
        Ok(df)
    }

    /// Find a profile by its hex ID. Returns storage-format batches;
    /// empty means not found.
    pub async fn find_by_id_with_tenant(
        &self,
        params: FindProfileByIdParams,
        tenant_slug: &str,
        dataset_slug: &str,
    ) -> Result<Vec<RecordBatch>, QuerierError> {
        if !is_hex_id(&params.profile_id) {
            return Err(QuerierError::InvalidInput(format!(
                "profile_id must be a hex string, got '{}'",
                params.profile_id
            )));
        }

        let Some(df) = self.profiles_table(tenant_slug, dataset_slug).await? else {
            return Ok(Vec::new());
        };
        let df = df
            .filter(col("profile_id").eq(lit(&params.profile_id)))
            .map_err(QuerierError::QueryFailed)?;

        let batches = df.collect().await.map_err(QuerierError::QueryFailed)?;
        Ok(batches.into_iter().filter(|b| b.num_rows() > 0).collect())
    }

    /// Search profiles in a time window, newest first. Returns
    /// storage-format batches without the bulky JSON payload columns.
    pub async fn search_with_tenant(
        &self,
        params: ProfileSearchParams,
        tenant_slug: &str,
        dataset_slug: &str,
    ) -> Result<Vec<RecordBatch>, QuerierError> {
        let Some(mut df) = self.profiles_table(tenant_slug, dataset_slug).await? else {
            return Ok(Vec::new());
        };

        if let Some(service_name) = &params.service_name {
            df = df
                .filter(col("service_name").eq(lit(service_name)))
                .map_err(QuerierError::QueryFailed)?;
        }
        if let Some(sample_type) = &params.sample_type {
            df = df
                .filter(col("sample_type").eq(lit(sample_type)))
                .map_err(QuerierError::QueryFailed)?;
        }
        df = Self::apply_time_window(df, params.start, params.end)?;

        let limit = params
            .limit
            .and_then(|l| usize::try_from(l).ok())
            .filter(|l| *l > 0)
            .unwrap_or(self.max_search_limit)
            .min(self.max_search_limit);

        let df = df
            .select_columns(&[
                "profile_id",
                "timestamp",
                "duration_nano",
                "sample_type",
                "sample_unit",
                "period",
                "service_name",
                "trace_id",
                "span_id",
            ])
            .map_err(QuerierError::QueryFailed)?
            .sort(vec![col("timestamp").sort(false, true)])
            .map_err(QuerierError::QueryFailed)?
            .limit(0, Some(limit))
            .map_err(QuerierError::QueryFailed)?;

        df.collect().await.map_err(QuerierError::QueryFailed)
    }

    /// Distinct profile types in the window, keyed by `sample_type:sample_unit` with their period pair.
    pub async fn profile_types_with_tenant(
        &self,
        params: ProfileDiscoveryParams,
        tenant_slug: &str,
        dataset_slug: &str,
    ) -> Result<BTreeMap<String, (String, String)>, QuerierError> {
        let Some(df) = self.profiles_table(tenant_slug, dataset_slug).await? else {
            return Ok(BTreeMap::new());
        };
        let df = Self::apply_time_window(df, params.start, params.end)?;
        let batches = df
            .select_columns(&["sample_type", "sample_unit", "period_type", "period_unit"])
            .map_err(QuerierError::QueryFailed)?
            .distinct()
            .map_err(QuerierError::QueryFailed)?
            .collect()
            .await
            .map_err(QuerierError::QueryFailed)?;

        let mut types = BTreeMap::<_, BTreeSet<_>>::new();
        for batch in &batches {
            let sample_types = string_column(batch, "sample_type")?;
            let sample_units = string_column(batch, "sample_unit")?;
            let period_types = string_column(batch, "period_type")?;
            let period_units = string_column(batch, "period_unit")?;
            for i in 0..batch.num_rows() {
                if sample_types.is_null(i) {
                    continue;
                }
                let sample_type = sample_types.value(i);
                if sample_type.is_empty() {
                    continue;
                }
                let value = |column: &StringArray| {
                    if column.is_null(i) {
                        String::new()
                    } else {
                        column.value(i).to_owned()
                    }
                };
                let unit = value(sample_units);
                let periods = types.entry(format!("{sample_type}:{unit}")).or_default();
                if !period_types.is_null(i) && !period_types.value(i).is_empty() {
                    periods.insert((value(period_types), value(period_units)));
                }
            }
        }
        // Keep one entry per canonical ID. A mixed period has no single value to report.
        Ok(types
            .into_iter()
            .map(|(id, mut periods)| {
                let period = if periods.len() == 1 {
                    periods.pop_first().unwrap_or_default()
                } else {
                    Default::default()
                };
                (id, period)
            })
            .collect())
    }

    /// Label names available in the window: `service_name` plus every key
    /// observed in the profile attribute documents.
    pub async fn label_names_with_tenant(
        &self,
        params: ProfileDiscoveryParams,
        tenant_slug: &str,
        dataset_slug: &str,
    ) -> Result<Vec<String>, QuerierError> {
        let Some(df) = self.profiles_table(tenant_slug, dataset_slug).await? else {
            return Ok(Vec::new());
        };
        let df = Self::apply_time_window(df, params.start, params.end)?;
        let df = common::attrs::expr::select_attr_columns(df, &["profile_attributes"])
            .map_err(QuerierError::QueryFailed)?;
        // Arrow's row format cannot sort Map columns; skip the dedup there.
        let df = if df.schema().fields().iter().any(|f| {
            matches!(
                f.data_type(),
                datafusion::arrow::datatypes::DataType::Map(_, _)
            )
        }) {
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

        let mut names: BTreeSet<String> = BTreeSet::new();
        names.insert("service_name".to_string());
        for batch in &batches {
            for doc in super::logs::attr_documents(batch, "profile_attributes")?
                .into_iter()
                .flatten()
            {
                names.extend(doc.into_keys());
            }
        }
        Ok(names.into_iter().collect())
    }

    /// Values for a label in the window. `service_name` reads the dedicated
    /// column; other labels come from the profile attribute documents.
    pub async fn label_values_with_tenant(
        &self,
        label_name: &str,
        params: ProfileDiscoveryParams,
        tenant_slug: &str,
        dataset_slug: &str,
    ) -> Result<Vec<String>, QuerierError> {
        if label_name.is_empty() {
            return Err(QuerierError::InvalidInput(
                "label name must not be empty".to_string(),
            ));
        }

        let Some(df) = self.profiles_table(tenant_slug, dataset_slug).await? else {
            return Ok(Vec::new());
        };
        let df = Self::apply_time_window(df, params.start, params.end)?;

        if label_name == "service_name" {
            let batches = df
                .select_columns(&["service_name"])
                .map_err(QuerierError::QueryFailed)?
                .distinct()
                .map_err(QuerierError::QueryFailed)?
                .collect()
                .await
                .map_err(QuerierError::QueryFailed)?;
            return distinct_non_empty(&batches, "service_name");
        }

        let df = common::attrs::expr::select_attr_columns(df, &["profile_attributes"])
            .map_err(QuerierError::QueryFailed)?;
        // Arrow's row format cannot sort Map columns; skip the dedup there.
        let df = if df.schema().fields().iter().any(|f| {
            matches!(
                f.data_type(),
                datafusion::arrow::datatypes::DataType::Map(_, _)
            )
        }) {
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
            for mut doc in super::logs::attr_documents(batch, "profile_attributes")?
                .into_iter()
                .flatten()
            {
                if let Some(value) = doc.remove(label_name) {
                    values.insert(value);
                }
            }
        }
        Ok(values.into_iter().collect())
    }
}

impl ProfileService {
    /// Find profile summaries linked to a trace (and optionally a span).
    /// Returns the same summary columns as search, newest first.
    pub async fn find_by_trace_with_tenant(
        &self,
        trace_id: &str,
        span_id: Option<&str>,
        tenant_slug: &str,
        dataset_slug: &str,
    ) -> Result<Vec<RecordBatch>, QuerierError> {
        if !is_hex_id(trace_id) {
            return Err(QuerierError::InvalidInput(format!(
                "trace_id must be a hex string, got '{trace_id}'"
            )));
        }
        if let Some(span_id) = span_id
            && !is_hex_id(span_id)
        {
            return Err(QuerierError::InvalidInput(format!(
                "span_id must be a hex string, got '{span_id}'"
            )));
        }

        let Some(df) = self.profiles_table(tenant_slug, dataset_slug).await? else {
            return Ok(Vec::new());
        };
        let mut df = df
            .filter(col("trace_id").eq(lit(trace_id)))
            .map_err(QuerierError::QueryFailed)?;
        if let Some(span_id) = span_id {
            df = df
                .filter(col("span_id").eq(lit(span_id)))
                .map_err(QuerierError::QueryFailed)?;
        }

        let df = df
            .select_columns(&[
                "profile_id",
                "timestamp",
                "duration_nano",
                "sample_type",
                "sample_unit",
                "period",
                "service_name",
                "trace_id",
                "span_id",
            ])
            .map_err(QuerierError::QueryFailed)?
            .sort(vec![col("timestamp").sort(false, true)])
            .map_err(QuerierError::QueryFailed)?
            .limit(0, Some(self.max_search_limit))
            .map_err(QuerierError::QueryFailed)?;

        df.collect().await.map_err(QuerierError::QueryFailed)
    }

    /// Fetch full profile rows matching the search selection and decode
    /// them into model profiles for aggregation.
    async fn fetch_models(
        &self,
        params: &ProfileSearchParams,
        tenant_slug: &str,
        dataset_slug: &str,
    ) -> Result<Vec<Profile>, QuerierError> {
        let Some(mut df) = self.profiles_table(tenant_slug, dataset_slug).await? else {
            return Ok(Vec::new());
        };
        if let Some(service_name) = &params.service_name {
            df = df
                .filter(col("service_name").eq(lit(service_name)))
                .map_err(QuerierError::QueryFailed)?;
        }
        if let Some(sample_type) = &params.sample_type {
            df = df
                .filter(col("sample_type").eq(lit(sample_type)))
                .map_err(QuerierError::QueryFailed)?;
        }
        df = Self::apply_time_window(df, params.start, params.end)?;

        let limit = params
            .limit
            .and_then(|l| usize::try_from(l).ok())
            .filter(|l| *l > 0)
            .unwrap_or(self.max_search_limit)
            .min(self.max_search_limit);
        let df = df
            .sort(vec![col("timestamp").sort(false, true)])
            .map_err(QuerierError::QueryFailed)?
            .limit(0, Some(limit))
            .map_err(QuerierError::QueryFailed)?;

        let batches = df.collect().await.map_err(QuerierError::QueryFailed)?;
        Ok(batches.iter().flat_map(batch_to_models).collect())
    }

    /// Aggregate the selected profiles into a flamegraph.
    pub async fn flamegraph_with_tenant(
        &self,
        params: ProfileSearchParams,
        tenant_slug: &str,
        dataset_slug: &str,
    ) -> Result<ProfileRender, QuerierError> {
        let profiles = self
            .fetch_models(&params, tenant_slug, dataset_slug)
            .await?;
        Ok(ProfileRender::from_profiles(&profiles))
    }

    /// Compare two profile selections as a differential flamegraph.
    pub async fn diff_with_tenant(
        &self,
        params: ProfileDiffParams,
        tenant_slug: &str,
        dataset_slug: &str,
    ) -> Result<DiffFlamegraph, QuerierError> {
        let baseline = self
            .fetch_models(&params.baseline, tenant_slug, dataset_slug)
            .await?;
        let comparison = self
            .fetch_models(&params.comparison, tenant_slug, dataset_slug)
            .await?;
        Ok(aggregate_profiles_to_diff_flamegraph(
            &baseline,
            &comparison,
        ))
    }
}

/// Read an attribute container column's per-row documents as
/// [`serde_json::Value`] objects; see [`common::attrs::json_documents`] for
/// the storage-form detection.
fn attribute_json_rows(batch: &RecordBatch, name: &str) -> Vec<Option<serde_json::Value>> {
    common::attrs::json_documents(batch, name)
        .into_iter()
        .map(|row| row.map(serde_json::Value::Object))
        .collect()
}

/// Decode storage-format profile rows into model profiles. Rows with
/// unparseable payload columns are skipped with a warning rather than
/// failing the whole aggregation.
///
/// `pub(crate)`: also used by the Query IR planner's `flamegraph` envelope
/// (`ir_planner.rs`), which reuses this decoder instead of duplicating it.
pub(crate) fn batch_to_models(batch: &RecordBatch) -> Vec<Profile> {
    use datafusion::arrow::array::{Int64Array, TimestampNanosecondArray};

    let Some(profile_ids) = batch
        .column_by_name("profile_id")
        .and_then(|c| c.as_any().downcast_ref::<StringArray>())
    else {
        return Vec::new();
    };
    let timestamps = batch
        .column_by_name("timestamp")
        .and_then(|c| c.as_any().downcast_ref::<TimestampNanosecondArray>());
    let durations = batch
        .column_by_name("duration_nano")
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>());
    let get_string = |name: &str| {
        batch
            .column_by_name(name)
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
    };
    let sample_types = get_string("sample_type");
    let sample_units = get_string("sample_unit");
    let period_types = get_string("period_type");
    let period_units = get_string("period_unit");
    let periods = batch
        .column_by_name("period")
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>());
    let service_names = get_string("service_name");
    let stacktraces_col = get_string("stacktraces_json");
    let samples_col = get_string("samples_json");
    let trace_ids = get_string("trace_id");
    let span_ids = get_string("span_id");
    let mut profile_attrs = attribute_json_rows(batch, "profile_attributes");
    let mut resource_attrs = attribute_json_rows(batch, "resource_attributes");
    let mut scope_attrs = attribute_json_rows(batch, "scope_attributes");

    let opt_str = |col: Option<&StringArray>, i: usize| -> Option<String> {
        col.and_then(|c| {
            if c.is_null(i) || c.value(i).is_empty() {
                None
            } else {
                Some(c.value(i).to_string())
            }
        })
    };

    let mut profiles = Vec::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        let stacktraces: Vec<Stacktrace> =
            match opt_str(stacktraces_col, i).map(|s| serde_json::from_str(&s)) {
                Some(Ok(stacktraces)) => stacktraces,
                Some(Err(e)) => {
                    tracing::warn!("Skipping profile row with invalid stacktraces_json: {e}");
                    continue;
                }
                None => Vec::new(),
            };
        let samples: Vec<Sample> = match opt_str(samples_col, i).map(|s| serde_json::from_str(&s)) {
            Some(Ok(samples)) => samples,
            Some(Err(e)) => {
                tracing::warn!("Skipping profile row with invalid samples_json: {e}");
                continue;
            }
            None => Vec::new(),
        };

        let mut profile_id = [0u8; 16];
        if !profile_ids.is_null(i)
            && let Ok(bytes) = hex::decode(profile_ids.value(i))
            && bytes.len() == 16
        {
            profile_id.copy_from_slice(&bytes);
        }

        let mut links = Vec::new();
        if let (Some(trace_hex), Some(span_hex)) = (opt_str(trace_ids, i), opt_str(span_ids, i))
            && let (Ok(trace_bytes), Ok(span_bytes)) =
                (hex::decode(&trace_hex), hex::decode(&span_hex))
            && trace_bytes.len() == 16
            && span_bytes.len() == 8
        {
            let mut trace_id = [0u8; 16];
            trace_id.copy_from_slice(&trace_bytes);
            let mut span_id = [0u8; 8];
            span_id.copy_from_slice(&span_bytes);
            links.push(ProfileLink { trace_id, span_id });
        }

        profiles.push(Profile {
            profile_id,
            time_unix_nano: timestamps
                .map(|t| if t.is_null(i) { 0 } else { t.value(i) as u64 })
                .unwrap_or(0),
            duration_nano: durations
                .map(|d| if d.is_null(i) { 0 } else { d.value(i) as u64 })
                .unwrap_or(0),
            sample_type: ValueType {
                type_: opt_str(sample_types, i).unwrap_or_default(),
                unit: opt_str(sample_units, i).unwrap_or_default(),
            },
            period_type: opt_str(period_types, i).map(|type_| ValueType {
                type_,
                unit: opt_str(period_units, i).unwrap_or_default(),
            }),
            period: periods
                .map(|p| if p.is_null(i) { 0 } else { p.value(i) })
                .unwrap_or(0),
            service_name: opt_str(service_names, i).unwrap_or_default(),
            stacktraces,
            samples,
            links,
            resource_attributes: resource_attrs.get_mut(i).and_then(std::mem::take),
            scope_attributes: scope_attrs.get_mut(i).and_then(std::mem::take),
            attributes: profile_attrs.get_mut(i).and_then(std::mem::take),
            dropped_attributes_count: 0,
        });
    }
    profiles
}

/// Whether `s` is a non-empty lowercase-or-uppercase hex string, as required
/// for profile/trace/span IDs.
fn is_hex_id(s: &str) -> bool {
    !s.is_empty() && s.chars().all(|c| c.is_ascii_hexdigit())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn search_params_deserialize_ignores_unknown_fields() {
        let params: ProfileSearchParams = serde_json::from_str(
            r#"{"service_name":"checkout","start":100,"end":200,"limit":10,"unknown":"x"}"#,
        )
        .expect("deserialize");
        assert_eq!(params.service_name.as_deref(), Some("checkout"));
        assert_eq!(params.start, Some(100));
        assert_eq!(params.limit, Some(10));
    }

    #[tokio::test]
    async fn find_by_id_rejects_non_hex_profile_id() {
        let service = ProfileService::new(SessionContext::new());
        let result = service
            .find_by_id_with_tenant(
                FindProfileByIdParams {
                    profile_id: "not-hex!".to_string(),
                },
                "acme",
                "prod",
            )
            .await;
        assert!(matches!(result, Err(QuerierError::InvalidInput(_))));
    }

    /// Register a profiles MemTable at acme.prod.profiles and exercise the
    /// full query surface against it.
    async fn context_with_profiles() -> SessionContext {
        use datafusion::arrow::array::{
            ArrayRef, Date32Array, Int32Array, Int64Array, StringArray, TimestampNanosecondArray,
        };
        use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
        use datafusion::catalog::{
            CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider, SchemaProvider,
        };
        use datafusion::datasource::MemTable;

        let mut fields = vec![
            Field::new("profile_id", DataType::Utf8, false),
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                false,
            ),
            Field::new("duration_nano", DataType::Int64, false),
            Field::new("sample_type", DataType::Utf8, false),
            Field::new("sample_unit", DataType::Utf8, false),
            Field::new("period_type", DataType::Utf8, true),
            Field::new("period_unit", DataType::Utf8, true),
            Field::new("period", DataType::Int64, true),
            Field::new("service_name", DataType::Utf8, false),
            Field::new("stacktraces_json", DataType::Utf8, false),
            Field::new("samples_json", DataType::Utf8, false),
            Field::new("trace_id", DataType::Utf8, true),
            Field::new("span_id", DataType::Utf8, true),
            Field::new("date_day", DataType::Date32, false),
            Field::new("hour", DataType::Int32, false),
        ];

        let base_nanos: i64 = 1_700_000_000_000_000_000;
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec!["aa".repeat(16), "bb".repeat(16)])),
            Arc::new(TimestampNanosecondArray::from(vec![
                base_nanos,
                base_nanos + 60_000_000_000,
            ])),
            Arc::new(Int64Array::from(vec![10_000_000_000, 10_000_000_000])),
            Arc::new(StringArray::from(vec!["cpu", "alloc_space"])),
            Arc::new(StringArray::from(vec!["nanoseconds", "bytes"])),
            Arc::new(StringArray::from(vec![Some("wall"), None])),
            Arc::new(StringArray::from(vec![Some("seconds"), None])),
            Arc::new(Int64Array::from(vec![None::<i64>, None])),
            Arc::new(StringArray::from(vec!["checkout", "billing"])),
            Arc::new(StringArray::from(vec![
                r#"[{"frames":[{"function_name":"work"},{"function_name":"main"}]}]"#,
                r#"[{"frames":[{"function_name":"alloc"},{"function_name":"main"}]}]"#,
            ])),
            Arc::new(StringArray::from(vec![
                r#"[{"stacktrace_index":0,"values":[100]}]"#,
                r#"[{"stacktrace_index":0,"values":[40]}]"#,
            ])),
            Arc::new(StringArray::from(vec![Some("11".repeat(16)), None])),
            Arc::new(StringArray::from(vec![Some("22".repeat(8)), None])),
            Arc::new(Date32Array::from(vec![19676, 19676])),
            Arc::new(Int32Array::from(vec![8, 8])),
        ];

        let resource_rows = [
            Some(serde_json::Map::from_iter([(
                "telemetry.sdk.language".into(),
                serde_json::json!("rust"),
            )])),
            Some(serde_json::Map::new()),
        ];
        let scope_rows = [Some(serde_json::Map::new()), Some(serde_json::Map::new())];
        let profile_rows = [
            Some(serde_json::Map::from_iter([(
                "host".to_string(),
                serde_json::json!("web-1"),
            )])),
            Some(serde_json::Map::from_iter([
                ("host".to_string(), serde_json::json!("web-2")),
                ("region".to_string(), serde_json::json!("eu")),
            ])),
        ];
        for (name, rows) in [
            ("resource_attributes", &resource_rows),
            ("scope_attributes", &scope_rows),
            ("profile_attributes", &profile_rows),
        ] {
            let (typed_fields, typed_arrays) = common::testing::typed_attribute_columns_from(
                "profiles",
                "physical-v3",
                name,
                rows,
            );
            fields.extend(typed_fields);
            columns.extend(typed_arrays);
        }

        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(schema.clone(), columns).expect("valid batch");

        let ctx = SessionContext::new();
        let catalog = Arc::new(MemoryCatalogProvider::new());
        let schema_provider = Arc::new(MemorySchemaProvider::new());
        schema_provider
            .register_table(
                "profiles".to_string(),
                Arc::new(MemTable::try_new(schema, vec![vec![batch]]).expect("memtable")),
            )
            .expect("register table");
        catalog
            .register_schema("prod", schema_provider)
            .expect("register schema");
        ctx.register_catalog("acme", catalog);
        ctx
    }

    #[tokio::test]
    async fn queries_profiles_from_registered_table() {
        let service = ProfileService::new(context_with_profiles().await);

        // find_by_id returns exactly the requested profile
        let batches = service
            .find_by_id_with_tenant(
                FindProfileByIdParams {
                    profile_id: "aa".repeat(16),
                },
                "acme",
                "prod",
            )
            .await
            .expect("find");
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);

        // search filters by service and returns summaries
        let batches = service
            .search_with_tenant(
                ProfileSearchParams {
                    service_name: Some("billing".to_string()),
                    ..ProfileSearchParams::default()
                },
                "acme",
                "prod",
            )
            .await
            .expect("search");
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);

        // profile types are distinct type:unit pairs
        let types = service
            .profile_types_with_tenant(ProfileDiscoveryParams::default(), "acme", "prod")
            .await
            .expect("types");
        assert_eq!(types.len(), 2);
        assert_eq!(types["cpu:nanoseconds"], ("wall".into(), "seconds".into()));
        assert_eq!(types["alloc_space:bytes"], Default::default());

        // label names merge service_name with attribute keys
        let names = service
            .label_names_with_tenant(ProfileDiscoveryParams::default(), "acme", "prod")
            .await
            .expect("names");
        assert_eq!(
            names,
            vec![
                "host".to_string(),
                "region".to_string(),
                "service_name".to_string()
            ]
        );

        // label values for a JSON attribute label
        let values = service
            .label_values_with_tenant("host", ProfileDiscoveryParams::default(), "acme", "prod")
            .await
            .expect("values");
        assert_eq!(values, vec!["web-1".to_string(), "web-2".to_string()]);

        // time window filtering excludes the second profile
        let batches = service
            .search_with_tenant(
                ProfileSearchParams {
                    start: Some(1_699_999_999),
                    end: Some(1_700_000_030),
                    ..ProfileSearchParams::default()
                },
                "acme",
                "prod",
            )
            .await
            .expect("windowed search");
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    }

    /// [`context_with_profiles`], with `profile_attributes` rewritten onto
    /// the typed attribute layout.
    async fn context_with_typed_profiles() -> SessionContext {
        use datafusion::catalog::{
            CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider, SchemaProvider,
        };
        use datafusion::datasource::MemTable;

        let ctx = context_with_profiles().await;
        let batch = ctx
            .table("acme.prod.profiles")
            .await
            .expect("scan the registered table")
            .collect()
            .await
            .expect("collect")
            .into_iter()
            .next()
            .expect("one batch");
        let typed_batch = common::testing::to_typed_layout(
            "profiles",
            "physical-v3",
            &batch,
            &["profile_attributes"],
        );

        let new_ctx = SessionContext::new();
        let catalog = Arc::new(MemoryCatalogProvider::new());
        let schema_provider = Arc::new(MemorySchemaProvider::new());
        schema_provider
            .register_table(
                "profiles".to_string(),
                Arc::new(
                    MemTable::try_new(typed_batch.schema(), vec![vec![typed_batch]])
                        .expect("memtable"),
                ),
            )
            .expect("register table");
        catalog
            .register_schema("prod", schema_provider)
            .expect("register schema");
        new_ctx.register_catalog("acme", catalog);
        new_ctx
    }

    #[tokio::test]
    async fn label_discovery_reads_typed_attribute_layout() {
        let service = ProfileService::new(context_with_typed_profiles().await);

        let names = service
            .label_names_with_tenant(ProfileDiscoveryParams::default(), "acme", "prod")
            .await
            .expect("names");
        assert_eq!(
            names,
            vec![
                "host".to_string(),
                "region".to_string(),
                "service_name".to_string()
            ]
        );

        let values = service
            .label_values_with_tenant("host", ProfileDiscoveryParams::default(), "acme", "prod")
            .await
            .expect("values");
        assert_eq!(values, vec!["web-1".to_string(), "web-2".to_string()]);
    }

    #[tokio::test]
    async fn aggregates_flamegraph_and_diff_from_registered_table() {
        let service = ProfileService::new(context_with_profiles().await);

        let flamegraph = service
            .flamegraph_with_tenant(
                ProfileSearchParams {
                    service_name: Some("checkout".to_string()),
                    ..ProfileSearchParams::default()
                },
                "acme",
                "prod",
            )
            .await
            .expect("flamegraph");
        assert_eq!(flamegraph.spy_name.as_deref(), Some("rust"));
        assert_eq!(flamegraph.totals, vec![(1_700_000_000, 100)]);
        assert_eq!(flamegraph.graph.total, 100);
        assert!(flamegraph.graph.names.iter().any(|n| n == "work"));

        let diff = service
            .diff_with_tenant(
                ProfileDiffParams {
                    baseline: ProfileSearchParams {
                        service_name: Some("checkout".to_string()),
                        ..ProfileSearchParams::default()
                    },
                    comparison: ProfileSearchParams {
                        service_name: Some("billing".to_string()),
                        ..ProfileSearchParams::default()
                    },
                },
                "acme",
                "prod",
            )
            .await
            .expect("diff");
        assert_eq!(diff.left_ticks, 100);
        assert_eq!(diff.right_ticks, 40);
        assert!(diff.names.iter().any(|n| n == "alloc"));
    }

    #[tokio::test]
    async fn label_values_rejects_empty_label() {
        let service = ProfileService::new(SessionContext::new());
        let result = service
            .label_values_with_tenant("", ProfileDiscoveryParams::default(), "acme", "prod")
            .await;
        assert!(matches!(result, Err(QuerierError::InvalidInput(_))));
    }

    // ---- Absent `profiles` table reads as empty (issue #972) ----

    /// An `acme.prod` dataset registered in the catalog but holding no tables.
    fn service_without_profiles_table() -> ProfileService {
        use datafusion::catalog::CatalogProvider;
        use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};

        let ctx = SessionContext::new();
        let catalog = Arc::new(MemoryCatalogProvider::new());
        catalog
            .register_schema("prod", Arc::new(MemorySchemaProvider::new()))
            .unwrap();
        ctx.register_catalog("acme", catalog);
        ProfileService::new(ctx)
    }

    #[tokio::test]
    async fn profile_reads_on_absent_table_are_empty() {
        let service = service_without_profiles_table();

        assert!(
            service
                .find_by_id_with_tenant(
                    FindProfileByIdParams {
                        profile_id: "abcd".to_string(),
                    },
                    "acme",
                    "prod",
                )
                .await
                .expect("find_by_id")
                .is_empty()
        );
        assert!(
            service
                .search_with_tenant(ProfileSearchParams::default(), "acme", "prod")
                .await
                .expect("search")
                .is_empty()
        );
        assert!(
            service
                .profile_types_with_tenant(ProfileDiscoveryParams::default(), "acme", "prod")
                .await
                .expect("profile_types")
                .is_empty()
        );
        assert!(
            service
                .label_names_with_tenant(ProfileDiscoveryParams::default(), "acme", "prod")
                .await
                .expect("label_names")
                .is_empty()
        );
        assert!(
            service
                .label_values_with_tenant(
                    "service_name",
                    ProfileDiscoveryParams::default(),
                    "acme",
                    "prod",
                )
                .await
                .expect("label_values")
                .is_empty()
        );
        assert!(
            service
                .find_by_trace_with_tenant("abcd", None, "acme", "prod")
                .await
                .expect("find_by_trace")
                .is_empty()
        );
        assert_eq!(
            service
                .flamegraph_with_tenant(ProfileSearchParams::default(), "acme", "prod")
                .await
                .expect("flamegraph")
                .graph
                .total,
            0,
        );
    }

    #[tokio::test]
    async fn unknown_tenant_still_errors_on_profiles() {
        let service = service_without_profiles_table();
        assert!(
            service
                .profile_types_with_tenant(ProfileDiscoveryParams::default(), "nosuch", "prod")
                .await
                .is_err(),
            "unknown tenant must not read as empty"
        );
    }

    #[tokio::test]
    async fn malformed_profile_id_still_errors_when_table_is_absent() {
        let service = service_without_profiles_table();
        assert!(matches!(
            service
                .find_by_id_with_tenant(
                    FindProfileByIdParams {
                        profile_id: "not-hex".to_string(),
                    },
                    "acme",
                    "prod",
                )
                .await,
            Err(QuerierError::InvalidInput(_))
        ));
    }
}

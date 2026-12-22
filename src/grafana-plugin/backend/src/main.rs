mod conversion;
mod flight_client;

use arrow::array::Array;
use flight_client::{AuthContext, SignalDBFlightClient};
use grafana_plugin_sdk::{backend, data, prelude::*};
use serde::Deserialize;
use std::sync::Arc;
use thiserror::Error;

/// Default Flight service URL
const DEFAULT_FLIGHT_URL: &str = "http://localhost:50053";
/// Default query timeout in seconds
const DEFAULT_TIMEOUT_SECS: u32 = 30;

/// Configuration from frontend datasource settings (JSON data).
#[derive(Debug, Deserialize, Default, Clone)]
#[serde(rename_all = "camelCase")]
pub struct DataSourceConfig {
    /// Router URL for Flight service (e.g., "http://localhost:50053")
    pub router_url: Option<String>,
    /// Query timeout in seconds
    pub timeout: Option<u32>,
    /// Tenant ID for multi-tenancy
    pub tenant_id: Option<String>,
    /// Dataset ID for data isolation
    pub dataset_id: Option<String>,
}

/// Secure JSON data (decrypted by Grafana before passing to plugin).
#[derive(Debug, Deserialize, Default, Clone)]
#[serde(rename_all = "camelCase")]
pub struct SignalDBSecureJsonData {
    /// API key for authentication
    pub api_key: Option<String>,
}

/// SignalDB datasource plugin for Grafana
#[derive(Clone, Debug, Default, GrafanaPlugin)]
#[grafana_plugin(
    plugin_type = "datasource",
    json_data = DataSourceConfig,
    secure_json_data = SignalDBSecureJsonData
)]
pub struct SignalDBDataSource {
    /// Router URL (e.g., "http://localhost:3001" for HTTP or "http://localhost:50053" for Flight)
    router_url: Arc<str>,
    /// Query timeout in seconds
    timeout_secs: u32,
}

/// Query error type
#[derive(Debug, Error)]
#[error("Error querying SignalDB for query {}", .ref_id)]
pub struct QueryError {
    ref_id: String,
    #[source]
    source: anyhow::Error,
}

impl backend::DataQueryError for QueryError {
    fn ref_id(self) -> String {
        self.ref_id
    }
}

/// Query definition matching frontend types
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignalDBQuery {
    signal_type: String,
    query_text: String,
    limit: Option<u32>,
}

/// Append a `limit` query-string parameter to a ticket, using `?` if the
/// ticket carries no query string yet and `&` otherwise.
fn append_limit_param(ticket: String, limit: Option<u32>) -> String {
    match limit {
        Some(limit) => {
            let separator = if ticket.contains('?') { '&' } else { '?' };
            format!("{ticket}{separator}limit={limit}")
        }
        None => ticket,
    }
}

impl SignalDBDataSource {
    pub fn new() -> Self {
        let router_url = std::env::var("SIGNALDB_ROUTER_URL").ok();
        let timeout_secs = std::env::var("SIGNALDB_TIMEOUT_SECS")
            .ok()
            .and_then(|v| v.parse().ok());

        Self::with_config(DataSourceConfig {
            router_url,
            timeout: timeout_secs,
            ..Default::default()
        })
    }

    /// Create a new instance with configuration from frontend settings.
    pub fn with_config(config: DataSourceConfig) -> Self {
        let router_url = config
            .router_url
            .unwrap_or_else(|| DEFAULT_FLIGHT_URL.to_string());

        let timeout_secs = config.timeout.unwrap_or(DEFAULT_TIMEOUT_SECS);

        tracing::info!(
            "SignalDB DataSource initialized with router: {router_url}, timeout: {timeout_secs}s"
        );

        Self {
            router_url: Arc::from(router_url.as_str()),
            timeout_secs,
        }
    }

    /// Create a new Flight client connection.
    ///
    /// Each call creates a fresh connection. Connection pooling can be added
    /// in the future if needed for performance.
    async fn create_flight_client(&self) -> anyhow::Result<SignalDBFlightClient> {
        tracing::debug!("Creating Flight client connection to {}", self.router_url);
        Ok(SignalDBFlightClient::connect(&self.router_url, self.timeout_secs).await?)
    }
}

/// Resolve which datasource instance should be used to serve a single
/// `query_data` request.
///
/// Each Grafana datasource instance carries its own provisioned settings
/// (`router_url`, `timeout`, tenant/dataset). Those settings must
/// win over the process-global datasource built once at plugin startup from
/// `SIGNALDB_ROUTER_URL`/`SIGNALDB_TIMEOUT_SECS` env vars — otherwise every
/// request silently dials the env-configured (or default `localhost`) router
/// regardless of what's provisioned in Grafana.
///
/// Falls back to `base` when no per-instance settings are available (e.g.
/// some SDK test/health-check paths may not set `instance_settings`).
fn datasource_for_request(
    base: &SignalDBDataSource,
    settings: Option<&DataSourceConfig>,
) -> SignalDBDataSource {
    match settings {
        Some(config) => SignalDBDataSource::with_config(config.clone()),
        None => base.clone(),
    }
}

#[async_trait::async_trait]
impl backend::DataService for SignalDBDataSource {
    type Query = SignalDBQuery;
    type QueryError = QueryError;
    type Stream = backend::BoxDataResponseStream<Self::QueryError>;

    async fn query_data(
        &self,
        request: backend::QueryDataRequest<Self::Query, Self>,
    ) -> Self::Stream {
        tracing::debug!(
            "Received query_data request with {} queries",
            request.queries.len()
        );

        // Extract authentication context from plugin settings
        let auth = request
            .plugin_context
            .instance_settings
            .as_ref()
            .and_then(|settings| {
                let api_key = settings.decrypted_secure_json_data.api_key.clone();
                let tenant_id = settings.json_data.tenant_id.clone();
                let dataset_id = settings.json_data.dataset_id.clone();

                // Only return auth context if we have at least some auth info
                if api_key.is_some() || tenant_id.is_some() || dataset_id.is_some() {
                    Some(AuthContext {
                        api_key,
                        tenant_id,
                        dataset_id,
                    })
                } else {
                    None
                }
            });

        let datasource = datasource_for_request(
            self,
            request
                .plugin_context
                .instance_settings
                .as_ref()
                .map(|settings| &settings.json_data),
        );

        Box::pin(
            request
                .queries
                .into_iter()
                .map(|query| {
                    let ds = datasource.clone();
                    let auth = auth.clone();
                    async move {
                        let ref_id = query.ref_id.clone();
                        match ds
                            .handle_query(&query.query, &query.time_range, auth.as_ref())
                            .await
                        {
                            Ok(frame) => match frame.check() {
                                Ok(validated_frame) => {
                                    Ok(backend::DataResponse::new(ref_id, vec![validated_frame]))
                                }
                                Err(check_err) => {
                                    tracing::error!(
                                        "Frame validation failed for ref_id {}: {:?}",
                                        ref_id,
                                        check_err
                                    );
                                    Err(QueryError {
                                        ref_id,
                                        source: check_err.into(),
                                    })
                                }
                            },
                            Err(e) => {
                                tracing::error!("Query failed for ref_id {}: {:?}", ref_id, e);
                                Err(QueryError { ref_id, source: e })
                            }
                        }
                    }
                })
                .collect::<futures::stream::FuturesOrdered<_>>(),
        )
    }
}

impl SignalDBDataSource {
    /// Handle a single query.
    async fn handle_query(
        &self,
        query: &SignalDBQuery,
        range: &backend::TimeRange,
        auth: Option<&AuthContext>,
    ) -> anyhow::Result<data::Frame> {
        tracing::debug!(
            "Processing {} query: {}",
            query.signal_type,
            query.query_text
        );

        match query.signal_type.as_str() {
            "traces" => self.query_traces(query, range, auth).await,
            "metrics" => self.query_metrics(query, auth).await,
            "logs" => self.query_logs(query, auth).await,
            "profiles" => self.query_profiles(query, auth).await,
            _ => Err(anyhow::anyhow!(
                "Unknown signal type '{}'. Supported types: traces, metrics, logs, profiles",
                query.signal_type
            )),
        }
    }

    /// Execute a Flight query for one signal type and convert the result to
    /// a time-indexed Grafana frame, falling back to `empty_frame` when the
    /// query returns no batches.
    async fn execute_signal_query(
        &self,
        ticket: String,
        frame_name: &str,
        timestamp_column: &str,
        auth: Option<&AuthContext>,
        empty_frame: impl FnOnce() -> data::Frame,
    ) -> anyhow::Result<data::Frame> {
        tracing::debug!("Executing Flight query with ticket: {ticket}");

        let mut client = self.create_flight_client().await?;
        let (batches, schema) = client.query_with_auth(&ticket, auth).await?;

        if batches.is_empty() {
            tracing::debug!("No {frame_name} data returned from Flight query");
            return Ok(empty_frame());
        }

        Ok(conversion::batches_to_frame_with_time(
            &batches,
            &schema,
            frame_name,
            timestamp_column,
            "time",
        )?)
    }

    /// Query traces via Flight.
    async fn query_traces(
        &self,
        query: &SignalDBQuery,
        range: &backend::TimeRange,
        auth: Option<&AuthContext>,
    ) -> anyhow::Result<data::Frame> {
        let (tenant, dataset) = match auth {
            Some(AuthContext {
                tenant_id: Some(tenant),
                dataset_id: Some(dataset),
                ..
            }) => (tenant.as_str(), dataset.as_str()),
            _ => anyhow::bail!("Trace queries require tenant and dataset on the datasource"),
        };
        let params = serde_json::json!({
            "q": query.query_text,
            "limit": query.limit,
            "start": range.from.timestamp(),
            "end": range.to.timestamp(),
        });
        let ticket = format!("search_traces:{tenant}:{dataset}:{params}");

        self.execute_signal_query(
            ticket,
            "traces",
            "start_time_unix_nano",
            auth,
            create_empty_traces_frame,
        )
        .await
    }

    /// Query metrics via Flight.
    async fn query_metrics(
        &self,
        query: &SignalDBQuery,
        auth: Option<&AuthContext>,
    ) -> anyhow::Result<data::Frame> {
        self.execute_signal_query(
            append_limit_param("metrics".to_string(), query.limit),
            "metrics",
            "time_unix_nano",
            auth,
            create_empty_metrics_frame,
        )
        .await
    }

    /// Query logs via Flight.
    async fn query_logs(
        &self,
        query: &SignalDBQuery,
        auth: Option<&AuthContext>,
    ) -> anyhow::Result<data::Frame> {
        self.execute_signal_query(
            append_limit_param("logs".to_string(), query.limit),
            "logs",
            "time_unix_nano",
            auth,
            create_empty_logs_frame,
        )
        .await
    }

    /// Query profiles via Flight and render them as a flamegraph frame.
    async fn query_profiles(
        &self,
        query: &SignalDBQuery,
        auth: Option<&AuthContext>,
    ) -> anyhow::Result<data::Frame> {
        // Profile tickets are tenant-scoped; the querier verifies the
        // ticket tenant against the authenticated caller.
        let (tenant, dataset) = match auth {
            Some(AuthContext {
                tenant_id: Some(tenant),
                dataset_id: Some(dataset),
                ..
            }) => (tenant.clone(), dataset.clone()),
            _ => {
                return Err(anyhow::anyhow!(
                    "Profile queries require tenant and dataset to be configured on the datasource"
                ));
            }
        };

        let (sample_type, service_name) = parse_profile_query(&query.query_text);
        let params = serde_json::json!({
            "sample_type": sample_type,
            "service_name": service_name,
            "limit": query.limit,
        });
        let ticket = format!("profile_flamegraph:{tenant}:{dataset}:{params}");

        tracing::debug!("Executing Flight query with ticket: {ticket}");

        let mut client = self.create_flight_client().await?;
        let (batches, _schema) = client.query_with_auth(&ticket, auth).await?;

        // The querier returns a single-row, single-column JSON document.
        let json = batches
            .iter()
            .find_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow::array::StringArray>()
                    .filter(|column| column.len() > 0)
                    .map(|column| column.value(0).to_string())
            })
            .ok_or_else(|| anyhow::anyhow!("Profile query returned no flamegraph document"))?;

        #[derive(serde::Deserialize)]
        struct FlamegraphDoc {
            names: Vec<String>,
            levels: Vec<Vec<i64>>,
        }
        let flamegraph: FlamegraphDoc = serde_json::from_str(&json)?;

        Ok(conversion::flamebearer_to_nested_set_frame(
            &flamegraph.names,
            &flamegraph.levels,
            "profiles",
        ))
    }
}

/// Parse a Pyroscope-style profile query (`type{service_name="x"}` or a
/// bare type) into (sample_type, service_name) filters.
fn parse_profile_query(query_text: &str) -> (Option<String>, Option<String>) {
    let query_text = query_text.trim();
    if query_text.is_empty() {
        return (None, None);
    }
    let (id_part, selector_part) = match query_text.split_once('{') {
        Some((id, rest)) => (id.trim(), rest.strip_suffix('}').unwrap_or(rest)),
        None => (query_text, ""),
    };
    let sample_type = if id_part.is_empty() {
        None
    } else {
        let segments: Vec<&str> = id_part.split(':').collect();
        Some(
            segments
                .get(1)
                .filter(|s| !s.is_empty())
                .unwrap_or(&segments[0])
                .to_string(),
        )
    };
    let mut service_name = None;
    for matcher in selector_part.split(',') {
        if let Some((key, value)) = matcher.split_once('=')
            && key.trim() == "service_name"
        {
            service_name = Some(value.trim().trim_matches('"').to_string());
        }
    }
    (sample_type, service_name)
}

/// Create an empty traces frame with expected columns.
fn create_empty_traces_frame() -> data::Frame {
    use chrono::prelude::*;
    [
        Vec::<DateTime<Utc>>::new().into_field("time"),
        Vec::<String>::new().into_field("traceId"),
        Vec::<u64>::new().into_field("duration"),
    ]
    .into_frame("traces")
}

/// Create an empty metrics frame with expected columns.
fn create_empty_metrics_frame() -> data::Frame {
    use chrono::prelude::*;
    [
        Vec::<DateTime<Utc>>::new().into_field("time"),
        Vec::<String>::new().into_field("name"),
        Vec::<String>::new().into_field("metric_type"),
    ]
    .into_frame("metrics")
}

/// Create an empty logs frame with expected columns.
fn create_empty_logs_frame() -> data::Frame {
    use chrono::prelude::*;
    [
        Vec::<DateTime<Utc>>::new().into_field("time"),
        Vec::<String>::new().into_field("body"),
        Vec::<String>::new().into_field("severity_text"),
    ]
    .into_frame("logs")
}

#[grafana_plugin_sdk::main(
    services(data),
    init_subscriber = true,
    shutdown_handler = "0.0.0.0:10000"
)]
async fn plugin() -> SignalDBDataSource {
    SignalDBDataSource::new()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A provisioned datasource instance's `routerUrl` must be the address
    /// actually dialed for that request, not the process-global default.
    #[test]
    fn datasource_for_request_uses_provisioned_router_url() {
        let base = SignalDBDataSource {
            router_url: Arc::from(DEFAULT_FLIGHT_URL),
            timeout_secs: DEFAULT_TIMEOUT_SECS,
        };
        let settings = DataSourceConfig {
            router_url: Some("http://custom-router:9999".to_string()),
            timeout: Some(45),
            ..Default::default()
        };

        let resolved = datasource_for_request(&base, Some(&settings));

        assert_eq!(&*resolved.router_url, "http://custom-router:9999");
        assert_eq!(resolved.timeout_secs, 45);
    }

    /// When a request has no per-instance settings (e.g. some SDK
    /// test/health-check paths), fall back to the base datasource rather
    /// than panicking.
    #[test]
    fn datasource_for_request_falls_back_to_base_without_settings() {
        let base = SignalDBDataSource {
            router_url: Arc::from("http://base-router:1234"),
            timeout_secs: 7,
        };

        let resolved = datasource_for_request(&base, None);

        assert_eq!(&*resolved.router_url, "http://base-router:1234");
        assert_eq!(resolved.timeout_secs, 7);
    }

    /// A query with `limit: Some(n)` must carry that limit into the ticket.
    #[test]
    fn append_limit_param_adds_query_string_when_limit_set() {
        assert_eq!(
            append_limit_param("traces".to_string(), Some(50)),
            "traces?limit=50"
        );
        assert_eq!(
            append_limit_param("trace_by_id?id=abc".to_string(), Some(10)),
            "trace_by_id?id=abc&limit=10"
        );
    }

    /// `None` must leave the ticket unset (unchanged), not e.g. `limit=`.
    #[test]
    fn append_limit_param_leaves_ticket_unset_when_none() {
        assert_eq!(append_limit_param("traces".to_string(), None), "traces");
        assert_eq!(
            append_limit_param("trace_by_id?id=abc".to_string(), None),
            "trace_by_id?id=abc"
        );
    }

    /// A saved datasource config that still has a `protocol` field (from
    /// before the Protocol selector was removed) must keep deserializing.
    #[test]
    fn data_source_config_deserializes_with_legacy_protocol_field() {
        let json = r#"{"routerUrl":"http://localhost:50053","protocol":"HTTP","timeout":30}"#;
        let config: DataSourceConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.router_url.as_deref(), Some("http://localhost:50053"));
        assert_eq!(config.timeout, Some(30));
    }
}

//! The `query` command: one command, one required language flag.
//!
//! `signaldb query --sql|--promql|--logql|--traceql '<q>'`, plus `--ir` for a
//! native Query IR JSON document (`POST /api/v1/query`). The language flag
//! determines the signal, the transport, and the output shape. All paths go
//! through `signaldb-sdk` — the CLI holds no Flight or HTTP client of its own
//! (see the `client-surface-parity` capability).

use std::io::Read;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::Context;
use arrow::util::pretty::pretty_format_batches;
use clap::Args;
use signaldb_sdk::types::{QueryIrRequest, QueryIrResponse};
use signaldb_sdk::{Client, QueryClient};

/// One query in one language. Exactly one language flag is required.
#[derive(Args)]
#[command(group(
    clap::ArgGroup::new("lang")
        .required(true)
        .multiple(false)
        .args(["sql", "promql", "logql", "traceql", "ir", "trace_id"])
))]
pub struct QueryArgs {
    /// The query string (SQL/PromQL/LogQL/TraceQL), or — with `--ir` — the IR
    /// JSON document. Omit with `--ir` to read the document from `--file` or
    /// stdin.
    query: Option<String>,

    /// Run as SQL over Arrow Flight; returns tabular rows.
    #[arg(long)]
    sql: bool,
    /// Run as PromQL; returns native Prometheus JSON. With `--start`/`--end`,
    /// runs a range query instead of an instant one.
    #[arg(long)]
    promql: bool,
    /// Run as LogQL; returns native Loki JSON. With `--start`/`--end`, runs a
    /// range query instead of an instant one.
    #[arg(long)]
    logql: bool,
    /// Run as TraceQL; returns native Tempo JSON.
    #[arg(long)]
    traceql: bool,
    /// Execute a native Query IR JSON document (`POST /api/v1/query`).
    #[arg(long)]
    ir: bool,
    /// Fetch one trace by ID across retained history via Query IR.
    #[arg(long, value_name = "TRACE_ID")]
    trace_id: Option<String>,

    /// With `--ir`: read the IR document from a file instead of the
    /// argument/stdin.
    #[arg(long, short = 'f', requires = "ir")]
    file: Option<PathBuf>,
    /// With `--ir`: page the `rows`/`trace` result this many rows (or
    /// traces) at a time (irVersion 14+). Prints one page with its
    /// `page.next_cursor` unless `--all-pages` is set.
    #[arg(long, requires = "ir", value_name = "N")]
    page_size: Option<u32>,
    /// With `--ir`: follow `page.next_cursor` to the last page, printing each
    /// row (or, for the `trace` envelope, each trace) as one NDJSON line.
    #[arg(long, requires = "ir")]
    all_pages: bool,
    /// With `--ir`: live-tail the document (irVersion 15+, `range.to` of
    /// `now`), printing new rows as NDJSON until interrupted.
    #[arg(long, requires = "ir", conflicts_with = "all_pages")]
    follow: bool,
    /// With `--follow`: how far behind the clock the tail reads (e.g. `10s`);
    /// the server clamps it to its bounds.
    #[arg(long, requires = "follow", value_name = "DURATION")]
    settle: Option<String>,
    /// Range start (unix seconds/ns or RFC3339). With `--promql`/`--logql`,
    /// presence of `--start` or `--end` switches to a range query.
    #[arg(long)]
    start: Option<String>,
    /// Range end (unix seconds/ns or RFC3339). See `--start`.
    #[arg(long)]
    end: Option<String>,
    /// Range query resolution step (Go duration or seconds). Ignored for an
    /// instant query.
    #[arg(long)]
    step: Option<String>,

    /// Router base URL (used by `--promql`/`--logql`/`--traceql`/`--ir`/`--trace-id`).
    #[arg(long, env = "SIGNALDB_URL", default_value = "http://localhost:3000")]
    url: String,
    /// Flight endpoint URL (used by `--sql`).
    #[arg(
        long,
        env = "SIGNALDB_FLIGHT_URL",
        default_value = "http://localhost:50053"
    )]
    flight_url: String,
    /// API key for authentication.
    #[arg(long, env = "SIGNALDB_API_KEY")]
    api_key: Option<String>,
    /// Tenant ID.
    #[arg(long, env = "SIGNALDB_TENANT_ID")]
    tenant_id: Option<String>,
    /// Dataset ID.
    #[arg(long, env = "SIGNALDB_DATASET_ID")]
    dataset_id: Option<String>,
    /// Output format for `--sql` (the native JSON languages ignore this).
    #[arg(long, default_value = "table")]
    format: OutputFormat,
}

#[derive(Clone, Debug, clap::ValueEnum)]
pub enum OutputFormat {
    /// Pretty-printed table.
    Table,
    /// Newline-delimited JSON (one object per row, pipe-friendly).
    Json,
    /// Comma-separated values with header row.
    Csv,
}

impl QueryArgs {
    pub async fn run(self) -> anyhow::Result<()> {
        // Query IR takes a JSON document (argument, --file, or stdin) rather
        // than a query string, so it is handled before the string-language path.
        if self.ir {
            return self.run_ir().await;
        }
        if let Some(trace_id) = self.trace_id.clone() {
            return self.run_get_trace(&trace_id).await;
        }

        let query = self.query.clone().ok_or_else(|| {
            anyhow::anyhow!("a query string is required (pass it as the positional argument)")
        })?;

        if self.sql {
            self.run_sql(&query).await
        } else if self.promql {
            let client = self.http_client()?;
            if self.start.is_some() || self.end.is_some() {
                let mut req = client.promql_query_range().query(&query);
                if let Some(start) = &self.start {
                    req = req.start(start);
                }
                if let Some(end) = &self.end {
                    req = req.end(end);
                }
                if let Some(step) = &self.step {
                    req = req.step(step);
                }
                let v = req.send().await;
                print_json_response(v.map(|r| r.into_inner()), "promql_query_range")
            } else {
                let v = client.promql_query().query(&query).send().await;
                print_json_response(v.map(|r| r.into_inner()), "promql_query")
            }
        } else if self.logql {
            let client = self.http_client()?;
            if self.start.is_some() || self.end.is_some() {
                let mut req = client.logql_query_range().query(&query);
                if let Some(start) = &self.start {
                    req = req.start(start);
                }
                if let Some(end) = &self.end {
                    req = req.end(end);
                }
                if let Some(step) = &self.step {
                    req = req.step(step);
                }
                let v = req.send().await;
                print_json_response(v.map(|r| r.into_inner()), "logql_query_range")
            } else {
                let v = client.logql_query().query(&query).send().await;
                print_json_response(v.map(|r| r.into_inner()), "logql_query")
            }
        } else if self.traceql {
            let v = self.http_client()?.search().q(&query).send().await;
            print_json_response(v.map(|r| r.into_inner()), "tempo search")
        } else {
            // clap's required ArgGroup guarantees exactly one flag is set.
            unreachable!("a language flag is required")
        }
    }

    async fn run_get_trace(&self, trace_id: &str) -> anyhow::Result<()> {
        use signaldb_sdk::trace_view::{bare_trace_document, tempo_trace_from_response};

        // Bare IDs have no time hint. Keep older retained traces reachable.
        let request = serde_json::from_value(bare_trace_document(trace_id))?;
        let response = submit_ir(
            &self.url,
            self.api_key.as_deref(),
            self.tenant_id.as_deref(),
            self.dataset_id.as_deref(),
            request,
        )
        .await?;
        let trace = tempo_trace_from_response(trace_id, response)
            .with_context(|| format!("trace {trace_id} not found"))?;
        println!("{}", serde_json::to_string_pretty(&trace)?);
        Ok(())
    }

    /// Build the SDK HTTP client, carrying bearer/tenant/dataset on every
    /// request so all generated calls are authenticated.
    fn http_client(&self) -> anyhow::Result<Client> {
        build_http_client(
            &self.url,
            self.api_key.as_deref(),
            self.tenant_id.as_deref(),
            self.dataset_id.as_deref(),
        )
    }

    async fn run_ir(&self) -> anyhow::Result<()> {
        let ir_text = read_ir_document(self.query.clone(), self.file.as_deref())?;
        let mut request: QueryIrRequest = serde_json::from_str(&ir_text)
            .map_err(|e| anyhow::anyhow!("invalid IR document: {e}"))?;
        if self.page_size.is_some() || self.all_pages {
            let page = request.page.get_or_insert_with(Default::default);
            if let Some(size) = self.page_size {
                page.size = Some(i32::try_from(size).context("--page-size is too large")?);
            }
        }
        if self.all_pages || self.follow {
            let client = build_http_client(
                &self.url,
                self.api_key.as_deref(),
                self.tenant_id.as_deref(),
                self.dataset_id.as_deref(),
            )?;
            let fetch = |request: QueryIrRequest| {
                let client = client.clone();
                async move {
                    client
                        .query_ir()
                        .body(request)
                        .send()
                        .await
                        .map(|r| r.into_inner())
                        .map_err(|e| anyhow::Error::new(e).context("IR query failed"))
                }
            };
            if self.follow {
                request.tail = Some(signaldb_sdk::types::IrTail {
                    cursor: None,
                    settle: self.settle.clone(),
                });
                let pause = tokio::time::sleep;
                return follow(request, fetch, pause, &mut std::io::stdout(), None).await;
            }
            return walk_pages(request, fetch, &mut std::io::stdout().lock()).await;
        }
        let response = submit_ir(
            &self.url,
            self.api_key.as_deref(),
            self.tenant_id.as_deref(),
            self.dataset_id.as_deref(),
            request,
        )
        .await?;
        crate::commands::print_json(&response)?;
        Ok(())
    }

    async fn run_sql(&self, query: &str) -> anyhow::Result<()> {
        let mut client = QueryClient::new(&self.flight_url);
        if let Some(key) = &self.api_key {
            client = client.with_api_key(key);
        }
        if let Some(tenant) = &self.tenant_id {
            client = client.with_tenant(tenant);
        }
        if let Some(dataset) = &self.dataset_id {
            client = client.with_dataset(dataset);
        }

        let batches = client.sql(query).await?;
        if batches.is_empty() || batches.iter().all(|b| b.num_rows() == 0) {
            eprintln!("No results.");
            return Ok(());
        }
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();

        match self.format {
            OutputFormat::Table => {
                let formatted = pretty_format_batches(&batches)?;
                println!("{formatted}");
                eprintln!("{total_rows} row(s) returned.");
            }
            OutputFormat::Json => {
                let mut writer = arrow::json::LineDelimitedWriter::new(std::io::stdout());
                for batch in &batches {
                    writer.write(batch)?;
                }
                writer.finish()?;
            }
            OutputFormat::Csv => {
                let mut writer = arrow::csv::WriterBuilder::new()
                    .with_header(true)
                    .build(std::io::stdout());
                for batch in &batches {
                    writer.write(batch)?;
                }
            }
        }
        Ok(())
    }
}

/// Build an SDK HTTP client that carries bearer/tenant/dataset headers on every
/// request, mirroring how the MCP server constructs it.
///
/// `pub(crate)` so the `discover` command (tenant-authenticated like `query`)
/// builds its client the same way instead of duplicating header setup.
pub(crate) fn build_http_client(
    url: &str,
    api_key: Option<&str>,
    tenant_id: Option<&str>,
    dataset_id: Option<&str>,
) -> anyhow::Result<Client> {
    let mut builder = crate::retry::client_builder(url).timeout(Duration::from_secs(60));
    if let Some(key) = api_key {
        builder = builder.bearer(key);
    }
    if let Some(tenant) = tenant_id {
        builder = builder.tenant(tenant);
    }
    if let Some(dataset) = dataset_id {
        builder = builder.dataset(dataset);
    }
    builder.build().context("building HTTP client")
}

/// Read the IR document from the argument, else a file, else stdin.
fn read_ir_document(
    query: Option<String>,
    file: Option<&std::path::Path>,
) -> anyhow::Result<String> {
    if let Some(q) = query {
        return Ok(q);
    }
    if let Some(path) = file {
        return std::fs::read_to_string(path).map_err(|e| {
            anyhow::anyhow!("failed to read IR document from {}: {e}", path.display())
        });
    }
    let mut buf = String::new();
    std::io::stdin()
        .read_to_string(&mut buf)
        .map_err(|e| anyhow::anyhow!("failed to read IR document from stdin: {e}"))?;
    if buf.trim().is_empty() {
        anyhow::bail!("no IR document provided (pass it as an argument, --file, or on stdin)");
    }
    Ok(buf)
}

/// Walk a paged IR result to its last page, writing each row (as an object
/// keyed by column name) or each trace group as one NDJSON line.
async fn walk_pages<F, Fut>(
    mut request: QueryIrRequest,
    mut fetch: F,
    out: &mut impl std::io::Write,
) -> anyhow::Result<()>
where
    F: FnMut(QueryIrRequest) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<QueryIrResponse>>,
{
    loop {
        let response = fetch(request.clone()).await?;
        write_ndjson(&response, out)?;
        let Some(cursor) = response.page.and_then(|p| p.next_cursor) else {
            return Ok(());
        };
        request.page.get_or_insert_with(Default::default).cursor = Some(cursor);
    }
}

/// How long `--follow` waits between calls once the tail has caught up.
const FOLLOW_POLL_INTERVAL: Duration = Duration::from_secs(2);

/// The longest wait between `--follow` retries while the server is
/// unavailable.
const FOLLOW_MAX_BACKOFF: Duration = Duration::from_secs(30);

/// What `--follow` does after a failed call.
enum Recovery {
    /// A transient failure: wait (as long as a `429` asks, else the
    /// backoff) and call again.
    Retry(Option<Duration>),
    /// An expired cursor: start the tail again.
    Restart,
}

fn recovery(err: &anyhow::Error) -> Option<Recovery> {
    let sdk = err
        .chain()
        .find_map(|e| e.downcast_ref::<signaldb_sdk::Error<signaldb_sdk::types::ApiErrorBody>>())?;
    match sdk.status().map(|s| s.as_u16()) {
        Some(410) => Some(Recovery::Restart),
        Some(429) => Some(Recovery::Retry(
            crate::retry::throttled(err).and_then(|t| t.retry_after),
        )),
        Some(502..=504) => Some(Recovery::Retry(None)),
        None if matches!(sdk, signaldb_sdk::Error::CommunicationError(_)) => {
            Some(Recovery::Retry(None))
        }
        _ => None,
    }
}

/// Live-tail an IR document: call again with each response's
/// `tail.cursor`, at once while it reports a backlog (`caught_up: false`),
/// else after `pause`. A transient failure (`429`, `502`-`504`, a transport
/// error) is retried with a growing wait, or the wait a `429` asks for; a
/// `410` (expired cursor) restarts the tail after the last settle line it
/// delivered. Stops after `max_calls` when given (tests), else runs until
/// interrupted.
async fn follow<F, Fut, P, PFut>(
    mut request: QueryIrRequest,
    mut fetch: F,
    pause: P,
    out: &mut impl std::io::Write,
    max_calls: Option<usize>,
) -> anyhow::Result<()>
where
    F: FnMut(QueryIrRequest) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<QueryIrResponse>>,
    P: Fn(Duration) -> PFut,
    PFut: std::future::Future<Output = ()>,
{
    let mut calls = 0;
    let mut backoff = FOLLOW_POLL_INTERVAL;
    // The settle line the tail has delivered every row through.
    let mut delivered_through: Option<i64> = None;
    loop {
        let result = fetch(request.clone()).await;
        calls += 1;
        let done = max_calls.is_some_and(|max| calls >= max);
        let response = match result {
            Ok(response) => response,
            Err(err) => match recovery(&err).filter(|_| !done) {
                Some(Recovery::Retry(asked)) => {
                    let wait = asked.unwrap_or(backoff);
                    eprintln!("{err:#}; retrying in {}s", wait.as_secs());
                    pause(wait).await;
                    backoff = (backoff * 2).min(FOLLOW_MAX_BACKOFF);
                    continue;
                }
                Some(Recovery::Restart) => {
                    eprintln!("tail cursor expired; restarting the tail");
                    pause(FOLLOW_POLL_INTERVAL).await;
                    if let Some(through) = delivered_through {
                        request.range.as_mut().context("tail requires range")?.from =
                            through.saturating_add(1).to_string();
                    }
                    if let Some(tail) = request.tail.as_mut() {
                        tail.cursor = None;
                    }
                    continue;
                }
                None => return Err(err),
            },
        };
        backoff = FOLLOW_POLL_INTERVAL;
        write_ndjson(&response, out)?;
        out.flush()?;
        for warning in &response.warnings {
            eprintln!("warning: {}", warning.message);
        }
        let tail = response
            .tail
            .context("the server did not return a tail cursor; it needs irVersion 15")?;
        if done {
            return Ok(());
        }
        if tail.caught_up {
            delivered_through = Some(tail.settled_through_ns);
            pause(FOLLOW_POLL_INTERVAL).await;
        }
        request.tail.get_or_insert_with(Default::default).cursor = Some(tail.cursor);
    }
}

/// Each row (as an object keyed by column name), or each trace group, of
/// an IR response as one NDJSON line.
fn write_ndjson(response: &QueryIrResponse, out: &mut impl std::io::Write) -> anyhow::Result<()> {
    for trace in response.traces.iter().flatten() {
        writeln!(out, "{}", serde_json::to_string(trace)?)?;
    }
    for row in &response.rows {
        let object: serde_json::Map<String, serde_json::Value> = response
            .columns
            .iter()
            .map(|c| c.name.clone())
            .zip(row.iter().cloned())
            .collect();
        writeln!(out, "{}", serde_json::Value::Object(object))?;
    }
    Ok(())
}

/// Submit a Query IR request via the generated SDK and return the envelope.
async fn submit_ir(
    url: &str,
    api_key: Option<&str>,
    tenant_id: Option<&str>,
    dataset_id: Option<&str>,
    request: QueryIrRequest,
) -> anyhow::Result<QueryIrResponse> {
    let client = build_http_client(url, api_key, tenant_id, dataset_id)?;
    let response = client
        .query_ir()
        .body(request)
        .send()
        .await
        .map_err(|e| anyhow::Error::new(e).context("IR query failed"))?;
    Ok(response.into_inner())
}

/// Print a native-JSON query response to stdout, or turn an SDK error into an
/// `anyhow` error with context so the process exits non-zero with a diagnostic
/// on stderr.
pub(crate) fn print_json_response<T, E>(result: Result<T, E>, what: &str) -> anyhow::Result<()>
where
    T: serde::Serialize,
    E: std::error::Error + Send + Sync + 'static,
{
    match result {
        Ok(value) => {
            println!("{}", serde_json::to_string_pretty(&value)?);
            Ok(())
        }
        // Keep the SDK error as the source (not just its text) so `main` can
        // recognise a throttled outcome and exit with the throttled code.
        Err(e) => Err(anyhow::Error::new(e).context(format!("{what} failed"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_ir() -> &'static str {
        r#"{
            "irVersion": 1,
            "from": "logs",
            "range": { "from": "now-1h", "to": "now" },
            "result": "rows",
            "fields": ["service_name"],
            "pipeline": [
                { "where": { "field": "service.name", "op": "eq", "value": "api" } }
            ]
        }"#
    }

    #[test]
    fn read_ir_document_prefers_argument_then_file() {
        // Argument wins.
        assert_eq!(
            read_ir_document(Some("{\"x\":1}".to_string()), None).unwrap(),
            "{\"x\":1}"
        );
        // Falls back to a file.
        let mut path = std::env::temp_dir();
        path.push("signaldb-cli-ir-test.json");
        std::fs::write(&path, sample_ir()).unwrap();
        let text = read_ir_document(None, Some(path.as_path())).unwrap();
        assert!(text.contains("\"from\": \"logs\""));
        let _ = std::fs::remove_file(&path);
    }

    // The CLI reads an IR query and submits it via the generated SDK, returning
    // the enveloped result (no hand-written HTTP).
    #[tokio::test]
    async fn ir_query_submits_via_sdk_and_returns_envelope() {
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/api/v1/query")
            .match_header("authorization", "Bearer sk-test")
            .match_header("x-tenant-id", "acme")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{
                    "result": "rows",
                    "window": { "start_ns": 0, "end_ns": 3600000000000 },
                    "columns": [{ "name": "service_name", "type": "string" }],
                    "rows": [["api"], ["api"]]
                }"#,
            )
            .create_async()
            .await;

        let request: QueryIrRequest = serde_json::from_str(sample_ir()).unwrap();
        let response = submit_ir(&server.url(), Some("sk-test"), Some("acme"), None, request)
            .await
            .expect("IR query succeeds");

        mock.assert_async().await;
        assert_eq!(response.result, "rows");
        assert_eq!(response.rows.len(), 2);
        assert_eq!(response.window.end_ns, 3_600_000_000_000);
    }

    #[tokio::test]
    async fn ir_query_accepts_v2_heatmap_without_a_dedicated_command() {
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/api/v1/query")
            .match_body(mockito::Matcher::PartialJson(serde_json::json!({
                "irVersion": 2, "result": "heatmap"
            })))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(r#"{"result":"heatmap","window":{"start_ns":0,"end_ns":60},"heatmap":{"x":{"step_ns":60,"align":"epoch"},"y":{"of":"duration","type":"duration_ns","bounds":[1],"overflow":true},"value":"count","cells":[{"time_bucket_ns":0,"duration_bucket":0,"count":2}]}}"#)
            .create_async().await;
        let request: QueryIrRequest = serde_json::from_value(serde_json::json!({
            "irVersion": 2, "from": "traces", "range": { "from": "0", "to": "60" },
            "result": "heatmap", "pipeline": [{ "heatmap": {
                "x": { "step": "1m", "align": "epoch" },
                "y": { "of": "duration", "bounds": ["1ms"], "overflow": true },
                "value": { "fn": "count", "as": "count" }
            }}]
        }))
        .unwrap();
        let response = submit_ir(&server.url(), None, None, None, request)
            .await
            .unwrap();
        mock.assert_async().await;
        assert_eq!(response.result, "heatmap");
        assert_eq!(response.heatmap.expect("heatmap envelope").value, "count");
    }

    /// profile-payload-access task 5.2 — the generic `query-ir` command
    /// forwards a `flamegraph` envelope document unchanged; no dedicated CLI
    /// flag or subcommand is needed since it already forwards an arbitrary
    /// IR document (mirroring the heatmap and profiles precedents above).
    #[tokio::test]
    async fn ir_query_accepts_the_flamegraph_envelope_without_a_dedicated_command() {
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/api/v1/query")
            .match_body(mockito::Matcher::PartialJson(serde_json::json!({
                "from": "profiles", "result": "flamegraph"
            })))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{"result":"flamegraph","window":{"start_ns":0,"end_ns":60},"flamegraph":{"names":["main"],"levels":[[0,10,10,0]],"total":10,"max_self":10,"truncated":false,"locations":[null]}}"#,
            )
            .create_async()
            .await;
        let request: QueryIrRequest = serde_json::from_value(serde_json::json!({
            "irVersion": 1, "from": "profiles", "range": { "from": "0", "to": "60" },
            "result": "flamegraph",
            "pipeline": [{ "where": { "field": "profile.id", "op": "eq", "value": "abc" } }]
        }))
        .unwrap();
        let response = submit_ir(&server.url(), None, None, None, request)
            .await
            .unwrap();
        mock.assert_async().await;
        assert_eq!(response.result, "flamegraph");
        assert_eq!(response.flamegraph.expect("flamegraph envelope").total, 10);
    }

    /// query-ir-span-join task 4.1 — the generic `query-ir` command forwards
    /// a version-8 `correlate` document unchanged, same as the heatmap and
    /// flamegraph precedents above.
    #[tokio::test]
    async fn ir_query_accepts_a_v8_correlate_document() {
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/api/v1/query")
            .match_body(mockito::Matcher::PartialJson(serde_json::json!({
                "irVersion": 8, "from": "traces"
            })))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{"result":"table","window":{"start_ns":0,"end_ns":60},"columns":[{"name":"parent.service_name","type":"string"},{"name":"service_name","type":"string"},{"name":"n","type":"int64"}],"rows":[["web","api",1]]}"#,
            )
            .create_async()
            .await;
        let request: QueryIrRequest = serde_json::from_value(serde_json::json!({
            "irVersion": 8, "from": "traces", "range": { "from": "0", "to": "60" },
            "result": "table",
            "pipeline": [
                { "correlate": { "to": "parent", "kind": "inner" } },
                { "aggregate": {
                    "by": ["parent.service.name", "service.name"],
                    "aggs": [{ "fn": "count", "as": "n" }]
                } }
            ]
        }))
        .unwrap();
        let response = submit_ir(&server.url(), None, None, None, request)
            .await
            .unwrap();
        mock.assert_async().await;
        assert_eq!(response.result, "table");
        assert_eq!(response.rows.len(), 1);
    }

    #[tokio::test]
    async fn ir_query_forwards_profiles_without_a_dedicated_transport() {
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/api/v1/query")
            .match_body(mockito::Matcher::PartialJson(
                serde_json::json!({ "from": "profiles" }),
            ))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{"result":"rows","window":{"start_ns":0,"end_ns":60},"columns":[],"rows":[]}"#,
            )
            .create_async()
            .await;
        let request: QueryIrRequest = serde_json::from_value(serde_json::json!({
            "irVersion": 1, "from": "profiles", "range": { "from": "0", "to": "60" },
            "result": "rows", "pipeline": []
        }))
        .unwrap();
        submit_ir(&server.url(), None, None, None, request)
            .await
            .unwrap();
        mock.assert_async().await;
    }

    fn page(rows: Vec<serde_json::Value>, next: Option<&str>) -> QueryIrResponse {
        serde_json::from_value(serde_json::json!({
            "result": "rows",
            "window": { "start_ns": 0, "end_ns": 1 },
            "columns": [{ "name": "body", "type": "string" }, { "name": "n", "type": "int64" }],
            "rows": rows,
            "page": { "next_cursor": next },
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn all_pages_follows_the_cursor_and_prints_ndjson_rows() {
        let request: QueryIrRequest = serde_json::from_value(serde_json::json!({
            "irVersion": 14, "from": "logs", "range": { "from": "now-1h", "to": "now" },
            "result": "rows", "pipeline": [], "page": { "size": 2 }
        }))
        .unwrap();
        let mut sent = Vec::new();
        let fetch = |request: QueryIrRequest| {
            let cursor = request.page.as_ref().and_then(|p| p.cursor.clone());
            sent.push(cursor.clone());
            async move {
                Ok(match cursor.as_deref() {
                    None => page(
                        vec![serde_json::json!(["a", 1]), serde_json::json!(["b", 2])],
                        Some("c1"),
                    ),
                    Some("c1") => page(vec![serde_json::json!(["c", 3])], None),
                    other => panic!("unexpected cursor {other:?}"),
                })
            }
        };
        let mut out = Vec::new();
        walk_pages(request, fetch, &mut out).await.unwrap();
        assert_eq!(sent, [None, Some("c1".to_string())]);
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "{\"body\":\"a\",\"n\":1}\n{\"body\":\"b\",\"n\":2}\n{\"body\":\"c\",\"n\":3}\n"
        );
    }

    #[tokio::test]
    async fn follow_polls_with_the_tail_cursor_and_drains_a_backlog_at_once() {
        let request: QueryIrRequest = serde_json::from_value(serde_json::json!({
            "irVersion": 15, "from": "logs", "range": { "from": "now-1h", "to": "now" },
            "result": "rows", "pipeline": [], "tail": { "settle": "10s" }
        }))
        .unwrap();
        let mut sent = Vec::new();
        let fetch = |request: QueryIrRequest| {
            let tail = request.tail.clone().expect("tail");
            sent.push(tail.cursor.clone());
            let n = sent.len();
            async move {
                assert_eq!(tail.settle.as_deref(), Some("10s"));
                let mut response = page(vec![serde_json::json!([format!("r{n}"), n])], None);
                response.tail = Some(serde_json::from_value(serde_json::json!({
                    "cursor": format!("t{n}"), "settled_through_ns": 0, "settle_ns": 0,
                    "caught_up": n != 1,
                }))?);
                Ok(response)
            }
        };
        let pauses = std::cell::Cell::new(0);
        let pause = |wait: Duration| {
            assert_eq!(wait, FOLLOW_POLL_INTERVAL);
            pauses.set(pauses.get() + 1);
            std::future::ready(())
        };
        let mut out = Vec::new();
        follow(request, fetch, pause, &mut out, Some(3))
            .await
            .unwrap();
        assert_eq!(sent, [None, Some("t1".to_string()), Some("t2".to_string())]);
        assert_eq!(pauses.get(), 1, "a backlog is drained without waiting");
        assert_eq!(String::from_utf8(out).unwrap().lines().count(), 3);
    }

    fn ir_request() -> QueryIrRequest {
        serde_json::from_value(serde_json::json!({
            "irVersion": 15, "from": "logs", "range": { "from": "now-1h", "to": "now" },
            "result": "rows", "pipeline": [], "tail": {}
        }))
        .unwrap()
    }

    /// A real SDK error for an IR call to `url`.
    async fn ir_call_error(url: &str) -> anyhow::Error {
        let client = signaldb_sdk::ClientBuilder::new(url)
            .retry(signaldb_sdk::RetryPolicy::disabled())
            .build()
            .unwrap();
        let err = client.query_ir().body(ir_request()).send().await;
        anyhow::Error::new(err.expect_err("error")).context("IR query failed")
    }

    /// The SDK error for an IR call the server answers with `status`.
    async fn ir_error(status: usize, retry_after: Option<&str>) -> anyhow::Error {
        let mut server = mockito::Server::new_async().await;
        let mut mock = server
            .mock("POST", "/api/v1/query")
            .with_status(status)
            .with_body(r#"{"status":"error","errorType":"x","error":"x"}"#);
        if let Some(wait) = retry_after {
            mock = mock.with_header("retry-after", wait);
        }
        mock.create_async().await;
        ir_call_error(&server.url()).await
    }

    #[tokio::test]
    async fn follow_retries_transient_failures_and_restarts_after_an_expired_cursor() {
        let mut errors = vec![
            ir_error(429, Some("7")).await,
            ir_error(502, None).await,
            ir_error(503, None).await,
            // Nothing listens on port 1: a transport error.
            ir_call_error("http://127.0.0.1:1").await,
            ir_error(410, None).await,
        ]
        .into_iter();
        let mut sent = Vec::new();
        let fetch = |request: QueryIrRequest| {
            let cursor = request.tail.clone().and_then(|t| t.cursor);
            sent.push((cursor, request.range.as_ref().unwrap().from.clone()));
            let result = match sent.len() {
                2..=6 => Err(errors.next().expect("error")),
                n => {
                    let mut response = page(vec![], None);
                    response.tail = Some(
                        serde_json::from_value(serde_json::json!({
                            "cursor": format!("t{n}"), "settled_through_ns": 100,
                            "settle_ns": 0, "caught_up": true,
                        }))
                        .unwrap(),
                    );
                    Ok(response)
                }
            };
            std::future::ready(result)
        };
        let waits = std::cell::RefCell::new(Vec::new());
        let pause = |wait: Duration| {
            waits.borrow_mut().push(wait);
            std::future::ready(())
        };
        let mut out = Vec::new();
        follow(ir_request(), fetch, pause, &mut out, Some(7))
            .await
            .unwrap();
        let t1 = (Some("t1".to_string()), "now-1h".to_string());
        assert_eq!(
            sent,
            [
                (None, "now-1h".to_string()),
                t1.clone(),
                t1.clone(),
                t1.clone(),
                t1.clone(),
                t1,
                // After the 410: no cursor, and no row the tail already
                // delivered (through 100) again.
                (None, "101".to_string()),
            ]
        );
        let s = Duration::from_secs;
        assert_eq!(
            waits.into_inner(),
            [
                FOLLOW_POLL_INTERVAL,
                s(7),
                s(4),
                s(8),
                s(16),
                FOLLOW_POLL_INTERVAL
            ],
            "429 waits as asked; other failures back off; a 410 pauses once"
        );
    }

    fn sql_args(flight_url: &str, query: Option<&str>) -> QueryArgs {
        QueryArgs {
            query: query.map(str::to_string),
            sql: true,
            promql: false,
            logql: false,
            traceql: false,
            ir: false,
            trace_id: None,
            file: None,
            page_size: None,
            all_pages: false,
            follow: false,
            settle: None,
            start: None,
            end: None,
            step: None,
            url: "http://localhost:3000".to_string(),
            flight_url: flight_url.to_string(),
            api_key: None,
            tenant_id: None,
            dataset_id: None,
            format: OutputFormat::Table,
        }
    }

    #[tokio::test]
    async fn sql_against_unreachable_endpoint_errors() {
        // A runtime failure must surface as an error so the process exits
        // non-zero (main maps Err → exit 1). Port 1 is not listenable.
        let args = sql_args("http://127.0.0.1:1", Some("SELECT 1"));
        assert!(args.run().await.is_err());
    }

    #[tokio::test]
    async fn string_language_requires_a_query() {
        // --promql with no positional and no --ir: run() rejects at runtime.
        let mut args = sql_args("http://127.0.0.1:1", None);
        args.sql = false;
        args.promql = true;
        assert!(args.run().await.is_err());
    }

    #[derive(clap::Parser)]
    struct Harness {
        #[command(flatten)]
        args: QueryArgs,
    }

    use clap::Parser as _;

    #[test]
    fn trace_id_is_a_language_group_member() {
        let parsed =
            Harness::try_parse_from(["h", "--trace-id", "abc123"]).expect("--trace-id parses");
        assert_eq!(parsed.args.trace_id.as_deref(), Some("abc123"));

        // Mutually exclusive with the other language flags.
        assert!(
            Harness::try_parse_from(["h", "--trace-id", "abc123", "--sql", "SELECT 1"]).is_err()
        );
    }

    #[test]
    fn start_end_step_parse_alongside_promql() {
        let parsed = Harness::try_parse_from([
            "h", "--promql", "up", "--start", "0", "--end", "60", "--step", "15s",
        ])
        .expect("range flags parse");
        assert_eq!(parsed.args.start.as_deref(), Some("0"));
        assert_eq!(parsed.args.end.as_deref(), Some("60"));
        assert_eq!(parsed.args.step.as_deref(), Some("15s"));
    }

    #[tokio::test]
    async fn trace_id_reports_empty_rows_as_not_found() {
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/api/v1/query")
            .with_header("content-type", "application/json")
            .with_body(r#"{"result":"rows","window":{"start_ns":0,"end_ns":1},"rows":[]}"#)
            .create_async()
            .await;
        let mut args = sql_args(&server.url(), None);
        args.sql = false;
        args.trace_id = Some("abc123".to_string());
        args.url = server.url();
        let err = args.run().await.unwrap_err();
        assert!(err.to_string().contains("trace abc123 not found"));
        mock.assert_async().await;
    }

    #[tokio::test]
    async fn promql_with_start_uses_the_range_endpoint() {
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("GET", "/prometheus/api/v1/query_range")
            .match_query(mockito::Matcher::AllOf(vec![
                mockito::Matcher::UrlEncoded("query".into(), "up".into()),
                mockito::Matcher::UrlEncoded("start".into(), "0".into()),
                mockito::Matcher::UrlEncoded("end".into(), "60".into()),
            ]))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(r#"{"status":"success","data":{"resultType":"matrix","result":[]}}"#)
            .create_async()
            .await;

        let mut args = sql_args(&server.url(), Some("up"));
        args.sql = false;
        args.promql = true;
        args.url = server.url();
        args.start = Some("0".to_string());
        args.end = Some("60".to_string());
        args.run().await.expect("promql range query succeeds");
        mock.assert_async().await;
    }
}

pub mod api_key;
pub mod completions;
pub mod dataset;
pub mod discover;
pub mod eval_sets;
pub mod evals;
pub mod ops;
pub mod processors;
pub mod profiles;
pub mod query;
pub mod schema;
pub mod services;
pub mod tenant;
pub mod tenant_self;
pub mod user;

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Context;
use clap::{Args, Parser, Subcommand};
use clap_complete::engine::ArgValueCompleter;
use signaldb_sdk::Client;

#[derive(Args)]
pub struct OutputArgs {
    #[command(flatten)]
    pub(crate) connect: discover::ConnectArgs,
    /// Print raw JSON instead of the human-readable output
    #[arg(long)]
    pub(crate) json: bool,
}

/// Read a YAML or JSON file as JSON: `.json` is parsed as JSON, any other
/// extension as YAML (a superset of JSON).
pub(crate) fn read_json_value(path: &Path) -> anyhow::Result<serde_json::Value> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read {}", path.display()))?;
    let is_json = path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("json"));
    if is_json {
        serde_json::from_str(&text).with_context(|| format!("{} is not valid JSON", path.display()))
    } else {
        serde_norway::from_str(&text)
            .with_context(|| format!("{} is not valid YAML", path.display()))
    }
}

/// [`read_json_value`] for a file that must hold one object, `what` naming
/// it in the error (e.g. "registry document").
pub(crate) fn read_json_object(
    path: &Path,
    what: &str,
) -> anyhow::Result<serde_json::Map<String, serde_json::Value>> {
    match read_json_value(path)? {
        serde_json::Value::Object(map) => Ok(map),
        _ => anyhow::bail!("{} must contain a {what} object", path.display()),
    }
}

/// Pretty-print a JSON-serializable value to stdout.
pub(crate) fn print_json<T: serde::Serialize>(value: &T) -> anyhow::Result<()> {
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}

/// Render an API key's dataset or allowed-origins restriction for human
/// display: the comma-joined set, or `unrestricted` when there is none.
pub(crate) fn format_dataset_restriction(ids: Option<&[String]>) -> String {
    match ids {
        Some(ids) if !ids.is_empty() => ids.join(", "),
        _ => "unrestricted".to_string(),
    }
}

/// Render five-column rows under `headers`, the first four columns padded
/// to their widest value and the last left ragged; `empty` when there are no
/// rows. Shared by the api-key and GitHub-installation list outputs.
pub(crate) fn format_table(
    headers: [&str; 5],
    rows: &[(String, String, String, String, String)],
    empty: &str,
) -> String {
    if rows.is_empty() {
        return empty.to_string();
    }

    let mut widths = [
        headers[0].len(),
        headers[1].len(),
        headers[2].len(),
        headers[3].len(),
    ];
    for (a, b, c, d, _) in rows {
        widths[0] = widths[0].max(a.len());
        widths[1] = widths[1].max(b.len());
        widths[2] = widths[2].max(c.len());
        widths[3] = widths[3].max(d.len());
    }

    let mut out = String::new();
    for (a, b, c, d, e) in std::iter::once((
        headers[0].to_string(),
        headers[1].to_string(),
        headers[2].to_string(),
        headers[3].to_string(),
        headers[4].to_string(),
    ))
    .chain(rows.iter().cloned())
    {
        out.push_str(&format!(
            "{a:w0$}  {b:w1$}  {c:w2$}  {d:w3$}  {e}\n",
            w0 = widths[0],
            w1 = widths[1],
            w2 = widths[2],
            w3 = widths[3]
        ));
    }
    out.trim_end().to_string()
}

/// Render `ID  NAME  SCOPES  DATASETS  ORIGINS` rows, shared by the admin and
/// tenant `api-key list` human-readable output.
pub(crate) fn format_api_key_table(rows: &[(String, String, String, String, String)]) -> String {
    format_table(
        ["ID", "NAME", "SCOPES", "DATASETS", "ORIGINS"],
        rows,
        "No API keys.",
    )
}

/// SignalDB CLI — manage tenants, API keys, and datasets
#[derive(Parser)]
#[command(name = "signaldb-cli", version, about)]
pub struct Cli {
    /// Path to SignalDB configuration file (reads admin_api_key from [auth])
    #[arg(long)]
    config: Option<PathBuf>,

    /// SignalDB router base URL
    #[arg(long, env = "SIGNALDB_URL", default_value = "http://localhost:3000")]
    url: String,

    /// Admin API key (overrides value from config file)
    #[arg(long, env = "SIGNALDB_ADMIN_KEY")]
    admin_key: Option<String>,

    /// Fail fast instead of retrying throttled (429) or transient requests
    /// (also SIGNALDB_NO_RETRY=1)
    #[arg(long, global = true)]
    no_retry: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum SourcemapsAction {
    /// Upload or replace one v3 JSON source map
    Upload {
        #[command(flatten)]
        connect: discover::ConnectArgs,
        /// Value exported as service.version
        #[arg(long)]
        release: String,
        /// Deployed bundle URL or root-relative path
        #[arg(long)]
        bundle: String,
        /// Path to the .js.map file
        file: PathBuf,
    },
}

#[derive(Subcommand)]
enum Commands {
    /// Query SignalDB in one language (exactly one of
    /// --sql/--promql/--logql/--traceql/--ir)
    Query(query::QueryArgs),
    /// Discover attribute/label names and metric names
    Discover {
        #[command(subcommand)]
        action: discover::DiscoverAction,
    },
    /// Schema registry lookup (registries, attributes, entities, metrics)
    Schema {
        #[command(subcommand)]
        action: schema::SchemaAction,
    },
    /// Service dependency graph (`map`)
    Services {
        #[command(subcommand)]
        action: services::ServicesAction,
    },
    /// Pyroscope-compatible profile query surface (types, labels,
    /// label-values, render, diff, by-trace)
    Profiles {
        #[command(subcommand)]
        action: profiles::ProfilesAction,
    },
    /// Tenant OTTL processors: list, get, validate, and dry-run test
    Processors {
        #[command(subcommand)]
        action: processors::ProcessorsAction,
    },
    /// Agent eval sets: list, get, and export cases as JSONL
    EvalSets {
        #[command(subcommand)]
        action: eval_sets::EvalSetsAction,
    },
    /// Publish browser source maps for exception stacks
    Sourcemaps {
        #[command(subcommand)]
        action: SourcemapsAction,
    },
    /// Agent eval results: upload a JSONL/CSV results file as a run, with
    /// `--fail-if` gates for CI; list runs and compare two of them
    Evals {
        #[command(subcommand)]
        action: evals::EvalsAction,
    },
    /// Administrative operations (tenants, API keys, datasets, schema registries)
    Admin {
        #[command(subcommand)]
        action: AdminAction,
    },
    /// The caller's own tenant, through the management API (datasets, API
    /// keys, memberships, schema, signal tables)
    Tenant {
        #[command(subcommand)]
        action: tenant_self::TenantSelfAction,
    },
    /// Operational control (compaction)
    Ops {
        #[command(subcommand)]
        action: ops::OpsAction,
    },
    /// Bootstrap human users directly in the service catalog
    User {
        #[command(subcommand)]
        action: user::UserAction,
    },
    /// Report the authenticated identity (tenant, dataset, user) for the
    /// given credential
    Whoami(discover::ConnectArgs),
    /// Print this deployment's connection details (ingest/query/mcp
    /// endpoints, headers, scopes, ready-to-paste OTel env vars) for the
    /// given credential's tenant — meant to be pasted or consumed by tooling
    Connection(discover::ConnectArgs),
    /// Generate a shell completion script on stdout
    ///
    /// Install it with your shell's completion mechanism, e.g.:
    ///
    ///   signaldb-cli completions bash > /etc/bash_completion.d/signaldb-cli
    ///   signaldb-cli completions zsh > ~/.zfunc/_signaldb-cli
    ///   signaldb-cli completions fish > ~/.config/fish/completions/signaldb-cli.fish
    ///
    /// For dynamic completions that also suggest live tenant IDs (fetched
    /// from the admin API using SIGNALDB_URL / SIGNALDB_ADMIN_KEY), register
    /// the COMPLETE hook instead, e.g. for zsh:
    ///
    ///   echo 'source <(COMPLETE=zsh signaldb-cli)' >> ~/.zshrc
    #[command(verbatim_doc_comment)]
    Completions {
        /// Shell to generate a completion script for
        shell: clap_complete::Shell,
    },
    /// Terminal User Interface for SignalDB
    Tui {
        /// Path to SignalDB configuration file (reads admin_api_key from [auth])
        #[arg(long)]
        config: Option<PathBuf>,

        /// SignalDB router base URL
        #[arg(long, env = "SIGNALDB_URL", default_value = "http://localhost:3000")]
        url: String,

        /// SignalDB Flight endpoint URL
        #[arg(
            long,
            env = "SIGNALDB_FLIGHT_URL",
            default_value = "http://localhost:50053"
        )]
        flight_url: String,

        /// API key for authentication
        #[arg(long, env = "SIGNALDB_API_KEY")]
        api_key: Option<String>,

        /// Admin API key for authentication
        #[arg(long, env = "SIGNALDB_ADMIN_KEY")]
        admin_key: Option<String>,

        /// Refresh rate for data updates
        #[arg(long, env = "SIGNALDB_TUI_REFRESH_RATE", default_value = "5s")]
        refresh_rate: String,

        /// Tenant ID
        #[arg(
            long,
            env = "SIGNALDB_TENANT_ID",
            add = ArgValueCompleter::new(completions::tenant_id_completer)
        )]
        tenant_id: Option<String>,

        /// Dataset ID
        #[arg(long, env = "SIGNALDB_DATASET_ID")]
        dataset_id: Option<String>,
    },
}

/// Administrative subcommands, all reached through the admin API via the SDK.
#[derive(Subcommand)]
enum AdminAction {
    /// Manage tenants
    Tenant {
        #[command(subcommand)]
        action: tenant::TenantAction,
    },
    /// Manage API keys
    ApiKey {
        #[command(subcommand)]
        action: api_key::ApiKeyAction,
    },
    /// Manage datasets
    Dataset {
        #[command(subcommand)]
        action: dataset::DatasetAction,
    },
    /// Manage custom schema registries (tenant API key with `schema:write`)
    Schema {
        #[command(subcommand)]
        action: schema::AdminSchemaAction,
    },
    /// Manage tenant OTTL processors (tenant API key with `processors:write`)
    Processors {
        #[command(subcommand)]
        action: processors::AdminProcessorsAction,
    },
    /// Manage agent eval sets (tenant API key with `evals:write`)
    EvalSets {
        #[command(subcommand)]
        action: eval_sets::AdminEvalSetsAction,
    },
}

impl Cli {
    pub async fn run(self) -> anyhow::Result<()> {
        // Retry policy for every client this invocation builds: `--no-retry`
        // or SIGNALDB_NO_RETRY=1 means fail-fast (see `crate::retry`). `main`
        // already applied the env var alone before dynamic completion ran;
        // this re-applies it ORed with the now-parsed `--no-retry` flag.
        crate::retry::init_no_retry_from_env();
        if self.no_retry {
            crate::retry::set_no_retry(true);
        }

        if let Commands::Query(args) = self.command {
            return args.run().await;
        }

        if let Commands::Discover { action } = self.command {
            return action.run().await;
        }

        if let Commands::Schema { action } = self.command {
            return action.run().await;
        }

        if let Commands::Services { action } = self.command {
            return action.run().await;
        }

        if let Commands::Profiles { action } = self.command {
            return action.run().await;
        }

        if let Commands::Processors { action } = self.command {
            return action.run().await;
        }

        if let Commands::EvalSets { action } = self.command {
            return action.run().await;
        }

        if let Commands::Sourcemaps {
            action:
                SourcemapsAction::Upload {
                    connect,
                    release,
                    bundle,
                    file,
                },
        } = self.command
        {
            use std::io::Read;
            let mut map = String::new();
            const MAX: u64 = 16 * 1024 * 1024;
            std::fs::File::open(&file)
                .with_context(|| format!("opening {}", file.display()))?
                .take(MAX + 1)
                .read_to_string(&mut map)
                .with_context(|| format!("reading {}", file.display()))?;
            anyhow::ensure!(map.len() <= MAX as usize, "source map exceeds 16 MiB");
            connect
                .build_client()?
                .upload_sourcemap()
                .release(release)
                .bundle(bundle)
                .body(map)
                .send()
                .await
                .context("uploading source map")?;
            return Ok(());
        }

        if let Commands::Evals { action } = self.command {
            return action.run().await;
        }

        // The `tenant` group and `whoami` authenticate with a tenant API key
        // (management API / `/api/v1/whoami`), like `discover` and `schema`
        // above — never the instance admin key `admin` uses.
        if let Commands::Tenant { action } = self.command {
            return action.run().await;
        }

        if let Commands::Whoami(connect) = self.command {
            let v = connect.build_client()?.whoami().send().await;
            return query::print_json_response(v.map(|r| r.into_inner()), "whoami");
        }

        if let Commands::Connection(connect) = self.command {
            let v = connect.build_client()?.connection_info().send().await;
            return query::print_json_response(v.map(|r| r.into_inner()), "connection");
        }

        // Custom-registry management authenticates with a tenant API key
        // carrying `schema:write` (the schema API is tenant-scoped), not the
        // instance admin key the other `admin` nouns use.
        if let Commands::Admin {
            action: AdminAction::Schema { action },
        } = self.command
        {
            return action.run().await;
        }

        // Processor management authenticates with a tenant API key carrying
        // `processors:write`, not the instance admin key.
        if let Commands::Admin {
            action: AdminAction::Processors { action },
        } = self.command
        {
            return action.run().await;
        }

        // Eval set management authenticates with a tenant API key carrying
        // `evals:write`, not the instance admin key.
        if let Commands::Admin {
            action: AdminAction::EvalSets { action },
        } = self.command
        {
            return action.run().await;
        }

        if let Commands::Completions { shell } = self.command {
            return completions::generate(shell);
        }

        let config_admin_key = self.try_resolve_admin_key();

        if let Commands::Tui {
            config: tui_config,
            url,
            flight_url,
            api_key,
            admin_key,
            refresh_rate,
            tenant_id,
            dataset_id,
        } = self.command
        {
            let tui_config_admin_key = tui_config.and_then(|path| admin_key_from_config(&path));
            let effective_admin_key = admin_key.or(tui_config_admin_key).or(config_admin_key);
            let refresh = parse_duration(&refresh_rate)?;
            let mut app = crate::tui::app::App::new(
                url,
                flight_url,
                api_key,
                effective_admin_key,
                refresh,
                tenant_id,
                dataset_id,
            );
            return app.run().await;
        }

        // Both admin-authenticated dispatches (Ops and Admin/User below) carry
        // absolute paths (e.g. `/api/v1/ops/...`, `/api/v1/tenants`),
        // so the SDK client base is the router root in both cases, not
        // `{url}/api/v1/...`, which would double-prefix.
        if matches!(self.command, Commands::Ops { .. }) {
            let admin_key = self.resolve_admin_key()?;
            let client = self.bearer_client(&admin_key)?;
            let Commands::Ops { action } = self.command else {
                unreachable!()
            };
            return action.run(&client).await;
        }

        let admin_key = self.resolve_admin_key()?;
        let client = self.bearer_client(&admin_key)?;

        match self.command {
            Commands::Admin { action } => match action {
                AdminAction::Tenant { action } => action.run(&client).await,
                AdminAction::ApiKey { action } => action.run(&client).await,
                AdminAction::Dataset { action } => action.run(&client).await,
                AdminAction::Schema { .. } => unreachable!(),
                AdminAction::Processors { .. } => unreachable!(),
                AdminAction::EvalSets { .. } => unreachable!(),
            },
            Commands::User { action } => action.run(&client).await,
            Commands::Ops { .. } => unreachable!(),
            Commands::Query(_) => unreachable!(),
            Commands::Discover { .. } => unreachable!(),
            Commands::Schema { .. } => unreachable!(),
            Commands::Services { .. } => unreachable!(),
            Commands::Profiles { .. } => unreachable!(),
            Commands::Processors { .. } => unreachable!(),
            Commands::EvalSets { .. } => unreachable!(),
            Commands::Sourcemaps { .. } => unreachable!(),
            Commands::Evals { .. } => unreachable!(),
            Commands::Completions { .. } => unreachable!(),
            Commands::Tui { .. } => unreachable!(),
            Commands::Tenant { .. } => unreachable!(),
            Commands::Whoami(_) => unreachable!(),
            Commands::Connection(_) => unreachable!(),
        }
    }

    /// A SignalDB SDK client authenticated with `admin_key`, rooted at the
    /// router base URL (the generated admin/ops methods carry absolute
    /// paths, so the client base must not add an `/api/v1/...` prefix).
    fn bearer_client(&self, admin_key: &str) -> anyhow::Result<Client> {
        Ok(crate::retry::client_builder(&self.url)
            .bearer(admin_key)
            .build()?)
    }

    fn resolve_admin_key(&self) -> anyhow::Result<String> {
        if let Some(key) = &self.admin_key {
            return Ok(key.clone());
        }

        if let Some(config_path) = &self.config {
            if let Some(key) = admin_key_from_config(config_path) {
                return Ok(key);
            }
            anyhow::bail!("Config file has no admin_api_key under [auth]");
        }

        anyhow::bail!(
            "No admin key provided. Use --admin-key, SIGNALDB_ADMIN_KEY, or --config with [auth] admin_api_key"
        )
    }

    fn try_resolve_admin_key(&self) -> Option<String> {
        if let Some(key) = &self.admin_key {
            return Some(key.clone());
        }
        let config_path = self.config.as_ref()?;
        admin_key_from_config(config_path)
    }
}

/// Read only `[auth].admin_api_key` from a SignalDB config file, without
/// depending on the server's full `Configuration` type — the CLI is a
/// first-class SDK consumer and does not link SignalDB internals.
fn admin_key_from_config(path: &std::path::Path) -> Option<String> {
    #[derive(serde::Deserialize)]
    struct MinimalConfig {
        auth: Option<MinimalAuth>,
    }
    #[derive(serde::Deserialize)]
    struct MinimalAuth {
        admin_api_key: Option<String>,
    }
    let text = std::fs::read_to_string(path).ok()?;
    let cfg: MinimalConfig = toml::from_str(&text).ok()?;
    cfg.auth?.admin_api_key
}

/// Parse a human-readable duration string like "5s", "100ms", "2m".
fn parse_duration(s: &str) -> anyhow::Result<Duration> {
    let s = s.trim();
    if let Some(ms) = s.strip_suffix("ms") {
        let val: u64 = ms
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid duration: {s}"))?;
        return Ok(Duration::from_millis(val));
    }
    if let Some(secs) = s.strip_suffix('s') {
        let val: u64 = secs
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid duration: {s}"))?;
        return Ok(Duration::from_secs(val));
    }
    if let Some(mins) = s.strip_suffix('m') {
        let val: u64 = mins
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid duration: {s}"))?;
        return Ok(Duration::from_secs(val * 60));
    }
    anyhow::bail!("unsupported duration format: {s} (expected e.g. '5s', '100ms', '2m')")
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::discover::ConnectArgs;

    /// Tenant-key connection args for tenant `acme`, dataset `production`.
    pub(crate) fn connect(url: &str) -> ConnectArgs {
        ConnectArgs {
            url: url.to_string(),
            api_key: Some("sk-test".to_string()),
            tenant_id: Some("acme".to_string()),
            dataset_id: Some("production".to_string()),
        }
    }

    /// A fixture file, removed on drop.
    pub(crate) struct TempFile(PathBuf);

    impl TempFile {
        pub(crate) fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    /// Write `contents` to a fresh temp file named `<pid>-<n>-<name>`, so
    /// parallel tests never share one; `name` keeps the extension that picks
    /// the parser.
    pub(crate) fn write_temp(name: &str, contents: &str) -> TempFile {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("signaldb-cli-{}-{n}-{name}", std::process::id()));
        std::fs::write(&path, contents).expect("write fixture");
        TempFile(path)
    }
}

#[cfg(test)]
mod parse_tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
        Cli::try_parse_from(args)
    }

    #[test]
    fn query_requires_a_language_flag() {
        // No flag: clap rejects (exit code 2 at runtime).
        assert!(parse(&["signaldb-cli", "query", "SELECT 1"]).is_err());
    }

    #[test]
    fn query_accepts_exactly_one_language() {
        assert!(parse(&["signaldb-cli", "query", "--sql", "SELECT 1"]).is_ok());
        assert!(parse(&["signaldb-cli", "query", "--promql", "up"]).is_ok());
        assert!(parse(&["signaldb-cli", "query", "--logql", "{x=\"y\"}"]).is_ok());
        assert!(parse(&["signaldb-cli", "query", "--traceql", "{}"]).is_ok());
    }

    #[test]
    fn query_rejects_multiple_languages() {
        assert!(parse(&["signaldb-cli", "query", "--sql", "--promql", "x"]).is_err());
        assert!(parse(&["signaldb-cli", "query", "--sql", "--ir", "x"]).is_err());
    }

    #[test]
    fn ir_needs_no_positional() {
        // --ir reads from --file or stdin, so the positional is optional.
        assert!(parse(&["signaldb-cli", "query", "--ir", "--file", "q.json"]).is_ok());
        assert!(parse(&["signaldb-cli", "query", "--ir"]).is_ok());
    }

    #[test]
    fn evals_upload_takes_a_version_flag_of_its_own() {
        assert!(
            parse(&[
                "signaldb-cli",
                "evals",
                "upload",
                "r.csv",
                "--agent",
                "a",
                "--version",
                "v1",
                "--set",
                "golden",
                "--fail-if",
                "C.mean < 1",
                "--fail-if",
                "C.pass_rate < 1",
            ])
            .is_ok()
        );
        assert!(parse(&["signaldb-cli", "evals", "upload", "r.csv", "--agent", "a"]).is_err());
    }

    #[test]
    fn evals_runs_and_compare_parse() {
        assert!(parse(&["signaldb-cli", "evals", "runs", "--version", "v1", "--json"]).is_ok());
        assert!(
            parse(&[
                "signaldb-cli",
                "evals",
                "compare",
                "latest:v1",
                "run-2",
                "--tools",
                "--limit",
                "10"
            ])
            .is_ok()
        );
        assert!(parse(&["signaldb-cli", "evals", "compare", "run-1"]).is_err());
    }

    #[test]
    fn management_lives_under_admin() {
        assert!(parse(&["signaldb-cli", "admin", "tenant", "list"]).is_ok());
        assert!(parse(&["signaldb-cli", "admin", "api-key", "list", "acme"]).is_ok());
        assert!(parse(&["signaldb-cli", "admin", "dataset", "list", "acme"]).is_ok());
    }

    #[test]
    fn schema_lookup_lives_under_schema() {
        assert!(parse(&["signaldb-cli", "schema", "registry", "list"]).is_ok());
        assert!(
            parse(&[
                "signaldb-cli",
                "schema",
                "registry",
                "get",
                "otel",
                "1.43.0"
            ])
            .is_ok()
        );
        assert!(parse(&["signaldb-cli", "schema", "attribute", "get", "k8s.pod.uid"]).is_ok());
        assert!(parse(&["signaldb-cli", "schema", "attribute", "search", "k8s."]).is_ok());
        assert!(parse(&["signaldb-cli", "schema", "entity", "get", "k8s.pod"]).is_ok());
        assert!(parse(&["signaldb-cli", "schema", "entity", "search", "k8s."]).is_ok());
        assert!(
            parse(&[
                "signaldb-cli",
                "schema",
                "metric",
                "get",
                "k8s.pod.cpu.time"
            ])
            .is_ok()
        );
        assert!(parse(&["signaldb-cli", "schema", "metric", "search", "k8s."]).is_ok());
        // `schema` requires a noun and a verb.
        assert!(parse(&["signaldb-cli", "schema"]).is_err());
        assert!(parse(&["signaldb-cli", "schema", "attribute"]).is_err());
    }

    #[test]
    fn custom_registry_management_lives_under_admin() {
        assert!(
            parse(&[
                "signaldb-cli",
                "admin",
                "schema",
                "create",
                "--file",
                "conventions.yaml"
            ])
            .is_ok()
        );
        assert!(
            parse(&[
                "signaldb-cli",
                "admin",
                "schema",
                "replace",
                "acme",
                "1.0.0",
                "--file",
                "conventions.json"
            ])
            .is_ok()
        );
        assert!(parse(&["signaldb-cli", "admin", "schema", "delete", "acme", "1.0.0"]).is_ok());
        assert!(
            parse(&[
                "signaldb-cli",
                "admin",
                "schema",
                "validate",
                "--file",
                "conventions.yaml"
            ])
            .is_ok()
        );
        // Mutations are not reachable from the read-only `schema` group.
        assert!(parse(&["signaldb-cli", "schema", "create", "--file", "x.yaml"]).is_err());
    }

    #[test]
    fn ops_compact_subcommands_parse() {
        assert!(parse(&["signaldb-cli", "ops", "compact", "run"]).is_ok());
        assert!(parse(&["signaldb-cli", "ops", "compact", "status"]).is_ok());
        assert!(parse(&["signaldb-cli", "ops", "compact", "dry-run"]).is_ok());
        // `ops` requires a subcommand.
        assert!(parse(&["signaldb-cli", "ops"]).is_err());
    }

    #[test]
    fn old_top_level_management_commands_are_gone() {
        // BREAKING (post-1.0): tenant/api-key/dataset moved under `admin`.
        assert!(parse(&["signaldb-cli", "tenant", "list"]).is_err());
        assert!(parse(&["signaldb-cli", "api-key", "list", "acme"]).is_err());
        assert!(parse(&["signaldb-cli", "dataset", "list", "acme"]).is_err());
    }

    #[tokio::test]
    async fn sourcemaps_upload_sends_the_file_with_dataset_credentials() {
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/api/v1/sourcemaps")
            .match_header("authorization", "Bearer sk-test")
            .match_header("x-tenant-id", "acme")
            .match_header("x-dataset-id", "prod")
            .match_query(mockito::Matcher::AllOf(vec![
                mockito::Matcher::UrlEncoded("release".into(), "r1".into()),
                mockito::Matcher::UrlEncoded("bundle".into(), "/app.js".into()),
            ]))
            .match_body(include_str!("../../tests/fixtures/app.js.map"))
            .with_status(204)
            .create_async()
            .await;
        parse(&[
            "signaldb-cli",
            "sourcemaps",
            "upload",
            "--url",
            &server.url(),
            "--api-key",
            "sk-test",
            "--tenant-id",
            "acme",
            "--dataset-id",
            "prod",
            "--release",
            "r1",
            "--bundle",
            "/app.js",
            concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/app.js.map"),
        ])
        .unwrap()
        .run()
        .await
        .unwrap();
        mock.assert_async().await;
    }

    // Regression: the admin client base URL is the router root, so the generated
    // methods' absolute paths hit `/api/v1/tenants` — not a
    // double-prefixed `/api/v1/tenants/api/v1/tenants`.
    #[tokio::test]
    async fn admin_client_uses_root_base_and_absolute_paths() {
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("GET", "/api/v1/tenants")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(r#"{"tenants":[]}"#)
            .create_async()
            .await;

        // The admin dispatch configures the client with the router root.
        let client = signaldb_sdk::ClientBuilder::new(server.url())
            .build()
            .unwrap();
        // The request must reach `/api/v1/tenants`; a
        // double-prefixed URL would miss the mock and fail the assertion below.
        let _ = client.list_tenants().send().await;
        mock.assert_async().await;
    }
}

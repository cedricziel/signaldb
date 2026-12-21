mod tempopb;

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "xtask", about = "SignalDB code generation tooling")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Generate code from the OpenAPI spec
    Generate,
    /// Check that generated code is up-to-date (for CI)
    Check,
    /// Vendor the OpenTelemetry semantic-conventions model at the version
    /// pinned by `common::self_monitoring::SEMCONV_SCHEMA_URL` into
    /// `vendor/otel-semconv/`.
    VendorSemconv {
        /// Override the semconv version (defaults to the self-monitoring pin).
        #[arg(long)]
        version: Option<String>,
    },
    /// Vendor the OpenTelemetry GenAI semantic-conventions model at a pinned
    /// commit into `vendor/otel-semconv-genai/` (upstream has no release tag).
    VendorSemconvGenai {
        /// Full commit SHA of `open-telemetry/semantic-conventions-genai`.
        commit: String,
    },
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::Generate => generate(false),
        Command::Check => generate(true),
        Command::VendorSemconv { version } => vendor_semconv(version),
        Command::VendorSemconvGenai { commit } => vendor_semconv_genai(&commit),
    }
}

/// The semconv version SignalDB's self-monitoring telemetry claims, read
/// textually from `common` so xtask does not have to link the workspace.
fn pinned_semconv_version(root: &Path) -> Result<String> {
    let path = root.join("src/common/src/self_monitoring/mod.rs");
    let src =
        std::fs::read_to_string(&path).with_context(|| format!("reading {}", path.display()))?;
    const PREFIX: &str = "https://opentelemetry.io/schemas/";
    let line = src
        .lines()
        .find(|l| l.contains("SEMCONV_SCHEMA_URL") && l.contains(PREFIX))
        .context("SEMCONV_SCHEMA_URL not found in common::self_monitoring")?;
    let start = line.find(PREFIX).context("schema url prefix")? + PREFIX.len();
    let version: String = line[start..]
        .chars()
        .take_while(|c| c.is_ascii_digit() || *c == '.')
        .collect();
    if version.is_empty() {
        anyhow::bail!("could not parse a version out of {line:?}");
    }
    Ok(version)
}

/// Clone `open-telemetry/semantic-conventions` at `v<version>` and vendor its
/// `model/` tree into `vendor/otel-semconv/<version>/`. The bundled `otel`
/// schema registry is built from this tree; a unit test in `common` keeps
/// VERSION equal to the self-monitoring pin.
fn vendor_semconv(version: Option<String>) -> Result<()> {
    let root = project_root();
    let version = match version {
        Some(v) => v,
        None => pinned_semconv_version(&root)?,
    };
    let readme = format!(
        "# Vendored OpenTelemetry semantic conventions\n\n\
         `{version}/model/` is a verbatim copy of `model/` from\n\
         https://github.com/open-telemetry/semantic-conventions at tag `v{version}`\n\
         (Apache-2.0, see `{version}/LICENSE`). It is the source of the bundled\n\
         `otel` schema registry. Do not edit by hand — regenerate with\n\
         `cargo xtask vendor-semconv` after bumping\n\
         `common::self_monitoring::SEMCONV_SCHEMA_URL`.\n"
    );
    vendor_model(
        "https://github.com/open-telemetry/semantic-conventions",
        &format!("v{version}"),
        &root.join("vendor/otel-semconv"),
        &version,
        &readme,
    )
}

/// Vendor `open-telemetry/semantic-conventions-genai` at a full commit SHA
/// into `vendor/otel-semconv-genai/<sha>/` (the bundled `otel-genai` schema
/// registry) and repin `otel/registry-genai/manifest.yaml` to it.
fn vendor_semconv_genai(commit: &str) -> Result<()> {
    if commit.len() != 40 || !commit.chars().all(|c| c.is_ascii_hexdigit()) {
        anyhow::bail!("expected a full 40-character commit SHA, got {commit:?}");
    }
    const REPO: &str = "https://github.com/open-telemetry/semantic-conventions-genai";
    let root = project_root();
    let readme = format!(
        "# Vendored OpenTelemetry GenAI semantic conventions\n\n\
         `{commit}/model/` is a verbatim copy of `model/` from\n\
         {REPO} at commit `{commit}`\n\
         (Apache-2.0, see `{commit}/LICENSE`). It is the source of the bundled\n\
         `otel-genai` schema registry. Do not edit by hand — regenerate with\n\
         `cargo xtask vendor-semconv-genai <commit>`.\n"
    );
    vendor_model(
        REPO,
        commit,
        &root.join("vendor/otel-semconv-genai"),
        commit,
        &readme,
    )?;

    let manifest = root.join("otel/registry-genai/manifest.yaml");
    let text = std::fs::read_to_string(&manifest)
        .with_context(|| format!("reading {}", manifest.display()))?;
    let pin = format!("{REPO}.git@");
    let start = text
        .find(&pin)
        .with_context(|| format!("no `{pin}` dependency in {}", manifest.display()))?
        + pin.len();
    let end = start
        + text[start..]
            .find('[')
            .context("dependency registry_path has no `[model]` suffix")?;
    std::fs::write(
        &manifest,
        format!("{}{commit}{}", &text[..start], &text[end..]),
    )?;
    Ok(())
}

/// Shallow-fetch `url` at `rev` and replace `dest_root` with its `model/` tree
/// (under `dest_root/<version>/`) plus LICENSE, a `VERSION` file holding
/// `version`, and `readme`.
fn vendor_model(url: &str, rev: &str, dest_root: &Path, version: &str, readme: &str) -> Result<()> {
    let tmp = shallow_checkout(url, rev)?;
    // Replace any previously vendored vintage wholesale.
    if dest_root.exists() {
        std::fs::remove_dir_all(dest_root)
            .with_context(|| format!("clearing {}", dest_root.display()))?;
    }
    let dest = dest_root.join(version);
    copy_tree(&tmp.join("model"), &dest.join("model"))?;
    std::fs::copy(tmp.join("LICENSE"), dest.join("LICENSE")).context("copying LICENSE")?;
    std::fs::write(dest_root.join("VERSION"), format!("{version}\n"))?;
    std::fs::write(dest_root.join("README.md"), readme)?;
    let _ = std::fs::remove_dir_all(&tmp);
    let files = collect_files(&dest.join("model"))?.len();
    eprintln!("  VENDORED {url} @ {rev} ({files} model files)");
    Ok(())
}

/// Fetch `rev` (a tag or a full commit SHA) of `url` at depth 1 into a fresh
/// temporary directory and return its path.
fn shallow_checkout(url: &str, rev: &str) -> Result<PathBuf> {
    let tmp = std::env::temp_dir().join(format!("signaldb-vendor-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp)?;
    let git = |args: &[&str]| -> Result<()> {
        let status = std::process::Command::new("git")
            .arg("-C")
            .arg(&tmp)
            .args(args)
            .status()
            .with_context(|| format!("running git {}", args.join(" ")))?;
        if !status.success() {
            anyhow::bail!("git {} failed", args.join(" "));
        }
        Ok(())
    };
    git(&["init", "--quiet"])?;
    git(&["fetch", "--quiet", "--depth", "1", url, rev])?;
    git(&["checkout", "--quiet", "FETCH_HEAD"])?;
    Ok(tmp)
}

/// Recursively copy `src` into `dst` (created if missing).
fn copy_tree(src: &Path, dst: &Path) -> Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src).with_context(|| format!("reading {}", src.display()))? {
        let entry = entry?;
        let target = dst.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_tree(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), &target)?;
        }
    }
    Ok(())
}

fn project_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask must be inside the workspace")
        .to_path_buf()
}

fn generate(check_only: bool) -> Result<()> {
    let root = project_root();
    // The spec itself is emitted from the router's code-first annotations by the
    // golden test in `router::openapi` (UPDATE_OPENAPI=1 cargo test -p router).
    // xtask consumes that committed spec to generate the downstream clients.
    let spec_json = std::fs::read_to_string(root.join("api/signaldb-api.json"))
        .context("reading api/signaldb-api.json (run UPDATE_OPENAPI=1 cargo test -p router)")?;
    let json_value: serde_json::Value =
        serde_json::from_str(&spec_json).context("parsing api/signaldb-api.json")?;

    // --- signaldb-sdk client (progenitor, Rust) ---
    let sdk_client = generate_sdk_client(&json_value)?;
    write_or_check(
        &root.join("src/signaldb-sdk/src/generated.rs"),
        &sdk_client,
        check_only,
    )?;

    // --- UI TypeScript client (@hey-api/openapi-ts) ---
    generate_ts_client(&root, check_only)?;

    // --- tempo-api protobuf bindings (tonic-prost-build) ---
    // Lives here rather than in a build script: a build script may only write
    // to OUT_DIR, and this writes committed files. See xtask/src/tempopb.rs.
    tempopb::generate(&root, check_only, write_or_check)?;

    if check_only {
        eprintln!("All generated files are up-to-date.");
    } else {
        eprintln!("Code generation complete.");
    }
    Ok(())
}

/// Generate a full HTTP client from the OpenAPI spec using progenitor.
///
/// The spec is emitted by utoipa as OpenAPI 3.1, but progenitor parses via the
/// `openapiv3` crate, which targets 3.0. The incompatibilities our schemas
/// hit are both 3.1's nullable encodings: `"type": ["string", "null"]`, and
/// `"oneOf": [{"type": "null"}, {...}]` (utoipa's shape for `Option<$ref>`
/// fields), so `downconvert_nullable_types` rewrites both to 3.0's
/// `"nullable": true` form before handing the spec to progenitor. The served
/// spec and the checked-in `signaldb-api.json` stay 3.1; this rewrite is
/// progenitor-input only.
/// `IrMatch.spansets` key order is significant (it orders each row's
/// `spansets` column); the generated `HashMap` would lose it, so the SDK's
/// hand-written `src/signaldb-sdk/src/ir.rs` stands in for the generated type.
const IR_MATCH_SCHEMA: &str = "IrMatch";
const IR_MATCH_REPLACEMENT: &str = "crate::ir::IrMatch";

fn generate_sdk_client(spec: &serde_json::Value) -> Result<String> {
    // `OPERATIONS`: every operation id in the OpenAPI document, alphabetized.
    // This is the manifest `client-surface-parity`'s whole-SDK check iterates
    // (design D3) — deriving it here, in the same run that emits the
    // generated client methods, keeps it from drifting out of sync with what
    // progenitor actually generated. Extracted from the original (still
    // 3.1-shaped) spec, before it is cloned, downconverted, and moved into
    // `openapiv3::OpenAPI` below — operationId strings are untouched by that
    // conversion either way.
    let mut operation_ids = extract_operation_ids(spec);
    operation_ids.sort();
    operation_ids.dedup();

    // A renamed schema would make the replacement a silent no-op.
    if spec
        .pointer(&format!("/components/schemas/{IR_MATCH_SCHEMA}"))
        .is_none()
    {
        anyhow::bail!(
            "the spec has no `{IR_MATCH_SCHEMA}` schema to replace with `{IR_MATCH_REPLACEMENT}`"
        );
    }

    let mut spec = spec.clone();
    homogenize_error_response_bodies(&mut spec);
    homogenize_success_response_bodies(&mut spec);
    downconvert_nullable_types(&mut spec);
    // progenitor/openapiv3 only accept a 3.0.x version string.
    if let Some(obj) = spec.as_object_mut() {
        obj.insert(
            "openapi".to_string(),
            serde_json::Value::String("3.0.3".to_string()),
        );
    }
    let openapi: openapiv3::OpenAPI =
        serde_json::from_value(spec).context("parsing spec as openapiv3::OpenAPI")?;

    let mut settings = progenitor::GenerationSettings::default();
    settings
        .with_interface(progenitor::InterfaceStyle::Builder)
        .with_tag(progenitor::TagStyle::Merged)
        // The retry policy rides along as progenitor's "inner" value
        // (`Client::new(baseurl, policy)` / `new_with_client(.., policy)`;
        // reachable via `ClientInfo::inner()`), and the hand-written
        // `impl ClientHooks<RetryPolicy> for Client` in
        // `src/signaldb-sdk/src/retry.rs` overrides `exec` for every
        // generated operation through progenitor's documented auto-ref
        // specialization (the generated code only implements the hooks for
        // `&Client`). No post-processing of progenitor's output is needed;
        // `signaldb-sdk/tests/retry.rs` guards both halves.
        .with_inner_type(quote::quote!(crate::retry::RetryPolicy))
        .with_replacement(IR_MATCH_SCHEMA, IR_MATCH_REPLACEMENT, std::iter::empty());

    let generator =
        progenitor::Generator::build(&settings, &openapi).context("building SDK generator")?;
    let tokens = generator.generate_sdk().into_stream();
    let ast: syn::File = syn::parse2(tokens).context("parsing progenitor output as syn::File")?;
    let code = prettyplease::unparse(&ast);

    let mut formatted = run_rustfmt(&code)?;
    if !formatted.contains(IR_MATCH_REPLACEMENT) {
        anyhow::bail!("the generated SDK does not use `{IR_MATCH_REPLACEMENT}`");
    }

    let operations_const = format!(
        "/// Every operation id declared in the OpenAPI document, alphabetized.\n\
         /// Regenerated by `cargo xtask generate`; see `client-surface-parity`.\n\
         pub const OPERATIONS: &[&str] = &[\n{}\n];\n",
        operation_ids
            .iter()
            .map(|id| format!("    {id:?},"))
            .collect::<Vec<_>>()
            .join("\n")
    );
    formatted.push('\n');
    formatted.push_str(&operations_const);

    Ok(format!("{SDK_GENERATED_HEADER}\n{formatted}"))
}

/// Header written above the generated SDK client.
const SDK_GENERATED_HEADER: &str = "\
// This file is generated by `cargo xtask generate`. Do not edit.
//
// The client's inner value is `crate::retry::RetryPolicy`; the retry-aware
// `ClientHooks::exec` override lives in `src/signaldb-sdk/src/retry.rs`
// (`impl ClientHooks<RetryPolicy> for Client`), which takes precedence over
// the empty `for &Client` impl below by auto-ref specialization.
";

/// Progenitor cannot express an operation whose non-2xx responses use more
/// than one distinct body type (it asserts `response_types.len() <= 1` while
/// building the method signature — see `extract_responses` in
/// `progenitor-impl`, which has a `TODO` acknowledging this: a real fix needs
/// an enum type for the mixed case). SignalDB's rate-limit rejection
/// (`components.responses.RateLimited`, body `ApiErrorBody`) is injected by
/// router middleware ahead of the handler, so on an operation whose other
/// errors were untyped (or typed as something else, e.g. `ManageError`,
/// `SchemaError`) before this change, the newly declared `429` body would
/// either be the operation's first-ever typed error (flipping its SDK error
/// type from `()` to something concrete) or a second, different type — both
/// change the generated method's `Result<_, Error<E>>` signature in a way
/// that breaks existing hand-written callers (`mcp-server`, `signaldb-cli`)
/// built against the pre-existing `E`.
///
/// To keep every operation's progenitor-visible error type exactly what it
/// was before this change, this always strips the `429` response's `content`
/// (keeping `description`/`headers`) *unless* the operation's other non-2xx
/// responses already agree on one type — in which case the `429` is
/// retargeted to reuse that same type instead of being stripped, since
/// existing callers already handle it and adding another response that
/// produces the same `E` changes nothing about the method's signature.
/// Operations whose non-`429` errors are already heterogeneous (not
/// something this change introduces) fall back to stripping every non-2xx
/// body. Progenitor-input only; the served spec, `api/signaldb-api.json`,
/// and the TypeScript client (no such limitation) keep full fidelity.
fn homogenize_error_response_bodies(spec: &mut serde_json::Value) {
    let components_responses = spec
        .pointer("/components/responses")
        .cloned()
        .unwrap_or(serde_json::Value::Null);

    let Some(paths) = spec.get_mut("paths").and_then(|p| p.as_object_mut()) else {
        return;
    };
    for path_item in paths.values_mut() {
        let Some(path_obj) = path_item.as_object_mut() else {
            continue;
        };
        for operation in path_obj.values_mut() {
            let Some(responses) = operation
                .get_mut("responses")
                .and_then(|r| r.as_object_mut())
            else {
                continue;
            };
            if !responses.contains_key("429") {
                continue;
            }

            let other_statuses: Vec<String> = responses
                .keys()
                .filter(|status| {
                    *status != "429"
                        && status
                            .parse::<u16>()
                            .is_ok_and(|code| !(200..300).contains(&code))
                })
                .cloned()
                .collect();

            let other_keys: Vec<Option<String>> = other_statuses
                .iter()
                .map(|status| {
                    response_content_schema_key(&responses[status], &components_responses)
                })
                .collect();
            let other_homogeneous = other_keys.windows(2).all(|w| w[0] == w[1]);

            if !other_statuses.is_empty() && other_homogeneous {
                // Reuse the other errors' shared type for `429` too, so
                // existing callers of this operation (already handling that
                // `E`) see no signature change.
                let dominant_content = responses
                    .get(&other_statuses[0])
                    .and_then(|r| resolve_response(r, &components_responses))
                    .and_then(|resolved| resolved.get("content").cloned());
                let rl = responses.get_mut("429").expect("checked above");
                match dominant_content {
                    Some(content) => retarget_response_content(rl, content, &components_responses),
                    None => strip_response_body_keep_headers(rl, &components_responses),
                }
                continue;
            }

            if !other_statuses.is_empty() {
                // Heterogeneity this change didn't introduce; fall back to
                // the lossy-but-safe strip of every non-2xx body so
                // progenitor at least builds.
                for status in &other_statuses {
                    if let Some(resp) = responses.get_mut(status) {
                        strip_response_body_keep_headers(resp, &components_responses);
                    }
                }
            }

            // No other non-2xx responses existed before `429` was added:
            // strip its body so the operation's error type stays `()`,
            // exactly as it was before this change.
            let rl = responses.get_mut("429").expect("checked above");
            strip_response_body_keep_headers(rl, &components_responses);
        }
    }
}

/// Progenitor also asserts a single distinct 2xx response type, so an
/// operation answering e.g. `200` with a body and `204` with none (`DELETE
/// /ui/session`) cannot be generated. Such an operation keeps only status
/// and description for its 2xx responses in the progenitor input, so the
/// Rust SDK method returns `ResponseValue<()>`; the served spec and the
/// TypeScript client keep the typed body.
fn homogenize_success_response_bodies(spec: &mut serde_json::Value) {
    let components_responses = spec
        .pointer("/components/responses")
        .cloned()
        .unwrap_or(serde_json::Value::Null);
    let Some(paths) = spec.get_mut("paths").and_then(|p| p.as_object_mut()) else {
        return;
    };
    for operation in paths
        .values_mut()
        .filter_map(|item| item.as_object_mut())
        .flat_map(|item| item.values_mut())
    {
        let Some(responses) = operation
            .get_mut("responses")
            .and_then(|r| r.as_object_mut())
        else {
            continue;
        };
        let is_success = |status: &String| status.starts_with('2');
        let keys: Vec<Option<String>> = responses
            .iter()
            .filter(|(status, _)| is_success(status))
            .map(|(_, r)| response_content_schema_key(r, &components_responses))
            .collect();
        if keys.windows(2).all(|w| w[0] == w[1]) {
            continue;
        }
        for (status, response) in responses.iter_mut() {
            if is_success(status) {
                strip_response_body_keep_headers(response, &components_responses);
            }
        }
    }
}

/// A comparable identity for a response's `application/json` body schema:
/// the schema's `$ref` when present, else its full JSON text, else `None`
/// when the response has no body. Resolves one level of `$ref` to
/// `components.responses.*` first, since utoipa emits shared responses (like
/// `RateLimited`) that way.
fn response_content_schema_key(
    response: &serde_json::Value,
    components_responses: &serde_json::Value,
) -> Option<String> {
    let resolved = resolve_response(response, components_responses)?;
    let schema = resolved.pointer("/content/application~1json/schema")?;
    Some(
        schema
            .get("$ref")
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .unwrap_or_else(|| schema.to_string()),
    )
}

/// Resolve one level of `$ref` against `components.responses`; otherwise
/// return the response object as-is.
fn resolve_response<'a>(
    response: &'a serde_json::Value,
    components_responses: &'a serde_json::Value,
) -> Option<&'a serde_json::Value> {
    match response.get("$ref").and_then(|v| v.as_str()) {
        Some(r) => {
            let name = r.rsplit('/').next()?;
            components_responses.get(name)
        }
        None => Some(response),
    }
}

/// Replace `response` with an inline object carrying only `description` and
/// `headers` (no `content`), resolving one level of `$ref` first.
fn strip_response_body_keep_headers(
    response: &mut serde_json::Value,
    components_responses: &serde_json::Value,
) {
    if let Some(resolved) = resolve_response(response, components_responses) {
        *response = resolved.clone();
    }
    if let Some(obj) = response.as_object_mut() {
        obj.remove("content");
    }
}

/// Replace `response`'s `content` field with `content` (typically another
/// response's, so the two now agree on a body type for progenitor), keeping
/// `response`'s own `description` and `headers` (resolving one level of
/// `$ref` first, since `response` may be a bare `$ref` to a shared
/// component like `RateLimited`).
fn retarget_response_content(
    response: &mut serde_json::Value,
    content: serde_json::Value,
    components_responses: &serde_json::Value,
) {
    if let Some(resolved) = resolve_response(response, components_responses) {
        *response = resolved.clone();
    }
    if let Some(obj) = response.as_object_mut() {
        obj.insert("content".to_string(), content);
    }
}

/// Walks `spec["paths"]`, collecting the `operationId` of every HTTP-method
/// operation object under every path.
fn extract_operation_ids(spec: &serde_json::Value) -> Vec<String> {
    const METHODS: &[&str] = &[
        "get", "post", "put", "delete", "patch", "head", "options", "trace",
    ];
    let mut ids = Vec::new();
    if let Some(paths) = spec.get("paths").and_then(|p| p.as_object()) {
        for path_item in paths.values() {
            let Some(path_item) = path_item.as_object() else {
                continue;
            };
            for method in METHODS {
                if let Some(operation_id) = path_item
                    .get(*method)
                    .and_then(|op| op.get("operationId"))
                    .and_then(|id| id.as_str())
                {
                    ids.push(operation_id.to_string());
                }
            }
        }
    }
    ids
}

/// Recursively rewrite OpenAPI 3.1 nullable encodings into the 3.0 form that
/// the `openapiv3` crate (and thus progenitor) understands. Two shapes:
///
/// - `"type": ["string", "null"]` becomes `"type": "string", "nullable":
///   true` (a single-element `"type": ["string"]` unwraps to `"type":
///   "string"` with no `nullable`).
/// - `"oneOf": [{"type": "null"}, {"$ref": "...", ...}]` (utoipa's encoding
///   for `Option<SomeStruct>`, where the non-null branch is a `$ref` rather
///   than an inline `type`) becomes `"nullable": true` plus either the
///   non-null branch's fields merged directly onto this object (when it has
///   no `$ref` of its own), or — when it does — the `$ref` wrapped in
///   `"allOf": [{"$ref": ...}]` with any other sibling fields (e.g.
///   `description`) merged onto the outer object instead. `$ref` cannot
///   carry sibling keywords in OpenAPI 3.0: `openapiv3::ReferenceOr`'s
///   untagged deserialization matches any object containing a `$ref` key as
///   a bare reference first, silently discarding siblings, so a flattened
///   `{"$ref": ..., "nullable": true}` would parse back with `nullable`
///   dropped and progenitor/typify would emit a non-`Option` field instead
///   of `Option<T>`. Progenitor's schema converter also has no 3.1
///   `oneOf`-with-null-branch handling and panics (`not yet implemented:
///   invalid type: null`) on the raw form.
fn downconvert_nullable_types(value: &mut serde_json::Value) {
    if let serde_json::Value::Object(map) = value
        && let Some(serde_json::Value::Array(variants)) = map.get("oneOf")
        && variants.len() == 2
    {
        let null_index = variants.iter().position(|v| {
            v.as_object()
                .and_then(|o| o.get("type"))
                .and_then(|t| t.as_str())
                == Some("null")
        });
        if let Some(null_index) = null_index {
            let other = variants[1 - null_index].clone();
            if let Some(other_obj) = other.as_object() {
                let mut other_obj = other_obj.clone();
                map.remove("oneOf");
                if let Some(reference) = other_obj.remove("$ref") {
                    map.insert(
                        "allOf".to_string(),
                        serde_json::Value::Array(vec![serde_json::json!({ "$ref": reference })]),
                    );
                }
                for (k, v) in other_obj {
                    map.insert(k, v);
                }
                map.insert("nullable".to_string(), serde_json::Value::Bool(true));
            }
        }
    }
    match value {
        serde_json::Value::Object(map) => {
            if let Some(serde_json::Value::Array(types)) = map.get("type") {
                let mut non_null: Vec<String> = Vec::new();
                let mut has_null = false;
                for t in types {
                    match t.as_str() {
                        Some("null") => has_null = true,
                        Some(other) => non_null.push(other.to_string()),
                        None => {}
                    }
                }
                if non_null.len() == 1 {
                    map.insert(
                        "type".to_string(),
                        serde_json::Value::String(non_null.remove(0)),
                    );
                    if has_null {
                        map.insert("nullable".to_string(), serde_json::Value::Bool(true));
                    }
                }
            }
            for v in map.values_mut() {
                downconvert_nullable_types(v);
            }
        }
        serde_json::Value::Array(arr) => {
            for v in arr {
                downconvert_nullable_types(v);
            }
        }
        _ => {}
    }
}

/// Generate (or verify) the UI's TypeScript client from the OpenAPI spec using
/// `@hey-api/openapi-ts` (config in src/ui/openapi-ts.config.ts). In check mode
/// the client is regenerated into a temp directory and compared against the
/// committed output, so a stale client fails CI without mutating the tree.
fn generate_ts_client(root: &Path, check_only: bool) -> Result<()> {
    let out_rel = "src/ui/src/api/gen";
    let committed = root.join(out_rel);

    if check_only {
        let tmp = std::env::temp_dir().join(format!("signaldb-ts-gen-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        run_openapi_ts(root, Some(&tmp))?;
        let equal = dirs_equal(&tmp, &committed)?;
        let _ = std::fs::remove_dir_all(&tmp);
        if !equal {
            anyhow::bail!(
                "Generated code is out of date: {out_rel}\nRun `cargo xtask generate` to update."
            );
        }
        eprintln!("  OK  {out_rel}");
    } else {
        run_openapi_ts(root, None)?;
        eprintln!("  GEN {out_rel}");
    }
    Ok(())
}

/// Checks that `pnpm install` has populated what
/// `pnpm --filter signaldb-ui exec openapi-ts` relies on to find and run the
/// `openapi-ts` binary: the workspace-root `node_modules` (populated for
/// every package), `signaldb-ui`'s own `node_modules`, and the `openapi-ts`
/// binary entry itself (`node_modules/.bin/openapi-ts`) — verified by
/// installing into a scratch worktree and checking `.bin/openapi-ts` only
/// appears under `signaldb-ui`'s `node_modules`, not the workspace root. A
/// fresh worktree has none of these, and a partial or interrupted install can
/// leave both directories in place without the binary entry; either way,
/// running `openapi-ts` anyway produces pnpm's opaque
/// `ERR_PNPM_RECURSIVE_EXEC_FIRST_FAIL`, so this fails fast with a plain,
/// actionable message instead. Takes the three paths explicitly so it is
/// testable against fixture paths without touching the filesystem.
fn check_ts_deps_installed(
    root_node_modules: &Path,
    ui_node_modules: &Path,
    openapi_ts_bin: &Path,
) -> Result<()> {
    if root_node_modules.is_dir() && ui_node_modules.is_dir() && openapi_ts_bin.is_file() {
        return Ok(());
    }
    let missing = if !root_node_modules.is_dir() {
        root_node_modules
    } else if !ui_node_modules.is_dir() {
        ui_node_modules
    } else {
        openapi_ts_bin
    };
    anyhow::bail!(
        "the TypeScript client generator (`openapi-ts`) isn't installed: {} is missing.\n\
         Run `pnpm install --frozen-lockfile` at the repository root, then retry `cargo xtask generate`.",
        missing.display()
    );
}

/// Invoke `@hey-api/openapi-ts` via pnpm in the signaldb-ui package. When
/// `output` is set it overrides the config's output directory (used for the
/// check-mode temp comparison).
fn run_openapi_ts(root: &Path, output: Option<&Path>) -> Result<()> {
    let ui_node_modules = root.join("src/ui/node_modules");
    if let Err(err) = check_ts_deps_installed(
        &root.join("node_modules"),
        &ui_node_modules,
        &ui_node_modules.join(".bin/openapi-ts"),
    ) {
        // Print a plain, actionable message and exit directly rather than
        // returning the error: bubbling it through `main`'s `Result` return
        // would print a Rust backtrace (RUST_BACKTRACE=1 by default via
        // `.cargo/config.toml`) for what is a user-fixable setup problem,
        // not an internal error.
        eprintln!("error: {err}");
        std::process::exit(1);
    }

    let mut cmd = std::process::Command::new("pnpm");
    cmd.current_dir(root)
        .args(["--filter", "signaldb-ui", "exec", "openapi-ts"]);
    if let Some(out) = output {
        cmd.arg("-o").arg(out);
    }
    let status = cmd
        .status()
        .context("running `pnpm --filter signaldb-ui exec openapi-ts` (is pnpm installed and `pnpm install` run?)")?;
    if !status.success() {
        anyhow::bail!("openapi-ts exited with status {status}");
    }
    Ok(())
}

/// Recursively compare two directory trees for identical relative file sets and
/// byte-identical contents.
fn dirs_equal(a: &Path, b: &Path) -> Result<bool> {
    let mut files_a = collect_files(a)?;
    let mut files_b = collect_files(b)?;
    files_a.sort();
    files_b.sort();
    if files_a != files_b {
        return Ok(false);
    }
    for rel in &files_a {
        if std::fs::read(a.join(rel))? != std::fs::read(b.join(rel))? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Collect file paths under `dir`, relative to it, recursing into subdirectories.
fn collect_files(dir: &Path) -> Result<Vec<PathBuf>> {
    fn walk(base: &Path, dir: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
        for entry in std::fs::read_dir(dir)? {
            let path = entry?.path();
            if path.is_dir() {
                walk(base, &path, out)?;
            } else {
                out.push(path.strip_prefix(base)?.to_path_buf());
            }
        }
        Ok(())
    }
    let mut out = Vec::new();
    walk(dir, dir, &mut out)?;
    Ok(out)
}

/// Run `rustfmt` on a Rust source string, returning the formatted output.
fn run_rustfmt(code: &str) -> Result<String> {
    use std::io::Write;
    use std::process::{Command, Stdio};

    let mut child = Command::new("rustfmt")
        .arg("--edition")
        .arg("2024")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("spawning rustfmt (is it installed?)")?;

    child
        .stdin
        .take()
        .context("opening rustfmt stdin")?
        .write_all(code.as_bytes())
        .context("writing to rustfmt stdin")?;

    let output = child.wait_with_output().context("waiting for rustfmt")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        anyhow::bail!("rustfmt failed: {stderr}");
    }

    String::from_utf8(output.stdout).context("rustfmt produced non-UTF-8 output")
}

/// Write content to a file, or in check mode, verify the file matches.
/// The signature of [`write_or_check`], so a generator module can be handed the
/// one implementation rather than duplicating the committed-and-verified
/// contract.
pub type WriteOrCheck = fn(&Path, &str, bool) -> Result<()>;

fn write_or_check(path: &Path, content: &str, check_only: bool) -> Result<()> {
    let rel = path.strip_prefix(project_root()).unwrap_or(path).display();

    if check_only {
        let existing = std::fs::read_to_string(path)
            .with_context(|| format!("reading {rel} (does it exist?)"))?;
        if existing != content {
            anyhow::bail!(
                "Generated code is out of date: {rel}\nRun `cargo xtask generate` to update."
            );
        }
        eprintln!("  OK  {rel}");
    } else {
        std::fs::write(path, content).with_context(|| format!("writing {rel}"))?;
        eprintln!("  GEN {rel}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // Fixture paths drawn from xtask's own tree rather than a tempdir crate:
    // `src/` and `Cargo.toml` always exist in a checkout, and these literal
    // paths do not.
    fn existing_dir() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src")
    }

    fn missing_dir() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("does-not-exist-node-modules-fixture")
    }

    fn existing_file() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml")
    }

    fn missing_file() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("does-not-exist-openapi-ts-fixture")
    }

    #[test]
    fn check_ts_deps_installed_ok_when_everything_present() {
        let dir = existing_dir();
        let bin = existing_file();
        assert!(check_ts_deps_installed(&dir, &dir, &bin).is_ok());
    }

    #[test]
    fn check_ts_deps_installed_errors_when_root_missing() {
        let missing = missing_dir();
        let err = check_ts_deps_installed(&missing, &existing_dir(), &existing_file()).unwrap_err();
        let message = err.to_string();
        assert!(
            message.contains(&missing.display().to_string()),
            "error should name the missing root path: {err}"
        );
        assert!(
            message.contains("pnpm install --frozen-lockfile"),
            "error should name the fix: {err}"
        );
    }

    #[test]
    fn check_ts_deps_installed_errors_when_ui_missing() {
        let missing = missing_dir();
        let err = check_ts_deps_installed(&existing_dir(), &missing, &existing_file()).unwrap_err();
        let message = err.to_string();
        assert!(
            message.contains(&missing.display().to_string()),
            "error should name the missing ui path: {err}"
        );
        assert!(
            message.contains("pnpm install --frozen-lockfile"),
            "error should name the fix: {err}"
        );
    }

    #[test]
    fn check_ts_deps_installed_errors_when_binary_missing() {
        let missing = missing_file();
        let err = check_ts_deps_installed(&existing_dir(), &existing_dir(), &missing).unwrap_err();
        let message = err.to_string();
        assert!(
            message.contains(&missing.display().to_string()),
            "error should name the missing binary path: {err}"
        );
        assert!(
            message.contains("pnpm install --frozen-lockfile"),
            "error should name the fix: {err}"
        );
    }

    /// `oneOf: [{type: null}, {$ref: ..., description: ...}]` (utoipa's
    /// encoding of `#[schema(required = true)] Option<SomeRefType>`) must
    /// downconvert to a schema that `openapiv3` actually parses as nullable.
    /// A naive merge (`{$ref, nullable: true}`) looks right as JSON but
    /// `openapiv3::ReferenceOr`'s untagged deserialization matches any
    /// object containing `$ref` as a bare `Reference` first, silently
    /// dropping the sibling `nullable` — so progenitor/typify would still
    /// generate a non-`Option` field. The `$ref` must end up wrapped in
    /// `allOf` instead, which is not itself a `$ref` object and so
    /// deserializes as a full `Schema` with `nullable` intact.
    #[test]
    fn downconvert_nullable_ref_survives_openapiv3_parse() {
        let mut schema = serde_json::json!({
            "oneOf": [
                { "type": "null" },
                {
                    "$ref": "#/components/schemas/OidcLoginConfig",
                    "description": "only present once configured",
                },
            ],
        });
        downconvert_nullable_types(&mut schema);

        assert!(
            schema.get("oneOf").is_none(),
            "oneOf should have been rewritten away: {schema}"
        );
        assert_eq!(
            schema.get("nullable"),
            Some(&serde_json::Value::Bool(true)),
            "schema should be marked nullable: {schema}"
        );

        assert_parses_as_nullable_schema(&schema);
    }

    /// Asserts `schema` round-trips through `openapiv3` as a nullable schema
    /// item (not a bare `$ref`, which can't carry `nullable` at all) — shared
    /// by the `downconvert_nullable_*` tests.
    fn assert_parses_as_nullable_schema(schema: &serde_json::Value) {
        let parsed: openapiv3::ReferenceOr<openapiv3::Schema> =
            serde_json::from_value(schema.clone())
                .unwrap_or_else(|e| panic!("openapiv3 failed to parse {schema}: {e}"));
        let openapiv3::ReferenceOr::Item(parsed) = parsed else {
            panic!("expected a nullable schema item, got a bare $ref: {schema}");
        };
        assert!(
            parsed.schema_data.nullable,
            "openapiv3 dropped `nullable` when parsing {schema}"
        );
    }

    /// `oneOf: [{type: null}, {type: "string", ...}]` (utoipa's encoding of
    /// `Option<String>`-shaped fields with an inline, non-`$ref` schema) must
    /// downconvert by merging the non-null branch's fields directly onto the
    /// outer object plus `nullable: true`, with no `allOf` wrapper (that's
    /// only needed to keep a `$ref`'s siblings from being dropped).
    #[test]
    fn downconvert_nullable_inline_type_merges_onto_object() {
        let mut schema = serde_json::json!({
            "oneOf": [
                { "type": "null" },
                { "type": "string", "description": "a name" },
            ],
        });
        downconvert_nullable_types(&mut schema);

        assert!(
            schema.get("oneOf").is_none(),
            "oneOf should have been rewritten away: {schema}"
        );
        assert!(
            schema.get("allOf").is_none(),
            "inline (non-$ref) branch should not be wrapped in allOf: {schema}"
        );
        assert_eq!(
            schema.get("nullable"),
            Some(&serde_json::Value::Bool(true)),
            "schema should be marked nullable: {schema}"
        );
        assert_eq!(
            schema.get("type"),
            Some(&serde_json::Value::String("string".to_string())),
            "non-null branch's type should be merged onto the object: {schema}"
        );
        assert_eq!(
            schema.get("description"),
            Some(&serde_json::Value::String("a name".to_string())),
            "non-null branch's other fields should be merged onto the object: {schema}"
        );

        assert_parses_as_nullable_schema(&schema);
    }

    /// `oneOf: [{type: null}, {$ref: ...}]` with no sibling keywords on the
    /// `$ref` branch must downconvert to exactly `{allOf: [{$ref: ...}],
    /// nullable: true}` — asserted as a precise shape, not just "parses".
    #[test]
    fn downconvert_nullable_bare_ref_produces_exact_shape() {
        let mut schema = serde_json::json!({
            "oneOf": [
                { "type": "null" },
                { "$ref": "#/components/schemas/Foo" },
            ],
        });
        downconvert_nullable_types(&mut schema);

        assert_eq!(
            schema,
            serde_json::json!({
                "allOf": [{ "$ref": "#/components/schemas/Foo" }],
                "nullable": true,
            }),
            "bare $ref should downconvert to exactly allOf+nullable: {schema}"
        );
    }

    /// When the non-null branch is already `allOf`-shaped (e.g. a `$ref` with
    /// sibling keywords already expressed as `allOf: [{$ref}], description:
    /// ...`), the merge path has no `$ref` key to pull out, so it copies the
    /// branch's fields (including its own `allOf`) directly onto the outer
    /// object as siblings of `nullable`, rather than nesting another `allOf`.
    #[test]
    fn downconvert_nullable_allof_branch_preserves_siblings() {
        let mut schema = serde_json::json!({
            "oneOf": [
                { "type": "null" },
                {
                    "allOf": [{ "$ref": "#/components/schemas/Foo" }],
                    "description": "already allOf-wrapped",
                },
            ],
        });
        downconvert_nullable_types(&mut schema);

        assert!(
            schema.get("oneOf").is_none(),
            "oneOf should have been rewritten away: {schema}"
        );
        assert_eq!(
            schema.get("nullable"),
            Some(&serde_json::Value::Bool(true)),
            "schema should be marked nullable: {schema}"
        );
        assert_eq!(
            schema.get("allOf"),
            Some(&serde_json::json!([{ "$ref": "#/components/schemas/Foo" }])),
            "the branch's own allOf should survive as a sibling of nullable: {schema}"
        );
        assert_eq!(
            schema.get("description"),
            Some(&serde_json::Value::String(
                "already allOf-wrapped".to_string()
            )),
            "other sibling fields should survive alongside allOf and nullable: {schema}"
        );

        assert_parses_as_nullable_schema(&schema);
    }
}

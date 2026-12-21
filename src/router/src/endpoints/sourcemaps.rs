//! Private browser source maps. A bundle URL is an opaque lookup key, never
//! a network target. Only locally shipped UI assets have a filesystem fallback.

mod mapping;
#[cfg(test)]
mod tests;

use super::api_error::{ApiError, ApiErrorBody};
use crate::RouterAppState;
use axum::{
    Router,
    body::Bytes,
    extract::{
        DefaultBodyLimit, Query, State,
        rejection::{BytesRejection, QueryRejection},
    },
    http::StatusCode,
    routing::post,
};
use common::auth::sha256_hex as digest;
use common::auth::{TenantContext, TenantContextExtractor};
use mapping::Map;
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{io::AsyncReadExt, sync::Semaphore};

const LIMIT: usize = 16 * 1024 * 1024;
static DECODERS: Semaphore = Semaphore::const_new(4);

#[derive(Default)]
pub(crate) struct Stores(Mutex<HashMap<String, Arc<dyn ObjectStore>>>);

fn store(state: &RouterAppState, ctx: &TenantContext) -> Option<Arc<dyn ObjectStore>> {
    let config = state
        .config()
        .get_dataset_storage_config(&ctx.tenant_id, &ctx.dataset_id);
    let mut stores = state.map_stores.0.lock().ok()?;
    if let Some(store) = stores.get(&config.dsn) {
        return Some(store.clone());
    }
    let store = common::storage::create_object_store(config).ok()?;
    stores.insert(config.dsn.clone(), store.clone());
    Some(store)
}

fn key(ctx: &TenantContext, release: &str, bundle: &str) -> Path {
    Path::from(format!(
        "sourcemaps/{}/{}/{}/{}.map",
        digest(&ctx.tenant_id),
        digest(&ctx.dataset_id),
        digest(release),
        digest(bundle)
    ))
}

pub fn router() -> Router<RouterAppState> {
    Router::new()
        .route("/sourcemaps", post(upload_sourcemap))
        .layer(DefaultBodyLimit::max(LIMIT))
}

/// Identity of a bundle in the authenticated dataset.
#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in=Query)]
pub struct UploadParams {
    /// Exact service.version of the deployed application.
    pub release: String,
    /// Absolute HTTP(S) URL or root-relative bundle path.
    pub bundle: String,
}

fn bundle_key(input: &str) -> Option<(String, String)> {
    if input.len() > 2048 || input.contains(['\\', ' ']) || input.chars().any(char::is_control) {
        return None;
    }
    let input = input.split(['?', '#']).next()?;
    if input.starts_with('/') && !input.starts_with("//") {
        return Some((input.into(), input.into()));
    }
    let url = url::Url::parse(input).ok()?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return None;
    }
    Some((url.to_string(), url.path().into()))
}

fn valid_release(release: &str) -> bool {
    !release.trim().is_empty() && release.len() <= 256 && !release.chars().any(char::is_control)
}

#[utoipa::path(
    post,
    path = "/api/v1/sourcemaps",
    tag = "sourcemaps",
    operation_id = "upload_sourcemap",
    summary = "Publish or replace a private v3 source map for a release and bundle",
    params(UploadParams),
    request_body(content = String, content_type = "text/plain", description = "UTF-8 source map JSON, up to 16 MiB"),
    responses(
        (status = 204, description = "Map stored without source contents"),
        (status = 400, description = "Invalid map or key", body = ApiErrorBody),
        (status = 403, description = "Tenant management access required", body = ApiErrorBody),
        (status = 413, description = "Map too large", body = ApiErrorBody),
        (status = 429, response = crate::endpoints::api_error::RateLimited),
        (status = 503, description = "Map storage or decoder unavailable", body = ApiErrorBody)
    ),
    security(("bearerAuth" = []))
)]
pub async fn upload_sourcemap(
    State(state): State<RouterAppState>,
    TenantContextExtractor(ctx): TenantContextExtractor,
    params: Result<Query<UploadParams>, QueryRejection>,
    body: Result<Bytes, BytesRejection>,
) -> Result<StatusCode, ApiError> {
    super::management::authorize_tenant(&ctx, &ctx.tenant_id)
        .map_err(|(s, m)| ApiError::new(s, m))?;
    let Query(params) =
        params.map_err(|_| ApiError::bad_request("release and bundle are required"))?;
    let (bundle, _) = bundle_key(&params.bundle)
        .filter(|_| valid_release(&params.release))
        .ok_or_else(|| ApiError::bad_request("invalid release or bundle"))?;
    let body = body.map_err(|e| ApiError::new(e.status(), "cannot read source map"))?;
    let unavailable = || {
        ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "source map service unavailable",
        )
    };
    let permit = DECODERS.try_acquire().map_err(|_| unavailable())?;
    let stripped = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        prepare(&body, LIMIT)
    })
    .await
    .map_err(|_| unavailable())??;
    store(&state, &ctx)
        .ok_or_else(unavailable)?
        .put(&key(&ctx, &params.release, &bundle), stripped.into())
        .await
        .map_err(|_| unavailable())?;
    Ok(StatusCode::NO_CONTENT)
}

fn prepare(body: &[u8], limit: usize) -> Result<Vec<u8>, ApiError> {
    let stripped = Map::parse(body)
        .and_then(|map| map.stripped())
        .ok_or_else(|| ApiError::bad_request("invalid or unsupported v3 source map"))?;
    if stripped.len() > limit {
        return Err(ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "stripped source map exceeds storage limit",
        ));
    }
    Ok(stripped)
}

fn asset_name(path: &str) -> Option<&str> {
    let file = path.strip_prefix("/assets/")?;
    (file.ends_with(".js")
        && file
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c)))
    .then_some(file)
}

async fn load(
    state: &RouterAppState,
    ctx: &TenantContext,
    release: &str,
    url: &str,
    path: &str,
) -> Option<Bytes> {
    if let Some(store) = store(state, ctx) {
        for bundle in std::iter::once(url).chain((url != path).then_some(path)) {
            match store.get(&key(ctx, release, bundle)).await {
                Ok(result) if result.meta.size <= LIMIT as u64 => return result.bytes().await.ok(),
                Err(object_store::Error::NotFound { .. }) => continue,
                _ => return None,
            }
        }
    }
    let dir = std::env::var_os("SIGNALDB_UI_DIR")?;
    shipped_map(
        &state.config().self_monitoring.frontend,
        ctx,
        release,
        path,
        std::path::Path::new(&dir),
    )
    .await
}

async fn shipped_map(
    ui: &common::config::FrontendMonitoringConfig,
    ctx: &TenantContext,
    release: &str,
    path: &str,
    dir: &std::path::Path,
) -> Option<Bytes> {
    if !ui.enabled
        || ctx.tenant_id != ui.tenant_id
        || ctx.dataset_id != ui.dataset_id
        || release != env!("CARGO_PKG_VERSION")
    {
        return None;
    }
    let asset = asset_name(path)?;
    let file = tokio::fs::File::open(dir.join("assets").join(format!("{asset}.map")))
        .await
        .ok()?;
    let mut bytes = Vec::new();
    file.take(LIMIT as u64 + 1)
        .read_to_end(&mut bytes)
        .await
        .ok()?;
    (bytes.len() <= LIMIT).then(|| bytes.into())
}

struct Frame<'a> {
    prefix: &'a str,
    function: &'a str,
    bundle: (String, String),
    line: u32,
    column: u32,
    style: Style,
}
enum Style {
    V8,
    Firefox,
    Bare,
}

impl<'a> Frame<'a> {
    fn parse(raw: &'a str) -> Option<Self> {
        let trimmed = raw.trim_start();
        let indent = &raw[..raw.len() - trimmed.len()];
        let (prefix, function, location, style) = if let Some(rest) = trimmed.strip_prefix("at ") {
            let prefix = &raw[..indent.len() + 3];
            if let Some((name, location)) = rest.strip_suffix(')').and_then(|s| s.rsplit_once(" ("))
            {
                (prefix, name, location, Style::V8)
            } else {
                (prefix, "", rest, Style::V8)
            }
        } else if let Some((name, location)) = trimmed.split_once('@') {
            (indent, name, location, Style::Firefox)
        } else {
            (indent, "", trimmed, Style::Bare)
        };
        let (location, column) = location.rsplit_once(':')?;
        let (bundle, line) = location.rsplit_once(':')?;
        let bundle = bundle_key(bundle)?;
        Some(Self {
            prefix,
            function,
            bundle,
            line: line.parse().ok()?,
            column: column.parse().ok()?,
            style,
        })
    }

    fn render(&self, map: &Map) -> Option<String> {
        let (location, name) = map.lookup(self.line, self.column)?;
        let name = name.unwrap_or(self.function);
        let prefix = self.prefix;
        Some(match self.style {
            Style::Firefox => format!("{prefix}{name}@{location}"),
            Style::V8 if !name.is_empty() => format!("{prefix}{name} ({location})"),
            Style::Bare if !name.is_empty() => format!("{prefix}{name}@{location}"),
            _ => format!("{prefix}{location}"),
        })
    }
}

// Group positions before touching storage. Decode one map at a time and
// apply edits backwards so offsets always refer to the unmodified stack.
pub(super) async fn symbolize(
    state: &RouterAppState,
    ctx: &TenantContext,
    rows: &mut [Vec<Value>],
    stack: usize,
    resource: usize,
) {
    let mut groups = std::collections::BTreeMap::new();
    let mut remaining = 512;
    'rows: for (index, row) in rows.iter().take(256).enumerate() {
        let Some(release) = row
            .get(resource)
            .and_then(|v| v.get("service.version"))
            .and_then(Value::as_str)
            .filter(|s| valid_release(s))
        else {
            continue;
        };
        let Some(raw) = row
            .get(stack)
            .and_then(Value::as_str)
            .filter(|s| s.len() <= 65536)
        else {
            continue;
        };
        let mut start = 0;
        for chunk in raw.split_inclusive('\n').take(128) {
            let line = chunk.trim_end_matches(['\r', '\n']);
            if let Some(frame) = Frame::parse(line) {
                let identity = (release, frame.bundle.clone());
                if groups.len() < 8 || groups.contains_key(&identity) {
                    groups.entry(identity).or_insert_with(Vec::new).push((
                        index,
                        start,
                        start + line.len(),
                        frame,
                    ));
                    remaining -= 1;
                    if remaining == 0 {
                        break 'rows;
                    }
                }
            }
            start += chunk.len();
        }
    }
    let mut edits = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    for ((release, (url, path)), frames) in groups {
        let Ok(permit) = DECODERS.try_acquire() else {
            break;
        };
        let Ok(Some(bytes)) =
            tokio::time::timeout_at(deadline, load(state, ctx, release, &url, &path)).await
        else {
            continue;
        };
        let task = tokio::task::spawn_blocking(move || {
            let map = Map::parse(&bytes)?;
            Some((permit, map))
        });
        if let Ok(Ok(Some((_permit, map)))) = tokio::time::timeout_at(deadline, task).await {
            for (index, start, end, frame) in frames {
                if let Some(text) = frame.render(&map) {
                    edits.push((index, start, end, text));
                }
            }
        }
    }
    edits.sort_unstable();
    for (index, start, end, text) in edits.into_iter().rev() {
        if let Value::String(raw) = &mut rows[index][stack] {
            raw.replace_range(start..end, &text)
        }
    }
}

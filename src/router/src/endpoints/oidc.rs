//! # OIDC SSO login endpoints (change: oidc-login)
//!
//! `GET /ui/session/oidc/{provider}/start` and
//! `GET /ui/session/oidc/{provider}/callback` — the two-endpoint
//! authorization-code + PKCE flow beside the password session endpoints
//! (design decision 2), one pair per configured provider. The unprefixed
//! `/ui/session/oidc/start|callback` paths are aliases of the provider whose
//! id is `default`. All are unauthenticated and 404 when `[auth.oidc]` is
//! absent.
//!
//! The callback reuses the exact session-issuance path
//! `POST /ui/session` uses (`common::auth::{generate_session_token,
//! hash_session_token}` + `Catalog::create_user_session`, `signaldb_session`
//! cookie with the same attributes/lifetime) — no separate session
//! mechanism.
//!
//! Group-claim → membership mapping (`sync_oidc_memberships`, tasks 3.2/3.3)
//! runs in the callback right after identity resolution succeeds and before
//! session issuance: computed once per login from the token's groups ×
//! `[auth.oidc].group_mappings`, and skipped entirely (no catalog write at
//! all) when no `group_claim`/`group_mappings` are configured.

use axum::{
    Router,
    body::Body,
    extract::{DefaultBodyLimit, Form, FromRequest, Path, Query, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use chrono::Utc;
use common::auth::{
    SESSION_TTL, generate_session_token, hash_session_token, session_cookie_header,
};
use common::catalog::{MembershipRole, SessionOrigin, UserRecord};
use common::config::{DEFAULT_OIDC_PROVIDER_ID, OidcProviderConfig, PublicEndpointsConfig};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;

use crate::RouterAppState;
use crate::endpoints::oauth::OAuthError;
use crate::oidc::{
    self, LogoutOutcome, OidcRuntime, PENDING_COOKIE_NAME, PENDING_COOKIE_PATH,
    PENDING_COOKIE_TTL_SECS, VerifiedIdentity,
};

/// `?error=` code for every generic callback failure — a bad/missing pending
/// cookie, a state/nonce/signature/expiry mismatch, an allowlist refusal, a
/// disabled user, or any other validation failure. One value so the login
/// page (and an observer) learns nothing about which check failed (spec:
/// "SHALL be rejected ... without revealing which check failed").
const ERROR_SSO_FAILED: &str = "sso_failed";
/// `?error=` code for a login that resolved to a real, enabled identity but
/// ended with no tenant membership after mapping sync (change: oidc-login,
/// "No membership means no session").
const ERROR_NO_MEMBERSHIP: &str = "no_membership";

/// A logout token is a short JWT; anything bigger is not one.
const BACKCHANNEL_LOGOUT_BODY_LIMIT: usize = 64 * 1024;

/// Routes mounted at the router root, beside `/ui/session`.
pub fn router() -> Router<RouterAppState> {
    Router::new()
        .route("/ui/session/oidc/start", get(start))
        .route("/ui/session/oidc/callback", get(callback))
        .route("/ui/session/oidc/{provider}/start", get(provider_start))
        .route(
            "/ui/session/oidc/{provider}/callback",
            get(provider_callback),
        )
        .route(
            "/ui/session/oidc/{provider}/backchannel-logout",
            post(provider_backchannel_logout)
                .layer(DefaultBodyLimit::max(BACKCHANNEL_LOGOUT_BODY_LIMIT)),
        )
}

/// Resolve the runtime a request addresses, or the 404 to answer with: OIDC
/// absent altogether, or no provider with that id. The unknown-id message
/// names no configuration.
fn resolve_runtime(
    state: &RouterAppState,
    provider_id: &str,
) -> Result<Arc<OidcRuntime>, Response> {
    let registry = state
        .oidc()
        .ok_or_else(|| error_response(StatusCode::NOT_FOUND, "OIDC is not configured"))?;
    registry
        .get(provider_id)
        .cloned()
        .ok_or_else(|| error_response(StatusCode::NOT_FOUND, "Unknown OIDC provider"))
}

/// Query parameters `GET /ui/session/oidc/start` accepts.
#[derive(Debug, Deserialize)]
pub struct StartParams {
    /// Where the callback should send the browser after a successful login
    /// — the same parameter the `/login` route accepts (change: oidc-login,
    /// "SSO login returns to where it started"). Validated by
    /// [`oidc::safe_redirect_target`]; anything unsafe or absent falls back
    /// to `/logs`.
    #[serde(default)]
    redirect: Option<String>,
}

/// GET /ui/session/oidc/start
///
/// 302s to the IdP's authorization endpoint with a fresh PKCE challenge,
/// `state`, and `nonce`, and sets the signed pending-login cookie carrying
/// what the callback needs to complete the exchange, including the
/// validated `redirect` return target. 404 when OIDC isn't configured; 503
/// naming the issuer while discovery hasn't (yet) succeeded.
#[utoipa::path(
    get,
    path = "/ui/session/oidc/start",
    operation_id = "session_oidc_start",
    tag = "tenants",
    security(()),
    params(
        ("redirect" = Option<String>, Query, description = "Same-origin path to return to after a successful login; anything else (or absent) falls back to `/logs`"),
    ),
    responses(
        (status = 302, description = "Redirect to the IdP's authorization endpoint; sets the signed pending-login cookie"),
        (status = 404, description = "OIDC is not configured"),
        (status = 503, description = "OIDC provider is currently unavailable"),
    )
)]
pub async fn start(
    State(state): State<RouterAppState>,
    Query(params): Query<StartParams>,
) -> Response {
    match resolve_runtime(&state, DEFAULT_OIDC_PROVIDER_ID) {
        Ok(runtime) => start_for(&state, &runtime, params).await,
        Err(response) => response,
    }
}

/// GET /ui/session/oidc/{provider}/start
///
/// [`start`] for the provider with the given id; 404 for an unknown id.
#[utoipa::path(
    get,
    path = "/ui/session/oidc/{provider}/start",
    operation_id = "session_oidc_provider_start",
    tag = "tenants",
    security(()),
    params(
        ("provider" = String, Path, description = "Id of the configured OIDC provider"),
        ("redirect" = Option<String>, Query, description = "Same-origin path to return to after a successful login; anything else (or absent) falls back to `/logs`"),
    ),
    responses(
        (status = 302, description = "Redirect to the IdP's authorization endpoint; sets the signed pending-login cookie"),
        (status = 404, description = "OIDC is not configured, or no provider has this id"),
        (status = 503, description = "OIDC provider is currently unavailable"),
    )
)]
pub async fn provider_start(
    State(state): State<RouterAppState>,
    Path(provider_id): Path<String>,
    Query(params): Query<StartParams>,
) -> Response {
    match resolve_runtime(&state, &provider_id) {
        Ok(runtime) => start_for(&state, &runtime, params).await,
        Err(response) => response,
    }
}

async fn start_for(state: &RouterAppState, runtime: &OidcRuntime, params: StartParams) -> Response {
    let redirect_target = oidc::safe_redirect_target(params.redirect.as_deref());
    let Some(provider) = runtime.provider().await else {
        return error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            &format!(
                "OIDC provider '{}' is currently unavailable",
                runtime.issuer_url
            ),
        );
    };

    let redirect_uri = match runtime.config.redirect_url.clone() {
        Some(url) => url,
        None => callback_url_from_public_api_url(&state.config().public, &runtime.id),
    };

    let authorization = match provider.begin_authorization(&redirect_uri) {
        Ok(authorization) => authorization,
        Err(error) => {
            tracing::error!(
                provider = %runtime.id,
                issuer = %runtime.issuer_url,
                error = %error,
                "Failed to build the OIDC authorization request"
            );
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Unable to start SSO login",
            );
        }
    };

    let cookie_value = match oidc::sign_pending_login(
        &runtime.config.client_secret,
        &runtime.id,
        authorization.state.secret(),
        authorization.nonce.secret(),
        authorization.pkce_verifier.secret(),
        &redirect_uri,
        &redirect_target,
    ) {
        Ok(value) => value,
        Err(error) => {
            tracing::error!(provider = %runtime.id, error = %error, "Failed to sign the OIDC pending-login cookie");
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Unable to start SSO login",
            );
        }
    };
    let pending_cookie = format!(
        "{PENDING_COOKIE_NAME}={cookie_value}; HttpOnly; Secure; SameSite=Lax; \
         Path={PENDING_COOKIE_PATH}; Max-Age={PENDING_COOKIE_TTL_SECS}"
    );

    match axum::http::Response::builder()
        .status(StatusCode::FOUND)
        .header(header::LOCATION, authorization.authorization_url.as_str())
        .header(header::SET_COOKIE, pending_cookie)
        .body(Body::empty())
    {
        Ok(response) => response,
        Err(error) => {
            tracing::error!(provider = %runtime.id, error = %error, "Failed to build the OIDC start response");
            error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Unable to start SSO login",
            )
        }
    }
}

/// Query parameters the IdP's redirect carries back to the callback.
#[derive(Debug, Deserialize)]
pub struct CallbackParams {
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    state: Option<String>,
    /// Present when the user denied consent or the IdP otherwise failed the
    /// request before ever issuing a code (RFC 6749 §4.1.2.1).
    #[serde(default)]
    error: Option<String>,
}

/// GET /ui/session/oidc/callback
///
/// Reads state/nonce/PKCE-verifier from the pending-login cookie, exchanges
/// the code, validates the ID token, resolves the identity, and issues the
/// standard session on success — redirecting to the `redirect` target the
/// start request carried. Every validation failure — missing/invalid
/// pending cookie, state mismatch, a bad nonce/signature/expiry, an
/// unverified email on the link path, an allowlist refusal, or a disabled
/// user — collapses into the same generic `/login?error=sso_failed`
/// redirect with no session created and no disclosure of which check
/// failed; a resolved, enabled identity left with no tenant membership
/// after mapping sync instead redirects to `/login?error=no_membership`,
/// keeping the just-in-time-provisioned user row.
#[utoipa::path(
    get,
    path = "/ui/session/oidc/callback",
    operation_id = "session_oidc_callback",
    tag = "tenants",
    security(()),
    params(
        ("code" = Option<String>, Query, description = "Authorization code returned by the IdP"),
        ("state" = Option<String>, Query, description = "Opaque state value echoed back by the IdP"),
        ("error" = Option<String>, Query, description = "Present when the IdP failed the request before ever issuing a code"),
    ),
    responses(
        (status = 302, description = "Redirect to the carried `redirect` target on success (session cookie set), `/login?error=sso_failed[&redirect=...]` on a generic validation failure, or `/login?error=no_membership&redirect=...` when the user ends up with no tenant membership"),
        (status = 404, description = "OIDC is not configured"),
    )
)]
pub async fn callback(
    State(state): State<RouterAppState>,
    Query(params): Query<CallbackParams>,
    headers: HeaderMap,
) -> Response {
    match resolve_runtime(&state, DEFAULT_OIDC_PROVIDER_ID) {
        Ok(runtime) => callback_for(&state, &runtime, params, &headers).await,
        Err(response) => response,
    }
}

/// GET /ui/session/oidc/{provider}/callback
///
/// [`callback`] for the provider with the given id; 404 for an unknown id.
/// A pending-login cookie minted for another provider fails the generic
/// `sso_failed` redirect before any code exchange.
#[utoipa::path(
    get,
    path = "/ui/session/oidc/{provider}/callback",
    operation_id = "session_oidc_provider_callback",
    tag = "tenants",
    security(()),
    params(
        ("provider" = String, Path, description = "Id of the configured OIDC provider"),
        ("code" = Option<String>, Query, description = "Authorization code returned by the IdP"),
        ("state" = Option<String>, Query, description = "Opaque state value echoed back by the IdP"),
        ("error" = Option<String>, Query, description = "Present when the IdP failed the request before ever issuing a code"),
    ),
    responses(
        (status = 302, description = "Redirect to the carried `redirect` target on success (session cookie set), `/login?error=sso_failed[&redirect=...]` on a generic validation failure, or `/login?error=no_membership&redirect=...` when the user ends up with no tenant membership"),
        (status = 404, description = "OIDC is not configured, or no provider has this id"),
    )
)]
pub async fn provider_callback(
    State(state): State<RouterAppState>,
    Path(provider_id): Path<String>,
    Query(params): Query<CallbackParams>,
    headers: HeaderMap,
) -> Response {
    match resolve_runtime(&state, &provider_id) {
        Ok(runtime) => callback_for(&state, &runtime, params, &headers).await,
        Err(response) => response,
    }
}

async fn callback_for(
    state: &RouterAppState,
    runtime: &OidcRuntime,
    params: CallbackParams,
    headers: &HeaderMap,
) -> Response {
    let clear_pending_cookie = format!(
        "{PENDING_COOKIE_NAME}=; HttpOnly; Secure; SameSite=Lax; Path={PENDING_COOKIE_PATH}; \
         Max-Age=0"
    );

    // Before the pending cookie has been read and verified, there is no
    // trustworthy redirect target to carry — these rejections land on the
    // bare `/login?error=sso_failed`.
    let Some(provider) = runtime.provider().await else {
        return reject(
            &clear_pending_cookie,
            &runtime.id,
            "provider_unavailable",
            None,
        );
    };
    let Some(http_client) = runtime.http_client() else {
        return reject(
            &clear_pending_cookie,
            &runtime.id,
            "http_client_unavailable",
            None,
        );
    };
    let Some(pending_cookie_value) = pending_cookie_from_headers(headers) else {
        return reject(
            &clear_pending_cookie,
            &runtime.id,
            "missing_pending_cookie",
            None,
        );
    };
    let Some(pending) =
        oidc::verify_pending_login(&runtime.config.client_secret, &pending_cookie_value)
    else {
        return reject(
            &clear_pending_cookie,
            &runtime.id,
            "invalid_pending_cookie",
            None,
        );
    };
    if pending.provider != runtime.id {
        tracing::warn!(
            provider = %runtime.id,
            pending_provider = %pending.provider,
            "OIDC pending-login cookie was minted for another provider"
        );
        return reject(
            &clear_pending_cookie,
            &runtime.id,
            "provider_mismatch",
            Some(pending.redirect_target.as_str()),
        );
    }

    // From here on, `pending.redirect_target` is a value `safe_redirect_target`
    // already validated at `/start` time, so every later rejection can carry
    // it without re-validating.
    let target = pending.redirect_target.as_str();
    if params.error.is_some() {
        return reject(
            &clear_pending_cookie,
            &runtime.id,
            "provider_denied",
            Some(target),
        );
    }
    let Some(returned_state) = params.state.as_deref() else {
        return reject(
            &clear_pending_cookie,
            &runtime.id,
            "missing_state",
            Some(target),
        );
    };
    if returned_state != pending.state {
        return reject(
            &clear_pending_cookie,
            &runtime.id,
            "state_mismatch",
            Some(target),
        );
    }
    let Some(code) = params.code else {
        return reject(
            &clear_pending_cookie,
            &runtime.id,
            "missing_code",
            Some(target),
        );
    };

    let identity = match provider
        .exchange_and_verify(
            code,
            &pending.redirect_uri,
            pending.pkce_verifier,
            &pending.nonce,
            http_client,
            runtime.config.group_claim.as_deref(),
        )
        .await
    {
        Ok(identity) => identity,
        Err(error) => {
            tracing::warn!(
                provider = %runtime.id,
                issuer = %runtime.issuer_url,
                error = %error,
                "OIDC token exchange or ID-token verification failed"
            );
            return reject(
                &clear_pending_cookie,
                &runtime.id,
                "exchange_failed",
                Some(target),
            );
        }
    };

    let user = match resolve_identity(state, &runtime.issuer_url, &identity, &runtime.config).await
    {
        Ok(Some(user)) => user,
        Ok(None) => {
            return reject(
                &clear_pending_cookie,
                &runtime.id,
                "identity_refused",
                Some(target),
            );
        }
        Err(error) => {
            tracing::error!(provider = %runtime.id, error = %error, "OIDC identity resolution failed");
            return reject(
                &clear_pending_cookie,
                &runtime.id,
                "identity_resolution_error",
                Some(target),
            );
        }
    };
    if user.disabled_at.is_some() {
        return reject(
            &clear_pending_cookie,
            &runtime.id,
            "disabled_user",
            Some(target),
        );
    }

    // Group-claim -> membership mapping (tasks 3.2/3.3, design decision 6):
    // only touches `granted_by = 'oidc_mapping'` rows, and only when mapping
    // is actually configured — "no mapping, no membership changes" (spec).
    // Never grants or revokes `is_instance_admin`. An absent (or malformed)
    // claim says nothing about membership, so it leaves mapped rows alone
    // rather than revoking them.
    let mapped_groups = match &runtime.config.group_claim {
        Some(claim) if !runtime.config.group_mappings.is_empty() => {
            if identity.groups.is_none() {
                tracing::warn!(
                    user_id = %user.id,
                    provider = %runtime.id,
                    issuer = %runtime.issuer_url,
                    group_claim = %claim,
                    "OIDC group claim absent from ID token and userinfo; leaving mapped memberships unchanged"
                );
            }
            identity.groups.as_ref()
        }
        _ => None,
    };
    if let Some(groups) = mapped_groups {
        let mut desired: Vec<(String, MembershipRole)> = runtime
            .config
            .group_mappings
            .iter()
            .filter(|mapping| groups.iter().any(|g| g == &mapping.group))
            .map(|mapping| (mapping.tenant.clone(), mapping.role))
            .collect();

        // A mapping rule can name a tenant that doesn't exist yet (not
        // provisioned, or a typo): syncing it would trip a foreign-key
        // violation and reject the whole login. One bad rule must not block
        // an otherwise-valid identity, so unknown tenants are dropped here
        // (with a warning naming each one) before the sync runs; a real
        // sync failure below (e.g. the database being down) still rejects
        // the login.
        if !desired.is_empty() {
            match state.catalog().list_tenants().await {
                Ok(tenants) => {
                    let known: std::collections::HashSet<&str> =
                        tenants.iter().map(|t| t.id.as_str()).collect();
                    desired.retain(|(tenant_id, _)| {
                        let exists = known.contains(tenant_id.as_str());
                        if !exists {
                            tracing::warn!(
                                user_id = %user.id,
                                provider = %runtime.id,
                                tenant_id = %tenant_id,
                                "OIDC group mapping names a tenant that does not exist; skipping"
                            );
                        }
                        exists
                    });
                }
                Err(error) => {
                    tracing::error!(user_id = %user.id, provider = %runtime.id, error = %error, "OIDC group-mapping tenant lookup failed");
                    return reject(
                        &clear_pending_cookie,
                        &runtime.id,
                        "membership_sync_error",
                        Some(target),
                    );
                }
            }
        }

        if let Err(error) = state
            .catalog()
            .sync_oidc_memberships(&user.id, &desired)
            .await
        {
            tracing::error!(user_id = %user.id, provider = %runtime.id, error = %error, "OIDC group-mapping membership sync failed");
            return reject(
                &clear_pending_cookie,
                &runtime.id,
                "membership_sync_error",
                Some(target),
            );
        }
    }

    // No-membership refusal (change: oidc-login, "No membership means no
    // session"): an instance admin needs no membership row to proceed (they
    // may act in any tenant), but any other user left with none after
    // mapping sync gets no session — the JIT-provisioned/linked user row
    // stays, so an admin can grant a tenant later.
    //
    // Re-fetched fresh here rather than reusing the `desired` list computed
    // above: `desired` is only the *mapped* memberships this login's groups
    // resolve to, filtered to tenants that exist — it says nothing about a
    // locally granted membership, and doesn't reflect whatever
    // `sync_oidc_memberships` actually persisted (or partially persisted,
    // on a sync that later still errors). A fresh read is the only source
    // of truth for "does this user actually hold a membership row now".
    if !user.is_instance_admin {
        match state.catalog().list_memberships_for_user(&user.id).await {
            Ok(memberships) if memberships.is_empty() => {
                tracing::warn!(user_id = %user.id, provider = %runtime.id, "OIDC callback rejected: user has no tenant membership");
                return reject_with_code(
                    &clear_pending_cookie,
                    &runtime.id,
                    ERROR_NO_MEMBERSHIP,
                    Some(target),
                );
            }
            Ok(_) => {}
            Err(error) => {
                tracing::error!(user_id = %user.id, provider = %runtime.id, error = %error, "OIDC no-membership check failed");
                return reject(
                    &clear_pending_cookie,
                    &runtime.id,
                    "membership_check_error",
                    Some(target),
                );
            }
        }
    }

    let token = generate_session_token();
    let token_hash = hash_session_token(&token);
    let expires_at = Utc::now() + SESSION_TTL;
    if let Err(error) = state
        .catalog()
        .create_user_session(
            &user.id,
            &token_hash,
            expires_at,
            SessionOrigin::Oidc {
                issuer: Some(&runtime.issuer_url),
                sid: identity.sid.as_deref(),
                subject: Some(&identity.subject),
            },
        )
        .await
    {
        tracing::error!(user_id = %user.id, provider = %runtime.id, error = %error, "OIDC session persistence failed");
        return reject(
            &clear_pending_cookie,
            &runtime.id,
            "session_persistence_error",
            Some(target),
        );
    }

    tracing::info!(user_id = %user.id, provider = %runtime.id, issuer = %runtime.issuer_url, "OIDC SSO login succeeded");

    let session_cookie = session_cookie_header(&token);
    match axum::http::Response::builder()
        .status(StatusCode::FOUND)
        .header(header::LOCATION, target)
        .header(header::SET_COOKIE, clear_pending_cookie)
        .header(header::SET_COOKIE, session_cookie)
        .body(Body::empty())
    {
        Ok(response) => response,
        Err(error) => {
            tracing::error!(provider = %runtime.id, error = %error, "Failed to build the OIDC callback response");
            error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Unable to complete SSO login",
            )
        }
    }
}

/// Every generic callback failure lands here: clear the pending cookie and
/// bounce to `/login` with the one non-disclosing `sso_failed` code, and the
/// `redirect` target when it's already known (i.e. once the pending cookie
/// has been read — see [`callback`]). `reason` is logged server-side only,
/// never sent to the client (spec: "without revealing which check failed").
fn reject(
    clear_pending_cookie: &str,
    provider: &str,
    reason: &str,
    target: Option<&str>,
) -> Response {
    tracing::warn!(provider = %provider, reason, "OIDC callback rejected");
    reject_with_code(clear_pending_cookie, provider, ERROR_SSO_FAILED, target)
}

/// Shared by [`reject`] (`sso_failed`) and the no-membership refusal
/// (`no_membership`): clears the pending cookie and redirects to
/// `/login?error=<code>[&redirect=<target>]`, without ever setting a
/// session cookie.
fn reject_with_code(
    clear_pending_cookie: &str,
    provider: &str,
    code: &str,
    target: Option<&str>,
) -> Response {
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    query.append_pair("error", code);
    if let Some(target) = target {
        query.append_pair("redirect", target);
    }
    let location = format!("/login?{}", query.finish());
    match axum::http::Response::builder()
        .status(StatusCode::FOUND)
        .header(header::LOCATION, location)
        .header(header::SET_COOKIE, clear_pending_cookie)
        .body(Body::empty())
    {
        Ok(response) => response,
        Err(error) => {
            tracing::error!(provider = %provider, error = %error, "Failed to build the OIDC rejection response");
            error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Unable to complete SSO login",
            )
        }
    }
}

/// Identity resolution (design decision 3): `(issuer, subject)` exact match,
/// then verified-email link, then JIT creation (allowlist permitting). The
/// link step is gated by the allowlist only when
/// `allowlist_applies_to_linking` is set. `Ok(None)` means "refuse without
/// creating or linking anything" (allowlist refusal or no email to provision
/// from) — the caller maps that to the same generic rejection as every other
/// failure.
async fn resolve_identity(
    state: &RouterAppState,
    issuer_url: &str,
    identity: &VerifiedIdentity,
    config: &OidcProviderConfig,
) -> anyhow::Result<Option<UserRecord>> {
    let catalog = state.catalog();

    if let Some(user) = catalog
        .find_user_by_oidc_identity(issuer_url, &identity.subject)
        .await?
    {
        return Ok(Some(user));
    }

    // Gates linking and JIT creation alike; by default only JIT is gated.
    if config.allowlist_applies_to_linking
        && let Some(email) = &identity.email
        && !email_domain_allowed(config, email)
    {
        return Ok(None);
    }

    if identity.email_verified
        && let Some(email) = &identity.email
        && let Some(user) = catalog.get_user_by_email(email).await?
    {
        // Don't mutate a disabled account on a refused login: skip the link
        // and let the caller's existing `disabled_at` check fire the
        // standard refusal with no write performed.
        if user.disabled_at.is_none() {
            catalog
                .link_oidc_identity(&user.id, issuer_url, &identity.subject)
                .await?;
        }
        return Ok(Some(user));
    }

    // No match: JIT-provision, allowlist permitting. Provisioning needs an
    // email (the catalog's `users.email` is a mandatory, unique column);
    // an identity asserting none can't be provisioned.
    let Some(email) = &identity.email else {
        return Ok(None);
    };
    if !email_domain_allowed(config, email) {
        return Ok(None);
    }

    let user = catalog
        .create_oidc_user(
            email,
            identity.name.as_deref(),
            issuer_url,
            &identity.subject,
        )
        .await?;
    Ok(Some(user))
}

/// Whether `email`'s domain passes `[auth.oidc].allowed_email_domains`
/// (case-insensitive); always true when no allowlist is configured.
fn email_domain_allowed(config: &OidcProviderConfig, email: &str) -> bool {
    let Some(allowed_domains) = &config.allowed_email_domains else {
        return true;
    };
    email.rsplit_once('@').is_some_and(|(_, domain)| {
        allowed_domains
            .iter()
            .any(|d| d.eq_ignore_ascii_case(domain))
    })
}

/// The fallback callback URL used when a provider's `redirect_url` is unset:
/// `[public].api_url` (already validated, trimmed of a trailing slash, and
/// defaulted to `http://localhost:3000`) with the provider's callback path
/// appended. `default` keeps the unprefixed path so IdP registrations that
/// predate multiple providers stay valid.
/// Request headers (`Host`, `X-Forwarded-Host`/`-Proto`) are never trusted
/// for this — an attacker who controls those headers must not be able to
/// steer the authorization code to a foreign origin.
fn callback_url_from_public_api_url(public: &PublicEndpointsConfig, provider_id: &str) -> String {
    if provider_id == DEFAULT_OIDC_PROVIDER_ID {
        format!("{}/ui/session/oidc/callback", public.api_url())
    } else {
        format!(
            "{}/ui/session/oidc/{provider_id}/callback",
            public.api_url()
        )
    }
}

/// Extract the raw (still-signed) pending-login cookie value, mirroring
/// [`common::auth::session::session_token_from_headers`] for a different
/// cookie name.
fn pending_cookie_from_headers(headers: &HeaderMap) -> Option<String> {
    for header in headers.get_all(header::COOKIE) {
        let Ok(cookies) = header.to_str() else {
            continue;
        };
        for pair in cookies.split(';') {
            let Some((name, value)) = pair.split_once('=') else {
                continue;
            };
            if name.trim() == PENDING_COOKIE_NAME {
                return Some(value.trim().to_string());
            }
        }
    }
    None
}

fn error_response(status: StatusCode, message: &str) -> Response {
    (status, axum::Json(json!({ "error": message }))).into_response()
}

/// Form body of `POST /ui/session/oidc/{provider}/backchannel-logout`.
#[derive(Debug, Deserialize, utoipa::ToSchema)]
pub struct BackchannelLogoutForm {
    /// The signed logout token (a JWT) the provider issued.
    logout_token: String,
}

/// POST /ui/session/oidc/{provider}/backchannel-logout
///
/// OpenID Connect Back-Channel Logout 1.0: the provider posts a signed
/// logout token and the sessions it names are revoked. Unauthenticated; the
/// token is the credential, verified against this provider's keys, issuer and
/// client ID before anything is revoked. A valid token naming no session is
/// a `200` no-op.
#[utoipa::path(
    post,
    path = "/ui/session/oidc/{provider}/backchannel-logout",
    operation_id = "session_oidc_backchannel_logout",
    tag = "tenants",
    security(()),
    params(
        ("provider" = String, Path, description = "Id of the configured OIDC provider"),
    ),
    request_body(
        content = BackchannelLogoutForm,
        content_type = "application/x-www-form-urlencoded",
        description = "Form carrying the `logout_token`",
    ),
    responses(
        (status = 200, description = "The sessions the token names (possibly none) are revoked"),
        (status = 400, description = "The body or token is invalid; the same `{\"error\":\"invalid_request\",\"error_description\":\"invalid logout token\"}` answer for every failed check, including a replayed token"),
        (status = 404, description = "OIDC is not configured, or no provider has this id"),
        (status = 500, description = "Revoking the sessions failed; the provider may retry the same token"),
        (status = 503, description = "The provider is not discovered yet or its keys cannot be fetched, so the token cannot be verified; the provider may retry"),
    )
)]
pub async fn provider_backchannel_logout(
    State(state): State<RouterAppState>,
    Path(provider_id): Path<String>,
    request: Request,
) -> Response {
    let mut response = match resolve_runtime(&state, &provider_id) {
        Ok(runtime) => backchannel_logout_for(&state, &runtime, request).await,
        Err(response) => response,
    };
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn backchannel_logout_for(
    state: &RouterAppState,
    runtime: &OidcRuntime,
    request: Request,
) -> Response {
    let invalid =
        || OAuthError::bad_request("invalid_request", "invalid logout token").into_response();
    let Ok(Form(form)) = Form::<BackchannelLogoutForm>::from_request(request, state).await else {
        tracing::warn!(provider = %runtime.id, "OIDC back-channel logout refused: missing or malformed form body");
        return invalid();
    };

    match runtime
        .process_logout_token(&form.logout_token, state.catalog())
        .await
    {
        Ok(revoked) => {
            tracing::info!(provider = %runtime.id, revoked, "OIDC back-channel logout processed");
            StatusCode::OK.into_response()
        }
        Err(error @ (LogoutOutcome::Invalid(_) | LogoutOutcome::Replay)) => {
            tracing::warn!(provider = %runtime.id, error = %error, "OIDC back-channel logout refused");
            invalid()
        }
        Err(error @ LogoutOutcome::KeysUnavailable(_)) => {
            tracing::error!(provider = %runtime.id, error = %error, "OIDC back-channel logout cannot be verified");
            error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "OIDC provider is currently unavailable",
            )
        }
        Err(error @ LogoutOutcome::Storage(_)) => {
            tracing::error!(provider = %runtime.id, error = %error, "OIDC back-channel logout failed to revoke sessions");
            error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Unable to process the logout",
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RouterAppState, create_router};
    use axum::body::Body;
    use axum::http::{Request, header};
    use common::auth::{SESSION_COOKIE, cleared_session_cookie_header};
    use common::catalog::{Catalog, GrantSource, SessionAuthMethod};
    use common::config::{
        ApiKeyConfig, AuthConfig, Configuration, DatasetConfig, OidcPrompt, TenantConfig,
    };
    use common::config::{OidcConfig, OidcProvider, OidcProviderConfig};
    use openidconnect::core::{
        CoreIdToken, CoreIdTokenClaims, CoreJwsSigningAlgorithm, CoreRsaPrivateSigningKey,
    };
    use openidconnect::{
        Audience, AuthenticationContextClass, EmptyAdditionalClaims, EndUserEmail, EndUserName,
        IssuerUrl, JsonWebKeyId, LocalizedClaim, Nonce as OidcNonce, PrivateSigningKey,
        StandardClaims, SubjectIdentifier,
    };
    use std::time::Duration;
    use tower::ServiceExt;
    use url::Url;
    use wiremock::matchers::{header as header_matcher, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// Two distinct 2048-bit RSA test keys (never used outside this test
    /// module): `KEY_1`/`kid1` backs the "steady state" JWKS; `KEY_2`/`kid2`
    /// is introduced mid-test to exercise JWKS rotation (task 2.7).
    const KEY_1_PEM: &str = "-----BEGIN RSA PRIVATE KEY-----\n\
MIIEowIBAAKCAQEA2hr1r+agnYPWbuB22SEW2dxySMgCU478EClnq1zCXAmUO07K\n\
J2rrKUnTrJfVAYL2UC8LNPXWxD2nUwoV1B0IHbv9z00FwopADzWRhJ0miKa2iIhn\n\
p4Wr0oLfqtUEBNfzABROP6BqVhx4897Tk0/0YCKOcm/YhmTDAdjPs5n7LEkVUsHH\n\
248whn/nSjPuzVua3tsFVePUj41xIQ3Jp91choxQKZQ+W6G9tiW05KvawsWsASIp\n\
F2Xf1eYjvzVAXFXZBViYaZuQE7POcFgETCkW56mKs+jesP4Jk9uIy9kMG7W08BsR\n\
s2o+yt/N19zUGnHOIHddEIDILtC0xFPhKnSr7wIDAQABAoIBACT4bu8LM+yfXWjc\n\
CalSj5IMaR7nMGXDlfyTWCxXA+cgBI1tFJ1L5WLRTd0yu3uPHHuJDehDR81p+gP8\n\
cKjM5wRLSoGqN7C7SJKLbQhCrzZ4s/Y+0Ps3kGGVp55Ij27WwC0iRAVLBttj5ijI\n\
e6q74dut3+GMDfLx/5A/lS2Hi2j9Biyz/oAS254TE5RanR+9NdC8nuSYgzC2m4Xn\n\
PRvvXzLh9zt/TGSp4ewDfdu3vNeeLkWZu5+gFeggEytuCzYW7qb7MrDiRAaajx1L\n\
5dOMmZEC0HrgvO6WbhvYR+zbP2GTURamXkg5yTHcd6VJ99IcUualKItV4CJhc99q\n\
qneQ/1kCgYEA+uMJ1MKshhZR16m7F+zLS2PRERsz8ZpX0lXD5TH8aF2PiO/sn4kx\n\
caGKyvIPzKatTpLsDF6WxZnHsBeaLnsoSQLpd2wxLd0WYU370HX3m2qwjz4a9WvV\n\
T7EwubnzytFrDL5e+C9StBfsNdFz+RtkCReGrRQRhHr/fLpPxAHIbysCgYEA3ozj\n\
i3z1eiOEsV2L9Ib1n7MG1Bmzgmt0bw6y7ayZGSnb+8F3Umhhz9PdK12o+FkAPXMw\n\
WI9V+A4fb5ZXMHq+DoZvjRy73uLtZZQ432RMU4+tBEUs+UFk/oFXgjydppMG0nVc\n\
B3tJlaFUk3Hf2qYZYj6QJnIiuSdZJt/DaHCDtE0CgYAQoSvtplm5KZGTMfTsyQ1Q\n\
mfUppRv0T76yemzZrE6GvGzfLsgIaxeT6JlCinjxn7qtEqAC0eI8hsztpyLZIeCx\n\
tjezasB3wcfR+1FNqAQZkSDS3dL7oYIqHhyUsvat4uOtnJC+8qQQu+U0TAXb5Szk\n\
TWLn5gSjO2Pj6JWQ8G1QsQKBgCmkhUNpi2liUgb6MSD9S+KpFiMD+CH0R2IshvCQ\n\
NkmOGpqeFdy2qW7A/waJTP/Db5cQAcDgeT6kLd+sav4oSX3gS+lEsia/oZo7RPUQ\n\
CHQuUzqUUxkE0ogI3b4B56Huqv0gdqrzt84m1POOAEwifmdyu3hmLPcmVLlAb4kQ\n\
XKSVAoGBAIOp3FPsDdLBq0iPEUXLcGZpm5lXaiphfUVt6eihCP4orEF3lYWg10MM\n\
vK9NUakzbzYgvOftGADyw8Ravm8xNpXGImZ8D+377BRqDmpNFPMAqVswcSHSv8+q\n\
kX3qS//vqFcQ7Dv32ABDvQBLI7SMPssfgF+3ueRCP+//2B3WINnl\n\
-----END RSA PRIVATE KEY-----\n";

    const KEY_2_PEM: &str = "-----BEGIN RSA PRIVATE KEY-----\n\
MIIEpAIBAAKCAQEAv0TpwSYOifrNxU5482SlhEQAuwczPXFlRGlXrszaLT+fsd2g\n\
qrwYbGkR24u/JprpuhPWPHhNYA8fF3TesThipthZQf1/y97MgIifNnXQccIEe4Da\n\
Tmy+g2uhxpnZtTvdaPTOVdZk81SoQ+sfywdCmgpHnr/ii9SLe/pqk5OwVQ0Ms3uk\n\
RiXTbiXEBhfpnrBa9QWvg2uv/C8T9IrY0Hn8B4qRvdddRRTOyBQki6Y3/mii5MTC\n\
nZ6Zzbb9U0ukBbauyxKPoQm21PUPsMIhO8YfzEiLcN67kGJs2PCMQK76xcJWDjUG\n\
PgyfPiMvnwcUZ78h+t14y7I+oGvBM/69E2qEJwIDAQABAoIBADK/KfXhDwJ01JuA\n\
0n5hObj6AeedZW7r4x5fhLAQEeLneotKbhJejWxWBDLnxPONLm38TV8F3CGcYXdr\n\
vpnuh94UkLn9dCa3GjMQDI36fC9ydpX9/e3I1FMx/14d+7EmDPyH1ybXFzmoQGyk\n\
uW64omcUSyRHbOgEoG1oZ1Z4XNRzh2y5f/fWd1H4DB7rGggoLDGOmHW0pyJ49iRL\n\
eATzE8lwaz0RSEmadXtVIzd31yvuEjW2LjUSlxjxJgBLp5m7kVmWzZ9ErRlZ/ErW\n\
zVfcAgJ2W9oqMvSFkdp1PmLmwhNO9YWJRf5oKPvTdh52/b3Kt+OV4BGeIfdOmMmN\n\
fKrMAsECgYEA/QyUm71OoSYYuVEyujhtbjPIGdfR4+STla7sNp+AvOxqlnqZGz+9\n\
6S8AlxlirqG7dp3gVafB3qucWNWRl6PqE9SCdc9CnSfRixG2M+9659HR6d73OT7v\n\
I/FizmTZD10ES9On5lD6dEAgnkP5/P3UbeSQGgnIZb+57bGeqGMcQfkCgYEAwX/n\n\
JBNvRA9oLLO6l8P71ocD13KE0dFKNuCY+bKMK0+YDPePcuq9NE8hHm1y2KIIL+5u\n\
leaZAO0ZL5IjOsSSbzCgmhzjmSVZYRkGCP8gYJOxXtaotu1EyN/pPwFGCLTfmICm\n\
RzYQeBS8SC84QXNVJ2vJSES8vh6y4oY6iNFkfx8CgYEAvwvrerVvEt1XVzpFiTCm\n\
9cekcFZvwZXGEwFQl2DO6lO3mUqQI3F5aP6yfGGPDndOuBwzzZdtGDcKQEtls03u\n\
oPAVWuqSyWHRoyRJImbQrQrNZ7uNfSvVkpZg2aBr/FxmrPTsU0eZ/4CW38ZEi8v7\n\
wMgKP45ZPPCGaD1soobJQ8kCgYAtNwf55Bix3K/JEk5dvEwSuwXoyDfFF5Sx8hWM\n\
823RiQ3MqeR5Q+TmXj8s7wJRILutB5gLqxDBqKWj+hAFYX2eQcyldm6wkIusJr7E\n\
R2l3Z8ugj6Ro6lSSY9ALCu8kha9h4V35ceazSJUegPoyQRL63TLxki5QdrfyOs9e\n\
vR8wnQKBgQCZ0hvC/TVnGpZ+lFmmon3ULmOSKQLQ+p7hDvKKfQkixJkunyFrAkTE\n\
efOUKSArza4TYRd9nJATpxivso3JUGq8v1BAamO5mHcldvuPqsRh9ofnPbLtKgmH\n\
bjkNcKEJskeng2DMpy0SXaOVUOc6sU5cxc7F6vtWUDblAWQmMg0Y/g==\n\
-----END RSA PRIVATE KEY-----\n";

    fn signing_key(pem: &str, kid: &str) -> CoreRsaPrivateSigningKey {
        CoreRsaPrivateSigningKey::from_pem(pem, Some(JsonWebKeyId::new(kid.to_string())))
            .expect("test RSA key parses")
    }

    fn jwk_json(pem: &str, kid: &str) -> serde_json::Value {
        let key = signing_key(pem, kid);
        serde_json::to_value(key.as_verification_key()).expect("JWK serializes")
    }

    fn oidc_config(issuer_url: String, redirect_url: Option<String>) -> OidcConfig {
        OidcConfig {
            provider: OidcProviderConfig {
                issuer_url,
                client_id: "test-client".to_string(),
                client_secret: "test-client-secret".to_string(),
                redirect_url,
                ..OidcProviderConfig::default()
            },
            ..OidcConfig::default()
        }
    }

    async fn mount_discovery_and_jwks(server: &MockServer, keys: Vec<serde_json::Value>) {
        mount_discovery(server, keys, &[]).await;
    }

    /// Each `(field, path)` in `extra_endpoints` adds a discovery field
    /// pointing at `path` on the mock server, e.g.
    /// `("userinfo_endpoint", "/userinfo")`.
    async fn mount_discovery(
        server: &MockServer,
        keys: Vec<serde_json::Value>,
        extra_endpoints: &[(&str, &str)],
    ) {
        let mut discovery = json!({
            "issuer": server.uri(),
            "authorization_endpoint": format!("{}/authorize", server.uri()),
            "token_endpoint": format!("{}/token", server.uri()),
            "jwks_uri": format!("{}/jwks", server.uri()),
            "response_types_supported": ["code"],
            "subject_types_supported": ["public"],
            "id_token_signing_alg_values_supported": ["RS256"],
        });
        for (field, endpoint_path) in extra_endpoints {
            discovery[*field] = json!(format!("{}{endpoint_path}", server.uri()));
        }
        Mock::given(method("GET"))
            .and(path("/.well-known/openid-configuration"))
            .respond_with(ResponseTemplate::new(200).set_body_json(discovery))
            .mount(server)
            .await;
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "keys": keys })))
            // Capped so a later `mount()` (rotation tests) can serve a
            // different keyset once this one's budget is used up by the
            // discovery-time fetch.
            .up_to_n_times(1)
            .mount(server)
            .await;
    }

    #[allow(clippy::too_many_arguments)]
    fn sign_id_token(
        pem: &str,
        kid: &str,
        issuer: &str,
        audience: &str,
        subject: &str,
        nonce: &str,
        email: Option<&str>,
        email_verified: Option<bool>,
        name: Option<&str>,
        expires_in: chrono::Duration,
    ) -> String {
        let key = signing_key(pem, kid);
        let mut claims = CoreIdTokenClaims::new(
            IssuerUrl::new(issuer.to_string()).expect("issuer parses"),
            vec![Audience::new(audience.to_string())],
            Utc::now() + expires_in,
            Utc::now(),
            StandardClaims::new(SubjectIdentifier::new(subject.to_string())),
            EmptyAdditionalClaims {},
        )
        .set_nonce(Some(OidcNonce::new(nonce.to_string())));
        if let Some(email) = email {
            claims = claims.set_email(Some(EndUserEmail::new(email.to_string())));
        }
        if let Some(verified) = email_verified {
            claims = claims.set_email_verified(Some(verified));
        }
        if let Some(name) = name {
            let mut localized = LocalizedClaim::new();
            localized.insert(None, EndUserName::new(name.to_string()));
            claims = claims.set_name(Some(localized));
        }
        CoreIdToken::new(
            claims,
            &key,
            CoreJwsSigningAlgorithm::RsaSsaPkcs1V15Sha256,
            None,
            None,
        )
        .expect("ID token signs")
        .to_string()
    }

    /// Like [`sign_id_token`] but also sets an additional claim named
    /// `group_claim_name` carrying `groups` as a JSON string array — the
    /// shape task 3.2's mapping tests need to drive the callback's
    /// group-claim extraction (`crate::oidc::extract_groups`).
    #[allow(clippy::too_many_arguments)]
    fn sign_id_token_with_groups(
        pem: &str,
        kid: &str,
        issuer: &str,
        audience: &str,
        subject: &str,
        nonce: &str,
        email: &str,
        group_claim_name: &str,
        groups: &[&str],
    ) -> String {
        sign_id_token_with_group_claim(
            pem,
            kid,
            issuer,
            audience,
            subject,
            nonce,
            email,
            group_claim_name,
            json!(groups),
        )
    }

    /// Like [`sign_id_token_with_groups`] but with any JSON value as the
    /// group claim, for the malformed-shape tests.
    #[allow(clippy::too_many_arguments)]
    fn sign_id_token_with_group_claim(
        pem: &str,
        kid: &str,
        issuer: &str,
        audience: &str,
        subject: &str,
        nonce: &str,
        email: &str,
        group_claim_name: &str,
        group_claim: serde_json::Value,
    ) -> String {
        use crate::oidc::{GroupAwareClaims, GroupsIdToken, GroupsIdTokenClaims};

        let key = signing_key(pem, kid);
        let mut additional = std::collections::HashMap::new();
        additional.insert(group_claim_name.to_string(), group_claim);
        let claims = GroupsIdTokenClaims::new(
            IssuerUrl::new(issuer.to_string()).expect("issuer parses"),
            vec![Audience::new(audience.to_string())],
            Utc::now() + chrono::Duration::minutes(5),
            Utc::now(),
            StandardClaims::new(SubjectIdentifier::new(subject.to_string())),
            GroupAwareClaims(additional),
        )
        .set_nonce(Some(OidcNonce::new(nonce.to_string())))
        .set_email(Some(EndUserEmail::new(email.to_string())))
        .set_email_verified(Some(true));
        GroupsIdToken::new(
            claims,
            &key,
            CoreJwsSigningAlgorithm::RsaSsaPkcs1V15Sha256,
            None,
            None,
        )
        .expect("ID token signs")
        .to_string()
    }

    async fn mount_token_response(server: &MockServer, id_token: &str) {
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "access_token": "test-access-token",
                "token_type": "Bearer",
                "id_token": id_token,
            })))
            .mount(server)
            .await;
    }

    /// Serve `response` from `/userinfo`, but only to the access token
    /// [`mount_token_response`] issues, and expect exactly `calls` requests.
    async fn mount_userinfo(server: &MockServer, response: ResponseTemplate, calls: u64) {
        Mock::given(method("GET"))
            .and(path("/userinfo"))
            .and(header_matcher("authorization", "Bearer test-access-token"))
            .respond_with(response)
            .expect(calls)
            .mount(server)
            .await;
    }

    fn tenant(id: &str, key: &str) -> TenantConfig {
        TenantConfig {
            id: id.to_string(),
            slug: id.to_string(),
            name: format!("{id} Inc"),
            default_dataset: Some("default".to_string()),
            datasets: vec![DatasetConfig {
                id: "default".to_string(),
                slug: "default".to_string(),
                is_default: true,
                storage: None,
            }],
            api_keys: vec![ApiKeyConfig {
                key: key.to_string(),
                name: Some("test".to_string()),
            }],
            schema_config: None,
            limits: None,
        }
    }

    async fn test_state(oidc: Option<OidcConfig>) -> RouterAppState {
        test_state_with_public(oidc, PublicEndpointsConfig::default()).await
    }

    async fn test_state_with_public(
        oidc: Option<OidcConfig>,
        public: PublicEndpointsConfig,
    ) -> RouterAppState {
        let catalog = Catalog::new("sqlite::memory:").await.unwrap();
        let config = Configuration {
            auth: AuthConfig {
                tenants: vec![tenant("acme", "acme-key")],
                oidc,
                ..Default::default()
            },
            public,
            ..Default::default()
        };
        catalog.sync_config_tenants(&config.auth).await.unwrap();
        RouterAppState::new(catalog, config)
    }

    async fn wait_for_ready(state: &RouterAppState) {
        wait_for_provider(state, DEFAULT_OIDC_PROVIDER_ID).await;
    }

    async fn wait_for_provider(state: &RouterAppState, provider_id: &str) {
        let runtime = state
            .oidc()
            .and_then(|registry| registry.get(provider_id))
            .expect("provider configured for this test");
        for _ in 0..500 {
            if runtime.provider().await.is_some() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("OIDC provider did not become available in time");
    }

    fn query_param(url: &Url, name: &str) -> String {
        url.query_pairs()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.into_owned())
            .unwrap_or_else(|| panic!("query param {name} present in {url}"))
    }

    /// The Set-Cookie value minus attributes, e.g. `signaldb_oidc_pending=abc`.
    fn cookie_pair(set_cookie: &str) -> &str {
        set_cookie.split(';').next().expect("cookie name=value")
    }

    #[tokio::test]
    async fn start_returns_404_when_oidc_unconfigured() {
        let state = test_state(None).await;
        let app = create_router(state);
        let request = Request::builder()
            .uri("/ui/session/oidc/start")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn start_returns_503_naming_issuer_while_unavailable() {
        // No mocks registered: discovery can never succeed, so the runtime
        // stays `unavailable` for the whole test - no race to worry about.
        let server = MockServer::start().await;
        let state = test_state(Some(oidc_config(server.uri(), None))).await;
        let app = create_router(state);
        let request = Request::builder()
            .uri("/ui/session/oidc/start")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(body["error"].as_str().unwrap().contains(&server.uri()));
    }

    #[tokio::test]
    async fn start_redirects_with_state_nonce_pkce_and_sets_lax_pending_cookie() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let redirect_url = "https://signaldb.example.com/ui/session/oidc/callback".to_string();
        let state = test_state(Some(oidc_config(server.uri(), Some(redirect_url.clone())))).await;
        wait_for_ready(&state).await;
        let app = create_router(state);

        let request = Request::builder()
            .uri("/ui/session/oidc/start")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::FOUND);

        let location = response
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let url = Url::parse(&location).unwrap();
        assert!(location.starts_with(&format!("{}/authorize", server.uri())));
        assert_eq!(query_param(&url, "response_type"), "code");
        assert_eq!(query_param(&url, "client_id"), "test-client");
        assert_eq!(query_param(&url, "redirect_uri"), redirect_url);
        assert_eq!(query_param(&url, "code_challenge_method"), "S256");
        assert!(!query_param(&url, "state").is_empty());
        assert!(!query_param(&url, "nonce").is_empty());
        assert!(!query_param(&url, "code_challenge").is_empty());
        for unset in ["prompt", "max_age", "acr_values"] {
            assert!(
                !url.query_pairs().any(|(k, _)| k == unset),
                "{unset} must not be sent when unconfigured: {url}"
            );
        }

        let set_cookie = response
            .headers()
            .get(header::SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(cookie_pair(set_cookie).starts_with("signaldb_oidc_pending="));
        assert!(set_cookie.contains("HttpOnly"));
        assert!(set_cookie.contains("Secure"));
        assert!(set_cookie.contains("SameSite=Lax"));
        assert!(!set_cookie.contains("SameSite=Strict"));
        assert!(set_cookie.contains("Path=/ui/session/oidc"));
        assert!(set_cookie.contains("Max-Age=300"));
    }

    #[tokio::test]
    async fn start_sends_configured_prompt_max_age_and_acr_values() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let config = OidcConfig {
            provider: OidcProviderConfig {
                prompt: vec![OidcPrompt::Login, OidcPrompt::Consent],
                max_age_secs: Some(300),
                acr_values: vec!["mfa".to_string(), "phr".to_string()],
                ..oidc_config(server.uri(), Some(REDIRECT_URL.to_string())).provider
            },
            ..oidc_config(server.uri(), Some(REDIRECT_URL.to_string()))
        };
        let state = test_state(Some(config)).await;
        wait_for_ready(&state).await;
        let app = create_router(state);

        let request = Request::builder()
            .uri("/ui/session/oidc/start")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::FOUND);
        let location = response.headers().get(header::LOCATION).unwrap();
        let url = Url::parse(location.to_str().unwrap()).unwrap();
        assert_eq!(query_param(&url, "prompt"), "login consent");
        assert_eq!(query_param(&url, "max_age"), "300");
        assert_eq!(query_param(&url, "acr_values"), "mfa phr");
    }

    #[tokio::test]
    async fn start_derives_redirect_uri_from_public_api_url_when_unset() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state_with_public(
            Some(oidc_config(server.uri(), None)),
            PublicEndpointsConfig {
                api_url: Some("https://signaldb.example.com".to_string()),
                ..Default::default()
            },
        )
        .await;
        wait_for_ready(&state).await;
        let app = create_router(state);

        let request = Request::builder()
            .uri("/ui/session/oidc/start")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::FOUND);

        let location = response
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let url = Url::parse(&location).unwrap();
        assert_eq!(
            query_param(&url, "redirect_uri"),
            "https://signaldb.example.com/ui/session/oidc/callback"
        );
    }

    /// Regression for the header-spoofing vulnerability: a request carrying
    /// forwarded/host headers claiming an attacker origin must still produce
    /// the `[public].api_url`-derived `redirect_uri` — request headers are
    /// never trusted for the OIDC callback.
    #[tokio::test]
    async fn start_ignores_forwarded_and_host_headers_for_redirect_uri() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state_with_public(
            Some(oidc_config(server.uri(), None)),
            PublicEndpointsConfig {
                api_url: Some("https://signaldb.example.com".to_string()),
                ..Default::default()
            },
        )
        .await;
        wait_for_ready(&state).await;
        let app = create_router(state);

        let request = Request::builder()
            .uri("/ui/session/oidc/start")
            .header("X-Forwarded-Host", "evil.example")
            .header("Host", "evil.example")
            .header("X-Forwarded-Proto", "http")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::FOUND);

        let location = response
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let url = Url::parse(&location).unwrap();
        assert_eq!(
            query_param(&url, "redirect_uri"),
            "https://signaldb.example.com/ui/session/oidc/callback"
        );
    }

    #[tokio::test]
    async fn start_prefers_configured_redirect_url_over_public_api_url() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let redirect_url = "https://configured.example.com/ui/session/oidc/callback".to_string();
        let state = test_state_with_public(
            Some(oidc_config(server.uri(), Some(redirect_url.clone()))),
            PublicEndpointsConfig {
                api_url: Some("https://signaldb.example.com".to_string()),
                ..Default::default()
            },
        )
        .await;
        wait_for_ready(&state).await;
        let app = create_router(state);

        let request = Request::builder()
            .uri("/ui/session/oidc/start")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::FOUND);

        let location = response
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let url = Url::parse(&location).unwrap();
        assert_eq!(query_param(&url, "redirect_uri"), redirect_url);
    }

    /// Drives a real `/start` request to capture the actual, randomly
    /// generated state/nonce/PKCE and the pending cookie the callback needs
    /// — the callback tests below can't invent these values themselves.
    struct StartedLogin {
        state: String,
        nonce: String,
        pending_cookie: String,
    }

    async fn drive_start(app: &axum::Router, redirect: Option<&str>) -> StartedLogin {
        drive_start_at(app, "/ui/session/oidc", redirect).await
    }

    async fn drive_start_at(
        app: &axum::Router,
        base: &str,
        redirect: Option<&str>,
    ) -> StartedLogin {
        let mut uri = format!("{base}/start");
        if let Some(redirect) = redirect {
            let mut query = url::form_urlencoded::Serializer::new(String::new());
            query.append_pair("redirect", redirect);
            uri.push('?');
            uri.push_str(&query.finish());
        }
        let request = Request::builder().uri(uri).body(Body::empty()).unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::FOUND);
        let location = response
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap();
        let url = Url::parse(location).unwrap();
        let pending_cookie = response
            .headers()
            .get(header::SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        StartedLogin {
            state: query_param(&url, "state"),
            nonce: query_param(&url, "nonce"),
            pending_cookie: cookie_pair(&pending_cookie).to_string(),
        }
    }

    async fn drive_callback(
        app: &axum::Router,
        code: Option<&str>,
        state: Option<&str>,
        pending_cookie: Option<&str>,
    ) -> axum::response::Response {
        drive_callback_at(app, "/ui/session/oidc", code, state, pending_cookie).await
    }

    async fn drive_callback_at(
        app: &axum::Router,
        base: &str,
        code: Option<&str>,
        state: Option<&str>,
        pending_cookie: Option<&str>,
    ) -> axum::response::Response {
        let mut uri = format!("{base}/callback");
        let mut params = vec![];
        if let Some(code) = code {
            params.push(format!("code={code}"));
        }
        if let Some(state) = state {
            params.push(format!("state={state}"));
        }
        if !params.is_empty() {
            uri.push('?');
            uri.push_str(&params.join("&"));
        }
        let mut builder = Request::builder().uri(uri);
        if let Some(cookie) = pending_cookie {
            builder = builder.header(header::COOKIE, cookie);
        }
        app.clone()
            .oneshot(builder.body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    /// `expected_redirect`: `Some(target)` when a pending cookie was read
    /// (so the rejection carries the original `redirect` target), `None`
    /// for a rejection that happens before the cookie is ever read.
    fn assert_generic_rejection_without_session(
        response: &axum::response::Response,
        expected_redirect: Option<&str>,
    ) {
        assert_eq!(response.status(), StatusCode::FOUND);
        let location = response
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap();
        let expected = match expected_redirect {
            Some(target) => {
                let mut query = url::form_urlencoded::Serializer::new(String::new());
                query.append_pair("error", "sso_failed");
                query.append_pair("redirect", target);
                format!("/login?{}", query.finish())
            }
            None => "/login?error=sso_failed".to_string(),
        };
        assert_eq!(location, expected);
        // A rejection may clear the pending cookie but must never set a
        // session cookie.
        for value in response.headers().get_all(header::SET_COOKIE) {
            assert!(!value.to_str().unwrap().starts_with("signaldb_session="));
        }
    }

    const REDIRECT_URL: &str = "https://signaldb.example.com/ui/session/oidc/callback";

    #[tokio::test]
    async fn callback_links_verified_email_to_existing_user_and_issues_session() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;

        let catalog = state.catalog().clone();
        let password_hash = common::auth::hash_password("correct horse battery staple").unwrap();
        let user = catalog
            .create_user(
                "alice@example.com",
                Some("Alice"),
                Some(&password_hash),
                false,
            )
            .await
            .unwrap();
        catalog
            .upsert_tenant_membership(&user.id, "acme", MembershipRole::Viewer)
            .await
            .unwrap();

        let app = create_router(state);
        let login = drive_start(&app, None).await;
        let id_token = sign_id_token(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-1",
            &login.nonce,
            Some("alice@example.com"),
            Some(true),
            Some("Alice"),
            chrono::Duration::minutes(5),
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("test-code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;

        assert_eq!(response.status(), StatusCode::FOUND);
        assert_eq!(
            response
                .headers()
                .get(header::LOCATION)
                .unwrap()
                .to_str()
                .unwrap(),
            "/logs"
        );
        let session_cookie = response
            .headers()
            .get_all(header::SET_COOKIE)
            .iter()
            .map(|v| v.to_str().unwrap().to_string())
            .find(|v| v.starts_with("signaldb_session="))
            .expect("session cookie set");

        // The identity is linked, not duplicated: whoami over the new
        // session names the same account the password login would.
        let cookie = cookie_pair(&session_cookie).to_string();
        let token = cookie.trim_start_matches(&format!("{SESSION_COOKIE}="));
        let session = catalog
            .get_valid_session(&hash_session_token(token))
            .await
            .unwrap()
            .expect("callback session is valid");
        assert_eq!(session.auth_method, Some(SessionAuthMethod::Oidc));
        let request = Request::builder()
            .uri("/api/v1/whoami")
            .header(header::COOKIE, &cookie)
            .header("x-tenant-id", "acme")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["user"]["email"], "alice@example.com");
        assert_eq!(body["user_id"], user.id);

        let linked = catalog.get_user(&user.id).await.unwrap().unwrap();
        assert_eq!(linked.oidc_issuer.as_deref(), Some(server.uri().as_str()));
        assert_eq!(linked.oidc_subject.as_deref(), Some("idp-subject-1"));
        assert_eq!(
            linked.password_hash.as_deref(),
            Some(password_hash.as_str())
        );
    }

    #[tokio::test]
    async fn callback_records_the_provider_sid_and_subject_on_the_session() {
        for sid in [Some("provider-session-1"), None] {
            let server = MockServer::start().await;
            mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
            let state = test_state(Some(oidc_config(
                server.uri(),
                Some(REDIRECT_URL.to_string()),
            )))
            .await;
            wait_for_ready(&state).await;
            let catalog = state.catalog().clone();
            let user = catalog
                .create_user("alice@example.com", Some("Alice"), None, false)
                .await
                .unwrap();
            catalog
                .upsert_tenant_membership(&user.id, "acme", MembershipRole::Viewer)
                .await
                .unwrap();

            let app = create_router(state);
            let login = drive_start(&app, None).await;
            let id_token = match sid {
                Some(sid) => sign_id_token_with_group_claim(
                    KEY_1_PEM,
                    "kid1",
                    &server.uri(),
                    "test-client",
                    "idp-subject-1",
                    &login.nonce,
                    "alice@example.com",
                    "sid",
                    json!(sid),
                ),
                None => sign_id_token(
                    KEY_1_PEM,
                    "kid1",
                    &server.uri(),
                    "test-client",
                    "idp-subject-1",
                    &login.nonce,
                    Some("alice@example.com"),
                    Some(true),
                    Some("Alice"),
                    chrono::Duration::minutes(5),
                ),
            };
            mount_token_response(&server, &id_token).await;

            let response = drive_callback(
                &app,
                Some("test-code"),
                Some(&login.state),
                Some(&login.pending_cookie),
            )
            .await;
            assert_session_issued(&response);

            let set_cookie = response
                .headers()
                .get_all(header::SET_COOKIE)
                .iter()
                .map(|v| v.to_str().unwrap().to_string())
                .find(|v| v.starts_with("signaldb_session="))
                .expect("session cookie set");
            let token = cookie_pair(&set_cookie).trim_start_matches(&format!("{SESSION_COOKIE}="));
            let session = catalog
                .get_valid_session(&hash_session_token(token))
                .await
                .unwrap()
                .expect("callback session is valid");
            assert_eq!(session.oidc_sid.as_deref(), sid);
            assert_eq!(session.oidc_subject.as_deref(), Some("idp-subject-1"));
            assert_eq!(session.oidc_issuer.as_deref(), Some(server.uri().as_str()));
        }
    }

    #[tokio::test]
    async fn callback_jit_creates_a_new_user_with_no_password() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;
        let catalog = state.catalog().clone();
        let app = create_router(state);

        let login = drive_start(&app, None).await;
        let id_token = sign_id_token(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-new",
            &login.nonce,
            Some("newperson@example.com"),
            Some(true),
            Some("New Person"),
            chrono::Duration::minutes(5),
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("test-code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_eq!(response.status(), StatusCode::FOUND);
        // A brand-new JIT-created user starts with no tenant membership, so
        // the callback refuses to issue a session (change: oidc-login,
        // "No membership means no session") — but the row it just
        // provisioned survives for an admin to grant one later.
        assert_eq!(
            response
                .headers()
                .get(header::LOCATION)
                .unwrap()
                .to_str()
                .unwrap(),
            "/login?error=no_membership&redirect=%2Flogs"
        );
        assert!(
            !response
                .headers()
                .get_all(header::SET_COOKIE)
                .iter()
                .any(|v| v.to_str().unwrap().starts_with("signaldb_session="))
        );

        let created = catalog
            .find_user_by_oidc_identity(&server.uri(), "idp-subject-new")
            .await
            .unwrap()
            .expect("JIT-created user exists");
        assert_eq!(created.email, "newperson@example.com");
        assert_eq!(created.display_name.as_deref(), Some("New Person"));
        assert!(created.password_hash.is_none());
        assert!(!created.is_instance_admin);
    }

    #[tokio::test]
    async fn callback_rejects_missing_pending_cookie() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;
        let app = create_router(state);

        let response = drive_callback(&app, Some("code"), Some("some-state"), None).await;
        // No pending cookie was ever read, so there is no trustworthy
        // redirect target to carry — the bare `sso_failed` code, no target.
        assert_generic_rejection_without_session(&response, None);
    }

    #[tokio::test]
    async fn callback_rejects_state_mismatch() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;
        let app = create_router(state);

        let login = drive_start(&app, None).await;
        let response = drive_callback(
            &app,
            Some("code"),
            Some("not-the-real-state"),
            Some(&login.pending_cookie),
        )
        .await;
        assert_generic_rejection_without_session(&response, Some("/logs"));
    }

    #[tokio::test]
    async fn callback_rejects_bad_nonce() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;
        let app = create_router(state);

        let login = drive_start(&app, None).await;
        // Signed with a nonce that does NOT match the one `/start` minted.
        let id_token = sign_id_token(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-1",
            "wrong-nonce",
            Some("bob@example.com"),
            Some(true),
            None,
            chrono::Duration::minutes(5),
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_generic_rejection_without_session(&response, Some("/logs"));
    }

    #[tokio::test]
    async fn callback_rejects_bad_signature() {
        let server = MockServer::start().await;
        // JWKS advertises only `kid1`'s (KEY_1) public key.
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;
        let app = create_router(state);

        let login = drive_start(&app, None).await;
        // Signed with KEY_2 but the header claims `kid1` — the verifier
        // finds `kid1`'s (KEY_1) public key and the signature fails to
        // verify against it, a different failure than an unknown `kid`.
        let id_token = sign_id_token(
            KEY_2_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-1",
            &login.nonce,
            Some("bob@example.com"),
            Some(true),
            None,
            chrono::Duration::minutes(5),
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_generic_rejection_without_session(&response, Some("/logs"));
    }

    #[tokio::test]
    async fn callback_rejects_expired_token() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;
        let app = create_router(state);

        let login = drive_start(&app, None).await;
        let id_token = sign_id_token(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-1",
            &login.nonce,
            Some("bob@example.com"),
            Some(true),
            None,
            // Well past the crate's ~5 minute clock-skew leeway.
            chrono::Duration::minutes(-30),
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_generic_rejection_without_session(&response, Some("/logs"));
    }

    #[tokio::test]
    async fn callback_unverified_email_does_not_link_and_allowlist_refuses_jit() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let mut config = oidc_config(server.uri(), Some(REDIRECT_URL.to_string()));
        config.provider.allowed_email_domains = Some(vec!["nowhere.example".to_string()]);
        let state = test_state(Some(config)).await;
        wait_for_ready(&state).await;

        let catalog = state.catalog().clone();
        let password_hash = common::auth::hash_password("correct horse battery staple").unwrap();
        let user = catalog
            .create_user(
                "alice@example.com",
                Some("Alice"),
                Some(&password_hash),
                false,
            )
            .await
            .unwrap();

        let app = create_router(state);
        let login = drive_start(&app, None).await;
        let id_token = sign_id_token(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-unverified",
            &login.nonce,
            // Same email as the existing user, but NOT verified: must be
            // treated as no match rather than linked (design decision 3).
            Some("alice@example.com"),
            Some(false),
            None,
            chrono::Duration::minutes(5),
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_generic_rejection_without_session(&response, Some("/logs"));

        let unchanged = catalog.get_user(&user.id).await.unwrap().unwrap();
        assert!(unchanged.oidc_issuer.is_none(), "must not have been linked");
        assert!(
            catalog
                .find_user_by_oidc_identity(&server.uri(), "idp-subject-unverified")
                .await
                .unwrap()
                .is_none(),
            "must not have JIT-created a user either"
        );
    }

    #[tokio::test]
    async fn callback_allowlist_refuses_outside_identity_and_creates_no_user() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let mut config = oidc_config(server.uri(), Some(REDIRECT_URL.to_string()));
        config.provider.allowed_email_domains = Some(vec!["example.com".to_string()]);
        let state = test_state(Some(config)).await;
        wait_for_ready(&state).await;
        let catalog = state.catalog().clone();
        let users_before = catalog.list_users().await.unwrap().len();

        let app = create_router(state);
        let login = drive_start(&app, None).await;
        let id_token = sign_id_token(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-mallory",
            &login.nonce,
            Some("mallory@evil.test"),
            Some(true),
            None,
            chrono::Duration::minutes(5),
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_generic_rejection_without_session(&response, Some("/logs"));
        assert_eq!(catalog.list_users().await.unwrap().len(), users_before);
    }

    #[tokio::test]
    async fn callback_refuses_disabled_user() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;
        let catalog = state.catalog().clone();
        let user = catalog
            .create_oidc_user(
                "disabled@example.com",
                Some("Disabled"),
                &server.uri(),
                "idp-subject-disabled",
            )
            .await
            .unwrap();
        catalog.set_user_disabled(&user.id, true).await.unwrap();

        let app = create_router(state);
        let login = drive_start(&app, None).await;
        let id_token = sign_id_token(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-disabled",
            &login.nonce,
            Some("disabled@example.com"),
            Some(true),
            None,
            chrono::Duration::minutes(5),
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_generic_rejection_without_session(&response, Some("/logs"));
    }

    #[tokio::test]
    async fn callback_disabled_user_matched_by_email_is_refused_and_not_linked() {
        // Distinct from `callback_refuses_disabled_user` above: that test's
        // identity already matches by `(issuer, subject)` (the first
        // resolution branch). This one is a disabled *local* user with no
        // existing OIDC identity, matched only via the verified-email link
        // branch — `resolve_identity` must not call `link_oidc_identity`
        // before the caller's `disabled_at` check has a chance to refuse.
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;
        let catalog = state.catalog().clone();
        let password_hash = common::auth::hash_password("correct horse battery staple").unwrap();
        let user = catalog
            .create_user(
                "disabled-local@example.com",
                Some("Disabled Local"),
                Some(&password_hash),
                false,
            )
            .await
            .unwrap();
        catalog.set_user_disabled(&user.id, true).await.unwrap();

        let app = create_router(state);
        let login = drive_start(&app, None).await;
        let id_token = sign_id_token(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-disabled-local",
            &login.nonce,
            Some("disabled-local@example.com"),
            Some(true),
            None,
            chrono::Duration::minutes(5),
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_generic_rejection_without_session(&response, Some("/logs"));

        let unchanged = catalog.get_user(&user.id).await.unwrap().unwrap();
        assert!(
            unchanged.oidc_issuer.is_none(),
            "disabled user must not have been linked"
        );
        assert!(
            catalog
                .find_user_by_oidc_identity(&server.uri(), "idp-subject-disabled-local")
                .await
                .unwrap()
                .is_none(),
            "no identity should have been linked for a disabled user"
        );
    }

    #[tokio::test]
    async fn callback_rejects_audience_mismatch() {
        // Pins that `openidconnect`'s `IdTokenVerifier` enforces `aud`: an ID
        // token signed for a different client must be rejected generically,
        // just like a bad nonce or signature.
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;
        let app = create_router(state);

        let login = drive_start(&app, None).await;
        let id_token = sign_id_token(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            // Configured client_id is "test-client"; this token is minted
            // for a different audience entirely.
            "some-other-client",
            "idp-subject-1",
            &login.nonce,
            Some("bob@example.com"),
            Some(true),
            None,
            chrono::Duration::minutes(5),
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_generic_rejection_without_session(&response, Some("/logs"));
    }

    #[tokio::test]
    async fn callback_rejects_code_replay() {
        // Defense-in-depth pin: this relying party relies on the IdP
        // refusing to redeem an authorization code twice. Model that by
        // capping the token-endpoint mock at one successful redemption; the
        // second callback submission (same pending cookie, same code) must
        // be rejected generically with no second session minted.
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;
        // Pre-provisioned with a tenant membership so the first redemption
        // issues a session (a bare JIT-created identity would instead hit
        // the zero-membership refusal — orthogonal to what this test pins).
        let catalog = state.catalog().clone();
        let replay_user = catalog
            .create_user("replay@example.com", Some("Replay"), None, false)
            .await
            .unwrap();
        catalog
            .upsert_tenant_membership(&replay_user.id, "acme", MembershipRole::Viewer)
            .await
            .unwrap();
        let app = create_router(state);

        let login = drive_start(&app, None).await;
        let id_token = sign_id_token(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-replay",
            &login.nonce,
            Some("replay@example.com"),
            Some(true),
            None,
            chrono::Duration::minutes(5),
        );
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "access_token": "test-access-token",
                "token_type": "Bearer",
                "id_token": id_token,
            })))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                "error": "invalid_grant",
            })))
            .mount(&server)
            .await;

        let first = drive_callback(
            &app,
            Some("test-code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_eq!(first.status(), StatusCode::FOUND);
        assert!(
            first
                .headers()
                .get_all(header::SET_COOKIE)
                .iter()
                .any(|v| v.to_str().unwrap().starts_with("signaldb_session=")),
            "first redemption should succeed"
        );

        let second = drive_callback(
            &app,
            Some("test-code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_generic_rejection_without_session(&second, Some("/logs"));
    }

    #[tokio::test]
    async fn callback_links_existing_user_outside_allowlist_via_verified_email() {
        // Default (`allowlist_applies_to_linking` off): `allowed_email_domains`
        // gates only JIT creation, so an existing user outside the allowlist
        // can still link and log in via SSO once matched by verified email.
        let (response, (_, subject)) =
            login_existing_user("carol@outside.example", &["allowed.example"], false, false).await;
        assert_session_issued(&response);
        assert_eq!(subject.as_deref(), Some("idp-subject-existing"));
    }

    /// Drives an SSO login for an existing password user (with a tenant
    /// membership) whose verified email is `email`, under the given allowlist
    /// and linking opt-in. `pre_linked` links the user to the IdP subject
    /// beforehand. Returns the callback response and the user's resulting
    /// `(oidc_issuer, oidc_subject)`.
    async fn login_existing_user(
        email: &str,
        allowlist: &[&str],
        applies_to_linking: bool,
        pre_linked: bool,
    ) -> (axum::response::Response, (Option<String>, Option<String>)) {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let mut config = oidc_config(server.uri(), Some(REDIRECT_URL.to_string()));
        config.provider.allowed_email_domains =
            Some(allowlist.iter().map(|d| d.to_string()).collect());
        config.provider.allowlist_applies_to_linking = applies_to_linking;
        let state = test_state(Some(config)).await;
        wait_for_ready(&state).await;

        let catalog = state.catalog().clone();
        let password_hash = common::auth::hash_password("correct horse battery staple").unwrap();
        let user = catalog
            .create_user(email, Some("Existing"), Some(&password_hash), false)
            .await
            .unwrap();
        catalog
            .upsert_tenant_membership(&user.id, "acme", MembershipRole::Viewer)
            .await
            .unwrap();
        if pre_linked {
            catalog
                .link_oidc_identity(&user.id, &server.uri(), "idp-subject-existing")
                .await
                .unwrap();
        }

        let app = create_router(state);
        let login = drive_start(&app, None).await;
        let id_token = sign_id_token(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-existing",
            &login.nonce,
            Some(email),
            Some(true),
            None,
            chrono::Duration::minutes(5),
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        let after = catalog.get_user(&user.id).await.unwrap().unwrap();
        (response, (after.oidc_issuer, after.oidc_subject))
    }

    #[tokio::test]
    async fn callback_refuses_linking_outside_allowlist_when_opted_in() {
        let (response, identity) =
            login_existing_user("carol@outside.example", &["allowed.example"], true, false).await;
        assert_generic_rejection_without_session(&response, Some("/logs"));
        assert_eq!(identity, (None, None), "a refused link must write nothing");
    }

    #[tokio::test]
    async fn callback_links_inside_allowlist_case_insensitively_when_opted_in() {
        let (response, (issuer, subject)) =
            login_existing_user("bob@example.com", &["Example.COM"], true, false).await;
        assert_session_issued(&response);
        assert!(issuer.is_some());
        assert_eq!(subject.as_deref(), Some("idp-subject-existing"));
    }

    #[tokio::test]
    async fn callback_keeps_existing_link_outside_allowlist_when_opted_in() {
        let (response, (_, subject)) =
            login_existing_user("carol@outside.example", &["allowed.example"], true, true).await;
        assert_session_issued(&response);
        assert_eq!(subject.as_deref(), Some("idp-subject-existing"));
    }

    #[tokio::test]
    async fn callback_recovers_from_jwks_rotation_on_unknown_kid() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;
        // Pre-provisioned with a tenant membership so a successful rotation
        // recovery is distinguishable from the separate zero-membership
        // refusal by session-cookie presence alone.
        let catalog = state.catalog().clone();
        let rotated_user = catalog
            .create_user("rotated@example.com", Some("Rotated"), None, false)
            .await
            .unwrap();
        catalog
            .upsert_tenant_membership(&rotated_user.id, "acme", MembershipRole::Viewer)
            .await
            .unwrap();
        let app = create_router(state);

        let login = drive_start(&app, None).await;
        // Signed with a second key/kid that the JWKS served at discovery
        // time never advertised.
        let id_token = sign_id_token(
            KEY_2_PEM,
            "kid2",
            &server.uri(),
            "test-client",
            "idp-subject-rotated",
            &login.nonce,
            Some("rotated@example.com"),
            Some(true),
            None,
            chrono::Duration::minutes(5),
        );
        mount_token_response(&server, &id_token).await;

        // The cached JWKS (kid1 only) rejects the first verification
        // attempt with `NoMatchingKey`; a refetch of `/jwks` (now serving
        // both keys) must succeed on retry.
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "keys": [jwk_json(KEY_1_PEM, "kid1"), jwk_json(KEY_2_PEM, "kid2")],
            })))
            .mount(&server)
            .await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_eq!(response.status(), StatusCode::FOUND);
        assert_eq!(
            response
                .headers()
                .get(header::LOCATION)
                .unwrap()
                .to_str()
                .unwrap(),
            "/logs"
        );
        assert!(
            response
                .headers()
                .get_all(header::SET_COOKIE)
                .iter()
                .any(|v| v.to_str().unwrap().starts_with("signaldb_session=")),
            "JWKS rotation should have let the login through"
        );
    }

    #[tokio::test]
    async fn invalid_oidc_config_fails_startup_naming_the_setting() {
        // Group 1 already covers `OidcConfig::validate()` exhaustively;
        // this pins that the router's actual startup path
        // (`Configuration::load_from_path`, which `cli::run` calls) still
        // fails hard on it rather than silently degrading like an
        // unreachable issuer does.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("signaldb.toml");
        std::fs::write(
            &path,
            r#"
            [auth.oidc]
            disable_password_login = true
            "#,
        )
        .unwrap();

        let error = Configuration::load_from_path(&path).unwrap_err();
        assert!(error.to_string().contains("issuer_url"));
    }

    #[tokio::test]
    async fn prompt_none_fails_startup_naming_the_setting() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("signaldb.toml");
        std::fs::write(
            &path,
            r#"
            [auth.oidc]
            issuer_url = "https://idp.example.com"
            client_id = "signaldb"
            client_secret = "s3cret"
            prompt = ["none"]
            "#,
        )
        .unwrap();

        let error = Configuration::load_from_path(&path).unwrap_err();
        assert!(error.to_string().contains("auth.oidc.prompt"), "{error}");
    }

    // --- max_age / acr_values enforcement on the ID token ---

    /// Drives a full SSO login for an existing `acme` member whose ID token
    /// carries the given `auth_time` and `acr` claims, against a provider
    /// configured by `configure`.
    async fn login_with_auth_claims(
        configure: impl FnOnce(&mut OidcConfig),
        auth_time: Option<chrono::DateTime<Utc>>,
        acr: Option<&str>,
    ) -> axum::response::Response {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let mut config = oidc_config(server.uri(), Some(REDIRECT_URL.to_string()));
        configure(&mut config);
        let state = test_state(Some(config)).await;
        wait_for_ready(&state).await;
        let catalog = state.catalog().clone();
        let user = catalog
            .create_user("alice@example.com", Some("Alice"), None, false)
            .await
            .unwrap();
        catalog
            .upsert_tenant_membership(&user.id, "acme", MembershipRole::Viewer)
            .await
            .unwrap();

        let app = create_router(state);
        let login = drive_start(&app, None).await;
        let claims = CoreIdTokenClaims::new(
            IssuerUrl::new(server.uri()).unwrap(),
            vec![Audience::new("test-client".to_string())],
            Utc::now() + chrono::Duration::minutes(5),
            Utc::now(),
            StandardClaims::new(SubjectIdentifier::new("idp-subject-1".to_string()))
                .set_email(Some(EndUserEmail::new("alice@example.com".to_string())))
                .set_email_verified(Some(true)),
            EmptyAdditionalClaims {},
        )
        .set_nonce(Some(OidcNonce::new(login.nonce.clone())))
        .set_auth_time(auth_time)
        .set_auth_context_ref(acr.map(|v| AuthenticationContextClass::new(v.to_string())));
        let id_token = CoreIdToken::new(
            claims,
            &signing_key(KEY_1_PEM, "kid1"),
            CoreJwsSigningAlgorithm::RsaSsaPkcs1V15Sha256,
            None,
            None,
        )
        .unwrap()
        .to_string();
        mount_token_response(&server, &id_token).await;

        drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await
    }

    fn assert_session_issued(response: &axum::response::Response) {
        assert_eq!(response.status(), StatusCode::FOUND);
        assert_eq!(response.headers().get(header::LOCATION).unwrap(), "/logs");
        assert!(
            response
                .headers()
                .get_all(header::SET_COOKIE)
                .iter()
                .any(|v| v.to_str().unwrap().starts_with("signaldb_session=")),
            "login should have issued a session"
        );
    }

    fn require_max_age(config: &mut OidcConfig) {
        config.provider.max_age_secs = Some(300);
    }

    fn require_mfa(config: &mut OidcConfig) {
        config.provider.acr_values = vec!["mfa".to_string(), "phr".to_string()];
    }

    #[tokio::test]
    async fn callback_rejects_auth_time_older_than_max_age() {
        // Past max_age by more than the clock-skew leeway.
        let stale = Utc::now() - chrono::Duration::seconds(300 + 120);
        let response = login_with_auth_claims(require_max_age, Some(stale), None).await;
        assert_generic_rejection_without_session(&response, Some("/logs"));
    }

    #[tokio::test]
    async fn callback_rejects_missing_auth_time_when_max_age_is_set() {
        let response = login_with_auth_claims(require_max_age, None, None).await;
        assert_generic_rejection_without_session(&response, Some("/logs"));
    }

    #[tokio::test]
    async fn callback_accepts_recent_auth_time_when_max_age_is_set() {
        let fresh = Utc::now() - chrono::Duration::seconds(60);
        let response = login_with_auth_claims(require_max_age, Some(fresh), None).await;
        assert_session_issued(&response);
    }

    #[tokio::test]
    async fn callback_rejects_unlisted_acr() {
        let response = login_with_auth_claims(require_mfa, None, Some("pwd")).await;
        assert_generic_rejection_without_session(&response, Some("/logs"));
    }

    #[tokio::test]
    async fn callback_rejects_missing_acr_when_acr_values_is_set() {
        let response = login_with_auth_claims(require_mfa, None, None).await;
        assert_generic_rejection_without_session(&response, Some("/logs"));
    }

    #[tokio::test]
    async fn callback_accepts_listed_acr() {
        let response = login_with_auth_claims(require_mfa, None, Some("phr")).await;
        assert_session_issued(&response);
    }

    // --- Group-claim -> membership mapping (tasks 3.2/3.3) ---

    /// Like [`test_state`] but with two tenants (`acme`, `globex`) and an
    /// `OidcConfig` that also carries `group_claim`/`group_mappings`, the
    /// shape every mapping test below needs.
    async fn test_state_with_mapping(mut config: OidcConfig) -> RouterAppState {
        config.provider.group_claim = Some("groups".to_string());
        let catalog = Catalog::new("sqlite::memory:").await.unwrap();
        let full_config = Configuration {
            auth: AuthConfig {
                tenants: vec![tenant("acme", "acme-key"), tenant("globex", "globex-key")],
                oidc: Some(config),
                ..Default::default()
            },
            ..Default::default()
        };
        catalog
            .sync_config_tenants(&full_config.auth)
            .await
            .unwrap();
        RouterAppState::new(catalog, full_config)
    }

    fn group_mapping(
        group: &str,
        tenant: &str,
        role: MembershipRole,
    ) -> common::config::GroupMapping {
        common::config::GroupMapping {
            group: group.to_string(),
            tenant: tenant.to_string(),
            role,
        }
    }

    #[tokio::test]
    async fn callback_grants_mapped_membership_when_token_carries_group() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let mut config = oidc_config(server.uri(), Some(REDIRECT_URL.to_string()));
        config.provider.group_mappings = vec![group_mapping(
            "observability-admins",
            "acme",
            MembershipRole::Admin,
        )];
        let state = test_state_with_mapping(config).await;
        wait_for_ready(&state).await;
        let catalog = state.catalog().clone();
        let app = create_router(state);

        let login = drive_start(&app, None).await;
        let id_token = sign_id_token_with_groups(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-mapped",
            &login.nonce,
            "mapped@example.com",
            "groups",
            &["observability-admins"],
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_eq!(response.status(), StatusCode::FOUND);
        assert!(
            response
                .headers()
                .get_all(header::SET_COOKIE)
                .iter()
                .any(|v| v.to_str().unwrap().starts_with("signaldb_session=")),
        );

        let user = catalog
            .find_user_by_oidc_identity(&server.uri(), "idp-subject-mapped")
            .await
            .unwrap()
            .expect("JIT-created user exists");
        let membership = catalog
            .get_tenant_membership(&user.id, "acme")
            .await
            .unwrap()
            .expect("mapped membership exists");
        assert_eq!(membership.role, MembershipRole::Admin);
        assert_eq!(membership.granted_by, GrantSource::OidcMapping);
        // Mapping SHALL NOT grant the instance-admin flag (spec).
        assert!(!user.is_instance_admin);
    }

    #[tokio::test]
    async fn callback_grants_highest_role_when_two_groups_map_to_the_same_tenant() {
        // Two rules both target `acme` at different roles; a token carrying
        // both groups must not crash the login on the `(user_id, tenant_id,
        // granted_by)` primary key. The user ends up with the higher role.
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let mut config = oidc_config(server.uri(), Some(REDIRECT_URL.to_string()));
        config.provider.group_mappings = vec![
            group_mapping("org-viewers", "acme", MembershipRole::Viewer),
            group_mapping("org-admins", "acme", MembershipRole::Admin),
        ];
        let state = test_state_with_mapping(config).await;
        wait_for_ready(&state).await;
        let catalog = state.catalog().clone();
        let app = create_router(state);

        let login = drive_start(&app, None).await;
        let id_token = sign_id_token_with_groups(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-double-mapped",
            &login.nonce,
            "double-mapped@example.com",
            "groups",
            &["org-viewers", "org-admins"],
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_eq!(
            response.status(),
            StatusCode::FOUND,
            "login must succeed despite two mappings targeting the same tenant"
        );

        let user = catalog
            .find_user_by_oidc_identity(&server.uri(), "idp-subject-double-mapped")
            .await
            .unwrap()
            .expect("JIT-created user exists");
        let membership = catalog
            .get_tenant_membership(&user.id, "acme")
            .await
            .unwrap()
            .expect("mapped membership exists");
        assert_eq!(membership.role, MembershipRole::Admin);
    }

    #[tokio::test]
    async fn callback_skips_mapping_to_a_nonexistent_tenant_and_still_succeeds() {
        // One rule maps to a tenant that was never created (typo or not yet
        // provisioned), another maps to a real tenant. The token carries
        // both groups: login must succeed, the valid mapping must apply,
        // and the unknown-tenant mapping must be silently skipped rather
        // than failing the whole sync (an FK violation would otherwise
        // reject the login for every user in that group).
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let mut config = oidc_config(server.uri(), Some(REDIRECT_URL.to_string()));
        config.provider.group_mappings = vec![
            group_mapping("ghost-team", "no-such-tenant", MembershipRole::Admin),
            group_mapping("observability-admins", "acme", MembershipRole::Viewer),
        ];
        let state = test_state_with_mapping(config).await;
        wait_for_ready(&state).await;
        let catalog = state.catalog().clone();
        let app = create_router(state);

        let login = drive_start(&app, None).await;
        let id_token = sign_id_token_with_groups(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-unknown-tenant",
            &login.nonce,
            "unknown-tenant@example.com",
            "groups",
            &["ghost-team", "observability-admins"],
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_eq!(
            response.status(),
            StatusCode::FOUND,
            "a mapping to an unknown tenant must not reject the login"
        );

        let user = catalog
            .find_user_by_oidc_identity(&server.uri(), "idp-subject-unknown-tenant")
            .await
            .unwrap()
            .expect("JIT-created user exists");
        let acme_membership = catalog
            .get_tenant_membership(&user.id, "acme")
            .await
            .unwrap()
            .expect("the valid mapping was still applied");
        assert_eq!(acme_membership.role, MembershipRole::Viewer);
        assert!(
            catalog
                .get_tenant_membership(&user.id, "no-such-tenant")
                .await
                .unwrap()
                .is_none(),
            "the unknown-tenant mapping must not produce a membership row"
        );
    }

    #[tokio::test]
    async fn callback_lost_group_removes_only_mapped_row_and_leaves_local_membership() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let (state, user_id) = state_with_mapped_and_local_membership(
            &server,
            "idp-subject-loses-group",
            "loses-group@example.com",
        )
        .await;
        let catalog = state.catalog().clone();

        let app = create_router(state);
        let login = drive_start(&app, None).await;
        // This login's token no longer carries `observability-admins`.
        let id_token = sign_id_token_with_groups(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-loses-group",
            &login.nonce,
            "loses-group@example.com",
            "groups",
            &[],
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_eq!(response.status(), StatusCode::FOUND);

        assert!(
            catalog
                .get_tenant_membership(&user_id, "globex")
                .await
                .unwrap()
                .is_none(),
            "the mapped membership must be removed once the group disappears"
        );
        let local = catalog
            .get_tenant_membership(&user_id, "acme")
            .await
            .unwrap()
            .expect("the locally granted membership must survive");
        assert_eq!(local.role, MembershipRole::Viewer);
        assert_eq!(local.granted_by, GrantSource::Local);
    }

    /// A mapping-config state plus an OIDC user who holds a mapped `admin`
    /// row in `globex` (from an earlier login) and a local `viewer` row in
    /// `acme`.
    async fn state_with_mapped_and_local_membership(
        server: &MockServer,
        subject: &str,
        email: &str,
    ) -> (RouterAppState, String) {
        let mut config = oidc_config(server.uri(), Some(REDIRECT_URL.to_string()));
        config.provider.group_mappings = vec![group_mapping(
            "observability-admins",
            "globex",
            MembershipRole::Admin,
        )];
        let state = test_state_with_mapping(config).await;
        wait_for_ready(&state).await;
        let catalog = state.catalog();
        let user = catalog
            .create_oidc_user(email, None, &server.uri(), subject)
            .await
            .unwrap();
        catalog
            .sync_oidc_memberships(&user.id, &[("globex".to_string(), MembershipRole::Admin)])
            .await
            .unwrap();
        catalog
            .upsert_tenant_membership(&user.id, "acme", MembershipRole::Viewer)
            .await
            .unwrap();
        (state, user.id)
    }

    async fn assert_mapped_and_local_membership_kept(catalog: &Catalog, user_id: &str) {
        let mapped = catalog
            .get_tenant_membership(user_id, "globex")
            .await
            .unwrap()
            .expect("an absent group claim must not revoke the mapped membership");
        assert_eq!(mapped.role, MembershipRole::Admin);
        assert_eq!(mapped.granted_by, GrantSource::OidcMapping);
        let local = catalog
            .get_tenant_membership(user_id, "acme")
            .await
            .unwrap()
            .expect("the locally granted membership must survive");
        assert_eq!(local.granted_by, GrantSource::Local);
    }

    #[tokio::test]
    async fn callback_keeps_mapped_memberships_when_group_claim_is_absent_without_userinfo() {
        let server = MockServer::start().await;
        mount_discovery(&server, vec![jwk_json(KEY_1_PEM, "kid1")], &[]).await;
        let (state, user_id) = state_with_mapped_and_local_membership(
            &server,
            "idp-subject-absent",
            "absent@example.com",
        )
        .await;
        let catalog = state.catalog().clone();
        let app = create_router(state);

        let response = login_with_userinfo(
            &app,
            &server,
            "idp-subject-absent",
            Some("absent@example.com"),
            Some(true),
            ResponseTemplate::new(200),
            0,
        )
        .await;
        assert_session_issued(&response);
        assert_mapped_and_local_membership_kept(&catalog, &user_id).await;
    }

    #[tokio::test]
    async fn callback_keeps_mapped_memberships_when_userinfo_omits_group_claim() {
        let server = MockServer::start().await;
        mount_discovery(
            &server,
            vec![jwk_json(KEY_1_PEM, "kid1")],
            &[("userinfo_endpoint", "/userinfo")],
        )
        .await;
        let (state, user_id) = state_with_mapped_and_local_membership(
            &server,
            "idp-subject-omitted",
            "omitted@example.com",
        )
        .await;
        let catalog = state.catalog().clone();
        let app = create_router(state);

        let response = login_with_userinfo(
            &app,
            &server,
            "idp-subject-omitted",
            Some("omitted@example.com"),
            Some(true),
            ResponseTemplate::new(200).set_body_json(json!({ "sub": "idp-subject-omitted" })),
            1,
        )
        .await;
        assert_session_issued(&response);
        assert_mapped_and_local_membership_kept(&catalog, &user_id).await;
    }

    #[tokio::test]
    async fn callback_keeps_mapped_memberships_when_group_claim_is_malformed() {
        let server = MockServer::start().await;
        mount_discovery(&server, vec![jwk_json(KEY_1_PEM, "kid1")], &[]).await;
        let (state, user_id) = state_with_mapped_and_local_membership(
            &server,
            "idp-subject-malformed",
            "malformed@example.com",
        )
        .await;
        let catalog = state.catalog().clone();
        let app = create_router(state);

        let login = drive_start(&app, None).await;
        let id_token = sign_id_token_with_group_claim(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-malformed",
            &login.nonce,
            "malformed@example.com",
            "groups",
            json!({ "observability-admins": true }),
        );
        mount_token_response(&server, &id_token).await;
        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_session_issued(&response);
        assert_mapped_and_local_membership_kept(&catalog, &user_id).await;
    }

    #[tokio::test]
    async fn callback_without_mapping_config_makes_no_membership_writes() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        // No `group_mappings` configured at all: `group_claim` alone must
        // not be enough to trigger a sync (spec: "no mapping, no membership
        // changes").
        let config = oidc_config(server.uri(), Some(REDIRECT_URL.to_string()));
        let state = test_state_with_mapping(config).await;
        wait_for_ready(&state).await;
        let catalog = state.catalog().clone();

        let user = catalog
            .create_oidc_user(
                "no-mapping@example.com",
                Some("No Mapping"),
                &server.uri(),
                "idp-subject-no-mapping",
            )
            .await
            .unwrap();
        catalog
            .upsert_tenant_membership(&user.id, "acme", MembershipRole::Viewer)
            .await
            .unwrap();
        let before = catalog.list_memberships_for_user(&user.id).await.unwrap();

        let app = create_router(state);
        let login = drive_start(&app, None).await;
        let id_token = sign_id_token_with_groups(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-no-mapping",
            &login.nonce,
            "no-mapping@example.com",
            "groups",
            &["observability-admins"],
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_eq!(response.status(), StatusCode::FOUND);

        let after = catalog.list_memberships_for_user(&user.id).await.unwrap();
        assert_eq!(
            before.len(),
            after.len(),
            "memberships after login must be exactly the memberships before"
        );
        assert_eq!(after[0].role, MembershipRole::Viewer);
        assert_eq!(after[0].granted_by, GrantSource::Local);
    }

    // --- Userinfo fallback for claims the ID token lacks ---

    /// Drive a full login whose ID token carries only the given email
    /// claims (no name, no groups) while `/userinfo` answers with `userinfo`,
    /// expected to be called `calls` times.
    async fn login_with_userinfo(
        app: &axum::Router,
        server: &MockServer,
        subject: &str,
        email: Option<&str>,
        email_verified: Option<bool>,
        userinfo: ResponseTemplate,
        calls: u64,
    ) -> axum::response::Response {
        let login = drive_start(app, None).await;
        let id_token = sign_id_token(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            subject,
            &login.nonce,
            email,
            email_verified,
            None,
            chrono::Duration::minutes(5),
        );
        mount_token_response(server, &id_token).await;
        mount_userinfo(server, userinfo, calls).await;
        drive_callback(
            app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await
    }

    #[tokio::test]
    async fn callback_grants_mapped_membership_from_groups_only_in_userinfo() {
        let server = MockServer::start().await;
        mount_discovery(
            &server,
            vec![jwk_json(KEY_1_PEM, "kid1")],
            &[("userinfo_endpoint", "/userinfo")],
        )
        .await;
        let mut config = oidc_config(server.uri(), Some(REDIRECT_URL.to_string()));
        config.provider.group_mappings = vec![group_mapping(
            "observability-admins",
            "acme",
            MembershipRole::Admin,
        )];
        let state = test_state_with_mapping(config).await;
        wait_for_ready(&state).await;
        let catalog = state.catalog().clone();
        let app = create_router(state);

        let response = login_with_userinfo(
            &app,
            &server,
            "idp-subject-userinfo-groups",
            Some("userinfo-groups@example.com"),
            Some(true),
            ResponseTemplate::new(200).set_body_json(json!({
                "sub": "idp-subject-userinfo-groups",
                "groups": ["observability-admins"],
            })),
            1,
        )
        .await;
        assert_eq!(response.status(), StatusCode::FOUND);
        assert_eq!(
            response.headers().get(header::LOCATION).unwrap(),
            "/logs",
            "login must succeed"
        );

        let user = catalog
            .find_user_by_oidc_identity(&server.uri(), "idp-subject-userinfo-groups")
            .await
            .unwrap()
            .expect("JIT-created user exists");
        let membership = catalog
            .get_tenant_membership(&user.id, "acme")
            .await
            .unwrap()
            .expect("membership mapped from the userinfo groups");
        assert_eq!(membership.role, MembershipRole::Admin);
        assert_eq!(membership.granted_by, GrantSource::OidcMapping);
    }

    #[tokio::test]
    async fn callback_links_existing_user_via_verified_email_only_in_userinfo() {
        let server = MockServer::start().await;
        mount_discovery(
            &server,
            vec![jwk_json(KEY_1_PEM, "kid1")],
            &[("userinfo_endpoint", "/userinfo")],
        )
        .await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;
        let catalog = state.catalog().clone();
        let user = catalog
            .create_user("bob@example.com", Some("Bob"), None, false)
            .await
            .unwrap();
        catalog
            .upsert_tenant_membership(&user.id, "acme", MembershipRole::Viewer)
            .await
            .unwrap();

        let app = create_router(state);
        let response = login_with_userinfo(
            &app,
            &server,
            "idp-subject-bob",
            None,
            None,
            ResponseTemplate::new(200).set_body_json(json!({
                "sub": "idp-subject-bob",
                "email": "bob@example.com",
                "email_verified": true,
            })),
            1,
        )
        .await;
        assert_eq!(response.headers().get(header::LOCATION).unwrap(), "/logs");

        let linked = catalog.get_user(&user.id).await.unwrap().unwrap();
        assert_eq!(linked.oidc_issuer.as_deref(), Some(server.uri().as_str()));
        assert_eq!(linked.oidc_subject.as_deref(), Some("idp-subject-bob"));
    }

    #[tokio::test]
    async fn callback_refuses_login_when_userinfo_subject_differs() {
        let server = MockServer::start().await;
        mount_discovery(
            &server,
            vec![jwk_json(KEY_1_PEM, "kid1")],
            &[("userinfo_endpoint", "/userinfo")],
        )
        .await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;
        let catalog = state.catalog().clone();
        let user = catalog
            .create_user("victim@example.com", Some("Victim"), None, false)
            .await
            .unwrap();

        let app = create_router(state);
        let response = login_with_userinfo(
            &app,
            &server,
            "idp-subject-attacker",
            None,
            None,
            ResponseTemplate::new(200).set_body_json(json!({
                "sub": "idp-subject-victim",
                "email": "victim@example.com",
                "email_verified": true,
            })),
            1,
        )
        .await;
        assert_generic_rejection_without_session(&response, Some("/logs"));
        let untouched = catalog.get_user(&user.id).await.unwrap().unwrap();
        assert!(
            untouched.oidc_subject.is_none(),
            "no identity may be linked"
        );
    }

    #[tokio::test]
    async fn callback_refuses_login_and_keeps_mapped_memberships_when_userinfo_fails() {
        let server = MockServer::start().await;
        mount_discovery(
            &server,
            vec![jwk_json(KEY_1_PEM, "kid1")],
            &[("userinfo_endpoint", "/userinfo")],
        )
        .await;
        let mut config = oidc_config(server.uri(), Some(REDIRECT_URL.to_string()));
        config.provider.group_mappings = vec![group_mapping(
            "observability-admins",
            "globex",
            MembershipRole::Admin,
        )];
        let state = test_state_with_mapping(config).await;
        wait_for_ready(&state).await;
        let catalog = state.catalog().clone();
        let user = catalog
            .create_oidc_user(
                "flaky@example.com",
                Some("Flaky"),
                &server.uri(),
                "idp-subject-flaky",
            )
            .await
            .unwrap();
        catalog
            .sync_oidc_memberships(&user.id, &[("globex".to_string(), MembershipRole::Admin)])
            .await
            .unwrap();

        let app = create_router(state);
        // The ID token carries no `groups` claim; the IdP only puts it in
        // userinfo, which is down.
        let response = login_with_userinfo(
            &app,
            &server,
            "idp-subject-flaky",
            Some("flaky@example.com"),
            Some(true),
            ResponseTemplate::new(503),
            1,
        )
        .await;
        assert_generic_rejection_without_session(&response, Some("/logs"));
        let membership = catalog
            .get_tenant_membership(&user.id, "globex")
            .await
            .unwrap()
            .expect("an unanswered userinfo call must not revoke the mapped membership");
        assert_eq!(membership.role, MembershipRole::Admin);
    }

    #[tokio::test]
    async fn callback_uses_id_token_claims_when_userinfo_fails_and_groups_are_not_needed() {
        let server = MockServer::start().await;
        mount_discovery(
            &server,
            vec![jwk_json(KEY_1_PEM, "kid1")],
            &[("userinfo_endpoint", "/userinfo")],
        )
        .await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;
        let catalog = state.catalog().clone();
        let user = catalog
            .create_oidc_user(
                "carol@example.com",
                Some("Carol"),
                &server.uri(),
                "idp-subject-carol",
            )
            .await
            .unwrap();
        catalog
            .upsert_tenant_membership(&user.id, "acme", MembershipRole::Viewer)
            .await
            .unwrap();

        let app = create_router(state);
        // `email_verified` is missing, so userinfo is asked, and fails.
        let response = login_with_userinfo(
            &app,
            &server,
            "idp-subject-carol",
            Some("carol@example.com"),
            None,
            ResponseTemplate::new(500),
            1,
        )
        .await;
        assert_eq!(response.headers().get(header::LOCATION).unwrap(), "/logs");
    }

    #[tokio::test]
    async fn callback_does_not_call_userinfo_when_the_id_token_has_every_claim() {
        let server = MockServer::start().await;
        mount_discovery(
            &server,
            vec![jwk_json(KEY_1_PEM, "kid1")],
            &[("userinfo_endpoint", "/userinfo")],
        )
        .await;
        let mut config = oidc_config(server.uri(), Some(REDIRECT_URL.to_string()));
        config.provider.group_mappings = vec![group_mapping(
            "observability-admins",
            "acme",
            MembershipRole::Viewer,
        )];
        let state = test_state_with_mapping(config).await;
        wait_for_ready(&state).await;
        let app = create_router(state);

        let login = drive_start(&app, None).await;
        let id_token = sign_id_token_with_groups(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-complete",
            &login.nonce,
            "complete@example.com",
            "groups",
            &["observability-admins"],
        );
        mount_token_response(&server, &id_token).await;
        mount_userinfo(&server, ResponseTemplate::new(500), 0).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_eq!(response.headers().get(header::LOCATION).unwrap(), "/logs");
        server.verify().await;
    }

    // --- Redirect return-target (change: oidc-login, "SSO login returns to
    // where it started") ---

    #[tokio::test]
    async fn start_carries_a_safe_redirect_into_the_pending_cookie_and_callback_honours_it() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;
        // Pre-provisioned with a tenant membership: this test pins the
        // redirect-target carrying, orthogonal to the zero-membership
        // refusal a bare JIT-created identity would otherwise hit.
        let catalog = state.catalog().clone();
        let redirect_user = catalog
            .create_user("redirect-target@example.com", None, None, false)
            .await
            .unwrap();
        catalog
            .upsert_tenant_membership(&redirect_user.id, "acme", MembershipRole::Viewer)
            .await
            .unwrap();
        let app = create_router(state);

        let login = drive_start(&app, Some("/traces")).await;
        let id_token = sign_id_token(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-redirect",
            &login.nonce,
            Some("redirect-target@example.com"),
            Some(true),
            None,
            chrono::Duration::minutes(5),
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_eq!(response.status(), StatusCode::FOUND);
        assert_eq!(
            response
                .headers()
                .get(header::LOCATION)
                .unwrap()
                .to_str()
                .unwrap(),
            "/traces"
        );
    }

    #[tokio::test]
    async fn start_preserves_a_full_oauth_consent_url_as_the_redirect_target() {
        // The MCP OAuth consent screen depends on this exact round trip
        // (spec: "MCP OAuth consent rides the SSO session"): the consent
        // URL's own query string (client_id, state, ...) must survive intact.
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;
        let catalog = state.catalog().clone();
        let consent_user = catalog
            .create_user("consent-target@example.com", None, None, false)
            .await
            .unwrap();
        catalog
            .upsert_tenant_membership(&consent_user.id, "acme", MembershipRole::Viewer)
            .await
            .unwrap();
        let app = create_router(state);

        let consent_url = "/oauth/consent?client_id=mcp-client&state=xyz&redirect_uri=https%3A%2F%2Fclient.example%2Fcb";
        let login = drive_start(&app, Some(consent_url)).await;
        let id_token = sign_id_token(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-consent",
            &login.nonce,
            Some("consent-target@example.com"),
            Some(true),
            None,
            chrono::Duration::minutes(5),
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_eq!(response.status(), StatusCode::FOUND);
        assert_eq!(
            response
                .headers()
                .get(header::LOCATION)
                .unwrap()
                .to_str()
                .unwrap(),
            consent_url
        );
    }

    #[tokio::test]
    async fn start_falls_back_to_logs_for_an_unsafe_redirect_target() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;
        let catalog = state.catalog().clone();
        let unsafe_redirect_user = catalog
            .create_user("unsafe-redirect@example.com", None, None, false)
            .await
            .unwrap();
        catalog
            .upsert_tenant_membership(&unsafe_redirect_user.id, "acme", MembershipRole::Viewer)
            .await
            .unwrap();
        let app = create_router(state);

        let login = drive_start(&app, Some("https://evil.example/")).await;
        let id_token = sign_id_token(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-unsafe-redirect",
            &login.nonce,
            Some("unsafe-redirect@example.com"),
            Some(true),
            None,
            chrono::Duration::minutes(5),
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_eq!(response.status(), StatusCode::FOUND);
        assert_eq!(
            response
                .headers()
                .get(header::LOCATION)
                .unwrap()
                .to_str()
                .unwrap(),
            "/logs"
        );
    }

    // --- Zero-membership refusal (change: oidc-login, "No membership means
    // no session") ---

    #[tokio::test]
    async fn callback_refuses_non_admin_with_no_membership_but_keeps_the_jit_row() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;
        let catalog = state.catalog().clone();
        let app = create_router(state);

        let login = drive_start(&app, Some("/traces")).await;
        let id_token = sign_id_token(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-no-membership",
            &login.nonce,
            Some("no-membership@example.com"),
            Some(true),
            Some("No Membership"),
            chrono::Duration::minutes(5),
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_eq!(response.status(), StatusCode::FOUND);
        assert_eq!(
            response
                .headers()
                .get(header::LOCATION)
                .unwrap()
                .to_str()
                .unwrap(),
            "/login?error=no_membership&redirect=%2Ftraces"
        );
        for value in response.headers().get_all(header::SET_COOKIE) {
            assert!(!value.to_str().unwrap().starts_with("signaldb_session="));
        }

        let created = catalog
            .find_user_by_oidc_identity(&server.uri(), "idp-subject-no-membership")
            .await
            .unwrap();
        assert!(
            created.is_some(),
            "the JIT-provisioned user row must survive a no-membership refusal"
        );
    }

    #[tokio::test]
    async fn callback_allows_instance_admin_with_no_membership_to_get_a_session() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(oidc_config(
            server.uri(),
            Some(REDIRECT_URL.to_string()),
        )))
        .await;
        wait_for_ready(&state).await;
        let catalog = state.catalog().clone();
        // An existing instance admin with no tenant membership at all:
        // matched via the verified-email link path (not JIT-created, which
        // never sets `is_instance_admin`).
        catalog
            .create_user(
                "admin-no-membership@example.com",
                Some("Admin No Membership"),
                None,
                true,
            )
            .await
            .unwrap();

        let app = create_router(state);
        let login = drive_start(&app, Some("/traces")).await;
        let id_token = sign_id_token(
            KEY_1_PEM,
            "kid1",
            &server.uri(),
            "test-client",
            "idp-subject-admin-no-membership",
            &login.nonce,
            Some("admin-no-membership@example.com"),
            Some(true),
            None,
            chrono::Duration::minutes(5),
        );
        mount_token_response(&server, &id_token).await;

        let response = drive_callback(
            &app,
            Some("code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_eq!(response.status(), StatusCode::FOUND);
        assert_eq!(
            response
                .headers()
                .get(header::LOCATION)
                .unwrap()
                .to_str()
                .unwrap(),
            "/traces"
        );
        assert!(
            response
                .headers()
                .get_all(header::SET_COOKIE)
                .iter()
                .any(|v| v.to_str().unwrap().starts_with("signaldb_session=")),
            "an instance admin needs no membership row to get a session"
        );
    }

    /// Task 4.1 (change: oidc-login): once discovery has succeeded, the
    /// login-configuration probe reports `oidc: {name}`, defaulting `name`
    /// to the issuer host when `display_name` is unset.
    #[tokio::test]
    async fn login_config_probe_reports_oidc_when_available() {
        let server = MockServer::start().await;
        mount_discovery_and_jwks(&server, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(oidc_config(server.uri(), None))).await;
        wait_for_ready(&state).await;
        let app = create_router(state);

        let request = Request::builder()
            .uri("/ui/session/config")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["password_enabled"], true);
        let expected_name = Url::parse(&server.uri())
            .unwrap()
            .host_str()
            .unwrap()
            .to_string();
        assert_eq!(body["oidc"]["name"], expected_name);
        assert_eq!(
            body["oidc_providers"],
            serde_json::json!([{
                "id": DEFAULT_OIDC_PROVIDER_ID,
                "name": expected_name,
                "start_url": format!("/ui/session/oidc/{DEFAULT_OIDC_PROVIDER_ID}/start"),
            }])
        );
        assert_eq!(body["oidc"], body["oidc_providers"][0]);
    }

    async fn probe_body(state: RouterAppState) -> serde_json::Value {
        let response = create_router(state)
            .oneshot(
                Request::builder()
                    .uri("/ui/session/config")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice(&body).unwrap()
    }

    #[tokio::test]
    async fn login_config_probe_lists_every_available_provider_in_config_order() {
        let corp = MockServer::start().await;
        let partner = MockServer::start().await;
        mount_discovery_and_jwks(&corp, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        mount_discovery_and_jwks(&partner, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = two_provider_state(
            &corp,
            &partner,
            "corp-secret",
            "partner-secret",
            PublicEndpointsConfig::default(),
        )
        .await;

        let body = probe_body(state).await;
        let host = |server: &MockServer| {
            Url::parse(&server.uri())
                .unwrap()
                .host_str()
                .unwrap()
                .to_string()
        };
        assert_eq!(
            body["oidc_providers"],
            serde_json::json!([
                {"id": "corp", "name": host(&corp), "start_url": "/ui/session/oidc/corp/start"},
                {"id": "partner", "name": host(&partner), "start_url": "/ui/session/oidc/partner/start"},
            ])
        );
        assert_eq!(body["oidc"], body["oidc_providers"][0]);
    }

    #[tokio::test]
    async fn login_config_probe_omits_unreachable_providers() {
        let down = MockServer::start().await;
        let up = MockServer::start().await;
        mount_discovery_and_jwks(&up, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(list_config(vec![
            provider("down", down.uri(), "down-secret"),
            provider("up", up.uri(), "up-secret"),
        ])))
        .await;
        wait_for_provider(&state, "up").await;

        let body = probe_body(state).await;
        let providers = body["oidc_providers"].as_array().unwrap();
        assert_eq!(providers.len(), 1, "{body}");
        assert_eq!(providers[0]["id"], "up");
        assert_eq!(body["oidc"], body["oidc_providers"][0]);
    }

    #[tokio::test]
    async fn login_config_probe_lists_no_providers_without_oidc() {
        let body = probe_body(test_state(None).await).await;
        assert_eq!(body["oidc_providers"], serde_json::json!([]));
        assert_eq!(body["oidc"], serde_json::Value::Null);
    }

    /// Signs out a seeded session of the given kind against a provider
    /// configured by the other arguments, asserts the part every variant
    /// shares (session revoked, cookie cleared), and returns the response.
    async fn logout(
        advertise_end_session: bool,
        logout_at_provider: bool,
        post_logout_redirect_url: Option<&str>,
        auth_method: Option<SessionAuthMethod>,
        oidc_issuer: Option<&str>,
    ) -> (axum::response::Response, MockServer) {
        let server = MockServer::start().await;
        let end_session: &[(&str, &str)] = if advertise_end_session {
            &[("end_session_endpoint", "/logout")]
        } else {
            &[]
        };
        mount_discovery(&server, vec![jwk_json(KEY_1_PEM, "kid1")], end_session).await;
        let mut config = oidc_config(server.uri(), Some(REDIRECT_URL.to_string()));
        config.provider.logout_at_provider = logout_at_provider;
        config.provider.post_logout_redirect_url = post_logout_redirect_url.map(str::to_string);
        let public = PublicEndpointsConfig {
            api_url: Some("https://signaldb.example.com".to_string()),
            ..Default::default()
        };
        let state = test_state_with_public(Some(config), public).await;
        wait_for_ready(&state).await;
        let catalog = state.catalog().clone();
        let user = catalog
            .create_user("logout@example.com", None, None, false)
            .await
            .unwrap();
        let token = generate_session_token();
        let token_hash = hash_session_token(&token);
        catalog
            .create_user_session(
                &user.id,
                &token_hash,
                Utc::now() + chrono::Duration::hours(1),
                match (auth_method, oidc_issuer) {
                    (Some(SessionAuthMethod::Oidc), issuer) => SessionOrigin::Oidc {
                        issuer,
                        sid: None,
                        subject: None,
                    },
                    (Some(SessionAuthMethod::Password), _) => SessionOrigin::Password,
                    (None, _) => SessionOrigin::Unspecified,
                },
            )
            .await
            .unwrap();

        let response = create_router(state)
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/ui/session")
                    .header(header::COOKIE, format!("{SESSION_COOKIE}={token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(
            response.headers().get(header::SET_COOKIE).unwrap(),
            cleared_session_cookie_header().as_str()
        );
        assert!(
            catalog
                .get_valid_session(&token_hash)
                .await
                .unwrap()
                .is_none()
        );
        (response, server)
    }

    async fn end_session_url(response: axum::response::Response) -> Url {
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        Url::parse(body["end_session_url"].as_str().unwrap()).unwrap()
    }

    #[tokio::test]
    async fn logout_of_an_oidc_session_returns_the_end_session_url() {
        let (response, server) =
            logout(true, true, None, Some(SessionAuthMethod::Oidc), None).await;

        let url = end_session_url(response).await;
        assert!(
            url.as_str()
                .starts_with(&format!("{}/logout?", server.uri())),
            "{url}"
        );
        assert_eq!(query_param(&url, "client_id"), "test-client");
        assert_eq!(
            query_param(&url, "post_logout_redirect_uri"),
            "https://signaldb.example.com/login"
        );
        assert!(url.query_pairs().all(|(k, _)| k != "id_token_hint"));
        assert!(url.query_pairs().all(|(k, _)| k != "state"));
    }

    #[tokio::test]
    async fn logout_uses_the_configured_post_logout_redirect_url() {
        let (response, _server) = logout(
            true,
            true,
            Some("https://app.example.com/signed-out"),
            Some(SessionAuthMethod::Oidc),
            None,
        )
        .await;

        let url = end_session_url(response).await;
        assert_eq!(
            query_param(&url, "post_logout_redirect_uri"),
            "https://app.example.com/signed-out"
        );
    }

    #[tokio::test]
    async fn logout_stays_local_unless_sso_session_flag_and_endpoint_all_hold() {
        for (case, advertise, flag, method) in [
            (
                "password session",
                true,
                true,
                Some(SessionAuthMethod::Password),
            ),
            ("session without method", true, true, None),
            ("flag off", true, false, Some(SessionAuthMethod::Oidc)),
            (
                "no end_session_endpoint",
                false,
                true,
                Some(SessionAuthMethod::Oidc),
            ),
        ] {
            let (response, _server) = logout(advertise, flag, None, method, None).await;
            assert_eq!(response.status(), StatusCode::NO_CONTENT, "{case}");
        }
    }

    #[tokio::test]
    async fn logout_of_a_session_from_an_unconfigured_issuer_stays_local() {
        let (response, _server) = logout(
            true,
            true,
            None,
            Some(SessionAuthMethod::Oidc),
            Some("https://removed-provider.example.com"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn logout_of_an_sso_session_goes_to_the_provider_that_created_it() {
        let corp = MockServer::start().await;
        let partner = MockServer::start().await;
        for server in [&corp, &partner] {
            mount_discovery(
                server,
                vec![jwk_json(KEY_1_PEM, "kid1")],
                &[("end_session_endpoint", "/logout")],
            )
            .await;
        }
        let mut corp_provider = provider("corp", corp.uri(), "corp-secret");
        corp_provider.config.logout_at_provider = true;
        let mut partner_provider = provider("partner", partner.uri(), "partner-secret");
        partner_provider.config.logout_at_provider = true;
        let public = PublicEndpointsConfig {
            api_url: Some("https://signaldb.example.com".to_string()),
            ..Default::default()
        };
        let state = test_state_with_public(
            Some(list_config(vec![corp_provider, partner_provider])),
            public,
        )
        .await;
        wait_for_provider(&state, "corp").await;
        wait_for_provider(&state, "partner").await;
        let catalog = state.catalog().clone();
        let user = catalog
            .create_user("bob@example.com", Some("Bob"), None, false)
            .await
            .unwrap();
        catalog
            .upsert_tenant_membership(&user.id, "acme", MembershipRole::Viewer)
            .await
            .unwrap();
        let app = create_router(state);

        let login = drive_start_at(&app, "/ui/session/oidc/partner", None).await;
        let id_token = sign_id_token(
            KEY_1_PEM,
            "kid1",
            &partner.uri(),
            "partner-client",
            "partner-subject",
            &login.nonce,
            Some("bob@example.com"),
            Some(true),
            Some("Bob"),
            chrono::Duration::minutes(5),
        );
        mount_token_response(&partner, &id_token).await;
        let response = drive_callback_at(
            &app,
            "/ui/session/oidc/partner",
            Some("test-code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_session_issued(&response);
        let session_cookie = response
            .headers()
            .get_all(header::SET_COOKIE)
            .iter()
            .map(|v| cookie_pair(v.to_str().unwrap()))
            .find(|pair| pair.starts_with("signaldb_session="))
            .expect("session cookie issued")
            .to_string();

        let response = app
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/ui/session")
                    .header(header::COOKIE, session_cookie)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let url = end_session_url(response).await;
        assert!(
            url.as_str()
                .starts_with(&format!("{}/logout?", partner.uri())),
            "{url}"
        );
        assert_eq!(query_param(&url, "client_id"), "partner-client");
    }

    fn provider(id: &str, issuer_url: String, client_secret: &str) -> OidcProvider {
        OidcProvider {
            id: id.to_string(),
            config: OidcProviderConfig {
                issuer_url,
                client_id: format!("{id}-client"),
                client_secret: client_secret.to_string(),
                ..OidcProviderConfig::default()
            },
        }
    }

    fn list_config(providers: Vec<OidcProvider>) -> OidcConfig {
        OidcConfig {
            providers,
            ..OidcConfig::default()
        }
    }

    async fn two_provider_state(
        corp: &MockServer,
        partner: &MockServer,
        corp_secret: &str,
        partner_secret: &str,
        public: PublicEndpointsConfig,
    ) -> RouterAppState {
        let state = test_state_with_public(
            Some(list_config(vec![
                provider("corp", corp.uri(), corp_secret),
                provider("partner", partner.uri(), partner_secret),
            ])),
            public,
        )
        .await;
        wait_for_provider(&state, "corp").await;
        wait_for_provider(&state, "partner").await;
        state
    }

    fn api_url(url: &str) -> PublicEndpointsConfig {
        PublicEndpointsConfig {
            api_url: Some(url.to_string()),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn provider_start_redirects_to_that_provider_with_its_own_callback_path() {
        let corp = MockServer::start().await;
        let partner = MockServer::start().await;
        mount_discovery_and_jwks(&corp, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        mount_discovery_and_jwks(&partner, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = two_provider_state(
            &corp,
            &partner,
            "corp-secret",
            "partner-secret",
            api_url("https://signaldb.example.com"),
        )
        .await;
        let app = create_router(state);

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/ui/session/oidc/partner/start")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FOUND);
        let location = response
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(location.starts_with(&format!("{}/authorize", partner.uri())));
        let url = Url::parse(location).unwrap();
        assert_eq!(query_param(&url, "client_id"), "partner-client");
        assert_eq!(
            query_param(&url, "redirect_uri"),
            "https://signaldb.example.com/ui/session/oidc/partner/callback"
        );
    }

    #[tokio::test]
    async fn provider_callback_logs_in_through_its_own_provider() {
        let corp = MockServer::start().await;
        let partner = MockServer::start().await;
        mount_discovery_and_jwks(&corp, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        mount_discovery_and_jwks(&partner, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = two_provider_state(
            &corp,
            &partner,
            "corp-secret",
            "partner-secret",
            PublicEndpointsConfig::default(),
        )
        .await;
        let catalog = state.catalog().clone();
        let user = catalog
            .create_user("bob@example.com", Some("Bob"), None, false)
            .await
            .unwrap();
        catalog
            .upsert_tenant_membership(&user.id, "acme", MembershipRole::Viewer)
            .await
            .unwrap();
        let app = create_router(state);

        let login = drive_start_at(&app, "/ui/session/oidc/partner", None).await;
        let id_token = sign_id_token(
            KEY_1_PEM,
            "kid1",
            &partner.uri(),
            "partner-client",
            "partner-subject",
            &login.nonce,
            Some("bob@example.com"),
            Some(true),
            Some("Bob"),
            chrono::Duration::minutes(5),
        );
        mount_token_response(&partner, &id_token).await;

        let response = drive_callback_at(
            &app,
            "/ui/session/oidc/partner",
            Some("test-code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_session_issued(&response);
        let linked = catalog
            .find_user_by_oidc_identity(&partner.uri(), "partner-subject")
            .await
            .unwrap()
            .expect("identity linked at the partner issuer");
        assert_eq!(linked.id, user.id);
    }

    #[tokio::test]
    async fn an_unreachable_provider_does_not_take_the_others_down() {
        let corp = MockServer::start().await;
        let partner = MockServer::start().await;
        mount_discovery_and_jwks(&corp, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(list_config(vec![
            provider("corp", corp.uri(), "corp-secret"),
            provider("partner", partner.uri(), "partner-secret"),
        ])))
        .await;
        wait_for_provider(&state, "corp").await;
        let app = create_router(state);

        let reachable = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/ui/session/oidc/corp/start")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(reachable.status(), StatusCode::FOUND);

        let unreachable = app
            .oneshot(
                Request::builder()
                    .uri("/ui/session/oidc/partner/start")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unreachable.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(unreachable.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(body["error"].as_str().unwrap().contains(&partner.uri()));
    }

    #[tokio::test]
    async fn a_pending_cookie_minted_for_one_provider_is_refused_by_another() {
        let corp = MockServer::start().await;
        let partner = MockServer::start().await;
        mount_discovery_and_jwks(&corp, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        mount_discovery_and_jwks(&partner, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(ResponseTemplate::new(500))
            .expect(0)
            .mount(&partner)
            .await;
        // Same secret on both, so the cookie's HMAC verifies at either and
        // only the provider binding can refuse it.
        let state = two_provider_state(
            &corp,
            &partner,
            "shared-secret",
            "shared-secret",
            PublicEndpointsConfig::default(),
        )
        .await;
        let app = create_router(state);

        let login = drive_start_at(&app, "/ui/session/oidc/corp", None).await;
        let response = drive_callback_at(
            &app,
            "/ui/session/oidc/partner",
            Some("test-code"),
            Some(&login.state),
            Some(&login.pending_cookie),
        )
        .await;
        assert_generic_rejection_without_session(&response, Some("/logs"));
    }

    #[tokio::test]
    async fn unknown_provider_ids_and_a_missing_default_alias_answer_404() {
        let corp = MockServer::start().await;
        mount_discovery_and_jwks(&corp, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
        let state = test_state(Some(list_config(vec![provider(
            "corp",
            corp.uri(),
            "corp-secret",
        )])))
        .await;
        wait_for_provider(&state, "corp").await;
        let app = create_router(state);

        for uri in [
            "/ui/session/oidc/nope/start",
            "/ui/session/oidc/nope/callback",
            "/ui/session/oidc/start",
            "/ui/session/oidc/callback",
        ] {
            let response = app
                .clone()
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{uri}");
        }
    }

    /// OIDC Back-Channel Logout.
    mod backchannel_logout {
        use super::*;
        use base64::Engine;
        use base64::engine::general_purpose::URL_SAFE_NO_PAD;
        use std::sync::atomic::{AtomicU64, Ordering};

        const EVENT: &str = "http://schemas.openid.net/event/backchannel-logout";
        const OTHER_ISSUER: &str = "https://other.example.com";
        const GENERIC_BODY: &str =
            r#"{"error":"invalid_request","error_description":"invalid logout token"}"#;

        fn unique_jti() -> String {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            format!("jti-{}", NEXT.fetch_add(1, Ordering::Relaxed))
        }

        fn now() -> i64 {
            Utc::now().timestamp()
        }

        fn claims(issuer: &str, audience: &str) -> serde_json::Value {
            json!({
                "iss": issuer,
                "aud": audience,
                "iat": now(),
                "jti": unique_jti(),
                "events": { EVENT: {} },
                "sid": "sid-1",
            })
        }

        fn sign_rs256(
            pem: &str,
            kid: &str,
            typ: Option<&str>,
            claims: &serde_json::Value,
        ) -> String {
            let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256);
            header.kid = Some(kid.to_string());
            header.typ = typ.map(str::to_string);
            let key = jsonwebtoken::EncodingKey::from_rsa_pem(pem.as_bytes()).unwrap();
            jsonwebtoken::encode(&header, claims, &key).unwrap()
        }

        fn sign(claims: &serde_json::Value) -> String {
            sign_rs256(KEY_1_PEM, "kid1", Some("logout+jwt"), claims)
        }

        fn sign_hs256(secret: &str, claims: &serde_json::Value) -> String {
            let header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256);
            let key = jsonwebtoken::EncodingKey::from_secret(secret.as_bytes()).unwrap();
            jsonwebtoken::encode(&header, claims, &key).unwrap()
        }

        /// A correctly signed RS256 token whose header is `header_json`
        /// verbatim, for headers `jsonwebtoken` cannot express.
        fn sign_with_raw_header(header_json: &str, claims: &serde_json::Value) -> String {
            let signing_input = format!(
                "{}.{}",
                URL_SAFE_NO_PAD.encode(header_json),
                URL_SAFE_NO_PAD.encode(claims.to_string())
            );
            let key = jsonwebtoken::EncodingKey::from_rsa_pem(KEY_1_PEM.as_bytes()).unwrap();
            let signature = jsonwebtoken::crypto::sign(
                signing_input.as_bytes(),
                &key,
                jsonwebtoken::Algorithm::RS256,
            )
            .unwrap();
            format!("{signing_input}.{signature}")
        }

        fn unsigned_alg_none(claims: &serde_json::Value) -> String {
            let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"none","typ":"logout+jwt"}"#);
            let payload = URL_SAFE_NO_PAD.encode(claims.to_string());
            format!("{header}.{payload}.")
        }

        const FORM: &str = "application/x-www-form-urlencoded";

        fn form_body(token: &str) -> String {
            format!("logout_token={token}")
        }

        async fn post(
            app: &axum::Router,
            provider: &str,
            content_type: &str,
            body: String,
        ) -> axum::response::Response {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(format!("/ui/session/oidc/{provider}/backchannel-logout"))
                        .header(header::CONTENT_TYPE, content_type)
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.headers().get(header::CACHE_CONTROL).unwrap(),
                "no-store",
                "every back-channel logout response must not be cached"
            );
            response
        }

        /// The one `400` every failed check shares, revealing nothing more.
        async fn assert_refused(response: axum::response::Response, case: &str) {
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{case}");
            assert_eq!(
                response.headers().get(header::CONTENT_TYPE).unwrap(),
                "application/json",
                "{case}"
            );
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            assert_eq!(body, GENERIC_BODY, "{case}");
        }

        /// Four SSO sessions of one local user: two of `alice` and one of
        /// `bob` at the provider, plus one of `alice` at another issuer.
        const SESSIONS: [(&str, Option<&str>, &str, &str); 4] = [
            ("s-alice-1", Some("sid-1"), "alice", "provider"),
            ("s-alice-2", Some("sid-2"), "alice", "provider"),
            ("s-bob", Some("sid-3"), "bob", "provider"),
            ("s-alice-other-idp", Some("sid-1"), "alice", OTHER_ISSUER),
        ];

        async fn seed_sessions(catalog: &Catalog, issuer: &str) {
            let user = catalog
                .create_user("alice@example.com", Some("Alice"), None, false)
                .await
                .unwrap();
            for (hash, sid, subject, session_issuer) in SESSIONS {
                let session_issuer = if session_issuer == "provider" {
                    issuer
                } else {
                    session_issuer
                };
                catalog
                    .create_user_session(
                        &user.id,
                        hash,
                        Utc::now() + chrono::Duration::hours(1),
                        SessionOrigin::Oidc {
                            issuer: Some(session_issuer),
                            sid,
                            subject: Some(subject),
                        },
                    )
                    .await
                    .unwrap();
            }
        }

        /// The seeded sessions that are still valid, in seed order.
        async fn valid_sessions(catalog: &Catalog) -> Vec<&'static str> {
            let mut valid = Vec::new();
            for (hash, ..) in SESSIONS {
                if catalog.get_valid_session(hash).await.unwrap().is_some() {
                    valid.push(hash);
                }
            }
            valid
        }

        fn all_sessions() -> Vec<&'static str> {
            SESSIONS.iter().map(|(hash, ..)| *hash).collect()
        }

        struct Fixture {
            server: MockServer,
            app: axum::Router,
            catalog: Catalog,
        }

        async fn fixture() -> Fixture {
            fixture_with_keys(vec![jwk_json(KEY_1_PEM, "kid1")]).await
        }

        async fn fixture_with_keys(keys: Vec<serde_json::Value>) -> Fixture {
            let server = MockServer::start().await;
            mount_discovery_and_jwks(&server, keys).await;
            let state = test_state(Some(oidc_config(server.uri(), None))).await;
            wait_for_ready(&state).await;
            let catalog = state.catalog().clone();
            seed_sessions(&catalog, &server.uri()).await;
            Fixture {
                server,
                app: create_router(state),
                catalog,
            }
        }

        #[tokio::test]
        async fn sid_only_token_revokes_only_that_session() {
            let f = fixture().await;
            let token = sign(&claims(&f.server.uri(), "test-client"));

            let response = post(&f.app, "default", FORM, form_body(&token)).await;

            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                valid_sessions(&f.catalog).await,
                ["s-alice-2", "s-bob", "s-alice-other-idp"]
            );
        }

        #[tokio::test]
        async fn sub_only_token_revokes_every_session_of_the_subject_at_that_issuer() {
            let f = fixture().await;
            let mut c = claims(&f.server.uri(), "test-client");
            c.as_object_mut().unwrap().remove("sid");
            c["sub"] = json!("alice");

            let response = post(&f.app, "default", FORM, form_body(&sign(&c))).await;

            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                valid_sessions(&f.catalog).await,
                ["s-bob", "s-alice-other-idp"]
            );
        }

        #[tokio::test]
        async fn unknown_sid_answers_200_and_changes_nothing() {
            let f = fixture().await;
            let mut c = claims(&f.server.uri(), "test-client");
            c["sid"] = json!("no-such-session");

            let response = post(&f.app, "default", FORM, form_body(&sign(&c))).await;

            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(valid_sessions(&f.catalog).await, all_sessions());
        }

        type Mutation = fn(&mut serde_json::Value);

        #[tokio::test]
        async fn accepted_token_variations_answer_200() {
            let f = fixture().await;
            let variations: Vec<(&str, Mutation, Option<&str>)> = vec![
                ("typ absent", |_| {}, None),
                ("typ JWT", |_| {}, Some("JWT")),
                ("typ uppercase", |_| {}, Some("LOGOUT+JWT")),
                (
                    "aud array",
                    |c| c["aud"] = json!(["other", "test-client"]),
                    Some("logout+jwt"),
                ),
                (
                    "exp in the future",
                    |c| c["exp"] = json!(now() + 300),
                    Some("logout+jwt"),
                ),
                (
                    "iat slightly in the future",
                    |c| c["iat"] = json!(now() + 10),
                    Some("logout+jwt"),
                ),
            ];
            for (name, mutate, typ) in variations {
                let mut c = claims(&f.server.uri(), "test-client");
                c["sid"] = json!("no-such-session");
                mutate(&mut c);
                let token = sign_rs256(KEY_1_PEM, "kid1", typ, &c);

                let response = post(&f.app, "default", FORM, form_body(&token)).await;

                assert_eq!(response.status(), StatusCode::OK, "{name}");
            }
            assert_eq!(valid_sessions(&f.catalog).await, all_sessions());
        }

        #[tokio::test]
        async fn invalid_claims_answer_400_and_revoke_nothing() {
            let f = fixture().await;
            let cases: Vec<(&str, Mutation)> = vec![
                ("wrong iss", |c| {
                    c["iss"] = json!("https://evil.example.com")
                }),
                ("wrong aud", |c| c["aud"] = json!("other-client")),
                ("aud array without client", |c| c["aud"] = json!(["a", "b"])),
                ("stale iat", |c| c["iat"] = json!(now() - 700)),
                ("future iat", |c| c["iat"] = json!(now() + 120)),
                ("missing iat", |c| {
                    c.as_object_mut().unwrap().remove("iat");
                }),
                ("expired exp", |c| c["exp"] = json!(now() - 120)),
                ("missing jti", |c| {
                    c.as_object_mut().unwrap().remove("jti");
                }),
                ("missing events", |c| {
                    c.as_object_mut().unwrap().remove("events");
                }),
                ("wrong event", |c| {
                    c["events"] = json!({ "http://schemas.openid.net/event/other": {} })
                }),
                ("events not an object", |c| c["events"] = json!([EVENT])),
                ("nonce present", |c| c["nonce"] = json!("n-1")),
                ("neither sid nor sub", |c| {
                    c.as_object_mut().unwrap().remove("sid");
                }),
                ("non-string sid", |c| c["sid"] = json!(7)),
            ];
            for (name, mutate) in cases {
                let mut c = claims(&f.server.uri(), "test-client");
                mutate(&mut c);

                let response = post(&f.app, "default", FORM, form_body(&sign(&c))).await;

                assert_refused(response, name).await;
                assert_eq!(valid_sessions(&f.catalog).await, all_sessions(), "{name}");
            }
        }

        #[tokio::test]
        async fn invalid_tokens_answer_400_and_revoke_nothing() {
            let f = fixture().await;
            let c = claims(&f.server.uri(), "test-client");
            let tokens: Vec<(&str, String)> = vec![
                (
                    "bad signature",
                    sign_rs256(KEY_2_PEM, "kid1", Some("logout+jwt"), &c),
                ),
                (
                    "HS256 with the client secret",
                    sign_hs256("test-client-secret", &c),
                ),
                ("alg none", unsigned_alg_none(&c)),
                (
                    "wrong typ",
                    sign_rs256(KEY_1_PEM, "kid1", Some("at+jwt"), &c),
                ),
                (
                    "crit header",
                    sign_with_raw_header(
                        r#"{"alg":"RS256","kid":"kid1","typ":"logout+jwt","crit":["exp"]}"#,
                        &c,
                    ),
                ),
                ("not a JWT", "not-a-jwt".to_string()),
                ("two segments", "aaaa.bbbb".to_string()),
                ("undecodable segments", "!!.!!.!!".to_string()),
                ("empty", String::new()),
            ];
            for (name, token) in tokens {
                let response = post(&f.app, "default", FORM, form_body(&token)).await;

                assert_refused(response, name).await;
                assert_eq!(valid_sessions(&f.catalog).await, all_sessions(), "{name}");
            }
        }

        #[tokio::test]
        async fn missing_or_malformed_bodies_answer_400_json() {
            let f = fixture().await;
            let bodies = [
                ("application/x-www-form-urlencoded", String::new()),
                ("application/x-www-form-urlencoded", "other=1".to_string()),
                ("application/json", r#"{"logout_token":"x"}"#.to_string()),
                ("text/plain", "logout_token=x".to_string()),
            ];
            for (content_type, body) in bodies {
                let response = post(&f.app, "default", content_type, body.clone()).await;

                assert_refused(response, &body).await;
            }
        }

        #[tokio::test]
        async fn replayed_jti_answers_400_and_revokes_nothing_more() {
            let f = fixture().await;
            let mut c = claims(&f.server.uri(), "test-client");
            c.as_object_mut().unwrap().remove("sid");
            c["sub"] = json!("alice");
            let token = sign(&c);
            assert_eq!(
                post(&f.app, "default", FORM, form_body(&token))
                    .await
                    .status(),
                StatusCode::OK
            );
            let user = f
                .catalog
                .get_user_by_email("alice@example.com")
                .await
                .unwrap()
                .unwrap();
            f.catalog
                .create_user_session(
                    &user.id,
                    "s-alice-new",
                    Utc::now() + chrono::Duration::hours(1),
                    SessionOrigin::Oidc {
                        issuer: Some(&f.server.uri()),
                        sid: None,
                        subject: Some("alice"),
                    },
                )
                .await
                .unwrap();

            let response = post(&f.app, "default", FORM, form_body(&token)).await;

            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert!(
                f.catalog
                    .get_valid_session("s-alice-new")
                    .await
                    .unwrap()
                    .is_some()
            );
        }

        #[tokio::test]
        async fn an_unknown_signing_key_refetches_the_jwks_once() {
            let f = fixture().await;
            Mock::given(method("GET"))
                .and(path("/jwks"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "keys": [jwk_json(KEY_1_PEM, "kid1"), jwk_json(KEY_2_PEM, "kid2")]
                })))
                .expect(1)
                .mount(&f.server)
                .await;
            let token = sign_rs256(
                KEY_2_PEM,
                "kid2",
                Some("logout+jwt"),
                &claims(&f.server.uri(), "test-client"),
            );

            let response = post(&f.app, "default", FORM, form_body(&token)).await;

            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                valid_sessions(&f.catalog).await,
                ["s-alice-2", "s-bob", "s-alice-other-idp"]
            );
        }

        #[tokio::test]
        async fn a_key_not_meant_for_signatures_does_not_verify_tokens() {
            let mut enc_jwk = jwk_json(KEY_1_PEM, "kid-enc");
            enc_jwk["use"] = json!("enc");
            let keys = vec![jwk_json(KEY_1_PEM, "kid1"), enc_jwk];
            let f = fixture_with_keys(keys.clone()).await;
            Mock::given(method("GET"))
                .and(path("/jwks"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "keys": keys })))
                .mount(&f.server)
                .await;
            let token = sign_rs256(
                KEY_1_PEM,
                "kid-enc",
                Some("logout+jwt"),
                &claims(&f.server.uri(), "test-client"),
            );

            let response = post(&f.app, "default", FORM, form_body(&token)).await;

            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_eq!(valid_sessions(&f.catalog).await, all_sessions());
        }

        #[tokio::test]
        async fn repeated_unknown_keys_refetch_the_jwks_only_once_within_the_cooldown() {
            let f = fixture().await;
            Mock::given(method("GET"))
                .and(path("/jwks"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(json!({ "keys": [jwk_json(KEY_1_PEM, "kid1")] })),
                )
                .expect(1)
                .mount(&f.server)
                .await;

            for _ in 0..3 {
                let token = sign_rs256(
                    KEY_2_PEM,
                    "unknown",
                    Some("logout+jwt"),
                    &claims(&f.server.uri(), "test-client"),
                );
                let response = post(&f.app, "default", FORM, form_body(&token)).await;
                assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            }
        }

        #[tokio::test]
        async fn an_unreachable_jwks_answers_503() {
            let f = fixture().await;
            Mock::given(method("GET"))
                .and(path("/jwks"))
                .respond_with(ResponseTemplate::new(500))
                .mount(&f.server)
                .await;
            let token = sign_rs256(
                KEY_2_PEM,
                "unknown",
                Some("logout+jwt"),
                &claims(&f.server.uri(), "test-client"),
            );

            let response = post(&f.app, "default", FORM, form_body(&token)).await;

            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(valid_sessions(&f.catalog).await, all_sessions());
        }

        #[tokio::test]
        async fn an_oversized_body_is_refused_with_400() {
            let f = fixture().await;
            let body = format!("logout_token={}", "a".repeat(100 * 1024));

            let response = post(&f.app, "default", "application/x-www-form-urlencoded", body).await;

            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        }

        #[tokio::test]
        async fn a_token_for_one_provider_is_refused_on_another_providers_path() {
            let corp = MockServer::start().await;
            let partner = MockServer::start().await;
            mount_discovery_and_jwks(&corp, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
            mount_discovery_and_jwks(&partner, vec![jwk_json(KEY_1_PEM, "kid1")]).await;
            let state = two_provider_state(
                &corp,
                &partner,
                "corp-secret",
                "partner-secret",
                PublicEndpointsConfig::default(),
            )
            .await;
            let catalog = state.catalog().clone();
            seed_sessions(&catalog, &corp.uri()).await;
            let app = create_router(state);
            let token = sign(&claims(&corp.uri(), "corp-client"));

            let refused = post(&app, "partner", FORM, form_body(&token)).await;
            assert_eq!(refused.status(), StatusCode::BAD_REQUEST);
            assert_eq!(valid_sessions(&catalog).await, all_sessions());

            let accepted = post(&app, "corp", FORM, form_body(&token)).await;
            assert_eq!(accepted.status(), StatusCode::OK);
            assert_eq!(
                valid_sessions(&catalog).await,
                ["s-alice-2", "s-bob", "s-alice-other-idp"]
            );
        }

        #[tokio::test]
        async fn unknown_provider_and_absent_oidc_answer_404() {
            let f = fixture().await;
            let token = sign(&claims(&f.server.uri(), "test-client"));
            let response = post(&f.app, "nope", FORM, form_body(&token)).await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND);

            let app = create_router(test_state(None).await);
            let response = post(&app, "default", FORM, form_body(&token)).await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND);
        }

        #[tokio::test]
        async fn an_undiscovered_provider_answers_503() {
            let server = MockServer::start().await;
            let state = test_state(Some(oidc_config(server.uri(), None))).await;
            let app = create_router(state);

            let response = post(&app, "default", FORM, form_body("a.b.c")).await;

            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        }

        #[tokio::test]
        async fn a_failing_catalog_update_answers_500() {
            let f = fixture().await;
            let token = sign(&claims(&f.server.uri(), "test-client"));
            let Catalog::Sqlite(pool) = &f.catalog else {
                panic!("expected a SQLite catalog");
            };
            pool.close().await;

            let response = post(&f.app, "default", FORM, form_body(&token)).await;

            assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        }
    }
}

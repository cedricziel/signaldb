//! # OIDC relying-party runtime (change: oidc-login)
//!
//! Single-provider state attached to the router: startup discovery with a
//! background retry loop (design decision 10 — fail hard on bad config,
//! degrade on an unreachable issuer), the signed pending-login cookie, and
//! ID-token verification with JWKS rotation. The HTTP surface this backs
//! (`GET /ui/session/oidc/{start,callback}`) lives in
//! `crate::endpoints::oidc`.
//!
//! Every outbound call to the IdP (discovery, JWKS, token exchange,
//! userinfo) is a boundary surface and goes through [`TracedHttpClient`], the
//! single call site that opens an HTTP client span via
//! `common::self_monitoring::spans::http_client_span`.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, KeyInit, Mac};
use openidconnect::core::{
    CoreAuthDisplay, CoreAuthPrompt, CoreAuthenticationFlow, CoreErrorResponseType,
    CoreGenderClaim, CoreIdTokenVerifier, CoreJsonWebKey, CoreJsonWebKeySet,
    CoreJweContentEncryptionAlgorithm, CoreJwsSigningAlgorithm, CoreRevocableToken,
    CoreRevocationErrorResponse, CoreTokenIntrospectionResponse, CoreTokenType,
};
use openidconnect::{
    AccessToken, AdditionalClaims, AsyncHttpClient, AuthenticationContextClass, AuthorizationCode,
    ClaimsVerificationError, Client, ClientId, ClientSecret, CsrfToken, EmptyExtraTokenFields,
    EndSessionUrl, EndUserEmail, EndUserName, EndpointMaybeSet, EndpointNotSet, EndpointSet,
    HttpRequest, HttpResponse, IdToken, IdTokenClaims, IdTokenFields, IdTokenVerifier, IssuerUrl,
    JsonWebKeySet, JsonWebKeySetUrl, LocalizedClaim, LogoutRequest, Nonce, OAuth2TokenResponse,
    PkceCodeChallenge, PkceCodeVerifier, PostLogoutRedirectUrl, ProviderMetadataWithLogout,
    RedirectUrl, Scope, SignatureVerificationError, StandardErrorResponse, StandardTokenResponse,
    SubjectIdentifier, TokenResponse, UserInfoClaims, UserInfoError,
};
use sha2::Sha256;

use tokio::sync::RwLock;
use tracing::Instrument;

use common::catalog::Catalog;
use common::config::{
    DEFAULT_OIDC_PROVIDER_ID, OidcPrompt, OidcProvider, OidcProviderConfig, oidc_issuers_match,
};
use common::self_monitoring::spans::{
    http_client_span, record_http_client_result, record_span_error,
};

mod logout_token;
pub use logout_token::LogoutTokenError;
use logout_token::{LogoutReplayCache, ParsedLogoutToken, VerifiedLogoutToken};

type HmacSha256 = Hmac<Sha256>;

/// ID-token claims beyond the fixed OIDC standard set, captured as a
/// flexible map rather than a fixed struct (tasks 3.2/3.3): the group-claim
/// name is dynamic (`OidcProviderConfig.group_claim`), so it must be looked up by
/// key at runtime instead of being declared as a typed field.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct GroupAwareClaims(pub(crate) std::collections::HashMap<String, serde_json::Value>);

impl AdditionalClaims for GroupAwareClaims {}

/// The `openidconnect` "Core" type stack, re-derived with
/// [`GroupAwareClaims`] in place of `EmptyAdditionalClaims` everywhere the
/// ID token's additional claims flow through: `IdTokenFields` ->
/// `StandardTokenResponse` -> `Client`. Every other generic parameter is
/// the same `Core*` type `openidconnect::core` uses.
type GroupsIdTokenFields = IdTokenFields<
    GroupAwareClaims,
    EmptyExtraTokenFields,
    CoreGenderClaim,
    CoreJweContentEncryptionAlgorithm,
    CoreJwsSigningAlgorithm,
>;
type GroupsTokenResponse = StandardTokenResponse<GroupsIdTokenFields, CoreTokenType>;
/// `pub(crate)`: the callback's wiremock tests (task 3.2) need to mint ID
/// tokens carrying a `groups` claim, which requires building on the same
/// `GroupAwareClaims`-parameterized type this module verifies against.
pub(crate) type GroupsIdToken = IdToken<
    GroupAwareClaims,
    CoreGenderClaim,
    CoreJweContentEncryptionAlgorithm,
    CoreJwsSigningAlgorithm,
>;
pub(crate) type GroupsIdTokenClaims = IdTokenClaims<GroupAwareClaims, CoreGenderClaim>;

#[allow(clippy::type_complexity)]
type GroupsClient<
    HasAuthUrl = EndpointNotSet,
    HasDeviceAuthUrl = EndpointNotSet,
    HasIntrospectionUrl = EndpointNotSet,
    HasRevocationUrl = EndpointNotSet,
    HasTokenUrl = EndpointNotSet,
    HasUserInfoUrl = EndpointNotSet,
> = Client<
    GroupAwareClaims,
    CoreAuthDisplay,
    CoreGenderClaim,
    CoreJweContentEncryptionAlgorithm,
    CoreJsonWebKey,
    CoreAuthPrompt,
    StandardErrorResponse<CoreErrorResponseType>,
    GroupsTokenResponse,
    CoreTokenIntrospectionResponse,
    CoreRevocableToken,
    CoreRevocationErrorResponse,
    HasAuthUrl,
    HasDeviceAuthUrl,
    HasIntrospectionUrl,
    HasRevocationUrl,
    HasTokenUrl,
    HasUserInfoUrl,
>;

/// Concrete client type produced by [`GroupsClient::from_provider_metadata`]:
/// discovery always resolves the authorization endpoint, and resolves the
/// token endpoint "maybe" — the type only promises what discovery
/// guarantees, though the OIDC spec requires it in practice.
type DiscoveredClient = GroupsClient<
    EndpointSet,
    EndpointNotSet,
    EndpointNotSet,
    EndpointNotSet,
    EndpointMaybeSet,
    EndpointMaybeSet,
>;

/// Name of the short-lived, HMAC-signed, stateless cookie carrying the
/// pending login's state/nonce/PKCE-verifier (design decision 2).
pub const PENDING_COOKIE_NAME: &str = "signaldb_oidc_pending";
/// Narrow path the pending cookie is scoped to, matching the two endpoints
/// that read or set it.
pub const PENDING_COOKIE_PATH: &str = "/ui/session/oidc";
/// `Max-Age` of the pending cookie, and the independent server-side TTL the
/// signed payload's `issued_at` is checked against.
pub const PENDING_COOKIE_TTL_SECS: i64 = 300;
/// Bounded allowance for a negative cookie age: replicas' clocks can skew
/// slightly, so a cookie verified on a different router instance than the
/// one that issued it may appear to have been issued a few seconds in the
/// future. Also the slack granted on top of `max_age` when checking an ID
/// token's `auth_time` against the IdP's clock.
const CLOCK_SKEW_LEEWAY_SECS: i64 = 30;
/// How long unknown-`kid` logout tokens reuse the keys after a refetch.
const JWKS_REFETCH_COOLDOWN: Duration = Duration::from_secs(10);

/// Domain-separation label for deriving the pending-cookie HMAC key from the
/// configured OIDC client secret. `[auth.oidc]` has no dedicated signing
/// secret (Group 1 didn't add one); the client secret is the only
/// confidential value already guaranteed present, shared across router
/// replicas, and scoped to this login mechanism, so it is used as HKDF-like
/// input rather than minting a new persisted secret for a 5-minute artifact.
const PENDING_COOKIE_KEY_LABEL: &[u8] = b"signaldb-oidc-pending-login-v1";

fn derive_pending_cookie_key(client_secret: &str) -> [u8; 32] {
    // HMAC-SHA256 accepts a key of any length, so this construction is
    // genuinely infallible; an `Err` here would mean the `hmac` crate itself
    // is broken, which no caller can meaningfully recover from.
    let mut mac = match HmacSha256::new_from_slice(PENDING_COOKIE_KEY_LABEL) {
        Ok(mac) => mac,
        Err(error) => panic!("HMAC-SHA256 key construction is infallible: {error}"),
    };
    mac.update(client_secret.as_bytes());
    mac.finalize().into_bytes().into()
}

fn default_pending_provider() -> String {
    DEFAULT_OIDC_PROVIDER_ID.to_string()
}

/// The pending login's contents, carried signed and base64url-encoded in the
/// [`PENDING_COOKIE_NAME`] cookie value as `{payload}.{hmac_tag}`.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct PendingLoginPayload {
    /// The provider the flow started at; the callback refuses a cookie
    /// minted for another one. Cookies minted before multiple providers
    /// existed carry none and belong to the legacy `default` provider.
    #[serde(default = "default_pending_provider")]
    provider: String,
    state: String,
    nonce: String,
    pkce_verifier: String,
    redirect_uri: String,
    /// Where the browser lands after a successful callback (change:
    /// oidc-login, "SSO login returns to where it started"). Always a
    /// value [`safe_redirect_target`] has already validated — the cookie is
    /// HMAC-signed, so this can't be tampered with in transit, but the
    /// value signed in here is only ever one `safe_redirect_target` already
    /// approved.
    redirect_target: String,
    issued_at: i64,
}

/// A pending login recovered from a verified cookie, typed for direct use
/// against `openidconnect`.
pub struct PendingLogin {
    pub provider: String,
    pub state: String,
    pub nonce: Nonce,
    pub pkce_verifier: PkceCodeVerifier,
    pub redirect_uri: String,
    /// Where the callback sends the browser on success, or on a failure
    /// once the pending cookie has been read (change: oidc-login).
    pub redirect_target: String,
}

/// Default landing page for an SSO login with no (or an unsafe) `redirect`
/// target — the same default the `/login` route applies to its own
/// `redirect` query parameter (change: oidc-login, "SSO login returns to
/// where it started").
pub const DEFAULT_REDIRECT_TARGET: &str = "/logs";

/// Validate an SSO `redirect` query parameter the same way the UI's
/// `safeRedirectTarget` (`LoginRoute.tsx`) validates its own: only a
/// same-origin absolute path is honoured. Rejects a missing value, anything
/// not starting with a single `/` (so `//evil.example`, `/\evil.example`,
/// and absolute URLs all fall through immediately), anything that resolves
/// to a different origin once parsed (a protocol-relative or backslash-
/// normalized host escape), and the `/login` route itself (which would loop
/// the credential step back onto its own landing pad). Everything else
/// (including a bare `/logs?x=1`) is returned with its path, query, and
/// fragment intact.
///
/// This is a security boundary: the return value is written straight into
/// the callback's `Location` header (`endpoints::oidc::callback`), so it
/// must never carry a control character (a raw CR/LF could inject a header
/// or split the response) or resolve to a bare `//host` (protocol-relative,
/// read by a browser as an origin escape even though it stayed same-origin
/// through this function's own parsing — dot-segment path normalization can
/// produce one, e.g. `/.//evil.example`). Both are checked explicitly
/// below rather than trusted to `url`'s parser: a parser detail (what it
/// happens to strip or normalize today) is not something this function's
/// safety should depend on.
pub fn safe_redirect_target(raw: Option<&str>) -> String {
    let fallback = || DEFAULT_REDIRECT_TARGET.to_string();
    let Some(raw) = raw else {
        return fallback();
    };
    // Reject outright on any control character (CR, LF, tab, or anything
    // below 0x20) — checked against the raw input, not the parsed result,
    // so this can't be bypassed by whatever the parser does or doesn't
    // strip.
    if raw.chars().any(|c| (c as u32) < 0x20) {
        return fallback();
    }
    if !raw.starts_with('/') {
        return fallback();
    }
    // A fixed, arbitrary base: only used to detect whether `raw` parses to a
    // different origin (a protocol-relative `//host` or a backslash the
    // WHATWG URL algorithm normalizes into one, the same escapes browsers
    // apply when resolving the UI's own `new URL(raw, location.origin)`).
    let Ok(base) = url::Url::parse("http://signaldb-oidc-redirect.invalid") else {
        return fallback();
    };
    let Ok(joined) = base.join(raw) else {
        return fallback();
    };
    if joined.origin() != base.origin() {
        return fallback();
    }
    if joined.path() == "/login" {
        return fallback();
    }
    let mut target = joined.path().to_string();
    if let Some(query) = joined.query() {
        target.push('?');
        target.push_str(query);
    }
    if let Some(fragment) = joined.fragment() {
        target.push('#');
        target.push_str(fragment);
    }
    // Defense in depth against a dot-segment path escape (see the doc
    // comment above): even though `joined`'s *origin* stayed same-origin,
    // a normalized path starting with `//` would read as protocol-relative
    // once written alone into the `Location` header, outside the base this
    // function joined against.
    if target.starts_with("//") {
        return fallback();
    }
    target
}

/// Sign a pending login into the cookie value: `state`/`nonce` are passed as
/// plain strings (the caller holds the `CsrfToken`/`Nonce` it minted) so this
/// module doesn't need to know their internal representation.
///
/// Reachable from the start handler on every request, so failures (in
/// practice, never expected — `PendingLoginPayload` is a struct of plain
/// strings/an i64, and HMAC-SHA256 accepts a key of any length) are returned
/// rather than panicking the request.
pub fn sign_pending_login(
    client_secret: &str,
    provider: &str,
    state: &str,
    nonce: &str,
    pkce_verifier: &str,
    redirect_uri: &str,
    redirect_target: &str,
) -> anyhow::Result<String> {
    let payload = PendingLoginPayload {
        provider: provider.to_string(),
        state: state.to_string(),
        nonce: nonce.to_string(),
        pkce_verifier: pkce_verifier.to_string(),
        redirect_uri: redirect_uri.to_string(),
        redirect_target: redirect_target.to_string(),
        issued_at: chrono::Utc::now().timestamp(),
    };
    let json = serde_json::to_vec(&payload)
        .map_err(|e| anyhow::anyhow!("failed to serialize OIDC pending-login payload: {e}"))?;
    let encoded_payload = URL_SAFE_NO_PAD.encode(json);
    let key = derive_pending_cookie_key(client_secret);
    let mut mac = HmacSha256::new_from_slice(&key)
        .map_err(|e| anyhow::anyhow!("failed to construct pending-login HMAC: {e}"))?;
    mac.update(encoded_payload.as_bytes());
    let tag = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
    Ok(format!("{encoded_payload}.{tag}"))
}

/// Verify and decode a pending-login cookie value: checks the HMAC tag
/// (constant-time) and the independent server-side TTL before trusting the
/// payload. `None` on any failure — the caller collapses every failure mode
/// into one generic response (never discloses which check failed).
pub fn verify_pending_login(client_secret: &str, cookie_value: &str) -> Option<PendingLogin> {
    let (encoded_payload, encoded_tag) = cookie_value.split_once('.')?;
    let key = derive_pending_cookie_key(client_secret);
    let mut mac = HmacSha256::new_from_slice(&key).ok()?;
    mac.update(encoded_payload.as_bytes());
    let tag = URL_SAFE_NO_PAD.decode(encoded_tag).ok()?;
    mac.verify_slice(&tag).ok()?;

    let json = URL_SAFE_NO_PAD.decode(encoded_payload).ok()?;
    let payload: PendingLoginPayload = serde_json::from_slice(&json).ok()?;
    let age = chrono::Utc::now().timestamp() - payload.issued_at;
    if !(-CLOCK_SKEW_LEEWAY_SECS..=PENDING_COOKIE_TTL_SECS).contains(&age) {
        return None;
    }
    Some(PendingLogin {
        provider: payload.provider,
        state: payload.state,
        nonce: Nonce::new(payload.nonce),
        pkce_verifier: PkceCodeVerifier::new(payload.pkce_verifier),
        redirect_uri: payload.redirect_uri,
        redirect_target: payload.redirect_target,
    })
}

/// Wraps `openidconnect::reqwest::Client` so every outbound call the OIDC RP
/// flow makes (discovery, JWKS, token exchange, userinfo) opens a boundary span
/// through [`http_client_span`] — the only outbound HTTP calls this module
/// makes all go through one `call()`, so this is the single wrapper needed.
pub struct TracedHttpClient(openidconnect::reqwest::Client);

impl TracedHttpClient {
    pub fn new() -> Result<Self, openidconnect::reqwest::Error> {
        let client = openidconnect::reqwest::ClientBuilder::new()
            // Following redirects on an IdP response opens the client up to
            // SSRF (the crate's own docs warn about this).
            .redirect(openidconnect::reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(15))
            .build()?;
        Ok(Self(client))
    }
}

impl<'c> AsyncHttpClient<'c> for TracedHttpClient {
    type Error = <openidconnect::reqwest::Client as AsyncHttpClient<'c>>::Error;
    type Future =
        Pin<Box<dyn Future<Output = Result<HttpResponse, Self::Error>> + Send + Sync + 'c>>;

    fn call(&'c self, request: HttpRequest) -> Self::Future {
        let method = request.method().to_string();
        let url = request.uri().to_string();
        Box::pin(async move {
            let span = http_client_span(&method, &url);
            let result = self.0.call(request).instrument(span.clone()).await;
            match &result {
                Ok(response) => record_http_client_result(&span, response.status().as_u16()),
                Err(_) => record_span_error(&span, "transport_error"),
            }
            result
        })
    }
}

/// A discovered, ready-to-use provider: the OAuth2/OIDC client built from
/// discovery, plus a JWKS cache kept independent of the client so a rotation
/// (task 2.7 — unknown `kid`) can refresh it without rebuilding the client.
pub struct DiscoveredProvider {
    client: DiscoveredClient,
    issuer: IssuerUrl,
    client_id: ClientId,
    client_secret: ClientSecret,
    jwks_uri: JsonWebKeySetUrl,
    jwks: RwLock<CoreJsonWebKeySet>,
    /// When the JWKS was last refetched after discovery; the lock also
    /// serializes refetches.
    last_jwks_fetch: tokio::sync::Mutex<Option<std::time::Instant>>,
    prompt: Vec<CoreAuthPrompt>,
    max_age_secs: Option<u64>,
    acr_values: Vec<String>,
    /// Kept beside the JWKS because the verifier is rebuilt per login with
    /// the current keys, not taken from `client`.
    id_token_signing_algs: Vec<CoreJwsSigningAlgorithm>,
    end_session_endpoint: Option<EndSessionUrl>,
}

/// The verified identity a callback resolves to, extracted from the ID
/// token's claims immediately after verification (never held as a borrow
/// into the token, so the verifier and JWKS lock don't need to outlive it).
pub struct VerifiedIdentity {
    pub subject: String,
    pub email: Option<String>,
    pub email_verified: bool,
    pub name: Option<String>,
    /// The IdP groups asserted by the configured `group_claim` (tasks
    /// 3.2/3.3). `None` when `group_claim` is unset or neither the ID token
    /// nor userinfo asserted a usable claim, so the login-time sync can
    /// leave mapped memberships alone instead of revoking them.
    pub groups: Option<Vec<String>>,
    /// The provider's session ID, from the ID token only (never userinfo):
    /// back-channel logout tokens name sessions by it.
    pub sid: Option<String>,
}

/// The parts of a fresh authorization request the start endpoint needs:
/// where to redirect the browser, and what to sign into the pending cookie.
pub struct AuthorizationStart {
    pub authorization_url: url::Url,
    pub state: CsrfToken,
    pub nonce: Nonce,
    pub pkce_verifier: PkceCodeVerifier,
}

/// Why an ID-token exchange/verification failed. Logged server-side only —
/// every variant maps to the same generic client-facing failure (spec: "SHALL
/// be rejected ... without revealing which check failed").
#[derive(Debug, thiserror::Error)]
pub enum ExchangeError {
    #[error("invalid redirect_uri")]
    InvalidRedirectUri,
    #[error("token endpoint not configured by discovery")]
    NotConfigured,
    #[error("token exchange failed: {0}")]
    TokenRequest(String),
    #[error("token response carried no ID token")]
    NoIdToken,
    #[error("ID token claims verification failed: {0}")]
    Claims(String),
    #[error("JWKS refetch failed: {0}")]
    JwksRefetch(String),
    #[error("userinfo request failed: {0}")]
    UserInfo(String),
}

impl DiscoveredProvider {
    async fn discover(
        config: &OidcProviderConfig,
        http_client: &TracedHttpClient,
    ) -> anyhow::Result<Self> {
        let issuer = IssuerUrl::new(config.issuer_url.clone())
            .map_err(|e| anyhow::anyhow!("invalid issuer_url: {e}"))?;
        let metadata = ProviderMetadataWithLogout::discover_async(issuer.clone(), http_client)
            .await
            .map_err(|e| anyhow::anyhow!("OIDC discovery failed: {e}"))?;
        let jwks_uri = metadata.jwks_uri().clone();
        let jwks = metadata.jwks().clone();
        let id_token_signing_algs =
            allowed_id_token_algs(metadata.id_token_signing_alg_values_supported());
        let end_session_endpoint = metadata.additional_metadata().end_session_endpoint.clone();
        if config.logout_at_provider && end_session_endpoint.is_none() {
            tracing::warn!(
                issuer = %config.issuer_url,
                "logout_at_provider is enabled but the provider advertises no end_session_endpoint; \
                 SSO sign-out will only end the local session"
            );
        }
        let client_id = ClientId::new(config.client_id.clone());
        let client_secret = ClientSecret::new(config.client_secret.clone());
        let client = GroupsClient::from_provider_metadata(
            metadata,
            client_id.clone(),
            Some(client_secret.clone()),
        );
        Ok(Self {
            client,
            issuer,
            client_id,
            client_secret,
            jwks_uri,
            jwks: RwLock::new(jwks),
            last_jwks_fetch: tokio::sync::Mutex::new(None),
            prompt: config
                .prompt
                .iter()
                .map(|prompt| match prompt {
                    OidcPrompt::Login => CoreAuthPrompt::Login,
                    OidcPrompt::Consent => CoreAuthPrompt::Consent,
                    OidcPrompt::SelectAccount => CoreAuthPrompt::SelectAccount,
                })
                .collect(),
            max_age_secs: config.max_age_secs,
            acr_values: config.acr_values.clone(),
            id_token_signing_algs,
            end_session_endpoint,
        })
    }

    /// RP-Initiated Logout URL at the provider, or `None` when discovery
    /// found no `end_session_endpoint` (or the redirect URI is invalid).
    /// Carries `client_id` in place of an `id_token_hint`, which is not
    /// stored.
    pub fn end_session_url(&self, post_logout_redirect_uri: &str) -> Option<url::Url> {
        let endpoint = self.end_session_endpoint.clone()?;
        let redirect = PostLogoutRedirectUrl::new(post_logout_redirect_uri.to_string()).ok()?;
        Some(
            LogoutRequest::from(endpoint)
                .set_client_id(self.client_id.clone())
                .set_post_logout_redirect_uri(redirect)
                .http_get_url(),
        )
    }

    /// Begin an authorization-code + PKCE request (task 2.3/2.4): generates
    /// state, nonce, and a fresh PKCE pair, and binds the redirect URI the
    /// caller derived from the request (or the config override) into both
    /// the authorization URL and the value the callback must reuse for the
    /// token exchange.
    pub fn begin_authorization(&self, redirect_uri: &str) -> anyhow::Result<AuthorizationStart> {
        let redirect_url = RedirectUrl::new(redirect_uri.to_string())
            .map_err(|e| anyhow::anyhow!("invalid redirect_uri: {e}"))?;
        let (pkce_challenge, pkce_verifier) = PkceCodeChallenge::new_random_sha256();
        let client = self.client.clone().set_redirect_uri(redirect_url);
        let mut request = client
            .authorize_url(
                CoreAuthenticationFlow::AuthorizationCode,
                CsrfToken::new_random,
                Nonce::new_random,
            )
            .add_scope(Scope::new("email".to_string()))
            .add_scope(Scope::new("profile".to_string()))
            .set_pkce_challenge(pkce_challenge);
        for prompt in &self.prompt {
            request = request.add_prompt(prompt.clone());
        }
        if let Some(max_age_secs) = self.max_age_secs {
            request = request.set_max_age(Duration::from_secs(max_age_secs));
        }
        for acr in &self.acr_values {
            request = request.add_auth_context_value(AuthenticationContextClass::new(acr.clone()));
        }
        let (authorization_url, state, nonce) = request.url();
        Ok(AuthorizationStart {
            authorization_url,
            state,
            nonce,
            pkce_verifier,
        })
    }

    /// Exchange the authorization code and verify the returned ID token
    /// (task 2.5/2.6): signature against the cached JWKS (refetching once on
    /// an unknown `kid`, task 2.7), issuer, audience, expiry, and nonce —
    /// `openidconnect` enforces all of these; the default ~5 minute clock
    /// leeway is accepted as-is (design Risks section). `group_claim` names
    /// the additional claim (task 3.2) to read the IdP's groups from, if
    /// `[auth.oidc]` configures one.
    pub async fn exchange_and_verify(
        &self,
        code: String,
        redirect_uri: &str,
        pkce_verifier: PkceCodeVerifier,
        nonce: &Nonce,
        http_client: &TracedHttpClient,
        group_claim: Option<&str>,
    ) -> Result<VerifiedIdentity, ExchangeError> {
        let redirect_url = RedirectUrl::new(redirect_uri.to_string())
            .map_err(|_| ExchangeError::InvalidRedirectUri)?;
        let client = self.client.clone().set_redirect_uri(redirect_url);
        let request = client
            .exchange_code(AuthorizationCode::new(code))
            .map_err(|_| ExchangeError::NotConfigured)?
            .set_pkce_verifier(pkce_verifier);
        let token_response = request
            .request_async(http_client)
            .await
            .map_err(|e| ExchangeError::TokenRequest(e.to_string()))?;
        let id_token = token_response.id_token().ok_or(ExchangeError::NoIdToken)?;
        let VerifiedIdToken {
            subject,
            sid,
            claims,
        } = self
            .verify(id_token, nonce, http_client, group_claim)
            .await?;
        let claims = if claims.needs_userinfo(group_claim) {
            self.fill_from_userinfo(
                claims,
                &subject,
                token_response.access_token().clone(),
                http_client,
                group_claim,
            )
            .await?
        } else {
            claims
        };
        Ok(claims.into_identity(subject, sid))
    }

    /// Fill the claims the ID token lacks from userinfo, if discovery
    /// advertised it. Fails closed when groups are missing: treating the
    /// outage as an absent claim would keep mapped memberships the IdP may
    /// have since withdrawn.
    async fn fill_from_userinfo(
        &self,
        claims: AssertedClaims,
        subject: &SubjectIdentifier,
        access_token: AccessToken,
        http_client: &TracedHttpClient,
        group_claim: Option<&str>,
    ) -> Result<AssertedClaims, ExchangeError> {
        let Ok(request) = self.client.user_info(access_token, Some(subject.clone())) else {
            return Ok(claims);
        };
        let result: Result<UserInfoClaims<GroupAwareClaims, CoreGenderClaim>, _> =
            request.request_async(http_client).await;
        match result {
            Ok(userinfo) => {
                Ok(claims.fill_gaps(AssertedClaims::from_userinfo(&userinfo, group_claim)))
            }
            Err(error) => {
                let untrusted = matches!(error, UserInfoError::ClaimsVerification(_));
                if untrusted || claims.lacks_groups(group_claim) {
                    return Err(ExchangeError::UserInfo(error.to_string()));
                }
                tracing::warn!(
                    issuer = %self.issuer.as_str(),
                    error = %error,
                    "OIDC userinfo request failed; continuing with ID-token claims"
                );
                Ok(claims)
            }
        }
    }

    /// Verify a logout token against this provider's keys, algorithm policy,
    /// issuer and client ID; an unknown `kid` refetches the JWKS (rate-limited).
    async fn verify_logout_token(
        &self,
        token: &str,
        http_client: &TracedHttpClient,
    ) -> Result<VerifiedLogoutToken, LogoutTokenError> {
        let parsed = ParsedLogoutToken::parse(token, &self.id_token_signing_algs)?;
        let cached = parsed.verify_signature(&*self.jwks.read().await);
        match cached {
            Err(LogoutTokenError::NoMatchingKey) => {
                self.refresh_jwks(http_client, Some(JWKS_REFETCH_COOLDOWN))
                    .await
                    .map_err(LogoutTokenError::JwksRefetch)?;
                parsed.verify_signature(&*self.jwks.read().await)?;
            }
            other => other?,
        }
        parsed.into_verified(
            self.issuer.as_str(),
            &self.client_id,
            chrono::Utc::now().timestamp(),
        )
    }

    /// Refetch the JWKS into the cache, queueing callers; a `cooldown` skips a recent fetch.
    async fn refresh_jwks(
        &self,
        http_client: &TracedHttpClient,
        cooldown: Option<Duration>,
    ) -> Result<(), String> {
        let mut last_fetch = self.last_jwks_fetch.lock().await;
        if let (Some(cooldown), Some(at)) = (cooldown, *last_fetch)
            && at.elapsed() < cooldown
        {
            return Ok(());
        }
        let fresh = JsonWebKeySet::fetch_async(&self.jwks_uri, http_client)
            .await
            .map_err(|e| e.to_string())?;
        *self.jwks.write().await = fresh;
        *last_fetch = Some(std::time::Instant::now());
        Ok(())
    }

    async fn verify(
        &self,
        id_token: &GroupsIdToken,
        nonce: &Nonce,
        http_client: &TracedHttpClient,
        group_claim: Option<&str>,
    ) -> Result<VerifiedIdToken, ExchangeError> {
        let verifier = self.build_verifier().await;
        match id_token.claims(&verifier, nonce) {
            Ok(claims) => return Ok(VerifiedIdToken::new(claims, group_claim)),
            Err(ClaimsVerificationError::SignatureVerification(
                SignatureVerificationError::NoMatchingKey,
            )) => {
                // Key rotation mid-flight (task 2.7): refetch JWKS once and
                // retry with the fresh set before giving up.
            }
            Err(e) => return Err(claims_error(e)),
        }

        self.refresh_jwks(http_client, None)
            .await
            .map_err(ExchangeError::JwksRefetch)?;
        let verifier = self.build_verifier().await;
        id_token
            .claims(&verifier, nonce)
            .map(|claims| VerifiedIdToken::new(claims, group_claim))
            .map_err(claims_error)
    }

    /// The verifier also enforces `max_age` and `acr_values` when configured:
    /// both request parameters are only hints the provider may ignore.
    async fn build_verifier(&self) -> CoreIdTokenVerifier<'static> {
        let jwks = self.jwks.read().await.clone();
        let mut verifier = IdTokenVerifier::new_confidential_client(
            self.client_id.clone(),
            self.client_secret.clone(),
            self.issuer.clone(),
            jwks,
        )
        .set_allowed_algs(self.id_token_signing_algs.clone());
        if let Some(max_age_secs) = self.max_age_secs {
            let max_age_with_leeway = i64::try_from(max_age_secs)
                .unwrap_or(i64::MAX)
                .saturating_add(CLOCK_SKEW_LEEWAY_SECS);
            verifier = verifier.set_auth_time_verifier_fn(move |auth_time| match auth_time {
                Some(auth_time)
                    if (chrono::Utc::now() - auth_time).num_seconds() <= max_age_with_leeway =>
                {
                    Ok(())
                }
                Some(auth_time) => Err(format!("auth_time {auth_time} is older than max_age")),
                None => Err("auth_time missing although max_age was requested".to_string()),
            });
        }
        if !self.acr_values.is_empty() {
            let acr_values = self.acr_values.clone();
            verifier = verifier.set_auth_context_verifier_fn(move |acr| match acr {
                Some(acr) if acr_values.iter().any(|v| v == acr.as_str()) => Ok(()),
                Some(acr) => Err(format!("acr {} is not one of acr_values", acr.as_str())),
                None => Err("acr missing although acr_values was requested".to_string()),
            });
        }
        verifier
    }
}

/// Keeps the inner cause (such as the disallowed algorithm), which
/// `ClaimsVerificationError`'s own message drops.
fn claims_error(e: ClaimsVerificationError) -> ExchangeError {
    match std::error::Error::source(&e) {
        Some(cause) => ExchangeError::Claims(format!("{e}: {cause}")),
        None => ExchangeError::Claims(e.to_string()),
    }
}

/// The ID-token algorithms the verifier accepts: whatever discovery
/// advertises, minus `none` and HS*. `openidconnect` otherwise allows RS256
/// only, which rejects every login from an IdP that signs with ES256, PS256 or
/// EdDSA. Keep HS* excluded so verification uses the provider's public keys.
fn allowed_id_token_algs(advertised: &[CoreJwsSigningAlgorithm]) -> Vec<CoreJwsSigningAlgorithm> {
    use CoreJwsSigningAlgorithm::{HmacSha256, HmacSha384, HmacSha512, None as NoneAlg};
    let algs: Vec<_> = advertised
        .iter()
        .filter(|alg| !matches!(alg, NoneAlg | HmacSha256 | HmacSha384 | HmacSha512))
        .cloned()
        .collect();
    if algs.is_empty() {
        vec![CoreJwsSigningAlgorithm::RsaSsaPkcs1V15Sha256]
    } else {
        algs
    }
}

/// Read the configured group claim out of a claim set's additional claims:
/// `None` when no group claim is configured or the claim is absent, so the
/// caller can tell "not asserted" from "no groups". A single string or an
/// array of strings yields those groups; any other JSON shape counts as
/// absent, since it says nothing about membership.
fn extract_groups(
    additional_claims: &GroupAwareClaims,
    group_claim: Option<&str>,
) -> Option<Vec<String>> {
    match additional_claims.0.get(group_claim?)? {
        serde_json::Value::Array(values) => Some(
            values
                .iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect(),
        ),
        serde_json::Value::String(s) => Some(vec![s.clone()]),
        _ => None,
    }
}

/// What a verified ID token contributes to the login. `sid` is read from the
/// ID token only, never userinfo.
struct VerifiedIdToken {
    subject: SubjectIdentifier,
    sid: Option<String>,
    claims: AssertedClaims,
}

impl VerifiedIdToken {
    fn new(claims: &GroupsIdTokenClaims, group_claim: Option<&str>) -> Self {
        let sid = claims
            .additional_claims()
            .0
            .get("sid")
            .and_then(serde_json::Value::as_str)
            .map(str::to_string);
        let (subject, claims) = AssertedClaims::from_id_token(claims, group_claim);
        Self {
            subject,
            sid,
            claims,
        }
    }
}

/// The identity claims one source (ID token or userinfo) asserted, `None`
/// where it asserted nothing, so the userinfo fallback can fill only gaps.
#[derive(Debug, PartialEq)]
struct AssertedClaims {
    email: Option<String>,
    email_verified: Option<bool>,
    name: Option<String>,
    groups: Option<Vec<String>>,
}

impl AssertedClaims {
    fn from_parts(
        email: Option<&EndUserEmail>,
        email_verified: Option<bool>,
        name: Option<&LocalizedClaim<EndUserName>>,
        additional: &GroupAwareClaims,
        group_claim: Option<&str>,
    ) -> Self {
        Self {
            email: email.map(|e| e.as_str().to_string()),
            email_verified,
            name: name
                .and_then(|n| n.get(None))
                .map(|n| n.as_str().to_string()),
            groups: extract_groups(additional, group_claim),
        }
    }

    fn from_id_token(
        claims: &GroupsIdTokenClaims,
        group_claim: Option<&str>,
    ) -> (SubjectIdentifier, Self) {
        let asserted = Self::from_parts(
            claims.email(),
            claims.email_verified(),
            claims.name(),
            claims.additional_claims(),
            group_claim,
        );
        (claims.subject().clone(), asserted)
    }

    fn from_userinfo(
        claims: &UserInfoClaims<GroupAwareClaims, CoreGenderClaim>,
        group_claim: Option<&str>,
    ) -> Self {
        let standard = claims.standard_claims();
        Self::from_parts(
            standard.email(),
            standard.email_verified(),
            standard.name(),
            claims.additional_claims(),
            group_claim,
        )
    }

    /// Whether the login needs a claim this set lacks: the email and its
    /// verification flag for linking, and the group claim when configured.
    fn needs_userinfo(&self, group_claim: Option<&str>) -> bool {
        self.email.is_none() || self.email_verified.is_none() || self.lacks_groups(group_claim)
    }

    fn lacks_groups(&self, group_claim: Option<&str>) -> bool {
        group_claim.is_some() && self.groups.is_none()
    }

    /// Keep every claim `self` asserted and take the rest from `fallback`.
    /// `email_verified` stays paired with the email it describes, so a
    /// fallback flag never vouches for a different address.
    fn fill_gaps(self, fallback: Self) -> Self {
        let fallback_vouches = fallback.email.is_some()
            && self
                .email
                .as_ref()
                .is_none_or(|ours| Some(ours) == fallback.email.as_ref());
        let email_verified = self
            .email_verified
            .or(fallback.email_verified.filter(|_| fallback_vouches));
        Self {
            email: self.email.or(fallback.email),
            email_verified,
            name: self.name.or(fallback.name),
            groups: self.groups.or(fallback.groups),
        }
    }

    fn into_identity(self, subject: SubjectIdentifier, sid: Option<String>) -> VerifiedIdentity {
        VerifiedIdentity {
            subject: subject.as_str().to_string(),
            email: self.email,
            email_verified: self.email_verified.unwrap_or(false),
            name: self.name,
            groups: self.groups,
            sid,
        }
    }
}

/// Whether SSO can be offered right now.
enum ProviderStatus {
    Available(Arc<DiscoveredProvider>),
    Unavailable,
}

/// Runtime state of one configured OIDC provider (change: oidc-login,
/// oidc-multiple-providers).
pub struct OidcRuntime {
    pub id: String,
    pub issuer_url: String,
    pub display_name: String,
    pub config: OidcProviderConfig,
    status: Arc<RwLock<ProviderStatus>>,
    http_client: Option<Arc<TracedHttpClient>>,
    logout_replay: LogoutReplayCache,
}

/// Why a back-channel logout token was not acted on.
#[derive(Debug, thiserror::Error)]
pub enum LogoutOutcome {
    #[error("{0}")]
    Invalid(#[from] LogoutTokenError),
    #[error("logout token already used")]
    Replay,
    #[error("provider keys unavailable: {0}")]
    KeysUnavailable(String),
    #[error("revoking sessions failed: {0}")]
    Storage(String),
}

/// Derive the cosmetic default display name (issuer host) when
/// `[auth.oidc].display_name` is unset (design Open Questions).
fn issuer_host(issuer_url: &str) -> String {
    url::Url::parse(issuer_url)
        .ok()
        .and_then(|u| u.host_str().map(str::to_string))
        .unwrap_or_else(|| issuer_url.to_string())
}

impl OidcRuntime {
    /// Spawn the runtime with production backoff (starts at 1s, caps at 5
    /// minutes — design decision 10). Discovery itself runs entirely in the
    /// background, so this never blocks startup: the instance is up whether
    /// or not the issuer answers.
    pub fn spawn(provider: OidcProvider) -> Arc<Self> {
        Self::spawn_with_backoff(provider, Duration::from_secs(1), Duration::from_secs(300))
    }

    /// Test seam: a short backoff so "discovery recovers without a restart"
    /// tests don't wait minutes.
    pub fn spawn_with_backoff(
        provider: OidcProvider,
        initial_delay: Duration,
        max_delay: Duration,
    ) -> Arc<Self> {
        let OidcProvider { id, config } = provider;
        let issuer_url = config.issuer_url.clone();
        let display_name = config
            .display_name
            .clone()
            .unwrap_or_else(|| issuer_host(&issuer_url));
        let status = Arc::new(RwLock::new(ProviderStatus::Unavailable));

        let http_client = match TracedHttpClient::new() {
            Ok(client) => Some(Arc::new(client)),
            Err(error) => {
                tracing::error!(
                    provider = %id,
                    issuer = %issuer_url,
                    error = %error,
                    "OIDC HTTP client construction failed; SSO stays unavailable"
                );
                None
            }
        };

        let task_id = id.clone();
        let runtime = Arc::new(Self {
            id,
            issuer_url: issuer_url.clone(),
            display_name,
            config: config.clone(),
            status: status.clone(),
            http_client: http_client.clone(),
            logout_replay: LogoutReplayCache::default(),
        });

        if let Some(http_client) = http_client {
            tokio::spawn(async move {
                let mut delay = initial_delay;
                loop {
                    match DiscoveredProvider::discover(&config, &http_client).await {
                        Ok(provider) => {
                            tracing::info!(provider = %task_id, issuer = %issuer_url, "OIDC discovery succeeded; SSO is available");
                            *status.write().await = ProviderStatus::Available(Arc::new(provider));
                            return;
                        }
                        Err(error) => {
                            tracing::error!(
                                provider = %task_id,
                                issuer = %issuer_url,
                                error = %error,
                                "OIDC discovery failed; instance continues without SSO, retrying in background"
                            );
                            tokio::time::sleep(delay).await;
                            delay = std::cmp::min(delay.saturating_mul(2), max_delay);
                        }
                    }
                }
            });
        }

        runtime
    }

    /// The discovered provider, or `None` while discovery hasn't (yet)
    /// succeeded.
    pub async fn provider(&self) -> Option<Arc<DiscoveredProvider>> {
        match &*self.status.read().await {
            ProviderStatus::Available(provider) => Some(provider.clone()),
            ProviderStatus::Unavailable => None,
        }
    }

    pub fn http_client(&self) -> Option<&Arc<TracedHttpClient>> {
        self.http_client.as_ref()
    }

    /// Verify a back-channel logout token, claim its `jti`, and revoke the
    /// sessions it names; returns how many were revoked. A failed revocation
    /// releases the `jti` so the provider can retry the same token.
    pub async fn process_logout_token(
        &self,
        token: &str,
        catalog: &Catalog,
    ) -> Result<u64, LogoutOutcome> {
        let (Some(provider), Some(http_client)) = (self.provider().await, self.http_client())
        else {
            return Err(LogoutOutcome::KeysUnavailable(
                "provider not discovered".to_string(),
            ));
        };
        let verified = provider
            .verify_logout_token(token, http_client)
            .await
            .map_err(|error| match error {
                LogoutTokenError::JwksRefetch(reason) => LogoutOutcome::KeysUnavailable(reason),
                other => LogoutOutcome::Invalid(other),
            })?;
        if !self
            .logout_replay
            .claim(&verified.jti, std::time::Instant::now())
        {
            return Err(LogoutOutcome::Replay);
        }
        catalog
            .revoke_oidc_sessions(&self.issuer_url, &verified.target)
            .await
            .inspect_err(|_| self.logout_replay.release(&verified.jti))
            .map_err(|error| LogoutOutcome::Storage(error.to_string()))
    }
}

/// One [`OidcRuntime`] per configured provider, in configuration order.
/// `RouterAppState` holds `Option<Arc<OidcRegistry>>`: `None` when
/// `[auth.oidc]` is absent, so the endpoints 404 and no background task
/// runs at all.
pub struct OidcRegistry {
    runtimes: Vec<Arc<OidcRuntime>>,
}

impl OidcRegistry {
    pub fn spawn(providers: Vec<OidcProvider>) -> Arc<Self> {
        Arc::new(Self {
            runtimes: providers.into_iter().map(OidcRuntime::spawn).collect(),
        })
    }

    pub fn get(&self, id: &str) -> Option<&Arc<OidcRuntime>> {
        self.runtimes.iter().find(|runtime| runtime.id == id)
    }

    /// Issuers compare ignoring one trailing `/`, the way configuration
    /// validation treats them as the same issuer.
    pub fn by_issuer(&self, issuer: &str) -> Option<&Arc<OidcRuntime>> {
        self.runtimes
            .iter()
            .find(|runtime| oidc_issuers_match(&runtime.issuer_url, issuer))
    }

    pub fn iter(&self) -> impl Iterator<Item = &Arc<OidcRuntime>> {
        self.runtimes.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn test_config(issuer_url: String) -> OidcProvider {
        test_provider("default", issuer_url)
    }

    fn test_provider(id: &str, issuer_url: String) -> OidcProvider {
        OidcProvider {
            id: id.to_string(),
            config: OidcProviderConfig {
                issuer_url,
                client_id: "test-client".to_string(),
                client_secret: "test-secret".to_string(),
                ..OidcProviderConfig::default()
            },
        }
    }

    async fn mount_valid_discovery(server: &MockServer) {
        mount_discovery(server, &["RS256"], serde_json::json!([])).await;
    }

    async fn mount_discovery(server: &MockServer, algs: &[&str], keys: serde_json::Value) {
        let discovery = serde_json::json!({
            "issuer": server.uri(),
            "authorization_endpoint": format!("{}/authorize", server.uri()),
            "token_endpoint": format!("{}/token", server.uri()),
            "jwks_uri": format!("{}/jwks", server.uri()),
            "response_types_supported": ["code"],
            "subject_types_supported": ["public"],
            "id_token_signing_alg_values_supported": algs,
        });
        Mock::given(method("GET"))
            .and(path("/.well-known/openid-configuration"))
            .respond_with(ResponseTemplate::new(200).set_body_json(discovery))
            .mount(server)
            .await;
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "keys": keys })),
            )
            .mount(server)
            .await;
    }

    /// Throwaway P-256 key (tests only) and its public JWK coordinates.
    const EC_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----\n\
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgUZVV24EYjF+2/T8y\n\
zOscaCt1Q8Z97Rfmd3P9oqvcghChRANCAAQ4bjchlbd6LC6XHCwlECDVl0ihtbhK\n\
DyvsalKXccKc9XbqL0GdKSpg53TsWCR+A7mo6sMZhabnDwwgckEf8E8L\n\
-----END PRIVATE KEY-----\n";
    const EC_KEY_X: &str = "OG43IZW3eiwulxwsJRAg1ZdIobW4Sg8r7GpSl3HCnPU";
    const EC_KEY_Y: &str = "duovQZ0pKmDndOxYJH4DuajqwxmFpucPDCByQR_wTws";
    const EC_KID: &str = "ec1";
    const TEST_NONCE: &str = "n-1";

    /// Discover a provider whose metadata advertises `algs` and whose JWKS
    /// holds the test P-256 key.
    async fn discover_with_algs(server: &MockServer, algs: &[&str]) -> DiscoveredProvider {
        let ec_jwk = serde_json::json!({
            "kty": "EC", "crv": "P-256", "use": "sig", "alg": "ES256",
            "kid": EC_KID, "x": EC_KEY_X, "y": EC_KEY_Y,
        });
        mount_discovery(server, algs, serde_json::json!([ec_jwk])).await;
        DiscoveredProvider::discover(&test_config(server.uri()).config, &http_client())
            .await
            .expect("discovery succeeds")
    }

    fn http_client() -> TracedHttpClient {
        TracedHttpClient::new().expect("http client builds")
    }

    async fn verify_with_nonce(
        provider: &DiscoveredProvider,
        token: &GroupsIdToken,
    ) -> Result<VerifiedIdentity, ExchangeError> {
        let nonce = Nonce::new(TEST_NONCE.to_string());
        let verified = provider.verify(token, &nonce, &http_client(), None).await?;
        Ok(verified
            .claims
            .into_identity(verified.subject, verified.sid))
    }

    fn id_token_claims(issuer: &str, nonce: &str) -> serde_json::Value {
        let now = chrono::Utc::now().timestamp();
        serde_json::json!({
            "iss": issuer,
            "aud": "test-client",
            "sub": "user-1",
            "nonce": nonce,
            "iat": now,
            "exp": now + 300,
        })
    }

    fn sign_es256_id_token(issuer: &str, nonce: &str) -> GroupsIdToken {
        let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::ES256);
        header.kid = Some(EC_KID.to_string());
        let key = jsonwebtoken::EncodingKey::from_ec_pem(EC_KEY_PEM.as_bytes())
            .expect("test EC key parses");
        jsonwebtoken::encode(&header, &id_token_claims(issuer, nonce), &key)
            .expect("ID token signs")
            .parse()
            .expect("ID token parses")
    }

    /// A token whose header names `alg` but whose signature is junk: the
    /// algorithm allowlist must reject it before any key lookup.
    fn forged_id_token(alg: &str, issuer: &str, nonce: &str) -> GroupsIdToken {
        let header = serde_json::json!({ "alg": alg, "kid": EC_KID });
        let encode = |v: &serde_json::Value| URL_SAFE_NO_PAD.encode(v.to_string());
        format!(
            "{}.{}.{}",
            encode(&header),
            encode(&id_token_claims(issuer, nonce)),
            URL_SAFE_NO_PAD.encode(b"not-a-signature"),
        )
        .parse()
        .expect("ID token parses")
    }

    #[tokio::test]
    async fn es256_id_token_is_accepted_when_discovery_advertises_es256() {
        let server = MockServer::start().await;
        let provider = discover_with_algs(&server, &["ES256"]).await;
        let token = sign_es256_id_token(&server.uri(), TEST_NONCE);

        let identity = verify_with_nonce(&provider, &token)
            .await
            .expect("ES256 ID token verifies");
        assert_eq!(identity.subject, "user-1");
    }

    #[tokio::test]
    async fn rs256_id_token_is_rejected_when_discovery_advertises_only_es256() {
        let server = MockServer::start().await;
        let provider = discover_with_algs(&server, &["ES256"]).await;
        let token = forged_id_token("RS256", &server.uri(), TEST_NONCE);

        let err = verify_with_nonce(&provider, &token)
            .await
            .err()
            .expect("RS256 ID token is rejected");
        assert!(
            err.to_string().contains("algorithm `RS256` is not one of"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn none_id_token_is_rejected_even_when_advertised() {
        let server = MockServer::start().await;
        let provider = discover_with_algs(&server, &["none", "ES256"]).await;
        let token = forged_id_token("none", &server.uri(), TEST_NONCE);

        let result = verify_with_nonce(&provider, &token).await;
        assert!(result.is_err(), "alg=none must never verify");
    }

    #[test]
    fn allowed_id_token_algs_drops_none_and_hmac_and_falls_back_to_rs256() {
        use CoreJwsSigningAlgorithm::{
            EcdsaP256Sha256, HmacSha256, None as NoneAlg, RsaSsaPkcs1V15Sha256,
        };
        assert_eq!(
            allowed_id_token_algs(&[NoneAlg, HmacSha256, EcdsaP256Sha256]),
            vec![EcdsaP256Sha256]
        );
        assert_eq!(
            allowed_id_token_algs(&[HmacSha256]),
            vec![RsaSsaPkcs1V15Sha256]
        );
        assert_eq!(
            allowed_id_token_algs(&[NoneAlg]),
            vec![RsaSsaPkcs1V15Sha256]
        );
        assert_eq!(allowed_id_token_algs(&[]), vec![RsaSsaPkcs1V15Sha256]);
    }

    async fn wait_for<F: Fn() -> bool>(condition: F, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        while tokio::time::Instant::now() < deadline {
            if condition() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        false
    }

    #[tokio::test]
    async fn discovery_success_marks_the_provider_available() {
        let server = MockServer::start().await;
        mount_valid_discovery(&server).await;

        let runtime = OidcRuntime::spawn(test_config(server.uri()));
        let mut available = false;
        for _ in 0..200 {
            if runtime.provider().await.is_some() {
                available = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(available, "discovery should have succeeded");
    }

    #[tokio::test]
    async fn unreachable_issuer_leaves_the_provider_unavailable() {
        // No mocks mounted: every discovery attempt 404s forever, so the
        // instance starts (and stays) without SSO instead of failing to boot.
        let server = MockServer::start().await;
        let runtime = OidcRuntime::spawn(test_config(server.uri()));
        assert!(runtime.provider().await.is_none());
        // Give the background task a moment to make (and fail) an attempt;
        // it must still report unavailable rather than panic or hang.
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(runtime.provider().await.is_none());
    }

    #[tokio::test]
    async fn background_retry_flips_to_available_without_a_restart() {
        // Starts unreachable (no mocks registered yet) so the first attempt
        // fails; registering the discovery mocks afterward simulates the
        // issuer coming back up, which a background retry must pick up
        // without anyone restarting the process.
        let server = MockServer::start().await;
        let runtime = OidcRuntime::spawn_with_backoff(
            test_config(server.uri()),
            Duration::from_millis(10),
            Duration::from_millis(50),
        );
        assert!(runtime.provider().await.is_none());

        mount_valid_discovery(&server).await;

        let recovered = wait_for(
            || {
                // `provider()` is async; poll via try_read to keep this
                // closure sync for `wait_for`.
                matches!(
                    runtime
                        .status
                        .try_read()
                        .map(|s| matches!(*s, ProviderStatus::Available(_))),
                    Ok(true)
                )
            },
            Duration::from_secs(2),
        )
        .await;
        assert!(recovered, "background retry should have recovered");
    }

    #[test]
    fn pending_login_round_trips_through_sign_and_verify() {
        let cookie = sign_pending_login(
            "s3cret",
            "corp",
            "state-1",
            "nonce-1",
            "verifier-1",
            "https://signaldb.example.com/ui/session/oidc/callback",
            "/traces",
        )
        .unwrap();
        let pending = verify_pending_login("s3cret", &cookie).expect("valid cookie verifies");
        assert_eq!(pending.provider, "corp");
        assert_eq!(pending.state, "state-1");
        assert_eq!(pending.nonce.secret(), "nonce-1");
        assert_eq!(pending.pkce_verifier.secret(), "verifier-1");
        assert_eq!(
            pending.redirect_uri,
            "https://signaldb.example.com/ui/session/oidc/callback"
        );
        assert_eq!(pending.redirect_target, "/traces");
    }

    #[test]
    fn pending_login_rejects_wrong_key() {
        let cookie = sign_pending_login(
            "s3cret",
            "default",
            "s",
            "n",
            "v",
            "https://example.com/cb",
            "/logs",
        )
        .unwrap();
        assert!(verify_pending_login("different-secret", &cookie).is_none());
    }

    #[test]
    fn pending_login_rejects_tampered_payload() {
        let cookie = sign_pending_login(
            "s3cret",
            "default",
            "s",
            "n",
            "v",
            "https://example.com/cb",
            "/logs",
        )
        .unwrap();
        let (payload, tag) = cookie.split_once('.').unwrap();
        let mut bytes = URL_SAFE_NO_PAD.decode(payload).unwrap();
        // Flip a byte in the encoded JSON payload without recomputing the tag.
        bytes[0] ^= 0xFF;
        let tampered = format!("{}.{}", URL_SAFE_NO_PAD.encode(bytes), tag);
        assert!(verify_pending_login("s3cret", &tampered).is_none());
    }

    #[test]
    fn pending_login_rejects_malformed_cookie() {
        assert!(verify_pending_login("s3cret", "not-a-valid-cookie").is_none());
        assert!(verify_pending_login("s3cret", "").is_none());
    }

    /// Signs a pending-login cookie with an explicit `issued_at`, bypassing
    /// `sign_pending_login`'s `chrono::Utc::now()` so tests can exercise
    /// specific ages (expired, skewed, or in the future).
    fn cookie_issued_at(client_secret: &str, issued_at: i64) -> String {
        let payload = PendingLoginPayload {
            provider: "default".to_string(),
            state: "s".to_string(),
            nonce: "n".to_string(),
            pkce_verifier: "v".to_string(),
            redirect_uri: "https://example.com/cb".to_string(),
            redirect_target: "/logs".to_string(),
            issued_at,
        };
        let json = serde_json::to_vec(&payload).unwrap();
        let encoded_payload = URL_SAFE_NO_PAD.encode(json);
        let key = derive_pending_cookie_key(client_secret);
        let mut mac = HmacSha256::new_from_slice(&key).unwrap();
        mac.update(encoded_payload.as_bytes());
        let tag = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
        format!("{encoded_payload}.{tag}")
    }

    #[test]
    fn pending_login_without_provider_field_resolves_to_the_default_provider() {
        let json = serde_json::json!({
            "state": "s",
            "nonce": "n",
            "pkce_verifier": "v",
            "redirect_uri": "https://example.com/cb",
            "redirect_target": "/logs",
            "issued_at": chrono::Utc::now().timestamp(),
        });
        let encoded_payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&json).unwrap());
        let key = derive_pending_cookie_key("s3cret");
        let mut mac = HmacSha256::new_from_slice(&key).unwrap();
        mac.update(encoded_payload.as_bytes());
        let tag = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());

        let pending = verify_pending_login("s3cret", &format!("{encoded_payload}.{tag}"))
            .expect("a cookie minted before the provider field existed still verifies");
        assert_eq!(pending.provider, DEFAULT_OIDC_PROVIDER_ID);
    }

    #[test]
    fn pending_login_rejects_expired_payload() {
        let cookie = cookie_issued_at(
            "s3cret",
            chrono::Utc::now().timestamp() - (PENDING_COOKIE_TTL_SECS + 30),
        );
        assert!(verify_pending_login("s3cret", &cookie).is_none());
    }

    #[test]
    fn pending_login_accepts_bounded_negative_age_from_clock_skew() {
        // Issued a few seconds "in the future" relative to this replica's
        // clock — within CLOCK_SKEW_LEEWAY_SECS, so it must still verify.
        let cookie = cookie_issued_at(
            "s3cret",
            chrono::Utc::now().timestamp() + CLOCK_SKEW_LEEWAY_SECS,
        );
        assert!(verify_pending_login("s3cret", &cookie).is_some());
    }

    #[test]
    fn pending_login_rejects_negative_age_beyond_skew_leeway() {
        let cookie = cookie_issued_at(
            "s3cret",
            chrono::Utc::now().timestamp() + CLOCK_SKEW_LEEWAY_SECS + 30,
        );
        assert!(verify_pending_login("s3cret", &cookie).is_none());
    }

    fn asserted(
        email: Option<&str>,
        verified: Option<bool>,
        groups: Option<&[&str]>,
    ) -> AssertedClaims {
        AssertedClaims {
            email: email.map(str::to_string),
            email_verified: verified,
            name: None,
            groups: groups.map(|g| g.iter().map(|s| s.to_string()).collect()),
        }
    }

    #[test]
    fn fill_gaps_keeps_id_token_values_over_userinfo() {
        let id_token = AssertedClaims {
            name: Some("From ID token".to_string()),
            ..asserted(Some("id@example.com"), Some(false), Some(&["id-group"]))
        };
        let userinfo = AssertedClaims {
            name: Some("From userinfo".to_string()),
            ..asserted(Some("ui@example.com"), Some(true), Some(&["ui-group"]))
        };
        let merged = id_token.fill_gaps(userinfo);
        assert_eq!(
            merged,
            AssertedClaims {
                name: Some("From ID token".to_string()),
                ..asserted(Some("id@example.com"), Some(false), Some(&["id-group"]))
            }
        );
    }

    #[test]
    fn fill_gaps_takes_only_missing_claims_from_userinfo() {
        let merged = asserted(None, None, None).fill_gaps(asserted(
            Some("ui@example.com"),
            Some(true),
            Some(&["ui-group"]),
        ));
        assert_eq!(
            merged,
            asserted(Some("ui@example.com"), Some(true), Some(&["ui-group"]))
        );
    }

    #[test]
    fn fill_gaps_applies_userinfo_email_verified_only_to_the_same_email() {
        let other_email = asserted(Some("id@example.com"), None, None).fill_gaps(asserted(
            Some("ui@example.com"),
            Some(true),
            None,
        ));
        assert_eq!(other_email.email_verified, None);

        let no_email = asserted(Some("id@example.com"), None, None).fill_gaps(asserted(
            None,
            Some(true),
            None,
        ));
        assert_eq!(no_email.email_verified, None);

        let same_email = asserted(Some("id@example.com"), None, None).fill_gaps(asserted(
            Some("id@example.com"),
            Some(true),
            None,
        ));
        assert_eq!(same_email.email_verified, Some(true));
    }

    #[test]
    fn issuer_host_extracts_hostname() {
        assert_eq!(
            issuer_host("https://idp.example.com/realms/signaldb"),
            "idp.example.com"
        );
    }

    // --- safe_redirect_target (change: oidc-login, "SSO login returns to
    // where it started") ---

    #[test]
    fn safe_redirect_target_defaults_to_logs_when_missing() {
        assert_eq!(safe_redirect_target(None), "/logs");
        assert_eq!(safe_redirect_target(Some("")), "/logs");
    }

    #[test]
    fn safe_redirect_target_preserves_a_same_origin_path_with_query() {
        assert_eq!(safe_redirect_target(Some("/logs?x=1")), "/logs?x=1");
        assert_eq!(safe_redirect_target(Some("/traces")), "/traces");
    }

    #[test]
    fn safe_redirect_target_preserves_the_full_oauth_consent_url_intact() {
        let consent =
            "/oauth/consent?client_id=abc&redirect_uri=https%3A%2F%2Fclient.example%2Fcb&state=xyz";
        assert_eq!(safe_redirect_target(Some(consent)), consent);
    }

    #[test]
    fn safe_redirect_target_rejects_absolute_urls() {
        assert_eq!(safe_redirect_target(Some("https://evil.example/")), "/logs");
        assert_eq!(safe_redirect_target(Some("http://evil.example/")), "/logs");
    }

    #[test]
    fn safe_redirect_target_rejects_protocol_relative_urls() {
        assert_eq!(safe_redirect_target(Some("//evil.example/")), "/logs");
    }

    #[test]
    fn safe_redirect_target_rejects_backslash_host_escape() {
        assert_eq!(safe_redirect_target(Some("/\\evil.example")), "/logs");
    }

    #[test]
    fn safe_redirect_target_rejects_a_relative_path_not_starting_with_slash() {
        assert_eq!(safe_redirect_target(Some("logs")), "/logs");
        assert_eq!(safe_redirect_target(Some("evil.example")), "/logs");
    }

    #[test]
    fn safe_redirect_target_rejects_the_login_route_itself() {
        assert_eq!(safe_redirect_target(Some("/login")), "/logs");
        assert_eq!(
            safe_redirect_target(Some("/login?error=sso_failed")),
            "/logs"
        );
    }

    // The return value is written straight into the `Location` header
    // (`endpoints::oidc::callback`), so a raw control character or a
    // protocol-relative escape reaching the header would be a header/
    // response-injection or origin-escape bug, not just a cosmetic one.

    #[test]
    fn safe_redirect_target_rejects_embedded_tab() {
        assert_eq!(safe_redirect_target(Some("/\t/evil.example")), "/logs");
    }

    #[test]
    fn safe_redirect_target_rejects_embedded_newline() {
        assert_eq!(safe_redirect_target(Some("/\n/evil.example")), "/logs");
    }

    #[test]
    fn safe_redirect_target_rejects_embedded_cr_and_crlf() {
        assert_eq!(safe_redirect_target(Some("/\r/evil.example")), "/logs");
        assert_eq!(
            safe_redirect_target(Some("/logs\r\nSet-Cookie:%20evil=1")),
            "/logs"
        );
    }

    #[test]
    fn safe_redirect_target_rejects_dot_segment_host_escapes() {
        assert_eq!(safe_redirect_target(Some("/.//evil.example")), "/logs");
        assert_eq!(safe_redirect_target(Some("/../\\evil.example")), "/logs");
    }

    #[test]
    fn safe_redirect_target_never_returns_a_control_character_or_bare_double_slash() {
        for raw in [
            "/\t/evil.example",
            "/\n/evil.example",
            "/\r/evil.example",
            "/logs\r\nSet-Cookie:%20evil=1",
            "/.//evil.example",
            "/../\\evil.example",
            "//evil.example/",
            "/\\evil.example",
            "https://evil.example/",
            "/traces",
            "/logs?x=1",
        ] {
            let target = safe_redirect_target(Some(raw));
            assert!(
                target.chars().all(|c| (c as u32) >= 0x20),
                "control character leaked into redirect target {target:?} from {raw:?}"
            );
            assert!(
                !target.starts_with("//"),
                "protocol-relative target {target:?} leaked from {raw:?}"
            );
        }
    }

    #[tokio::test]
    async fn registry_looks_providers_up_by_id_and_by_issuer_in_config_order() {
        let registry = OidcRegistry::spawn(vec![
            test_provider("corp", "https://idp.corp.example".to_string()),
            test_provider("partner", "https://idp.partner.example/".to_string()),
        ]);

        let ids: Vec<&str> = registry.iter().map(|r| r.id.as_str()).collect();
        assert_eq!(ids, ["corp", "partner"]);
        assert_eq!(registry.get("partner").unwrap().id, "partner");
        assert!(registry.get("nope").is_none());

        assert_eq!(
            registry.by_issuer("https://idp.corp.example/").unwrap().id,
            "corp"
        );
        assert_eq!(
            registry
                .by_issuer("https://idp.partner.example")
                .unwrap()
                .id,
            "partner"
        );
        assert!(registry.by_issuer("https://idp.other.example").is_none());
    }
}

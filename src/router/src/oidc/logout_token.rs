//! OpenID Connect Back-Channel Logout 1.0 logout tokens: compact-JWS parsing,
//! signature check against a JWKS, claim checks and the `jti` replay cache.

use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use common::catalog::OidcLogoutTarget;
use openidconnect::core::{CoreJsonWebKeySet, CoreJsonWebKeyUse, CoreJwsSigningAlgorithm};
use openidconnect::{JsonWebKey, JsonWebKeyAlgorithm, JsonWebKeyId};

use super::CLOCK_SKEW_LEEWAY_SECS;

const BACKCHANNEL_LOGOUT_EVENT: &str = "http://schemas.openid.net/event/backchannel-logout";
const LOGOUT_TOKEN_MAX_AGE_SECS: i64 = 600;
/// The longest a token stays acceptable: its max age plus the `iat` leeway.
const LOGOUT_REPLAY_WINDOW: Duration =
    Duration::from_secs((LOGOUT_TOKEN_MAX_AGE_SECS + CLOCK_SKEW_LEEWAY_SECS).cast_unsigned());
const LOGOUT_REPLAY_CAPACITY: usize = 10_000;

type Claims = serde_json::Map<String, serde_json::Value>;

/// What a verified logout token asks for.
#[derive(Debug, PartialEq)]
pub struct VerifiedLogoutToken {
    pub jti: String,
    pub target: OidcLogoutTarget,
}

/// Why a logout token was refused. Logged server-side only; the client
/// always gets the same generic `400`.
#[derive(Debug, thiserror::Error)]
pub enum LogoutTokenError {
    #[error("malformed token: {0}")]
    Malformed(&'static str),
    #[error("signing algorithm {0} is not allowed")]
    Algorithm(String),
    #[error("unexpected typ header {0}")]
    Typ(String),
    #[error("no key in the JWKS matches the token")]
    NoMatchingKey,
    #[error("signature verification failed")]
    BadSignature,
    #[error("JWKS refetch failed: {0}")]
    JwksRefetch(String),
    #[error("invalid claim: {0}")]
    Claim(&'static str),
}

/// Truncated and `Debug`-quoted so attacker-controlled text cannot forge log
/// entries.
fn log_safe(text: &str) -> String {
    format!("{:?}", text.chars().take(32).collect::<String>())
}

/// A logout token past the structural checks (shape, algorithm policy, `typ`,
/// `crit`), with its signature and claims still unchecked.
pub(super) struct ParsedLogoutToken<'a> {
    claims: Claims,
    alg: CoreJwsSigningAlgorithm,
    kid: Option<JsonWebKeyId>,
    signing_input: &'a str,
    signature: Vec<u8>,
}

impl<'a> ParsedLogoutToken<'a> {
    pub(super) fn parse(
        token: &'a str,
        allowed_algs: &[CoreJwsSigningAlgorithm],
    ) -> Result<Self, LogoutTokenError> {
        let mut parts = token.split('.');
        let (Some(header_segment), Some(payload_segment), Some(signature_segment), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(LogoutTokenError::Malformed("not three dot-separated parts"));
        };
        let decode = |segment: &str| {
            URL_SAFE_NO_PAD
                .decode(segment)
                .map_err(|_| LogoutTokenError::Malformed("segment is not base64url"))
        };
        let object = |segment: &str| -> Result<Claims, LogoutTokenError> {
            serde_json::from_slice(&decode(segment)?)
                .map_err(|_| LogoutTokenError::Malformed("segment is not a JSON object"))
        };
        let header = object(header_segment)?;
        let claims = object(payload_segment)?;
        let signature = decode(signature_segment)?;

        let alg_name = header
            .get("alg")
            .and_then(serde_json::Value::as_str)
            .ok_or(LogoutTokenError::Malformed("missing alg header"))?;
        let alg: CoreJwsSigningAlgorithm =
            serde_json::from_value(serde_json::Value::String(alg_name.to_string()))
                .map_err(|_| LogoutTokenError::Algorithm(log_safe(alg_name)))?;
        if !allowed_algs.contains(&alg) {
            return Err(LogoutTokenError::Algorithm(log_safe(alg_name)));
        }
        if header.contains_key("crit") {
            return Err(LogoutTokenError::Malformed(
                "crit header extensions are not supported",
            ));
        }
        match header.get("typ") {
            None => {}
            Some(serde_json::Value::String(typ))
                if typ.eq_ignore_ascii_case("logout+jwt") || typ.eq_ignore_ascii_case("jwt") => {}
            Some(typ) => return Err(LogoutTokenError::Typ(log_safe(&typ.to_string()))),
        }
        let kid = match header.get("kid") {
            None => None,
            Some(serde_json::Value::String(kid)) => Some(JsonWebKeyId::new(kid.clone())),
            Some(_) => return Err(LogoutTokenError::Malformed("kid is not a string")),
        };

        Ok(Self {
            claims,
            alg,
            kid,
            signing_input: &token[..header_segment.len() + 1 + payload_segment.len()],
            signature,
        })
    }

    /// Check the signature against every key in `jwks` that fits the token's
    /// `kid`, `use` and algorithm, the way ID-token verification selects keys.
    pub(super) fn verify_signature(
        &self,
        jwks: &CoreJsonWebKeySet,
    ) -> Result<(), LogoutTokenError> {
        let mut candidates = jwks
            .keys()
            .iter()
            .filter(|key| self.kid.is_none() || self.kid.as_ref() == key.key_id())
            .filter(|key| {
                key.key_use()
                    .is_none_or(|u| matches!(u, CoreJsonWebKeyUse::Signature))
            })
            .filter(|key| match key.signing_alg() {
                JsonWebKeyAlgorithm::Unspecified => true,
                JsonWebKeyAlgorithm::Unsupported => false,
                JsonWebKeyAlgorithm::Algorithm(key_alg) => *key_alg == self.alg,
            })
            .peekable();
        if candidates.peek().is_none() {
            return Err(LogoutTokenError::NoMatchingKey);
        }
        let message = self.signing_input.as_bytes();
        if candidates.any(|key| {
            key.verify_signature(&self.alg, message, &self.signature)
                .is_ok()
        }) {
            Ok(())
        } else {
            Err(LogoutTokenError::BadSignature)
        }
    }

    /// Back-Channel Logout 1.0 section 2.4 claim checks for a token whose
    /// signature has been verified. `now` is Unix seconds.
    pub(super) fn into_verified(
        self,
        issuer: &str,
        client_id: &str,
        now: i64,
    ) -> Result<VerifiedLogoutToken, LogoutTokenError> {
        check_claims(&self.claims, issuer, client_id, now)
    }
}

/// The claim as a non-empty string; `None` when absent.
fn optional_string_claim(
    claims: &Claims,
    name: &'static str,
) -> Result<Option<String>, LogoutTokenError> {
    match claims.get(name) {
        None => Ok(None),
        Some(serde_json::Value::String(value)) if !value.is_empty() => Ok(Some(value.clone())),
        Some(_) => Err(LogoutTokenError::Claim(name)),
    }
}

fn numeric_claim(claims: &Claims, name: &'static str) -> Result<Option<i64>, LogoutTokenError> {
    match claims.get(name) {
        None => Ok(None),
        Some(value) => value
            .as_i64()
            .or_else(|| value.as_f64().map(|v| v.floor() as i64))
            .map(Some)
            .ok_or(LogoutTokenError::Claim(name)),
    }
}

fn check_claims(
    claims: &Claims,
    issuer: &str,
    client_id: &str,
    now: i64,
) -> Result<VerifiedLogoutToken, LogoutTokenError> {
    if claims.get("iss").and_then(serde_json::Value::as_str) != Some(issuer) {
        return Err(LogoutTokenError::Claim("iss"));
    }
    let audience_matches = match claims.get("aud") {
        Some(serde_json::Value::String(aud)) => aud == client_id,
        Some(serde_json::Value::Array(auds)) => {
            auds.iter().any(|aud| aud.as_str() == Some(client_id))
        }
        _ => false,
    };
    if !audience_matches {
        return Err(LogoutTokenError::Claim("aud"));
    }
    let iat = numeric_claim(claims, "iat")?.ok_or(LogoutTokenError::Claim("iat"))?;
    if now - iat > LOGOUT_TOKEN_MAX_AGE_SECS || iat - now > CLOCK_SKEW_LEEWAY_SECS {
        return Err(LogoutTokenError::Claim("iat"));
    }
    if let Some(exp) = numeric_claim(claims, "exp")?
        && now > exp.saturating_add(CLOCK_SKEW_LEEWAY_SECS)
    {
        return Err(LogoutTokenError::Claim("exp"));
    }
    let jti = optional_string_claim(claims, "jti")?.ok_or(LogoutTokenError::Claim("jti"))?;
    let has_event = claims
        .get("events")
        .and_then(serde_json::Value::as_object)
        .is_some_and(|events| events.contains_key(BACKCHANNEL_LOGOUT_EVENT));
    if !has_event {
        return Err(LogoutTokenError::Claim("events"));
    }
    if claims.contains_key("nonce") {
        return Err(LogoutTokenError::Claim("nonce"));
    }
    let target = match (
        optional_string_claim(claims, "sid")?,
        optional_string_claim(claims, "sub")?,
    ) {
        (Some(sid), subject) => OidcLogoutTarget::Session { sid, subject },
        (None, Some(subject)) => OidcLogoutTarget::Subject(subject),
        (None, None) => return Err(LogoutTokenError::Claim("sid/sub")),
    };
    Ok(VerifiedLogoutToken { jti, target })
}

/// Accepted logout-token `jti`s; entries past the replay window count as absent.
pub struct LogoutReplayCache {
    entries: std::sync::Mutex<lru::LruCache<String, Instant>>,
}

impl Default for LogoutReplayCache {
    fn default() -> Self {
        Self::new(LOGOUT_REPLAY_CAPACITY)
    }
}

impl LogoutReplayCache {
    fn new(capacity: usize) -> Self {
        let capacity = std::num::NonZeroUsize::new(capacity).unwrap_or(std::num::NonZeroUsize::MIN);
        Self {
            entries: std::sync::Mutex::new(lru::LruCache::new(capacity)),
        }
    }

    /// Record `jti` unless it is already remembered inside the window;
    /// `false` means a replay.
    pub fn claim(&self, jti: &str, now: Instant) -> bool {
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(seen) = entries.peek(jti)
            && now.saturating_duration_since(*seen) < LOGOUT_REPLAY_WINDOW
        {
            return false;
        }
        entries.put(jti.to_string(), now);
        true
    }

    /// Forget a claim whose token could not be acted on, so the provider can
    /// retry it.
    pub fn release(&self, jti: &str) {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop(jti);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_safe_escapes_control_characters_and_bounds_the_length() {
        let hostile = format!("RS256\nFORGED LOG LINE {}", "x".repeat(100));
        let safe = log_safe(&hostile);
        assert!(!safe.contains('\n'));
        assert!(safe.chars().count() <= 2 * 32 + 2, "{safe}");
    }

    #[test]
    fn replay_cache_refuses_a_jti_inside_the_window_and_forgets_it_after() {
        let cache = LogoutReplayCache::new(10);
        let start = Instant::now();

        assert!(cache.claim("jti-1", start));
        assert!(
            !cache.claim("jti-1", start + Duration::from_secs(610)),
            "a token with iat 30s ahead of now stays acceptable for 630s"
        );
        assert!(!cache.claim(
            "jti-1",
            start + LOGOUT_REPLAY_WINDOW - Duration::from_secs(1)
        ));
        assert!(
            cache.claim("jti-1", start + LOGOUT_REPLAY_WINDOW),
            "an entry older than the replay window counts as absent"
        );
    }

    #[test]
    fn replay_cache_can_release_a_claim() {
        let cache = LogoutReplayCache::new(10);
        let now = Instant::now();

        assert!(cache.claim("jti-1", now));
        assert!(cache.claim("jti-2", now));
        cache.release("jti-1");
        assert!(cache.claim("jti-1", now));
        assert!(!cache.claim("jti-2", now));
    }

    #[test]
    fn replay_cache_evicts_the_least_recently_used_entry_at_capacity() {
        let cache = LogoutReplayCache::new(2);
        let now = Instant::now();

        assert!(cache.claim("jti-1", now));
        assert!(cache.claim("jti-2", now));
        assert!(cache.claim("jti-3", now));
        assert!(cache.claim("jti-1", now), "jti-1 was evicted");
        assert!(!cache.claim("jti-3", now));
    }
}

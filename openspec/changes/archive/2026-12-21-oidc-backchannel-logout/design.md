## Context

The router is an OIDC relying party for one or more providers
(`src/router/src/oidc.rs`, one runtime per provider id). UI sessions are
opaque server-side rows in `user_sessions`; SSO sessions already record
`auth_method = 'oidc'` and the provider's `oidc_issuer`. Each provider keeps
a JWKS cache and the list of ID-token algorithms it accepts (advertised
algorithms minus `none` and HS*).

## Goals / Non-Goals

**Goals:** revoke SignalDB sessions when the provider sends a valid
back-channel logout token; keep the endpoint safe to expose without
authentication.

**Non-Goals:** front-channel logout; revoking OAuth access tokens issued to
MCP clients; pushing logout to other relying parties; persisting the replay
cache.

## Decisions

1. **One path per provider.** `POST /ui/session/oidc/{provider}/backchannel-logout`,
   beside the per-provider start and callback paths. The provider id picks
   the keys, issuer and client ID to verify against, so a token signed by one
   provider can never revoke another provider's sessions. No unprefixed
   alias: a single `[auth.oidc]` block is provider `default`.
2. **No setting.** The token is the authentication. Nothing reaches the
   endpoint until the operator registers it at the provider, so an enable
   flag would only add a step.
3. **Verification reuses the ID-token key material.** The token is a compact
   JWS verified against the provider's cached JWKS with the same allowed
   algorithms as ID tokens (never `none` or HS*); an unknown `kid` refetches
   the JWKS once, as the callback does. Claims checks: `iss` equals the
   provider issuer; `aud` contains the client ID; `iat` is no more than
   10 minutes old and no more than 30 seconds in the future; `exp`, when
   present, has not passed (30 seconds leeway); `jti` is present;
   `events` is an object with the member
   `http://schemas.openid.net/event/backchannel-logout`; `nonce` is absent;
   `sid` or `sub` is present. A `typ` header, when present, must be
   `logout+jwt` (or `JWT`).
4. **Session columns `oidc_sid` and `oidc_subject`.** Nullable text, set by
   the callback from the verified ID token (`sid` is optional there). Indexes
   on `(oidc_issuer, oidc_sid)` and `(oidc_issuer, oidc_subject)` keep the
   lookups cheap. Revocation sets `revoked_at` on unrevoked rows:
   with `sid`, rows matching issuer and `sid` (and `sub`, when also sent);
   without `sid`, every row matching issuer and `sub`.
5. **Unknown sessions answer `200`.** The provider cannot act on a "not
   found", and a distinct answer would leak which sessions exist.
6. **Replay cache.** An LRU of `jti` values with 10,000 entries per provider
   in each router process, each kept for the `iat` acceptance window plus
   the clock-skew leeway. A replay answers
   `400`. Revocation is idempotent, so a replay on another router replica or
   after a restart only repeats a revocation.
7. **Errors.** `400 {"error": "invalid_request", "error_description": ...}`
   for a missing or invalid token, with one generic description; the failing
   check is logged server-side. `404` for an unknown provider, `503` while
   the provider is not discovered (the token cannot be verified), `500` when
   the catalog update fails so the provider may retry. Every response
   carries `Cache-Control: no-store`.
8. **Telemetry.** The global HTTP server-span middleware covers the request;
   JWKS refetches go through the traced HTTP client and catalog writes
   through the catalog's database spans. No new span kinds.

FDAP alignment, Flight wire schemas, Arrow/Parquet types (re-exported by
DataFusion) and WAL/Iceberg layout are untouched.

## Risks / Trade-offs

- SSO sessions created before the migration carry no `sid` or subject and
  cannot be matched; they end at their normal expiry. → Documented.
- Providers that put no `sid` in the ID token but send `sid`-only logout
  tokens match nothing. → Providers send the same `sid` they issue; noted in
  the operator guide.
- The endpoint is reachable without credentials. → Every request needs a
  token signed by the provider's keys for this client ID; failures cost one
  signature check, and an unknown `kid` refetches the JWKS at most once per
  request, as at login.

## Migration Plan

`ALTER TABLE user_sessions ADD COLUMN oidc_sid TEXT` and `oidc_subject TEXT`,
plus the two indexes, on both backends, idempotent on every start. Rolling
back leaves unused nullable columns and indexes.

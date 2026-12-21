## Context

The router is an OIDC relying party for one provider (`src/router/src/oidc.rs`).
It does not keep the ID token after the callback, and UI sessions are opaque
server-side rows in `user_sessions`. Logout today revokes the row and clears
the cookie.

## Goals / Non-Goals

**Goals:** end the provider session on sign-out for SSO users, opt-in, with
no new secret storage.

**Non-Goals:** back-channel or front-channel logout initiated by the
provider (#2371); logging out of the provider for password sessions.

## Decisions

1. **Opt-in flag.** Providers reject a `post_logout_redirect_uri` they have
   not registered, so enabling `logout_at_provider` is the operator's
   statement that the URI is registered. Default off keeps today's behaviour.
2. **No `id_token_hint`.** RP-Initiated Logout 1.0 allows `client_id` in its
   place. Storing ID tokens would add a credential-bearing column for little
   gain; most providers then show a confirmation page, which is acceptable.
3. **No `state`.** The post-logout landing page is the static login page, so
   there is no RP state to restore or correlate.
4. **`auth_method` on the session row.** Logout must know whether the session
   came from SSO; a nullable text column (`password` | `oidc`) is additive.
   `NULL` (rows created before the migration, or by paths that do not set
   it) is treated like `password`: local-only logout.
5. **Discovery via `ProviderMetadataWithLogout`.** `openidconnect` ships the
   additional-metadata type for `end_session_endpoint`; the endpoint is read
   once at discovery and a missing endpoint is warned about once there.
6. **Response contract.** `200 {"end_session_url"}` only when the provider
   logout applies; otherwise `204`. The browser cannot follow a cross-origin
   redirect from a `fetch`, so the UI navigates itself.

FDAP alignment, Flight wire schemas and WAL/Iceberg layout are untouched.

## Risks / Trade-offs

- Without `id_token_hint`, some providers ask the user to confirm the logout.
  → Documented in the operator guide.
- A provider that rejects the redirect URI strands the user on its error
  page. → The flag is off by default and the docs name the registration step.

## Migration Plan

`ALTER TABLE user_sessions ADD COLUMN auth_method TEXT` on both backends,
idempotent on every start. Rolling back leaves an unused nullable column.

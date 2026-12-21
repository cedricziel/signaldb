## Why

Signing out of the UI (`DELETE /ui/session`) revokes only the SignalDB
session. A user who signed in through SSO keeps a live session at the
identity provider, so the next "Continue with SSO" click signs them straight
back in without a credential prompt. On a shared machine that means "Sign
out" does not actually sign the person out.

## What Changes

- New opt-in setting `[auth.oidc].logout_at_provider` (default `false`) and
  optional `[auth.oidc].post_logout_redirect_url` (default
  `{[public].api_url}/login`, never derived from request headers).
- Discovery reads the provider's `end_session_endpoint` (OpenID Connect
  RP-Initiated Logout 1.0). If the setting is on but the provider does not
  advertise the endpoint, the router logs a warning once and keeps
  local-only logout.
- Each UI session records how it was created (`password` or `oidc`) in a new
  nullable `auth_method` column on the user sessions table (additive catalog
  migration, SQLite and PostgreSQL). Sessions created before the migration
  carry no method and behave like password sessions.
- `DELETE /ui/session` answers `200` with `{"end_session_url": "..."}` when
  the revoked session came from SSO, the setting is on, and the endpoint is
  known. The URL carries `client_id` and `post_logout_redirect_uri` and no
  `id_token_hint` (SignalDB does not keep the ID token). In every other case
  it still answers `204`. The session is revoked and the cookie cleared in
  both cases.
- The UI follows `end_session_url` with a full-page navigation when present
  and keeps its current sign-out behaviour otherwise.

Not breaking: the setting defaults off, and clients that treat any 2xx from
`DELETE /ui/session` as success keep working.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `oidc-login`: adds RP-initiated logout at the provider on UI sign-out.

## Impact

- Crates: `common` (config, catalog migration and session record), `router`
  (OIDC discovery, `DELETE /ui/session`), `signaldb-sdk` (regenerated).
- UI: `src/ui/src/api/gen` (regenerated), `api/session.ts`, `UserMenu`,
  `LoginRoute`.
- Contract: `api/signaldb-api.json` gains a `200` response on
  `DELETE /ui/session`.
- Docs: `docs/operations/oidc-sso.md`, `docs/users/authentication.md`,
  `signaldb.dist.toml`.
- Out of scope: back-channel logout (#2371), multiple providers (#2372).

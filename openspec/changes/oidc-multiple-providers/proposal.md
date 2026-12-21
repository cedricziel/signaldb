## Why

`[auth.oidc]` configures exactly one identity provider. A deployment that
federates several providers, for example a workforce IdP and a partner IdP,
cannot offer more than one SSO button (#2372).

## What Changes

- New list form `[[auth.oidc.providers]]`. Each entry carries a stable `id`
  (a lowercase slug) plus every per-provider setting the single block has
  today: `issuer_url`, `client_id`, `client_secret`, `redirect_url`,
  `display_name`, `allowed_email_domains`, `group_claim`, `group_mappings`,
  `prompt`, `max_age_secs`, `acr_values`, `logout_at_provider` and
  `post_logout_redirect_url`.
- The single `[auth.oidc]` block keeps working unchanged. It is read as a
  one-provider list whose implicit id is `default`. Setting both forms at
  once fails startup. `disable_password_login` stays at `[auth.oidc]` level
  and applies to the whole instance.
- Startup fails on a missing or malformed `id`, a duplicate `id`, or two
  providers with the same issuer.
- Each provider gets its own discovery runtime with the existing degraded
  startup and background retry, and its own SSO paths:
  `/ui/session/oidc/{id}/start` and `/ui/session/oidc/{id}/callback`. The
  existing `/ui/session/oidc/start` and `/ui/session/oidc/callback` paths
  stay as aliases of provider `default`, and the callback URL derived for
  `default` stays `/ui/session/oidc/callback`, so IdP registrations made for
  the single block keep working.
- The pending-login cookie names the provider that started the flow. A
  callback on another provider's path refuses it.
- Each UI session records the issuer of the provider that created it
  (additive nullable `oidc_issuer` column on the user sessions table), so
  RP-initiated logout goes to that provider's end-session endpoint.
- `GET /ui/session/config` gains `oidc_providers`, a list of
  `{id, name, start_url}` in configuration order holding only providers whose
  discovery has succeeded. The existing `oidc` field stays, deprecated, and
  holds the first entry of that list (now also carrying `id` and
  `start_url`), so existing clients keep working.
- The login page renders one SSO button per entry of `oidc_providers`.

Not breaking: existing `[auth.oidc]` configurations, callback URLs, and
probe consumers keep working.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `oidc-login`: several providers per instance; the probe lists them; logout
  follows the provider that created the session.

## Impact

- Crates: `common` (config shape and validation, session record and
  catalog migration), `router` (per-provider runtime registry, routes,
  pending cookie, logout, login probe), `signaldb-sdk` (regenerated).
- UI: `src/ui/src/api/gen` (regenerated), `LoginMethods`.
- Contract: `api/signaldb-api.json` gains `oidc_providers` and the
  per-provider SSO paths; `oidc` is marked deprecated.
- Docs: `docs/operations/oidc-sso.md`, `signaldb.dist.toml`.
- CLI: no change; the CLI does not use SSO (scoped out).
- Out of scope: back-channel logout (#2371), which builds on the
  per-provider registry introduced here.

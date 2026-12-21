## Why

The SSO start endpoint sends a fixed authorization request: scopes
`openid email profile`, PKCE, `state` and `nonce`. Operators cannot force
re-authentication, require a recent login, or require a stronger
authentication context such as MFA. Most providers already support these
through the standard OIDC `prompt`, `max_age` and `acr_values` request
parameters. SignalDB has no way to send them or to check that the provider
applied them.

## What Changes

- New optional `[auth.oidc]` settings:
  - `prompt`: a list of `login`, `consent` and `select_account`, sent as
    `prompt`. `none` and unknown values fail startup with an error naming the
    setting, because `none` cannot work for an interactive login button.
  - `max_age_secs`: sent as `max_age`. The ID token must then carry an
    `auth_time` no older than `max_age_secs` plus a 30-second clock-skew
    allowance. A missing or stale `auth_time` is rejected.
  - `acr_values`: a list sent as `acr_values`. The ID token's `acr` must then
    be one of the listed values. A missing or other `acr` is rejected,
    because the request parameter is only a hint to the provider.
- Each rejection uses the existing generic SSO failure, so it does not reveal
  which check failed.
- Leaving a setting unset keeps today's request and validation unchanged.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `oidc-login`: adds operator-configurable authentication-request parameters
  and the ID-token checks that enforce them.

## Impact

- `common`: `OidcConfig` gains `prompt`, `max_age_secs` and `acr_values`, with
  startup validation and `SIGNALDB__AUTH__OIDC__*` environment overrides.
- `router`: `oidc.rs` adds the parameters to the authorization URL and the
  `auth_time` and `acr` checks to the ID-token verifier.
- No HTTP contract change. The OpenAPI document and the generated SDKs are
  unchanged.
- The UI and CLI are scoped out: these are deployment settings with no
  per-user surface.
- Docs: `signaldb.dist.toml`, `docs/operations/oidc-sso.md`.

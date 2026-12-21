## Why

With `[demo].enabled = true` and `[auth.oidc].disable_password_login = true`,
the login page offers the "Explore the demo" shortcut, but `POST /ui/session`
refuses every password login with 403. The demo account signs in with a
password, so the shortcut can never work. The configuration is contradictory
and starts without complaint (issue #2401).

## What Changes

- Configuration validation rejects `[demo].enabled = true` combined with
  `[auth.oidc].disable_password_login = true`, so startup fails with a message
  naming both settings.
- `docs/operations/oidc-sso.md`, `docs/operations/demo-mode.md` and
  `signaldb.dist.toml` describe the conflict.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `oidc-login`: the list of invalid configurations that fail startup gains
  the demo-mode conflict.

## Impact

- `common` crate: `Configuration::validate` in `src/common/src/config/mod.rs`.
- A deployment that sets both options no longer starts. It never had a
  working demo login, and the error names both settings to fix.
- Not breaking: no OTLP, query API, Flight, or storage-layout change.

## Why

`[auth.oidc].allowed_email_domains` gates only just-in-time creation. An
existing user whose email domain is outside the list can still link an OIDC
identity through a verified email and sign in. That is documented and
intentional, but some operators want the allowlist to be a hard boundary for
every SSO account, not only for new ones (#2373).

## What Changes

- New opt-in setting `[auth.oidc].allowlist_applies_to_linking` (default
  `false`). When `true`, linking an existing user by verified email also
  requires the email domain to be in `allowed_email_domains`; otherwise the
  callback refuses the login exactly like a disallowed JIT creation (generic
  `sso_failed`, no session, no link).
- Users already keyed on `(issuer, subject)` are not affected: the exact
  match runs before the link branch.
- Setting it to `true` without `allowed_email_domains` is a startup error, as
  the setting would otherwise do nothing.
- Docs and `signaldb.dist.toml` describe the setting.

## Capabilities

### Modified Capabilities

- `oidc-login`: adds the opt-in allowlist check on the verified-email link
  path.

## Impact

- `src/common/src/config/mod.rs` (`OidcConfig`), `src/router/src/endpoints/oidc.rs`
  (`resolve_identity`).
- `docs/operations/oidc-sso.md`, `signaldb.dist.toml`.

## Why

SSO login reads email, `email_verified`, the display name and the configured
group claim only from the ID token. Many providers put some of these only in
the userinfo response: groups most often, and for some providers the email
too. For those providers, mapped memberships never apply and an existing user
is never linked by verified email. The operator guide and
`signaldb.dist.toml` already describe the group claim as an "ID-token/userinfo
claim", which is not what happens today.

## What Changes

- When discovery advertises a `userinfo_endpoint` and the verified ID token
  lacks `email`, `email_verified`, or (when `[auth.oidc].group_claim` is set)
  the group claim, the callback calls the userinfo endpoint with the access
  token from the token response.
- The userinfo `sub` must equal the ID token's `sub`; a mismatch refuses the
  login. A signed (JWT) userinfo response is accepted only when its signature
  verifies; otherwise only plain JSON is accepted.
- ID-token values win. Userinfo fills only the claims the ID token lacks.
  `email_verified` from userinfo applies only to the email userinfo asserted.
- If the userinfo call fails while the group claim is configured and missing
  from the ID token, the login is refused, so a userinfo outage cannot revoke
  mapped memberships. Otherwise a failure degrades to the ID-token claims and
  logs a warning.
- Docs and `signaldb.dist.toml` describe the fallback as it now works.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `oidc-login`: adds requirements for reading missing identity claims from
  the userinfo endpoint and for handling untrusted or failed userinfo
  responses.

## Impact

- `router` crate: `src/router/src/oidc.rs` (token exchange and claim
  extraction) and the callback tests in `src/router/src/endpoints/oidc.rs`.
- No change to configuration keys, the HTTP contract, OpenAPI, or the SDKs.
- Operators whose IdP returns groups only from userinfo get mapped memberships
  without a configuration change. A userinfo outage now refuses logins for
  those deployments instead of silently revoking mapped memberships.
- Not breaking: no OTLP, query API, Flight, or storage-layout change.

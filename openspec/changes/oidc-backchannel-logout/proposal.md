## Why

A user who is logged out or disabled at the identity provider keeps their
SignalDB UI session until it expires. SignalDB cannot hear about logouts
that happen at the provider, so revoking someone there does not reach the
sessions they already hold here.

## What Changes

- Each SSO session records the provider's session ID (`sid` claim of the ID
  token, when present) and the subject (`sub`) beside the issuer it already
  records: two new nullable columns on the user sessions table (additive
  catalog migration, SQLite and PostgreSQL).
- New unauthenticated endpoint
  `POST /ui/session/oidc/{provider}/backchannel-logout` per configured
  provider (OpenID Connect Back-Channel Logout 1.0). It accepts a
  form-encoded `logout_token`, verifies it against that provider (signature
  with the provider's keys under the same algorithm policy as ID tokens,
  `iss`, `aud`, recent `iat`, `jti`, the back-channel logout `events`
  member, no `nonce`, at least one of `sid`/`sub`), and revokes the matching
  sessions: by `sid` when the token carries one, otherwise every session of
  that subject at that provider.
- Responses carry `Cache-Control: no-store`: `200` on success (also when no
  session matches), `400` with an error JSON body for an invalid token.
- A replayed `jti` is refused by a bounded in-memory cache per provider
  in each router process.
- No new setting: the endpoint does nothing until an operator registers its
  URL at the provider. The operator guide names the URL to register.

Not breaking: existing sessions, routes and settings are unchanged.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `oidc-login`: adds provider-initiated back-channel logout.

## Impact

- Crates: `common` (catalog migration, session record, revoke-by-sid/sub),
  `router` (logout-token verification, new endpoint, ID-token `sid`
  capture), `signaldb-sdk` (regenerated).
- Contract: `api/signaldb-api.json` gains the endpoint; the TypeScript client
  is regenerated. The UI and CLI do not call it: the identity provider is
  the only client, so both surfaces are scoped out.
- Docs: `docs/operations/oidc-sso.md` (URL to register, behaviour, replay
  cache limits).

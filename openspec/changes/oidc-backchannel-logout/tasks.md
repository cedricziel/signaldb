## 1. Catalog

- [ ] 1.1 Failing tests (`cargo test -p common`): `Catalog::init()` adds nullable `oidc_sid` and `oidc_subject` columns to a populated `user_sessions` table; a session round-trips both; revoking by issuer + `sid` and by issuer + subject touches only the matching unrevoked sessions and reports how many it revoked
- [ ] 1.2 Add the columns and indexes (SQLite and PostgreSQL), the session record fields, the `create_user_session` parameters, and the revoke-by-sid/sub queries

## 2. Router

- [ ] 2.1 Failing test (`cargo test -p router`): the OIDC callback stores the ID token's `sid` (when present) and subject on the session
- [ ] 2.2 Read `sid` from the verified ID token and pass `sid` and subject to `create_user_session`
- [ ] 2.3 Failing tests (`cargo test -p router`, wiremock JWKS, `jsonwebtoken`-signed tokens): valid `sid`-only and `sub`-only tokens revoke the right sessions; unknown `sid` answers `200`; bad signature, HS256, wrong `iss`, wrong `aud`, stale `iat`, missing `jti`, missing event, `nonce` present, neither `sid` nor `sub`, and a replayed `jti` answer `400`; a token posted to another provider's path answers `400`; unknown provider answers `404`; every response carries `Cache-Control: no-store`
- [ ] 2.4 Implement logout-token verification on the discovered provider (cached JWKS, ID-token algorithm policy, one refetch on unknown `kid`), the bounded `jti` replay cache, and the endpoint

## 3. Contract and clients

- [ ] 3.1 Add the utoipa annotation, regenerate `api/signaldb-api.json`, the Rust SDK and the TypeScript client (`cargo xtask generate`)
- [ ] 3.2 UI and CLI: no change; the identity provider is the only client (scoped out)

## 4. Docs

- [ ] 4.1 Document the URL to register per provider, the matching rules, the replay cache and the pre-migration sessions caveat in `docs/operations/oidc-sso.md`

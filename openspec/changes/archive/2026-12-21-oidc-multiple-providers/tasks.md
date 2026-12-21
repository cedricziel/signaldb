## 1. Configuration (`common`)

- [x] 1.1 Failing tests (`cargo test -p common config`): the list form parses; the single block resolves to one provider with id `default`; mixing both, a malformed id, a duplicate id, a duplicate issuer, and `disable_password_login` with no provider each fail with a message naming the setting
- [x] 1.2 Add `OidcProviderConfig` with `id`, flatten it into `OidcConfig`, add `providers`, resolution and validation

## 2. Router runtime and routes (`router`)

- [x] 2.1 Failing tests (`cargo test -p router`): two providers each start and complete a login on their own paths; an unreachable provider answers 503 while the other works; a pending cookie from one provider is refused on the other's callback; the unprefixed paths still serve `default`
- [x] 2.2 Add `OidcRegistry` (one runtime per provider, lookup by id and issuer), per-provider routes, and the provider id in the pending cookie

## 3. Sessions and logout (`common`, `router`)

- [x] 3.1 Failing tests: the catalog adds and round-trips `user_sessions.oidc_issuer`; logout of a session from provider B uses B's end-session endpoint; a session without an issuer falls back to `default`
- [x] 3.2 Add the column, record the issuer in the callback, look the provider up by issuer on logout

## 4. Contract and clients

- [x] 4.1 Failing test: the probe lists available providers with `id`, `name`, `start_url`, and `oidc` equals the first entry
- [x] 4.2 Add `oidc_providers`, deprecate `oidc`, regenerate `api/signaldb-api.json`, the Rust SDK and the TypeScript client (`cargo xtask generate`)
- [x] 4.3 CLI: no change; the CLI does not use SSO (scoped out)

## 5. UI

- [x] 5.1 Failing vitest coverage: one SSO button per listed provider, each linking to its `start_url` with the redirect target
- [x] 5.2 Render the buttons from `oidc_providers`

## 6. Docs

- [x] 6.1 Document the list form, ids, paths, the `default` alias, and validation rules in `docs/operations/oidc-sso.md` and `signaldb.dist.toml`

## 1. Catalog

- [x] 1.1 Failing test: `Catalog::init()` adds a nullable `auth_method` column to a populated `user_sessions` table, and a session round-trips its method (`cargo test -p common`)
- [x] 1.2 Add the column (SQLite and PostgreSQL), `SessionAuthMethod`, and the session record field; set the method on password login and the OIDC callback

## 2. Router

- [ ] 2.1 Failing handler tests (`cargo test -p router`): SSO session + setting + endpoint gives `200` with a correct URL; password session, setting off, and missing endpoint give `204`; every case revokes the session and clears the cookie
- [ ] 2.2 Add `logout_at_provider` and `post_logout_redirect_url` to `OidcConfig` with validation
- [ ] 2.3 Read `end_session_endpoint` at discovery, warn once when the setting is on and it is missing, and build the end-session URL in `DELETE /ui/session`

## 3. Contract and clients

- [ ] 3.1 Update the utoipa annotations, regenerate `api/signaldb-api.json`, the Rust SDK and the TypeScript client (`cargo xtask generate`)
- [ ] 3.2 CLI: no change; the CLI does not sign UI sessions out (scoped out)

## 4. UI

- [ ] 4.1 Failing vitest coverage for `deleteSession` returning the URL and for `UserMenu`/`LoginRoute` navigating to it
- [ ] 4.2 Return the optional URL from `deleteSession` and navigate with `window.location.assign`

## 5. Docs

- [ ] 5.1 Document the settings and the provider-side registration step (Authentik, Keycloak) in `docs/operations/oidc-sso.md`, `signaldb.dist.toml` and `docs/users/authentication.md`

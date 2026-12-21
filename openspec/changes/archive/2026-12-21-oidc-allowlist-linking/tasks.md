## 1. Config (common)

- [x] 1.1 Add `allowlist_applies_to_linking` to `OidcConfig` (parse, `Debug`,
      validation error without `allowed_email_domains`) with tests
      (`cargo test -p common config`)

## 2. Router

- [x] 2.1 Add failing callback tests in `src/router/src/endpoints/oidc.rs`:
      link refused, link allowed, default off, existing link unaffected
- [x] 2.2 Apply the domain check on the link branch of `resolve_identity`

## 3. Docs

- [x] 3.1 Describe the setting in `docs/operations/oidc-sso.md` and
      `signaldb.dist.toml`

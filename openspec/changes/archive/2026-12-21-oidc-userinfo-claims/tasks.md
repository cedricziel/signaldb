## 1. Tests (router)

- [x] 1.1 Add failing callback tests in `src/router/src/endpoints/oidc.rs`:
      groups only in userinfo, verified email only in userinfo, `sub`
      mismatch, userinfo outage with a group claim configured, userinfo
      outage without a group need, and no call for a complete ID token
      (`cargo test -p router userinfo`)
- [x] 1.2 Add a unit test in `src/router/src/oidc.rs` for the merge rule
      (ID-token values win; `email_verified` stays paired with its email)

## 2. Implementation (router)

- [x] 2.1 Track which claims the ID token asserted, call userinfo through
      `TracedHttpClient` with the subject bound, merge, and apply the failure
      rules in `DiscoveredProvider::exchange_and_verify`

## 3. Docs

- [x] 3.1 Describe the userinfo fallback in `docs/operations/oidc-sso.md`,
      `docs/users/authentication.md` and `signaldb.dist.toml`

Surface parity: no new UI, CLI or HTTP API surface. The change is internal to
the SSO callback, so those surfaces are scoped out.

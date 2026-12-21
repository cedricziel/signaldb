## 1. Tests (router)

- [x] 1.1 Add failing callback tests in `src/router/src/endpoints/oidc.rs`:
      group claim absent without userinfo, userinfo omitting the claim, and
      a malformed claim each keep the mapped and local memberships and issue
      a session; the existing empty-claim test still revokes only the mapped
      row (`cargo test -p router oidc`)

## 2. Implementation (router)

- [x] 2.1 Treat a malformed group claim as absent in `extract_groups`, carry
      `Option<Vec<String>>` through `VerifiedIdentity`, and skip the
      membership sync with a warning when it is `None`

## 3. Docs

- [x] 3.1 Describe the absent-claim rule in `docs/operations/oidc-sso.md`
      and the `group_claim` comment in `signaldb.dist.toml`

Surface parity: no new UI, CLI or HTTP API surface. The change is internal to
the SSO callback, so those surfaces are scoped out.

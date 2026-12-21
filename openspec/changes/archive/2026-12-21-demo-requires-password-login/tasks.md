## 1. Tests (common)

- [x] 1.1 Add failing config tests: demo plus `disable_password_login` is
      rejected naming both settings; each setting alone still validates
      (`cargo test -p common password_login`)

## 2. Implementation (common)

- [x] 2.1 Reject the combination in `Configuration::validate`, where both
      sections are visible

## 3. Docs

- [x] 3.1 Note the conflict in `docs/operations/oidc-sso.md`,
      `docs/operations/demo-mode.md` and `signaldb.dist.toml`

Surface parity: no new UI, CLI or HTTP API surface; the change is a startup
validation rule.

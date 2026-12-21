## 1. Configuration (common)

- [x] 1.1 Failing tests in `common`: `prompt`, `max_age_secs` and `acr_values` parse from TOML and from `SIGNALDB__AUTH__OIDC__*`; `prompt = ["none"]` and an unknown prompt value fail with an error naming `prompt`
- [x] 1.2 Add the fields to `OidcConfig`, its `Debug` impl and `validate`; confirm 1.1 passes

## 2. Authorization request and ID-token checks (router)

- [x] 2.1 Failing tests in `router`: each parameter appears on the authorization URL only when configured
- [x] 2.2 Failing tests in `router`: with `max_age_secs` set, a stale or missing `auth_time` is rejected and a recent one passes; with `acr_values` set, a missing or unlisted `acr` is rejected and a listed one passes
- [x] 2.3 Failing test in `router`: `prompt = ["none"]` fails `Configuration::load_from_path` naming `prompt`
- [x] 2.4 Send the parameters from `begin_authorization` and enforce `auth_time` and `acr` through `IdTokenVerifier`'s verifier hooks; confirm 2.1 to 2.3 pass

## 3. Docs

- [x] 3.1 Document the settings in `signaldb.dist.toml` and `docs/operations/oidc-sso.md`, with an example that requires MFA through `acr_values`

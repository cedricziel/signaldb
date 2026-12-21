## MODIFIED Requirements

### Requirement: Single-provider OIDC configuration with discovery

The system SHALL support one OIDC provider per instance, configured under
`[auth.oidc]` with at least `issuer_url`, `client_id`, and `client_secret`.
Provider endpoints SHALL be resolved through OIDC discovery
(`.well-known/openid-configuration`) — never configured endpoint-by-endpoint.
An invalid `[auth.oidc]` section (malformed `issuer_url`, missing
`client_id`/`client_secret`, `disable_password_login` without a provider,
`disable_password_login` together with `[demo].enabled`, unparseable mapping
rules) SHALL fail startup with a message naming the
problem. A discovery document that cannot be fetched or fails validation at
startup SHALL NOT stop the instance: the instance SHALL start with SSO
unavailable, log an error naming the issuer, retry discovery in the
background with backoff, and offer SSO as soon as discovery succeeds — so
password login, API keys, and the bootstrap path stay reachable across an
IdP outage or restart. When the section is absent, no OIDC surface is
exposed and nothing else changes.

#### Scenario: Discovery resolves the provider

- **WHEN** the instance starts with a valid `[auth.oidc]` issuer
- **THEN** the authorization, token, and JWKS endpoints are taken from the
  issuer's discovery document and SSO login is offered

#### Scenario: Invalid configuration fails hard

- **WHEN** the instance starts with `[auth.oidc]` present but invalid — for
  example `disable_password_login = true` with no `issuer_url`
- **THEN** startup fails with an error naming the offending setting

#### Scenario: Demo mode conflicts with disabled password login

- **WHEN** the instance starts with `[demo].enabled = true` and
  `[auth.oidc].disable_password_login = true`
- **THEN** startup fails with an error naming both settings, because the demo
  account signs in with a password that the second setting refuses

#### Scenario: Unreachable issuer degrades instead of stopping

- **WHEN** the instance starts with a valid `[auth.oidc]` and the issuer's
  discovery document cannot be fetched or fails validation
- **THEN** the instance starts, the login-configuration probe reports no SSO,
  the SSO start endpoint answers 503 naming the issuer, an error naming the
  issuer is logged, and password login, API keys, and `admin_api_key` work
  as before

#### Scenario: Discovery recovers without a restart

- **WHEN** an instance started with an unreachable issuer and the issuer
  later becomes reachable
- **THEN** a subsequent background retry succeeds and SSO is offered without
  restarting the instance

#### Scenario: Absent config exposes nothing

- **WHEN** the instance starts without `[auth.oidc]`
- **THEN** the OIDC endpoints return 404 and the login page shows no SSO
  option

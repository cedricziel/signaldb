## RENAMED Requirements

- FROM: `### Requirement: Single-provider OIDC configuration with discovery`
- TO: `### Requirement: OIDC provider configuration with discovery`

## MODIFIED Requirements

### Requirement: OIDC provider configuration with discovery

The system SHALL support one or more OIDC providers per instance. Providers
SHALL be configured either as a list of `[[auth.oidc.providers]]` entries,
each with a unique `id`, or as the single `[auth.oidc]` block, which SHALL
be read as one provider whose id is `default`. Every provider SHALL have at
least `issuer_url`, `client_id`, and `client_secret`. Provider endpoints
SHALL be resolved through OIDC discovery (`.well-known/openid-configuration`)
— never configured endpoint-by-endpoint. An invalid OIDC configuration
(malformed `issuer_url`, missing `client_id`/`client_secret`,
`disable_password_login` without a provider, `disable_password_login`
together with `[demo].enabled`, unparseable mapping rules, or
any of the list-form errors the "Several providers side by side"
requirement names) SHALL fail startup with a message naming the problem.
Each provider SHALL be discovered independently: a discovery document that
cannot be fetched or fails validation at startup SHALL NOT stop the
instance: the instance SHALL start with that provider unavailable, log an
error naming its issuer, retry its discovery in the background with
backoff, and offer it as soon as discovery succeeds — so password login,
API keys, the bootstrap path, and every other provider stay reachable
across an IdP outage or restart. When no OIDC configuration is present, no
OIDC surface is exposed and nothing else changes.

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

#### Scenario: One unreachable provider leaves the others offered

- **WHEN** two providers are configured and only one issuer's discovery
  succeeds
- **THEN** the probe lists only the reachable provider, its SSO login works,
  and the other provider's start endpoint answers 503 naming its issuer

#### Scenario: Discovery recovers without a restart

- **WHEN** an instance started with an unreachable issuer and the issuer
  later becomes reachable
- **THEN** a subsequent background retry succeeds and SSO is offered without
  restarting the instance

#### Scenario: Absent config exposes nothing

- **WHEN** the instance starts without `[auth.oidc]`
- **THEN** the OIDC endpoints return 404 and the login page shows no SSO
  option

### Requirement: The SSO surface is part of the published contract

The login-configuration probe (which authentication methods this instance
offers, and which SSO providers), the SSO start endpoints, and the callback
endpoints SHALL be declared in the published OpenAPI document, and all of
them SHALL be explicitly unauthenticated (empty security requirement). The
probe response SHALL have one schema in every state: `password_enabled`
(boolean, always present), `oidc_providers` (array, always present) listing
each provider whose discovery has succeeded as `{id, name, start_url}` in
configuration order, and `oidc` (nullable object, deprecated) equal to the
first entry of `oidc_providers`, or `null` when that list is empty. Generated
clients SHALL be regenerated from the published schema before the UI
consumes it. The UI SHALL derive the login page's offering from the probe
via the generated client — it SHALL NOT infer SSO availability by probing
endpoints or from hardcoded configuration — and SHALL render one SSO entry
per element of `oidc_providers`, linking to its `start_url`.

#### Scenario: Login page follows the probe

- **WHEN** the UI loads on an instance with OIDC configured and password
  login disabled
- **THEN** the login page shows only the SSO entries, sourced from the
  login-configuration probe through the generated client

#### Scenario: One button per provider

- **WHEN** the probe lists two providers
- **THEN** the login page shows one SSO entry for each, labelled with its
  `name` and starting the flow at its `start_url` with the return target

#### Scenario: Consent screen follows the probe

- **WHEN** the MCP OAuth consent screen needs a login
- **THEN** it renders the same login options the probe produces for the
  login page

#### Scenario: Probe without OIDC

- **WHEN** the probe is requested on an instance without `[auth.oidc]`
- **THEN** the response carries `"password_enabled": true`,
  `"oidc_providers": []` and `"oidc": null`, and validates against the
  published schema

#### Scenario: Deprecated field keeps older clients working

- **WHEN** the probe lists at least one provider
- **THEN** `oidc` equals the first entry of `oidc_providers`

#### Scenario: Contract documents the endpoints

- **WHEN** the OpenAPI document is inspected
- **THEN** the login-configuration probe, SSO start, and callback endpoints
  appear with their schemas, each with an empty security requirement

### Requirement: Sign-out ends the provider session when configured

An operator MAY enable RP-initiated logout (OpenID Connect RP-Initiated
Logout 1.0) per provider with `logout_at_provider`, default off. Each UI
session SHALL record whether password login or SSO created it and, for SSO,
the issuer of the provider that created it. Signing out an SSO session while
that provider's setting is on and it advertises an `end_session_endpoint`
SHALL return that provider's end-session URL, which the UI SHALL follow. An
SSO session that records no issuer (created before issuers were recorded)
SHALL be treated as coming from provider `default`. Sign-out SHALL always
revoke the session and clear its cookie.

#### Scenario: SSO session signs out at the provider

- **WHEN** the setting is on, the provider advertises an end-session
  endpoint, and a user whose session came from SSO signs out
- **THEN** the session is revoked, the cookie is cleared, the response is
  `200` with an `end_session_url` carrying `client_id` and the encoded
  `post_logout_redirect_uri`, and the UI navigates to it

#### Scenario: Sign-out goes to the provider that signed the user in

- **WHEN** two providers enable the setting and a user whose session came
  from the second provider signs out
- **THEN** the `end_session_url` points at the second provider's
  end-session endpoint and carries its `client_id`

#### Scenario: Password session signs out locally

- **WHEN** the setting is on and a user whose session came from password
  login signs out
- **THEN** the session is revoked, the cookie is cleared, and the response
  is `204` with no body

#### Scenario: Setting off

- **WHEN** the setting is off and a user whose session came from SSO signs
  out
- **THEN** the response is `204` and the provider session is untouched

#### Scenario: Provider without an end-session endpoint

- **WHEN** the setting is on but the provider's discovery document has no
  `end_session_endpoint`
- **THEN** the router logs a warning once, and sign-out answers `204`

#### Scenario: Post-logout redirect URI

- **WHEN** the provider's `post_logout_redirect_url` is unset
- **THEN** the `post_logout_redirect_uri` is the login page under
  `[public].api_url`, never derived from request headers

## ADDED Requirements

### Requirement: Several providers side by side

`[[auth.oidc.providers]]` entries SHALL each carry an `id` matching
`^[a-z0-9]([a-z0-9-]{0,30}[a-z0-9])?$` and an `issuer_url`, both unique
across the list (issuers compared ignoring a trailing slash). Startup SHALL
fail, naming the setting, on a missing, malformed or duplicate `id`, a
repeated issuer, or the list combined with per-provider settings in the
`[auth.oidc]` block itself. `disable_password_login` SHALL stay at
`[auth.oidc]` level for the whole instance; every other setting this
capability names under `[auth.oidc]` SHALL apply to its own provider only.

#### Scenario: Invalid provider list fails startup

- **WHEN** the list holds two entries with the same `id`, an `id` such as
  `Corp_SSO`, or two entries with the same `issuer_url`, or the list is set
  together with `[auth.oidc].issuer_url`
- **THEN** startup fails with an error naming the offending setting

#### Scenario: Settings stay with their provider

- **WHEN** provider `corp` sets `allowed_email_domains = ["corp.example"]`
  and provider `partner` sets none
- **THEN** a first login of `bob@partner.example` through `corp` is refused
  without creating a user, and the same address through `partner` is
  provisioned

### Requirement: Each provider has its own SSO paths

Each provider SHALL be started at `/ui/session/oidc/{id}/start` and SHALL
receive its callback at `/ui/session/oidc/{id}/callback`; an unknown id
SHALL answer 404. Without `redirect_url`, the callback URL SHALL be derived
from `[public].api_url` and the provider's callback path, except that
provider `default` keeps `/ui/session/oidc/callback`. The paths
`/ui/session/oidc/start` and `/ui/session/oidc/callback` SHALL serve
provider `default`, and answer 404 when no provider has that id.

#### Scenario: Single block keeps its paths

- **WHEN** an instance configured with the single `[auth.oidc]` block is
  upgraded
- **THEN** `/ui/session/oidc/start` and `/ui/session/oidc/callback` work as
  before and the callback URL sent to the IdP is unchanged

#### Scenario: Each provider logs in on its own paths

- **WHEN** providers `corp` and `partner` are configured and a user starts
  at `/ui/session/oidc/partner/start`
- **THEN** they are sent to the partner IdP with the callback
  `/ui/session/oidc/partner/callback`, and completing the flow there issues
  a session for the identity keyed on the partner issuer

#### Scenario: Unknown provider id

- **WHEN** a client requests `/ui/session/oidc/unknown/start`
- **THEN** the response is 404

### Requirement: A pending login is bound to its provider

The pending login attempt SHALL record the provider that started it. A
callback on another provider's path SHALL refuse it with the generic
failure, without exchanging the code.

#### Scenario: Pending login cannot cross providers

- **WHEN** a login started at provider `corp` returns to
  `/ui/session/oidc/partner/callback`
- **THEN** no code is exchanged, no session is created, and the user lands
  on the login page with the generic failure

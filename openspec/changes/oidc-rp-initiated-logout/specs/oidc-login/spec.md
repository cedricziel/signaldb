## ADDED Requirements

### Requirement: Sign-out ends the provider session when configured

An operator MAY enable RP-initiated logout (OpenID Connect RP-Initiated
Logout 1.0) with `[auth.oidc].logout_at_provider`, default off. Each UI
session SHALL record whether password login or SSO created it. Signing out
an SSO session while the setting is on and the provider advertises an
`end_session_endpoint` SHALL return the provider's end-session URL, which
the UI SHALL follow. Sign-out SHALL always revoke the session and clear its
cookie.

#### Scenario: SSO session signs out at the provider

- **WHEN** the setting is on, the provider advertises an end-session
  endpoint, and a user whose session came from SSO signs out
- **THEN** the session is revoked, the cookie is cleared, the response is
  `200` with an `end_session_url` carrying `client_id` and the encoded
  `post_logout_redirect_uri`, and the UI navigates to it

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

- **WHEN** `[auth.oidc].post_logout_redirect_url` is unset
- **THEN** the `post_logout_redirect_uri` is the login page under
  `[public].api_url`, never derived from request headers

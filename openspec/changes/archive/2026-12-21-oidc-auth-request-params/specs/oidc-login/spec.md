## ADDED Requirements

### Requirement: Operators can force an interactive prompt

`[auth.oidc]` SHALL accept an optional `prompt` list drawn from `login`,
`consent` and `select_account`, sent space-separated as the `prompt`
parameter of the authorization request. A `none` or unknown value SHALL fail
startup with an error naming `prompt`, because the SSO button always starts
an interactive login. When `prompt` is unset, no `prompt` parameter SHALL be
sent.

#### Scenario: Configured prompt appears on the authorization URL

- **WHEN** `[auth.oidc]` sets `prompt = ["login", "consent"]`
- **THEN** the authorization URL carries `prompt=login consent`

#### Scenario: Unset prompt is not sent

- **WHEN** `[auth.oidc]` does not set `prompt`
- **THEN** the authorization URL carries no `prompt` parameter

#### Scenario: Non-interactive or unknown prompt fails startup

- **WHEN** the instance starts with `prompt = ["none"]` or an unknown prompt
  value
- **THEN** startup fails with an error naming `prompt`

### Requirement: Operators can require a recent authentication

`[auth.oidc]` SHALL accept an optional `max_age_secs`, sent as the `max_age`
parameter of the authorization request. When it is set, the ID token SHALL
carry an `auth_time` claim no older than `max_age_secs` plus a 30-second
clock-skew allowance; a token with a missing or older `auth_time` SHALL fail
validation like any other ID-token check. When it is unset, no `max_age`
parameter SHALL be sent and `auth_time` SHALL NOT be checked.

#### Scenario: Configured max_age appears on the authorization URL

- **WHEN** `[auth.oidc]` sets `max_age_secs = 300`
- **THEN** the authorization URL carries `max_age=300`

#### Scenario: Stale or missing auth_time is rejected

- **WHEN** `max_age_secs` is set and the ID token's `auth_time` is older than
  `max_age_secs` plus the skew allowance, or the token has no `auth_time`
- **THEN** no session is created and the user returns to the login page with
  the generic failure message

#### Scenario: Recent auth_time is accepted

- **WHEN** `max_age_secs` is set and the ID token's `auth_time` is within
  `max_age_secs`
- **THEN** the login completes and a session is issued

#### Scenario: Unset max_age is neither sent nor checked

- **WHEN** `[auth.oidc]` does not set `max_age_secs`
- **THEN** the authorization URL carries no `max_age` parameter and an ID
  token without `auth_time` is accepted

### Requirement: Operators can require an authentication context class

`[auth.oidc]` SHALL accept an optional `acr_values` list, sent
space-separated as the `acr_values` parameter of the authorization request.
Because the provider treats that parameter only as a hint, when it is set the
ID token's `acr` claim SHALL equal one of the listed values; a token with a
missing or unlisted `acr` SHALL fail validation like any other ID-token
check. When it is unset, no `acr_values` parameter SHALL be sent and `acr`
SHALL NOT be checked.

#### Scenario: Configured acr_values appear on the authorization URL

- **WHEN** `[auth.oidc]` sets `acr_values = ["mfa", "phr"]`
- **THEN** the authorization URL carries `acr_values=mfa phr`

#### Scenario: Unlisted acr is rejected

- **WHEN** `acr_values` is set and the ID token's `acr` is missing or not
  one of the listed values
- **THEN** no session is created and the user returns to the login page with
  the generic failure message

#### Scenario: Listed acr is accepted

- **WHEN** `acr_values` is set and the ID token's `acr` is one of the listed
  values
- **THEN** the login completes and a session is issued

#### Scenario: Unset acr_values is neither sent nor checked

- **WHEN** `[auth.oidc]` does not set `acr_values`
- **THEN** the authorization URL carries no `acr_values` parameter and an ID
  token without `acr` is accepted

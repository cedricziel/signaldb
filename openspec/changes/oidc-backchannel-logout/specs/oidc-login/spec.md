## ADDED Requirements

### Requirement: The provider can end sessions over the back channel

Each configured provider SHALL have an unauthenticated
`POST /ui/session/oidc/{provider}/backchannel-logout` endpoint (OpenID
Connect Back-Channel Logout 1.0) that accepts a form-encoded `logout_token`.
A valid token SHALL revoke that provider's sessions with its `sid` (and its
subject, when also sent), or, without `sid`, every session of its subject at
that provider. Every response SHALL carry `Cache-Control: no-store`.

#### Scenario: Logout by provider session ID

- **WHEN** the provider posts a valid logout token with the `sid` of an SSO
  session it created
- **THEN** that session is revoked, the user's other sessions stay valid,
  and the response is `200`

#### Scenario: Logout by subject

- **WHEN** the provider posts a valid logout token with `sub` and no `sid`
- **THEN** every session of that subject created through that provider is
  revoked and the response is `200`

#### Scenario: No matching session

- **WHEN** a valid logout token names a `sid` or subject with no session
- **THEN** the response is `200` and nothing changes

#### Scenario: Unknown provider

- **WHEN** the path names no configured provider, or OIDC is not configured
- **THEN** the response is `404`

### Requirement: SSO sessions record the provider session

Each session created through SSO SHALL record the subject and, when the ID
token carries one, the provider session ID (`sid`), beside the issuer.

#### Scenario: Callback stores sid and subject

- **WHEN** a user signs in through a provider whose ID token carries `sid`
- **THEN** the new session records that `sid`, the subject and the issuer

#### Scenario: ID token without sid

- **WHEN** the ID token carries no `sid`
- **THEN** the session records the subject and the issuer, and no `sid`

### Requirement: Logout tokens are verified before anything is revoked

The router SHALL accept a logout token only if it is signed with the
addressed provider's keys under the algorithm policy for ID tokens (never
`none` or HS*), its `iss` is that provider's issuer, its `aud` contains that
provider's client ID, its `iat` is recent, it carries a `jti` not seen
before, its `events` claim contains
`http://schemas.openid.net/event/backchannel-logout`, it carries no `nonce`,
and it carries `sid`, `sub`, or both.

#### Scenario: Invalid logout token

- **WHEN** the logout token is missing, has a bad signature, is signed with
  `none` or an HS* algorithm, names another issuer or audience, has a stale
  `iat`, lacks `jti`, lacks the back-channel logout event, carries a
  `nonce`, or carries neither `sid` nor `sub`
- **THEN** the response is `400` with an error JSON body, no session is
  revoked, and the body does not reveal which check failed

#### Scenario: Replayed logout token

- **WHEN** a logout token whose `jti` the router already accepted is posted
  again within the acceptance window
- **THEN** the response is `400`

#### Scenario: Token from another provider

- **WHEN** a token signed by one provider is posted to another provider's
  back-channel logout path
- **THEN** the response is `400` and no session is revoked

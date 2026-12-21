## ADDED Requirements

### Requirement: Missing identity claims are read from userinfo

When discovery advertises a `userinfo_endpoint` and the verified ID token
lacks `email`, `email_verified`, or the configured `[auth.oidc].group_claim`,
the system SHALL request userinfo with the access token from the token
response. ID-token claims SHALL take precedence; userinfo SHALL only fill
claims the ID token lacks, and its `email_verified` SHALL apply only to the
email it asserts. When the ID token carries all of those claims, the system
SHALL NOT call userinfo.

#### Scenario: Groups only in userinfo grant the mapped membership

- **WHEN** a mapping rule assigns group `observability-admins` to tenant
  `acme`, and the provider returns that group from userinfo but not in the ID
  token
- **THEN** after login the user holds the mapped membership in `acme`

#### Scenario: Verified email only in userinfo links the existing user

- **WHEN** the ID token carries no email, userinfo asserts a verified email
  equal to an existing user's email, and no user carries the OIDC subject yet
- **THEN** the OIDC identity is linked to the existing user

#### Scenario: ID-token claims win

- **WHEN** the ID token and userinfo both assert an email or a group claim
  with different values
- **THEN** the identity uses the ID token's values

#### Scenario: Complete ID token skips userinfo

- **WHEN** the ID token carries `email`, `email_verified` and the configured
  group claim
- **THEN** the userinfo endpoint is not called

### Requirement: Untrusted or failed userinfo responses

A userinfo response SHALL be accepted only when its `sub` equals the ID
token's `sub` and, when it is a signed JWT, only when its signature verifies;
otherwise the login SHALL be refused with the generic failure. If the userinfo
request fails while the group claim is configured and absent from the ID
token, the login SHALL be refused and memberships SHALL NOT change. Any other
userinfo failure SHALL fall back to the ID token's claims.

#### Scenario: Userinfo for a different subject is refused

- **WHEN** the userinfo response names a `sub` other than the ID token's
- **THEN** login is refused with the generic failure and no identity is
  linked or created

#### Scenario: Userinfo outage does not revoke mapped memberships

- **WHEN** the group claim is configured and absent from the ID token, and
  the userinfo request fails
- **THEN** login is refused with the generic failure and the user's mapped
  memberships are unchanged

#### Scenario: Userinfo outage without a group need falls back

- **WHEN** no group claim is needed and the userinfo request fails
- **THEN** login continues with the ID token's claims

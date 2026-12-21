## ADDED Requirements

### Requirement: An absent group claim leaves mapped memberships unchanged

When group mapping is configured and the group claim is absent from both the
ID token and userinfo, or userinfo is not available, the system SHALL let the
login proceed without granting or revoking any mapping-granted membership,
and SHALL log a warning naming the issuer and the claim. A claim whose value
is neither a string nor an array of strings SHALL count as absent. A claim
that is present but empty, or carries no mapped group, SHALL revoke
mapping-granted memberships as a lost group does.

#### Scenario: Absent group claim leaves memberships unchanged

- **WHEN** a user holds a mapped membership in `globex` and a locally granted
  membership in `acme`, and signs in with neither the ID token nor userinfo
  carrying the configured group claim
- **THEN** the login succeeds, both memberships are unchanged, and a warning
  names the issuer and the claim

#### Scenario: Malformed group claim counts as absent

- **WHEN** the configured group claim is a JSON object or number rather than
  a string or an array of strings
- **THEN** no mapped membership is granted or revoked and a warning is
  logged

#### Scenario: Empty group claim revokes mapped memberships

- **WHEN** a user holds a mapped membership in `globex` and a locally granted
  membership in `acme`, and the token carries the group claim as an empty
  array
- **THEN** the mapped membership in `globex` is removed and the local
  membership in `acme` is untouched

## ADDED Requirements

### Requirement: Allowlist can also gate verified-email linking

When `[auth.oidc].allowlist_applies_to_linking` is `true`, linking an
existing user by verified email SHALL also require the email's domain to be
in `allowed_email_domains`; an identity outside the list SHALL be refused
like a disallowed just-in-time creation. The setting SHALL default to
`false`, SHALL NOT affect users already carrying the `(issuer, subject)`, and
SHALL require `allowed_email_domains`.

#### Scenario: Linking outside the allowlist is refused when opted in

- **WHEN** `allowlist_applies_to_linking = true`, the allowlist names
  `allowed.example`, and an SSO login's verified email equals an existing
  user's `carol@outside.example`
- **THEN** login is refused with the generic SSO failure, no session is
  issued, and the user carries no OIDC identity afterwards

#### Scenario: Linking inside the allowlist proceeds when opted in

- **WHEN** `allowlist_applies_to_linking = true`, the allowlist names
  `example.com`, and an SSO login's verified email equals an existing user's
  `bob@example.com`
- **THEN** the OIDC identity is linked to that user and a session is issued

#### Scenario: Default leaves linking ungated

- **WHEN** `allowlist_applies_to_linking` is unset and an SSO login's
  verified email equals an existing user whose domain is outside the
  allowlist
- **THEN** the OIDC identity is linked and a session is issued

#### Scenario: Existing links are unaffected

- **WHEN** `allowlist_applies_to_linking = true` and a user already carrying
  the `(issuer, subject)` signs in with an email outside the allowlist
- **THEN** login succeeds as before

#### Scenario: Opting in without an allowlist fails startup

- **WHEN** `allowlist_applies_to_linking = true` and `allowed_email_domains`
  is unset
- **THEN** startup fails with an error naming `allowlist_applies_to_linking`

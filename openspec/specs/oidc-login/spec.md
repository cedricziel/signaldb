# oidc-login Specification

## Purpose
Lets humans sign in to SignalDB with their organisation's OIDC identity
provider instead of a SignalDB password: relying-party flow, token validation,
just-in-time provisioning, group-to-role mapping, and coexistence with
password login.

## Requirements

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

### Requirement: Authorization-code login flow with PKCE

Signing in via SSO SHALL use the OIDC authorization-code flow with PKCE,
`state`, and `nonce`. The callback SHALL exchange the code, validate the ID
token (signature against the provider's JWKS, issuer, audience, expiry,
nonce), and — on success — issue the same server-side session and cookie as
password login, with the same lifetime and revocation semantics. A callback
whose state does not match a pending login attempt, or whose ID token fails
any validation, SHALL be rejected without creating a session and without
revealing which check failed. Because the callback answers a browser
navigation, every refusal SHALL be a redirect to the `/login` route carrying
a short failure code and the original return target, and the login page
SHALL render the message for that code; the code for a failed validation
SHALL be one generic value so it reveals nothing about which check failed.

#### Scenario: Successful SSO login issues a standard session

- **WHEN** a user completes the provider's login and consent and returns to
  the callback with a valid code
- **THEN** they hold a `signaldb_session` cookie indistinguishable in
  behaviour from one issued by password login, and `whoami` names them

#### Scenario: Tampered callback is rejected

- **WHEN** the callback is invoked with a state that matches no pending
  attempt, or with a code yielding an ID token whose nonce or signature does
  not verify
- **THEN** no session is created and the user is returned to the login page
  with a generic failure message, and retrying SSO from there returns to
  the original target

### Requirement: SSO login returns to where it started

The SSO start endpoint SHALL accept an optional `redirect` query parameter —
the same parameter the `/login` route accepts — carry it through the pending
login attempt, and the callback SHALL send the user there after issuing the
session. Only a same-origin path is honoured; anything else falls back to
the login route's default target (`/logs`), under the same rule the `/login`
route applies, so password and SSO logins land in the same place for the
same bad input. Any screen that demands a login can therefore hand the user
to the IdP and get them back on the same URL with its query string intact.
The MCP OAuth consent screen depends on this: SSO is a full-page navigation,
and the authorize request lives in that screen's URL.

Landing on the return target SHALL leave the user with the tenant context
password login produces: a sole membership is selected together with its
default dataset, and several memberships send the user through the tenant
selection page and on to the return target once they choose. The callback
cannot run the login panel's completion handler, so this resolution SHALL
live in the UI shell and run whenever a session exists but neither the URL
nor the remembered context names a tenant — which also covers bookmarks and
stale links. The consent screen is outside the shell and keeps its own
consent-time tenant choice.

#### Scenario: MCP OAuth consent rides the SSO session

- **WHEN** an MCP client sends the user to `/oauth/authorize`, they reach the
  consent screen without a session, and they choose SSO
- **THEN** the callback returns them to that exact consent URL, authorize
  parameters intact, holding a `signaldb_session` cookie, and the consent
  flow continues as the `mcp-oauth` capability specifies for any
  authenticated user

#### Scenario: Return target cannot leave the origin

- **WHEN** the start endpoint is called with `redirect=https://evil.example/`
  or `redirect=//evil.example/`
- **THEN** the login still proceeds and the callback lands on `/logs`, where
  the `/login` route would also have sent it

#### Scenario: SSO landing carries the tenant context

- **WHEN** a user with exactly one membership completes SSO with
  `redirect=/traces` on a browser that remembers no tenant
- **THEN** they end on `/traces` with that tenant and its default dataset in
  the URL, exactly as after a password login

#### Scenario: Several memberships choose before landing

- **WHEN** a user with several memberships completes SSO with
  `redirect=/traces` on a browser that remembers no tenant
- **THEN** they are shown the tenant selection page and, on choosing, land on
  `/traces` with the chosen tenant and dataset

### Requirement: Just-in-time provisioning with an allowlist

A first SSO login SHALL resolve the user by `(issuer, subject)`; failing
that, by verified email matching an existing user, in which case the OIDC
identity is linked to that user. When neither matches, the system SHALL
create the user just-in-time — unless `[auth.oidc]` configures an allowlist
(email domains or a claim predicate), in which case a non-matching identity
SHALL be refused without creating a user. A user created or linked via OIDC
MAY have no password; such a user SHALL NOT be able to log in with a password
until one is set through an authorised path — a password login attempt
against a user with no password SHALL be refused with the same generic
failure as a wrong password, without invoking the password verifier and
without creating a session. Disabled users SHALL be refused at SSO login
exactly as at password login.

#### Scenario: First login creates the user

- **WHEN** an identity allowed by the allowlist signs in for the first time
- **THEN** a user exists afterwards carrying the OIDC subject and the
  provider-asserted email and display name, with no password set

#### Scenario: Existing password user is linked, not duplicated

- **WHEN** an SSO login's verified email equals an existing user's email and
  no user carries that OIDC subject yet
- **THEN** the OIDC identity is attached to the existing user and both login
  methods reach the same account

#### Scenario: Allowlist refuses an outside identity

- **WHEN** the allowlist names `example.com` and the provider asserts
  `mallory@evil.test`
- **THEN** login is refused, no user row is created, and the refusal does not
  disclose whether the address was known

#### Scenario: SSO-only user cannot use the password form

- **WHEN** password login is enabled and a user whose `password_hash` is null
  submits the password form with any password
- **THEN** the response is the same generic "invalid email or password"
  failure, the verifier is not invoked, and no session is created

#### Scenario: No membership means no session

- **WHEN** an identity completes the provider flow, is provisioned or
  matched, and ends up with no tenant membership after mapping sync (and is
  not an instance admin)
- **THEN** no session is issued, the user is returned to the login page with
  a message saying an administrator must grant them a tenant — mirroring
  password login's refusal for a membership-less user — and the user row
  stays so an admin can grant one

#### Scenario: Disabled user cannot enter via SSO

- **WHEN** a user with a non-null `disabled_at` completes the provider flow
- **THEN** no session is issued

### Requirement: Group-claim mapping to memberships and roles

When `[auth.oidc]` configures a group claim and mapping rules (IdP group →
tenant + role), the system SHALL apply the mappings at every SSO login:
memberships granted by mapping are created or updated to the mapped role, and
a mapping-granted membership whose group disappears from the token SHALL be
removed at the next login. Memberships granted locally (by an admin, not by
mapping) SHALL NOT be modified or removed by mapping. Without mapping
configuration, SSO logins SHALL NOT alter memberships, and membership
management stays exactly as it is today. Mapping SHALL NOT grant or revoke
the instance-admin flag.

#### Scenario: Group grants a membership at login

- **WHEN** a mapping rule assigns group `observability-admins` to tenant
  `acme` as `admin` and a user's token carries that group
- **THEN** after login the user holds an `admin` membership in `acme`

#### Scenario: Local and mapped memberships coexist

- **WHEN** an admin has locally granted a user `viewer` in tenant `acme` and a
  mapping rule grants the same user `admin` in `acme`
- **THEN** both rows exist with their own source, the user's effective role in
  `acme` is `admin`, removing the local membership leaves the mapped one, and
  losing the group leaves the local one

#### Scenario: Session views count a tenant once

- **WHEN** a user holds a local and a mapped membership in `acme` and nothing
  else, and `whoami` or the password session endpoint lists their memberships
- **THEN** `acme` appears once with the effective role, and the login treats
  the user as having a sole membership rather than sending them to tenant
  selection

#### Scenario: Lost group revokes only what mapping granted

- **WHEN** a user's token no longer carries a group that previously granted a
  mapped membership, while an admin has separately granted them a membership
  in another tenant
- **THEN** the mapped membership is removed at login and the locally granted
  membership is untouched

#### Scenario: No mapping, no membership changes

- **WHEN** no mapping rules are configured and a user with existing
  memberships signs in via SSO
- **THEN** their memberships after login are exactly their memberships before

### Requirement: Password login coexists and can be switched off

Password login SHALL remain available alongside OIDC by default. When
`[auth.oidc]` is configured, an operator MAY disable password login via
config; while disabled, password authentication SHALL be refused for every
user and the login page SHALL offer only SSO. Disabling password login SHALL
NOT disable API-key authentication, the `admin_api_key`, or the CLI/config
bootstrap path for creating an instance admin — an IdP outage never locks
operators out of break-glass access.

#### Scenario: Both doors open by default

- **WHEN** OIDC is configured and password login is not disabled
- **THEN** the login page offers both, and each issues an equivalent session

#### Scenario: Passwords disabled

- **WHEN** the operator disables password login and a user submits the
  password form directly to the session endpoint
- **THEN** the request is refused with a message that password login is
  disabled, and no session is created

#### Scenario: Break-glass survives the IdP

- **WHEN** password login is disabled and the OIDC provider is unreachable
- **THEN** API keys and `admin_api_key` continue to authenticate, and the
  documented bootstrap path can still mint an instance-admin credential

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

---
audience: operator
type: how-to
status: living
sources:
  - src/router/src/endpoints/oauth.rs
  - src/common/src/config/mod.rs
  - src/router/src/oidc.rs
  - src/router/src/endpoints/oidc.rs
  - src/router/src/endpoints/session.rs
  - src/common/src/catalog.rs
  - signaldb.dist.toml
---

# Setting up SSO / OIDC login

SignalDB can act as an OIDC **relying party** against one or more identity
providers, so humans sign in to the Explore UI with your IdP instead of a
SignalDB password. This guide covers provider configuration, the reverse-proxy
redirect-URL caveat, running several providers side by side, the just-in-time allowlist, group-to-role mapping,
provider logout, back-channel logout, degraded-startup behaviour, and rollback.

SSO is a UI + HTTP surface only: it authenticates browser sessions (and, for
free, the MCP OAuth consent flow that rides a browser session). API keys, the
`admin_api_key`, and the CLI stay on their own credentials — see
[Break-glass always survives](#break-glass-always-survives) below.

## Prerequisites

- SignalDB's catalog migration for the OIDC columns has run (it ships with the
  binary and is additive; nothing to do beyond deploying the version that has
  this feature).
- An OAuth/OIDC client registered with your IdP, with a **confidential** client
  secret (SignalDB authenticates to the token endpoint as a confidential
  client).
- The IdP's issuer URL, from which SignalDB resolves every endpoint via
  `.well-known/openid-configuration` — you never configure the authorization,
  token, or JWKS URLs by hand.
- ID tokens signed with an algorithm the IdP lists in its discovery
  document's `id_token_signing_alg_values_supported`. SignalDB accepts any
  listed algorithm among RS256/384/512, PS256/384/512, ES256/384, and EdDSA
  (Ed25519). It never accepts `none` or the HMAC algorithms (HS256/384/512),
  and falls back to RS256 when the list holds nothing else.

## Get the redirect URL right first (reverse-proxy caveat)

The callback the IdP must redirect back to is:

```
https://<your-signaldb-host>/ui/session/oidc/callback
```

When `[auth.oidc].redirect_url` is unset, SignalDB derives that URL from
`[public].api_url` (`{api_url}/ui/session/oidc/callback`) — never from the
incoming request's headers. Request headers such as `Host` or
`X-Forwarded-Host`/`-Proto` are never trusted for this, because a client
controls them.

> **Set `[public].api_url` (and `redirect_url` if it differs) for anything
> internet-facing.** When `redirect_url` is set it wins outright and is used
> verbatim for both the authorization request and the token exchange; when
> unset, `[public].api_url` must already reflect the externally-visible
> scheme/host (e.g. behind a reverse proxy) or the derived callback URL will
> be wrong. Either way, the resulting callback must be registered as an
> allowed redirect URI in the IdP.

Register the same value as an allowed redirect/callback URI in the IdP's client
configuration.

## Configure `[auth.oidc]`

Minimal configuration:

```toml
[auth.oidc]
issuer_url = "https://idp.example.com/application/o/signaldb/"
client_id = "signaldb"
client_secret = "<client-secret>"
# Recommended for anything behind a proxy or exposed to the internet:
redirect_url = "https://signaldb.example.com/ui/session/oidc/callback"
display_name = "Example SSO"   # label on the login button; defaults to the issuer host
```

Every field can also come from the environment with the double-underscore form,
for example `SIGNALDB__AUTH__OIDC__ISSUER_URL`,
`SIGNALDB__AUTH__OIDC__CLIENT_ID`, `SIGNALDB__AUTH__OIDC__CLIENT_SECRET`,
`SIGNALDB__AUTH__OIDC__REDIRECT_URL`. Keep the secret out of the TOML file in
production and pass it via the environment. See the annotated block in
`signaldb.dist.toml` for the full field list.

SignalDB requests the `openid`, `email`, and `profile` scopes; make sure the
client is allowed to request them so the ID token carries an email and name.

### Authentik

1. Create an **OAuth2/OpenID Provider**: authorization-code flow, confidential
   client. Note the client ID and secret.
2. Set the redirect URI to
   `https://signaldb.example.com/ui/session/oidc/callback`.
3. Wrap it in an **Application** and give the users/groups that should reach
   SignalDB access to it.
4. The issuer is the provider's OIDC configuration URL without the
   `.well-known/openid-configuration` suffix, e.g.
   `https://authentik.example.com/application/o/signaldb/`.

```toml
[auth.oidc]
issuer_url = "https://authentik.example.com/application/o/signaldb/"
client_id = "signaldb"
client_secret = "<client-secret>"
redirect_url = "https://signaldb.example.com/ui/session/oidc/callback"
display_name = "Authentik"
```

### Keycloak

1. In your realm, create a **Client** of type OpenID Connect, **Client
   authentication** on (confidential), standard flow enabled.
2. Set **Valid redirect URIs** to
   `https://signaldb.example.com/ui/session/oidc/callback`.
3. Copy the client secret from the client's **Credentials** tab.
4. The issuer is `https://<keycloak-host>/realms/<realm>`.

```toml
[auth.oidc]
issuer_url = "https://keycloak.example.com/realms/observability"
client_id = "signaldb"
client_secret = "<client-secret>"
redirect_url = "https://signaldb.example.com/ui/session/oidc/callback"
display_name = "Keycloak"
```

Other standards-compliant providers (Dex, Pocket ID, hosted IdPs) work the same
way: point `issuer_url` at their discovery document and register the callback.

## Configure several providers (`[[auth.oidc.providers]]`)

To offer more than one IdP, replace the single `[auth.oidc]` block with a list
of `[[auth.oidc.providers]]` entries. Each entry takes an `id` plus the same
settings as the single block: `issuer_url`, `client_id`, `client_secret`,
`redirect_url`, `display_name`, `allowed_email_domains`,
`allowlist_applies_to_linking`, `group_claim`, `group_mappings`, `prompt`, `max_age_secs`, `acr_values`,
`logout_at_provider`, and `post_logout_redirect_url`. They apply to that
provider only. `disable_password_login` stays in `[auth.oidc]` and applies to
the whole instance.

```toml
[auth.oidc]
disable_password_login = false   # optional; instance-wide

[[auth.oidc.providers]]
id = "corp"
issuer_url = "https://keycloak.example.com/realms/observability"
client_id = "signaldb"
client_secret = "<client-secret>"
display_name = "Corporate SSO"
group_claim = "groups"

[[auth.oidc.providers.group_mappings]]
group = "observability-admins"
tenant = "acme"
role = "admin"

[[auth.oidc.providers]]
id = "partners"
issuer_url = "https://authentik.example.com/application/o/signaldb/"
client_id = "signaldb"
client_secret = "<client-secret>"
display_name = "Partner login"
allowed_email_domains = ["partner.example"]
```

A `[[auth.oidc.providers.group_mappings]]` table belongs to the provider entry
above it. The single `[auth.oidc]` block still works unchanged; SignalDB reads
it as one provider with id `default`.

The environment variables (`SIGNALDB__AUTH__OIDC__*`) only reach the single
block. Configure the list form in TOML.

### Provider ids and callback URLs

An `id` is 1–32 characters of lowercase letters, digits, and hyphens, and
starts and ends with a letter or digit. It appears in the provider's paths:

- `/ui/session/oidc/{id}/start`
- `/ui/session/oidc/{id}/callback`

When `redirect_url` is unset, register this callback at each IdP:

```
{[public].api_url}/ui/session/oidc/{id}/callback
```

Provider `default` is the exception: its callback stays
`{[public].api_url}/ui/session/oidc/callback`, the URL a single-block
deployment already registered. The unprefixed `/ui/session/oidc/start` and
`/ui/session/oidc/callback` paths serve provider `default`, and answer `404`
when no provider has that id. An unknown id answers `404`.

### What startup rejects

Each of these stops the instance with a message naming the setting:

- Per-provider settings such as `issuer_url` set directly in `[auth.oidc]`
  alongside `[[auth.oidc.providers]]`. The two forms are mutually exclusive.
- An entry with a missing id, or one that doesn't match the rule above.
- The same id on two entries.
- Two entries with the same `issuer_url`. A trailing slash doesn't make them
  different.

Errors in a provider's own settings name it as
`[auth.oidc.providers.<id>].<field>`, for example
`[auth.oidc.providers.corp].client_id`.

### How providers behave side by side

- **Login page.** It shows one SSO button per available provider, in
  configuration order.
- **Discovery is per provider.** Each provider is discovered and retried on
  its own (see [Startup and degraded behaviour](#startup-and-degraded-behaviour)).
  An unreachable provider is hidden from the login page and its start path
  answers `503`; the others keep working.
- **Accounts.** Users are keyed by issuer and subject. A user is linked to one
  OIDC identity at a time: if two providers assert the same verified email,
  each login through email linking re-links the account to that provider's
  identity. Every provider you configure can therefore sign in as any
  existing user, instance admins included, whose email it asserts as
  verified. Only add providers you trust to verify email addresses, and set
  [`allowlist_applies_to_linking`](#restrict-who-may-self-provision-allowed_email_domains)
  on a provider to keep it from linking addresses outside its
  `allowed_email_domains`.
- **Sign-out.** Sessions record the issuer that created them, and
  [provider logout](#sign-out-at-the-provider-too-optional) goes to that
  provider, using its `logout_at_provider` setting. Sessions created before
  this version count as provider `default`.

### Move from the single block to the list

1. Move the per-provider settings from `[auth.oidc]` into a
   `[[auth.oidc.providers]]` entry. Leave `disable_password_login` in
   `[auth.oidc]`.
2. Give that entry `id = "default"` to keep its callback URL. With any other
   id, first register `/ui/session/oidc/{id}/callback` at the IdP.
3. Add the new providers and register each one's callback URL.

## Restrict who may self-provision (`allowed_email_domains`)

The first time someone signs in via SSO, SignalDB creates a passwordless user
just-in-time. Gate that with an email-domain allowlist:

```toml
[auth.oidc]
# ...
allowed_email_domains = ["example.com", "example.org"]
```

A verified email whose domain is not on the list is refused and **no user is
created** (the refusal does not disclose whether the address was known).

By default the allowlist gates JIT creation only, not linking. If a user already
exists in SignalDB (for example a password user, or one provisioned earlier)
and the IdP asserts their **verified** email, that user can still link their
OIDC identity and sign in, even when their email domain is outside
`allowed_email_domains`.

To make the allowlist a hard boundary for linking too, opt in:

```toml
[auth.oidc]
# ...
allowed_email_domains = ["example.com"]
allowlist_applies_to_linking = true
```

With this set, a verified email outside the list is refused at linking the
same way as at creation: the login fails with the generic SSO error, and no
session or link is created. Users who already carry the IdP identity (from an
earlier SSO login) are not affected; to keep one of them out, disable the
user. Setting `allowlist_applies_to_linking = true` without
`allowed_email_domains` fails startup.

## Map IdP groups to tenant roles

SignalDB memberships stay locally managed by default. Optionally, map an IdP
group claim to tenant memberships, re-applied at every login:

```toml
[auth.oidc]
# ...
group_claim = "groups"   # the claim carrying the user's groups (ID token, or userinfo as a fallback)

[[auth.oidc.group_mappings]]
group = "observability-admins"
tenant = "acme"
role = "admin"            # one of: admin | member | viewer

[[auth.oidc.group_mappings]]
group = "observability-viewers"
tenant = "acme"
role = "viewer"
```

How mapped memberships behave:

- **Source-keyed, coexisting with local grants.** A mapping-granted membership
  is stored separately from one an admin granted locally for the same
  tenant/user. Both rows can exist at once. The user's **effective role is the
  higher** of the two (`admin > member > viewer`). The session tenant
  picker counts that tenant once. The OAuth consent context lists the
  local and mapped memberships separately.
- **Local grants are never touched by mapping.** Admin-granted memberships are
  neither modified nor removed by the login-time sync; only
  mapping-granted rows are.
- **A lost group revokes only the mapped membership.** If a user's token no
  longer carries a group that previously granted a membership, that mapped row
  is removed at the next login — any locally granted membership for the same
  tenant stays. A group claim that is present but empty (`[]`) counts as
  "no groups" and revokes every mapped membership the same way.
- **An absent group claim changes nothing.** If neither the ID token nor
  userinfo carries the configured claim, or the provider has no userinfo
  endpoint, the login proceeds and mapped memberships stay as they are. The
  router logs a warning naming the issuer and the claim. A claim whose value
  is neither a string nor an array of strings counts as absent. This keeps a
  provider misconfiguration, such as a removed scope or claim mapper, from
  revoking mapped access for everyone who signs in. Watch for the warning: while
  the claim is missing, group changes at the IdP don't reach SignalDB.
- **Mapping never grants instance-admin.** The instance-admin flag is never set
  or cleared by group mapping; grant it locally.
- **A rule naming a nonexistent tenant is skipped, not fatal.** If a mapping
  rule points at a tenant that doesn't exist (not yet provisioned, or a typo),
  that rule is dropped with a logged warning and the login proceeds; it does
  not block the user from signing in.

`group_mappings` requires `group_claim` to be set — configuring mappings
without it is a startup error.

## Where SignalDB reads identity claims

SignalDB reads `email`, `email_verified`, `name` and the configured
`group_claim` from the ID token first. Some providers put some of these only
in the userinfo response, most often groups. When the ID token lacks `email`,
`email_verified` or the configured group claim, and the provider's discovery
document advertises a `userinfo_endpoint`, SignalDB calls that endpoint with
the access token from the login:

- **The ID token wins.** Userinfo only fills claims the ID token lacks.
  `email_verified` from userinfo counts only for the email userinfo itself
  asserts.
- **The response must be for the same user.** A userinfo `sub` that differs
  from the ID token's refuses the login. A signed (JWT) userinfo response is
  accepted only when its signature verifies against the provider's keys.
- **A userinfo failure never revokes mapped memberships.** If the call fails
  (network error, non-2xx status) while `group_claim` is set and the ID token
  lacks it, the login is refused with the generic SSO error and memberships
  stay as they were. Otherwise the login continues on the ID-token claims and
  a warning is logged.
- **No call when nothing is missing.** An ID token that carries all of those
  claims never triggers a userinfo request.

SignalDB requests the scopes `openid email profile`. If your provider releases
groups only for an extra scope, add the group claim to the ID token or the
userinfo response in the provider's client settings instead.

## Require re-authentication or MFA (optional)

By default SignalDB sends a plain authorization request and accepts whatever
login the IdP performed. Three optional settings tighten that:

| Setting        | Sent as      | What SignalDB enforces                                                                             |
| -------------- | ------------ | -------------------------------------------------------------------------------------------------- |
| `prompt`       | `prompt`     | Nothing. The IdP applies it. Allowed values: `login`, `consent`, `select_account`.                 |
| `max_age_secs` | `max_age`    | The ID token must carry an `auth_time` no older than `max_age_secs` plus 30 seconds of clock skew. |
| `acr_values`   | `acr_values` | The ID token's `acr` must be one of the listed values.                                             |

For example, to require MFA and a login within the last 15 minutes:

```toml
[auth.oidc]
# ...
acr_values = ["mfa"]     # use the ACR names your IdP issues
max_age_secs = 900
```

`max_age` and `acr_values` are only requests: an IdP may ignore them. SignalDB
therefore checks the returned ID token itself. A token with a missing or stale
`auth_time`, or a missing or unlisted `acr`, is refused with the same generic
SSO failure as any other validation error. The server log records which check
failed. Before you enable `acr_values`, confirm that your IdP puts an `acr`
claim in the ID token and find out which values it uses. For example, Keycloak
maps ACR names to step-up authentication levels per client.

`prompt = ["login"]` forces the user to re-enter credentials at the IdP on
every SSO login, even when the IdP still holds a session. `none` is rejected at
startup: the SSO button always starts an interactive login.

## Turn off password login (optional)

Once SSO is configured you can make it the only door:

```toml
[auth.oidc]
# ...
disable_password_login = true
```

While set, the password form is refused for every user and the login page
offers only SSO. This flag is **only honoured when a provider is configured** —
setting it without a valid `[auth.oidc]` provider is a startup error, so you
cannot lock every human out by typo. It does not affect API keys, the
`admin_api_key`, or the CLI bootstrap path.

You can't combine it with [demo mode](demo-mode.md): the demo account signs in
with a password, so `[demo].enabled = true` together with
`disable_password_login = true` is a startup error naming both settings.

## Sign out at the provider too (optional)

By default, **Sign out** ends only the SignalDB session; the user stays signed
in at the IdP, so the next SSO click logs them straight back in. To end the IdP
session as well (OpenID Connect RP-Initiated Logout 1.0):

```toml
[auth.oidc]
# ...
logout_at_provider = true
# Optional; defaults to {[public].api_url}/login, never derived from request headers.
post_logout_redirect_url = "https://signaldb.example.com/login"
```

**Register the post-logout URL with the IdP before turning this on.** The IdP
rejects a `post_logout_redirect_uri` it doesn't know, and SignalDB can't check
the registration; setting the flag is your statement that it's done.

- **Keycloak** (18+): add the URL to the client's **Valid post logout redirect
  URIs** (`+` reuses the valid redirect URIs).
- **Authentik**: the provider advertises its end-session endpoint
  (`https://<authentik>/application/o/<app-slug>/end-session/`) in discovery,
  and logout runs the provider's invalidation flow. If users don't land back on
  the SignalDB login page, check that flow redirects rather than ending on its
  own logout page.

How it behaves:

- **SSO sessions only.** Password sessions, and sessions created before this
  version (no recorded login method), sign out locally only.
- **Needs `end_session_endpoint` in discovery.** If the provider doesn't
  advertise one, the router logs a warning once and signs out locally only.
  Sign-out is also local-only while discovery hasn't succeeded. After that the
  endpoint is cached, so a later IdP outage still sends the browser there.
- **Expect a confirmation page.** SignalDB sends `client_id` and
  `post_logout_redirect_uri` but no `id_token_hint` (it doesn't keep ID tokens)
  and no `state`, so many providers, Keycloak included, ask the user to confirm
  the logout.
- `DELETE /ui/session` answers `200` with `{"end_session_url": "..."}` when
  provider logout applies and `204` otherwise; both revoke the session and
  clear the cookie.

Env vars: `SIGNALDB__AUTH__OIDC__LOGOUT_AT_PROVIDER`,
`SIGNALDB__AUTH__OIDC__POST_LOGOUT_REDIRECT_URL`.

## Let the provider end SignalDB sessions (back-channel logout)

With OpenID Connect Back-Channel Logout 1.0, the IdP tells SignalDB when a
user signs out there, and SignalDB ends that user's UI sessions. There is no
setting to enable: the endpoint does nothing until you register it at the
provider.

Register this URL in the provider's back-channel logout URI setting
(`backchannel_logout_uri` in client registration), once per provider:

```
{[public].api_url}/ui/session/oidc/{id}/backchannel-logout
```

A single `[auth.oidc]` block is provider `default`, so its URL is
`{[public].api_url}/ui/session/oidc/default/backchannel-logout`. Unlike the
callback, this path has no unprefixed form. If the provider offers
`backchannel_logout_session_required`, either value works.

The router must be reachable from the provider: the IdP posts to it
server-to-server, not through the user's browser.

How it behaves:

- **Verified before anything is revoked.** The provider posts a signed logout
  token. SignalDB checks the signature against that provider's keys, with the
  same algorithms it accepts for ID tokens (never `none` or HS256/384/512). It
  also requires `iss` to be the provider's issuer, `aud` to contain its
  `client_id`, `iat` to be at most 10 minutes old, a `jti`, the back-channel
  logout event in `events`, no `nonce`, and `sid` or `sub`.
- **`sid` narrows it to one session.** A token with `sid` revokes only the
  session the provider created with that `sid`. Without `sid`, it revokes
  every session that user signed in to through that provider.
- **Answers.** `200` when the token is valid, even if no session matches.
  `400` when it isn't. The response doesn't say which check failed; the router
  logs that as a warning. An unknown provider id answers `404`, and a provider
  whose discovery hasn't succeeded, or whose keys can't be fetched, answers
  `503`.
- **Replay protection is per router process.** Each router remembers the
  10,000 most recent token IDs per provider and rejects a repeat with `400`. A replay that
  reaches another router replica, or arrives after a restart, only repeats a
  revocation that already happened.

Limits:

- **Older sessions can't be matched.** SSO sessions created before upgrading
  to this version record no `sid` or subject. They end at their normal
  expiry.
- **UI sessions only.** API keys and OAuth access tokens issued to MCP clients
  stay valid.

## Startup and degraded behaviour

Each provider goes through this on its own. SignalDB distinguishes an operator mistake from an IdP being down:

- **Bad configuration fails startup, naming the setting.** A malformed
  `issuer_url`, a missing `client_id`/`client_secret`,
  `disable_password_login` without a provider, `disable_password_login`
  together with `[demo].enabled`, or `group_mappings` without
  `group_claim` all stop the instance with a message naming the offending
  setting. The fix is local, so failing fast is correct.
- **An unreachable or invalid issuer does _not_ stop the instance.** If
  discovery can't be fetched or fails validation at startup (issuer down, DNS,
  TLS, a bad discovery document), the instance still comes up with that
  provider marked **unavailable**: the login-configuration probe
  (`GET /ui/session/config`) leaves it out of `oidc_providers`, its start path
  answers `503` naming the issuer, and an error naming the issuer is logged. A
  background task retries discovery with exponential backoff (starting at 1s,
  capped at 5 minutes) and flips the provider to available as soon as it
  succeeds — **no restart required**.

This is what keeps break-glass honest: even a restart during an IdP outage
still brings up password login (if enabled), API keys, and the bootstrap path.

## Break-glass always survives

Disabling password login and losing the IdP never lock operators out:

- **API keys** authenticate as before.
- **`admin_api_key`** reaches the admin API as before.
- The **CLI/config bootstrap path** can still mint an instance-admin
  credential:

  ```bash
  SIGNALDB_USER_PASSWORD='a-long-bootstrap-password' \
    signaldb-cli --config signaldb.toml user create admin@example.com \
    --tenant acme --role admin --instance-admin
  ```

None of these go through the OIDC or password-session path, so an IdP outage
cannot touch them.

## Verify

- `GET /ui/session/config` lists each provider whose discovery has succeeded
  in `oidc_providers` as `{ "id": ..., "name": ..., "start_url": ... }`, and
  `password_enabled` reflects the switch above. The older `oidc` field is
  deprecated and equals the first entry.
- The login page shows one SSO button per listed provider; completing a login sets a
  `signaldb_session` cookie and `GET /api/v1/whoami` names the user.
- For a mapped user, `whoami` (or the membership views) shows the expected
  tenant membership, sourced from the mapping.

## Rollback

To turn SSO off, remove `[auth.oidc]` and any `[[auth.oidc.providers]]`
entries and redeploy — zero behaviour change
otherwise. SSO-only users then fall back to an admin setting them a password;
mapped memberships remain until an admin removes them.

> **Before rolling back to an _older binary_, delete the mapped membership
> rows first.** The current schema keys `tenant_memberships` on
> `(user_id, tenant_id, granted_by)`, so a local grant and a mapped grant for
> the same user/tenant coexist as separate rows. An older binary keys on
> `(user_id, tenant_id)` and must not meet duplicate pairs, so clear the mapped
> rows before downgrading:
>
> ```sql
> DELETE FROM tenant_memberships WHERE granted_by = 'oidc_mapping';
> ```
>
> The added `users` columns (`oidc_issuer`, `oidc_subject`, and the now-nullable
> `password_hash`) are inert to an older binary and need no cleanup.

## Related

- [Authentication reference](../users/authentication.md) — the user-facing view
  of SSO login, sessions, and break-glass credentials.
- Configuration field reference: the `[auth.oidc]` block in
  `signaldb.dist.toml`.

## Context

`DiscoveredProvider::exchange_and_verify` in the `router` crate exchanges the
authorization code, verifies the ID token and reads the identity from its
claims. The `openidconnect` client is already built from discovery, so it
holds the `userinfo_endpoint` when the provider advertises one. All IdP calls
go through `TracedHttpClient`, which opens the boundary span. No Arrow or
Parquet types are involved, so the FDAP version-alignment constraint does not
apply. No Flight schema, WAL or Iceberg layout changes, so there is no
migration or rollback step.

## Goals / Non-Goals

**Goals:**

- Fill `email`, `email_verified`, `name` and the group claim from userinfo
  when the ID token lacks what the login needs.
- Never let a userinfo failure look like "the user lost all groups".

**Non-Goals:**

- Requesting extra scopes (for example `groups`). Operators configure scopes
  at the IdP; the requested scope set stays `openid email profile`.
- Calling userinfo on every login, or treating it as more authoritative than
  the ID token.

## Decisions

1. **Call userinfo only on a gap.** The call happens only when discovery
   advertised `userinfo_endpoint` and the ID token lacks `email`,
   `email_verified`, or the configured group claim. A missing `name` alone
   does not trigger it. This keeps the common case (an ID token with
   everything) at one round trip less and avoids depending on userinfo
   availability when nothing is missing.

2. **Subject binding through the crate.** `Client::user_info(access_token,
   Some(id_token_subject))` makes `openidconnect` reject a response whose
   `sub` differs. A JWT response is verified against the discovery JWKS with
   issuer and audience checks; a JSON response is accepted as is. Any other
   content type is an error. Additional claims parse through
   `GroupAwareClaims`, so the configured group claim is read by name.

3. **Merge rule.** Each claim the ID token carries is kept. Userinfo fills the
   rest. `email_verified` from userinfo is used only when userinfo asserts the
   same email the merged identity uses, so a verification flag never attaches
   to an address the provider did not verify.

4. **Failure handling.**
   - A `sub` mismatch or a JWT that fails verification always refuses the
     login: both signal a substituted or forged response, not an outage.
   - A transport error, a non-2xx status or an unparseable body refuses the
     login when the group claim is configured and missing from the ID token.
     The login-time sync would otherwise read "no groups" as "lost every
     group" and revoke mapped memberships.
   - In every other case the login proceeds on the ID-token claims, and a
     warning is logged.

   Every refusal uses the existing generic `sso_failed` rejection.

## Risks / Trade-offs

- [A provider that rotates its signing key and returns JWT userinfo] → the
  client's JWKS is the discovery-time set, so a signed userinfo response under
  a new key fails verification and refuses the login until the router
  restarts. ID-token verification already refetches the JWKS on an unknown
  `kid`; userinfo does not. JSON userinfo, the common case, is unaffected.
- [A provider that never sends `email_verified`] → every login makes one
  extra userinfo call. The cost is one HTTP request per login.

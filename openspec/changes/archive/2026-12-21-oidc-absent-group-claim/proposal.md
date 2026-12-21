## Why

With `group_claim` and `group_mappings` configured, the SSO login treats a
missing group claim the same as an empty group list and revokes every
mapping-granted membership. A claim can be missing for reasons that say
nothing about membership: the provider has no userinfo endpoint and leaves
groups out of the ID token (for example after a removed scope or claim
mapper), or userinfo omits the claim. One provider misconfiguration then
strips mapped access from every user who signs in (#2386).

## What Changes

- The callback distinguishes a group claim that is absent from one that is
  present. When the configured claim is absent from both the ID token and
  userinfo (or userinfo isn't available), the login proceeds, mapped
  memberships are left as they are, and a warning names the issuer and the
  claim.
- A claim whose value is neither a string nor an array of strings counts as
  absent.
- A present claim that is empty or matches no mapping still revokes
  mapping-granted memberships, as before.
- A failed userinfo request still refuses the login when the group claim is
  needed (unchanged).
- `docs/operations/oidc-sso.md` and `signaldb.dist.toml` describe the rule.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `oidc-login`: adds a requirement, alongside group-claim mapping, that defines
  what an absent or malformed group claim does.

## Impact

- `router` crate: `src/router/src/oidc.rs` (group extraction and
  `VerifiedIdentity`) and the callback in `src/router/src/endpoints/oidc.rs`.
- No change to configuration keys, the HTTP contract, OpenAPI, or the SDKs.
- Not breaking: no OTLP, query API, Flight, or storage-layout change.

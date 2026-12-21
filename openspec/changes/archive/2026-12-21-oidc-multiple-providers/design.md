## Context

The router is an OIDC relying party for one provider. `OidcRuntime`
(`src/router/src/oidc.rs`) owns discovery with background retry, and
`RouterAppState` holds one `Option<Arc<OidcRuntime>>`. Users are already
keyed on `(oidc_issuer, oidc_subject)`, so identities from several issuers
never collide.

## Goals / Non-Goals

**Goals:** several providers side by side, each with its own discovery,
availability, settings and SSO paths; no change for single-provider
deployments; a registry that back-channel logout (#2371) can look up by
issuer.

**Non-Goals:** back-channel logout; per-provider password-login switches;
linking one user to several OIDC identities at once.

## Decisions

1. **List form plus legacy block.** `[[auth.oidc.providers]]` holds the
   providers; the per-provider fields of today's block are flattened into
   `[auth.oidc]` and read as one provider with id `default`. Setting a
   legacy `issuer_url` (or any other per-provider field) together with
   `providers` is a startup error rather than a merge rule, because a merge
   would hide a mistake.
2. **Ids are slugs.** `^[a-z0-9]([a-z0-9-]{0,30}[a-z0-9])?$`. They appear in
   URLs and in the IdP registration, so they must be stable and URL-safe.
3. **Issuers are unique.** Users and sessions are keyed by issuer, and the
   back-channel logout token names the issuer, so one issuer maps to one
   provider. Comparison ignores a trailing slash.
4. **Paths.** `/ui/session/oidc/{id}/start|callback` for every provider.
   The unprefixed paths stay as aliases of `default`, and the derived
   callback URL of `default` stays unprefixed, so existing IdP registrations
   keep working after an upgrade.
5. **One pending cookie, bound to a provider.** The cookie keeps its name
   and path; its signed payload gains the provider id and its key is still
   derived from that provider's client secret. A callback refuses a cookie
   for another provider with the generic failure. Starting a second flow
   replaces the first, as starting a flow twice does today.
6. **Sessions record the issuer.** A nullable `oidc_issuer` column on
   `user_sessions`, set by the OIDC callback. Logout looks the provider up
   by issuer. An SSO session without an issuer (created before the
   migration) falls back to provider `default`.
7. **Registry.** `OidcRegistry` holds one `OidcRuntime` per provider in
   configuration order, with lookups by id and by issuer. `RouterAppState`
   holds `Option<Arc<OidcRegistry>>`; `None` keeps every OIDC path at 404.
8. **Probe.** `oidc_providers` lists available providers as
   `{id, name, start_url}`. `oidc` is kept, marked deprecated, and equals
   the first list entry, which costs one field and keeps generated clients
   from older releases working.

FDAP alignment, Flight wire schemas and WAL/Iceberg layout are untouched.
The catalog change is an additive nullable column on SQLite and PostgreSQL;
rolling back leaves it unused.

## Risks / Trade-offs

- A user matched by verified email at a second provider is re-linked to
  that provider's identity (existing link behaviour). With two providers
  asserting the same email, the most recent link wins; documented.
- Environment variables cannot express the list form; it needs TOML. The
  single block keeps its `SIGNALDB_AUTH__OIDC__*` variables.

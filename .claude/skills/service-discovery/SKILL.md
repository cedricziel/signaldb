---
name: service-discovery
description: SignalDB service discovery - capability-based routing, ServiceBootstrap pattern, catalog schema, connection pooling, and heartbeat mechanism. Use when working with service registration, capability routing, or inter-service communication.
user-invocable: false
sources:
  - docs/architecture/service-discovery.md
  - src/common/src/catalog.rs
  - src/common/src/service_bootstrap.rs
  - src/common/src/flight/transport.rs
---

# SignalDB Service Discovery

Read `docs/architecture/service-discovery.md` for the full design:
capability-based routing table, the `ingesters`/`shards`/`shard_owners`
catalog schema (plus the multi-tenancy, user-identity, `attribute_stats`,
`attribute_value_stats`, `attribute_types`, `entity_instances`, and `schema_registries` tables
sharing the same database), the ServiceBootstrap registration/heartbeat/reaper
sequence, on-disk SQLite pool sizing and busy retries, and the
connection-pooling + round-robin discovery mechanics (the acceptor→writer
forward uses rendezvous hashing on `ingest_id` instead; see
`docs/architecture/flight-communication.md`).

Bind all monolith listeners before registering peers. For services owned
by a shared Flight transport, `stop_registration()` stops the heartbeat
and removes the catalog row even while other tasks hold transport clones.

Open `WriterIdentity` on the resolved writer WAL root before recovery. Pass it
to `ServiceBootstrap::writer` for standalone startup or to the router's
`register_writer_peer` in the monolith. Never hash a replacement writer's
fresh heartbeat UUID when its persistent routing ID is available.

For other services, use `router_bootstrap.register_peer()` in the monolith.
Standalone services register through `ServiceBootstrap::from_bind_addr()`, which applies the
`<SERVICE>_ADVERTISE_ADDR` override; `ServiceBootstrap::new()` registers its
address verbatim. Advertised addresses for containers and multi-host setups:
`docs/operations/binaries.md#advertised-addresses`.

Key files: `src/common/src/catalog.rs` (`Catalog` trait + SQL),
`src/common/src/service_bootstrap.rs` (`ServiceBootstrap`),
`src/common/src/flight/transport.rs` (`InMemoryFlightTransport`,
`ServiceCapability`).

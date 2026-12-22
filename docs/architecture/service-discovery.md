---
audience: contributor
type: explanation
status: living
sources:
  - src/common/src/catalog.rs
  - src/common/src/service_bootstrap.rs
  - src/common/src/flight/transport.rs
---

# Service Discovery Design

## Context

- In a microservice deployment, components (acceptor, writer, router, querier, etc.) must locate one another dynamically
- In monolithic mode services are co-located and discovery is handled internally
- SignalDB uses a catalog-based discovery mechanism with PostgreSQL or SQLite backend

**Current Implementation Status**: Catalog-based discovery is fully implemented and is the primary service discovery mechanism.

## Goals

- ✅ **Achieved**: Decouple service endpoints behind well-known roles
- ✅ **Achieved**: Support dynamic registration, unregistration, and automatic health expiration
- ✅ **Achieved**: Minimize additional infrastructure by reusing existing systems
- ✅ **Achieved**: Provide client-side caching and notifications of topology changes

## Discovery Mechanism

### Catalog-based Discovery ✅ **Implemented**

**Purpose**: Authoritative service registry using database storage

**Implementation**:

- PostgreSQL or SQLite database stores service instances
- `ServiceBootstrap` registers each service and starts its heartbeat. A writer publishes its WAL root's `routing_id` alongside a fresh registration UUID. The unique index on `routing_id` lets a replacement update the old registration and address atomically, even before the previous heartbeat expires. A late shutdown by the old instance only targets its own UUID.
- Periodic heartbeats maintain liveness via `last_seen` timestamp updates
- Other services query the catalog for active service endpoints, filtering out rows whose `last_seen` is older than the discovery TTL
- Graceful shutdown deletes the row (`deregister_ingester`); crashed services never deregister, so a background reaper (`reap_stale_ingesters`, issue #555) deletes rows whose heartbeat is 2x TTL stale
- The monolith reserves all enabled sockets before starting the first heartbeat. An occupied port prevents registration. During shutdown, shared Flight transports explicitly stop their heartbeat and reaper and remove their own rows.

- The monolith opens one `Catalog` on the router. Each call to `register_peer` shares its pool and starts a separate registration and heartbeat. This keeps tenant records, keys and service discovery visible across services even with in-memory SQLite.
- On PostgreSQL, each process holds a transaction-scoped advisory lock while it creates and migrates the catalog schema, so services can start together against an empty database. The others wait for their turn.
- Standalone processes open independent pools against a shared database. An on-disk SQLite catalog caps its pool at `SQLITE_CATALOG_MAX_CONNECTIONS` (8) and retries `SQLITE_BUSY`/`SQLITE_LOCKED` with short backoff (`retry_on_sqlite_busy`) on the heartbeat, reap, and compaction-lease renew/expire writes, on top of the `journal_mode = wal` + `busy_timeout = 10s` already set on every connection; a failure logs at WARN and escalates to ERROR only once it has persisted past the registration/lease TTL (issue #1495)

**Current Service Registry Schema** (PostgreSQL flavor; SQLite uses TEXT columns):

```sql
CREATE TABLE ingesters (
    id UUID PRIMARY KEY,
    routing_id UUID UNIQUE,             -- NULL for legacy registrations and non-writers
    address TEXT NOT NULL,
    last_seen TIMESTAMP WITH TIME ZONE NOT NULL,
    service_type TEXT NOT NULL,
    capabilities TEXT NOT NULL          -- comma-separated ServiceCapability list
);

CREATE TABLE shards (
    id INT PRIMARY KEY,
    start_range BIGINT NOT NULL,
    end_range BIGINT NOT NULL
);

CREATE TABLE shard_owners (
    shard_id INT NOT NULL,
    ingester_id UUID NOT NULL,
    PRIMARY KEY (shard_id, ingester_id)
);
```

`service_type` and `capabilities` are stored as their `catalog_name()`
spelling (`ServiceType`, `ServiceCapability`), and parsed back with the
matching `from_catalog_name`. Both sides must stay in step: a capability that
does not parse back leaves the row discoverable by every _other_ capability
but invisible to that one, which disables whatever routes on it. The loss is
not silent — `parse_capabilities` logs a warning naming the value it dropped
— but it is not an error either: discovery succeeds and returns an empty
list, so the caller sees "no such service" and only the warning explains why.
Add new variants to `ALL` and `catalog_name()` together — `catalog_name`'s
match is exhaustive so the compiler forces it.

The same catalog database also holds the multi-tenancy tables (`tenants`,
`api_keys` — including each key's explicit `scopes` list and optional
`dataset_ids`/`allowed_origins` set restrictions, updatable in place via
`Catalog::update_api_key_scopes` — `datasets`), the user-identity tables (`users`
— whose `password_hash` is now nullable, with `oidc_issuer`/`oidc_subject` for
SSO-linked identities; `tenant_memberships` — keyed by `(user_id, tenant_id,
granted_by)` so a `local` grant and an `oidc_mapping` grant coexist as separate
rows, with explicit `dataset_grants` stored as a JSON list on local rows,
`user_sessions` — see the
users-tenant-membership ADR), the `compactor_leases` table, and the advisory
`attribute_stats` table (per-attribute-key presence and cardinality written
by the compactor's analyzer, plus query hits flushed periodically by the
querier). For each materialized label, the compactor consumes pending hits
and updates `demote_streak` in one statement. A hit or pin resets the streak.
Typed promotion tracks demand separately in `attribute_level_stats`.

The writer maintains [entity history](storage-layout.md#entity-history)
in `entity_instances` in the same SQL database. The router reads that
table for the authenticated tenant, dataset and signal.

The catalog also holds the
`attribute_value_stats` table (a bounded per-key sketch of the most frequent
values with their counts, written by the same analyzer pass and replaced
wholesale each time, which is what lets query discovery suggest values without
reading signal data), the `attribute_types` table (the one canonical type per
tenant, dataset, signal, attribute level and key; the first write wins
atomically and later data never retypes it, while off-type occurrences are
only counted — change: otel-native-schema), and
the `schema_registries` table (tenant-scoped custom semantic-convention
registries — the uploaded Weaver-model document and its cached resolution;
the bundled `otel`/`signaldb` registries are embedded in the binary, not
stored here).

## Service Roles and Discovery

| Service Role  | Discovery Method | Registration                    | Status         |
| ------------- | ---------------- | ------------------------------- | -------------- |
| **acceptor**  | Catalog          | Database via `ServiceBootstrap` | ✅ Implemented |
| **writer**    | Catalog          | Database via `ServiceBootstrap` | ✅ Implemented |
| **router**    | Catalog          | Database via `ServiceBootstrap` | ✅ Implemented |
| **querier**   | Catalog          | Database via `ServiceBootstrap` | ✅ Implemented |
| **compactor** | Catalog          | Database via `ServiceBootstrap` | ✅ Implemented |

## Registration Process ✅ **Current Implementation**

```mermaid
sequenceDiagram
    participant S as Service
    participant Cat as Service catalog (PostgreSQL/SQLite)
    participant P as Peer service

    S->>Cat: ServiceBootstrap::new registers (id, address, service_type, capabilities)
    loop heartbeat interval
        S->>Cat: heartbeat, refresh last_seen
    end
    loop reaper interval
        S->>Cat: reap rows with last_seen older than 2x TTL
    end
    P->>Cat: discover by capability
    Cat-->>P: endpoints with fresh last_seen
    P->>S: pooled Flight connection
    S->>Cat: DELETE row on graceful shutdown (deregister_ingester)
```

### 1. Service Startup

```rust
// Registers with the catalog, spawns the heartbeat task and the stale-row
// reaper internally. The service id is a generated UUID. The registered
// address is QUERIER_ADVERTISE_ADDR when set, else the bind address.
let bootstrap = ServiceBootstrap::from_bind_addr(config, ServiceType::Querier, bind).await?;
```

### 2. Health Monitoring

- **Catalog**: Periodic heartbeat updates to `last_seen` column
- **TTL**: Consumers filter out rows whose `last_seen` is older than `[discovery].ttl` (`list_active_ingesters`)
- **Reaper**: Each service also runs `reap_stale_ingesters`, deleting rows whose `last_seen` is 2x TTL stale (crashed services never deregister themselves)

### 3. Graceful Shutdown

- **Catalog**: `bootstrap.shutdown()` deletes the row (`deregister_ingester`) and aborts the heartbeat and reaper tasks
- **Time limit**: The delete gets one second. If the catalog does not answer in that time, the service logs the failure and continues shutting down, and the row expires like that of a crashed service

## Discovery API ✅ **Implemented**

Current discovery functionality in `src/common/src/catalog.rs` and `src/common/src/service_bootstrap.rs`:

```rust
/// Service instance metadata
pub struct Ingester {
    pub id: Uuid,
    pub address: String,
    pub last_seen: DateTime<Utc>,
    pub service_type: ServiceType,
    pub capabilities: Vec<ServiceCapability>,
}

/// Catalog-based discovery
impl Catalog {
    async fn register_ingester(
        &self,
        id: Uuid,
        address: &str,
        service_type: ServiceType,
        capabilities: &[ServiceCapability],
    ) -> Result<(), sqlx::Error>;
    async fn heartbeat(&self, id: Uuid) -> Result<(), sqlx::Error>;
    async fn list_ingesters(&self) -> Result<Vec<Ingester>, sqlx::Error>;
    async fn list_active_ingesters(&self, ttl: Duration) -> Result<Vec<Ingester>, sqlx::Error>;
    async fn discover_services_by_capability(
        &self,
        capability: ServiceCapability,
    ) -> Result<Vec<Ingester>, sqlx::Error>;
    async fn reap_stale_ingesters(&self, cutoff: DateTime<Utc>) -> Result<u64, sqlx::Error>;
    async fn deregister_ingester(&self, id: Uuid) -> Result<(), sqlx::Error>;
}

/// Service bootstrap: registration + heartbeat + reaper in one constructor.
/// There is no separate register() or start_heartbeat() method.
impl ServiceBootstrap {
    async fn new(config: Configuration, service_type: ServiceType, address: String) -> Result<Self>;
    async fn discover_services_by_capability(
        &self,
        capability: ServiceCapability,
    ) -> Result<Vec<Ingester>>;
    async fn shutdown(self) -> Result<()>;
}
```

### Service Capabilities

`ServiceCapability` (`src/common/src/flight/transport.rs`) has six variants:

| Capability           | Registered by default by                       |
| -------------------- | ---------------------------------------------- |
| `TraceIngestion`     | Acceptor, Writer                               |
| `Storage`            | Writer                                         |
| `Routing`            | Router                                         |
| `QueryExecution`     | Querier                                        |
| `StorageMaintenance` | Compactor                                      |
| `KafkaIngestion`     | (defined, not registered by any service today) |

## Configuration ✅ **Current Options**

### Catalog Configuration

```toml
[database]
dsn = "sqlite://.data/signaldb.db"   # or PostgreSQL DSN

[discovery]
dsn = "sqlite://.data/signaldb.db"   # Falls back to [database].dsn when [discovery] is absent
heartbeat_interval = "30s"
poll_interval = "60s"
ttl = "300s"
```

Startup diagnostics omit user credentials, query strings and fragments from
database and discovery URLs. The driver receives the original connection
options. Explicit `config` command output can contain secrets.

There is no `[service]` config section. Standalone writers use `ServiceBootstrap::writer()` and other standalone services use `ServiceBootstrap::from_bind_addr()`. Both register the `<SERVICE>_ADVERTISE_ADDR` override when set (`ServiceType::advertise_env_var`), else the bind address; see [Advertised addresses](../operations/binaries.md#advertised-addresses). `ServiceBootstrap::new()` takes the registered address verbatim. The service id is a generated UUID.

## Integration Patterns

### 1. Monolithic Mode ✅ **Working**

- All services in single process
- Discovery via shared catalog instance
- No network-based discovery needed

### 2. Microservices Mode ✅ **Working**

- Each service deployed independently
- Discovery via shared catalog database
- Dynamic endpoint resolution

### 3. Hybrid Mode ✅ **Supported**

- Some services co-located, others distributed
- Discovery handles both local and remote services
- Flexible deployment configurations

## Client-Side Discovery ✅ **Implemented**

Services discover dependencies via:

```rust
// Router discovers queriers by capability (staleness-filtered by TTL upstream)
let queriers = bootstrap
    .discover_services_by_capability(ServiceCapability::QueryExecution)
    .await?;

// Flight client connection to discovered service
let endpoint = format!("http://{}", querier.address);
let flight_client = FlightServiceClient::connect(endpoint).await?;
```

## Operational Considerations

### Security

- Catalog access controlled via database credentials
- Database connections support TLS encryption

### Performance

- ✅ **Implemented**: Client-side caching of discovered services
- ✅ **Implemented**: Configurable heartbeat intervals
- ✅ **Implemented**: Graceful handling of service failures

### Reliability

- ✅ **Implemented**: Database-backed persistent service registry
- ✅ **Implemented**: Automatic cleanup of stale registrations via TTL
- ✅ **Implemented**: Health monitoring and failure detection

## Deployment Examples

### Monolithic Deployment

```bash
# Single binary with embedded discovery
cargo run --bin signaldb
```

### Microservices Deployment

```bash
# Each service discovers others via catalog
cargo run --bin signaldb -- acceptor
cargo run --bin signaldb -- writer
cargo run --bin signaldb -- router
cargo run --bin signaldb -- querier
cargo run --bin signaldb -- compactor
```

## Future Enhancements _(Planned)_

### Advanced Service Mesh Integration

- Support for service mesh discovery (Consul, etcd)
- Integration with Kubernetes service discovery
- DNS-based service resolution

### Enhanced Health Checking

- Application-level health checks beyond heartbeats
- Service dependency health propagation
- Circuit breaker patterns for failed services

### Multi-Region Support

- Cross-region service discovery
- Geographic proximity-based routing
- Disaster recovery and failover

## Integration Test Coverage

Service discovery is exercised by the `tests-integration/` suite: capability-based routing, shared-catalog coordination, end-to-end Flight communication, and WAL durability with discovery. Run with `cargo test -p tests-integration`.

## Current Status Summary

✅ **Production Ready Features**:

- **Database-backed service registration** with PostgreSQL/SQLite support
- **Capability-based service discovery** with automatic routing
- **ServiceBootstrap pattern** for seamless service registration
- **Flight transport integration** with connection pooling
- **Automatic heartbeat and health monitoring** with TTL-based cleanup
- **Graceful service registration/deregistration** with proper shutdown handling
- **Support for both monolithic and microservices deployment** patterns

🚀 **Performance Characteristics**:

- **Connection pooling** for Flight clients reducing connection overhead
- **Capability filtering** reducing unnecessary service queries

⏱️ **Timeouts**: dialing a peer and waiting on a query are bounded
separately. The connect timeout (30s) covers establishing the channel; the
per-request deadline is derived from `querier.query_timeout` plus a grace
margin. Keeping the caller more patient than the callee is what lets a
long-running query fail with the querier's own `DeadlineExceeded` (surfaced
as HTTP 504) instead of an opaque client-side abort.

🔄 **Future Enhancements**:

- **Service mesh integration** (Consul, etcd, Kubernetes)
- **Advanced health checking** beyond heartbeats
- **Multi-region capabilities** with geographic routing
- **Load balancing strategies** beyond round-robin

The catalog-based discovery system with ServiceBootstrap pattern provides a database-backed foundation used by every deployment mode.

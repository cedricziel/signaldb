---
audience: contributor
type: reference
status: living
---

# Rust Best Practices

This document defines the Rust coding standards for the SignalDB project.

## Edition & Toolchain

- Rust Edition **2024**
- Project tracks stable Rust (no MSRV policy — SignalDB ships binaries, not a library)

## Clippy Compliance

```rust
// ✅ Direct variable interpolation
format!("Service {service_id} at {address}")
tracing::info!("Discovered {count} services")

// ✅ Use vec! macro
let items = vec![item1, item2, item3];

// ✅ Prefer !is_empty() over len() > 0
if !items.is_empty() { ... }

// ✅ Use panic! for intentional panics
panic!("Failed to initialize: {error}");
```

## Error Handling

### Library vs Application Errors

- Use `thiserror` for errors in library-style code (reusable modules, public APIs)
- Use `anyhow` for application-level errors (main functions, CLI, service entry points)

### Avoid Panics

- NEVER use `.unwrap()` or `.expect()` in production code paths
- Use `?` operator with proper error context via `anyhow::Context`
- Exception: Tests and intentional panics with `panic!` macro are acceptable

### Error Context Pattern

```rust
// Good - adds context for debugging
use anyhow::Context;

file.read_to_string(&mut buf)
    .context("Failed to read configuration file")?;

config.parse()
    .with_context(|| format!("Failed to parse config at {path}"))?;

// Bad - loses context, crashes in production
file.read_to_string(&mut buf).unwrap();
config.parse().expect("config should be valid");
```

### Result Propagation

```rust
// Preferred - propagate with context
fn load_config(path: &Path) -> anyhow::Result<Config> {
    let content = std::fs::read_to_string(path)
        .with_context(|| format!("Failed to read {}", path.display()))?;
    toml::from_str(&content)
        .context("Failed to parse TOML configuration")
}

// Avoid - swallows errors or panics
fn load_config(path: &Path) -> Config {
    let content = std::fs::read_to_string(path).unwrap();
    toml::from_str(&content).unwrap()
}
```

## Traits and Abstractions

### When to Extract a Trait

Extract a trait when you have a **concrete need**, not speculatively:

**Good reasons to create a trait:**

1. **Multiple implementations exist today** - You have 2+ types sharing behavior
2. **Testing requires substitution** - You need to swap a real implementation for a mock/fake
3. **External extensibility** - Users of your library need to provide implementations
4. **Decoupling compile-time dependencies** - Breaking circular dependencies between crates

**Bad reasons (avoid these):**

- "We might need this someday" - YAGNI applies strongly to traits
- "Java does it this way" - Rust idioms differ; don't create `IFoo` for every `Foo`
- Single implementation with no testing need - Just use the concrete type

### Trait Design Guidelines

```rust
// Good - trait exists because we have multiple backends
trait ObjectStore: Send + Sync {
    async fn get(&self, path: &Path) -> Result<Bytes>;
    async fn put(&self, path: &Path, data: Bytes) -> Result<()>;
}

struct S3Store { /* ... */ }
struct LocalStore { /* ... */ }
struct InMemoryStore { /* ... */ }  // For testing

// Bad - trait with single implementation, no testing benefit
trait ConfigLoader {
    fn load(&self) -> Result<Config>;
}

struct TomlConfigLoader;  // Only implementation, ever

// Better - just use a function or the struct directly
fn load_config(path: &Path) -> Result<Config> { /* ... */ }
```

### Testing-Driven Trait Extraction

The most common valid reason for traits in application code is testability:

```rust
// Before: Hard to test because it hits real database
impl UserService {
    pub async fn get_user(&self, id: UserId) -> Result<User> {
        sqlx::query_as("SELECT * FROM users WHERE id = $1")
            .bind(id)
            .fetch_one(&self.pool)
            .await
    }
}

// After: Trait allows test doubles
#[async_trait]
trait UserRepository: Send + Sync {
    async fn find_by_id(&self, id: UserId) -> Result<Option<User>>;
}

struct PostgresUserRepository { pool: PgPool }
struct InMemoryUserRepository { users: DashMap<UserId, User> }  // For tests

impl UserService {
    pub fn new(repo: Arc<dyn UserRepository>) -> Self { /* ... */ }
}
```

### Prefer Generics Over Trait Objects

When the concrete type is known at compile time, use generics:

```rust
// Preferred - monomorphized, no vtable overhead
fn process<S: Storage>(storage: &S, data: &[u8]) -> Result<()> {
    storage.write(data)
}

// Use trait objects when you need runtime polymorphism
fn process_any(storage: &dyn Storage, data: &[u8]) -> Result<()> {
    storage.write(data)
}

// Trait objects are appropriate for:
// - Heterogeneous collections: Vec<Box<dyn Handler>>
// - Plugin systems where types aren't known at compile time
// - Reducing binary size (many generic instantiations)
```

### Trait Bounds

Keep bounds minimal and add them where needed:

```rust
// Good - bounds only where required
trait Storage {
    fn write(&self, data: &[u8]) -> Result<()>;
}

// Add Send + Sync only if actually needed for async/threading
trait AsyncStorage: Send + Sync {
    async fn write(&self, data: &[u8]) -> Result<()>;
}

// Avoid over-constraining
// Bad - why does Storage need Clone + Debug?
trait Storage: Clone + Debug + Send + Sync { /* ... */ }
```

## Logging & Observability

### Use tracing, never log

The `log` facade is not a workspace dependency and CI rejects `log::` macro
calls (span-construction guard). Third-party crates that still emit `log`
records are bridged into the tracing subscriber automatically.

```rust
// Preferred - structured fields for machine parsing
tracing::info!(tenant_id = %ctx.tenant_id, dataset = %dataset, "Processing request");
tracing::error!(error = ?err, service_id = %id, "Service registration failed");

// Forbidden - log:: macros bypass span context and break structured fields
log::info!("Processing request for tenant {}", ctx.tenant_id);
```

### Span Usage for Request Tracing

```rust
// Create spans for request context
let span = tracing::info_span!("process_batch", tenant_id = %tenant, batch_size = count);
async move {
    // work happens here
}.instrument(span).await
```

### Boundary Spans Come From the Factories

Spans at remote boundaries (HTTP server, gRPC/Flight server or client, SQL
catalog, background jobs) MUST be opened through the factories in
`common::self_monitoring::spans` — the single place that knows the OTel
semconv names, span kinds, and status-mapping rules. Free-form
`#[instrument(skip_all, fields(...))]` spans stay fine for in-process
(INTERNAL) work. CI enforces two invariants:

- no bare `#[tracing::instrument]` — always `skip_all` (or `skip`) plus
  explicit, bounded-cardinality fields; auto-recorded arguments leak
  cardinality and PII into telemetry
- `otel.kind` never appears outside `common::self_monitoring` — setting a
  span kind _is_ boundary-span construction, so route it through a factory

### Log Level Guidelines

- `trace`: Detailed debugging (data dumps, internal state)
- `debug`: Developer information (function entry/exit, intermediate values)
- `info`: Service lifecycle (startup, shutdown, discoveries, configuration)
- `warn`: Recoverable issues (retries, fallbacks, deprecated usage)
- `error`: Unrecoverable failures requiring attention

### Emoji Policy

- CLI output: OK to use emoji for human readability (progress indicators, status)
- Logs: NO emoji (breaks log parsing, aggregation, and alerting systems)

## Testing Patterns

### Choosing coverage

Before adding a test, name the bug it would catch and look for an existing
case that would fail for the same reason. Extend that case when the setup
and outcome match. Keep regression inputs, public contracts and failure
paths that can break independently.

- Put parsing, validation and boundary cases in the owning crate. A test
  that only constructs a service adds little when another test already
  constructs it and exercises a request.
- Use workspace integration tests for interactions such as a retention
  dry run reporting eligible partitions while leaving the Iceberg snapshot
  unchanged. Check that the input actually contains expired data.
- Use Vitest for UI behavior and Playwright for browser or live-service
  behavior. Filling a labeled field in a workflow already checks that it
  renders. Wait for a positive result before asserting an error is absent.
- Keep a second layer when it can catch a different failure. Two middleware
  implementations can each mishandle the same header. A second name for
  the same input and assertion on one implementation adds no coverage.
- Keep unfinished scenarios in an issue. Reserve ignored tests for runnable
  cases with a stated prerequisite, such as a live Keycloak container.
  Clippy requires a reason for Rust `#[ignore]` attributes.

In review, ask which assertion fails if the implementation returns an empty
result, skips a write or drops a filter. For bug fixes, run the regression
case against the broken behavior first. Reject a test that still passes, even
if it increases line coverage. For example, a nonempty object store cannot
prove that every exported trace persisted. Read the expected IDs back.

The UI coverage floor measures which code ran. Vitest also requires an
assertion to execute in each test, and ESLint rejects `expect(true)` and
other literal subjects. Assert on the returned data, persisted state or
visible UI. A mock returning its own fixture proves nothing about the app.

Run `python3 scripts/check-test-duplicates.py` from the repository root.
CI checks for repeated bodies among conventionally formatted sibling Rust,
Vitest and Playwright tests. It ignores names and leading line comments.
Reviewers still need to compare different suites, fixtures and layers.

### Backend integration tests

The default fixtures use SQLite and memory or a temporary directory. Set
`SIGNALDB_TEST_BACKEND` to `postgres`, `minio` or `both` to start isolated
containers per test. Set `SIGNALDB_TEST_POSTGRES_VERSION` to select the
Postgres image tag (default `16`). These modes require Docker and fail if
startup fails. The separate Postgres tests in `common` skip locally when
the daemon is unavailable. CI requires a working daemon.

```bash
SIGNALDB_TEST_BACKEND=both cargo test -p tests-integration --test integration -- \
  compactor::partition_drop compactor::retention_cutoff compactor::snapshot_expiration \
  compactor::multi_instance compactor::orphan_cleanup router_tempo_endpoints --test-threads=2
SIGNALDB_TEST_BACKEND=postgres cargo test -p tests-integration --lib -- --ignored catalog_load
```

The nightly matrix runs SQLite and PostgreSQL 13–16, including the extended
catalog load test, and probes the deployment layouts on Linux and macOS.
For deterministic store failures, use `common::testing::failing_store`.
Each fault counts calls to one operation on one exact key, starting at 1.

GitHub Actions measures Rust workspace line coverage on both the base
commit and the proposed merge. When a change touches Rust files, the Code
Coverage job fails on any decrease or when fewer than 85% of changed
executable Rust lines run. Other changes only report the totals, because
timing-dependent branches vary between runs. On main it compares against
the previous push. Both LCOV reports are available as
artifacts for seven days. Repositories connected to Codecov can also set
the `CODECOV_ENABLED` variable to `true` and configure `CODECOV_TOKEN` to
publish the head report.

### Test Organization

- Unit tests: Inline `#[cfg(test)] mod tests {}` for private function testing
- Integration tests: `tests/` directory within each crate for public API testing
- Workspace integration: `tests-integration/` crate for cross-service testing

### Async Test Pattern

```rust
#[tokio::test]
async fn test_service_discovery() -> anyhow::Result<()> {
    // Arrange
    let config = TestConfig::default();
    let service = Service::new(config).await?;

    // Act
    let result = service.discover_peers().await?;

    // Assert
    assert!(!result.is_empty());
    Ok(())
}
```

### Test Fixtures and Mocking

```rust
// Feature-gate test utilities
#[cfg(any(test, feature = "testing"))]
pub mod test_utils {
    pub fn create_test_context() -> RequestContext { ... }
}

// Use in-memory implementations for isolation
let store = object_store::memory::InMemory::new();
let transport = InMemoryTransport::new();
```

### Test Naming

```rust
// Descriptive names that explain the scenario
#[test]
fn parse_duration_returns_error_for_negative_values() { ... }

#[test]
fn service_discovery_finds_all_registered_services() { ... }

// Avoid vague names
#[test]
fn test_parse() { ... }
```

## Documentation

### Module-Level Documentation Required

Every module should have `//!` documentation explaining its purpose:

```rust
//! # WAL (Write-Ahead Log)
//!
//! Provides durable storage for incoming signals before persistence.
//! Entries are written synchronously and processed asynchronously by the writer.
//!
//! ## Architecture
//!
//! - `WalManager`: Coordinates WAL operations across tenants/datasets
//! - `WalWriter`: Handles individual file writes
//! - `WalReader`: Supports replay and recovery
```

### Public API Documentation

All `pub` items should have `///` documentation with examples for complex types:

````rust
/// Creates a new Flight client connection to the specified service.
///
/// # Arguments
///
/// * `address` - The service address in `host:port` format
/// * `config` - Connection configuration including timeouts
///
/// # Errors
///
/// Returns an error if the connection cannot be established or
/// the handshake fails.
///
/// # Example
///
/// ```rust
/// let client = FlightClient::connect("localhost:50051", config).await?;
/// ```
pub async fn connect(address: &str, config: &Config) -> Result<Self> { ... }
````

## Async Code Guidelines

### Sync Primitives in Async Context

```rust
// Use tokio primitives in async code
use tokio::sync::{RwLock, Mutex, mpsc};

// DashMap for concurrent HashMap access
use dashmap::DashMap;
let cache: DashMap<String, Value> = DashMap::new();

// Avoid std primitives in async - can block the runtime
use std::sync::{RwLock, Mutex};  // blocking!
```

### Background Task Error Handling

```rust
// Always handle errors in spawned tasks
tokio::spawn(async move {
    if let Err(e) = background_process().await {
        tracing::error!(error = ?e, "Background task failed");
    }
});

// Avoid silent failures
tokio::spawn(async move {
    let _ = background_process().await;  // errors lost!
});
```

### Timeouts

```rust
// All network operations need explicit timeouts
use tokio::time::{timeout, Duration};

let result = timeout(Duration::from_secs(30), client.call())
    .await
    .context("Request timed out")?
    .context("Request failed")?;
```

### Cancellation Safety

```rust
// Use select! carefully - ensure operations are cancellation-safe
tokio::select! {
    result = operation() => handle_result(result),
    _ = shutdown_signal.recv() => {
        tracing::info!("Shutting down gracefully");
        return Ok(());
    }
}
```

## Dependencies

### Workspace-First Approach

```toml
# In workspace Cargo.toml - define version once
[workspace.dependencies]
tokio = { version = "1.43", features = ["full"] }
anyhow = "1.0"

# In member Cargo.toml - reference workspace
[dependencies]
tokio.workspace = true
anyhow.workspace = true
```

### FDAP Version Alignment

Arrow, Parquet, and DataFusion must be version-compatible. Always use DataFusion's re-exported types:

```rust
// Use DataFusion's re-exports
use datafusion::arrow::array::StringArray;
use datafusion::parquet::arrow::ArrowWriter;

// Don't import arrow/parquet directly - version mismatch risk
use arrow::array::StringArray;  // may be wrong version!
```

### Check for Unused Dependencies

```bash
cargo machete --with-metadata  # Run before every commit
```

## Dead Code and Warnings

### No `#[allow(dead_code)]` Without Justification

```rust
// If needed, explain why
#[allow(dead_code)]  // Used by integration tests via `testing` feature
fn test_helper() { ... }

// Don't suppress without reason
#[allow(dead_code)]
fn mystery_function() { ... }  // Delete it or use it!
```

### Address Warnings Immediately

- Treat warnings as errors in CI: `RUSTFLAGS="-D warnings"`, but note that
  setting `RUSTFLAGS` *replaces* the per-target `rustflags` in
  `.cargo/config.toml` instead of merging with them. The release-artifact jobs
  therefore pass `rustflags: ""` and rely on clippy's explicit `-D warnings`
  for the gate; see `docs/operations/binaries.md`.
- Don't commit code with warnings
- Use `#[allow(...)]` only with documented justification

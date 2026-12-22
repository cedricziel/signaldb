# SignalDB Scripts

Utility scripts for development and operations.

## Ingest and operations journeys

Build both binaries with `cargo build --bin signaldb --bin signaldb-cli`.
Run `scripts/journeys/run.sh target/debug/signaldb` with Python 3.11 or newer,
`venv` and pip. Leave the monolith's default ports free. The script installs
the test clients in a temporary environment and starts the binary in a fresh
directory with SQLite and local storage.

The test provisions two tenants, datasets and API keys over HTTP. It sends
OTLP logs and metrics over gRPC and HTTP, traces over HTTP and Prometheus
remote_write samples. Tempo, Loki and Prometheus compatibility queries verify
the external clients' results and tenant isolation. The test then compares
Flight SQL, TraceQL, LogQL and PromQL CLI output with the seeded records.
It starts the MCP sidecar on a temporary loopback port and checks
`search_traces`, `search_logs` and `query_metrics` in one authenticated
session. CI runs it against the same release binaries as the live Explore suite.

A second monolith uses a separate temporary directory with self-monitoring
enabled. The HTTP API, CLI and MCP each trigger compaction of a different
closed hour. The test checks the dry-run plan, file counts, lease release and
unchanged log rows. It then uses Query IR to find the ingest request's own
trace under `_system` in the `_monitoring` dataset.

## Compose deployment journey

The **OTLP to Tempo through Compose** CI job builds the five service images
from the release artifacts. It starts PostgreSQL, MinIO, the writer, querier,
router, acceptor and compactor under a unique Compose project. The stack pins
the MinIO server and client by image digest. The CI override uses temporary WAL
mounts and sets an admin key for the router.

`python3 scripts/journeys/deployment.py` creates a tenant named `deployment`
and a dataset and API key on the router at port 3001 using
`JOURNEY_ADMIN_KEY`. It sends a unique OTLP span to the acceptor on port
4318 and waits for that span through Tempo. It then requests a compaction dry
run through the router, which fails if the compactor is not running or the
router cannot reach it. The job also checks for Parquet objects in MinIO. Run
this only on a fresh, disposable stack. The workflow removes its own project
and volumes on exit.

## Development Scripts

### `run-dev.sh` - Local Development Runner

Quick start for local development with local file storage (no Docker required).

**Basic usage:**
```bash
./scripts/run-dev.sh                    # Monolithic mode with SQLite
./scripts/run-dev.sh services           # Microservices mode
./scripts/run-dev.sh --with-deps        # Start PostgreSQL via Docker
```

**Features:**
- ✅ Zero configuration - works out of the box
- ✅ Local file storage (no MinIO needed)
- ✅ SQLite by default (no database setup)
- ✅ Automatic directory creation
- ✅ Graceful shutdown with Ctrl+C

**Storage locations:**
- Data: `.data/storage/` (Parquet files)
- WAL: `.data/wal/acceptor/`, `.data/wal/writer/`
- Logs: `.data/logs/*.log` (services mode)
- Databases: `.data/signaldb.db`, `.data/catalog.db`

**Modes:**
- **Monolithic** (default): Single process, stdout logs, easiest debugging
- **Services**: Separate processes, file logs, production-like

### `setup-dev-storage.sh` - Storage Directory Setup

Creates development storage directories for Docker Compose deployments.

```bash
./scripts/setup-dev-storage.sh
```

Creates:
- `data/writer-wal/` - Writer WAL files
- `data/acceptor-wal/` - Acceptor WAL files
- `data/writer-storage/` - Parquet data files
- `data/.gitignore` - Prevents committing data files

## Build Scripts

### `build-images.sh` - Docker Image Builder

Builds SignalDB Docker images using the multi-stage Dockerfile.

```bash
./scripts/build-images.sh               # Build all services
./scripts/build-images.sh writer        # Build specific service
```

Builds:
- `signaldb/acceptor:latest` - OTLP ingestion
- `signaldb/router:latest` - HTTP API + Flight
- `signaldb/writer:latest` - Data persistence
- `signaldb/querier:latest` - Query engine

## Deployment checks

Run `python3 scripts/check-deployments.py target/debug/signaldb` to check
startup in monolithic, microservice and hybrid layouts. To check only some
layouts, add their names: `monolithic`, `microservices` or `hybrid`. The script
fails if a service exits early or never becomes ready. The nightly database and
deployment matrix runs all three layouts on Linux and macOS, and the
**Deployment Test (microservices)** CI job runs the microservice layout. For ingest,
query and compaction checks, use the [journey suite](#ingest-and-operations-journeys).

## Quick Reference

| Script | Purpose | When to Use |
|--------|---------|-------------|
| `run-dev.sh` | Local development | Daily development, debugging |
| `setup-dev-storage.sh` | Setup Docker volumes | Before first `docker compose up` |
| `build-images.sh` | Build Docker images | CI/CD, custom image builds |
| `check-deployments.py` | Check deployment startup | Verify all three layouts start |

## Common Workflows

**Start developing (fastest):**
```bash
./scripts/run-dev.sh
```

**Start with Docker Compose:**
```bash
./scripts/setup-dev-storage.sh
docker compose up --build
```

**Build images only:**
```bash
./scripts/build-images.sh
```

**Test changes in production-like mode:**
```bash
./scripts/run-dev.sh services --with-deps --postgres
```

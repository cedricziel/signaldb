# SignalDB Grafana Datasource Plugin

Native Grafana datasource plugin for SignalDB - unified observability signal database.

## Features

- **Trace search** with TraceQL and **profile flamegraphs**
- **Arrow Flight Connectivity**: queries the router over Flight
- **Rust Backend**: High-performance backend using grafana-plugin-sdk
- **TypeScript Frontend**: Modern React-based UI with Grafana plugin SDK

## Quick Start

### Prerequisites

- Node.js >= 24 and pnpm 9.15.4
- Rust toolchain (for backend compilation)
- Linux x86-64 with glibc for the live browser suite

### Installation

From the repository root, install the workspace dependencies, build the plugin, and run its Rust backend tests.

```bash
pnpm install --frozen-lockfile
pnpm grafana:build
pnpm grafana:test
```

See [Live browser tests](#live-browser-tests) to run Grafana with a seeded SignalDB instance.

## Development Workflow

Run the following commands from `src/grafana-plugin`.

### Frontend Development

Watch mode for frontend changes:

```bash
pnpm run dev
```

### Backend Development

Build Rust backend:

```bash
pnpm run build:backend
```

Watch mode with cargo-watch:

```bash
pnpm run dev:backend
```

### Full Build

Build both frontend and backend:

```bash
pnpm run build
```

## Configuration

When adding the SignalDB datasource in Grafana, configure:

- **Router URL**: SignalDB Flight address reachable from Grafana (default `http://localhost:50053`)
- **Timeout**: Query timeout in seconds (default: 30)
- **Tenant ID** and **Dataset ID** are required for trace and profile queries. Enter the tenant and dataset slugs.
- **API Key** authenticates the datasource. Grant read access for the signals you query.

## Live browser tests

On Linux x86-64 with glibc, build the plugin and the monolith, then run the journey from the repository root.

```bash
pnpm --filter signaldb-datasource build
pnpm --filter signaldb-datasource exec playwright install chromium
cargo build -p signaldb-bin
scripts/journeys/run.sh target/debug/signaldb --grafana
```

The runner verifies the Grafana 12.2.0 archive against a pinned SHA-256 checksum and starts an isolated monolith on its default ports and Grafana on loopback port 3300. It seeds two tenants, provisions the plugin and three built-in datasources, and runs Playwright. The native TraceQL test checks for a specific span in the returned frame. The Tempo, Loki and Prometheus checks read the same tenant through Grafana's datasource proxy.

## Query Examples

### Traces (TraceQL)

```
{ name = "order-11" }
```

For metrics and logs, use Grafana's built-in Prometheus and Loki datasources. The native plugin still returns empty frames for these signals.

## Architecture

### Frontend

- TypeScript/React application
- Grafana plugin SDK (@grafana/data, @grafana/ui)
- Query and configuration editors
- Signal type selection

### Backend

- Rust binary using grafana-plugin-sdk
- gRPC communication with Grafana
- Flight client for SignalDB Router
- Query handling

## Project Structure

```
src/grafana-plugin/
├── backend/              # Rust backend
│   ├── src/
│   │   └── main.rs      # Datasource implementation
│   └── Cargo.toml
├── src/                  # TypeScript frontend
│   ├── components/      # React components
│   ├── datasource.ts    # DataSource class
│   ├── module.ts        # Plugin entry
│   ├── plugin.json      # Metadata
│   └── types.ts         # TypeScript types
├── dist/                # Build output
├── build-backend.sh     # Backend build script
├── docker-compose.yaml  # Dev environment
└── package.json         # pnpm config
```

## Troubleshooting

### Plugin Not Loading

- Ensure `GF_PLUGINS_ALLOW_LOADING_UNSIGNED_PLUGINS` includes `signaldb-signaldb-datasource`
- Check Grafana logs for plugin errors
- Verify backend binary exists in `dist/` directory

### Build Errors

- Ensure Node.js >= 24 is installed
- Run `pnpm install --frozen-lockfile` from workspace root
- For Rust errors, ensure Rust toolchain is up to date

### Connection Issues

- Verify SignalDB Router is running and accessible
- Check Router URL in datasource configuration
- Run a TraceQL selector against a known span to verify the connection

## Contributing

This plugin is part of the SignalDB project. See the main repository README for contribution guidelines.

## License

Apache-2.0 - See LICENSE file in the repository root.

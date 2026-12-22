---
audience: contributor
type: how-to
status: living
sources:
  - src/ui/e2e-live/**
  - src/ui/playwright.live.config.ts
---

# Run the UI end-to-end tests against a live backend

The UI has two Playwright suites:

| Suite  | Directory          | Command              | Backend                                           |
| ------ | ------------------ | -------------------- | ------------------------------------------------- |
| Mocked | `src/ui/e2e/`      | `pnpm test:e2e`      | None. Specs mock API calls with `page.route`.     |
| Live   | `src/ui/e2e-live/` | `pnpm test:e2e:live` | A real `signaldb` monolith with seeded telemetry. |

Use the live suite when you change a page that builds a Query IR document.
The mocked suite cannot detect a document that the server rejects, because
it never sends one to a server.

## Prerequisites

- A Rust toolchain on `PATH`.
- Node 24 and pnpm.
- Ports 3000, 4317 and 4318 free. The monolith uses fixed ports, so stop any
  local `signaldb` first.

## Run the suite

```bash
pnpm --filter signaldb-ui test:e2e:live
```

The script does these steps:

1. Builds `signaldb`, `signaldb-cli` and `signal-producer` (debug profile),
   then builds the UI bundle.
2. Starts the monolith against a temporary directory with a SQLite catalog,
   local file storage, an isolated WAL and a 1-second flush interval.
3. Creates a login user, then seeds the `rideshare` estate with
   `signal-producer`.
4. Polls `POST /api/v1/query` until the seeded traces are queryable.
5. Runs the specs in `src/ui/e2e-live/` serially against one backend.
6. Stops the backend and deletes the temporary directory.

## What fails a test

The fixture in `src/ui/e2e-live/fixtures.ts` fails a test when:

- any `/api/v1/*` response has status 400 or higher. The failure message
  contains the request body and the response body.
- the page throws an uncaught error.

The Logs spec checks the CLI-created user's session against `/api/v1/whoami`.
It filters by service, selects the last five minutes and checks the window
and rows returned by Query IR, then checks the histogram. A separate spec
opens a log's linked trace and compares the full trace ID with the waterfall.
The Traces spec reaches the waterfall from a trace group. Metrics charts
the seeded CPU gauge, and the service detail page must show numeric rate,
error and duration values.

The Profiles spec sends a span and two profiles over OTLP/HTTP. Only the
CPU sample links to the span. The trace lookup must return that profile ID
alone. Changing the profile type from allocations to CPU must replace the
allocation frame with the sampled CPU function in the flamegraph.

## Add a spec

1. Create `src/ui/e2e-live/<page>.spec.ts`.
2. Import `test` and `expect` from `./fixtures`, not from
   `@playwright/test`. Otherwise the API-failure check does not run.
3. Read the tenant, dataset and seeded service from the `liveEnv` fixture.
4. Trigger the action and wait for its result. An absent error banner also
   passes on a blank or still-loading page. For a query, click Run and wait
   for a result row. When empty data is legitimate, wait for the completed
   table or the explicit empty state.

## CI

The `UI E2E (live backend)` job in `.github/workflows/ci.yml` runs the suite
when core or UI code changes. It does not compile anything. It downloads
these artifacts from other jobs:

- `musl-binaries-amd64`: the release `signaldb` and `signaldb-cli`
  binaries that the Docker images ship.
- `e2e-tools-amd64`: the `signal-producer` binary.
- `ui-dist`: the production UI bundle.

The job sets `SIGNALDB_E2E_BIN_DIR` to the download directory, and global
setup starts the binaries from there instead of `target/debug`. You can set
the same variable locally to test prebuilt binaries.

When the job fails, download the `playwright-report-live` artifact for
traces and screenshots.

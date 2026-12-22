---
audience: user
type: how-to
status: living
sources:
  - src/acceptor/src/handler/prometheus_handler.rs
  - src/acceptor/src/middleware/auth.rs
  - src/common/src/flight/conversion/conversion_prometheus/to_otel.rs
---

# Send Prometheus metrics via remote_write

Goal: configure Prometheus (or any remote_write-compatible agent) to ship
metrics into SignalDB.

The acceptor's HTTP server exposes a Prometheus remote_write endpoint:

```text
POST http://<acceptor-host>:4318/api/v1/write
```

Send block-format Snappy protobuf with `Content-Encoding: snappy` and
`Content-Type: application/x-protobuf`. The acceptor checks both the wire
size and the decoded protobuf size against `[acceptor].max_request_body_bytes`
(default 64 MiB). A batch over either limit returns HTTP 413. Reduce the
batch size before retrying.

The endpoint supports remote_write protocol v1 and v2
(v2 adds native histograms and metadata). Incoming samples are converted
to OpenTelemetry metrics and stored in the same `metrics` table as OTLP
metrics, distinguished by `metric_type` (gauge/sum/histogram). Native
histogram samples (v2) are converted to OpenTelemetry exponential
histograms and stored with `metric_type = exponential_histogram`;
custom-bucket native histograms (NHCB) cannot be represented as exponential
histograms and are dropped with a warning in the acceptor logs.

In the other direction, when stored metrics are rendered as Prometheus
series, exponential histograms are downsampled to classic histograms
(`_bucket` with `le` bounds derived from the scale, plus `_count` and
`_sum`), so consumers without native-histogram support still see them.

## Prerequisites

- A running SignalDB acceptor (HTTP port 4318 by default).
- An API key and tenant ID — see [Authentication](authentication.md).

## Steps

### 1. Add a remote_write block to Prometheus

```yaml
remote_write:
  - url: http://signaldb:4318/api/v1/write
    authorization:
      type: Bearer
      credentials: sk-acme-prod-key-123
    headers:
      X-Tenant-ID: acme
      # X-Dataset-ID: production   # optional; omitted → tenant default
```

Prometheus sends the required encoding (snappy + protobuf) by default; no
encoding settings are needed.

### 2. Reload Prometheus

Reload or restart Prometheus so the new remote_write target takes effect.

## Verify

- A successful write returns **`204 No Content`**. Prometheus's
  `prometheus_remote_storage_samples_failed_total` metric should stay flat.
- Query the data back over SQL (see [Querying with SQL](querying-sql.md)):

```bash
signaldb-cli query --sql "SELECT * FROM metrics WHERE metric_type = 'gauge' LIMIT 5" \
  --api-key sk-acme-prod-key-123 --tenant-id acme
```

The acceptor converts and serializes every metric partition before writing
any of them. A conversion error (`400`) leaves the write-ahead log unchanged.
A storage failure (`503`) can occur after some partitions are durable, so
Prometheus should retry the whole request.

When Prometheus resends a write it already sent (say its
remote-write timeout fired while SignalDB was still answering), a
byte-identical resend within `[writer].ingest_dedup_window` (default 1 hour)
is acknowledged without storing the samples a second time, whichever acceptor
it reaches.

## Troubleshooting

| Symptom                                                           | Cause                                                                                      | Fix                                                                                                                                                                                                                      |
| ----------------------------------------------------------------- | ------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `401 Missing Authorization header` / `Missing X-Tenant-ID header` | Auth headers not configured                                                                | Add the `authorization` and `headers` blocks shown above                                                                                                                                                                 |
| `401`                                                             | API key invalid or revoked                                                                 | Check the key — see [Authentication](authentication.md)                                                                                                                                                                  |
| `403`                                                             | Key not valid for that tenant/dataset                                                      | Use a key issued for the tenant in `X-Tenant-ID`                                                                                                                                                                         |
| `400` decode error                                                | Body is not snappy-block-compressed protobuf                                               | Use a standard remote_write client; do not gzip or send framed snappy                                                                                                                                                    |
| `400` conversion error                                            | Decoded write request could not be converted to OTEL metrics (malformed sample/label data) | Deterministic — the same batch will fail again; fix the client-side data, do not just retry                                                                                                                              |
| `503`                                                             | WAL unavailable (transient backend issue)                                                  | Safe to retry; Prometheus does this automatically                                                                                                                                                                        |
| `429`                                                             | Per-tenant ingest rate limit hit                                                           | Prometheus retries automatically; the response carries `Retry-After`, `X-RateLimit-Limit`, and `X-RateLimit-Burst` computed from the tenant's actual budget state, so ask your operator about tenant limits if it recurs |
| `429` mentioning `quota_exceeded`                                 | Tenant is at or over its storage quota (`max_storage_bytes`)                               | Retries will not help until data is deleted, retention shortens, or the quota is raised — talk to your operator                                                                                                          |

---
audience: operator
type: how-to
status: living
sources:
  - deploy/kubernetes/signaldb-writer.yaml
  - src/common/src/wal/**
  - src/acceptor/src/cli.rs
  - src/writer/src/cli.rs
---

# WAL Persistence Configuration

SignalDB implements Write-Ahead Logging (WAL) to provide durability guarantees for incoming observability data. This document describes WAL configuration, deployment patterns, and operational best practices.

## Overview

✅ **Production Ready**: SignalDB's WAL implementation provides comprehensive durability with crash recovery, automatic replay, and configurable persistence policies.

### WAL Architecture

```
OTLP Client → Acceptor → WAL (Disk) → Writer → Parquet Storage
     ↓           ↓         ↓          ↓           ↓
   gRPC/HTTP   Flight   fsync()   Flight   Object Store
```

### Durability Guarantees

1. **Before Acknowledgment**: All OTLP data is written to WAL before client acknowledgment
2. **Crash Recovery**: Unprocessed WAL entries are automatically replayed on service restart
3. **Entry Tracking**: WAL entries are marked as processed only after successful storage
4. **Concurrent flushes** wait for earlier writes to the same WAL to reach disk before reporting success.

If a flush fails, the WAL keeps the batch in memory for retry. Once the
buffer fills, new appends to that tenant, dataset, and signal must wait
for a successful flush or return an error. Persistent write failures can
therefore surface as increased ingest latency followed by rejected writes.
Check free space and filesystem errors on the affected WAL volume. A batch
that has only reached memory can still be lost on restart.

For writer deliveries with an `ingest_id`, a failed sync keeps the id
reserved and the entry hidden from the Iceberg drain. A retry attempts
the sync again and can only succeed once the original delivery is durable.
After restart, duplicate detection depends on the entries still present on
that writer's volume and the configured deduplication window.

In monolithic mode, in-flight segment writes continue on the supervisor
runtime when a listener exceeds its graceful shutdown deadline. The
acceptor and writer both flush after the listener groups stop.

### Service WAL Usage

Each service keeps its WAL in a per-service subdirectory of the configured base directory (`[wal].wal_dir`, default `.data/wal`):

- **Acceptor Service**: `{wal_dir}/acceptor` (default: `.data/wal/acceptor`), overridable via `ACCEPTOR_WAL_DIR`
- **Writer Service**: `{wal_dir}/writer` (default: `.data/wal/writer`), overridable via `WRITER_WAL_DIR`

⚠️ **Production Warning**: Default WAL directories use local paths that **will not persist** across container or pod restarts. Configure persistent volumes for production deployments.

## Configuration

The WAL base directory is set in the `[wal]` TOML section and applies to both services. Precedence per service:

1. Service-specific override (`ACCEPTOR_WAL_DIR` / `WRITER_WAL_DIR` env var, or `--wal-dir` CLI flag) — points at the **full** service directory
2. `[wal].wal_dir` from `signaldb.toml` (or `SIGNALDB__WAL__WAL_DIR`) with `/acceptor` or `/writer` appended
3. Built-in default `.data/wal`, i.e. `.data/wal/acceptor` and `.data/wal/writer`

### Environment Variables

| Variable                               | Default              | Description                                                                                                                                                  |
| -------------------------------------- | -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `ACCEPTOR_WAL_DIR`                     | `{wal_dir}/acceptor` | Full WAL directory for acceptor service (override)                                                                                                           |
| `WRITER_WAL_DIR`                       | `{wal_dir}/writer`   | Full WAL directory for writer service (override)                                                                                                             |
| `SIGNALDB__WAL__WAL_DIR`               | `.data/wal`          | Base WAL directory (figment; equivalent to `[wal].wal_dir`)                                                                                                  |
| `SIGNALDB__WAL__MAX_INSTANCES`         | `256`                | Soft cap on cached WAL instances per service (figment; equivalent to `[wal].max_instances`)                                                                  |
| `SIGNALDB__WAL__DEAD_LETTER_RETENTION` | `30d`                | How long a dead-lettered entry is kept before the retention sweep deletes it; `0s` disables the sweep (figment; equivalent to `[wal].dead_letter_retention`) |

There are no `[wal.acceptor]`/`[wal.writer]` TOML subsections; the per-service overrides are env/CLI only.

### TOML Configuration

The `[wal]` section in `signaldb.toml` uses a single block:

```toml
[wal]
wal_dir = ".data/wal"
max_segment_size = 67108864     # 64MB segments
max_buffer_entries = 1000       # Buffer 1000 entries
flush_interval = "30s"          # Flush every 30 seconds
max_buffer_size_bytes = 134217728  # 128MB
max_instances = 256             # Soft cap on cached WAL instances; 0 = unbounded
dead_letter_retention = "30d"   # How long a dead-lettered entry is kept before the retention sweep deletes it; "0s" disables the sweep
```

Note: segment size, buffer, and flush tuning currently ship as built-in defaults compiled into the services (64MB segments, 1000-entry buffer, 30s flush; the acceptor uses more aggressive per-signal settings for logs and metrics). The `[wal]` TOML block matches these defaults but the services do not yet read the tuning knobs from it — of the `[wal]` settings, `wal_dir`, `max_instances`, and `dead_letter_retention` change runtime behavior today.

`max_segment_size` caps **both** the entry-log file and the payload data file. Because payloads dominate size (the log holds only fixed-size per-entry metadata), rotation is driven in practice by the data file crossing the cap; a segment is sealed and a new one started before either file exceeds it. This keeps individual segments small, bounds recovery cost, and keeps data-file offsets well clear of the 4 GB (2³²) range.

## Docker Compose Configuration

Configure persistent volumes for WAL directories:

```yaml
services:
  signaldb-writer:
    image: signaldb/writer:latest
    environment:
      WRITER_WAL_DIR: "/data/wal"
    volumes:
      # Persistent WAL storage to survive container restarts
      - writer-wal:/data/wal
    # ... other configuration

  signaldb-acceptor:
    image: signaldb/acceptor:latest
    environment:
      ACCEPTOR_WAL_DIR: "/data/wal"
    volumes:
      # Persistent WAL storage to survive container restarts
      - acceptor-wal:/data/wal
    # ... other configuration

volumes:
  writer-wal:
    driver: local
    driver_opts:
      type: none
      o: bind
      device: ./data/writer-wal
  acceptor-wal:
    driver: local
    driver_opts:
      type: none
      o: bind
      device: ./data/acceptor-wal
```

## Writer routing identity

Give each writer replica a separate persistent WAL root. The writer locks
`routing.id` there before recovery and keeps the lock while registered.
A second writer using that path fails to start. The filesystem must support
exclusive file locks. Keep this file with the WAL when moving or restoring a
replica. Never copy it to a new replica that will run alongside the original.
A new volume gets a new identity. The per-signal `writer.id` files still
identify individual WALs for commit recovery.

## Kubernetes Configuration

The [writer manifest](https://github.com/cedricziel/signaldb/blob/main/deploy/kubernetes/signaldb-writer.yaml) runs
three writers as a StatefulSet. The headless Service governs pod identity.
The existing `signaldb-writer` ClusterIP remains available on port 50051.
Each writer advertises its pod IP to discovery.

| Storage | Mount | Ownership |
| --- | --- | --- |
| `wal-storage-signaldb-writer-0`, `-1`, `-2` | `/data/wal` | One 10 GiB claim per ordinal, retained on scale-down and StatefulSet deletion |
| `signaldb-tables` | `/data/storage` | One 100 GiB ReadWriteMany claim shared by all writers, queriers and compactors |

Use Kubernetes 1.32 or newer for the explicit retention policy. Choose a CSI
storage class supporting `ReadWriteOncePod` and file locks for the WAL and
a class supporting `ReadWriteMany` for tables. Set `storageClassName` separately
in the claim template and table claim if the default class cannot serve both.
The image runs as UID and GID 1000. Check that the volume driver honors
`fsGroup` or provision writable directories for that user.

For a new installation, create the `signaldb-postgres` Secret in the workload
namespace with key `dsn` containing the PostgreSQL connection URI. The example
uses it for the database, discovery and Iceberg catalog. Configure the other
services to use the same backends. Mount the shared table claim at the same
path on queriers and compactors and set `SIGNALDB_STORAGE_DSN=file:///data/storage`.
For object storage, use the same object store DSN and credentials across
services and omit the table claim, volume and mount. Keep the WAL claims.
Pin the writer image to a tested digest before a production rollout.

### Migrate from the shared-claim Deployment

Do this before applying the new manifest. A Deployment and StatefulSet with
the same name can coexist and select the same pods.

1. Pause ingestion, drain pending writes where possible and record the actual
   catalog URIs, table locations and volume bindings. The old example's
   `SIGNALDB_STORAGE_ADAPTERS_LOCAL_URL` does not set the current storage DSN.
   Verify where the data lives and preserve any pod-local data before stopping
   pods. If multiple writers used one WAL, check for overlapping segments or
   corruption before replay.
2. Scale the old Deployment to zero and wait for every old writer to exit.
   Quiesce other table writers, including compactors. Take consistent backups
   of the catalogs, `signaldb-writer-wal`, `signaldb-writer-data` and any other
   storage in use. Keep the original PVCs and backups intact. Remove only
   the stopped Deployment controller.
3. Preserve the existing catalog connections and table paths. If moving the
   old table files, provision `signaldb-tables` first and copy the complete
   tree offline, preserving permissions and relative paths. Verify the copy
   against the catalog before cutover. Do not edit a bound claim's access mode.
4. Pre-create `wal-storage-signaldb-writer-0` from the WAL claim template
   in the same namespace. Restore the complete old WAL root there once,
   including any `routing.id`, per-stream `writer.id` files and checkpoints.
   Use an offline copy pod or a volume snapshot restore. Unmount the copy
   pod before starting the writer. Leave the other ordinals empty so they
   receive independent identities.
5. Apply the manifest with `replicas: 1` first. Confirm ordinal zero opens
   the restored WAL and drains pending entries. Check historical queries
   against the shared tables. Then apply the three-replica manifest, check
   the claims and identities below, and resume traffic. Retain the old
   volumes until recovery is verified. Once new writes arrive, rolling
   back to the original snapshot alone would lose those writes.

### Verify replacement

Run these checks in the workload namespace. Expect three distinct bound WAL
volumes and three distinct IDs. Each pod must refer to the claim matching its
ordinal. All three should also mount `signaldb-tables` in the filesystem example.

```bash
kubectl rollout status statefulset/signaldb-writer
for i in 0 1 2; do
  pod=signaldb-writer-$i
  claim=$(kubectl get pod "$pod" -o jsonpath='{.spec.volumes[?(@.name=="wal-storage")].persistentVolumeClaim.claimName}')
  test "$claim" = "wal-storage-$pod" || exit 1
  kubectl get pvc "$claim"
  kubectl exec "$pod" -- cat /data/wal/routing.id
  echo
done
```

Repeat after a normal pod replacement. The replacement must show the same
claim, bound volume and routing ID for its ordinal, even if its pod IP changed.

## Storage Requirements

### Performance Considerations

- **WAL Storage**: Use fast storage (SSD/NVMe) for optimal write performance
- **Storage Class**: In Kubernetes, use high-performance storage classes
- **IOPS**: Ensure adequate IOPS for write-heavy workloads

### Capacity Planning

- **Writer WAL**: Size based on ingestion rate and flush frequency
  - Typical: 5-20GB for high-volume deployments
  - Formula: `max_segment_size * max_segments + buffer`
- **Acceptor WAL**: Generally smaller than writer WAL
  - Typical: 1-5GB for most deployments

### Recommended Storage Classes

| Environment | Storage Class | Performance          |
| ----------- | ------------- | -------------------- |
| Development | `standard`    | Standard disk        |
| Staging     | `fast`        | SSD                  |
| Production  | `fast-ssd`    | High-performance SSD |
| High-volume | `ultra-ssd`   | NVMe with high IOPS  |

## WAL Implementation Details

### Directory Structure

Both the acceptor and the writer keep one WAL per tenant/dataset/signal
combination, so a poisoned segment, a slow fsync, or lock contention on one
tenant's WAL cannot stall another tenant's **append** path. (The writer's
background drain still walks those WALs one at a time, so a tenant with slow
Iceberg commits delays other tenants' commits within a cycle — failures are
isolated, commit latency is not.) Each WAL directory uses a segment-based
structure:

```text
/data/wal/                          # ACCEPTOR_WAL_DIR or WRITER_WAL_DIR
├── routing.id                      # Writer root only, stable across restarts
└── acme/                           # Tenant
    └── production/                 # Dataset
        └── traces/                 # Signal type
            ├── wal-0000000000.log    # Segment entry records (framed + CRC)
            ├── wal-0000000000.data   # Segment payload records (framed + CRC)
            ├── wal-0000000000.index  # Processed-entry index
            ├── writer.id             # Stable identity of this WAL directory
            └── dead-letter/          # Entries retired so they stop blocking
                ├── <entry_id>.bin                        # Preserved payload
                ├── <entry_id>.rejected.json              # Why the writer refused it
                ├── <entry_id>.unreadable.json             # Marker; no bytes recoverable
                ├── <entry_id>.corrupt.bin                 # Raw bytes of a payload record
                                                           # that failed its CRC on read
                └── segment-<id>-offset-<offset>.corrupt.bin  # Raw bytes of a log
                                                               # record that failed its
                                                               # CRC / decode on replay
```

Every other marker is keyed by `<entry_id>`, because it is produced by code
that has a successfully-decoded `WalEntry` in hand. The `.corrupt.bin`
marker is the one exception: it exists precisely because the entry's id
could not be recovered (the record that would have named it is what failed
to deserialize), so it is keyed by `segment-<segment_id>-offset-<offset>` —
its physical location in the `.log` file — instead.

A writer WAL is opened lazily, on the first write for that
tenant/dataset/signal. Directories left behind by a previous run are opened at
startup as well, so entries pending from before a restart drain even if that
tenant sends no new traffic.

#### Upgrading a writer from the single-WAL layout

Writers before this change kept one WAL for every tenant, with its segments
lying directly in `{wal_dir}/writer` instead of in a
`{tenant}/{dataset}/{signal}` tree. No operator step is needed: on startup the
writer adopts any such segments as a drain-only WAL, logging

```text
WARN Adopting legacy single-directory WAL segments for draining; new writes use the per-tenant/dataset/signal tree
```

Their pending entries are processed normally: an entry that carries routing
metadata is routed by it, and one that does not falls back to `default` /
`default`, which is where a pre-upgrade writer put it. New writes always go to
the per-tenant tree, so nothing is ever added to the legacy directory.

Once every adopted entry has been drained, the segments are reclaimed by the
regular WAL cleanup sweep (below) and the `WARN` stops on the next restart. A
segment holding even one undrained entry stays, so a repeating warning means
those entries are not being processed — check the writer's WAL backlog gauge
and `dead-letter/` before removing anything by hand:

```bash
# With the writer stopped, after its last shutdown flush completed cleanly:
rm -f /data/wal/writer/wal-*.log /data/wal/writer/wal-*.data /data/wal/writer/wal-*.index
```

Leave the per-tenant subdirectories (`/data/wal/writer/{tenant}/…`) alone —
only the segment files sitting _directly_ in the writer's WAL directory belong
to the legacy layout.

### Processed-entry checkpoints

The WAL stages each processed-entry list in a sibling `.index.tmp` file.
After a restart, replay uses the published `.index` and ignores unfinished
staging files. Leave them in place. The next checkpoint for that segment
replaces any stale staging file.

A failed checkpoint leaves entries pending in memory for retry. Check
available disk space and directory permissions. The WAL needs room for
both the current and replacement indexes while saving a checkpoint.

### Segment cleanup

Both the acceptor and the writer sweep their WALs at the end of every
processing pass, at most once per `cleanup_interval_secs` (default 300s).

Cleanup deletes only sealed segments whose entries are **all** processed.
It leaves the active segment and every partially processed segment intact,
so interrupted cleanup cannot discard a pending payload. The former
`compaction_threshold` setting has no effect.

A `.deleting` file is the renamed log of a fully processed segment.
Leave it in place. If cleanup stops before removing the associated
`.data` and `.index` files, the next WAL open uses this marker to finish
deletion. Files left by older versions without a marker are preserved
because a missing log alone cannot prove that processing finished.

One pending entry can keep an entire segment on disk. Allow space for
these segments when sizing the WAL volume. If disk use stays high, check
`signaldb.wal.entries_pending` by tenant, dataset, signal and role. Once
the last pending entry clears, the next sweep can reclaim the sealed segment.

### Idle WAL eviction

The same sweep then closes and drops any WAL that has taken no append for 15
minutes **and** holds no unprocessed entries. The next write for that
tenant/dataset/signal reopens it.

This bounds resource use. One WAL per `(tenant, dataset, signal)` holds three
open file descriptors and one flush timer, and before this nothing ever
released them: 200 tenants × 2 datasets × 4 signals is ~4800 descriptors in the
writer alone, doubled in monolithic mode. Past `RLIMIT_NOFILE`, new WALs fail
to open inside `do_put` and existing ones fail segment rotation mid-flush —
a write-path failure on data whose durability was already acknowledged.

A WAL with unprocessed entries is never evicted: the cached instance is what
the drain loops iterate, so dropping it early would stall that tenant until new
traffic arrived.

`signaldb.wal.instances` is the gauge to watch; it now goes down as well as up.
A count that keeps climbing with no traffic growth means WALs are not draining.

### Instance cap

Idle eviction only reclaims WALs that have gone _quiet_. It does nothing for a
deployment whose concurrently-**active** `(tenant, dataset, signal)`
cardinality alone is large enough to exhaust `RLIMIT_NOFILE`: a WAL touched by
every idle window (that is what "actively written" means) never crosses the
threshold, so idleness alone does not bound how many instances a busy fleet
holds open at once.

`[wal].max_instances` (default 256, `0` = unbounded) adds a second, soft
bound on top of idle eviction. On a cache miss, `WalManager` tries to evict
the least-recently-appended WAL that is **provably drained and
unreferenced** — no buffered or unprocessed entries, and no caller still
holding a clone of it — with a 5-second minimum idleness to damp thrashing
under normal traffic. The cap only ever bounds this drained, unreferenced
tail: a WAL with entries outstanding, or one a writer currently holds, is
never a candidate, so a backlogged startup discovery pass (or a fleet that
writes every key more often than 5 seconds) can legitimately sit — and the
`signaldb.wal.instances` gauge legitimately read — above the configured cap.
The cap is a soft target, not a hard ceiling: **a write is never failed to
honour it.** When nothing qualifies for eviction, the write proceeds over the
cap and `signaldb.wal.instance_cap_hits{outcome="over_cap"}` counts it,
alongside a warning logged at most once a minute.

At startup, after WAL discovery, each service also compares its
`RLIMIT_NOFILE` soft limit against the descriptor demand implied by
`max(max_instances, currently-open WAL count) × 3 fds + a fixed reserve` and
logs a warning — never a hard failure — when that headroom looks thin. Raise
`RLIMIT_NOFILE` (`ulimit -n`), or lower `[wal].max_instances`, whichever the
deployment can do.

### Data Flow with WAL

1. **Acceptor receives OTLP data**
2. **Data written to Acceptor WAL** (durability checkpoint)
3. **Client acknowledgment sent** (data is durable)
4. **Data forwarded to Writer via Flight** (Storage capability)
5. **Writer appends to its own WAL and confirms** — the confirm does **not** wait for the Iceberg commit
6. **Writer's background loop commits to Parquet/Iceberg asynchronously**, coalescing pending entries per `(tenant, dataset, table)` per `[writer].commit_interval` / `max_uncommitted_rows` (see the Configuration reference)
7. **WAL entries marked as processed** (cleanup eligible)

Because step 6 is asynchronous, freshly-ingested data is queryable only once the
background loop commits it (bounded by `commit_interval`, default 5s). This
decouples ingest acknowledgement latency from Iceberg/catalog latency and caps
the catalog-metadata write rate. A caller needing immediate queryability forces
a commit with the Writer Flight `do_action("flush")`.

### Recovery Process

On service restart:

1. **WAL scan**: Identify unprocessed entries
2. **Automatic replay**: Reprocess unprocessed entries
3. **Resume normal operation**: Continue with new data

The recovered backlog is logged at startup
(`signaldb.wal.recovered_pending`) and seeded into
`signaldb.wal.entries_pending`, so the pending gauge counts entries carried
over from the previous process as well as ones appended by this one. Without
that seed the gauge drifts negative after every restart that recovers a
backlog, since those entries are decremented when processed but were
incremented by a process that is gone.

Replay is budgeted, not all-at-once: each drain cycle decodes at most
`[writer].max_drain_bytes_per_cycle` (default 256 MiB) of backlog per WAL,
oldest entries first, so a multi-GB backlog left by a long outage drains over
several cycles instead of being decoded to Arrow in a single tick — which
would risk OOM-killing the writer into a crash loop that never makes progress.
See the Configuration reference for the knob and
`signaldb.writer.entries_deferred_by_budget`.

#### Record Framing and Checksums

Every WAL record carries a length and a CRC-32 of its payload, and every
`.log` file opens with a format header (`SDBW` magic + version). The exact
layout is documented in
[Storage Layout](../architecture/storage-layout.md#record-framing-format-v1).
Operationally this means:

- **Corruption is attributable.** A damaged record is reported against the
  entry it belongs to (`entry_id`, `tenant_id`, `dataset_id`, `signal`,
  `segment_id`, `data_offset`), never as an anonymous Arrow parse error.
- **Corruption is skippable.** One bad record never blocks the records around
  it: replay resyncs on the next `.log` record, and a bad `.data` record fails
  only its own read.
- **Legacy (pre-framing) segments keep working.** A segment without the
  format header is read on the old layout, sealed against new writes and
  deleted once fully processed. The service logs a
  `WAL segment uses the legacy unframed format` warning per legacy segment on
  open. No operator action is needed, and nothing converts a segment in place.
  A `.log` file whose header names a version this build does not know is
  refused at open with a clear error (a downgrade after an upgrade that
  bumped the format).

`signaldb.wal.corrupt_entries` carries a `record` attribute: `log` for a
`.log` record that failed replay, `data` for a `.data` record that failed its
integrity check on read (with a `signal` attribute).

#### Corrupted Entry Records During Replay

Replay reads a segment's `.log` file as a sequence of `[u32 length][u32
crc32][bincode-encoded WalEntry]` records after the segment header. Two
distinct failures can occur while walking that sequence, and they are handled
differently:

- **Torn tail** (short read): the length prefix or the payload it describes
  runs past the end of the file — the shape of a crash or kill mid-write.
  Framing is unrecoverable past this point, so replay stops and logs a
  `WAL segment tail truncated` warning naming the segment and byte offset.
  Every entry before the tear is preserved; the incomplete final record is
  dropped.
- **Content corruption** (framing intact, payload damaged): the length
  prefix is valid and an in-bounds byte range was read, but that range fails
  its CRC or does not deserialize as a `WalEntry` — for example a bit flip
  or partial overwrite from an OOM kill or disk fault landed inside an
  otherwise complete record. Because the framing is intact, the byte offset
  of the _next_ record is still known, so replay **skips the corrupt record
  and continues** rather than aborting: it logs a `WAL entry record corrupt
during replay` error naming the segment and offset, increments the
  `signaldb.wal.corrupt_entries{record="log"}` counter, quarantines the raw
  record bytes to
  `<wal_dir>/dead-letter/segment-<segment_id>-offset-<offset>.corrupt.bin`,
  and resumes at the next record.

  This is a genuine, permanent loss of that one entry: the `WalEntry`
  metadata record — which carries the `data_offset`/`data_size` needed to
  locate its payload in the segment's `.data` file, plus its
  `tenant_id`/`dataset_id`/`operation` — is what failed to decode, so the
  associated payload bytes are orphaned and unreachable through the normal
  read path even if they are themselves intact. The quarantined
  `.corrupt.bin` file (the raw, still-corrupted metadata record bytes) is
  the only remaining copy; there is no automatic recovery from it, only
  manual forensic inspection (`hexdump`, or diffing against a healthy
  entry's known layout) if the tenant/dataset/data range needs to be
  reconstructed by hand.

This distinction matters operationally: treating content corruption like a
torn tail (aborting replay) would silently discard every entry _after_ the
corrupt one on every single restart, and because the corrupt bytes are
persistent on disk, the service would hit the same record and fail identically
on every subsequent restart — a permanent crash loop rather than a one-time
loss of a single entry (issue #1033). A failed quarantine write (disk full,
permissions) is logged and swallowed rather than propagated, for the same
reason: it must never turn into another way to re-trigger the crash loop it
exists to prevent.

### Write Integrity

Each entry records the byte offset of its payload in the segment's `.data`
file, and reads seek to that offset. The offset is therefore authoritative:
appends **seek to the tracked offset and overwrite**, rather than relying on the
OS append mode (`O_APPEND`) to place bytes at the physical end of file. This
makes a short write self-correcting — if a payload write lands only some of its
bytes and then errors (for example under disk pressure), the offset counter is
not advanced, so the next append seeks back to the same offset and overwrites
the partial bytes. A single short write can therefore no longer shift every
subsequent entry in the segment, which previously corrupted the Arrow framing of
all following entries.

### Corrupt or Unreadable Entries

When a file is missing or the operating system reports a read error, the
acceptor and writer leave the entry pending for retry. Check the volume
mount, permissions and file descriptor limits. Restore access to the
original file. If the WAL could not open during startup, reopen it after
restoring the file. Creating an empty replacement would make every pending
payload in that file appear truncated.

An entry can become unreadable — a truncated or partial data write, an entry
whose stored byte range runs past the data file, a `.data` record whose CRC no
longer matches its payload — or readable but undecodable (bytes that are not a
valid Arrow IPC stream). One such entry must not wedge the processing loop, so
the writer (and the acceptor's retry consumer) handle it in three steps:

1. **Bounds and integrity check first**: before handing bytes to the Arrow
   decoder, the WAL validates the entry's byte range against the actual
   data-file length and then verifies the record header (magic, length, CRC).
   A failure is a precise error naming the entry and segment, rather than an
   opaque parse error later; the damaged record's raw bytes are quarantined
   as `dead-letter/<entry_id>.corrupt.bin` and
   `signaldb.wal.corrupt_entries{record="data"}` is incremented.
2. **Attributed diagnostics**: route, read, deserialize, and dead-letter
   failures log `tenant_id`, `dataset_id`, `signal`, `data_offset`, and
   `data_size`, so a burst of failures is attributable to the affected tenant
   and signal instead of an anonymous flood.
3. **Retire without blocking neighbours**: an _unreadable_ entry (bounds or
   integrity failure) is deterministic, so it is retired on first sight with
   a `<entry_id>.unreadable.json` marker and marked processed; an
   _undecodable_ entry is retried a bounded number of times and then moved to
   `<wal_dir>/dead-letter/<entry_id>.bin` with its raw payload preserved.
   Either way the entries around it keep processing in the same cycle.

Inspect the preserved payloads and the reported failure before taking
action. Removing a whole segment can discard other pending entries.

### Entries the Writer Refuses

The acceptor's retry consumer faces a different failure: an entry that reads
and deserializes cleanly, but that the writer will not accept — a batch that
cannot be shaped into its target table, such as a null in a column the table
declares non-nullable. The verdict is a property of the bytes, so it is
identical on every retry.

The consumer classifies each forward failure before deciding:

- **The writer refused the batch** (`InvalidArgument`, `FailedPrecondition`,
  `OutOfRange`, `Unimplemented`) — the entry is dead-lettered and the pass
  continues to the entries behind it.
- **Anything else**, including `Internal` and an unreachable writer, is
  treated as transient: the pass stops for this WAL and retries next cycle,
  and nothing is discarded.

The default is deliberately asymmetric. A rejection misread as transient only
costs retries; a transient failure misread as a rejection discards data the
writer would have accepted.

Retiring the entry matters as much as preserving it: until it is marked
processed it stays in the unprocessed set, every later pass walks it again,
and its segment can never be reclaimed. One refused entry blocking a pass is
enough to stop a WAL draining entirely.

Rejected payloads are intact and replayable once the underlying cause is
fixed, so they are preserved as `<entry_id>.bin` alongside an
`<entry_id>.rejected.json` marker recording the entry's identity and the
writer's reason. That marker is what distinguishes them from unparseable
payloads in the same directory — check it before replaying anything:

```bash
# Why entries were refused, newest first
cat /data/wal/*/*/*/dead-letter/*.rejected.json | jq -r '.reason'
```

A recurring reason across many entries points at a systematic conversion or
schema fault rather than isolated corruption.

#### Replaying, listing, and purging dead-lettered entries

`signaldb wal dead-letter list|replay|purge` operates on one WAL's
`dead-letter/` directory directly. Run it on the node that owns the WAL
directory; `--wal-dir` is the same _base_ directory as `[wal].wal_dir` /
`ACCEPTOR_WAL_DIR` / `WRITER_WAL_DIR` (e.g. `/data/wal/acceptor`), not the
`dead-letter/` path itself:

```bash
# Counts and bytes by kind
signaldb wal dead-letter list \
  --wal-dir /data/wal/acceptor --tenant acme --dataset production --signal metrics

# Re-append every intact, decodable rejected payload — once the rejection
# cause is fixed — and remove it from dead-letter on success
signaldb wal dead-letter replay \
  --wal-dir /data/wal/acceptor --tenant acme --dataset production --signal metrics \
  --kind rejected

# See what replay/purge would do without touching anything
signaldb wal dead-letter replay ... --dry-run

# Discard entries outright (e.g. confirmed-unreplayable ones)
signaldb wal dead-letter purge \
  --wal-dir /data/wal/acceptor --tenant acme --dataset production --signal metrics \
  --kind unreadable
```

`replay` opens a live `Wal` for that tenant/dataset/signal and re-appends
each payload through the same `Wal::append` path ingest uses, so the
acceptor's retry consumer or the writer's drain loop picks it up through the
normal path on its next pass — nothing about replay is special-cased once
the entry is back in the WAL. A payload that fails to decode
(`bytes_to_record_batch`) is left in place and counted rather than replayed,
since replaying a still-broken payload would only recreate the failure that
dead-lettered it. `--kind` restricts to `rejected` or `unreadable`; omit it
to operate on everything (`unreadable` entries have no recoverable payload,
so `replay` always leaves them in place and counts them — `purge` is the
only way to clear them).

The WAL format does not coordinate two processes writing the same
directory: prefer running `replay` during a lull in traffic for that tenant,
or briefly stop the owning service first if the WAL is under heavy write
load.

## Permissions

Ensure proper file system permissions:

- **User**: Container user (typically UID 1000)
- **Permissions**: Read/write access to WAL directory
- **SELinux**: Configure appropriate labels if enabled

### Docker Example

```bash
# Create WAL directories with proper permissions
mkdir -p ./data/writer-wal ./data/acceptor-wal
chown 1000:1000 ./data/writer-wal ./data/acceptor-wal
chmod 755 ./data/writer-wal ./data/acceptor-wal
```

### Kubernetes Security Context

```yaml
spec:
  template:
    spec:
      securityContext:
        runAsUser: 1000
        runAsGroup: 1000
        fsGroup: 1000
      containers:
        - name: writer
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
```

## Performance Tuning

Segment size, buffer size, and flush interval are currently built-in per-signal defaults and are not runtime-configurable:

| Service  | Signal  | Segment size | Buffer entries | Flush interval |
| -------- | ------- | ------------ | -------------- | -------------- |
| Acceptor | Traces  | 64MB         | 1000           | 30s            |
| Acceptor | Logs    | 64MB         | 2000           | 15s            |
| Acceptor | Metrics | 128MB        | 5000           | 10s            |
| Writer   | All     | 64MB         | 1000           | 30s            |

Tuning WAL throughput today means tuning the storage underneath it (see Storage Requirements above).

## Monitoring and Alerting

### Key Metrics

- **WAL Disk Usage**: Monitor disk space consumption
- **WAL Segment Count**: Track number of segments
- **WAL Flush Latency**: Monitor write performance (`signaldb.wal.flush.duration`)
- **WAL Errors**: Alert on WAL operation failures
- **Unprocessed Entries**: Monitor processing lag (`signaldb.wal.entries_pending`)
- **Open WAL instances** (`signaldb.wal.instances`): one per tenant/dataset/signal, opened on first write, closed by idle eviction or the `[wal].max_instances` cap. Each holds three file descriptors and a flush timer, so this gauge is the early warning for file-descriptor pressure in a deployment that keeps adding tenants
- **Instance cap hits** (`signaldb.wal.instance_cap_hits`): a `get_wal` miss that found the cache at or over `[wal].max_instances`, labelled `outcome="evicted"` or `outcome="over_cap"`. A sustained `over_cap` rate means the cap is too low for how often this deployment's WALs are actually written
- **Skipped WALs** (`signaldb.wal.list_failures`): a WAL whose entries could not be listed is skipped for that processing cycle; a non-zero rate means some tenant's backlog is not draining
- **Dead-lettered entries/bytes** (`signaldb.wal.dead_letter_entries`, `signaldb.wal.dead_letter_bytes`): the true on-disk state of every WAL's `dead-letter/` directory, by `signaldb.tenant.id`, `signaldb.dataset.id`, `signal`, `role` (`acceptor`|`writer`), and `kind` (`rejected`|`unreadable`). A sustained non-zero `rejected` count is actionable — those payloads are intact and replayable once their cause is fixed — while `unreadable` cannot be replayed. Both are swept by `[wal].dead_letter_retention` (default 30d), so persistent growth means the sweep cannot keep up or the same cause keeps recurring

### Health Check Endpoints

The health endpoints are simple liveness probes — they do not expose WAL status:

```bash
# Acceptor liveness (OTLP HTTP port, returns "ok")
curl http://acceptor:4318/health

# Router liveness (HTTP API port, returns 200)
curl -i http://router:3000/health
```

To observe WAL state, inspect the WAL directories directly:

```bash
# Disk usage per WAL directory
du -sh /data/wal/*

# Segment count (acceptor: per tenant/dataset/signal)
find /data/wal -name 'wal-*.log' | wc -l

# Dead-letter artifacts -- files, not entries: a rejected entry is a .bin
# plus a .rejected.json marker, and *.corrupt.bin quarantine files count
# too, so this over-counts relative to signaldb.wal.dead_letter_entries
# (0 in a healthy deployment; that gauge is the true per-entry count)
find /data/wal -path '*/dead-letter/*' -type f | wc -l
```

When `[self_monitoring]` is enabled, services also export `signaldb.wal.*` metrics (entries written/processed/pending, flush duration) via OTLP into SignalDB itself. `signaldb.wal.entries_pending` is the backlog signal: it is process-local (a restart resets it, then re-seeds it from the recovered backlog) and is broken down by `signaldb.tenant.id`, `signaldb.dataset.id`, `signal`, and `role` (`acceptor` | `writer`), so a plateau can be attributed to the exact directory holding the backlog instead of showing up only as one unlabelled number.

The writer's drain loop and the acceptor's retry consumer each reconcile the gauge for every WAL they walk, every cycle: they diff the gauge's own running belief for that directory against a fresh count of its unprocessed entries and correct any difference. A path that changes the pending set without keeping the gauge in lockstep — the failure mode behind [issue #1493](https://github.com/cedricziel/signaldb/issues/1493), where the gauge sat flat at a stale value for 53 hours despite entries still draining normally — therefore self-heals within one reconciliation pass instead of drifting until a restart. A `signaldb.wal.entries_pending drifted...` warning log line names the affected directory (`writer_id`, tenant, dataset, signal, role) whenever a correction actually fires; that log should stay silent in a healthy deployment.

`signaldb.wal.corrupt_entries` counts records that failed their integrity check: `record="log"` for entry records discarded during replay (see [Corrupted Entry Records During Replay](#corrupted-entry-records-during-replay)), `record="data"` for payload records that failed their CRC on read. It is an alertable signal, not just a diagnostic: it should stay at zero, and any increase means an entry's data was permanently lost — not merely delayed or retried — with only the quarantined `segment-<id>-offset-<offset>.corrupt.bin` / `<entry_id>.corrupt.bin` file under `dead-letter/` left to inspect by hand. A nonzero rate points at disk-level corruption (OOM kill mid-write, disk fault, or similar) rather than an application bug, so treat it as a storage-health alert.

`signaldb.wal.dead_letter_entries` / `signaldb.wal.dead_letter_bytes` are a different signal from `corrupt_entries`: they count entries retired deliberately (a poison payload, a writer rejection, an unreadable range), not integrity-check failures. Unlike `entries_pending`, these are not maintained incrementally — the acceptor retry consumer and the writer drain loop each re-scan every WAL's `dead-letter/` directory (including one with no live WAL left to drain, since a fully-drained-and-cleaned-up WAL can still leave an orphaned `dead-letter/` behind) on every pass and record the true count, so the gauge cannot drift and always reflects a fresh scan. That same pass enforces `[wal].dead_letter_retention` (default 30d): a `.bin`/marker pair whose newest file is older than the retention is deleted, logging one INFO line with the count and bytes freed. #1494 is the reason this exists: 45k rejected entries (493 MB) sat on a production WAL for a month with nothing reporting or expiring them.

### Example Prometheus Alerts

```yaml
groups:
  - name: signaldb-wal
    rules:
      - alert: WALDiskSpaceHigh
        expr: (disk_used_bytes{mountpoint="/data/wal"} / disk_size_bytes{mountpoint="/data/wal"}) > 0.85
        labels:
          severity: warning
        annotations:
          summary: "WAL disk space usage is high"
```

(Alert on generic node/disk metrics for the WAL mount; SignalDB does not currently expose WAL metrics in Prometheus format.)

## Backup and Recovery

### Backup Strategy

1. **Stop Service**: Gracefully stop the service to flush WAL
2. **Backup WAL**: Copy WAL directory to backup location
3. **Backup Metadata**: Include checkpoint files
4. **Restart Service**: Resume normal operations

### Recovery Process

1. **Restore WAL**: Copy WAL files to correct location
2. **Set Permissions**: Ensure proper ownership and permissions
3. **Start Service**: Service will automatically recover from WAL

## Troubleshooting

### Common Issues

#### "WAL directory not writable"

```bash
# Check permissions
ls -la /data/wal/
sudo chown -R signaldb:signaldb /data/wal/
sudo chmod 755 /data/wal/
```

#### "High WAL disk usage"

```bash
# Check segment count
find /data/wal -name 'wal-*.log' | wc -l

# Check if writer is processing WAL entries
tail -f /var/log/signaldb/writer.log | grep "WAL"
```

#### "WAL segment corruption"

```bash
# Service will log corruption and skip bad segments
tail -f /var/log/signaldb/acceptor.log | grep -i "corrupt"

# Manual segment inspection (if needed)
hexdump -C /data/wal/acme/production/traces/wal-0000000000.log | head
```

### Debug Commands

```bash
# Enable WAL debug logging
export RUST_LOG=common::wal=debug

# Check WAL directory structure
tree /data/wal/

# Monitor real-time WAL activity
tail -f /var/log/signaldb/*.log | grep WAL

# Monitor WAL disk usage
watch 'du -sh /data/wal/*'
```

### Recovery Procedures

#### Disaster Recovery

1. **Stop affected services**:

   ```bash
   kubectl scale deployment signaldb-acceptor --replicas=0
   kubectl scale deployment signaldb-writer --replicas=0
   ```

2. **Restore WAL data**:

   ```bash
   tar -xzf wal-backup-20240315.tar.gz -C /data/
   ```

3. **Restart services**:

   ```bash
   kubectl scale deployment signaldb-acceptor --replicas=2
   kubectl scale deployment signaldb-writer --replicas=2
   ```

4. **Verify recovery**:
   ```bash
   # Check logs for WAL replay messages
   kubectl logs -f deployment/signaldb-acceptor | grep "WAL replay"
   ```

## Best Practices

### Production Deployments

1. **Use persistent storage** with appropriate IOPS (>3000 IOPS recommended)
2. **Monitor WAL metrics** to detect processing delays
3. **Set up automated backups** for WAL directories
4. **Test recovery procedures** regularly
5. **Size WAL storage** for 2-3x peak ingestion rates
6. **Use fast storage** (NVMe SSD) for WAL directories
7. **Separate WAL and data storage** to avoid I/O contention

### Security

1. **Encrypt WAL directories** at rest using filesystem encryption
2. **Restrict access** to WAL directories (600/700 permissions)
3. **Monitor access** to WAL files in security logs
4. **Use dedicated service accounts** for WAL access

### Operational Excellence

1. **Implement comprehensive monitoring** with Prometheus metrics
2. **Set up alerting** for WAL health and performance
3. **Document recovery procedures** and train operations team
4. **Regular disaster recovery testing** with WAL restore
5. **Capacity planning** based on ingestion patterns
6. **Performance benchmarking** under realistic loads

### Storage Sizing Guidelines

**Development**: 100MB - 1GB (default local directories)
**Staging**: 1GB - 10GB (moderate ingestion rates)
**Production**: 10GB - 100GB+ (depends on ingestion rate and retention)
**High Volume**: 100GB+ with NVMe storage for optimal performance

**Calculation Formula**:

```
WAL Size ≈ Ingestion Rate × Flush Interval × Safety Factor

Example:
- 1000 spans/sec × 100 bytes/span × 30 sec flush = 3MB/flush
- With 3x safety factor: 9MB WAL storage per flush cycle
- Daily retention: 9MB × 2880 flushes = ~25GB
```

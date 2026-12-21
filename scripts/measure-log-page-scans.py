# /// script
# dependencies = ["datafusion==56.0.0", "pyarrow==27.0.0"]
# ///
"""Measure Parquet bytes scanned by two DataFusion keyset walks (#2152).

Run with uv run scripts/measure-log-page-scans.py. This isolates scan cost,
not CPU time or end-to-end SignalDB latency.
"""

import random
import tempfile
from pathlib import Path

import datafusion as df
import pyarrow as pa
import pyarrow.parquet as pq

ROWS = 4096
SIZE = 512


def body_hash(bodies):
    # Match the querier's signed FNV-1a key.
    def hash_one(body):
        value = 0xCBF29CE484222325
        for byte in body.encode():
            value = ((value ^ byte) * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
        return value if value < 2**63 else value - 2**64

    return pa.array([hash_one(body) for body in bodies.to_pylist()], pa.int64())


def walk(ctx, hashed):
    # All other tie-breakers are constant and timestamps are unique, so
    # only a hash greater than the cursor's could resume at the same time.
    keys = "trace_id, span_id, service_name, observed_timestamp"
    if hashed:
        keys += ", body_hash(body) AS h"
    after = ""
    scanned = 0
    seen = []
    while True:
        plan = ctx.sql(f"""
            SELECT timestamp, severity_text, {keys} FROM logs
            {after}
            ORDER BY timestamp DESC, trace_id, span_id, service_name, observed_timestamp
                     {", h" if hashed else ""}
            LIMIT {SIZE + 1}
        """).execution_plan()
        rows = [
            row
            for batch in ctx.execute(plan, 0)
            for row in batch.to_pyarrow().to_pylist()
        ]
        scanned += sum(
            m.sum_by_name("bytes_scanned") or 0 for _, m in plan.collect_metrics()
        )
        seen.extend((r["timestamp"], r["severity_text"]) for r in rows[:SIZE])
        if len(rows) <= SIZE:
            break
        cursor = rows[SIZE - 1]
        ts = cursor["timestamp"]
        after = f"WHERE timestamp < {ts}"
        if hashed:
            after = f"WHERE timestamp <= {ts} AND (timestamp < {ts} OR body_hash(body) > {cursor['h']})"
    assert seen == [(i, "INFO") for i in reversed(range(ROWS))]
    assert scanned > 0
    print(f"body hash={hashed}: {scanned:,} bytes scanned")


def main():
    rng = random.Random(2152)
    logs = pa.table(
        {
            "timestamp": range(ROWS),
            "severity_text": ["INFO"] * ROWS,
            "trace_id": pa.nulls(ROWS, pa.string()),
            "span_id": pa.nulls(ROWS, pa.string()),
            "service_name": ["api"] * ROWS,
            "observed_timestamp": [0] * ROWS,
            "body": [rng.randbytes(2048).hex() for _ in range(ROWS)],
        }
    )
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "logs.parquet"
        pq.write_table(logs, path, row_group_size=SIZE, compression="zstd")
        ctx = df.SessionContext(df.SessionConfig().with_target_partitions(1))
        ctx.register_parquet("logs", str(path))
        ctx.register_udf(df.udf(body_hash, [pa.string()], pa.int64(), "immutable"))
        walk(ctx, True)
        walk(ctx, False)


if __name__ == "__main__":
    main()

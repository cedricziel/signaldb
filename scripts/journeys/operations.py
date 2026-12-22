"""Trigger real compaction through each operator client and read the export back."""

import asyncio
import json
import secrets
import subprocess
import sys
import time
from pathlib import Path

from clients import mcp_session, mcp_sidecar
from monolith import monolith, provision, request

SETTINGS = """
[compactor]
enabled = true
file_count_threshold = 2
tick_interval = "1h"

[self_monitoring]
enabled = true
trace_sample_ratio = 1.0
"""


def rows(headers, signal, fields, start, end, pipeline):
    query = {
        "irVersion": 1,
        "from": signal,
        "fields": fields,
        "range": {"from": start, "to": end},
        "result": "rows",
        "pipeline": pipeline,
    }
    return json.loads(request("/api/v1/query", headers, query)).get("rows", [])


def log_rows(headers, hour):
    return sorted(
        rows(
            headers,
            "logs",
            ["body"],
            str(hour * 3600 * 10**9),
            str((hour + 1) * 3600 * 10**9),
            [],
        )
    )


def seed_partition(headers, hour, trace_id):
    # Wait for each write to become visible so they land in separate files.
    expected = []
    for index in (1, 2):
        marker = f"order-{hour}-{index}"
        record = {
            "timeUnixNano": str((hour * 3600 + index) * 10**9),
            "body": {"stringValue": marker},
        }
        request(
            "/v1/logs",
            {**headers, "traceparent": f"00-{trace_id}-{secrets.token_hex(8)}-01"},
            {"resourceLogs": [{"scopeLogs": [{"logRecords": [record]}]}]},
            4318,
        )
        expected.append([marker])
        deadline = time.monotonic() + 45
        while log_rows(headers, hour) != expected:
            if time.monotonic() > deadline:
                raise TimeoutError(f"missing logs before compaction: {expected}")
            time.sleep(0.5)
    return expected


def check_export(admin, trace_id):
    system = {**admin, "X-Tenant-ID": "_system", "X-Dataset-ID": "_monitoring"}
    deadline = time.monotonic() + 60
    while True:
        spans = rows(
            system,
            "traces",
            ["service.name", "span.name"],
            "now-5m",
            "now",
            [{"where": {"field": "trace_id", "op": "eq", "value": trace_id}}],
        )
        if ["signaldb", "POST /v1/logs"] in spans:
            return
        if time.monotonic() > deadline:
            raise TimeoutError(f"ingest span missing from _system: {spans}")
        time.sleep(0.5)


async def mcp_compact(port, admin):
    # MCP validates the bearer through whoami on session initialization.
    async with mcp_session(port, {**admin, "X-Tenant-ID": "_system"}) as session:
        result = await session.call_tool("compact_run", {})
        if result.isError:
            raise AssertionError(f"compact_run failed: {result.content}")
        return json.loads(result.content[0].text)


def main(binary):
    with monolith(binary, SETTINGS) as (work, env, admin):
        headers = provision(admin, "orders")
        trace_id = secrets.token_hex(16)
        base = "/api/v1/ops/compact"
        current_hour = int(time.time()) // 3600
        for count, client in enumerate(("http", "cli", "mcp"), 1):
            hour = current_hour - count - 1
            expected = seed_partition(headers, hour, trace_id)
            plan = json.loads(request(base + "/dry-run", admin, {}))
            if len(plan["candidates"]) != 1:
                raise AssertionError(f"expected one closed log partition: {plan}")
            candidate = plan["candidates"][0]
            if (
                candidate["tenant_id"],
                candidate["dataset_id"],
                candidate["table_name"],
                candidate["partition_id"],
                candidate["file_count"],
            ) != ("orders", "production", "logs", str(hour), 2):
                raise AssertionError(plan)

            if client == "http":
                result = json.loads(request(base, admin, {}))
            elif client == "cli":
                output = subprocess.check_output(
                    [
                        binary.with_name("signaldb-cli"),
                        "--url",
                        "http://127.0.0.1:3000",
                        "ops",
                        "compact",
                        "run",
                    ],
                    cwd=work,
                    env={
                        **env,
                        "SIGNALDB_ADMIN_KEY": admin["Authorization"].removeprefix(
                            "Bearer "
                        ),
                    },
                    timeout=40,
                )
                result = json.loads(output)
            else:
                with mcp_sidecar(binary, work, env) as port:
                    result = asyncio.run(mcp_compact(port, admin))
            if result["jobs_started"] != 1 or result["jobs_skipped_leased"] != 0:
                raise AssertionError(f"{client} failed to compact: {result}")
            status = json.loads(request(base + "/status", admin))
            metrics = status["metrics"]
            if (
                status["active_leases"]
                or metrics["jobs_succeeded"] != count
                or metrics["total_input_files"] != 2 * count
                or metrics["total_output_files"] != count
            ):
                raise AssertionError(status)
            if log_rows(headers, hour) != expected:
                raise AssertionError(f"{client} compaction changed the log rows")
        check_export(admin, trace_id)


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())

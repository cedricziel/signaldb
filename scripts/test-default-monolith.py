"""Exercise first-boot authentication and discovery on the shipped binary."""

import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
from urllib.request import Request, urlopen
from uuid import uuid4


def post(port, path, key, payload):
    request = Request(
        f"http://127.0.0.1:{port}{path}",
        data=json.dumps(payload).encode(),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {key}",
            "X-Tenant-ID": "default",
        },
    )
    with urlopen(request, timeout=10) as response:
        return json.load(response)


def startup_key(process, log):
    # The first-boot banner contains credentials. Never copy it to CI output.
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"monolith exited during startup ({process.returncode})")
        output = log.read_text()
        if "All services started successfully" in output:
            match = re.search(r"API key:\s+(\S+)", output)
            if not match:
                raise RuntimeError("no default tenant key in startup banner")
            return match[1]
        time.sleep(0.1)
    raise TimeoutError("monolith did not finish starting")


def round_trip(key):
    marker = f"catalog-test-{uuid4()}"
    record = {"timeUnixNano": str(time.time_ns()), "body": {"stringValue": marker}}
    payload = {"resourceLogs": [{"scopeLogs": [{"logRecords": [record]}]}]}
    post(4318, "/v1/logs", key, payload)

    query = {
        "irVersion": 1,
        "from": "logs",
        "range": {"from": "now-5m", "to": "now"},
        "result": "rows",
        "fields": ["body"],
        "pipeline": [],
    }
    # The writer flushes accepted records asynchronously.
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        result = post(3000, "/api/v1/query", key, query)
        if [marker] in result.get("rows", []):
            return
        time.sleep(0.5)
    raise TimeoutError("Query IR never returned the ingested log")


def main(binary):
    env = {k: v for k, v in os.environ.items() if not k.startswith("SIGNALDB_")}
    env.update(RUST_LOG="info", NO_COLOR="1")
    with tempfile.TemporaryDirectory() as work:
        log = Path(work) / "startup.log"
        with log.open("w") as stream, subprocess.Popen(
            [binary.resolve()], cwd=work, env=env, stdout=stream, stderr=stream
        ) as process:
            try:
                round_trip(startup_key(process, log))
            finally:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()


if __name__ == "__main__":
    main(Path(sys.argv[1]))

"""Isolated monolith and authenticated wire clients for the journey tests."""

import json
import os
import secrets
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.request import Request, urlopen


def request(path, headers, body=None, port=3000):
    if isinstance(body, dict):
        body = json.dumps(body).encode()
        headers = {**headers, "Content-Type": "application/json"}
    req = Request(f"http://127.0.0.1:{port}{path}", body, headers)
    with urlopen(req, timeout=10) as response:
        return response.read()


def provision(admin, tenant, port=3000):
    path = "/api/v1/tenants"
    request(
        path, admin, {"id": tenant, "name": tenant, "default_dataset": "default"}, port
    )
    request(f"{path}/{tenant}/datasets", admin, {"name": "production"}, port)
    key = json.loads(
        request(
            f"{path}/{tenant}/api-keys",
            admin,
            {
                "name": "telemetry",
                "scopes": [
                    f"{signal}:{mode}"
                    for signal in ("traces", "logs", "metrics")
                    for mode in ("read", "write")
                ],
            },
            port,
        )
    )["key"]
    return {
        "authorization": f"Bearer {key}",
        "x-tenant-id": tenant,
        "x-dataset-id": "production",
    }


def wait_for_router(process):
    deadline = time.monotonic() + 60
    while True:
        if process.poll() is not None:
            raise RuntimeError("monolith exited during startup")
        if time.monotonic() > deadline:
            raise TimeoutError("monolith did not start")
        try:
            request("/health", {})
            break
        except OSError:
            time.sleep(0.2)


@contextmanager
def monolith(binary, settings):
    key = secrets.token_hex(32)
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("SIGNALDB_", "ACCEPTOR_", "WRITER_", "OTEL_"))
    }
    with tempfile.TemporaryDirectory() as work:
        config = Path(work) / "signaldb.toml"
        config.write_text(
            f'[auth]\nadmin_api_key = "{key}"\n[wal]\nflush_interval = "1s"\n{settings}\n'
        )
        with subprocess.Popen(
            [binary.resolve(), "--config", config],
            cwd=work,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        ) as process:
            try:
                wait_for_router(process)
                yield work, env, {"Authorization": f"Bearer {key}"}
            finally:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()


def send_trace(headers, resource, name, now):
    trace_id = secrets.token_hex(16)
    span = {
        "traceId": trace_id,
        "spanId": secrets.token_hex(8),
        "name": name,
        "startTimeUnixNano": str(now),
        "endTimeUnixNano": str(now + 1000000),
    }
    request(
        "/v1/traces",
        headers,
        {"resourceSpans": [{"resource": resource, "scopeSpans": [{"spans": [span]}]}]},
        4318,
    )

    return trace_id

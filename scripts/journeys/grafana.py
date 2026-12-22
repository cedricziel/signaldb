"""Run the plugin browser suite and built-in datasource checks on Linux Docker."""

import os
import secrets
import subprocess
import sys
import time
from pathlib import Path

from ingest import BODY_LIMIT, run
from monolith import monolith, request

PLUGIN = Path(__file__).resolve().parents[2] / "src/grafana-plugin"


def test_grafana(client, now):
    headers, _, trace_id = client
    password = secrets.token_hex(16)
    env = {
        **os.environ,
        "JOURNEY_KEY": headers["authorization"].removeprefix("Bearer "),
        "JOURNEY_TRACE": trace_id,
        "JOURNEY_NS": str(now),
        "GRAFANA_URL": "http://127.0.0.1:3300",
        "GRAFANA_ADMIN_PASSWORD": password,
        "GF_SECURITY_ADMIN_PASSWORD": password,
    }
    container = subprocess.check_output(
        [
            "docker",
            "run",
            "--detach",
            "--network=host",
            "-e",
            "GF_SERVER_HTTP_ADDR=127.0.0.1",
            "-e",
            "GF_SERVER_HTTP_PORT=3300",
            "-e",
            "GF_SECURITY_ADMIN_PASSWORD",
            "-e",
            "JOURNEY_KEY",
            "-e",
            "GF_PLUGINS_ALLOW_LOADING_UNSIGNED_PLUGINS=signaldb-signaldb-datasource",
            "-v",
            f"{PLUGIN}/dist:/var/lib/grafana/plugins/signaldb-signaldb-datasource:ro",
            "-v",
            f"{PLUGIN}/tests/provisioning/datasources:/etc/grafana/provisioning/datasources:ro",
            "grafana/grafana:12.2.0",
        ],
        env=env,
        text=True,
    ).strip()
    try:
        deadline = time.monotonic() + 90
        while True:
            try:
                request("/api/health", {}, port=3300)
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(1)
        subprocess.run(["pnpm", "e2e"], cwd=PLUGIN, env=env, check=True, timeout=300)
    except Exception:
        subprocess.run(["docker", "logs", "--tail", "100", container], check=False)
        raise
    finally:
        subprocess.run(["docker", "rm", "-f", container], check=True)


if __name__ == "__main__":
    with monolith(
        Path(sys.argv[1]), f"[acceptor]\nmax_request_body_bytes = {BODY_LIMIT}"
    ) as (_, _, admin):
        test_grafana(*run(admin))

"""Run the plugin browser suite and built-in datasource checks on Linux."""

import os
import secrets
import subprocess
import sys
import time
from pathlib import Path

from ingest import BODY_LIMIT, run
from monolith import monolith, request

PLUGIN = Path(__file__).resolve().parents[2] / "src/grafana-plugin"


def test_grafana(home, client, now):
    headers, _, trace_id = client
    password = secrets.token_hex(16)
    env = {
        **{
            k: v for k, v in os.environ.items() if not k.startswith(("GF_", "GRAFANA_"))
        },
        "JOURNEY_KEY": headers["authorization"].removeprefix("Bearer "),
        "JOURNEY_TRACE": trace_id,
        "JOURNEY_NS": str(now),
        "GRAFANA_URL": "http://127.0.0.1:3300",
        "GRAFANA_ADMIN_PASSWORD": password,
        "GF_SECURITY_ADMIN_PASSWORD": password,
        "GF_SERVER_HTTP_ADDR": "127.0.0.1",
        "GF_SERVER_HTTP_PORT": "3300",
        "GF_DATABASE_WAL": "true",
        "GF_PLUGINS_ALLOW_LOADING_UNSIGNED_PLUGINS": "signaldb-signaldb-datasource",
        "GF_PLUGINS_PREINSTALL_DISABLED": "true",
        "GF_LOG_LEVEL": "warn",
    }
    (home / "conf/provisioning/datasources/journeys.yaml").symlink_to(
        PLUGIN / "tests/provisioning/datasources/datasources.yml"
    )
    plugins = home / "data/plugins"
    plugins.mkdir(parents=True, exist_ok=True)
    (plugins / "signaldb-signaldb-datasource").symlink_to(
        PLUGIN / "dist", target_is_directory=True
    )
    process = subprocess.Popen([home / "bin/grafana", "server"], cwd=home, env=env)
    try:
        deadline = time.monotonic() + 90
        while True:
            if process.poll() is not None:
                raise RuntimeError("Grafana exited during startup")
            try:
                request("/api/health", {}, port=3300)
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(1)
        subprocess.run(["pnpm", "e2e"], cwd=PLUGIN, env=env, check=True, timeout=300)
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


if __name__ == "__main__":
    with monolith(
        Path(sys.argv[1]), f"[acceptor]\nmax_request_body_bytes = {BODY_LIMIT}"
    ) as (_, _, admin):
        test_grafana(Path(sys.argv[2]).resolve(), *run(admin))

"""Probe the current single binary in each deployment layout, including on macOS."""

import http.client
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def probe_port(port, health_port):
    if port != health_port:
        with socket.create_connection(("127.0.0.1", port), timeout=1):
            return

    # The monolith reserves sockets before bootstrap but serves /health only after it.
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
    try:
        connection.request("GET", "/health")
        with connection.getresponse() as response:
            if response.status != 200:
                raise RuntimeError(f"Port {port} returned HTTP {response.status} for /health")
    finally:
        connection.close()


def check(services):
    # Check the whole layout before spawning anything. An existing listener
    # could otherwise satisfy the readiness probe while the child is starting.
    for _, ports, _ in services:
        for port in ports:
            with socket.socket() as probe:
                probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                try:
                    probe.bind(("0.0.0.0", port))
                except OSError as exc:
                    raise RuntimeError(f"Deployment port {port} is unavailable") from exc

    binary = Path(sys.argv[1]).resolve()
    with tempfile.TemporaryDirectory() as work:
        Path(work, "signaldb.toml").write_text(f"""
[database]
dsn = "sqlite://{work}/registry.db"
[discovery]
dsn = "sqlite://{work}/registry.db"
heartbeat_interval = "15s"
poll_interval = "30s"
ttl = "120s"
[storage]
dsn = "file://{work}/storage"
[schema]
catalog_type = "sql"
catalog_uri = "sqlite://{work}/iceberg.db"
""")
        processes = []
        try:
            for args, ports, health_port in services:
                process = subprocess.Popen([binary, *args], cwd=work)
                processes.append(process)
                deadline = time.monotonic() + 60
                for port in ports:
                    while process.poll() is None:
                        try:
                            probe_port(port, health_port)
                            break
                        except (OSError, http.client.HTTPException) as exc:
                            if time.monotonic() >= deadline:
                                raise TimeoutError(
                                    f"{args} never became ready on port {port}"
                                ) from exc
                            time.sleep(0.2)
                    else:
                        raise RuntimeError(f"{args} exited before readiness on port {port}")
            if any(process.poll() is not None for process in processes):
                raise RuntimeError(f"A service exited during startup of {services}")
        finally:
            for process in processes:
                process.terminate()
            for process in processes:
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


if __name__ == "__main__":
    monolith = ([], [3000, 4317, 4318, 50051, 50053, 50054, 50055, 9091], 3000)
    layouts = {
        "monolithic": [monolith],
        # Standalone Flight servers bind their sockets only after bootstrap.
        "microservices": [
            (["writer"], [50061], None),
            (["router"], [3000, 50053], 3000),
            (["acceptor"], [4317, 4318], 4318),
            (["querier"], [50054], None),
            (["compactor"], [50055, 9091], 9091),
            (["mcp"], [8228], None),
        ],
        "hybrid": [monolith, (["acceptor", "--grpc-port", "14317", "--http-port", "14318",
                               "--wal-dir", ".data/extra-acceptor"], [14317, 14318], 14318)],
    }
    for name in sys.argv[2:] or layouts:
        check(layouts[name])
        print(f"{name} layout is ready", flush=True)

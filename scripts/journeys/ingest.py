"""Provision two tenants and exercise external telemetry clients on a fresh monolith."""

import json
import os
import secrets
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import grpc
import snappy
from clients import check_clients
from google.protobuf.json_format import ParseDict
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import (
    ExportLogsServiceRequest,
)
from opentelemetry.proto.collector.logs.v1.logs_service_pb2_grpc import LogsServiceStub
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import (
    ExportMetricsServiceRequest,
)
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2_grpc import (
    MetricsServiceStub,
)
from remote_write_pb2 import WriteRequest

BODY_LIMIT = 4096


def request(path, headers, body=None, port=3000):
    if isinstance(body, dict):
        body = json.dumps(body).encode()
        headers = {**headers, "Content-Type": "application/json"}
    req = Request(f"http://127.0.0.1:{port}{path}", body, headers)
    with urlopen(req, timeout=10) as response:
        return response.read()


def provision(admin, tenant):
    path = "/api/v1/tenants"
    request(path, admin, {"id": tenant, "name": tenant, "default_dataset": "default"})
    request(f"{path}/{tenant}/datasets", admin, {"name": "production"})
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
        )
    )["key"]
    return {
        "authorization": f"Bearer {key}",
        "x-tenant-id": tenant,
        "x-dataset-id": "production",
    }


def ingest(channel, headers, number, now):
    resource = {
        "attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]
    }
    trace_id = secrets.token_hex(16)
    span = {
        "traceId": trace_id,
        "spanId": secrets.token_hex(8),
        "name": f"order-{number}",
        "startTimeUnixNano": str(now),
        "endTimeUnixNano": str(now + 1000000),
    }
    request(
        "/v1/traces",
        headers,
        {"resourceSpans": [{"resource": resource, "scopeSpans": [{"spans": [span]}]}]},
        4318,
    )

    for transport in ("grpc", "http"):
        record = {
            "timeUnixNano": str(now),
            "body": {"stringValue": f"{transport}-{number}"},
        }
        logs = {
            "resourceLogs": [
                {"resource": resource, "scopeLogs": [{"logRecords": [record]}]}
            ]
        }
        gauge = {
            "name": f"{transport}_orders",
            "gauge": {"dataPoints": [{"timeUnixNano": str(now), "asDouble": number}]},
        }
        metrics = {
            "resourceMetrics": [
                {"resource": resource, "scopeMetrics": [{"metrics": [gauge]}]}
            ]
        }
        if transport == "grpc":
            metadata = tuple(headers.items())
            LogsServiceStub(channel).Export(
                ParseDict(logs, ExportLogsServiceRequest()),
                metadata=metadata,
                timeout=10,
            )
            MetricsServiceStub(channel).Export(
                ParseDict(metrics, ExportMetricsServiceRequest()),
                metadata=metadata,
                timeout=10,
            )
        else:
            request("/v1/logs", headers, logs, 4318)
            request("/v1/metrics", headers, metrics, 4318)

    write = WriteRequest()
    series = write.timeseries.add()
    series.labels.add(name="__name__", value="remote_orders")
    series.samples.add(value=number, timestamp=now // 1_000_000)
    remote_headers = {
        **headers,
        "Content-Type": "application/x-protobuf",
        "Content-Encoding": "snappy",
        "X-Prometheus-Remote-Write-Version": "0.1.0",
    }
    request(
        "/api/v1/write",
        remote_headers,
        snappy.compress(write.SerializeToString()),
        4318,
    )
    # The compressed protobuf fits on the wire, but expands past the configured limit.
    series.labels.add(name="job", value="a" * (2 * BODY_LIMIT))
    compressed = snappy.compress(write.SerializeToString())
    if len(compressed) >= BODY_LIMIT:
        raise AssertionError("oversized fixture must fit the wire limit")
    try:
        request("/api/v1/write", remote_headers, compressed, 4318)
    except HTTPError as error:
        if error.code != 413:
            raise
    else:
        raise AssertionError("oversized Snappy payload was accepted")
    return trace_id


def check(headers, number, trace_id, now):
    try:
        trace = request(f"/tempo/api/traces/{trace_id}", headers)
    except HTTPError as error:
        if error.code != 404:
            raise
        return "missing trace"
    if f"order-{number}".encode() not in trace:
        return "wrong span"
    params = urlencode(
        {
            "query": '{service_name="checkout"}',
            "start": now - 10**9,
            "end": now + 10**10,
        }
    )
    logs = json.loads(request("/loki/api/v1/query_range?" + params, headers))
    lines = sorted(
        row[1] for stream in logs["data"]["result"] for row in stream["values"]
    )
    if lines != [f"grpc-{number}", f"http-{number}"]:
        return f"unexpected logs {lines}"
    for metric in ("grpc_orders", "http_orders", "remote_orders"):
        start = now // 10**9
        params = urlencode(
            {"query": metric, "start": start - 1, "end": start + 10, "step": 1}
        )
        data = json.loads(request("/prometheus/api/v1/query_range?" + params, headers))
        series = data["data"]["result"]
        if len(series) != 1 or {float(v) for _, v in series[0]["values"]} != {number}:
            return f"unexpected {metric} results {series}"


def run(process, admin):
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

    now = time.time_ns()
    clients = []
    with grpc.insecure_channel("127.0.0.1:4317") as channel:
        for tenant, number in (("alpha", 11), ("beta", 22)):
            headers = provision(admin, tenant)
            clients.append((headers, number, ingest(channel, headers, number, now)))

    # Recheck both tenants in the same pass after asynchronous writes land.
    deadline = time.monotonic() + 60
    while True:
        errors = [check(*client, now) for client in clients]
        if not any(errors):
            return clients[0], now
        if time.monotonic() > deadline:
            raise AssertionError(errors)
        time.sleep(0.5)


def main(binary):
    key = secrets.token_hex(32)
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("SIGNALDB_", "ACCEPTOR_", "WRITER_"))
    }
    with tempfile.TemporaryDirectory() as work:
        config = Path(work) / "signaldb.toml"
        config.write_text(
            f'[auth]\nadmin_api_key = "{key}"\n[wal]\nflush_interval = "1s"\n[acceptor]\nmax_request_body_bytes = {BODY_LIMIT}\n'
        )
        with subprocess.Popen(
            [binary.resolve(), "--config", config],
            cwd=work,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        ) as process:
            try:
                client, now = run(process, {"Authorization": f"Bearer {key}"})
                check_clients(binary.resolve(), work, env, client, now)
            finally:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()


if __name__ == "__main__":
    main(Path(sys.argv[1]))

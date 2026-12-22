"""Read the same seeded data via the shipped CLI and an MCP client."""

import asyncio
import json
import socket
import subprocess
import time
from contextlib import asynccontextmanager, contextmanager

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client


def queries(now):
    yield (
        "traceql",
        "search_traces",
        {"query": '{ resource.service.name = "checkout" }'},
    )
    yield (
        "logql",
        "search_logs",
        {
            "query": '{service_name="checkout"}',
            "start": str(now - 10**9),
            "end": str(now + 10**10),
        },
    )
    yield "promql", "query_metrics", {"query": "grpc_orders"}


def verify(language, response, number, trace_id):
    if language == "traceql":
        actual = [trace["traceID"] for trace in response["traces"]]
        expected = [trace_id]
    elif language == "logql":
        actual = sorted(
            line[1]
            for stream in response["data"]["result"]
            for line in stream["values"]
        )
        expected = [f"grpc-{number}", f"http-{number}"]
    else:
        actual = [float(series["value"][1]) for series in response["data"]["result"]]
        expected = [number]
    if actual != expected:
        raise AssertionError(f"{language}: expected {expected}, got {actual}")


def check_cli(binary, env, headers, number, trace_id, now):
    def query(*args):
        result = subprocess.run(
            [binary.with_name("signaldb-cli"), "query", *args],
            env={
                **env,
                "SIGNALDB_API_KEY": headers["authorization"].removeprefix("Bearer "),
                "SIGNALDB_TENANT_ID": headers["x-tenant-id"],
                "SIGNALDB_DATASET_ID": headers["x-dataset-id"],
            },
            stdout=subprocess.PIPE,
            check=True,
            timeout=20,
        )
        return json.loads(result.stdout)

    row = query("--sql", "SELECT trace_id, span_name FROM traces", "--format", "json")
    if row != {"trace_id": trace_id, "span_name": f"order-{number}"}:
        raise AssertionError(f"unexpected Flight SQL result {row}")
    for language, _, args in queries(now):
        options = (
            ["--start", args["start"], "--end", args["end"]] if "start" in args else []
        )
        verify(
            language, query("--" + language, args["query"], *options), number, trace_id
        )


@asynccontextmanager
async def mcp_session(port, headers):
    async with (
        asyncio.timeout(45),
        httpx.AsyncClient(headers=headers, trust_env=False) as client,
        # The disposable sidecar is terminated immediately after this session.
        streamable_http_client(
            f"http://127.0.0.1:{port}/mcp", http_client=client, terminate_on_close=False
        ) as (
            read,
            write,
            _,
        ),
        ClientSession(read, write) as session,
    ):
        await session.initialize()
        yield session


async def check_mcp(port, headers, number, trace_id, now):
    async with mcp_session(port, headers) as session:
        for language, tool, args in queries(now):
            reply = await session.call_tool(
                tool,
                {
                    "tenant": headers["x-tenant-id"],
                    "dataset": headers["x-dataset-id"],
                    **args,
                },
            )
            if reply.isError:
                raise AssertionError(f"{tool} failed: {reply.content}")
            verify(language, json.loads(reply.content[0].text), number, trace_id)


@contextmanager
def mcp_sidecar(binary, work, env):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    command = [binary, "mcp", "--bind-address", f"127.0.0.1:{port}"]
    with subprocess.Popen(command, cwd=work, env=env) as sidecar:
        try:
            deadline = time.monotonic() + 15
            while True:
                if sidecar.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError("MCP sidecar did not start")
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=1):
                        break
                except ConnectionRefusedError:
                    time.sleep(0.1)
            yield port
        finally:
            sidecar.terminate()


def check_clients(binary, work, env, client, now):
    check_cli(binary, env, *client, now)
    with mcp_sidecar(binary, work, env) as port:
        asyncio.run(check_mcp(port, *client, now))

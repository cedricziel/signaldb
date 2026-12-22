"""Verify an OTLP trace crosses the standalone services in a fresh deployment."""

import os
import secrets
import time
from urllib.error import HTTPError

from monolith import provision, request, send_trace


def wait_for(path, headers, port, expected=b"", body=None):
    deadline = time.monotonic() + 90
    while True:
        try:
            if expected in request(path, headers, body, port):
                return
        except HTTPError as error:
            if error.code not in (404, 503):
                raise
        except ConnectionError:
            pass
        except OSError as error:
            if not isinstance(getattr(error, "reason", None), ConnectionError):
                raise
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Timed out waiting for {path} on port {port}")
        time.sleep(1)


def main():
    admin = {"Authorization": "Bearer " + os.environ["JOURNEY_ADMIN_KEY"]}
    wait_for("/health", {}, 3001)
    wait_for("/health", {}, 4318)
    headers = provision(admin, "deployment", port=3001)
    name = "compose-" + secrets.token_hex(8)
    resource = {
        "attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]
    }
    trace = send_trace(headers, resource, name, time.time_ns())
    wait_for(f"/tempo/api/traces/{trace}", headers, 3001, name.encode())
    print(f"Router returned {name} for trace {trace}")
    # The router forwards this to the compactor, which plans over the stored tables.
    wait_for("/api/v1/ops/compact/dry-run", admin, 3001, b'"candidates"', body={})
    print("Compactor planned a dry run")


if __name__ == "__main__":
    main()

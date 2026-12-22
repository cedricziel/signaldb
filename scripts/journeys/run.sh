#!/usr/bin/env bash
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
python3 -m venv "$work/venv"
python="$work/venv/bin/python"
"$python" -m pip install -q -r "$here/requirements.txt"
"$python" -m grpc_tools.protoc -I "$here" --python_out="$work" "$here/remote_write.proto"
if [[ ${2:-} == --grafana ]]; then
    # Run Grafana on the same glibc host that built the Rust plugin.
    archive="$work/grafana.tar.gz"
    curl -fsSL --retry 3 https://dl.grafana.com/oss/release/grafana-12.2.0.linux-amd64.tar.gz -o "$archive"
    echo "c4f53551ed4887c792caeb9d02fa0c1a36e3db9ee8bdda32b1ced810cb135a93  $archive" | sha256sum -c -
    mkdir "$work/grafana"
    tar -xzf "$archive" --strip-components=1 -C "$work/grafana"
    PYTHONPATH="$work" "$python" "$here/grafana.py" "$1" "$work/grafana"
    exit
fi
PYTHONPATH="$work" "$python" "$here/ingest.py" "${1:-target/debug/signaldb}"
"$python" "$here/operations.py" "${1:-target/debug/signaldb}"

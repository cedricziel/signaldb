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
    PYTHONPATH="$work" "$python" "$here/grafana.py" "$1"
    exit
fi
PYTHONPATH="$work" "$python" "$here/ingest.py" "${1:-target/debug/signaldb}"
"$python" "$here/operations.py" "${1:-target/debug/signaldb}"

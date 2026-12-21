#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

weaver_registry() {
    if [[ -n ${WEAVER_BIN:-} ]]; then
        "$WEAVER_BIN" registry "$@"
    else
        docker run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp \
            -v "$PWD/otel:/work/otel:ro" -w /work -v "$tmp:$tmp" \
            "${WEAVER_IMAGE:-otel/weaver:v0.26.1}" registry "$@"
    fi
}

case ${1:-} in
    generate)
        weaver_registry generate -r otel/registry -t otel/templates/registry rust "$tmp/out"
        rustfmt --edition 2024 "$tmp/out/attribute.rs"
        cp "$tmp/out/attribute.rs" src/common/src/self_monitoring/attribute.rs
        ;;
    diff)
        # release-please versions the registry with common. Require a reachable release.
        tag=$(git describe --tags --abbrev=0 --match 'common-v[0-9]*' HEAD)
        echo "Comparing SignalDB attributes against $tag"
        git archive "$tag" otel/registry | tar -xC "$tmp"
        baseline="$tmp/otel/registry"
        weaver_registry diff -r otel/registry --baseline-registry "$baseline" \
            --quiet --format json > "$tmp/diff.json"
        weaver_registry resolve -r "$baseline" --quiet --format json > "$tmp/base.json"
        weaver_registry resolve -r otel/registry --quiet --format json > "$tmp/head.json"
        python3 scripts/weaver_evolution.py "$tmp/diff.json" "$tmp/base.json" "$tmp/head.json"
        ;;
    *)
        echo "Usage: $0 generate|diff" >&2
        exit 2
        ;;
esac

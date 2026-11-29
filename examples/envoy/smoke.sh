#!/usr/bin/env bash
set -euo pipefail

directory=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
export OCIP_ENVOY_PORT=0
compose=(docker compose --file "$directory/compose.yaml" --project-name "ocip-envoy-smoke-$$")

cleanup() {
    local result=$?
    "${compose[@]}" unpause ocip >/dev/null 2>&1 || true
    if (( result != 0 )); then
        "${compose[@]}" logs --tail 40 >&2 || true
    fi
    "${compose[@]}" down --volumes >/dev/null || true
}
trap cleanup EXIT

"${compose[@]}" build ocip
"${compose[@]}" up -d --wait --wait-timeout 45
"${compose[@]}" exec -T origin python3 /pilot/check.py decisions
"${compose[@]}" pause ocip
"${compose[@]}" exec -T origin python3 /pilot/check.py timeout
"${compose[@]}" unpause ocip
"${compose[@]}" stop adapter
"${compose[@]}" exec -T origin python3 /pilot/check.py unavailable

#!/usr/bin/env bash
set -euo pipefail

directory=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
export OCIP_ENVOY_PORT=0 OCIP_ENVOY_H2_PORT=0 OCIP_ENVOY_H2_TLS_PORT=0 OCIP_ENVOY_H3_PORT=0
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
"${compose[@]}" exec -T origin python3 /pilot/websocket.py check
"${compose[@]}" exec -T origin python3 /pilot/websocket_h2.py check
"${compose[@]}" exec -T origin python3 /pilot/websocket_h2.py check --tls
"${compose[@]}" exec -T origin /opt/ocip-quic/bin/python /pilot/websocket_h3.py check
"${compose[@]}" pause ocip
"${compose[@]}" exec -T origin python3 /pilot/check.py timeout
"${compose[@]}" exec -T origin python3 /pilot/websocket.py unavailable
"${compose[@]}" exec -T origin python3 /pilot/websocket_h2.py unavailable
"${compose[@]}" exec -T origin python3 /pilot/websocket_h2.py unavailable --tls
"${compose[@]}" exec -T origin /opt/ocip-quic/bin/python /pilot/websocket_h3.py unavailable
"${compose[@]}" unpause ocip
"${compose[@]}" stop adapter
"${compose[@]}" exec -T origin python3 /pilot/check.py unavailable

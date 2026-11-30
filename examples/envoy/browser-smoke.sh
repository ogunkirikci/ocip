#!/usr/bin/env bash
set -euo pipefail

directory=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
scratch=$(mktemp -d)
compose=(docker compose --file "$directory/compose.yaml" --project-name "ocip-envoy-browser-$$")
export OCIP_ENVOY_PORT=0 OCIP_ENVOY_H2_PORT=0 OCIP_ENVOY_H2_TLS_PORT=0

# Choose the UDP port before Envoy starts so Alt-Svc advertises the published port.
OCIP_ENVOY_H3_PORT=$(node -e '
    const socket = require("node:dgram").createSocket("udp4");
    socket.bind(0, "127.0.0.1", () => {
        console.log(socket.address().port);
        socket.close();
    });
')
export OCIP_ENVOY_H3_PORT

cleanup() {
    local result=$?
    if (( result != 0 )); then
        "${compose[@]}" logs --tail 25 envoy >&2 || true
    fi
    "${compose[@]}" down --volumes >/dev/null || true
    rm -rf -- "$scratch"
}
trap cleanup EXIT

"${compose[@]}" build ocip
"${compose[@]}" up -d --wait --wait-timeout 45
"${compose[@]}" cp envoy:/gateway-tls/envoy.pem "$scratch/envoy.pem"
tls_socket=$("${compose[@]}" port envoy 18084)
node "$directory/websocket_browser.mjs" "https://localhost:${tls_socket##*:}" \
    "$OCIP_ENVOY_H3_PORT" "$scratch/envoy.pem"

# Envoy logs the internal upgrade status as 101; Chrome sees HTTP/3 status 200.
count() {
    "${compose[@]}" logs --no-color --no-log-prefix envoy |
        awk '/^websocket_h3 HTTP\/3 (101|200)$/ { count++ } END { print count + 0 }'
}
for attempt in {1..20}; do
    sessions=$(count)
    if [[ $sessions == 10 ]]; then
        printf 'Verified Envoy recorded HTTP/3 for all %s browser WebSocket sessions\n' "$sessions"
        exit 0
    fi
    sleep 0.25
done
printf 'Expected 10 HTTP/3 WebSocket sessions in Envoy, got %s\n' "$sessions" >&2
exit 1

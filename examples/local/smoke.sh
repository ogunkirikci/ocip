#!/usr/bin/env bash
set -euo pipefail

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$root"
cargo build --locked --target-dir "$root/target" -p ocip-server -p ocip-cli

scratch=$(mktemp -d)
server_pid=
cleanup() {
    if [[ -n "$server_pid" ]]; then
        kill -TERM "$server_pid" 2>/dev/null || true
        wait "$server_pid" 2>/dev/null || true
    fi
    rm -rf -- "$scratch"
}
trap cleanup EXIT
mkdir "$scratch/tls"
bash examples/local/generate-certs.sh "$scratch/tls"

"$root/target/debug/ocip-server" 127.0.0.1:0 "$scratch/tls" >"$scratch/server.log" 2>&1 &
server_pid=$!
address=
for (( attempt = 0; attempt < 100; attempt++ )); do
    address=$(sed -n 's/^OCIP listening on //p' "$scratch/server.log")
    [[ -n "$address" ]] && break
    kill -0 "$server_pid" 2>/dev/null || break
    sleep 0.1
done
if [[ -z "$address" ]]; then
    cat "$scratch/server.log" >&2
    exit 1
fi

cli=("$root/target/debug/ocip-cli" "https://$address" localhost "$scratch/tls")
printf 'aéb' > "$scratch/input"
printf 'aXb' > "$scratch/masked"
"${cli[@]}" test-allow "$scratch/input" > "$scratch/output"
cmp "$scratch/input" "$scratch/output"
"${cli[@]}" test-mask "$scratch/input" > "$scratch/output"
cmp "$scratch/masked" "$scratch/output"

exit_code=0
"${cli[@]}" test-block "$scratch/input" > "$scratch/output" || exit_code=$?
if [[ "$exit_code" != 3 || -s "$scratch/output" ]]; then
    echo "Block did not produce exit code 3 with empty stdout" >&2
    exit 1
fi

printf '%s' '{"message":"a\u00e9b"}' > "$scratch/input.json"
printf '%s' '{"message":"aXb"}' > "$scratch/masked.json"
"${cli[@]}" test-mask --content-type application/json "$scratch/input.json" > "$scratch/output"
cmp "$scratch/masked.json" "$scratch/output"

printf '\000\377data' > "$scratch/input.bin"
"${cli[@]}" test-allow --content-type application/octet-stream "$scratch/input.bin" > "$scratch/output"
cmp "$scratch/input.bin" "$scratch/output"

echo "Verified: mTLS CLI plain-text decisions, JSON masking and raw file pass-through"

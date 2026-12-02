#!/usr/bin/env bash
# Smoke run of the order entry server: starts tachyon_server on an ephemeral
# loopback port, drives it with tachyon_loadclient (paced on one connection,
# then unpaced on eight), stops it with SIGINT and checks that it exits
# cleanly. Proves the two binaries work together end to end; the latency
# numbers it prints are not checked (shared CI runners are too noisy).
#
#   tools/server_smoke.sh <build-dir> [count]
#
# Fails if either load run is not fully acked, or the server does not stop.

set -euo pipefail

build_dir=${1:?usage: server_smoke.sh <build-dir> [count]}
count=${2:-200000}
server="$build_dir/net/tachyon_server"
client="$build_dir/tools/loadclient/tachyon_loadclient"

log=$(mktemp)
server_pid=
cleanup() {
    if [[ -n "$server_pid" ]] && kill -0 "$server_pid" 2>/dev/null; then
        kill -KILL "$server_pid" 2>/dev/null || true
    fi
    rm -f "$log"
}
trap cleanup EXIT

"$server" >"$log" 2>&1 &
server_pid=$!

port=
for _ in $(seq 100); do
    port=$(awk '/^listening on port/ {print $4}' "$log")
    [[ -n "$port" ]] && break
    if ! kill -0 "$server_pid" 2>/dev/null; then
        cat "$log"
        echo "server_smoke: the server exited during startup" >&2
        exit 1
    fi
    sleep 0.1
done
if [[ -z "$port" ]]; then
    cat "$log"
    echo "server_smoke: the server never started listening" >&2
    exit 1
fi

echo "== paced, 1 connection"
"$client" --port "$port" --connections 1 --rate 100000 --count "$count"
echo "== unpaced, 8 connections"
"$client" --port "$port" --connections 8 --rate 0 --count "$count"

kill -INT "$server_pid"
status=0
wait "$server_pid" || status=$?
server_pid=
echo "== server"
cat "$log"
if [[ "$status" -ne 0 ]]; then
    echo "server_smoke: the server exited with status $status" >&2
    exit 1
fi

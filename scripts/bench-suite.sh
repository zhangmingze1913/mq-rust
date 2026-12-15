#!/usr/bin/env bash
# Clean the environment, run the standard 3x async + 3x sync benchmark and print
# the medians. Usage: scripts/bench-suite.sh [namesrv-port]
set -uo pipefail
export PATH="$HOME/.cargo/bin:$PATH"
ROOT=$(cd "$(dirname "$0")/.." && pwd)
PORT=${1:-24700}
BIN_DIR=${BIN_DIR:-$ROOT/target/release}
WARMUP=${WARMUP:-20000}
ASYNC_COUNT=${ASYNC_COUNT:-50000}
SYNC_COUNT=${SYNC_COUNT:-20000}
THREADS=${THREADS:-8}

bash "$ROOT/scripts/clean-test-env.sh"
( cd "$ROOT" && cargo build -q --release -p mq-namesrv -p mq-broker ) || exit 1

async_tps=()
sync_tps=()
port=$PORT
for i in 1 2 3; do
    out=$(WARMUP="$WARMUP" BIN_DIR="$BIN_DIR" bash "$ROOT/scripts/bench-mqrust.sh" "$port" send 1024 "$ASYNC_COUNT" "$THREADS" --async 2>&1 | grep '^{')
    echo "$out"
    tps=$(echo "$out" | sed -n 's/.*"tps":\([0-9]*\).*/\1/p')
    [ -n "$tps" ] && async_tps+=("$tps")
    port=$((port + 50))
done
for i in 1 2 3; do
    out=$(WARMUP="$WARMUP" BIN_DIR="$BIN_DIR" bash "$ROOT/scripts/bench-mqrust.sh" "$port" send 1024 "$SYNC_COUNT" "$THREADS" 2>&1 | grep '^{')
    echo "$out"
    tps=$(echo "$out" | sed -n 's/.*"tps":\([0-9]*\).*/\1/p')
    [ -n "$tps" ] && sync_tps+=("$tps")
    port=$((port + 50))
done

median() {
    printf '%s\n' "$@" | sort -n | awk '{a[NR]=$1} END {if (NR%2==1) print a[(NR+1)/2]; else print int((a[NR/2]+a[NR/2+1])/2)}'
}
echo "MEDIAN async=$(median "${async_tps[@]}") sync=$(median "${sync_tps[@]}")"

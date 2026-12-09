#!/bin/bash
# Clean-room performance run for mq-rust.
#
#   scripts/perf-clean.sh [base-port] [count]
#
# Every scenario starts a fresh namesrv + broker with a fresh store directory
# (scripts/bench-mqrust.sh does that), drops the kernel page cache when running
# as root, builds the release binaries once, and captures the broker phase
# metrics (parse/append/post, store, pull) alongside the client JSON.
#
# Outputs: /tmp/perf-clean-summary.txt (JSON + metric lines), per-run logs in
# /tmp/perf-clean-run-*.txt
set -uo pipefail
export PATH="$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

ROOT=$(cd "$(dirname "$0")/.." && pwd)
PORT=${1:-61000}
COUNT=${2:-20000}
SUMMARY=/tmp/perf-clean-summary.txt
: >"$SUMMARY"

drop_caches() {
    if [ "$(id -u)" = "0" ] && [ -w /proc/sys/vm/drop_caches ]; then
        sync
        echo 3 >/proc/sys/vm/drop_caches 2>/dev/null || true
    fi
}

cargo build --release -q -p mq-namesrv -p mq-broker || exit 1
export BIN_DIR="$ROOT/target/release"
export BENCH_METRICS=1
export WARMUP=${WARMUP:-3000}

run_case() {
    local name=$1
    local offset=$2
    shift 2
    local log="/tmp/perf-clean-run-${name}.txt"
    drop_caches
    echo "== case $name ==" | tee -a "$SUMMARY"
    bash "$ROOT/scripts/bench-mqrust.sh" $((PORT + offset)) "$@" \
        > >(tee -a "$SUMMARY" >/dev/null) 2>>"$log"
    grep -E '^\{' "$log" >>"$SUMMARY" 2>/dev/null || true
    grep -E 'mq_broker_(send_|store_messages|deliver_messages_total|pull_total)' "$log" >>"$SUMMARY" 2>/dev/null || true
}

# async send: three independent clean runs
for i in 1 2 3; do
    run_case "async${i}" $((i * 20)) send 1024 "$COUNT" 4 --async
done
# sync send
run_case "sync" 100 send 1024 "$COUNT" 4
# consume (bench producer fills the topic, then consumes for 20s)
run_case "all" 140 all 1024 "$COUNT" 4 --async

echo "== summary file: $SUMMARY =="

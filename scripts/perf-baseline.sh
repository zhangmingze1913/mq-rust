#!/usr/bin/env bash
# Reproducible M7 baseline: store microbenchmark plus Remoting send/pull with
# async vs sync flush and 1 vs N concurrent connections.
#
# Usage: scripts/perf-baseline.sh            (defaults below)
#        MESSAGES=50000 CONCURRENCY=8 scripts/perf-baseline.sh
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"

STORE_MESSAGES=${STORE_MESSAGES:-100000}
MESSAGES=${MESSAGES:-20000}
SYNC_MESSAGES=${SYNC_MESSAGES:-2000}
PAYLOAD=${PAYLOAD:-128}
BATCH=${BATCH:-32}
CONCURRENCY=${CONCURRENCY:-4}
BASE_PORT=${PORT:-39111}
QUEUES=${QUEUES:-4}

cargo build --release -p mq-broker --bin mq-broker --bin mq-bench

echo "== host =="
nproc
grep -m1 'model name' /proc/cpuinfo || true

echo "== store (in-process) =="
./target/release/mq-bench --messages "$STORE_MESSAGES" --payload "$PAYLOAD"

run_net() {
    local flush=$1
    local conc=$2
    local port=$3
    local messages=${4:-$MESSAGES}
    local dir="/tmp/mq-perf-${flush}-${conc}"
    rm -rf "$dir"
    mkdir -p "$dir"
    ./target/release/mq-broker \
        --listen "127.0.0.1:${port}" \
        --advertise-addr "127.0.0.1:${port}" \
        --store-root "$dir" \
        --queues "$QUEUES" \
        --flush-disk-type "$flush" \
        --metrics-listen "127.0.0.1:$((port + 1))" \
        --admin-listen "127.0.0.1:$((port + 2))" \
        --audit-path "$dir/audit.log" \
        --inbox-path "$dir/inbox.log" >"/tmp/mq-perf-${flush}-${conc}.log" 2>&1 &
    local pid=$!
    for _ in $(seq 1 100); do
        if (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null; then
            break
        fi
        sleep 0.1
    done
    echo "== remoting flush=${flush} concurrency=${conc} =="
    ./target/release/mq-bench \
        --addr "127.0.0.1:${port}" \
        --messages "$messages" \
        --payload "$PAYLOAD" \
        --batch "$BATCH" \
        --concurrency "$conc"
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    sleep 0.5
    rm -rf "$dir" || true
}

run_net async 1 "$BASE_PORT"
run_net async "$CONCURRENCY" "$((BASE_PORT + 10))"
run_net sync 1 "$((BASE_PORT + 20))" "$SYNC_MESSAGES"

echo "BASELINE_DONE"
exit 0

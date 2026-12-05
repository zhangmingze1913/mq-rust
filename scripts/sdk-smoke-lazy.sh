#!/usr/bin/env bash
# R717: official 4.9.8 SDK smoke against a broker restarted with --lazy-startup.
# 1) normal broker writes/consumes 3 messages into a store
# 2) broker restarts on the same store with --lazy-startup
# 3) the same SDK smoke runs again (write + consume) and must succeed
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
NAMESRV_PORT=$((20000 + RANDOM % 5000))
BROKER_PORT=$((NAMESRV_PORT + 1000))
ADMIN_PORT=$((BROKER_PORT + 1))
METRICS_PORT=$((BROKER_PORT + 2))
STORE=${STORE:-/tmp/lazy-sdk-store}
TOPIC=${TOPIC:-LazySdkTopic}
LOG=${LOG:-/tmp/lazy-sdk-smoke.log}

rm -rf "$STORE"
mkdir -p "$STORE"

cd "$ROOT"
cargo build -q -p mq-namesrv -p mq-broker

NAMESRV_PID=
BROKER_PID=
cleanup() {
    [ -n "${BROKER_PID:-}" ] && kill "$BROKER_PID" 2>/dev/null || true
    [ -n "${NAMESRV_PID:-}" ] && kill "$NAMESRV_PID" 2>/dev/null || true
    [ -n "${BROKER_PID:-}" ] && wait "$BROKER_PID" 2>/dev/null || true
    [ -n "${NAMESRV_PID:-}" ] && wait "$NAMESRV_PID" 2>/dev/null || true
}
trap cleanup EXIT

"$ROOT/target/debug/mq-namesrv" --listen "127.0.0.1:${NAMESRV_PORT}" > /tmp/lazy-sdk-namesrv.log 2>&1 &
NAMESRV_PID=$!

start_broker() {
    local extra=("$@")
    "$ROOT/target/debug/mq-broker" \
        --listen "127.0.0.1:${BROKER_PORT}" \
        --namesrv "127.0.0.1:${NAMESRV_PORT}" \
        --advertise-addr "127.0.0.1:${BROKER_PORT}" \
        --store-root "$STORE" \
        --queues 2 \
        --metrics-listen "127.0.0.1:${METRICS_PORT}" \
        --admin-listen "127.0.0.1:${ADMIN_PORT}" \
        --audit-path "$STORE/audit.log" \
        --inbox-path "$STORE/inbox.log" \
        "${extra[@]}" >> "$LOG" 2>&1 &
    BROKER_PID=$!
}

wait_port() {
    local port=$1
    for _ in $(seq 1 100); do
        if (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null; then
            return 0
        fi
        sleep 0.1
    done
    return 1
}

cd "$ROOT/tools/sdk-smoke-4x"
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt
CP="target/classes:$(cat target/cp.txt)"

echo "== phase 1: normal broker"
start_broker
wait_port "$NAMESRV_PORT"
wait_port "$BROKER_PORT"
java -cp "$CP" dev.mqrust.RemotingSmoke "127.0.0.1:${NAMESRV_PORT}" "$TOPIC" 3 | tee -a "$LOG"
kill "$BROKER_PID" 2>/dev/null || true
wait "$BROKER_PID" 2>/dev/null || true
BROKER_PID=
sleep 1

echo "== phase 2: lazy restart"
start_broker --lazy-startup
wait_port "$BROKER_PORT"
java -cp "$CP" dev.mqrust.RemotingSmoke "127.0.0.1:${NAMESRV_PORT}" "$TOPIC" 3 "sdk4-consumer-lazy" | tee -a "$LOG"

echo "== phase 3: broker health and lazy index query"
curl -s --max-time 5 "http://127.0.0.1:${ADMIN_PORT}/health" | tee -a "$LOG"
echo
INDEX_JSON=$(curl -s --max-time 10 "http://127.0.0.1:${ADMIN_PORT}/index/query?topic=${TOPIC}&limit=10")
echo "$INDEX_JSON" | tee -a "$LOG"
echo
# Since R738 the lazy path scans the consume queue on demand, so the query must
# now return the messages written before and after the restart.
if ! printf '%s' "$INDEX_JSON" | grep -q '"count":[1-9]'; then
    echo "LAZY_SDK_INDEX_EMPTY"
    exit 1
fi
echo "LAZY_SDK_SMOKE_OK"

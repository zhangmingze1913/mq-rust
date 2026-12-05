#!/usr/bin/env bash
# R726: official 4.9.8 MQAdmin smoke against mq-rust (broker-address commands).
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
NS_PORT=${1:-$((20000 + RANDOM % 4000))}
BROKER_PORT=$((NS_PORT + 1000))
ADMIN_PORT=$((BROKER_PORT + 1))
STORE=$(mktemp -d)
NS_LOG=/tmp/admin-smoke-namesrv.log
BROKER_LOG=/tmp/admin-smoke-broker.log

cleanup() {
    kill "${BROKER_PID:-}" "${NS_PID:-}" 2>/dev/null || true
    wait "${BROKER_PID:-}" "${NS_PID:-}" 2>/dev/null || true
    rm -rf "$STORE"
}
trap cleanup EXIT

cd "$ROOT"
cargo build -q -p mq-namesrv -p mq-broker

"$ROOT/target/debug/mq-namesrv" --listen "127.0.0.1:${NS_PORT}" >"$NS_LOG" 2>&1 &
NS_PID=$!
"$ROOT/target/debug/mq-broker" \
    --listen "127.0.0.1:${BROKER_PORT}" \
    --namesrv "127.0.0.1:${NS_PORT}" \
    --advertise-addr "127.0.0.1:${BROKER_PORT}" \
    --store-root "$STORE" \
    --queues 2 \
    --metrics-listen "127.0.0.1:${ADMIN_PORT}" \
    --admin-listen "127.0.0.1:$((ADMIN_PORT + 1))" \
    --audit-path "$STORE/audit.log" \
    --inbox-path "$STORE/inbox.log" >"$BROKER_LOG" 2>&1 &
BROKER_PID=$!

for port in "$NS_PORT" "$BROKER_PORT"; do
    for _ in $(seq 1 100); do
        if (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null; then
            break
        fi
        sleep 0.1
    done
done

cd "$ROOT/tools/admin-smoke-4x"
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt
CP="target/classes:$(cat target/cp.txt)"
java -cp "$CP" dev.mqrust.AdminSmoke "127.0.0.1:${NS_PORT}" "127.0.0.1:${BROKER_PORT}"

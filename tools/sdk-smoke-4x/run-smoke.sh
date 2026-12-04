#!/usr/bin/env bash
# 4.9.8 official Java SDK (Remoting) smoke test against mq-rust.
#
# Requires: JDK 17+, Maven, cargo. Maven Central on first run.
# Usage: tools/sdk-smoke-4x/run-smoke.sh [namesrv-port]
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
NAMESRV_PORT=${1:-9876}
BROKER_PORT=$((NAMESRV_PORT + 10))
DIR=$(mktemp -d)
NAMESRV_LOG=/tmp/mq-sdk4-namesrv.log
BROKER_LOG=/tmp/mq-sdk4-broker.log

cargo build -q -p mq-namesrv -p mq-broker

"$ROOT/target/debug/mq-namesrv" --listen "127.0.0.1:${NAMESRV_PORT}" >"$NAMESRV_LOG" 2>&1 &
NAMESRV_PID=$!
"$ROOT/target/debug/mq-broker" \
    --listen "127.0.0.1:${BROKER_PORT}" \
    --namesrv "127.0.0.1:${NAMESRV_PORT}" \
    --advertise-addr "127.0.0.1:${BROKER_PORT}" \
    --store-root "$DIR" \
    --queues 2 \
    --metrics-listen "127.0.0.1:$((BROKER_PORT + 1))" \
    --admin-listen "127.0.0.1:$((BROKER_PORT + 2))" \
    --audit-path "$DIR/audit.log" \
    --inbox-path "$DIR/inbox.log" >"$BROKER_LOG" 2>&1 &
BROKER_PID=$!
cleanup() {
    kill "$BROKER_PID" "$NAMESRV_PID" 2>/dev/null || true
    wait "$BROKER_PID" "$NAMESRV_PID" 2>/dev/null || true
    rm -rf "$DIR"
}
trap cleanup EXIT

for port in "$NAMESRV_PORT" "$BROKER_PORT"; do
    for _ in $(seq 1 100); do
        if (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null; then
            break
        fi
        sleep 0.1
    done
done

cd "$ROOT/tools/sdk-smoke-4x"
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt
CP="target/classes:$(cat target/cp.txt)"
java -cp "$CP" dev.mqrust.RemotingSmoke "127.0.0.1:${NAMESRV_PORT}" SdkSmokeTopic 3

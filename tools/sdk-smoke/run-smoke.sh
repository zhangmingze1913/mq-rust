#!/usr/bin/env bash
# 5.x official Java SDK smoke test against a locally started mq-rust broker.
#
# The 5.0.x Java client always builds a TLS gRPC channel (InsecureTrustManager),
# so the broker must serve gRPC with TLS; a throwaway self-signed cert is enough.
#
# Runs two clients:
#   dev.mqrust.Smoke      producer + SimpleConsumer
#   dev.mqrust.PushSmoke  producer + PushConsumer
#
# Requires: JDK 17+, Maven, openssl, cargo. Maven Central on first run.
# Usage: tools/sdk-smoke/run-smoke.sh [port]
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
PORT=${1:-39501}
DIR=$(mktemp -d)
CERT_DIR=$(mktemp -d)
BROKER_LOG=/tmp/mq-sdk-smoke-broker.log
GRPC_PORT=$((PORT + 3))

openssl req -x509 -newkey rsa:2048 -nodes -days 1 \
    -keyout "$CERT_DIR/key.pem" -out "$CERT_DIR/cert.pem" \
    -subj "/CN=127.0.0.1" -addext "subjectAltName=IP:127.0.0.1,DNS:localhost" >/dev/null 2>&1

cargo build -q -p mq-broker --bin mq-broker

RUST_LOG=info,mq_broker=debug,h2=debug "$ROOT/target/debug/mq-broker" \
    --listen "127.0.0.1:${PORT}" \
    --advertise-addr "127.0.0.1:${PORT}" \
    --store-root "$DIR" \
    --queues 2 \
    --metrics-listen "127.0.0.1:$((PORT + 1))" \
    --admin-listen "127.0.0.1:$((PORT + 2))" \
    --grpc-listen "127.0.0.1:${GRPC_PORT}" \
    --grpc-advertise "127.0.0.1:${GRPC_PORT}" \
    --grpc-tls-cert "$CERT_DIR/cert.pem" \
    --grpc-tls-key "$CERT_DIR/key.pem" \
    --audit-path "$DIR/audit.log" \
    --inbox-path "$DIR/inbox.log" >"$BROKER_LOG" 2>&1 &
BROKER_PID=$!
cleanup() {
    kill "$BROKER_PID" 2>/dev/null || true
    wait "$BROKER_PID" 2>/dev/null || true
    rm -rf "$DIR" "$CERT_DIR"
}
trap cleanup EXIT

for _ in $(seq 1 100); do
    if (exec 3<>"/dev/tcp/127.0.0.1/${PORT}") 2>/dev/null; then
        break
    fi
    sleep 0.1
done

cd "$ROOT/tools/sdk-smoke"
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt
CP="target/classes:$(cat target/cp.txt)"
timeout 90 java -cp "$CP" dev.mqrust.Smoke "127.0.0.1:${GRPC_PORT}" sdk-smoke-topic sdk-smoke-group 3
timeout 90 java -cp "$CP" dev.mqrust.PushSmoke "127.0.0.1:${GRPC_PORT}" push-smoke-topic push-smoke-group 3
timeout 90 java -cp "$CP" dev.mqrust.PushRetrySmoke "127.0.0.1:${GRPC_PORT}" push-retry-topic push-retry-group 3
# DLQ forwarding is client-driven for FIFO consumers only; keep this client out of the default run until FIFO settings are supported.
# timeout 180 java -cp "$CP" dev.mqrust.PushDlqSmoke "127.0.0.1:${GRPC_PORT}" dlq-smoke-topic dlq-smoke-group

#!/usr/bin/env bash
# 5.x gRPC throughput smoke against a release-built broker.
#
#   tools/java-matrix5/run-perf.sh [remoting-port] [count]
set -uo pipefail
export PATH="$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
if [ -d /usr/lib/jvm/java-17-openjdk-amd64/bin ]; then
    export PATH="/usr/lib/jvm/java-17-openjdk-amd64/bin:$PATH"
fi

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
PORT=${1:-39601}
COUNT=${2:-3000}
QUEUES=${QUEUES:-4}
GRPC_PORT=$((PORT + 3))
DIR=$(mktemp -d)
CERT_DIR=$(mktemp -d)

cleanup() {
    kill "${BROKER_PID:-}" 2>/dev/null || true
    wait "${BROKER_PID:-}" 2>/dev/null || true
    rm -rf "$DIR" "$CERT_DIR"
}
trap cleanup EXIT

openssl req -x509 -newkey rsa:2048 -nodes -days 1 \
    -keyout "$CERT_DIR/key.pem" -out "$CERT_DIR/cert.pem" \
    -subj "/CN=127.0.0.1" -addext "subjectAltName=IP:127.0.0.1,DNS:localhost" >/dev/null 2>&1

cargo build --release -q -p mq-broker --bin mq-broker || exit 1

"$ROOT/target/release/mq-broker" \
    --listen "127.0.0.1:${PORT}" \
    --advertise-addr "127.0.0.1:${PORT}" \
    --store-root "$DIR" \
    --queues "$QUEUES" \
    --metrics-listen "127.0.0.1:$((PORT + 1))" \
    --admin-listen "127.0.0.1:$((PORT + 2))" \
    --grpc-listen "127.0.0.1:${GRPC_PORT}" \
    --grpc-advertise "127.0.0.1:${GRPC_PORT}" \
    --grpc-tls-cert "$CERT_DIR/cert.pem" \
    --grpc-tls-key "$CERT_DIR/key.pem" \
    --audit-path "$DIR/audit.log" \
    --inbox-path "$DIR/inbox.log" >/tmp/java-matrix5-perf-broker.log 2>&1 &
BROKER_PID=$!

for _ in $(seq 1 150); do
    if (exec 3<>"/dev/tcp/127.0.0.1/${GRPC_PORT}") 2>/dev/null; then
        break
    fi
    sleep 0.1
done

cd "$ROOT/tools/java-matrix5" || exit 1
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt || exit 1
CP="target/classes:$(cat target/cp.txt)"
java -cp "$CP" dev.mqrust.Perf5 "127.0.0.1:${GRPC_PORT}" perf5-topic perf5-group "$COUNT"
echo "PERF5_METRICS"
curl -s --max-time 3 "http://127.0.0.1:$((PORT + 1))/metrics" \
    | grep -E '^mq_broker_(send_total|store_messages|deliver_messages_total|pull_total)' || true

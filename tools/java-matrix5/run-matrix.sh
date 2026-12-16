#!/usr/bin/env bash
# Run the official 5.x rocketmq-client-java feature matrix against a fresh mq-rust broker.
#
#   tools/java-matrix5/run-matrix.sh [remoting-port]
#
# The 5.2.2 client always uses a TLS gRPC channel, so a throwaway certificate is
# generated and passed to the broker. Requires: JDK 17+, Maven, openssl, cargo.
set -uo pipefail

export PATH="$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
if [ -d /usr/lib/jvm/java-17-openjdk-amd64/bin ]; then
    export PATH="/usr/lib/jvm/java-17-openjdk-amd64/bin:$PATH"
fi

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
PORT=${1:-39501}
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

cargo build -q -p mq-broker --bin mq-broker || exit 1

MQ_GRPC_FIFO_GROUPS="matrix5-fifo-group" "$ROOT/target/debug/mq-broker" \
    --listen "127.0.0.1:${PORT}" \
    --advertise-addr "127.0.0.1:${PORT}" \
    --store-root "$DIR" \
    --queues 4 \
    --metrics-listen "127.0.0.1:$((PORT + 1))" \
    --admin-listen "127.0.0.1:$((PORT + 2))" \
    --grpc-listen "127.0.0.1:${GRPC_PORT}" \
    --grpc-advertise "127.0.0.1:${GRPC_PORT}" \
    --grpc-tls-cert "$CERT_DIR/cert.pem" \
    --grpc-tls-key "$CERT_DIR/key.pem" \
    --audit-path "$DIR/audit.log" \
    --inbox-path "$DIR/inbox.log" >/tmp/java-matrix5-broker.log 2>&1 &
BROKER_PID=$!

for _ in $(seq 1 100); do
    if (exec 3<>"/dev/tcp/127.0.0.1/${GRPC_PORT}") 2>/dev/null; then
        break
    fi
    sleep 0.1
done

python3 "$ROOT/tools/java-matrix5/create_topic.py" "$PORT" "matrix5-lite-topic" "+message.type=LITE"
python3 "$ROOT/tools/java-matrix5/create_topic.py" "$PORT" "matrix5-delay-topic" "+message.type=DELAY"
python3 "$ROOT/tools/java-matrix5/create_topic.py" "$PORT" "matrix5-fifo-topic" "+message.type=FIFO"

cd "$ROOT/tools/java-matrix5" || exit 1
CLIENT_VERSION=${MATRIX5_CLIENT_VERSION:-5.2.2}
mvn -q -DskipTests -Drocketmq.client.version="$CLIENT_VERSION" package dependency:build-classpath -Dmdep.outputFile=target/cp.txt || exit 1
CP="target/classes:$(cat target/cp.txt)"
java -cp "$CP" dev.mqrust.Matrix5 "127.0.0.1:${GRPC_PORT}"

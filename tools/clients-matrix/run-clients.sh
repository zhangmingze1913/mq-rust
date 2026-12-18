#!/usr/bin/env bash
# Run the official RocketMQ 5.x language clients against a fresh mq-rust gRPC
# broker (TLS). Usage: tools/clients-matrix/run-clients.sh [go ...]
# Java is covered separately by tools/java-matrix5/run-matrix.sh.
set -uo pipefail
export PATH="/usr/local/go1.24.6/bin:$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
PORT=${PORT:-39501}
GRPC_PORT=$((PORT + 3))
COUNT=${COUNT:-100}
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

TLS_ARGS=()
if [ "${PLAINTEXT:-0}" != "1" ]; then
    TLS_ARGS=(--grpc-tls-cert "$CERT_DIR/cert.pem" --grpc-tls-key "$CERT_DIR/key.pem")
fi

cargo build -q -p mq-broker --bin mq-broker || exit 1

"$ROOT/target/debug/mq-broker" \
    --listen "127.0.0.1:${PORT}" \
    --advertise-addr "127.0.0.1:${PORT}" \
    --store-root "$DIR" \
    --queues 4 \
    --metrics-listen "127.0.0.1:$((PORT + 1))" \
    --admin-listen "127.0.0.1:$((PORT + 2))" \
    --grpc-listen "127.0.0.1:${GRPC_PORT}" \
    --grpc-advertise "127.0.0.1:${GRPC_PORT}" \
    "${TLS_ARGS[@]}" \
    --audit-path "$DIR/audit.log" \
    --inbox-path "$DIR/inbox.log" >/tmp/clients-matrix-broker.log 2>&1 &
BROKER_PID=$!

for _ in $(seq 1 100); do
    if (exec 3<>"/dev/tcp/127.0.0.1/${GRPC_PORT}") 2>/dev/null; then break; fi
    sleep 0.1
done

run_client() {
    case "$1" in
        go)
            (
                cd "$ROOT/tools/clients-matrix/go" || exit 1
                go mod tidy >/dev/null 2>&1
                go build -o /tmp/mqrust-clients-go . || exit 1
                ROCKETMQ_ENDPOINT="127.0.0.1:${GRPC_PORT}" \
                TOPIC="clients-go-topic" GROUP="clients-go-group" \
                COUNT="$COUNT" /tmp/mqrust-clients-go
            )
            ;;
        node)
            (
                cd "$ROOT/tools/clients-matrix/nodejs" || exit 1
                if [ ! -d node_modules ]; then
                    npm install --no-audit --no-fund >/dev/null 2>&1
                fi
                GRPC_DEFAULT_SSL_ROOTS_FILE_PATH="$CERT_DIR/cert.pem" \
                ROCKETMQ_ENDPOINT="127.0.0.1:${GRPC_PORT}" \
                TOPIC="clients-node-topic" GROUP="clients-node-group" \
                COUNT="$COUNT" NODE_SSL=true node main.cjs
            )
            ;;
        python)
            (
                cd "$ROOT/tools/clients-matrix/python" || exit 1
                if ! python3 -c "import rocketmq" >/dev/null 2>&1; then
                    echo "rocketmq python client not installed; see docs/114"
                    exit 1
                fi
                GRPC_DEFAULT_SSL_ROOTS_FILE_PATH="$CERT_DIR/cert.pem" \
                ROCKETMQ_ENDPOINT="127.0.0.1:${GRPC_PORT}" \
                TOPIC="clients-python-topic" GROUP="clients-python-group" \
                COUNT="$COUNT" python3 main.py
            )
            ;;
        csharp)
            (
                cd "$ROOT/tools/clients-matrix/csharp" || exit 1
                export DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1
                dotnet build -c Release -o /tmp/mqrust-clients-csharp >/dev/null 2>&1 || exit 1
                ROCKETMQ_ENDPOINT="127.0.0.1:${GRPC_PORT}" \
                TOPIC="clients-csharp-topic" GROUP="clients-csharp-group" \
                COUNT="$COUNT" dotnet /tmp/mqrust-clients-csharp/mqrust-clients-csharp.dll
            )
            ;;
        rust)
            (
                cd "$ROOT/tools/clients-matrix/rust" || exit 1
                cargo build -q --release || exit 1
                ROCKETMQ_ENDPOINT="127.0.0.1:${GRPC_PORT}" \
                TOPIC="clients-rust-topic" GROUP="clients-rust-group" \
                COUNT="$COUNT" ./target/release/mqrust-clients-rust
            )
            ;;
        *)
            echo "unknown client: $1"
            return 2
            ;;
    esac
}

clients=("$@")
if [ ${#clients[@]} -eq 0 ]; then
    clients=(go)
fi
overall=0
for client in "${clients[@]}"; do
    echo "=== client: $client"
    client_log=$(mktemp)
    run_client "$client" 2>&1 | tee "$client_log"
    code=${PIPESTATUS[0]}
    echo "=== $client exit=$code"
    if [ -n "${REPORT:-}" ]; then
        python3 "$ROOT/tools/clients-matrix/summarize.py" \
            "$client" "$client_log" "$COUNT" "$code" >>"$REPORT"
    fi
    rm -f "$client_log"
    [ $code -ne 0 ] && overall=1
done
exit $overall

#!/usr/bin/env bash
# Run the official 4.9.8 Java-client feature matrix against a fresh mq-rust broker.
#
#   tools/java-matrix/run-matrix.sh [namesrv-port]
#
# Requires: JDK 17+, Maven, cargo. Prints MATRIX lines and MATRIX_SUMMARY.
set -uo pipefail

export PATH="$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
if [ -d /usr/lib/jvm/java-17-openjdk-amd64/bin ]; then
    export PATH="/usr/lib/jvm/java-17-openjdk-amd64/bin:$PATH"
fi

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
NAMESRV_PORT=${1:-21876}
BROKER_PORT=$((NAMESRV_PORT + 10))
DIR=$(mktemp -d)

cleanup() {
    kill "${BROKER_PID:-}" "${NAMESRV_PID:-}" 2>/dev/null || true
    wait "${BROKER_PID:-}" "${NAMESRV_PID:-}" 2>/dev/null || true
    rm -rf "$DIR"
}
trap cleanup EXIT

cargo build -q -p mq-namesrv -p mq-broker || exit 1

"$ROOT/target/debug/mq-namesrv" --listen "127.0.0.1:${NAMESRV_PORT}" >/tmp/java-matrix-namesrv.log 2>&1 &
NAMESRV_PID=$!
"$ROOT/target/debug/mq-broker" \
    --listen "127.0.0.1:${BROKER_PORT}" \
    --namesrv "127.0.0.1:${NAMESRV_PORT}" \
    --advertise-addr "127.0.0.1:${BROKER_PORT}" \
    --store-root "$DIR" \
    --queues 4 \
    --metrics-listen "127.0.0.1:$((BROKER_PORT + 1))" \
    --admin-listen "127.0.0.1:$((BROKER_PORT + 2))" \
    --audit-path "$DIR/audit.log" \
    --inbox-path "$DIR/inbox.log" >/tmp/java-matrix-broker.log 2>&1 &
BROKER_PID=$!

for port in "$NAMESRV_PORT" "$BROKER_PORT"; do
    for _ in $(seq 1 100); do
        if (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null; then
            break
        fi
        sleep 0.1
    done
done

cd "$ROOT/tools/java-matrix" || exit 1
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt || exit 1
CP="target/classes:$(cat target/cp.txt)"
java -cp "$CP" dev.mqrust.Matrix "127.0.0.1:${NAMESRV_PORT}" "127.0.0.1:${BROKER_PORT}"

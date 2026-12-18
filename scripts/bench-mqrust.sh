#!/bin/bash
# Performance benchmark for mq-rust with the official rocketmq-client 4.9.8.
#
#   scripts/bench-mqrust.sh [namesrv-port] [send|consume|all] [size] [count] [threads] [--async]
#
# Starts a namesrv + single broker (queues 4) in a temp dir, runs tools/mq-bench
# and prints the JSON lines. Logs: /tmp/bench-mqrust-*.log
set -uo pipefail
export PATH="$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

ROOT=$(cd "$(dirname "$0")/.." && pwd)
PORT=${1:-21876}
# The broker binds PORT..PORT+12; reject port bases that would overflow the
# 16-bit port range (a silent startup failure otherwise).
if [ "$PORT" -lt 1024 ] || [ "$((PORT + 12))" -gt 65535 ]; then
    echo "invalid namesrv port $PORT: need 1024 <= port and port+12 <= 65535" >&2
    exit 2
fi
MODE=${2:-all}
SIZE=${3:-1024}
COUNT=${4:-20000}
THREADS=${5:-4}
ASYNC_FLAG=""
for arg in "$@"; do
    [ "$arg" = "--async" ] && ASYNC_FLAG="--async"
done
case "$THREADS" in
    ''|*[!0-9]*) THREADS=4 ;;
esac
BROKER_PORT=$((PORT + 10))
DIR=$(mktemp -d)
NAMESRV_LOG=/tmp/bench-mqrust-namesrv.log
BROKER_LOG=/tmp/bench-mqrust-broker.log

cleanup() {
    kill "${BROKER_PID:-0}" "${NAMESRV_PID:-0}" 2>/dev/null || true
    wait "${BROKER_PID:-0}" "${NAMESRV_PID:-0}" 2>/dev/null || true
    rm -rf "$DIR"
}
trap cleanup EXIT

cargo build -q -p mq-namesrv -p mq-broker || exit 1

"${BIN_DIR:-$ROOT/target/debug}/mq-namesrv" --listen "127.0.0.1:${PORT}" >"$NAMESRV_LOG" 2>&1 &
NAMESRV_PID=$!
"${BIN_DIR:-$ROOT/target/debug}/mq-broker" \
    --listen "127.0.0.1:${BROKER_PORT}" \
    --namesrv "127.0.0.1:${PORT}" \
    --advertise-addr "127.0.0.1:${BROKER_PORT}" \
    --store-root "$DIR" \
    --queues "${QUEUES:-4}" \
    --metrics-listen "127.0.0.1:$((BROKER_PORT + 1))" \
    --admin-listen "127.0.0.1:$((BROKER_PORT + 2))" \
    --audit-path "${AUDIT_PATH:-$DIR/audit.log}" \
    --inbox-path "${INBOX_PATH:-$DIR/inbox.log}" ${BROKER_ARGS:-} >"$BROKER_LOG" 2>&1 &
BROKER_PID=$!

for port in "$PORT" "$BROKER_PORT"; do
    ready=0
    for _ in $(seq 1 100); do
        if (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null; then
            ready=1
            break
        fi
        sleep 0.1
    done
    if [ "$ready" != "1" ]; then
        echo "port $port did not become ready" >&2
        tail -5 "$NAMESRV_LOG" "$BROKER_LOG" >&2 || true
        exit 1
    fi
done

cd "$ROOT/tools/mq-bench" || exit 1
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt || exit 1
CP="target/classes:$(cat target/cp.txt)"
NS="127.0.0.1:${PORT}"

WARMUP=${WARMUP:-20000}
if [ "$WARMUP" -gt 0 ] && [ "$MODE" = "send" ]; then
    echo "warmup: $WARMUP messages" >&2
    timeout 120 java -cp "$CP" dev.mqrust.Bench send \
        --namesrv "$NS" --topic BenchTest --size "$SIZE" --count "$WARMUP" --threads "$THREADS" \
        --retry-times "${BENCH_RETRY_TIMES:-0}" --callback-threads "${BENCH_CALLBACK_THREADS:-0}" >/dev/null 2>&1 || true
fi
if [ "$MODE" = "send" ] || [ "$MODE" = "all" ]; then
    timeout 180 java -cp "$CP" dev.mqrust.Bench send \
        --namesrv "$NS" --topic BenchTest --size "$SIZE" --count "$COUNT" \
        --threads "$THREADS" --retry-times "${BENCH_RETRY_TIMES:-0}" \
        --callback-threads "${BENCH_CALLBACK_THREADS:-0}" $ASYNC_FLAG
fi
if [ "$MODE" = "consume" ] || [ "$MODE" = "all" ]; then
    timeout 180 java -cp "$CP" dev.mqrust.Bench consume \
        --namesrv "$NS" --topic BenchTest --group "bench-consumer-$$" \
        --threads "$THREADS" --duration 20 --batch 100
fi
if [ -n "${BENCH_METRICS:-}" ]; then
    echo "== broker metrics ==" >&2
    curl -s --max-time 3 "http://127.0.0.1:$((BROKER_PORT + 1))/metrics" \
        | grep -E '^mq_broker_(send_|store_|deliver|pull|commitlog|message)' || true
    echo "== store breakdown ==" >&2
    curl -s --max-time 3 "http://127.0.0.1:$((BROKER_PORT + 2))/raft/state" \
        | grep -oE '"(persist_us|register_us|dedup_us|index_us|cq_us|index_maps_us|index_log_us|index_file_us|index_msg_map_us|index_physical_map_us|index_map_lock_us|writer_encode_us|writer_write_us|writer_send_us|writer_recv_us|writer_batch_calls|writer_batch_jobs|append_writer_us|append_register_us|append_cq_us|append_dedup_us|index_log_pending)": ?[0-9]+' \
        | tr '\n' ' ' >&2
    echo >&2
fi

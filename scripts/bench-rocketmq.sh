#!/bin/bash
# Performance benchmark for Apache RocketMQ 4.9.8 with the official 4.9.8 client.
#
#   scripts/bench-rocketmq.sh [namesrv-port] [send|consume|all] [size] [count] [threads]
#
# Starts a real 4.9.8 namesrv + broker (async flush, 4 queues) in a temp dir and
# prints the JSON lines from tools/mq-bench and the openjdk/rocketmq heap notes.
set -uo pipefail
export PATH="$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

ROOT=$(cd "$(dirname "$0")/.." && pwd)
PORT=${1:-21910}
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
BROKER_PORT=$((PORT + 11))
WORK=$(mktemp -d)
HOME_DIR="$WORK/home"
STORE="$WORK/store"
mkdir -p "$HOME_DIR/conf" "$STORE"

cleanup() {
    kill "${BROKER_PID:-0}" "${NS_PID:-0}" 2>/dev/null || true
    wait "${BROKER_PID:-0}" "${NS_PID:-0}" 2>/dev/null || true
    rm -rf "$WORK"
}
trap cleanup EXIT

cd "$ROOT/tools/rmq4-broker" || exit 1
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt || exit 1
CP="target/classes:$(cat target/cp.txt)"

cat > "$HOME_DIR/conf/logback_namesrv.xml" <<'EOF'
<configuration>
  <appender name="STDOUT" class="ch.qos.logback.core.ConsoleAppender">
    <encoder><pattern>%d %p %c - %m%n</pattern></encoder>
  </appender>
  <root level="WARN"><appender-ref ref="STDOUT"/></root>
</configuration>
EOF
cp "$HOME_DIR/conf/logback_namesrv.xml" "$HOME_DIR/conf/logback_broker.xml"

cat > "$WORK/namesrv.conf" <<EOF
listenPort=$PORT
EOF

cat > "$WORK/broker.conf" <<EOF
brokerClusterName=DefaultCluster
brokerName=broker-a
brokerId=0
deleteWhen=04
fileReservedTime=48
brokerRole=ASYNC_MASTER
flushDiskType=ASYNC_FLUSH
listenPort=$BROKER_PORT
storePathRootDir=$STORE
storePathCommitLog=$STORE/commitlog
autoCreateTopicEnable=true
defaultTopicQueueNums=4
namesrvAddr=127.0.0.1:$PORT
EOF

JAVA_OPTS=${JAVA_OPTS:---add-opens java.base/java.nio=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/jdk.internal.ref=ALL-UNNAMED}

java $JAVA_OPTS -Drocketmq.home.dir="$HOME_DIR" \
  -Dlogback.configurationFile="$HOME_DIR/conf/logback_namesrv.xml" \
  -cp "$CP" org.apache.rocketmq.namesrv.NamesrvStartup -c "$WORK/namesrv.conf" > "$WORK/namesrv.log" 2>&1 &
NS_PID=$!
sleep 5
java $JAVA_OPTS -Drocketmq.home.dir="$HOME_DIR" \
  -Dlogback.configurationFile="$HOME_DIR/conf/logback_broker.xml" \
  -cp "$CP" org.apache.rocketmq.broker.BrokerStartup -c "$WORK/broker.conf" > "$WORK/broker.log" 2>&1 &
BROKER_PID=$!

ready=0
for _ in $(seq 1 60); do
    if (exec 3<>"/dev/tcp/127.0.0.1/${PORT}") 2>/dev/null && (exec 3<>"/dev/tcp/127.0.0.1/${BROKER_PORT}") 2>/dev/null; then
        ready=1
        break
    fi
    if ! kill -0 "$BROKER_PID" 2>/dev/null; then
        echo "rocketmq broker exited" >&2
        tail -20 "$WORK/broker.log" >&2
        exit 1
    fi
    sleep 1
done
[ "$ready" = "1" ] || { echo "rocketmq not ready" >&2; tail -20 "$WORK/broker.log" >&2; exit 1; }

cd "$ROOT/tools/mq-bench" || exit 1
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt || exit 1
CP_BENCH="target/classes:$(cat target/cp.txt)"
NS="127.0.0.1:${PORT}"

WARMUP=${WARMUP:-5000}
if [ "$WARMUP" -gt 0 ] && [ "$MODE" = "send" ]; then
    echo "warmup: $WARMUP messages" >&2
    timeout 120 java -cp "$CP_BENCH" dev.mqrust.Bench send \
        --namesrv "$NS" --topic BenchTest --size "$SIZE" --count "$WARMUP" --threads "$THREADS" \
        --retry-times "${BENCH_RETRY_TIMES:-0}" --callback-threads "${BENCH_CALLBACK_THREADS:-0}" >/dev/null 2>&1 || true
fi
if [ "$MODE" = "send" ] || [ "$MODE" = "all" ]; then
    timeout 180 java -cp "$CP_BENCH" dev.mqrust.Bench send \
        --namesrv "$NS" --topic BenchTest --size "$SIZE" --count "$COUNT" --threads "$THREADS" \
        --retry-times "${BENCH_RETRY_TIMES:-0}" --callback-threads "${BENCH_CALLBACK_THREADS:-0}" $ASYNC_FLAG
fi
if [ "$MODE" = "consume" ] || [ "$MODE" = "all" ]; then
    timeout 180 java -cp "$CP_BENCH" dev.mqrust.Bench consume \
        --namesrv "$NS" --topic BenchTest --group "bench-rmq-$$" \
        --threads "$THREADS" --duration 20 --batch 100
fi

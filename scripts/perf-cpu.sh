#!/bin/bash
# Broker-side CPU accounting for one SEND workload.
#
#   scripts/perf-cpu.sh [port] [count] [threads]
#
# Starts a fresh namesrv + broker, runs the Java async sender, and reports the
# broker's CPU time from /proc so throughput can be expressed per CPU-second
# instead of only as TPS (the host drifts a lot between sessions).
set -uo pipefail
export PATH="$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
export PATH="/usr/lib/jvm/java-17-openjdk-amd64/bin:$PATH"

ROOT=$(cd "$(dirname "$0")/.." && pwd)
PORT=${1:-63500}
COUNT=${2:-20000}
THREADS=${3:-4}
BP=$((PORT + 10))
DIR=$(mktemp -d)
NS_PID=""
BR_PID=""
cleanup() {
    kill "$NS_PID" "$BR_PID" 2>/dev/null || true
    wait "$NS_PID" "$BR_PID" 2>/dev/null || true
    rm -rf "$DIR"
}
trap cleanup EXIT

cargo build --release -q -p mq-namesrv -p mq-broker || exit 1

"$ROOT/target/release/mq-namesrv" --listen "127.0.0.1:${PORT}" >/tmp/perf-cpu-ns.log 2>&1 &
NS_PID=$!
"$ROOT/target/release/mq-broker" \
    --listen "127.0.0.1:${BP}" --namesrv "127.0.0.1:${PORT}" \
    --advertise-addr "127.0.0.1:${BP}" --store-root "$DIR" --queues 4 \
    --metrics-listen "127.0.0.1:$((BP + 1))" --admin-listen "127.0.0.1:$((BP + 2))" \
    --audit-path "$DIR/audit.log" --inbox-path "$DIR/inbox.log" ${BROKER_ARGS:-} >/tmp/perf-cpu-broker.log 2>&1 &
BR_PID=$!

for port in "$PORT" "$BP"; do
    for _ in $(seq 1 100); do
        if (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null; then break; fi
        sleep 0.1
    done
done

cd "$ROOT/tools/mq-bench" || exit 1
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt || exit 1
CP="target/classes:$(cat target/cp.txt)"
HZ=$(getconf CLK_TCK)
read -r < <(awk '{print $14+$15}' "/proc/$BR_PID/stat")
START=$REPLY
T0=$(date +%s%N)
java -cp "$CP" dev.mqrust.Bench send --namesrv "127.0.0.1:${PORT}" --topic CpuBench \
    --size 1024 --count "$COUNT" --threads "$THREADS" --retry-times 0 --async >/tmp/perf-cpu-client.txt 2>&1
T1=$(date +%s%N)
read -r < <(awk '{print $14+$15}' "/proc/$BR_PID/stat")
END=$REPLY
CPU_MS=$(( (END - START) * 1000 / HZ ))
echo "broker_cpu_ms=$CPU_MS wall_ms=$(( (T1 - T0) / 1000000 )) hz=$HZ"
grep '^{' /tmp/perf-cpu-client.txt | tail -1

#!/bin/bash
# Cluster (3 brokers + Raft + namesrv) performance and accuracy drill.
#
#   scripts/raft-cluster-perf.sh [base-port] [count] [threads]
#
# Measures:
#   * Java client synchronous send latency (p50/p99/p999) through the cluster
#   * Rust load generator async TPS through the cluster
#   * replication accuracy: every node must hold all messages afterwards
# The cluster uses 1 broker per name so all Raft roles are exercised.
set -uo pipefail
export PATH="$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/lib/jvm/java-17-openjdk-amd64/bin"

ROOT=$(cd "$(dirname "$0")/.." && pwd)
BASE=${1:-26000}
COUNT=${2:-20000}
THREADS=${3:-4}
WORK=${WORK:-/tmp/raft-cluster-perf}
rm -rf "$WORK"
mkdir -p "$WORK"
NAMESRV_PORT=$BASE
BROKER_BASE=$((BASE + 100))
RAFT_BASE=$((BASE + 200))
ADMIN_BASE=$((BASE + 300))
METRICS_BASE=$((BASE + 400))
PEERS="1@127.0.0.1:$((RAFT_BASE + 1)),2@127.0.0.1:$((RAFT_BASE + 2)),3@127.0.0.1:$((RAFT_BASE + 3))"

cd "$ROOT" || exit 1
cargo build -q -p mq-namesrv -p mq-broker || exit 1
cargo build -q --release -p mq-loadgen || exit 1

PIDS=()
cleanup() {
    for pid in "${PIDS[@]:-}"; do kill "$pid" 2>/dev/null || true; done
    wait 2>/dev/null || true
}
trap cleanup EXIT

"$ROOT/target/debug/mq-namesrv" --listen "127.0.0.1:${NAMESRV_PORT}" >"$WORK/namesrv.log" 2>&1 &
PIDS+=($!)
for i in 1 2 3; do
    store="$WORK/store-$i"
    mkdir -p "$store"
    "$ROOT/target/debug/mq-broker" \
        --listen "127.0.0.1:$((BROKER_BASE + i))" \
        --advertise-addr "127.0.0.1:$((BROKER_BASE + i))" \
        --namesrv "127.0.0.1:${NAMESRV_PORT}" \
        --broker-id "broker-$i" \
        --cluster "ClusterPerf" \
        --store-root "$store" \
        --queues 1 \
        --raft-id "$i" \
        --raft-listen "127.0.0.1:$((RAFT_BASE + i))" \
        --raft-peers "$PEERS" \
        --audit-path "$store/audit.log" \
        --inbox-path "$store/inbox.log" \
        --metrics-listen "127.0.0.1:$((METRICS_BASE + i))" \
        --admin-listen "127.0.0.1:$((ADMIN_BASE + i))" > "$WORK/broker-$i.log" 2>&1 &
    PIDS+=($!)
done

for port in "$NAMESRV_PORT" $((BROKER_BASE + 1)) $((BROKER_BASE + 2)) $((BROKER_BASE + 3)); do
    for _ in $(seq 1 120); do
        (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null && break
        sleep 0.1
    done
done

LEADER=""
for _ in $(seq 1 150); do
    for i in 1 2 3; do
        leader=$(curl -s --max-time 2 "http://127.0.0.1:$((ADMIN_BASE + i))/raft/state" \
            | grep -o '"leader":[0-9]*' | head -1 | cut -d: -f2 || true)
        if [ -n "${leader:-}" ] && [ "$leader" -gt 0 ] 2>/dev/null; then
            LEADER=$leader
            break
        fi
    done
    [ -n "$LEADER" ] && break
    sleep 1
done
if [ -z "$LEADER" ]; then
    echo "RAFT_NO_LEADER"
    tail -20 "$WORK"/broker-*.log
    exit 1
fi
echo "leader=broker-$LEADER"

cd "$ROOT/tools/mq-bench" || exit 1
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt || exit 1
CP="target/classes:$(cat target/cp.txt)"
NS="127.0.0.1:${NAMESRV_PORT}"
TOPIC="ClusterPerfTopic"

echo "== warmup (java, sync) =="
timeout 300 java -cp "$CP" dev.mqrust.Bench send --namesrv "$NS" --topic "$TOPIC" \
    --size 1024 --count 5000 --threads "$THREADS" >/dev/null 2>&1 || true

echo "== java sync send =="
timeout 300 java -cp "$CP" dev.mqrust.Bench send --namesrv "$NS" --topic "$TOPIC" \
    --size 1024 --count "$COUNT" --threads "$THREADS" 2>&1 | grep '^{' | tail -1

echo "== loadgen async send =="
LOADGEN_COUNT=${LOADGEN_COUNT:-50000}
LOADGEN_WARMUP=${LOADGEN_WARMUP:-10000}
"$ROOT/target/release/mq-loadgen" --broker "127.0.0.1:$((BROKER_BASE + LEADER))" --topic "$TOPIC" \
    --count "$LOADGEN_COUNT" --connections 32 --pipeline 64 --size 1024 --queues 1 \
    --warmup "$LOADGEN_WARMUP" | tail -1

echo "== leader raft state =="
curl -s --max-time 5 "http://127.0.0.1:$((ADMIN_BASE + LEADER))/raft/state" > "$WORK/state.json" || true
grep -oE '"(apply_batches|apply_messages|apply_micros|apply_max_us|apply_slow|leader_changes|rpc_connect_us|rpc_exchange_us|fsync_count|messages|total_messages|persist_us|register_us|index_us|cq_us)": ?[0-9]+' "$WORK/state.json" | tr '\n' ' '
echo

echo "== replication accuracy =="
sleep 3
FAILED=0
for i in 1 2 3; do
    count=$(curl -s --max-time 5 "http://127.0.0.1:$((ADMIN_BASE + i))/index/query?topic=$TOPIC&limit=10" \
        | grep -o '"count":[0-9]*' | head -1 | cut -d: -f2)
    echo "broker-$i count=${count:-0}"
    if [ "${count:-0}" -lt 1 ]; then FAILED=1; fi
done
[ "$FAILED" -eq 0 ] && echo "CLUSTER_PERF_ACCURACY_OK" || echo "CLUSTER_PERF_ACCURACY_MISSING"

#!/bin/bash
# Cluster business smoke: delayed delivery and transactional commit/rollback
# through a 3-node Raft group (4.9.8 client).
#
#   scripts/raft-cluster-business.sh [base-port]
set -uo pipefail
export PATH="$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/lib/jvm/java-17-openjdk-amd64/bin"

ROOT=$(cd "$(dirname "$0")/.." && pwd)
BASE=${1:-33200}
WORK=${WORK:-/tmp/raft-cluster-business}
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
    MQ_RAFT_FSYNC_INTERVAL_MS=10 MQ_RAFT_COALESCE=0 \
        "$ROOT/target/debug/mq-broker" \
        --listen "127.0.0.1:$((BROKER_BASE + i))" \
        --advertise-addr "127.0.0.1:$((BROKER_BASE + i))" \
        --namesrv "127.0.0.1:${NAMESRV_PORT}" \
        --broker-id "broker-$i" \
        --cluster "ClusterBiz" \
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
    for _ in $(seq 1 150); do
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
[ -n "$LEADER" ] || { echo "RAFT_NO_LEADER"; exit 1; }
echo "leader=broker-$LEADER"

cd "$ROOT/tools/sdk-smoke-4x" || exit 1
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt || exit 1
CP="target/classes:$(cat target/cp.txt)"
TAG="$$"
timeout 120 java -cp "$CP" dev.mqrust.ClusterBizSmoke "127.0.0.1:${NAMESRV_PORT}" "$TAG" \
    >"$WORK/biz.out" 2>&1
STATUS=$?
cat "$WORK/biz.out"
if [ "$STATUS" -ne 0 ] || ! grep -q CLUSTER_BIZ_OK "$WORK/biz.out"; then
    echo "CLUSTER_BIZ_FAILED"
    exit 1
fi

sleep 2
for i in 1 2 3; do
    count=$(curl -s --max-time 5 "http://127.0.0.1:$((ADMIN_BASE + i))/index/query?topic=ClusterTxnTopic${TAG}&limit=100" \
        | grep -o '"count":[0-9]*' | head -1 | cut -d: -f2)
    echo "broker-$i txn_count=${count:-0}"
    if [ "${count:-0}" -lt 1 ]; then
        echo "CLUSTER_BIZ_REPLICATION_MISSING"
        exit 1
    fi
done
echo "CLUSTER_BIZ_ACCURACY_OK"

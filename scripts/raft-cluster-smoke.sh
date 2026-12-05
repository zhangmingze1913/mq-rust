#!/usr/bin/env bash
# R670: three mq-rust brokers with Raft, send through the leader with the
# official 4.9.8 remoting client, then verify every node applied the message.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=${WORK:-/tmp/raft-cluster}
rm -rf "$WORK"
mkdir -p "$WORK"

cd "$ROOT"
cargo build -q -p mq-broker

PEERS="1@127.0.0.1:11201,2@127.0.0.1:11202,3@127.0.0.1:11203"
PIDS=()
cleanup() {
    for pid in "${PIDS[@]:-}"; do kill "$pid" 2>/dev/null || true; done
    wait 2>/dev/null || true
}
trap cleanup EXIT

for i in 1 2 3; do
    remoting=$((11010 + i))
    admin=$((19090 + i))
    metrics=$((19200 + i))
    store="$WORK/store-$i"
    mkdir -p "$store"
    ./target/debug/mq-broker \
        --listen "127.0.0.1:${remoting}" \
        --advertise-addr "127.0.0.1:${remoting}" \
        --store-root "$store" \
        --queues 1 \
        --raft-id "$i" \
        --raft-listen "127.0.0.1:1120${i}" \
        --raft-peers "$PEERS" \
        --audit-path "$store/audit.log" \
        --inbox-path "$store/inbox.log" \
        --metrics-listen "127.0.0.1:${metrics}" \
        --admin-listen "127.0.0.1:${admin}" > "$WORK/broker-$i.log" 2>&1 &
    PIDS+=($!)
done

echo "waiting for a raft leader"
LEADER=""
for _ in $(seq 1 120); do
    for i in 1 2 3; do
        admin=$((19090 + i))
        state=$(curl -s --max-time 2 "http://127.0.0.1:${admin}/raft/state" || true)
        # openraft serializes the leader as a node id (a number).
        leader=$(echo "$state" | grep -o '"leader":[0-9]*' | head -1 | cut -d: -f2 || true)
        if [ -n "${leader:-}" ] && [ "$leader" -gt 0 ] 2>/dev/null; then
            LEADER=$leader
            break
        fi
    done
    if [ -n "$LEADER" ]; then
        echo "leader=broker-$LEADER"
        break
    fi
    sleep 1
done
if [ -z "$LEADER" ]; then
    echo "RAFT_NO_LEADER"
    tail -20 "$WORK"/broker-*.log
    exit 1
fi

cd "$ROOT/tools/sdk-smoke-4x"
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt
CP="target/classes:$(cat target/cp.txt)"
java -cp "$CP" dev.mqrust.RawSendSmoke "127.0.0.1:$((11010 + LEADER))" raft-topic raft-body

echo "verifying replication on all three nodes"
sleep 3
for i in 1 2 3; do
    admin=$((19090 + i))
    response=$(curl -s --max-time 5 "http://127.0.0.1:${admin}/index/query?topic=raft-topic&limit=10")
    count=$(echo "$response" | grep -o '"count":[0-9]*' | head -1 | cut -d: -f2)
    echo "broker-$i count=${count:-0}"
    if [ "${count:-0}" -lt 1 ]; then
        echo "RAFT_REPLICATION_MISSING broker-$i"
        echo "$response"
        exit 1
    fi
done
echo "RAFT_CLUSTER_SMOKE_OK"

#!/usr/bin/env bash
# R671: leader failover drill for the three-node Raft cluster.
#  1. start 3 brokers and wait for a leader
#  2. send msg-1 through the leader (official 4.9.8 remoting client)
#  3. kill -9 the leader
#  4. wait for a new leader among the survivors
#  5. send msg-2 through the new leader
#  6. restart the old leader and wait until it catches up
#  7. every node must report both messages
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=${WORK:-/tmp/raft-failover}
rm -rf "$WORK"
mkdir -p "$WORK"

cd "$ROOT"
cargo build -q -p mq-broker

PEERS="1@127.0.0.1:11201,2@127.0.0.1:11202,3@127.0.0.1:11203"
declare -A PIDS
cleanup() {
    for pid in "${PIDS[@]:-}"; do kill "$pid" 2>/dev/null || true; done
    wait 2>/dev/null || true
}
trap cleanup EXIT

start_node() {
    local i=$1
    local remoting=$((11010 + i))
    local admin=$((19090 + i))
    local metrics=$((19200 + i))
    local store="$WORK/store-$i"
    mkdir -p "$store"
    "$ROOT/target/debug/mq-broker" \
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
    PIDS[$i]=$!
}

admin_port() { echo $((19090 + $1)); }

leader_of() {
    # Prints the current leader id if the given broker reports one.
    local i=$1
    local state
    state=$(curl -s --max-time 2 "http://127.0.0.1:$(admin_port "$i")/raft/state" || true)
    echo "$state" | grep -o '"leader":[0-9]*' | head -1 | cut -d: -f2 || true
}

wait_for_leader() {
    local exclude=${1:-0}
    for _ in $(seq 1 120); do
        for i in 1 2 3; do
            if [ -z "${PIDS[$i]:-}" ] || ! kill -0 "${PIDS[$i]}" 2>/dev/null; then
                continue
            fi
            local leader
            leader=$(leader_of "$i")
            if [ -n "$leader" ] && [ "$leader" -gt 0 ] 2>/dev/null && [ "$leader" != "$exclude" ]; then
                echo "$leader"
                return 0
            fi
        done
        sleep 1
    done
    return 1
}

count_on() {
    local i=$1
    curl -s --max-time 5 "http://127.0.0.1:$(admin_port "$i")/index/query?topic=raft-topic&limit=10" \
        | grep -o '"count":[0-9]*' | head -1 | cut -d: -f2 || echo 0
}

echo "== phase 1: start cluster"
for i in 1 2 3; do start_node "$i"; done
LEADER=$(wait_for_leader) || { echo "RAFT_NO_LEADER"; exit 1; }
echo "leader=broker-$LEADER"

cd "$ROOT/tools/sdk-smoke-4x"
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt
CP="target/classes:$(cat target/cp.txt)"
java -cp "$CP" dev.mqrust.RawSendSmoke "127.0.0.1:$((11010 + LEADER))" raft-topic msg-1
sleep 2

echo "== phase 2: kill leader broker-$LEADER"
kill -9 "${PIDS[$LEADER]}" 2>/dev/null || true
unset 'PIDS[$LEADER]'
NEW_LEADER=$(wait_for_leader "$LEADER") || { echo "FAILOVER_NO_LEADER"; exit 1; }
echo "new_leader=broker-$NEW_LEADER"

java -cp "$CP" dev.mqrust.RawSendSmoke "127.0.0.1:$((11010 + NEW_LEADER))" raft-topic msg-2
sleep 2

echo "== phase 3: restart broker-$LEADER and wait for catch-up"
start_node "$LEADER"
CAUGHT_UP=0
for _ in $(seq 1 120); do
    if [ "$(count_on "$LEADER")" -ge 2 ] 2>/dev/null; then CAUGHT_UP=1; break; fi
    sleep 1
done
if [ "$CAUGHT_UP" -ne 1 ]; then
    echo "RESTARTED_NODE_DID_NOT_CATCH_UP"
    exit 1
fi

echo "== phase 4: verify all nodes"
FAILED=0
for i in 1 2 3; do
    count=$(count_on "$i")
    echo "broker-$i count=$count"
    if [ "${count:-0}" -lt 2 ]; then FAILED=1; fi
done
[ "$FAILED" -eq 0 ] || { echo "FAILOVER_REPLICATION_MISSING"; exit 1; }
echo "RAFT_FAILOVER_SMOKE_OK leader=$LEADER new_leader=$NEW_LEADER"

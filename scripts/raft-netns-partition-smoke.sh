#!/usr/bin/env bash
# R690: bidirectional network partition drill using one network namespace per
# broker, so iptables can isolate a single node even on one host.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=${WORK:-/tmp/raft-netns}
BR=${BR:-br-rq}
SUBNET=10.201.0
rm -rf "$WORK"
mkdir -p "$WORK"

cleanup() {
    for i in 1 2 3; do
        pkill -f "mq-broker --listen ${SUBNET}.1$i:" 2>/dev/null || true
    done
    for i in 1 2 3; do
        ip netns del "rq$i" 2>/dev/null || true
    done
    ip link del "$BR" 2>/dev/null || true
}
trap cleanup EXIT

cd "$ROOT"
cargo build -q -p mq-broker

ip link add "$BR" type bridge
ip addr add "${SUBNET}.1/24" dev "$BR"
ip link set "$BR" up
for i in 1 2 3; do
    ip netns add "rq$i"
    ip link add "veth$i" type veth peer name "vpeer$i"
    ip link set "vpeer$i" netns "rq$i"
    ip link set "veth$i" master "$BR"
    ip link set "veth$i" up
    ip netns exec "rq$i" ip addr add "${SUBNET}.1$i/24" dev "vpeer$i"
    ip netns exec "rq$i" ip link set "vpeer$i" up
    ip netns exec "rq$i" ip link set lo up
done

PEERS="1@${SUBNET}.11:11201,2@${SUBNET}.12:11202,3@${SUBNET}.13:11203"
declare -A PIDS
start_node() {
    local i=$1
    mkdir -p "$WORK/store-$i"
    ip netns exec "rq$i" "$ROOT/target/debug/mq-broker" \
        --listen "${SUBNET}.1$i:1101$i" \
        --advertise-addr "${SUBNET}.1$i:1101$i" \
        --store-root "$WORK/store-$i" \
        --queues 1 \
        --raft-id "$i" \
        --raft-listen "${SUBNET}.1$i:1120$i" \
        --raft-peers "$PEERS" \
        --audit-path "$WORK/store-$i/audit.log" \
        --inbox-path "$WORK/store-$i/inbox.log" \
        --metrics-listen "${SUBNET}.1$i:1920$i" \
        --admin-listen "${SUBNET}.1$i:1909$i" > "$WORK/broker-$i.log" 2>&1 &
    PIDS[$i]=$!
}

leader_of() {
    local i=$1
    local state
    state=$(curl -s --max-time 2 "http://${SUBNET}.1$i:1909$i/raft/state" || true)
    echo "$state" | grep -o '"leader":[0-9]*' | head -1 | cut -d: -f2 || true
}

wait_for_leader() {
    local exclude=${1:-0}
    for _ in $(seq 1 120); do
        for i in 1 2 3; do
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
    curl -s --max-time 5 "http://${SUBNET}.1$i:1909$i/index/query?topic=raft-topic&limit=10" \
        | grep -o '"count":[0-9]*' | head -1 | cut -d: -f2 || echo 0
}

partition_node() {
    local i=$1
    for j in 1 2 3; do
        [ "$j" = "$i" ] && continue
        ip netns exec "rq$i" iptables -I OUTPUT -d "${SUBNET}.1$j" -p tcp --dport "1120$j" -j DROP
        ip netns exec "rq$i" iptables -I INPUT -s "${SUBNET}.1$j" -p tcp --sport "1120$j" -j DROP
    done
    ip netns exec "rq$i" iptables -I INPUT -p tcp --dport "1120$i" -j DROP
}

heal_node() {
    local i=$1
    ip netns exec "rq$i" iptables -F 2>/dev/null || true
}

echo "== phase 1: start cluster in netns"
for i in 1 2 3; do start_node "$i"; done
LEADER=$(wait_for_leader) || {
    echo "NETNS_NO_LEADER"
    tail -10 "$WORK"/broker-*.log 2>/dev/null || true
    exit 1
}
echo "leader=broker-$LEADER"

cd "$ROOT/tools/sdk-smoke-4x"
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt
CP="target/classes:$(cat target/cp.txt)"
java -cp "$CP" dev.mqrust.RawSendSmoke "${SUBNET}.1$LEADER:1101$LEADER" raft-topic msg-1
sleep 2

echo "== phase 2: partition broker-$LEADER (bidirectional, netns-scoped)"
partition_node "$LEADER"
NEW_LEADER=$(wait_for_leader "$LEADER") || {
    echo "NETNS_NO_NEW_LEADER"
    ip netns exec "rq$LEADER" iptables -L -n 2>/dev/null | head -10 || true
    exit 1
}
echo "new_leader=broker-$NEW_LEADER"

java -cp "$CP" dev.mqrust.RawSendSmoke "${SUBNET}.1$NEW_LEADER:1101$NEW_LEADER" raft-topic msg-2
sleep 2

echo "== phase 3: heal and wait for catch-up"
heal_node "$LEADER"
CAUGHT_UP=0
for _ in $(seq 1 120); do
    if [ "$(count_on "$LEADER")" -ge 2 ] 2>/dev/null; then CAUGHT_UP=1; break; fi
    sleep 1
done
if [ "$CAUGHT_UP" -ne 1 ]; then
    echo "NETNS_HEALED_NODE_DID_NOT_CATCH_UP"
    exit 1
fi

echo "== phase 4: verify all nodes"
FAILED=0
for i in 1 2 3; do
    count=$(count_on "$i")
    echo "broker-$i count=$count"
    if [ "${count:-0}" -lt 2 ]; then FAILED=1; fi
done
[ "$FAILED" -eq 0 ] || { echo "NETNS_PARTITION_REPLICATION_MISSING"; exit 1; }
echo "RAFT_NETNS_PARTITION_SMOKE_OK leader=$LEADER new_leader=$NEW_LEADER"

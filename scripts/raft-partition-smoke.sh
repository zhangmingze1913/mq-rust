#!/usr/bin/env bash
# R673: bidirectional network partition drill with iptables.
# The leader is cut off from the other two Raft ports in both directions; the
# survivors must elect a new leader and accept writes; after healing the old
# leader catches up.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=${WORK:-/tmp/raft-partition}
rm -rf "$WORK"
mkdir -p "$WORK"

cd "$ROOT"
cargo build -q -p mq-broker
# Brokers run as unprivileged uids and /root is not traversable, so stage the
# binary in the work directory.
cp target/debug/mq-broker "$WORK/mq-broker"

PEERS="1@127.0.0.1:11201,2@127.0.0.1:11202,3@127.0.0.1:11203"
declare -A PIDS
RULES=()

cleanup() {
    heal_all
    for pid in "${PIDS[@]:-}"; do kill "$pid" 2>/dev/null || true; done
    wait 2>/dev/null || true
}

raft_port() { echo $((11200 + $1)); }
admin_port() { echo $((19090 + $1)); }

# add_rule records the chain and its match spec separately: deleting an inserted
# rule needs `iptables -D <chain> <spec>`, not the original `-I <chain> <spec>`.
# The previous version stored the -I form, so cleanup silently failed and left
# DROP rules behind that broke later runs.
add_rule() {
    local chain=$1
    shift
    if iptables -I "$chain" "$@" 2>/dev/null; then
        RULES+=("$chain|$*")
    fi
}

# All three brokers share one host, so dropping a peer port globally would also
# cut the two survivors off from each other. Each broker runs under its own uid
# (setpriv), which lets us drop only the partitioned node's outbound traffic with
# the owner match while the survivors keep talking to each other.
node_uid() { echo $((10000 + $1)); }

partition_node() {
    local i=$1
    local self_port
    self_port=$(raft_port "$i")
    add_rule INPUT -s 127.0.0.1 -p tcp --dport "$self_port" -j DROP
    add_rule OUTPUT -m owner --uid-owner "$(node_uid "$i")" -j DROP
}

heal_all() {
    for rule in "${RULES[@]:-}"; do
        local chain=${rule%%|*}
        local spec=${rule#*|}
        iptables -D "$chain" $spec 2>/dev/null || true
    done
    RULES=()
}

start_node() {
    local i=$1
    local remoting=$((11010 + i))
    local admin=$((19090 + i))
    local metrics=$((19200 + i))
    local store="$WORK/store-$i"
    local uid
    uid=$(node_uid "$i")
    mkdir -p "$store"
    chown -R "$uid:$uid" "$store"
    setpriv --reuid="$uid" --regid="$uid" --clear-groups "$WORK/mq-broker" \
        --listen "127.0.0.1:${remoting}" \
        --advertise-addr "127.0.0.1:${remoting}" \
        --store-root "$store" \
        --queues 1 \
        --raft-id "$i" \
        --raft-listen "127.0.0.1:$(raft_port "$i")" \
        --raft-peers "$PEERS" \
        --audit-path "$store/audit.log" \
        --inbox-path "$store/inbox.log" \
        --metrics-listen "127.0.0.1:${metrics}" \
        --admin-listen "127.0.0.1:${admin}" > "$WORK/broker-$i.log" 2>&1 &
    PIDS[$i]=$!
}

leader_of() {
    local i=$1
    local state
    state=$(curl -s --max-time 2 "http://127.0.0.1:$(admin_port "$i")/raft/state" || true)
    echo "$state" | grep -o '"leader":[0-9]*' | head -1 | cut -d: -f2 || true
}

wait_for_leader() {
    local exclude=${1:-0}
    for _ in $(seq 1 150); do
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

trap cleanup EXIT

echo "== phase 1: start cluster"
for i in 1 2 3; do start_node "$i"; done
LEADER=$(wait_for_leader) || { echo "RAFT_NO_LEADER"; exit 1; }
echo "leader=broker-$LEADER"

cd "$ROOT/tools/sdk-smoke-4x"
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt
CP="target/classes:$(cat target/cp.txt)"
java -cp "$CP" dev.mqrust.RawSendSmoke "127.0.0.1:$((11010 + LEADER))" raft-topic msg-1
sleep 2

echo "== phase 2: partition leader broker-$LEADER bidirectionally"
partition_node "$LEADER"
NEW_LEADER=$(wait_for_leader "$LEADER") || { echo "PARTITION_NO_LEADER"; exit 1; }
echo "new_leader=broker-$NEW_LEADER"

echo "== phase 3: write through the new leader while the partition is up"
java -cp "$CP" dev.mqrust.RawSendSmoke "127.0.0.1:$((11010 + NEW_LEADER))" raft-topic msg-2
sleep 2

echo "== phase 4: heal the partition and wait for catch-up"
heal_all
CAUGHT_UP=0
for _ in $(seq 1 120); do
    if [ "$(count_on "$LEADER")" -ge 2 ] 2>/dev/null; then CAUGHT_UP=1; break; fi
    sleep 1
done
if [ "$CAUGHT_UP" -ne 1 ]; then
    echo "HEALED_NODE_DID_NOT_CATCH_UP"
    exit 1
fi

echo "== phase 5: verify all nodes"
FAILED=0
for i in 1 2 3; do
    count=$(count_on "$i")
    echo "broker-$i count=$count"
    if [ "${count:-0}" -lt 2 ]; then FAILED=1; fi
done
[ "$FAILED" -eq 0 ] || { echo "PARTITION_REPLICATION_MISSING"; exit 1; }
echo "RAFT_PARTITION_SMOKE_OK leader=$LEADER new_leader=$NEW_LEADER"

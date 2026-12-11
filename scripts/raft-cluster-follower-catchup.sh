#!/bin/bash
# Follower catch-up drill: stop one Raft follower, keep writing through the
# leader, restart the follower with its existing store and require it to catch up
# to the full message count (the known R498 gap in the k8s notes).
#
#   scripts/raft-cluster-follower-catchup.sh [base-port] [messages-per-phase]
set -uo pipefail
export PATH="$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/lib/jvm/java-17-openjdk-amd64/bin"

ROOT=$(cd "$(dirname "$0")/.." && pwd)
BASE=${1:-34200}
PHASE=${2:-200}
WORK=${WORK:-/tmp/raft-cluster-catchup}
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

declare -A PIDS
cleanup() {
    for i in 1 2 3; do kill "${PIDS[$i]:-0}" 2>/dev/null || true; done
    kill "${NS_PID:-0}" 2>/dev/null || true
    wait 2>/dev/null || true
}
trap cleanup EXIT

start_broker() {
    local i=$1
    local store="$WORK/store-$i"
    mkdir -p "$store"
    MQ_RAFT_FSYNC_INTERVAL_MS=10 MQ_RAFT_COALESCE=0 \
        "$ROOT/target/debug/mq-broker" \
        --listen "127.0.0.1:$((BROKER_BASE + i))" \
        --advertise-addr "127.0.0.1:$((BROKER_BASE + i))" \
        --namesrv "127.0.0.1:${NAMESRV_PORT}" \
        --broker-id "broker-$i" \
        --cluster "ClusterCatchup" \
        --store-root "$store" \
        --queues 1 \
        --raft-id "$i" \
        --raft-listen "127.0.0.1:$((RAFT_BASE + i))" \
        --raft-peers "$PEERS" \
        --audit-path "$store/audit.log" \
        --inbox-path "$store/inbox.log" \
        --metrics-listen "127.0.0.1:$((METRICS_BASE + i))" \
        --admin-listen "127.0.0.1:$((ADMIN_BASE + i))" >> "$WORK/broker-$i.log" 2>&1 &
    PIDS[$i]=$!
}

"$ROOT/target/debug/mq-namesrv" --listen "127.0.0.1:${NAMESRV_PORT}" >"$WORK/namesrv.log" 2>&1 &
NS_PID=$!
for i in 1 2 3; do start_broker "$i"; done

for port in "$NAMESRV_PORT" $((BROKER_BASE + 1)) $((BROKER_BASE + 2)) $((BROKER_BASE + 3)); do
    for _ in $(seq 1 150); do
        (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null && break
        sleep 0.1
    done
done

leader_of() {
    curl -s --max-time 2 "http://127.0.0.1:$((ADMIN_BASE + $1))/raft/state" \
        | grep -o '"leader":[0-9]*' | head -1 | cut -d: -f2 || true
}
current_leader() {
    for _ in $(seq 1 150); do
        for i in 1 2 3; do
            local leader
            leader=$(leader_of "$i")
            if [ -n "${leader:-}" ] && [ "$leader" -gt 0 ] 2>/dev/null; then
                echo "$leader"
                return 0
            fi
        done
        sleep 1
    done
    return 1
}

LEADER=$(current_leader) || { echo "RAFT_NO_LEADER"; exit 1; }
FOLLOWER=0
for i in 1 2 3; do
    if [ "$i" != "$LEADER" ]; then FOLLOWER=$i; break; fi
done
echo "leader=broker-$LEADER follower=broker-$FOLLOWER"

cd "$ROOT/tools/mq-bench" || exit 1
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt || exit 1
CP="target/classes:$(cat target/cp.txt)"
NS="127.0.0.1:${NAMESRV_PORT}"
TOPIC="CatchupTopic"

echo "== phase 1: send $PHASE =="
taskset -c 4-7 timeout 300 java -cp "$CP" dev.mqrust.Bench send --namesrv "$NS" \
    --topic "$TOPIC" --size 512 --count "$PHASE" --threads 4 --retry-times 5 \
    >"$WORK/send1.json" 2>/dev/null || true
grep '^{' "$WORK/send1.json" | tail -1

echo "== kill follower broker-$FOLLOWER =="
kill -9 "${PIDS[$FOLLOWER]}" 2>/dev/null || true

echo "== phase 2: send $PHASE while follower is down =="
taskset -c 4-7 timeout 300 java -cp "$CP" dev.mqrust.Bench send --namesrv "$NS" \
    --topic "$TOPIC" --size 512 --count "$PHASE" --threads 4 --retry-times 5 \
    >"$WORK/send2.json" 2>/dev/null || true
grep '^{' "$WORK/send2.json" | tail -1

echo "== restart follower broker-$FOLLOWER =="
start_broker "$FOLLOWER"
for _ in $(seq 1 150); do
    (exec 3<>"/dev/tcp/127.0.0.1/$((BROKER_BASE + FOLLOWER))") 2>/dev/null && break
    sleep 0.2
done

TARGET=$((PHASE * 2))
CAUGHT=0
for _ in $(seq 1 120); do
    count=$(curl -s --max-time 5 "http://127.0.0.1:$((ADMIN_BASE + FOLLOWER))/index/query?limit=50000" \
        | grep -o '"count":[0-9]*' | head -1 | cut -d: -f2)
    if [ "${count:-0}" -ge "$TARGET" ]; then CAUGHT=1; break; fi
    sleep 1
done
for i in 1 2 3; do
    count=$(curl -s --max-time 5 "http://127.0.0.1:$((ADMIN_BASE + i))/index/query?limit=50000" \
        | grep -o '"count":[0-9]*' | head -1 | cut -d: -f2)
    echo "broker-$i count=${count:-0}"
done
if [ "$CAUGHT" -eq 1 ]; then
    echo "FOLLOWER_CATCHUP_OK target=$TARGET"
    exit 0
fi
echo "FOLLOWER_CATCHUP_STUCK target=$TARGET"
exit 1

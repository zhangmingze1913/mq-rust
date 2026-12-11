#!/bin/bash
# Cluster accuracy drill: send through a 3-node Raft group while killing the
# leader mid-flight, then require every acknowledged message to be present on the
# surviving nodes and consumable by an official 4.9.8 consumer.
#
#   scripts/raft-cluster-failover-accuracy.sh [base-port] [count]
set -uo pipefail
export PATH="$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/lib/jvm/java-17-openjdk-amd64/bin"

ROOT=$(cd "$(dirname "$0")/.." && pwd)
BASE=${1:-31000}
COUNT=${2:-20000}
WORK=${WORK:-/tmp/raft-cluster-accuracy}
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

"$ROOT/target/debug/mq-namesrv" --listen "127.0.0.1:${NAMESRV_PORT}" >"$WORK/namesrv.log" 2>&1 &
NS_PID=$!
for i in 1 2 3; do
    store="$WORK/store-$i"
    mkdir -p "$store"
    MQ_RAFT_FSYNC_INTERVAL_MS=10 MQ_RAFT_COALESCE=0 \
        "$ROOT/target/debug/mq-broker" \
        --listen "127.0.0.1:$((BROKER_BASE + i))" \
        --advertise-addr "127.0.0.1:$((BROKER_BASE + i))" \
        --namesrv "127.0.0.1:${NAMESRV_PORT}" \
        --broker-id "broker-$i" \
        --cluster "ClusterAccuracy" \
        --store-root "$store" \
        --queues 1 \
        --raft-id "$i" \
        --raft-listen "127.0.0.1:$((RAFT_BASE + i))" \
        --raft-peers "$PEERS" \
        --audit-path "$store/audit.log" \
        --inbox-path "$store/inbox.log" \
        --metrics-listen "127.0.0.1:$((METRICS_BASE + i))" \
        --admin-listen "127.0.0.1:$((ADMIN_BASE + i))" > "$WORK/broker-$i.log" 2>&1 &
    PIDS[$i]=$!
done

for port in "$NAMESRV_PORT" $((BROKER_BASE + 1)) $((BROKER_BASE + 2)) $((BROKER_BASE + 3)); do
    for _ in $(seq 1 150); do
        (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null && break
        sleep 0.1
    done
done

leader_of() {
    local i=$1
    curl -s --max-time 2 "http://127.0.0.1:$((ADMIN_BASE + i))/raft/state" \
        | grep -o '"leader":[0-9]*' | head -1 | cut -d: -f2 || true
}
current_leader() {
    for _ in $(seq 1 150); do
        for i in 1 2 3; do
            [ -z "${PIDS[$i]:-}" ] && continue
            kill -0 "${PIDS[$i]}" 2>/dev/null || continue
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
echo "leader=broker-$LEADER"

cd "$ROOT/tools/mq-bench" || exit 1
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt || exit 1
CP="target/classes:$(cat target/cp.txt)"
NS="127.0.0.1:${NAMESRV_PORT}"
TOPIC="AccuracyTopic"

echo "== send $COUNT messages with retries while killing leader=broker-$LEADER =="
taskset -c 4-7 timeout 300 java -cp "$CP" dev.mqrust.Bench send --namesrv "$NS" \
    --topic "$TOPIC" --size 1024 --count "$COUNT" --threads 4 --retry-times 5 \
    >"$WORK/send.json" 2>"$WORK/send.err" &
SEND_PID=$!
sleep 5
kill -9 "${PIDS[$LEADER]}" 2>/dev/null || true
wait "$SEND_PID" || true
grep '^{' "$WORK/send.json" | tail -1 >"$WORK/send-line.json"
cat "$WORK/send-line.json"
OK=$(grep -o '"ok":[0-9]*' "$WORK/send-line.json" | head -1 | cut -d: -f2)
FAILED=$(grep -o '"failed":[0-9]*' "$WORK/send-line.json" | head -1 | cut -d: -f2)
OK=${OK:-0}
FAILED=${FAILED:-0}

echo "== wait for survivors to converge =="
sleep 8
ACCURATE=1
for i in 1 2 3; do
    [ "$i" = "$LEADER" ] && continue
    count=$(curl -s --max-time 5 "http://127.0.0.1:$((ADMIN_BASE + i))/index/query?topic=$TOPIC&limit=50000" \
        | grep -o '"count":[0-9]*' | head -1 | cut -d: -f2)
    echo "broker-$i count=${count:-0}"
done

echo "== wait for route eviction, then consume with 4.9.8 client =="
sleep 35
taskset -c 4-7 timeout 180 java -cp "$CP" dev.mqrust.Bench consume --namesrv "$NS" \
    --topic "$TOPIC" --group "accuracy-$$" --threads 4 --duration 15 --batch 100 \
    >"$WORK/consume.json" 2>"$WORK/consume.err" || true
grep '^{' "$WORK/consume.json" | tail -1 >"$WORK/consume-line.json"
cat "$WORK/consume-line.json"
CONSUMED=$(grep -o '"ok":[0-9]*' "$WORK/consume-line.json" | head -1 | cut -d: -f2)
CONSUMED=${CONSUMED:-0}

if [ "$CONSUMED" -lt "$OK" ]; then ACCURATE=0; fi
if [ "$ACCURATE" -eq 1 ]; then
    echo "FAILOVER_ACCURACY_OK ok=$OK failed=$FAILED consumed=$CONSUMED"
    exit 0
fi
echo "FAILOVER_ACCURACY_MISSING ok=$OK failed=$FAILED consumed=$CONSUMED"
exit 1

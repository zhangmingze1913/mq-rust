#!/bin/bash
# Long-running cluster drill: 3 Raft brokers + namesrv, pinned client, repeated
# synchronous sends for a fixed wall time, reporting throughput, failure rate,
# p99/p999 and leader changes (the docs/32 1.0 gate).
#
#   scripts/raft-cluster-longrun.sh [base-port] [seconds]
# Env:
#   FSYNC_INTERVAL_MS=10  MQ_RAFT_FSYNC_INTERVAL_MS for the brokers
#   COALESCE=1            MQ_RAFT_COALESCE
#   BATCH=5000            messages per iteration
#   THREADS=4
#   BROKER_CPUSET=0-3 CLIENT_CPUSET=4-7
set -uo pipefail
export PATH="$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/lib/jvm/java-17-openjdk-amd64/bin"

ROOT=$(cd "$(dirname "$0")/.." && pwd)
BASE=${1:-29000}
SECONDS=${2:-600}
FSYNC_INTERVAL_MS=${FSYNC_INTERVAL_MS:-10}
COALESCE=${COALESCE:-1}
BATCH=${BATCH:-5000}
THREADS=${THREADS:-4}
BROKER_CPUSET=${BROKER_CPUSET:-0-3}
CLIENT_CPUSET=${CLIENT_CPUSET:-4-7}
WORK=${WORK:-/tmp/raft-cluster-longrun}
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
    MQ_RAFT_FSYNC_INTERVAL_MS="$FSYNC_INTERVAL_MS" MQ_RAFT_COALESCE="$COALESCE" \
        taskset -c "$BROKER_CPUSET" \
        "$ROOT/target/debug/mq-broker" \
        --listen "127.0.0.1:$((BROKER_BASE + i))" \
        --advertise-addr "127.0.0.1:$((BROKER_BASE + i))" \
        --namesrv "127.0.0.1:${NAMESRV_PORT}" \
        --broker-id "broker-$i" \
        --cluster "ClusterLong" \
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
if [ -z "$LEADER" ]; then
    echo "RAFT_NO_LEADER"
    exit 1
fi
echo "leader=broker-$LEADER fsync_interval_ms=$FSYNC_INTERVAL_MS coalesce=$COALESCE"

cd "$ROOT/tools/mq-bench" || exit 1
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt || exit 1
CP="target/classes:$(cat target/cp.txt)"
NS="127.0.0.1:${NAMESRV_PORT}"
TOPIC="LongRunTopic"
RESULTS="$WORK/results.jsonl"
: >"$RESULTS"
LEADERS_FILE="$WORK/leaders.txt"
: >"$LEADERS_FILE"

DEADLINE=$(( $(date +%s) + SECONDS ))
ITER=0
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
    ITER=$((ITER + 1))
    taskset -c "$CLIENT_CPUSET" timeout 120 java -cp "$CP" dev.mqrust.Bench send \
        --namesrv "$NS" --topic "$TOPIC" --size 1024 --count "$BATCH" --threads "$THREADS" \
        2>/dev/null | grep '^{' >>"$RESULTS" || true
    observed=""
    for i in 1 2 3; do
        candidate=$(curl -s --max-time 2 "http://127.0.0.1:$((ADMIN_BASE + i))/raft/state" \
            | grep -o '"leader":[0-9]*' | head -1 | cut -d: -f2 || true)
        if [ -n "${candidate:-}" ] && [ "$candidate" -gt 0 ] 2>/dev/null; then
            observed=$candidate
            break
        fi
    done
    [ -n "$observed" ] && echo "$observed" >>"$LEADERS_FILE"
    echo "iter=$ITER elapsed=$(( $(date +%s) - (DEADLINE - SECONDS) ))s" >&2
done

sum_key() { grep -o "\"$1\":[0-9]*" "$RESULTS" | cut -d: -f2 | awk '{s+=$1} END{print s+0}'; }
max_key() { grep -o "\"$1\":[0-9]*" "$RESULTS" | cut -d: -f2 | awk 'BEGIN{m=0} {if($1>m)m=$1} END{print m+0}'; }
OK=$(sum_key ok)
FAILED=$(sum_key failed)
TOTAL=$((OK + FAILED))
P99_MAX=$(max_key p99_us)
P999_MAX=$(max_key p999_us)
TPS_MEDIAN=$(grep -o '"tps":[0-9]*' "$RESULTS" | cut -d: -f2 | sort -n | awk '{a[NR]=$1} END{if(NR==0) print 0; else print a[int((NR+1)/2)]}')
TPS_MIN=$(grep -o '"tps":[0-9]*' "$RESULTS" | cut -d: -f2 | sort -n | awk 'NR==1{print $1; exit} END{if(NR==0) print 0}')
TPS_MAX=$(grep -o '"tps":[0-9]*' "$RESULTS" | cut -d: -f2 | sort -n | awk '{v=$1} END{print v+0}')
CHANGES=$(awk 'prev != "" && $0 != prev {c++} {if ($0 != "") prev = $0} END{print c+0}' "$LEADERS_FILE")
awk -v iters="$(wc -l <"$RESULTS")" -v total="$TOTAL" -v ok="$OK" -v failed="$FAILED" \
    -v p99="$P99_MAX" -v p999="$P999_MAX" -v tps_med="$TPS_MEDIAN" \
    -v tps_min="$TPS_MIN" -v tps_max="$TPS_MAX" -v changes="$CHANGES" 'BEGIN {
        printf "{\n  \"iterations\": %d,\n  \"messages\": %d,\n  \"ok\": %d,\n  \"failed\": %d,\n", iters, total, ok, failed;
        printf "  \"failed_pct\": %.3f,\n  \"tps_median\": %d,\n  \"tps_min\": %d,\n  \"tps_max\": %d,\n", (total ? 100.0 * failed / total : 0), tps_med, tps_min, tps_max;
        printf "  \"p99_max_us\": %d,\n  \"p999_max_us\": %d,\n  \"leader_changes\": %d\n}\n", p99, p999, changes;
    }'

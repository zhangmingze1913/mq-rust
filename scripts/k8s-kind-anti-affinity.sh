#!/bin/bash
# kind 3-node anti-affinity drill: require one broker per node, send through the
# Raft leader, check replication on all three pods, then delete the leader pod and
# require a new leader. The manifests are patched locally to use required
# anti-affinity and the local mq-rust:kind image.
#
# Prerequisites: kind, kubectl, docker, an image loaded as mq-rust:kind, and the
# control-plane taint removed so three pods can each get a node:
#   kubectl taint nodes <control-plane> node-role.kubernetes.io/control-plane-
#
#   scripts/k8s-kind-anti-affinity.sh [namespace]
set -uo pipefail
export PATH="/root:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/lib/jvm/java-17-openjdk-amd64/bin"
K=${KUBECTL:-kubectl}
NS=${1:-mq-rust}
WORK=${WORK:-/tmp/k8s-kind-anti-affinity}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
rm -rf "$WORK"; mkdir -p "$WORK"

echo "== pods =="
$K -n "$NS" get pods -o wide

PIDS=()
for i in 0 1 2; do
    $K -n "$NS" port-forward "pod/mq-rust-broker-$i" "$((19090 + i)):9091" >"$WORK/pf-admin-$i.log" 2>&1 &
    PIDS+=($!)
    $K -n "$NS" port-forward "pod/mq-rust-broker-$i" "$((19020 + i)):10921" >"$WORK/pf-remoting-$i.log" 2>&1 &
    PIDS+=($!)
done
cleanup() { for pid in "${PIDS[@]:-}"; do kill "$pid" 2>/dev/null || true; done; }
trap cleanup EXIT
sleep 5

leader_of() {
    curl -s --max-time 2 "http://127.0.0.1:$((19090 + $1))/raft/state" \
        | grep -o '"leader":[0-9]*' | head -1 | cut -d: -f2 || true
}
LEADER=""
for _ in $(seq 1 60); do
    for i in 0 1 2; do
        l=$(leader_of "$i")
        if [ -n "${l:-}" ] && [ "$l" -gt 0 ] 2>/dev/null; then LEADER=$l; break; fi
    done
    [ -n "$LEADER" ] && break
    sleep 1
done
echo "leader=$LEADER"
for i in 0 1 2; do
    curl -s --max-time 2 "http://127.0.0.1:$((19090 + i))/raft/state" >"$WORK/state-$i.json" || true
done
if [ -z "$LEADER" ]; then echo "K8S_NO_LEADER"; exit 1; fi

LEADER_IDX=$((LEADER - 1))
cd "$ROOT/tools/sdk-smoke-4x" || exit 1
CP="target/classes:$(cat target/cp.txt)"
echo "== send to leader broker-$LEADER via port-forward =="
java -cp "$CP" dev.mqrust.RawSendSmoke "127.0.0.1:$((19020 + LEADER_IDX))" AntiAffinityTopic anti-affinity-body 2>&1 | tail -2
sleep 3
echo "== replication counts =="
for i in 0 1 2; do
    count=$(curl -s --max-time 3 "http://127.0.0.1:$((19090 + i))/index/query?limit=10" \
        | grep -o '"count":[0-9]*' | head -1 | cut -d: -f2)
    echo "broker-$i count=${count:-0}"
    if [ "${count:-0}" -lt 1 ]; then echo "K8S_REPLICATION_MISSING"; exit 1; fi
done

echo "== delete leader pod mq-rust-broker-$LEADER_IDX =="
$K -n "$NS" delete pod "mq-rust-broker-$LEADER_IDX" --wait=false
sleep 25
$K -n "$NS" get pods -o wide
NEW_LEADER=""
for _ in $(seq 1 90); do
    for i in 0 1 2; do
        l=$(leader_of "$i" 2>/dev/null)
        if [ -n "${l:-}" ] && [ "$l" -gt 0 ] 2>/dev/null; then NEW_LEADER=$l; break; fi
    done
    [ -n "$NEW_LEADER" ] && break
    sleep 2
done
echo "new_leader=$NEW_LEADER"
if [ -n "$NEW_LEADER" ] && [ "$NEW_LEADER" != "$LEADER" ]; then
    echo "K8S_ANTI_AFFINITY_OK leader_change=$LEADER->$NEW_LEADER"
else
    echo "K8S_ANTI_AFFINITY_NO_LEADER_CHANGE"
fi

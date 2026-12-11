#!/bin/bash
# kind PVC drill: raft3 with the local-path StorageClass, message persistence and
# follower restart catch-up. Requires a kind cluster with local-path provisioner
# (kind ships one) and mq-rust:kind loaded.
#
#   scripts/k8s-kind-pvc.sh [namespace]
set -uo pipefail
export PATH="/root:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/lib/jvm/java-17-openjdk-amd64/bin"
K=${KUBECTL:-kubectl}
NS=${1:-mq-rust}
WORK=${WORK:-/tmp/k8s-kind-pvc}
ROOT=$(cd "$(dirname "$0")/.." || exit 1; pwd)
rm -rf "$WORK"; mkdir -p "$WORK"
FWD=()

start_forwards() {
    for pid in "${FWD[@]:-}"; do kill "$pid" 2>/dev/null || true; done
    FWD=()
    for i in 0 1 2; do
        $K -n "$NS" port-forward "pod/mq-rust-broker-$i" "$((19090 + i)):9091" >/dev/null 2>&1 &
        FWD+=($!)
        $K -n "$NS" port-forward "pod/mq-rust-broker-$i" "$((19020 + i)):10921" >/dev/null 2>&1 &
        FWD+=($!)
    done
    sleep 4
}
cleanup() { for pid in "${FWD[@]:-}"; do kill "$pid" 2>/dev/null || true; done; }

# Re-forward until every broker admin answers: a forward opened while a pod is
# restarting dies silently and would look like a missing replica.
ensure_forwards() {
    for _ in $(seq 1 20); do
        start_forwards
        local ok=1
        for i in 0 1 2; do
            curl -s --max-time 2 "http://127.0.0.1:$((19090 + i))/raft/state" >/dev/null 2>&1 || ok=0
        done
        [ "$ok" -eq 1 ] && return 0
        sleep 2
    done
    return 1
}
trap cleanup EXIT

echo "== reset namespace =="
$K delete namespace "$NS" --ignore-not-found --wait=true >/dev/null 2>&1 || true
$K create namespace "$NS" >/dev/null
cd "$ROOT" || exit 1
sed 's/image: mq-rust:latest/image: mq-rust:kind/' deploy/k8s/raft3.yaml > /tmp/raft3-pvc.yaml
awk '
/^      affinity:$/ {
    print "      affinity:"
    print "        podAntiAffinity:"
    print "          requiredDuringSchedulingIgnoredDuringExecution:"
    print "            - labelSelector:"
    print "                matchLabels:"
    print "                  app: mq-rust-broker"
    print "              topologyKey: kubernetes.io/hostname"
    skip = 1
    next
}
skip == 1 && /^      containers:$/ { skip = 0; print; next }
skip == 1 { next }
{ print }
' /tmp/raft3-pvc.yaml > /tmp/raft3-pvc-patched.yaml
mv /tmp/raft3-pvc-patched.yaml /tmp/raft3-pvc.yaml
sed -n '100,118p' /tmp/raft3-pvc.yaml
$K apply -f /tmp/raft3-pvc.yaml

echo "== wait for brokers =="
for _ in $(seq 1 120); do
    running=$($K -n "$NS" get pods -l app=mq-rust-broker --no-headers 2>/dev/null | grep -c Running || true)
    [ "$running" -ge 3 ] && break
    sleep 2
done
$K -n "$NS" get pods -o wide
echo "== pvc =="
$K -n "$NS" get pvc

ensure_forwards
leader_of() {
    curl -s --max-time 2 "http://127.0.0.1:$((19090 + $1))/raft/state" \
        | grep -o '"leader":[0-9]*' | head -1 | cut -d: -f2 || true
}
LEADER=""
for _ in $(seq 1 90); do
    for i in 0 1 2; do
        l=$(leader_of "$i")
        if [ -n "${l:-}" ] && [ "$l" -gt 0 ] 2>/dev/null; then LEADER=$l; break; fi
    done
    [ -n "$LEADER" ] && break
    sleep 2
done
echo "leader=$LEADER"
if [ -z "$LEADER" ]; then echo "K8S_PVC_NO_LEADER"; exit 1; fi
LEADER_IDX=$((LEADER - 1))

cd "$ROOT/tools/sdk-smoke-4x" || exit 1
CP="target/classes:$(cat target/cp.txt)"
send_n() {
    local n=$1
    for _ in $(seq 1 "$n"); do
        local sent=0
        for _ in $(seq 1 30); do
            (exec 3<>"/dev/tcp/127.0.0.1/$((19020 + LEADER_IDX))") 2>/dev/null || { sleep 2; continue; }
            if java -cp "$CP" dev.mqrust.RawSendSmoke "127.0.0.1:$((19020 + LEADER_IDX))" PvcTopic pvc-body >"$WORK/send.log" 2>&1; then
                sent=1
                break
            fi
            sleep 2
        done
        [ "$sent" -eq 1 ] || { tail -3 "$WORK/send.log" 2>/dev/null; return 1; }
    done
}
counts() {
    for i in 0 1 2; do
        c=$(curl -s --max-time 3 "http://127.0.0.1:$((19090 + i))/index/query?limit=10" \
            | grep -o '"count":[0-9]*' | head -1 | cut -d: -f2)
        echo "$i:${c:-none}"
    done
}

# Wait until all three brokers report at least `target` messages.
wait_all() {
    local target=$1
    for _ in $(seq 1 90); do
        local seen=0 ok=1 entry idx c
        for entry in $(counts); do
            idx=${entry%%:*}
            c=${entry##*:}
            seen=$((seen + 1))
            [ "$c" != "none" ] && [ "$c" -ge "$target" ] 2>/dev/null || ok=0
            echo "  broker-$idx count=$c"
        done
        [ "$seen" -eq 3 ] && [ "$ok" -eq 1 ] && return 0
        sleep 2
    done
    return 1
}

echo "== send 5 =="
send_n 5 || { echo "K8S_PVC_SEND_FAILED"; exit 1; }
echo "== wait for initial replication =="
wait_all 5 || { echo "K8S_PVC_REPLICATION_STUCK"; counts; exit 1; }
echo "counts after 5: $(counts | tr '\n' ' ')"

FOLLOWER=0
for i in 1 2 3; do
    if [ "$i" != "$LEADER" ]; then FOLLOWER=$i; break; fi
done
FOLLOWER_IDX=$((FOLLOWER - 1))
echo "== delete follower pod mq-rust-broker-$FOLLOWER_IDX =="
$K -n "$NS" delete pod "mq-rust-broker-$FOLLOWER_IDX" --wait=false >/dev/null
for _ in $(seq 1 120); do
    phase=$($K -n "$NS" get pod "mq-rust-broker-$FOLLOWER_IDX" -o jsonpath='{.status.phase}' 2>/dev/null || true)
    [ "$phase" = "Running" ] && break
    sleep 2
done
ensure_forwards
sleep 5

echo "== wait for catch-up =="
TARGET=5
if wait_all "$TARGET"; then
    echo "counts after restart: $(counts | tr '\n' ' ')"
    echo "K8S_PVC_CATCHUP_OK target=$TARGET"
    exit 0
fi
echo "counts after restart: $(counts | tr '\n' ' ')"
echo "K8S_PVC_CATCHUP_STUCK target=$TARGET"
exit 1

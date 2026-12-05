#!/usr/bin/env bash
# R698: three mq-rust brokers as Docker containers (host network) forming a
# Raft cluster: leader election, official 4.9.8 client write, replication check.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=${WORK:-/tmp/docker-raft}
IMAGE=${IMAGE:-mq-rust:raft}
ROOTFS=$(mktemp -d)
NAMES=()
rm -rf "$WORK"
mkdir -p "$WORK"

cleanup() {
    for name in "${NAMES[@]:-}"; do docker rm -f "$name" >/dev/null 2>&1 || true; done
    rm -rf "$ROOTFS"
}
trap cleanup EXIT

if ! docker info >/dev/null 2>&1; then
    echo "docker daemon is not reachable" >&2
    exit 1
fi
command -v busybox >/dev/null || { echo "busybox required" >&2; exit 1; }

cd "$ROOT"
cargo build -q -p mq-broker

mkdir -p "$ROOTFS"/{bin,lib64,app,tmp,dev,proc,etc}
mkdir -p "$ROOTFS/lib/x86_64-linux-gnu"
cp "$(command -v busybox)" "$ROOTFS/bin/busybox"
for tool in sh ls mkdir sleep cat echo env ps grep; do ln -s busybox "$ROOTFS/bin/$tool"; done
cp target/debug/mq-broker "$ROOTFS/app/mq-broker"
ldd target/debug/mq-broker | sed -n 's/.*=> \([^ ]*\).*/\1/p' | while read -r lib; do
    mkdir -p "$ROOTFS$(dirname "$lib")"
    cp -n "$lib" "$ROOTFS$lib"
done
cp /lib64/ld-linux-x86-64.so.2 "$ROOTFS/lib64/"
tar -C "$ROOTFS" -cf - . | docker import - "$IMAGE" >/dev/null
echo "image: $IMAGE"

PEERS="1@127.0.0.1:21201,2@127.0.0.1:21202,3@127.0.0.1:21203"
for i in 1 2 3; do
    name="raft-broker-$i"
    NAMES+=("$name")
    docker run -d --name "$name" --network host "$IMAGE" \
        /app/mq-broker \
        --listen "127.0.0.1:2101$i" \
        --advertise-addr "127.0.0.1:2101$i" \
        --store-root "/tmp/store-$i" \
        --queues 1 \
        --raft-id "$i" \
        --raft-listen "127.0.0.1:2120$i" \
        --raft-peers "$PEERS" \
        --audit-path "/tmp/store-$i/audit.log" \
        --inbox-path "/tmp/store-$i/inbox.log" \
        --metrics-listen "127.0.0.1:2192$i" \
        --admin-listen "127.0.0.1:2109$i" >/dev/null
done

leader_of() {
    local i=$1
    curl -s --max-time 2 "http://127.0.0.1:2109$i/raft/state" \
        | grep -o '"leader":[0-9]*' | head -1 | cut -d: -f2 || true
}

LEADER=""
for _ in $(seq 1 120); do
    for i in 1 2 3; do
        value=$(leader_of "$i")
        if [ -n "${value:-}" ] && [ "$value" -gt 0 ] 2>/dev/null; then
            LEADER=$value
            break
        fi
    done
    if [ -n "$LEADER" ]; then break; fi
    sleep 1
done
if [ -z "$LEADER" ]; then
    echo "DOCKER_NO_LEADER"
    docker logs raft-broker-1 2>&1 | tail -10 || true
    exit 1
fi
echo "leader=broker-$LEADER"

cd "$ROOT/tools/sdk-smoke-4x"
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt
CP="target/classes:$(cat target/cp.txt)"
java -cp "$CP" dev.mqrust.RawSendSmoke "127.0.0.1:2101$LEADER" raft-topic docker-msg
sleep 3

for i in 1 2 3; do
    count=$(curl -s --max-time 5 "http://127.0.0.1:2109$i/index/query?topic=raft-topic&limit=10" \
        | grep -o '"count":[0-9]*' | head -1 | cut -d: -f2 || echo 0)
    echo "broker-$i count=${count:-0}"
    if [ "${count:-0}" -lt 1 ]; then
        echo "DOCKER_REPLICATION_MISSING broker-$i"
        exit 1
    fi
done
echo "DOCKER_RAFT_CLUSTER_OK leader=$LEADER"

echo "== phase 2: kill the leader container and expect a new leader"
docker rm -f "raft-broker-$LEADER" >/dev/null
SURVIVORS=()
for i in 1 2 3; do
    [ "$i" = "$LEADER" ] && continue
    SURVIVORS+=("$i")
done
NEW_LEADER=""
for _ in $(seq 1 120); do
    for i in "${SURVIVORS[@]}"; do
        value=$(leader_of "$i")
        if [ -n "${value:-}" ] && [ "$value" -gt 0 ] 2>/dev/null && [ "$value" != "$LEADER" ]; then
            NEW_LEADER=$value
            break
        fi
    done
    if [ -n "$NEW_LEADER" ]; then break; fi
    sleep 1
done
if [ -z "$NEW_LEADER" ]; then
    echo "DOCKER_FAILOVER_NO_LEADER"
    exit 1
fi
echo "new_leader=broker-$NEW_LEADER"

cd "$ROOT/tools/sdk-smoke-4x"
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt
CP="target/classes:$(cat target/cp.txt)"
java -cp "$CP" dev.mqrust.RawSendSmoke "127.0.0.1:2101$NEW_LEADER" raft-topic docker-msg-2
sleep 3

for i in "${SURVIVORS[@]}"; do
    count=$(curl -s --max-time 5 "http://127.0.0.1:2109$i/index/query?topic=raft-topic&limit=10" \
        | grep -o '"count":[0-9]*' | head -1 | cut -d: -f2 || echo 0)
    echo "broker-$i count=${count:-0}"
    if [ "${count:-0}" -lt 2 ]; then
        echo "DOCKER_FAILOVER_REPLICATION_MISSING broker-$i"
        exit 1
    fi
done
echo "DOCKER_RAFT_FAILOVER_OK leader=$LEADER new_leader=$NEW_LEADER"

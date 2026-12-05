#!/usr/bin/env bash
# Containerized mq-rust smoke test without pulling any base image.
#
# The host here cannot reach Docker Hub, so instead of `docker build` from a
# base image we assemble a minimal rootfs (busybox + the binary's shared
# libraries) and `docker import` it. The namesrv and broker then run with
# --network host and the official 4.9.8 Java SDK drives a send/receive round.
#
# Requirements: docker (daemon reachable), cargo, busybox-static, JDK 17+,
# Maven (dependencies cached from tools/sdk-smoke-4x), glibc host.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
NS_PORT=${1:-$((20000 + RANDOM % 5000))}
BROKER_PORT=$((NS_PORT + 1000))
IMAGE=${IMAGE:-mq-rust:local}
ROOTFS=$(mktemp -d)
NAMESRV=app-ns-$$
BROKER=app-broker-$$

cleanup() {
    docker rm -f "$NAMESRV" "$BROKER" >/dev/null 2>&1 || true
    rm -rf "$ROOTFS"
}
trap cleanup EXIT

if ! command -v docker >/dev/null 2>&1 || ! docker info >/dev/null 2>&1; then
    echo "docker daemon is not reachable" >&2
    exit 1
fi
if ! command -v busybox >/dev/null 2>&1; then
    echo "busybox is required (apt-get install busybox-static)" >&2
    exit 1
fi

cd "$ROOT"
cargo build -q -p mq-namesrv -p mq-broker

mkdir -p "$ROOTFS"/{bin,lib64,app,tmp,dev,proc,etc}
mkdir -p "$ROOTFS/lib/x86_64-linux-gnu"
cp "$(command -v busybox)" "$ROOTFS/bin/busybox"
for tool in sh ls mkdir sleep cat echo env ps grep; do ln -s busybox "$ROOTFS/bin/$tool"; done
cp target/debug/mq-broker "$ROOTFS/app/mq-broker"
cp target/debug/mq-namesrv "$ROOTFS/app/mq-namesrv"

# Copy every shared library the binaries need plus the ELF interpreter.
for binary in target/debug/mq-namesrv target/debug/mq-broker; do
    ldd "$binary" | sed -n 's/.*=> \([^ ]*\).*/\1/p' | while read -r lib; do
        mkdir -p "$ROOTFS$(dirname "$lib")"
        cp -n "$lib" "$ROOTFS$lib"
    done
done
cp /lib64/ld-linux-x86-64.so.2 "$ROOTFS/lib64/"

tar -C "$ROOTFS" -cf - . | docker import - "$IMAGE" >/dev/null
echo "image: $IMAGE"

docker run -d --name "$NAMESRV" --network host "$IMAGE" \
    /app/mq-namesrv --listen "127.0.0.1:${NS_PORT}"
docker run -d --name "$BROKER" --network host "$IMAGE" \
    /app/mq-broker \
    --listen "127.0.0.1:${BROKER_PORT}" \
    --advertise-addr "127.0.0.1:${BROKER_PORT}" \
    --namesrv "127.0.0.1:${NS_PORT}" \
    --store-root /tmp/store \
    --queues 2 \
    --register-interval-ms 2000 \
    --audit-path /tmp/audit.log \
    --inbox-path /tmp/inbox.log \
    --metrics-listen 127.0.0.1:0 \
    --admin-listen 127.0.0.1:0

for _ in $(seq 1 100); do
    if (exec 3<>"/dev/tcp/127.0.0.1/${NS_PORT}") 2>/dev/null \
        && (exec 3<>"/dev/tcp/127.0.0.1/${BROKER_PORT}") 2>/dev/null; then
        break
    fi
    sleep 0.2
done

docker ps --filter "name=$BROKER" --format '{{.Names}} {{.Status}}'
cd "$ROOT/tools/sdk-smoke-4x"
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt
CP="target/classes:$(cat target/cp.txt)"
java -cp "$CP" dev.mqrust.RemotingSmoke "127.0.0.1:${NS_PORT}" SdkSmokeTopic 3

echo "container smoke passed (namesrv ${NS_PORT}, broker ${BROKER_PORT})"

#!/usr/bin/env bash
# Single-node k3s smoke: mq-namesrv + mq-broker as host-network Pods.
#
# The host cannot reach Docker Hub, so the script assembles the pause image and
# the mq-rust image locally, imports them into k3s containerd, then runs the
# official 4.9.8 Java SDK against the Pods' host ports.
#
# Requirements: k3s (binary at /usr/local/bin/k3s), docker daemon, busybox-static,
# cargo, JDK 17+, Maven (tools/sdk-smoke-4x dependencies cached).
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
NS_PORT=20877
BROKER_PORT=21877
K3S=${K3S:-/usr/local/bin/k3s}
PAUSE_IMAGE=rancher/mirrored-pause:3.6
APP_IMAGE=mq-rust:local

cleanup() {
    "$K3S" kubectl delete -f "$ROOT/deploy/k8s/smoke-pods.yaml" --ignore-not-found >/dev/null 2>&1 || true
}
trap cleanup EXIT

if ! command -v docker >/dev/null 2>&1 || ! docker info >/dev/null 2>&1; then
    echo "docker daemon is not reachable" >&2
    exit 1
fi
if [ ! -x "$K3S" ]; then
    echo "k3s is missing at $K3S (download the release binary first)" >&2
    exit 1
fi

if ! "$K3S" kubectl get node >/dev/null 2>&1; then
    nohup "$K3S" server --disable coredns --disable traefik --disable servicelb \
        --disable metrics-server --disable local-storage --disable-cloud-controller \
        --write-kubeconfig-mode 644 --tls-san 127.0.0.1 >/tmp/k3s.log 2>&1 &
    for _ in $(seq 1 90); do
        "$K3S" kubectl get node >/dev/null 2>&1 && break
        sleep 2
    done
fi
"$K3S" kubectl get node -o wide | head -2

# --- pause image (sandbox) -------------------------------------------------
PAUSE_ROOT=$(mktemp -d)
mkdir -p "$PAUSE_ROOT/bin"
cp "$(command -v busybox)" "$PAUSE_ROOT/bin/busybox"
ln -s busybox "$PAUSE_ROOT/bin/sleep"
ln -s busybox "$PAUSE_ROOT/bin/sh"
tar -C "$PAUSE_ROOT" -cf - . \
    | docker import -c 'CMD ["/bin/sleep","infinity"]' - "$PAUSE_IMAGE" >/dev/null
docker save "$PAUSE_IMAGE" -o /tmp/mq-pause.tar
"$K3S" ctr images import /tmp/mq-pause.tar >/dev/null
rm -rf "$PAUSE_ROOT"

# --- mq-rust image ---------------------------------------------------------
cargo build -q -p mq-namesrv -p mq-broker
ROOTFS=$(mktemp -d)
mkdir -p "$ROOTFS"/{bin,lib64,app,tmp,dev,proc,etc}
mkdir -p "$ROOTFS/lib/x86_64-linux-gnu"
cp "$(command -v busybox)" "$ROOTFS/bin/busybox"
for tool in sh ls mkdir sleep cat echo env ps grep; do ln -s busybox "$ROOTFS/bin/$tool"; done
cp target/debug/mq-broker "$ROOTFS/app/mq-broker"
cp target/debug/mq-namesrv "$ROOTFS/app/mq-namesrv"
for binary in target/debug/mq-namesrv target/debug/mq-broker; do
    ldd "$binary" | sed -n 's/.*=> \([^ ]*\).*/\1/p' | while read -r lib; do
        mkdir -p "$ROOTFS$(dirname "$lib")"
        cp -n "$lib" "$ROOTFS$lib"
    done
done
cp /lib64/ld-linux-x86-64.so.2 "$ROOTFS/lib64/"
tar -C "$ROOTFS" -cf - . | docker import - "$APP_IMAGE" >/dev/null
docker save "$APP_IMAGE" -o /tmp/mq-rust.tar
"$K3S" ctr images import /tmp/mq-rust.tar >/dev/null
rm -rf "$ROOTFS"

# --- deploy and verify -----------------------------------------------------
"$K3S" kubectl apply -f "$ROOT/deploy/k8s/smoke-pods.yaml"
"$K3S" kubectl wait --for=condition=Ready pod/mq-namesrv --timeout=180s
"$K3S" kubectl wait --for=condition=Ready pod/mq-broker --timeout=180s
"$K3S" kubectl get pods -o wide

cd "$ROOT/tools/sdk-smoke-4x"
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt
CP="target/classes:$(cat target/cp.txt)"
java -cp "$CP" dev.mqrust.RemotingSmoke "127.0.0.1:${NS_PORT}" SdkSmokeTopic 3

echo "k3s smoke passed (namesrv ${NS_PORT}, broker ${BROKER_PORT})"

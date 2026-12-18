#!/usr/bin/env bash
# Run official 5.x language clients against a fresh official RocketMQ 5.5.1
# namesrv + broker + proxy (TLS with a temporary self-signed certificate).
#
# Usage: COUNT=30 tools/clients-matrix/run-official-clients.sh [node go csharp]
# Prerequisite: RocketMQ 5.5.1 binary at $ROCKETMQ_BIN, JDK 17+, Maven,
# Node.js, Go (PATH includes go1.24.6 for the cached go1.25 toolchain), .NET 8.
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
BIN=${ROCKETMQ_BIN:-/root/rocketmq-5.5.1-bin}
JAVA_HOME=${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}
export JAVA_HOME
export PATH="/usr/local/go1.24.6/bin:$JAVA_HOME/bin:$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
export ROCKETMQ_HOME="$BIN"
export DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1
DIR=/tmp/rmq-official-clients
COUNT=${COUNT:-30}
CLIENTS=("$@")
if [ ${#CLIENTS[@]} -eq 0 ]; then
    CLIENTS=(node go csharp)
fi

bash "$ROOT/scripts/clean-test-env.sh" >/dev/null 2>&1 || true
rm -rf "$DIR"
mkdir -p "$DIR/store"
openssl req -x509 -newkey rsa:2048 -nodes -days 1 \
    -keyout "$DIR/key.pem" -out "$DIR/cert.pem" \
    -subj "/CN=127.0.0.1" -addext "subjectAltName=IP:127.0.0.1,DNS:localhost" >/dev/null 2>&1
cat >"$DIR/broker.conf" <<'EOF'
brokerClusterName=DefaultCluster
brokerName=broker-a
brokerId=0
brokerIP1=127.0.0.1
listenPort=10911
namesrvAddr=127.0.0.1:9876
autoCreateTopicEnable=true
autoCreateSubscriptionGroup=true
storePathRootDir=/tmp/rmq-official-clients/store
storePathCommitLog=/tmp/rmq-official-clients/store/commitlog
enablePropertyFilter=true
EOF
cat >"$DIR/rmq-proxy.json" <<EOF
{"rocketMQClusterName":"DefaultCluster","grpcServerPort":18081,"remotingListenPort":18080,"tlsTestModeEnable":false,"tlsCertPath":"$DIR/cert.pem","tlsKeyPath":"$DIR/key.pem"}
EOF

cleanup() {
    for f in "$DIR"/*.pid; do
        [ -f "$f" ] && kill "$(cat "$f")" 2>/dev/null || true
    done
    wait 2>/dev/null || true
}
trap cleanup EXIT

cd "$BIN" || exit 1
sh bin/mqnamesrv >"$DIR/namesrv.log" 2>&1 &
echo $! >"$DIR/namesrv.pid"
for _ in $(seq 1 150); do
    (exec 3<>/dev/tcp/127.0.0.1/9876) 2>/dev/null && break
    sleep 0.2
done
sh bin/mqbroker -n 127.0.0.1:9876 -c "$DIR/broker.conf" >"$DIR/broker.log" 2>&1 &
echo $! >"$DIR/broker.pid"
for _ in $(seq 1 150); do
    (exec 3<>/dev/tcp/127.0.0.1/10911) 2>/dev/null && break
    sleep 0.2
done
for _ in $(seq 1 40); do
    if sh bin/mqadmin clusterList -n 127.0.0.1:9876 2>/dev/null | grep -q 'broker-a'; then
        break
    fi
    sleep 1
done
sh bin/mqproxy -n 127.0.0.1:9876 -pc "$DIR/rmq-proxy.json" -pm cluster >"$DIR/proxy.log" 2>&1 &
echo $! >"$DIR/proxy.pid"
for _ in $(seq 1 150); do
    (exec 3<>/dev/tcp/127.0.0.1/18081) 2>/dev/null && break
    sleep 0.2
done
sleep 2
if ! ss -ltn 2>/dev/null | grep -q ':18081'; then
    echo "official proxy failed to start:" >&2
    tail -20 "$DIR/proxy.log" >&2
    exit 1
fi
for c in node go csharp; do
    sh bin/mqadmin updateTopic -n 127.0.0.1:9876 -c DefaultCluster \
        -t "official-${c}-topic" -r 4 -w 4 >/dev/null 2>&1 || true
    sh bin/mqadmin updateSubGroup -n 127.0.0.1:9876 -c DefaultCluster \
        -g "official-${c}-group" >/dev/null 2>&1 || true
done

overall=0
for client in "${CLIENTS[@]}"; do
    echo "=== official client: $client"
    case "$client" in
        node)
            (
                cd "$ROOT/tools/clients-matrix/nodejs" || exit 1
                if [ ! -d node_modules ]; then npm install --no-audit --no-fund >/dev/null 2>&1; fi
                GRPC_DEFAULT_SSL_ROOTS_FILE_PATH="$DIR/cert.pem" \
                ROCKETMQ_ENDPOINT="127.0.0.1:18081" \
                TOPIC="official-node-topic" GROUP="official-node-group" \
                COUNT="$COUNT" NODE_SSL=true node main.cjs
            )
            ;;
        go)
            (
                cd "$ROOT/tools/clients-matrix/go" || exit 1
                GOTOOLCHAIN="${GOTOOLCHAIN:-auto}" go build -o /tmp/official-go-client . || exit 1
                GRPC_DEFAULT_SSL_ROOTS_FILE_PATH="$DIR/cert.pem" \
                ROCKETMQ_ENDPOINT="127.0.0.1:18081" \
                TOPIC="official-go-topic" GROUP="official-go-group" \
                COUNT="$COUNT" /tmp/official-go-client
            )
            ;;
        csharp)
            (
                cd "$ROOT/tools/clients-matrix/csharp" || exit 1
                dotnet build -c Release -o /tmp/official-csharp >/dev/null 2>&1 || exit 1
                ROCKETMQ_ENDPOINT="127.0.0.1:18081" \
                TOPIC="official-csharp-topic" GROUP="official-csharp-group" \
                COUNT="$COUNT" dotnet /tmp/official-csharp/mqrust-clients-csharp.dll
            )
            ;;
        *)
            echo "unsupported official client: $client"
            exit 2
            ;;
    esac
    code=$?
    echo "=== $client exit=$code"
    [ $code -ne 0 ] && overall=1
done
exit $overall

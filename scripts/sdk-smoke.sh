#!/usr/bin/env bash
# One-command SDK interoperability smoke for mq-rust.
#
#   scripts/sdk-smoke.sh 4x        official rocketmq-client:4.9.8 (must pass)
#   scripts/sdk-smoke.sh 5x        official rocketmq-client-java 5.2.2 (tracked gap)
#   scripts/sdk-smoke.sh all       4x first, then 5x (fails today)
#
# Requires: cargo, JDK 17+, Maven, openssl (5x TLS), network for the first
# Maven dependency download.
set -uo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
MODE=${1:-4x}

free_port() {
    local port
    while true; do
        port=$((20000 + RANDOM % 20000))
        if ! (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null; then
            echo "$port"
            return 0
        fi
    done
}

run_4x() {
    local port
    port=$(free_port)
    echo "== 4.9.8 SDK smoke (namesrv port ${port}) =="
    bash "$ROOT/tools/sdk-smoke-4x/run-smoke.sh" "$port"
}

run_5x() {
    local port
    port=$(free_port)
    echo "== 5.x SDK smoke (remoting port ${port}) =="
    bash "$ROOT/tools/sdk-smoke/run-smoke.sh" "$port"
}

status_4x=not-run
status_5x=not-run
case "$MODE" in
    4x)
        sed -i 's/\r$//' "$ROOT/tools/sdk-smoke-4x/run-smoke.sh"
        if run_4x; then status_4x=pass; else status_4x=fail; fi
        ;;
    5x)
        sed -i 's/\r$//' "$ROOT/tools/sdk-smoke/run-smoke.sh"
        if run_5x; then status_5x=pass; else status_5x=fail; fi
        ;;
    all)
        sed -i 's/\r$//' "$ROOT/tools/sdk-smoke-4x/run-smoke.sh"
        sed -i 's/\r$//' "$ROOT/tools/sdk-smoke/run-smoke.sh"
        if run_4x; then status_4x=pass; else status_4x=fail; fi
        if run_5x; then status_5x=pass; else status_5x=fail; fi
        ;;
    *)
        echo "usage: $0 [4x|5x|all]" >&2
        exit 2
        ;;
esac

echo "== summary =="
echo "4.9.8 SDK: ${status_4x}"
echo "5.x SDK:   ${status_5x}"

# 4.9.8 has to stay green; 5.x is a known tracked gap until it is fixed.
if [ "$status_4x" = "fail" ] || [ "$status_5x" = "fail" ]; then
    exit 1
fi

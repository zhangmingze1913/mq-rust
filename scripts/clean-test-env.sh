#!/usr/bin/env bash
# Remove leftover test/benchmark processes and temporary stores before a run.
# 测试/基准前清理遗留进程与临时目录。
# Usage: scripts/clean-test-env.sh [--deep]
#   --deep also removes build output (Cargo target + client build artifacts).
set -uo pipefail

DEEP=0
if [ "${1:-}" = "--deep" ]; then
    DEEP=1
fi

pkill -x mq-broker 2>/dev/null || true
pkill -x mq-namesrv 2>/dev/null || true
pkill -x mq-bench 2>/dev/null || true
pkill -x mq-loadgen 2>/dev/null || true
# Official RocketMQ broker/namesrv started by the comparison matrices.
pkill -f 'org.apache.rocketmq.(namesrv|broker|proxy).*Startup' 2>/dev/null || true

rm -rf /tmp/mq-rust-* /tmp/bench-mqrust-* /tmp/dl-broker \
    /tmp/perf-clean-* /tmp/bench-repeat-* /tmp/bench-store* \
    /tmp/bench-migrate-* /tmp/migrate-bench-* \
    /tmp/admin-smoke-* /tmp/java-matrix* /tmp/acceptance.log \
    /tmp/mq-perf-* /tmp/perf-cpu-* /tmp/perf-drift* \
    /tmp/raft-* /tmp/docker-raft* /tmp/k8s-* /tmp/client-matrix-*

if [ "$DEEP" = "1" ]; then
    ROOT=$(cd "$(dirname "$0")/.." && pwd)
    rm -rf "$ROOT/target"
    rm -rf "$ROOT"/tools/*/target
    rm -rf "$ROOT/tools/clients-matrix/nodejs/node_modules"
    rm -rf /root/.cache/go-build
fi

echo "cleaned: brokers=$(pgrep -x mq-broker | wc -l) namesrv=$(pgrep -x mq-namesrv | wc -l) tmp_dirs=$(ls -d /tmp/mq-rust-* /tmp/bench-mqrust-* /tmp/perf-clean-* 2>/dev/null | wc -l) deep=$DEEP"

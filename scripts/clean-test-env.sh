#!/usr/bin/env bash
# Remove leftover test/benchmark processes and temporary stores before a run.
# 测试/基准前清理遗留进程与临时目录。
set -uo pipefail
pkill -x mq-broker 2>/dev/null || true
pkill -x mq-namesrv 2>/dev/null || true
pkill -x mq-bench 2>/dev/null || true
rm -rf /tmp/mq-rust-* /tmp/bench-mqrust-* /tmp/dl-broker
echo "cleaned: brokers=$(pgrep -x mq-broker | wc -l) namesrv=$(pgrep -x mq-namesrv | wc -l) tmp_dirs=$(ls -d /tmp/mq-rust-* /tmp/bench-mqrust-* 2>/dev/null | wc -l)"

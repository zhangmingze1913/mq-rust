#!/bin/bash
# Verify the optional RocksDB backends (CQ mirror/fallback and timer timeline).
# 验证可选 RocksDB 后端（CQ 镜像/回退与 timer 时间线）。
set -uo pipefail
export PATH="${HOME}/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
export LIBCLANG_PATH="${LIBCLANG_PATH:-/usr/lib/llvm-18/lib}"
cd "$(dirname "$0")/.." || exit 1

fail=0
run() {
    echo "== $*"
    if ! "$@"; then
        echo "FAILED: $*"
        fail=1
    fi
}

run cargo test -p mq-store --features rocksdb
run cargo test -p mq-timer --features rocksdb
run cargo test -p mq-broker --features rocksdb --test rocks_cq_integration
run cargo test -p mq-broker --features rocksdb --test timer_engine_rocks

if [ "$fail" -ne 0 ]; then
    echo "ROCKSDB_FEATURES_FAILED"
    exit 1
fi
echo "ROCKSDB_FEATURES_OK"

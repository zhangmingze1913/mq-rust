#!/usr/bin/env bash
# Reproducible clean-room full verification for mq-rs.
#
# Usage:
#   scripts/full-verify-clean.sh
#   SKIP_CLEAN=1 SKIP_BENCH=1 SKIP_CLIENTS=1 scripts/full-verify-clean.sh
#
# Env:
#   SKIP_CLEAN=1    keep target/ and test artifacts
#   SKIP_BENCH=1    skip scripts/bench-suite.sh
#   SKIP_CLIENTS=1  skip official multi-language clients
#   PORT, COUNT, RUST_COUNT, BENCH_PORT
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
export PATH="$HOME/.cargo/bin:/usr/local/go1.24.6/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
cd "$ROOT" || exit 1
overall=0

if [ "${SKIP_CLEAN:-0}" != "1" ]; then
    bash scripts/clean-test-env.sh --deep || overall=1
fi

cargo fmt --all -- --check || overall=1
cargo test --workspace >/tmp/full-verify-tests.log 2>&1
test_code=$?
grep 'test result:' /tmp/full-verify-tests.log | tail -3
echo "TESTS_EXIT=$test_code"
[ $test_code -ne 0 ] && overall=1
cargo clippy --workspace --all-targets -- -D warnings >/tmp/full-verify-clippy.log 2>&1
clippy_code=$?
echo "CLIPPY_EXIT=$clippy_code"
[ $clippy_code -ne 0 ] && { tail -20 /tmp/full-verify-clippy.log; overall=1; }

if [ "${SKIP_BENCH:-0}" != "1" ]; then
    bash scripts/bench-suite.sh "${BENCH_PORT:-61000}" 2>&1 | tail -8
fi

if [ "${SKIP_CLIENTS:-0}" != "1" ]; then
    REPORT=/tmp/full-verify-clients.jsonl COUNT="${COUNT:-30}" \
        bash tools/clients-matrix/run-clients.sh go node python csharp || overall=1
    REPORT=/tmp/full-verify-clients.jsonl PLAINTEXT=1 COUNT="${RUST_COUNT:-10}" \
        bash tools/clients-matrix/run-clients.sh rust || overall=1
fi

echo "FULL_VERIFY_EXIT=$overall"
exit $overall

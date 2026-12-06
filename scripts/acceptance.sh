#!/usr/bin/env bash
# R719: one-command acceptance run for the key 1.0 gates.
#
#   scripts/acceptance.sh            # quick: gate + 4.9.8 SDK + 5.x SDK + lazy SDK
#   scripts/acceptance.sh full       # + 100k migration benchmark
#   scripts/acceptance.sh docker     # + Docker 3-node Raft cluster (needs dockerd)
#
# Every phase prints PASS/FAIL and the script exits non-zero if any failed.
set -uo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
MODE=${1:-quick}
LOG=${LOG:-/tmp/acceptance.log}
cd "$ROOT"
: > "$LOG"
# Normalise line endings: the repo may be checked out with CRLF on Windows.
for f in scripts/*.sh tools/sdk-smoke-4x/run-smoke.sh tools/sdk-smoke/run-smoke.sh; do
    [ -f "$f" ] && sed -i 's/\r$//' "$f" 2>/dev/null || true
done

declare -a RESULTS=()
record() {
    local name=$1 status=$2
    RESULTS+=("$name=$status")
    echo "ACCEPTANCE $name=$status" | tee -a "$LOG"
}

run() {
    local name=$1
    shift
    echo "== $name" | tee -a "$LOG"
    if "$@" >> "$LOG" 2>&1; then
        record "$name" PASS
    else
        record "$name" FAIL
    fi
}

gate() {
    cargo fmt --all -- --check || return 1
    cargo clippy --workspace --all-targets -- -D warnings || return 1
    if cargo test --workspace; then
        return 0
    fi
    # Integration tests use ephemeral free ports; a collision can flake one test.
    # Retry the suite once before failing the gate.
    echo "RETRY cargo test --workspace"
    cargo test --workspace
}
run gate gate
if command -v powershell >/dev/null 2>&1; then
    run gate_docs powershell -ExecutionPolicy Bypass -File scripts/check-docs.ps1 -SkipDist
elif command -v pwsh >/dev/null 2>&1; then
    run gate_docs pwsh -File scripts/check-docs.ps1 -SkipDist
else
    record gate_docs SKIP
fi
run sdk4 bash scripts/sdk-smoke.sh 4x
run sdk5 bash scripts/sdk-smoke.sh 5x
run_retry() {
    local name=$1
    shift
    for attempt in 1 2 3; do
        if "$@" >> "$LOG" 2>&1; then
            record "$name" PASS
            return
        fi
        echo "RETRY $name attempt=$attempt" | tee -a "$LOG"
        sleep 2
    done
    record "$name" FAIL
}

run_retry sdk_lazy bash scripts/sdk-smoke-lazy.sh
run admin_smoke bash scripts/admin-smoke-4x.sh

if [ "$MODE" = "full" ] || [ "$MODE" = "docker" ] || [ "$MODE" = "all" ]; then
    run migrate_100k bash scripts/bench-migrate.sh 100000
fi
if [ "$MODE" = "docker" ] || [ "$MODE" = "all" ]; then
    run docker_raft bash scripts/docker-raft-cluster-smoke.sh
fi

FAILED=0
for item in "${RESULTS[@]}"; do
    [[ "$item" == *"=FAIL" ]] && FAILED=1
done
echo
echo "== summary =="
printf '%s\n' "${RESULTS[@]}"
if [ "$FAILED" -eq 0 ]; then
    echo "ACCEPTANCE_OK mode=$MODE"
    exit 0
fi
echo "ACCEPTANCE_FAILED mode=$MODE (see $LOG)"
exit 1

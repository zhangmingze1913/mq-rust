#!/usr/bin/env bash
# Run the MQ-rust quality gate inside WSL/Linux.
#
# The Windows checkout stays the source of truth; this script copies it into the
# Linux filesystem (ext4 is much faster than /mnt/f for cargo) and then runs
# fmt + clippy + tests there.
#
# Usage (from Windows):
#   wsl -d Ubuntu -u root -- bash /mnt/f/DSH-code/mq-rust/scripts/wsl-verify.sh
#
# Environment:
#   SRC       source checkout (default /mnt/f/DSH-code)
#   WORK      Linux working copy (default /root/mq-rust)
set -u
SRC="${SRC:-/mnt/f/DSH-code}"
WORK="${WORK:-/root/mq-rust}"
export PATH="/root/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

echo "== sync $SRC/mq-rust -> $WORK =="
mkdir -p "$WORK"
tar -C "$SRC" -cf - --exclude=mq-rust/.git --exclude=mq-rust/target --exclude=mq-rust/dist mq-rust \
  | tar -C "$(dirname "$WORK")" -xf -
cd "$WORK" || exit 1

status=0
echo "== cargo fmt --check =="
if ! cargo fmt --all -- --check; then
  echo "FMT: FAIL"
  status=1
else
  echo "FMT: OK"
fi

echo "== cargo clippy =="
if ! cargo clippy --workspace --all-targets -- -D warnings; then
  echo "CLIPPY: FAIL"
  status=1
else
  echo "CLIPPY: OK"
fi

echo "== cargo test --workspace =="
if ! cargo test --workspace 2>&1 | tee /tmp/mq-rust-test.log | grep -E '^test result|^error'; then
  :
fi
if grep -qE 'FAILED|^error' /tmp/mq-rust-test.log; then
  echo "TEST: FAIL"
  status=1
else
  passed=$(grep -E '^test result' /tmp/mq-rust-test.log | awk -F'[ .;]+' '{p+=$4; f+=$6} END {print p}')
  failed=$(grep -E '^test result' /tmp/mq-rust-test.log | awk -F'[ .;]+' '{p+=$4; f+=$6} END {print f}')
  echo "TEST: OK passed=$passed failed=$failed"
fi

exit "$status"

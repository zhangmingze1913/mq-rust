#!/bin/sh
# Exercise deploy/k8s/scale-raft.sh without a cluster by mocking kubectl.
set -eu
ROOT=$(cd "$(dirname "$0")/.." && pwd)
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
mkdir -p "$TMP/bin"
cat > "$TMP/bin/kubectl" <<'MOCK'
#!/bin/sh
printf '%s\n' "$*" >> "${MOCK_LOG:?}"
case "$*" in
  *"/raft/add"*) echo '{"added":4}' ;;
  *"/raft/remove"*) echo '{"removed":4}' ;;
  *"/raft/state"*) echo '{"initialized":true,"leader":1,"members":[1,2,3]}' ;;
  *) : ;;
esac
MOCK
chmod +x "$TMP/bin/kubectl"
export PATH="$TMP/bin:$PATH"
export MOCK_LOG="$TMP/calls.log"
export NS=mq-rust

out=$(sh "$ROOT/deploy/k8s/scale-raft.sh" add 4 2>&1)
echo "$out" | grep -q '"added":4' || { echo "add failed: $out" >&2; exit 1; }
grep -q 'scale statefulset mq-rust-broker --replicas=4' "$MOCK_LOG" || {
    echo "scale up request missing" >&2; exit 1;
}
grep -q '/raft/add?node=4' "$MOCK_LOG" || { echo "add request missing" >&2; exit 1; }

: > "$MOCK_LOG"
out=$(sh "$ROOT/deploy/k8s/scale-raft.sh" remove 3 2>&1)
echo "$out" | grep -q '"removed":4' || { echo "remove failed: $out" >&2; exit 1; }
grep -q 'scale statefulset mq-rust-broker --replicas=3' "$MOCK_LOG" || {
    echo "scale down request missing" >&2; exit 1;
}
grep -q '/raft/remove?node=4' "$MOCK_LOG" || { echo "remove request missing" >&2; exit 1; }

echo "scale-raft mock: OK"

# Kubernetes manifests

| File | Purpose |
|---|---|
| `mq-rust.yaml` | Namesrv + broker Deployment + TC example |
| `raft3.yaml` | 3-broker raft StatefulSet |
| `raft4.yaml` / `raft4-multi.yaml` | 4-broker raft variants |
| `raft3-dynamic.yaml` | 3 replicas whose peers already list node 4 (scale target) |
| `kind-2node.yaml` / `kind-3node.yaml` / `kind-4node.yaml` | kind cluster definitions |
| `kind-pv.yaml` | local PV example |
| `scale-raft.sh` | scale the raft StatefulSet and add/remove the voter |
| `DYNAMIC-SCALE.md` | 3 -> 4 -> 3 walkthrough |

## Build and load the image

```sh
docker build -f deploy/Dockerfile -t mq-rust:latest .
# kind:
kind load docker-image mq-rust:latest --name <cluster>
```

## Apply

```sh
kubectl apply -f deploy/k8s/raft3-dynamic.yaml
kubectl -n mq-rust get pods,svc
```

Brokers listen on:

```text
10921 remoting, 19301 raft, 9090 metrics, 9091 admin
```

## Dynamic scale

```sh
sh deploy/k8s/scale-raft.sh add 4
sh deploy/k8s/scale-raft.sh remove 3
```

Only `mq-rust-broker-0` bootstraps the raft group; the other pods start idle
and are added with `/raft/add`. Removal uses `ReplaceAllVoters`.

See `DYNAMIC-SCALE.md` for prerequisites and caveats.

## Validation

- YAML parses: `python -c "import yaml; list(yaml.safe_load_all(open('...')))"`
- Schema validation: `scripts/check-k8s-manifests.ps1` (or `.sh`) with
  [kubeconform](https://github.com/yannh/kubeconform); 33 resources valid.
- Real scale test: kind v1.30.0 single node, 3→4→3 via `scale-raft.sh`
  (anti-affinity removed for the single-node test).
- In-cluster smoke: `kubectl run full-link --image=mq-rust-test:latest ...`
  produced `sent=512 failed=832 received=1280` in 20s (single node, not a
  performance result).
- Scale script logic: `sh scripts/test-k8s-scale.sh` (mocked kubectl)
- No live cluster is used in this repository's CI.

## Known gaps

- PVC cleanup after scale-down is manual.
- Namesrv route refresh after scale is not automated.
- No NetworkPolicy/HPA/PDB examples yet.
- Deleting `mq-rust-broker-0` in kind left it at 1000 messages while the
  other replicas had 1280 (R498). Re-tested in R999 with a follower stop/restart:
  `scripts/raft-cluster-follower-catchup.sh` reports 400/400/400 and
  FOLLOWER_CATCHUP_OK, so the issue did not reproduce on the current Raft path.

## R1000 kind validation (2026-12-11)

- kind v0.20.0 + `kindest/node:v1.29.0`, three nodes; image built from the current
  release binaries as `mq-rust:kind` (ubuntu:24.04 base, because WSL 24.04 binaries
  need glibc 2.38+ and debian bookworm ships 2.36).
- With the broker anti-affinity switched to **required**, the three pods landed on
  `mqrust-worker`, `mqrust-control-plane` and `mqrust-worker2` (the control-plane
  taint was removed so a third node was schedulable).
- Leader=1, one raw send through the leader, `/index/query` count=1 on all three
  brokers, and deleting the leader pod elected leader 2
  (`scripts/k8s-kind-anti-affinity.sh`).
- `/ready` is leader-only, so followers stay NotReady and a StatefulSet rolling
  update would block; use `/health` (or TCP 10921) for broker readiness and keep
  `/ready` for leader-aware probes.
- PVC persistence plus broker-kill catch-up in kind is still pending (R1001).

## R1001 kind PVC drill (2026-12-11)

- `raft3.yaml` (local-path volumeClaimTemplates) on kind: three PVCs Bound at 2Gi;
- five sends through the leader, all three brokers at count=5;
- deleting a follower pod and recreating it from its PVC brought the cluster back to
  5/5/5 (`scripts/k8s-kind-pvc.sh` reports K8S_PVC_CATCHUP_OK);
- the script retries port-forward and send because forwards opened during a pod
  restart die silently.

# Dynamic Raft scale (3 -> 4 -> 3)

`raft3-dynamic.yaml` is a 3-replica StatefulSet whose brokers already know the
address of node 4. The fourth pod is not a voter until `/raft/add` succeeds.

## Prerequisites

- `kubectl` with access to the `mq-rust` namespace
- image `mq-rust:latest` present on the nodes
- `deploy/k8s/raft3-dynamic.yaml` applied

## Scale up

```sh
kubectl apply -f deploy/k8s/raft3-dynamic.yaml
sh deploy/k8s/scale-raft.sh add 4
```

`scale-raft.sh` then:

1. scales the StatefulSet to 4;
2. waits for rollout;
3. finds the openraft leader from `/raft/state`;
4. posts `/raft/add?node=4&addr=mq-rust-broker-3.mq-rust-broker:19301`;
5. prints the final `/raft/state`.

## Scale down

```sh
sh deploy/k8s/scale-raft.sh remove 3
```

The script scales to 3 and posts `/raft/remove?node=4` on the leader.
`remove_node` uses `ChangeMembers::ReplaceAllVoters`, so node 4 leaves the
voter set. Delete its PVC manually if the data is no longer needed.

## Notes

- Only `mq-rust-broker-0` bootstraps the raft group; other pods start idle.
- `scale-raft.sh` uses bash `/dev/tcp` inside the broker image.
- Tested with a mocked kubectl (`scripts/test-k8s-scale.sh`); not yet against a
  real cluster.

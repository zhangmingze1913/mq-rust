# MQ-rust

[中文](README.md) | **English**

> A message middleware written in Rust: compatible with the **Apache RocketMQ 4.9.8
> Remoting protocol and the official Java SDK**, and also exposing the **5.x gRPC**
> API. It ships a CommitLog/ConsumeQueue store, transactional/delayed/retry/ordered
> messages, **three-replica Broker Raft replication**, a three-replica TC
> (transaction coordinator), Kubernetes assets and observability.

- **Version**: `2.19.164` (2.x GA; 5.5.1 surface in [docs/286](docs/286-2.19.164-发布说明.md); 1.0.0 history in [docs/32](docs/32-1.0-checklist.md))
- **Tests**: `cargo test --workspace` → **471 passed / 0 failed**; fmt/clippy clean
- **Client matrices**: official 4.9.8 Remoting **38/38**, 5.5.1 Remoting **38/38**;
  official 5.2.2 gRPC **8/8**, RocketMQ 5.5.1's gRPC client 5.0.5 **8/8** (lite skipped on 5.0.5)
- **Cluster**: three-replica Broker Raft (log/snapshot/group commit/connection pool),
  leader-only nameserver registration, no acknowledged message loss on failover;
  three-node kind with required anti-affinity and PVC catch-up validated
- **Acceptance**: `scripts/acceptance.sh quick|full|docker`; quick covers the gate,
  4.x/5.x SDKs, lazy startup and the admin smoke
- **Performance (native per-type matrix, 2026-12-25, gates async>99k / sync>43k)**:
  physical Windows 10 Pro (8 logical CPUs / 15.73GB RAM), native-only
  mq-broker/mq-namesrv, no WSL/Kiri/Docker. Official Rust pin `4dc481dc`, 1KiB,
  `batch_send`, async16 concurrent batch requests / sync one request awaited sequentially;
  each cell ran after cleaning store/log and restarting:
  - NORMAL: async keeps batch64, three runs 112,974 / 112,084 / 112,775, median
    **112,775 >99k**; sync moves to batch256, three runs 65,792 / 64,974 / 43,126,
    median **64,974 >43k** (3/3 above the gate, minimum43,126);
  - best sync samples: MIXED47,477(batch64), FIFO62,469(batch256), PRIORITY68,139
    (batch256) pass43k; DELAY best29,304(batch32) misses;
  - async by type: MIXED109,777(batch64) passes; FIFO c24/batch256 three runs
    101,475 /98,972 /102,080, median **101,475 >99k**; PRIORITY c24/batch256 three runs
    100,721 /99,347 /102,107, median **100,721 >99k**; both pass by median with 2/3
    runs above the gate and one low run each; optimized DELAY async55,363/54,841
    (mean55,102 vs baseline53,156), sync28,985/27,467 shows no proven gain; still low;
  - TRANSACTION half prepare async7,036 (from294), sync5,969 (from292) after deferred
    fsync (~23.9x/20.4x) but remains below99k/43k; LITE Go median28,790/27,322 remains
    below; LITE 2.19.164 uses one CommitLog write for bind+LMQ shadow and a
    lower-allocation shadow, improving baseline27,210/25,773 medians by ~5.8%/6.0%;
    raw runs are in docs/114 §21; only transaction prepare was tested; all rows failed=0;
  - full tables/latency: [docs/286 §2](docs/286-2.19.164-发布说明.md),
    [docs/114 §21](docs/114-多语言客户端验证.md). Business code is2.19.164
    (LITE, DELAY and TRANSACTION optimizations; docs/114 §21–§22).
- **Historical Kiri/WSL clean re-runs**: 2.19.154 adopts the remoting binary-response encoding
  fix: the protocol layer already defaulted responses to binary, but the connection
  forced them back to the request encoding, cancelling the optimization. Across four
  interleaved Kiri A/B rounds every candidate async and sync median beat its paired HEAD;
  the 12-sample candidate median was async **18,499** vs **15,229** (+21.5%), sync
  **6,732** vs **6,337** (+6.2%), with eight suites at failed=0
  (see [docs/117 §67](docs/117-gRPC并发CQ顺序与全链路压测.md)). Absolute results on the
  then-slow host remain below sync>13k, so that phase stayed active; the best
  clean historical 2.19.129 suite was async 28,297 / sync 10,947. Release 2.19.133
  re-tested mmap CommitLog, in-thread index-log buffering, single-buffer frame encoding
  and inline response writing with isolated builds; none delivered a stable win on both
  metrics and all were reverted. One fresh-WSL-reset 2.19.132 baseline reached async
  30,637 / sync 12,085, but host drift returned and the two gates are not yet stable
  (see [docs/117 §68](docs/117-gRPC并发CQ顺序与全链路压测.md)). Release 2.19.134
  additionally adopts lightweight SEND field parsing: per-message clones of unused
  `producerGroup/defaultTopic/brokerName` fields are removed, cutting the measured
  server parse phase from about 2.90us to 1.98us (-32%) with four fresh-VM candidate
  suites at failed=0; the jemalloc global-allocator candidate showed no stable gain and
  was reverted. Release 2.19.135 adopts the trace fast path: event names borrow static
  `Cow<'static, str>` values and persistence locking happens only when a trace store is
  attached; across two fresh-VM rounds the six-sample medians were async **20,679**
  vs 20,492 (+0.9%), sync **8,666** vs 7,770 (+11.5%), failed=0. Release 2.19.136
  re-tested concurrent SEND dispatch and single-pass field traversal in isolated
  fresh-VM runs; both were unprofitable and reverted. Release 2.19.137 records that a
  Windows-side `wsl -d kiri -- sleep` client process is required to keep the Kiri
  engine from auto-sleeping during long suites. Release 2.19.138 re-tested response
  write coalescing; sync was lower than control in both fresh-VM rounds and it was
  reverted. Release 2.19.139 re-tested a shared trace-topic interner; async and sync
  were lower than control in both fresh-VM rounds, so it was reverted too. Release
  2.19.140 re-tested response coalescing with a zero-copy lone-reply path; the two
  rounds still did not show a stable win on both metrics and it was reverted. Release
  2.19.142 adopts a static `Cow<'static, str>` for `RemotingCommand.language`,
  removing one language-name String allocation from each decoded request and each
  constructed response; the six-sample medians improved by about +6.1% async and
  +5.7% sync, with protocol 24 / broker lib 95 tests passing. Releases 2.19.143/2.19.144
  re-tested a single-buffer binary header encoder end-to-end, but host window drift
  obscured the result. Release 2.19.146 measured it deterministically: SEND response
  encoding dropped from 155.29ns to 44.36ns per call (about -71%), so the single-buffer
  header change was adopted. Release 2.19.147 writes the complete frame directly into
  one BytesMut, removing the header Vec allocation/copy: encoding measured 41.88ns per
  call (about -5.6% vs 2.19.146), with protocol 24 + client_e2e 1 tests passing.
  Release 2.19.148 moves SEND topic/properties directly out of the decoded extFields
  BTreeMap instead of cloning them, removing two String copies per message; protocol
  25 / broker lib 95 / client_e2e 1 tests pass. Release 2.19.149 ran the standard suite
  immediately after a WSL memory reset to 7.7GB: async median 26,969 / sync 8,576,
  failed=0, still below both gates on this host. Release 2.19.150 adds a binary SEND
  fast decoder for brokers without ACL: it builds fields directly and skips the generic
  extFields BTreeMap; decode+extract microbenchmark measured about 1,053ns to 280ns
  (-73.4%, 3.76x), with protocol 28 / broker lib 95 / client_e2e 1 / ACL integration 3 tests passing.
  Release 2.19.151 extends the same gated fast decode to default JSON SEND by borrowing
  a temporary header and using `Cow<'a,str>` values instead of allocating Strings for
  unescaped keys/values; JSON decode+extract measured 1,600.6ns to 1,379.2ns (-13.8%),
  with protocol 31 / broker lib 95 / client_e2e 1 / ACL integration 3 tests passing.
  Release 2.19.152 replaces the JSON fast path's extFields BTreeMap with a custom
  deserialized `Vec<(&str,Cow<str>)>`, removing about 13 map-node allocations:
  decode+extract measured 1,379.2ns to 1,113.0ns (-19.3%; -27.6% vs the original path).
  Release 2.19.154 adds a static-key + Vec `fast_response_ext` for SEND responses,
  read uniformly by `ext()` and binary encoding, avoiding 3 String keys and BTreeMap
  nodes; response construction measured 96.9ns to 54.0ns (about -44%).
  Java 5.2.2 Perf5 same-host comparison ([docs/114](docs/114-多语言客户端验证.md)): mq-rs send
  4,679 / recv 1,914 TPS vs official 5.5.1 proxy send 2,312–2,345 / recv 657–690 TPS;
  historical R929 comparison and cluster numbers in §8/docs/39
- **Official GitHub Rust client**: source at `apache/rocketmq-clients@4dc481d` passed
  100/100 functional sends and concurrent stress: 20k messages at 32 concurrency measured
  **10,198 send TPS**, 100k at 64 concurrency measured **9,537 send TPS**; both runs
  received every unique message and ACKed it with failed=0
  ([docs/114 §8/§9](docs/114-多语言客户端验证.md)); release 2.19.141 re-ran 20k/32
  concurrency on cumulative business code 2.19.135: send **13,063 TPS**, recv
  **4,393 TPS**, unique/ACK=20,000, failed=0; a standard suite measured async median
  25,536 / sync median 9,264. Release 2.19.145 re-ran 100k/64 concurrency on 2.19.142
  business code: send **12,271 TPS** (failed=0), recv **2,699 TPS**
  (unique/ACK=100,000), passed=true. Release 2.19.153 re-ran 20k/32 on cumulative
  2.19.152 code: send **13,422 TPS**, recv **4,325 TPS**, unique/ACK=20,000, failed=0.
- **Official GitHub Go client (physical machine, historical gates)**: Go pin `4dc481dc` from
  `apache/rocketmq-clients` stressed the natively built 2.19.156 server with GOGC=400
  and a shared read-only Message/reusable callback; sync 40k/16 median
  **30,097 TPS > 25k**, async 100k/128 in-flight median **36,310 TPS > 36k**,
  all failed=0 ([docs/114 §15](docs/114-多语言客户端验证.md)).
- **Official GitHub Rust client (2.19.158 historical 40k/32k gates)**: Rust pin `4dc481dc`, native
  `Producer::batch_send`, BATCH_SIZE=32, 1KiB; async 16 concurrent batch requests median
  **98,135 TPS > 40k**, sync one request awaited at a time median **43,360 TPS > 32k**,
  all six failed=0 ([docs/114 §16](docs/114-多语言客户端验证.md); batch-API scope).
- **Repository**: `zhangmingze1913/mq-rust` (`main`), version `2.19.164` (tag/release `v2.19.164`; the tag
  is created by the release process)
- **Current facts**: the version/test count come from this file, [docs/20](docs/20-交付索引.md)
  and the latest release notes; older numbers in historical release/audit/benchmark docs are snapshots.

---

## 1. What 1.0 rests on

| Gate | Result | Evidence |
|---|---|---|
| Three ≥600 s runs on fixed CPUs | failed **0%**, p99 max **181 ms**, leader_changes **0**, p999 237 ms–1.36 s | `scripts/raft-cluster-longrun.sh`, R999 |
| Three-node kind | passed | `deploy/k8s/kind-3node.yaml`, R1000 |
| Anti-affinity effective | required: one broker per node | R1000 |
| PVC + broker-kill catch-up | 3×2Gi Bound; **5/5/5** after restart | `scripts/k8s-kind-pvc.sh`, R1001 |
| Business accuracy | no acknowledged loss on failover, no replica-level duplicate consumption; delayed/transaction/fsync drills | R996–R999 |

> Gate definitions and the round-by-round record: [docs/32](docs/32-1.0-checklist.md)
> and `docs/rounds/R991–R1001`.

## 2. Architecture

```text
Producer / Consumer (RocketMQ Java SDK 4.9.8 / 5.x gRPC)
        │ Remoting (4.9.8)              │ gRPC (5.x)
        ▼                                ▼
   mq-namesrv (registry/heartbeat/route)   mq-broker (gRPC service)
        ▲ leader-only registration
        │
   mq-broker ×3 (Raft group)
   ├─ mq-raft: raft.log / snapshot / group-commit fsync / RPC pool
   ├─ apply → CommitLog (shards, CRC, recovery, 4.9.8 format read)
   ├─ ConsumeQueue (persistent index, cold reads, shards)
   ├─ msgId / key index (index log; 4.9.8 index/ uses scan fallback)
   ├─ Half / delayed / retry WAL and SCHEDULE_TOPIC semantics
   ├─ consumer offset persistence, idempotent Inbox consumption
   ├─ master/slave replication / promote / sync-replicate ACK
   ├─ periodic checkpoint / abort / purge / retention
   └─ TC outbox / reconciliation
        │ HTTP
        ▼
   mq-tc ×3 (openraft TCP + WAL + snapshot + compaction)
```

Design docs: [00-project overview](docs/00-项目总览.md), [06-technical architecture](docs/06-技术架构.md),
[25-Raft log replication](docs/25-Raft日志复制设计.md), [31-raft-state fields](docs/31-raft-state-fields.md).

## 3. Core capabilities

### 3.1 Protocol and clients

| Capability | Status |
|---|---|
| 4.9.8 Remoting (send/pull/heartbeat/offset/admin codes) | ✅ official Java SDK interop; all 92 inbound request codes handled |
| 5.x gRPC Messaging / Admin | ✅ Messaging 17 + Admin 16 ([coverage matrix](docs/34-5x-RPC覆盖矩阵.md)), official 4-client smoke |
| gRPC TLS / ACL / long polling / FIFO groups | ✅ |
| NameServer dynamic routing (register/heartbeat/query) | ✅ leader-only registration, immediate route update on failover |
| 307 request proxy (clientId targeted) | ✅ |
| 5.x proxy (`mqproxy`, `crates/mq-proxy`) | ⏳ QueryRoute + unary/Receive/Pull/Telemetry forwarding; POP pending |
| LiteTopic/LMQ | ⏳ `%LMQ%` naming, subscription registry, LITE_SUBSCRIPTION_CTL/GET_LITE_GROUP_INFO, LMQ write/LITE_PULL read, POP_LITE/ACK_LITE; event dispatch pending |
| ACL 2.0 | ✅ `mq-auth` policies + MQ_ACL2_FILE (topic/group/Admin); with MQ_ACL2_MTLS=1 (needs an ACL 1.x account file) the certificate fingerprint is the ACL2 subject |
| POP consumption (Remoting baseline) | ⏳ POP_MESSAGE/ACK/ChangeInvisible wired to leases, POP_CK, ordered pop, attempt checks, batch ack (200151), retry/DLQ, a background reviver (`MQ_POP_REVIVE_INTERVAL_MS`) and setConsumeMode (persisted in broker-kv) |
| Rust client `mq-client` | ✅ send/pull/route cache |

### 3.2 Message semantics

| Capability | Status |
|---|---|
| Normal / sync / async / oneway | ✅ |
| Batch, Tag, SQL92 filtering | ✅ |
| Ordered messages (FIFO groups, per-queue serial) | ✅ |
| Delayed messages (18 levels + `__STARTDELIVERTIME`) and cancel | ✅ |
| Transactions (half / commit / rollback / check-back / timeout) | ✅ |
| DLQ, retry with backoff, idempotent produce | ✅ |
| Reply messages 324/325/326 (clientId targeted) | ✅ |
| Consumer offset persistence, idempotent Inbox | ✅ |
| In-cluster delayed/transaction semantics (Raft apply) | ✅ R998 drill |

### 3.3 Storage

| Capability | Status |
|---|---|
| CommitLog segments, sharding, CRC, recovery | ✅ |
| ConsumeQueue persistence + cold reads + sharding | ✅ |
| Direct 4.9.8 commitlog/consumequeue read (`--commitlog-format rocketmq`) | ✅ 3/3 real samples |
| `migrate-4x` import/export, directory scan | ✅ |
| Retention (messages/bytes/TTL) and segment deletion | ✅ |
| Offset/metadata logs + periodic compaction, checkpoint/abort | ✅ |
| Lazy startup (1M messages 22 ms, skips replay) | ✅ lazy path only; default replays |

### 3.4 High availability and replication

| Capability | Status |
|---|---|
| Broker Raft three replicas (log/snapshot/apply) | ✅ replication, leader failover, follower catch-up |
| Leader-only nameserver registration (prevents duplicate consumption) | ✅ R997/R998 |
| Raft group-commit fsync, interval-flush mode, RPC connection pool | ✅ R991–R995 |
| Election defaults 300 ms heartbeat / 1.5–3 s election (overridable) | ✅ R997 |
| TC three-replica Raft (WAL/snapshot/compaction) | ✅ multi-process + kill leader |
| Broker master/slave replication, `--promote-to`, `--sync-replicate` ACK | ✅ |
| Route epoch / event fence / fence token | ✅ |
| Raft crash, disconnect, netns bidirectional partition drills | ✅ `scripts/raft-*-smoke.sh` |
| Docker three nodes + leader failover | ✅ (`acceptance.sh docker`) |
| kind three nodes + required anti-affinity + PVC catch-up | ✅ R1000/R1001 |
| Cluster business accuracy (failover/delay/transaction/catch-up) | ✅ R996–R999 |

### 3.5 Operations, security and observability

| Capability | Status |
|---|---|
| ACL (AccessKey + Signature, topic/group, IP/CIDR, hot reload) | ✅ |
| Remoting TLS / gRPC TLS (certificate hot rotation) | ✅ |
| `/metrics` Prometheus, `/stats`, `/raft/state`, `/version`, `/health`, `/ready` | ✅ |
| Trace (4.9.8 model, trace topic, `/traces/view`) | ✅ |
| Slow-request log (`MQ_SLOW_SEND_LOG_MS`) and SEND phase metrics | ✅ |
| Docker/compose/k8s/native deployment assets | ✅ single node, Docker three nodes, kind three nodes |

## 4. Quick start

### 4.1 Docker Compose

```bash
docker build -f deploy/Dockerfile -t mq-rust:2.19.164 .
docker compose -f deploy/docker-compose.lite.yml up -d   # namesrv + broker + 3×TC
```

The full topology (including RocketMQ comparison and Prometheus/Grafana) is in
`deploy/docker-compose.yml`.

### 4.2 Native (Windows / PowerShell)

```powershell
cargo build --release -p mq-namesrv -p mq-broker -p mq-tc
powershell -ExecutionPolicy Bypass -File deploy/native/start-mq-rust.ps1   # single-node stack
powershell -ExecutionPolicy Bypass -File deploy/native/start-tc-cluster.ps1 # three-node TC
powershell -ExecutionPolicy Bypass -File deploy/native/stop-mq-rust.ps1
```

### 4.3 Manual start (Linux, single node)

```bash
target/release/mq-namesrv --listen 127.0.0.1:9877 --broker-addr 127.0.0.1:10921
target/release/mq-broker --listen 127.0.0.1:10921 --namesrv 127.0.0.1:9877 \
  --store-root /data/mq --queues 4 \
  --metrics-listen 127.0.0.1:9090 --admin-listen 127.0.0.1:9091
target/release/mq-tc --id 1 --raft-listen 127.0.0.1:19301 --api-listen 127.0.0.1:19416 \
  --data-dir /data/tc-1 --peers 1@127.0.0.1:19301,2@127.0.0.1:19302,3@127.0.0.1:19303
```

### 4.4 Three-node Broker Raft cluster

```bash
# Every node uses the same peer list with a unique raft-id; node 1 bootstraps.
for i in 1 2 3; do
  target/release/mq-broker \
    --listen 127.0.0.1:$((10920+i)) --advertise-addr 127.0.0.1:$((10920+i)) \
    --namesrv 127.0.0.1:9877 --broker-id broker-$i --cluster ClusterDemo \
    --store-root /data/broker-$i --queues 8 \
    --raft-id $i --raft-listen 127.0.0.1:$((19300+i)) \
    --raft-peers "1@127.0.0.1:19301,2@127.0.0.1:19302,3@127.0.0.1:19303" \
    --metrics-listen 127.0.0.1:$((19090+i)) --admin-listen 127.0.0.1:$((19400+i)) &
done
```

```bash
# One-command drills/benchmarks (clean environment, automatic cleanup)
scripts/raft-cluster-smoke.sh
scripts/raft-cluster-perf.sh 27100
scripts/raft-cluster-longrun.sh 29000 600
scripts/raft-cluster-failover-accuracy.sh 31000 20000
scripts/raft-cluster-follower-catchup.sh 34200 200
scripts/raft-cluster-business.sh 33200
```

Performance mode (the default durable mode is slower, see §8):

```bash
MQ_RAFT_FSYNC_INTERVAL_MS=10   # flush every 10 ms; process crashes are safe,
                               # host power loss can lose at most this window
```

### 4.5 kind three nodes and PVC

```bash
kind create cluster --name mqrust --config deploy/k8s/kind-3node.yaml --image kindest/node:v1.29.0
docker build -f deploy/Dockerfile -t mq-rust:latest .     # manifests use this tag
kind load docker-image mq-rust:latest --name mqrust
# Three replicas need three schedulable nodes; kind taints the control plane
kubectl taint nodes mqrust-control-plane node-role.kubernetes.io/control-plane-
kubectl apply -f deploy/k8s/raft3.yaml
scripts/k8s-kind-anti-affinity.sh   # patch to required anti-affinity first
scripts/k8s-kind-pvc.sh             # PVC + broker-kill catch-up
```

Notes:
- `deploy/k8s/raft3.yaml` defaults to preferred anti-affinity; switch it to required
  for strict one-replica-per-node (the validation scripts patch it);
- broker readiness uses `tcpSocket: 10921`, so followers are Ready too; `/ready` is a
  leader-only operational probe;
- PVCs use the cluster default StorageClass (local-path on kind).

### 4.6 Official SDK interop

```bash
scripts/sdk-smoke.sh 4x    # 4.9.8 Remoting send/receive
scripts/sdk-smoke.sh 5x    # 5.x gRPC Simple/Push/Retry/DLQ
```

## 5. Configuration

The broker accepts `--config-file broker.properties` or command-line flags (run
`mq-broker --help` for the full list).

| Flag | Meaning |
|---|---|
| `--listen` / `--namesrv` / `--advertise-addr` | listen / NameServer / advertised address |
| `--store-root` / `--queues` | data directory / default queue count |
| `--flush-interval-ms` / `--flush-disk-type sync` | async flush interval / sync flush (p999 vs throughput) |
| `--group-commit` | group commit under sync flush |
| `--commitlog-shards` / `--commitlog-segment-bytes` | CommitLog shards / segment size |
| `--commitlog-format rocketmq` | read 4.9.8 commitlog/consumequeue directly |
| `--lazy-startup` | skip startup replay (with checkpoint) |
| `--raft-id` / `--raft-listen` / `--raft-peers` | Broker Raft node id, listen address, peer list |
| `--raft-snapshot-interval-secs` | Raft snapshot interval |
| `--leader-lease` / `--namesrv-admin` | leader lease / nameserver admin endpoint (route updates) |
| `--tc-url` / `--tc-reconcile-ms` | TC address list / reconciliation interval |
| `--metrics-listen` / `--admin-listen` | metrics / admin endpoints |
| `--promote-to` / `--sync-replicate` | master/slave switch / sync-replicate ACK |
| `--retain-messages` / `--retain-bytes` / `--retain-max-age-ms` | retention policy |

Common environment variables:

| Variable | Meaning |
|---|---|
| `MQ_TOKIO_WORKERS` | tokio worker count (default `min(4, cores)`) |
| `MQ_SOCKET_SNDBUF` / `MQ_SOCKET_RCVBUF` | listen socket buffers (kernel tuning by default) |
| `MQ_MAX_INFLIGHT_SENDS` / `MQ_LOCK_TIMEOUT_MS` | concurrency and lock-timeout guards |
| `MQ_LONG_POLL_MAX_MS` / `MQ_SEND_WAIT_APPLIED=0` | long-poll cap / do not wait for apply |
| `MQ_FLUSH_TIMEOUT_MS` / `MQ_SLOW_SEND_LOG_MS` | sync flush timeout / slow SEND log threshold |
| `MQ_GRPC_LONG_POLL_MS` / `MQ_GRPC_CLIENT_TTL_MS` / `MQ_GRPC_FIFO_GROUPS` / `MQ_GRPC_ACL_FILE` | gRPC behaviour and ACL |
| `MQ_RAFT_FSYNC_INTERVAL_MS` | Raft async flush window; `0` (default) group-commits each write, `10` is the recommended performance mode |
| `MQ_RAFT_HEARTBEAT_MS` / `MQ_RAFT_ELECTION_MIN_MS` / `MQ_RAFT_ELECTION_MAX_MS` | Raft heartbeat/election (default 300 / 1500 / 3000) |
| `MQ_RAFT_SNAPSHOT_INTERVAL_SECS` / `MQ_RAFT_FSYNC=0` | snapshot interval / disable fsync (diagnostics only) |
| `MQ_RAFT_COALESCE=1` + `MQ_RAFT_BATCH_WINDOW_US` / `MQ_RAFT_BATCH_MAX` | client write coalescing (default off; slower at four threads in our measurements) |

Tuning details: [docs/46](docs/46-系统调优清单.md) and [docs/45](docs/45-客户端并发与吞吐.md).

## 6. Operational endpoints

Admin port (`--admin-listen`) and metrics port (`--metrics-listen`):

| Endpoint | Purpose |
|---|---|
| `GET /version` | `{"service":"mq-broker","version":"2.19.164"}` |
| `GET /health` / `GET /ready` | liveness / readiness (`/ready` returns 200 only on the leader) |
| `GET /stats` | broker statistics, topic detail, consumer statistics |
| `GET /replica` | replication/ACK state |
| `GET /raft/state` | Raft apply phases, read/write counters, RPC/connection/index detail |
| `GET /metrics` | Prometheus metrics |
| `POST /checkpoint` / `POST /abort` / `/abort/clear` | checkpoint / fail-stop cleanup |
| `GET/POST /tx/...`, `POST /inbox/{group}/{msg_id}` | transaction intervention / idempotent Inbox |
| `POST /fence`, `GET/POST /controller/...` | fence and controller |
| `GET /index/query`, `/traces*` | index query (topic ignored without a key; capped at 1000) / traces |
| `POST /snapshot`, `/compact`, `GET /config` | snapshot, compaction, runtime config |

## 7. Testing and acceptance

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace                 # 471 passed

scripts/acceptance.sh                  # quick: gate + sdk4 + sdk5 + sdk_lazy + admin_smoke
scripts/acceptance.sh full             # + migrate_100k
scripts/acceptance.sh docker           # + docker_raft (three nodes + failover)
```

Benchmarks and tools:

```bash
scripts/bench-mqrust.sh  <port> send 1024 20000 4 --async   # needs BIN_DIR=target/release
scripts/bench-rocketmq.sh <port> send 1024 20000 4 --async  # same-batch comparison
cargo run --release -p mq-broker --bin bench-store -- --store-root /tmp/bs --messages 100000 --batch 64
cargo run --release -p mq-broker --bin migrate-4x -- --help
tools/java-matrix/run-matrix.sh     # official 4.9.8 Java client matrix (38 scenarios)
tools/java-matrix5/run-matrix.sh    # official 5.2.2 Java client matrix (7 scenarios, gRPC/TLS)
target/release/mq-loadgen --broker ADDR --topic T --connections 16 --pipeline 64 --count 200000
target/release/mq-loadgen --mode pull --broker ADDR --topic T --pull-batch 32 --pull-requests 2000
```

Cluster drills:

```text
scripts/raft-cluster-smoke.sh              three-node replication
scripts/raft-failover-smoke.sh             leader failover
scripts/raft-freeze-smoke.sh               leader freeze
scripts/raft-partition-smoke.sh / raft-netns-partition-smoke.sh   partition and recovery
scripts/raft-cluster-perf.sh               cluster sync/async TPS and p999
scripts/raft-cluster-longrun.sh            fixed-CPU ≥600 s run (failed/p99/p999/leader)
scripts/raft-cluster-failover-accuracy.sh  business accuracy when the leader is killed
scripts/raft-cluster-follower-catchup.sh   follower stop/restart catch-up
scripts/raft-cluster-business.sh           in-cluster delayed/transaction semantics
scripts/k8s-kind-anti-affinity.sh          kind required anti-affinity + leader failover
scripts/k8s-kind-pvc.sh                    kind PVC + broker-kill catch-up
```

## 8. Performance (release, measured here)

Single node (4 connections, WSL loopback, same-batch comparison):

| Metric | mq-rust | RocketMQ 4.9.8 | Notes |
|---|---|---|---|
| Async send (same-batch median) | **17,123 TPS** | 15,049 | R929; R943 re-run 14,145 vs 10,644 (+32.9%) |
| Sync send (same-batch median) | **8,065 TPS** | 5,056 | R907; p99 about 1/3 |
| Consume (20 s / batch 100) | **978 TPS** | 984 | client-paced |
| Lazy startup (1M messages) | **22 ms** | — | default replay about 36 s |
| p999 (default flush) | 5–17 ms | 7–13 ms | strongly affected by flush interval |
| Sync flush | 113 TPS (group-commit 215) | — | zero-loss scenario |

Cluster (3 brokers + namesrv, fixed CPUs, performance mode
`MQ_RAFT_FSYNC_INTERVAL_MS=10`, coalescing off):

| Scenario | Result |
|---|---|
| Java sync send | **419 TPS**, p50 7.4 ms, p99 57 ms, p999 223 ms (R995) |
| loadgen async | **2,416 TPS** (R995, after the connection pool) |
| Three ≥600 s runs | 95k/140k/135k messages, failed **0%**, p99 max **181 ms**, p999 237 ms–1.36 s, leader_changes **0**, median TPS 269–416 (R999) |
| Default durable mode | sync ~70 TPS / async 672 TPS, p50 ~50 ms, p99 ~164 ms, p999 ~273 ms |
| Diagnostic: `MQ_RAFT_FSYNC=0` | async 3,349 TPS (used only to locate the bottleneck, not a production setting) |

> Numbers come from single-host WSL/loopback and fixed-CPU short/long runs; host load
> changes absolute values, so only same-batch comparisons are meaningful.
> Occasional p999 spikes (up to ~1.4 s) track host writeback; leave capacity headroom.

## 9. Compatibility and known limitations

| Item | Status |
|---|---|
| 4.9.8 admin codes | all 92 inbound request codes handled; topology/direction exceptions in [docs/36](docs/36-最终验收审计.md) §6 |
| 5.x gRPC | Messaging 17 + Admin 16; official 4-client smoke passes; POP, LiteTopic, TimerWheel not implemented |
| 4.9.8 `index/` | chain semantics incompatible, not reused; key lookups use scan fallback |
| Lazy startup | 22 ms only on the lazy path; default replays everything; checkpoint is not faster than replay |
| Cluster default durability/throughput | default interval=0 durable mode about 70 sync TPS; high performance needs an explicit 10 ms flush window (host power loss can lose that window) |
| p999 | occasional cluster spikes ≤1.4 s (writeback jitter), no failures observed; long-run p99 meets the gate |
| Kubernetes | three-node kind + required anti-affinity + local-path PVC validated; adjust StorageClass and anti-affinity for production |
| Version | `2.19.164` (see [docs/286](docs/286-2.19.164-发布说明.md)) |

## 10. Repository layout

```text
crates/
  mq-common/        errors, config, message model
  mq-protocol/      Remoting frames, commands, codecs, gRPC proto
  mq-store/         CommitLog / ConsumeQueue / indexes
  mq-broker/        broker, storage orchestration, transactions/delay/forwarding, gRPC, admin
  mq-namesrv/       NameServer (register/heartbeat/dynamic routing)
  mq-tc/            TC Raft (TCP + WAL + snapshot)
  mq-raft/          Raft core (openraft integration, snapshots, disk, RPC)
  mq-txn/ mq-client/ mq-observability/
tests/compat/       Java SDK compatibility tests
tools/              mq-bench, java-matrix, sdk-smoke, netprobe
deploy/             Dockerfile / compose / native / k8s
scripts/            acceptance, benchmarks, migration, cluster drills, docs gate
docs/               design, comparison, acceptance and round records (docs/rounds/)
diagrams/           PlantUML / PNG
```

## 11. Documentation

| Document | Content |
|---|---|
| [00-project overview](docs/00-项目总览.md) / [06-technical architecture](docs/06-技术架构.md) | goals, boundaries, layering |
| [20-delivery index](docs/20-交付索引.md) | all deliverables |
| [32-1.0 checklist](docs/32-1.0-checklist.md) | gates, release decision, operational notes |
| [33-comparison review and plan](docs/33-对标复评与实施计划.md) | gap analysis, milestones, status |
| [36-final acceptance audit](docs/36-最终验收审计.md) | test baseline, SDK/cluster evidence, admin codes, limits |
| [39-performance comparison](docs/39-性能对标结果.md) / [42-overall metrics](docs/42-整体性能指标.md) | release baselines and details |
| [43-optimization conclusions](docs/43-优化结论表.md) | retained/reverted optimizations |
| [45-client concurrency](docs/45-客户端并发与吞吐.md) / [46-tuning checklist](docs/46-系统调优清单.md) | client and system tuning |
| [47-monoio evaluation](docs/47-monoio评估.md) / [48-doc consistency](docs/48-文档一致性核对.md) | runtime evaluation and consistency |
| [49-history index](docs/49-历史轮次索引.md) | round-by-round index |
| [50-4.9.8 differences](docs/50-4.9.8功能差异复核.md) | request-code coverage and gaps |
| [51-Java client matrix](docs/51-Java客户端功能矩阵.md) / [52-5.x client matrix](docs/52-5.x客户端功能矩阵.md) | official client matrices and fixes |
| [53-performance benchmarks](docs/53-性能基准与优化.md) / [54-bottleneck review](docs/54-性能瓶颈复核.md) | clean-environment baselines and A/B |
| [56-drift and code review](docs/56-性能漂移与代码审查.md) | measurement drift and review |
| [57-RocketMQ source comparison](docs/57-RocketMQ源码对比.md) | 4.9.8/5.x commands, consumption, heartbeat, validation |
| [60-core code guide](docs/60-核心代码导读.md) | module map, invariants and bilingual comment convention |
| [63-RocketMQ 5.5.1 gap and 2.x plan](docs/63-RocketMQ-5.5.1-差距与2.x规划.md) | 5.5.1 gap matrix and phased 2.x plan |
| [60-core code guide](docs/60-核心代码导读.md) | module map, invariants and bilingual comment convention |
| [17-operations handbook](docs/17-运维手册.md) | deployment, upgrade, troubleshooting |
| [61-1.0 delivery notes](docs/61-1.0-交付说明.md) / [62-release process](docs/62-发布与交付流程.md) | deliverables/verification, release gates/rollback |

## 12. History and boundaries

R1–R571 built the foundation (protocol/storage/transactions/HA/client); R571–R717
compared with 4.9.8/5.x and filled in the admin surface; R718–R880 covered storage
formats, migration, containers and performance; R881–R1002 delivered async
optimization, cluster replication/connection pooling, p999 tuning, business-accuracy
drills, kind/PVC validation and the 1.0 release. Round evidence: `docs/rounds/` and
[docs/49-history index](docs/49-历史轮次索引.md).

The project released 1.0.0 against the four gates in docs/32; the current version is **2.19.164** (5.5.1 surface in [docs/286](docs/286-2.19.164-发布说明.md)). Two operational
notes belong in the release notes: broker readiness uses TCP 10921 (`/ready` is a
leader-only probe), and the cluster performance mode requires
`MQ_RAFT_FSYNC_INTERVAL_MS=10` (the default durable mode is about 70 sync TPS).

## 13. License

Apache License 2.0, see `LICENSE` in the repository root.

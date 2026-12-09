# mq-loadgen

Low-overhead RocketMQ remoting load generator used to measure the broker
without the Java async producer becoming the bottleneck: persistent TCP
connections, several `SEND_MESSAGE_V2` requests in flight per connection.

```bash
cargo build --release -p mq-loadgen
target/release/mq-loadgen --broker 127.0.0.1:10911 --topic LoadGen \
    --count 200000 --connections 16 --pipeline 64 --size 1024 --queues 4
```

Output:

```text
LOADGEN connections=16 pipeline=64 count=200000 size=1024 ok=200000 failed=0 elapsed_ms=2020 tps=99255
```

Pull mode measures the fetch path without a Java consumer:

```bash
target/release/mq-loadgen --mode pull --broker 127.0.0.1:10911 --topic LoadGen \
    --group loadgen --queues 4 --pull-batch 32 --pull-requests 2000
# LOADGEN mode=pull ... messages=209989 ... msg_tps=490628 req_tps=15336
```

Queue ids are spread round-robin across `--queues` so commitlog shards are
exercised. Pair it with `scripts/perf-cpu.sh`-style `/proc` sampling to relate
throughput to broker CPU.

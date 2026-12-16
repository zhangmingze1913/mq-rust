# java-matrix5

Official **5.x `rocketmq-client-java`** feature matrix against mq-rust gRPC
(default 5.2.2; `MATRIX5_CLIENT_VERSION=5.0.5` selects the client version
declared by RocketMQ 5.5.1).

```bash
tools/java-matrix5/run-matrix.sh            # remoting port 39501, gRPC port 39504
```

The runner generates a throwaway TLS certificate (the 5.2.2 client always builds
a TLS gRPC channel), starts a fresh broker with `--grpc-listen`,
`MQ_GRPC_FIFO_GROUPS=matrix5-fifo-group`, pre-creates the LITE/DELAY/FIFO topics
with explicit `message.type` attributes (5.5.1 default is NORMAL), then runs the
scenarios:

```text
MATRIX <scenario> PASS|FAIL <detail> (<ms>)
MATRIX_SUMMARY passed=N failed=M        # exit 1 when any scenario fails
```

Scenarios (R952): producer send + SimpleConsumer ack, async send, PushConsumer,
tag filter, delivery timestamp (delay), invisible-duration redelivery, FIFO order,
lite simple consumer (Lite APIs exist only in newer 5.x clients; 5.0.5 reports skipped).

Add a scenario by appending a `run("name", () -> ...)` block in
`src/main/java/dev/mqrust/Matrix5.java`.

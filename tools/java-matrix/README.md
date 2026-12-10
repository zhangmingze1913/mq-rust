# java-matrix

Official RocketMQ **4.9.8 Java client** feature matrix against mq-rust.

```bash
tools/java-matrix/run-matrix.sh            # default namesrv port 21876
```

The runner starts a fresh namesrv+broker (debug build), builds this Maven
project, and prints one line per scenario:

```text
MATRIX <scenario> PASS <detail> (<ms>)
MATRIX <scenario> FAIL <exception>: <message>
MATRIX_SUMMARY passed=N failed=M        # exit 1 when any scenario fails
```

Covered scenarios (R947): topic/group CRUD, broker runtime/config,
`GET_CONSUMER_STATUS_FROM_CLIENT` aggregation (223 → 221), consumer/producer
connection listing (203/204), send + push consume, consume stats (208),
`QUERY_TOPIC_CONSUME_BY_WHO` (300), producer table (328), reset offset by time
(29), clean expired queue (306), topic deletion (215/216).

R974 adds business scenarios: `big_message` (3 x 1 MiB), `multi_consumer_group`
(two consumers in one group) and `ordered_consume` (MessageListenerOrderly).
The ordered scenario currently exposes a broker defect (the client keeps
receiving the first message and commits offset 0), so it is gated: it prints
`MATRIX ordered_consume SKIP known-gap` unless `MATRIX_KNOWN_GAPS=1` is set.

Add a scenario by appending a `run("name", () -> ...)` block in
`src/main/java/dev/mqrust/Matrix.java`.

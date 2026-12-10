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
R975 fixed the ordered scenario (its bodies were unparsable, so the client kept
redelivering the first message); R976 adds batch_consume, async_send,
send_oneway, pull_consumer, transaction_rollback, consume_retry_redelivery, consume_throttle and consumer_rebalance_after_quit. The matrix now runs 38 scenarios, all green.

Add a scenario by appending a `run("name", () -> ...)` block in
`src/main/java/dev/mqrust/Matrix.java`.

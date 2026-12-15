package dev.mqrust;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import org.apache.rocketmq.client.consumer.DefaultMQPullConsumer;
import org.apache.rocketmq.client.consumer.PullResult;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeOrderlyStatus;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerOrderly;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.LocalTransactionState;
import org.apache.rocketmq.client.producer.MessageQueueSelector;
import org.apache.rocketmq.client.producer.TransactionListener;
import org.apache.rocketmq.client.producer.TransactionMQProducer;
import org.apache.rocketmq.client.producer.TransactionSendResult;
import org.apache.rocketmq.client.utils.MessageUtil;
import org.apache.rocketmq.common.message.MessageExt;

import org.apache.rocketmq.common.TopicConfig;
import org.apache.rocketmq.remoting.protocol.admin.ConsumeStats;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.client.consumer.MessageSelector;
import org.apache.rocketmq.remoting.protocol.heartbeat.MessageModel;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.remoting.protocol.body.KVTable;
import org.apache.rocketmq.remoting.protocol.body.ProducerConnection;
import org.apache.rocketmq.remoting.protocol.body.TopicList;
import org.apache.rocketmq.remoting.protocol.subscription.SubscriptionGroupConfig;
import org.apache.rocketmq.tools.admin.DefaultMQAdminExt;

/**
 * Feature matrix against mq-rust using the official RocketMQ 5.5.1 Java client.
 *
 * Prints one line per scenario:
 *   MATRIX <name> PASS <detail>
 *   MATRIX <name> FAIL <exception/detail>
 * and a final MATRIX_SUMMARY passed=X failed=Y.
 */
public final class Matrix {
    private static String namesrv;
    private static String broker;
    private static final List<String> failures = new ArrayList<>();
    private static int total;

    public static void main(String[] args) throws Exception {
        namesrv = args[0];
        broker = args[1];

        DefaultMQAdminExt admin = new DefaultMQAdminExt();
        admin.setNamesrvAddr(namesrv);
        admin.start();
        try {
            run("topic_create_and_examine", () -> {
                TopicConfig cfg = new TopicConfig("MatrixTopic", 4, 4, 6);
                admin.createAndUpdateTopicConfig(broker, cfg);
                TopicConfig got = admin.examineTopicConfig(broker, "MatrixTopic");
                if (got == null || got.getReadQueueNums() != 4) {
                    throw new IllegalStateException("topic config=" + got);
                }
                // Topic create triggers an immediate namesrv registration on the
                // broker; give the background task a moment to publish it.
                Thread.sleep(500);
                return "queues=" + got.getReadQueueNums();
            });

            run("group_create_and_examine", () -> {
                SubscriptionGroupConfig cfg = new SubscriptionGroupConfig();
                cfg.setGroupName("matrix-group");
                admin.createAndUpdateSubscriptionGroupConfig(broker, cfg);
                SubscriptionGroupConfig got = admin.examineSubscriptionGroupConfig(broker, "matrix-group");
                if (got == null || !"matrix-group".equals(got.getGroupName())) {
                    throw new IllegalStateException("group config=" + got);
                }
                return "group=" + got.getGroupName();
            });

            run("broker_runtime_stats", () -> {
                KVTable table = admin.fetchBrokerRuntimeStats(broker);
                if (table == null || table.getTable().isEmpty()) {
                    throw new IllegalStateException("empty runtime stats");
                }
                return "keys=" + table.getTable().size();
            });

            run("broker_config", () -> {
                Properties props = admin.getBrokerConfig(broker);
                String name = props == null ? null : props.getProperty("brokerName");
                if (name == null || name.isEmpty()) {
                    throw new IllegalStateException("brokerName missing");
                }
                return "brokerName=" + name;
            });

            run("topic_list_contains", () -> {
                TopicList list = admin.fetchAllTopicList();
                if (!list.getTopicList().contains("MatrixTopic")) {
                    throw new IllegalStateException("MatrixTopic not in " + list.getTopicList());
                }
                return "topics=" + list.getTopicList().size();
            });

            run("topic_stats_202", () -> {
                var stats = admin.examineTopicStats("MatrixTopic");
                if (stats == null) {
                    throw new IllegalStateException("null topic stats");
                }
                return "queues=" + stats.getOffsetTable().size();
            });

            // 223 -> broker fans out 221 to the consumer(s); needs a live consumer.
            run("consumer_status_223_221", () -> {
                DefaultMQPushConsumer consumer = new DefaultMQPushConsumer("matrix-status-group");
                consumer.setNamesrvAddr(namesrv);
                consumer.subscribe("MatrixTopic", "*");
                consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> ConsumeConcurrentlyStatus.CONSUME_SUCCESS);
                consumer.start();
                try {
                    Thread.sleep(2500);
                    var status = admin.getConsumeStatus("MatrixTopic", "matrix-status-group", "");
                    if (status == null) {
                        throw new IllegalStateException("null consume status");
                    }
                    return "clients=" + status.size() + " tables=" + status;
                } finally {
                    consumer.shutdown();
                }
            });

            run("consumer_connection_203", () -> {
                DefaultMQPushConsumer consumer = new DefaultMQPushConsumer("matrix-conn-group");
                consumer.setNamesrvAddr(namesrv);
                consumer.subscribe("MatrixTopic", "*");
                consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> ConsumeConcurrentlyStatus.CONSUME_SUCCESS);
                consumer.start();
                try {
                    Thread.sleep(2000);
                    var conn = admin.examineConsumerConnectionInfo("matrix-conn-group");
                    if (conn == null || conn.getConnectionSet().isEmpty()) {
                        throw new IllegalStateException("empty consumer connection");
                    }
                    return "connections=" + conn.getConnectionSet().size();
                } finally {
                    consumer.shutdown();
                }
            });

            run("producer_connection_204", () -> {
                DefaultMQProducer producer = new DefaultMQProducer("matrix-producer-group");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                try {
                    producer.send(new Message("MatrixTopic", "producer-conn".getBytes()));
                    Thread.sleep(5000);
                    ProducerConnection conn = admin.examineProducerConnectionInfo("matrix-producer-group", "MatrixTopic");
                    if (conn == null) {
                        throw new IllegalStateException("null producer connection");
                    }
                    return "connections=" + (conn.getConnectionSet() == null ? "null" : conn.getConnectionSet().size());
                } finally {
                    producer.shutdown();
                }
            });

            run("send_and_consume", () -> {
                DefaultMQPushConsumer consumer = new DefaultMQPushConsumer("matrix-consume-group");
                consumer.setNamesrvAddr(namesrv);
                consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                consumer.subscribe("MatrixTopic", "*");
                final int[] seen = {0};
                consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    seen[0] += msgs.size();
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                });
                consumer.start();
                DefaultMQProducer producer = new DefaultMQProducer("matrix-send-group");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                try {
                    // Let the first rebalance finish so this scenario measures
                    // delivery rather than assignment ownership.
                    Thread.sleep(1000);
                    for (int i = 0; i < 10; i++) {
                        SendResult result = producer.send(new Message("MatrixTopic", ("m-" + i).getBytes()));
                        if (result.getSendStatus() == null) {
                            throw new IllegalStateException("no send status for " + i);
                        }
                    }
                    long deadline = System.currentTimeMillis() + 20000;
                    while (seen[0] < 10 && System.currentTimeMillis() < deadline) {
                        Thread.sleep(200);
                    }
                } finally {
                    producer.shutdown();
                    consumer.shutdown();
                }
                if (seen[0] < 10) {
                    throw new IllegalStateException("consumed=" + seen[0]);
                }
                return "consumed=" + seen[0];
            });

            run("consume_stats_208", () -> {
                ConsumeStats stats = admin.examineConsumeStats("matrix-consume-group", "MatrixTopic");
                if (stats == null) {
                    throw new IllegalStateException("null consume stats");
                }
                return "offsetTable=" + stats.getOffsetTable().size();
            });

            run("query_topic_consume_by_who_300", () -> {
                var groups = admin.queryTopicConsumeByWho("MatrixTopic");
                if (groups == null) {
                    throw new IllegalStateException("null groups");
                }
                return "groups=" + groups.getGroupList().size();
            });

            run("all_producer_info_328", () -> {
                var info = admin.getAllProducerInfo(broker);
                if (info == null) {
                    throw new IllegalStateException("null producer info");
                }
                return "groups=" + (info.getData() == null ? 0 : info.getData().size());
            });

            run("reset_offset_by_time_29", () -> {
                long ts = System.currentTimeMillis() - 3600_000L;
                Map<MessageQueue, Long> offsets = admin.resetOffsetByTimestamp("MatrixTopic", "matrix-consume-group", ts, true);
                if (offsets == null) {
                    throw new IllegalStateException("null offsets");
                }
                return "queues=" + offsets.size();
            });

            run("clean_expired_queue_306", () -> {
                boolean ok = admin.cleanExpiredConsumerQueue(broker);
                return "clean=" + ok;
            });

            run("send_batch", () -> {
                DefaultMQProducer producer = new DefaultMQProducer("matrix-batch-group");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                try {
                    List<Message> batch = new ArrayList<>();
                    for (int i = 0; i < 3; i++) {
                        batch.add(new Message("MatrixBatchTopic", ("batch-" + i).getBytes()));
                    }
                    SendResult result = producer.send(batch);
                    if (result.getSendStatus() == null) {
                        throw new IllegalStateException("batch send status missing");
                    }
                    return "status=" + result.getSendStatus();
                } finally {
                    producer.shutdown();
                }
            });

            run("delay_message", () -> {
                DefaultMQProducer producer = new DefaultMQProducer("matrix-delay-group");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                try {
                    Message msg = new Message("MatrixDelayTopic", "delay-body".getBytes());
                    msg.setDelayTimeLevel(1);
                    producer.send(msg);
                } finally {
                    producer.shutdown();
                }
                DefaultMQPushConsumer consumer = new DefaultMQPushConsumer("matrix-delay-consume");
                consumer.setNamesrvAddr(namesrv);
                consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                consumer.subscribe("MatrixDelayTopic", "*");
                final int[] seen = {0};
                consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    seen[0] += msgs.size();
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                });
                long started = System.currentTimeMillis();
                consumer.start();
                try {
                    long deadline = System.currentTimeMillis() + 8000;
                    while (seen[0] == 0 && System.currentTimeMillis() < deadline) {
                        Thread.sleep(100);
                    }
                } finally {
                    consumer.shutdown();
                }
                if (seen[0] == 0) {
                    throw new IllegalStateException("delayed message not delivered");
                }
                return "received_after_ms=" + (System.currentTimeMillis() - started);
            });

            run("tag_filter", () -> {
                DefaultMQProducer producer = new DefaultMQProducer("matrix-tag-group");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                try {
                    Message a = new Message("MatrixTagTopic", "tagA", "a".getBytes());
                    Message b = new Message("MatrixTagTopic", "tagB", "b".getBytes());
                    producer.send(a);
                    producer.send(b);
                } finally {
                    producer.shutdown();
                }
                DefaultMQPushConsumer consumer = new DefaultMQPushConsumer("matrix-tag-consume");
                consumer.setNamesrvAddr(namesrv);
                consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                consumer.subscribe("MatrixTagTopic", "tagA");
                final List<String> tags = new ArrayList<>();
                consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    for (var msg : msgs) {
                        tags.add(msg.getTags());
                    }
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                });
                consumer.start();
                try {
                    long deadline = System.currentTimeMillis() + 8000;
                    while (tags.isEmpty() && System.currentTimeMillis() < deadline) {
                        Thread.sleep(100);
                    }
                } finally {
                    consumer.shutdown();
                }
                if (!tags.contains("tagA") || tags.contains("tagB")) {
                    throw new IllegalStateException("tags=" + tags);
                }
                return "tags=" + tags;
            });

            run("order_message", () -> {
                DefaultMQProducer producer = new DefaultMQProducer("matrix-order-group");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                try {
                    MessageQueueSelector selector = (queues, msg, arg) -> queues.get(0);
                    Integer first = null;
                    for (int i = 0; i < 3; i++) {
                        Message msg = new Message("MatrixOrderTopic", ("order-" + i).getBytes());
                        SendResult result = producer.send(msg, selector, i);
                        if (first == null) {
                            first = result.getMessageQueue().getQueueId();
                        } else if (first != result.getMessageQueue().getQueueId()) {
                            throw new IllegalStateException("queue changed: " + result.getMessageQueue());
                        }
                    }
                    return "queueId=" + first;
                } finally {
                    producer.shutdown();
                }
            });

            run("transaction_message", () -> {
                TransactionMQProducer producer = new TransactionMQProducer("matrix-tx-group");
                producer.setNamesrvAddr(namesrv);
                producer.setTransactionListener(new TransactionListener() {
                    @Override
                    public LocalTransactionState executeLocalTransaction(Message msg, Object arg) {
                        return LocalTransactionState.COMMIT_MESSAGE;
                    }

                    @Override
                    public LocalTransactionState checkLocalTransaction(MessageExt msg) {
                        return LocalTransactionState.COMMIT_MESSAGE;
                    }
                });
                producer.start();
                try {
                    TransactionSendResult result = producer.sendMessageInTransaction(
                            new Message("MatrixTxTopic", "tx-body".getBytes()), null);
                    if (result.getLocalTransactionState() != LocalTransactionState.COMMIT_MESSAGE) {
                        throw new IllegalStateException("tx state=" + result.getLocalTransactionState());
                    }
                    return "state=" + result.getLocalTransactionState();
                } finally {
                    producer.shutdown();
                }
            });

            run("sql92_filter", () -> {
                DefaultMQProducer producer = new DefaultMQProducer("matrix-sql92-group");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                try {
                    for (int i = 0; i < 2; i++) {
                        Message msg = new Message("MatrixSql92Topic", ("sql92-" + i).getBytes());
                        msg.putUserProperty("region", i == 0 ? "east" : "west");
                        producer.send(msg);
                    }
                } finally {
                    producer.shutdown();
                }
                DefaultMQPushConsumer consumer = new DefaultMQPushConsumer("matrix-sql92-consume");
                consumer.setNamesrvAddr(namesrv);
                consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                consumer.subscribe("MatrixSql92Topic", MessageSelector.bySql("region = 'east'"));
                final List<String> bodies = new ArrayList<>();
                consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    for (var msg : msgs) {
                        bodies.add(msg.getUserProperty("region"));
                    }
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                });
                consumer.start();
                try {
                    long deadline = System.currentTimeMillis() + 10000;
                    while (bodies.isEmpty() && System.currentTimeMillis() < deadline) {
                        Thread.sleep(100);
                    }
                    Thread.sleep(800);
                } finally {
                    consumer.shutdown();
                }
                if (!bodies.contains("east") || bodies.contains("west")) {
                    throw new IllegalStateException("regions=" + bodies);
                }
                return "regions=" + bodies;
            });

            run("broadcast_consume", () -> {
                admin.createAndUpdateTopicConfig(broker, new TopicConfig("MatrixBroadcastTopic", 4, 4, 6));
                final int[] seenA = {0};
                final int[] seenB = {0};
                DefaultMQPushConsumer a = new DefaultMQPushConsumer("matrix-broadcast-group");
                a.setNamesrvAddr(namesrv);
                a.setMessageModel(MessageModel.BROADCASTING);
                a.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                a.setInstanceName("broadcast-a");
                a.subscribe("MatrixBroadcastTopic", "*");
                a.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    seenA[0] += msgs.size();
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                });
                a.start();
                DefaultMQPushConsumer b = new DefaultMQPushConsumer("matrix-broadcast-group");
                b.setNamesrvAddr(namesrv);
                b.setMessageModel(MessageModel.BROADCASTING);
                b.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                b.setInstanceName("broadcast-b");
                b.subscribe("MatrixBroadcastTopic", "*");
                b.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    seenB[0] += msgs.size();
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                });
                b.start();
                DefaultMQProducer producer = new DefaultMQProducer("matrix-broadcast-producer");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                try {
                    // Both broadcast clients must be online before sending: a
                    // broadcast consumer starts at its own local offset, so a
                    // message sent before it subscribes is never seen by it.
                    long onlineDeadline = System.currentTimeMillis() + 15000;
                    while (System.currentTimeMillis() < onlineDeadline) {
                        try {
                            if (admin.examineConsumerConnectionInfo("matrix-broadcast-group")
                                    .getConnectionSet().size() >= 2) {
                                break;
                            }
                        } catch (Exception ignored) {
                            // consumer group not registered yet
                        }
                        Thread.sleep(100);
                    }
                    Thread.sleep(500);
                    for (int i = 0; i < 3; i++) {
                        producer.send(new Message("MatrixBroadcastTopic", ("broadcast-" + i).getBytes()));
                    }
                    long deadline = System.currentTimeMillis() + 20000;
                    while ((seenA[0] < 3 || seenB[0] < 3) && System.currentTimeMillis() < deadline) {
                        Thread.sleep(100);
                    }
                } finally {
                    producer.shutdown();
                    a.shutdown();
                    b.shutdown();
                }
                if (seenA[0] < 3 || seenB[0] < 3 || seenA[0] != seenB[0]) {
                    throw new IllegalStateException("a=" + seenA[0] + " b=" + seenB[0]);
                }
                return "a=" + seenA[0] + " b=" + seenB[0];
            });

            run("dlq_after_max_reconsume", () -> {
                DefaultMQPushConsumer consumer = new DefaultMQPushConsumer("matrix-dlq-group");
                consumer.setNamesrvAddr(namesrv);
                consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                consumer.setMaxReconsumeTimes(0);
                consumer.subscribe("MatrixDlqTopic", "*");
                consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> ConsumeConcurrentlyStatus.RECONSUME_LATER);
                consumer.start();
                DefaultMQProducer producer = new DefaultMQProducer("matrix-dlq-producer");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                try {
                    Thread.sleep(1000);
                    producer.send(new Message("MatrixDlqTopic", "dlq-body".getBytes()));
                    Thread.sleep(8000);
                } finally {
                    producer.shutdown();
                    consumer.shutdown();
                }
                DefaultMQPushConsumer dlq = new DefaultMQPushConsumer("matrix-dlq-reader");
                dlq.setNamesrvAddr(namesrv);
                dlq.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                dlq.subscribe("%DLQ%matrix-dlq-group", "*");
                final int[] dead = {0};
                dlq.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    dead[0] += msgs.size();
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                });
                dlq.start();
                try {
                    long deadline = System.currentTimeMillis() + 15000;
                    while (dead[0] == 0 && System.currentTimeMillis() < deadline) {
                        Thread.sleep(200);
                    }
                } finally {
                    dlq.shutdown();
                }
                if (dead[0] == 0) {
                    throw new IllegalStateException("no message in %DLQ%matrix-dlq-group");
                }
                return "dead=" + dead[0];
            });

            run("offset_resume", () -> {
                DefaultMQPushConsumer first = new DefaultMQPushConsumer("matrix-offset-group");
                first.setNamesrvAddr(namesrv);
                first.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                first.subscribe("MatrixOffsetTopic", "*");
                final int[] firstSeen = {0};
                first.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    firstSeen[0] += msgs.size();
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                });
                first.start();
                DefaultMQProducer producer = new DefaultMQProducer("matrix-offset-producer");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                try {
                    Thread.sleep(1000);
                    for (int i = 0; i < 3; i++) {
                        producer.send(new Message("MatrixOffsetTopic", ("offset-" + i).getBytes()));
                    }
                    long deadline = System.currentTimeMillis() + 15000;
                    while (firstSeen[0] < 3 && System.currentTimeMillis() < deadline) {
                        Thread.sleep(100);
                    }
                } finally {
                    producer.shutdown();
                    first.shutdown();
                }
                if (firstSeen[0] < 3) {
                    throw new IllegalStateException("first consumed=" + firstSeen[0]);
                }
                // The second consumer must resume from the committed offset, so it
                // should not see the three old messages again.
                DefaultMQPushConsumer second = new DefaultMQPushConsumer("matrix-offset-group");
                second.setNamesrvAddr(namesrv);
                second.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                second.subscribe("MatrixOffsetTopic", "*");
                final int[] secondSeen = {0};
                second.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    secondSeen[0] += msgs.size();
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                });
                second.start();
                try {
                    Thread.sleep(3000);
                } finally {
                    second.shutdown();
                }
                if (secondSeen[0] != 0) {
                    throw new IllegalStateException("re-consumed=" + secondSeen[0]);
                }
                return "resumed_without_replay";
            });

            run("request_reply", () -> {
                DefaultMQPushConsumer responder = new DefaultMQPushConsumer("matrix-reply-consumer");
                responder.setNamesrvAddr(namesrv);
                responder.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                responder.subscribe("MatrixReqTopic", "*");
                DefaultMQProducer replyProducer = new DefaultMQProducer("matrix-reply-producer");
                replyProducer.setNamesrvAddr(namesrv);
                replyProducer.start();
                responder.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    try {
                        for (var msg : msgs) {
                            Message reply = MessageUtil.createReplyMessage(msg, "pong".getBytes());
                            replyProducer.send(reply);
                        }
                        return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                    } catch (Exception error) {
                        error.printStackTrace();
                        return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                    }
                });
                responder.start();
                DefaultMQProducer requester = new DefaultMQProducer("matrix-req-producer");
                requester.setNamesrvAddr(namesrv);
                requester.start();
                try {
                    Thread.sleep(1000);
                    Message request = new Message("MatrixReqTopic", "ping".getBytes());
                    Message reply = requester.request(request, 8000);
                    String body = new String(reply.getBody());
                    if (!"pong".equals(body)) {
                        throw new IllegalStateException("reply body=" + body);
                    }
                    return "reply=" + body;
                } finally {
                    requester.shutdown();
                    responder.shutdown();
                    replyProducer.shutdown();
                }
            });

            run("big_message", () -> {
                byte[] payload = new byte[1024 * 1024];
                java.util.Arrays.fill(payload, (byte) 7);
                java.util.concurrent.atomic.AtomicInteger received = new java.util.concurrent.atomic.AtomicInteger();
                java.util.concurrent.atomic.AtomicInteger sizes = new java.util.concurrent.atomic.AtomicInteger();
                DefaultMQPushConsumer consumer = new DefaultMQPushConsumer("matrix-big-group");
                consumer.setNamesrvAddr(namesrv);
                consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                consumer.subscribe("MatrixBigTopic", "*");
                consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    for (MessageExt msg : msgs) {
                        sizes.addAndGet(msg.getBody().length);
                        received.incrementAndGet();
                    }
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                });
                consumer.start();
                DefaultMQProducer producer = new DefaultMQProducer("matrix-big-producer");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                try {
                    Thread.sleep(1000);
                    for (int i = 0; i < 3; i++) {
                        producer.send(new Message("MatrixBigTopic", payload));
                    }
                    long deadline = System.currentTimeMillis() + 20000;
                    while (received.get() < 3 && System.currentTimeMillis() < deadline) {
                        Thread.sleep(100);
                    }
                } finally {
                    producer.shutdown();
                    consumer.shutdown();
                }
                if (received.get() < 3 || sizes.get() < 3 * payload.length) {
                    throw new IllegalStateException("received=" + received.get() + " bytes=" + sizes.get());
                }
                return "received=" + received.get() + " bytes=" + sizes.get();
            });

            run("ordered_consume", () -> {
                final java.util.List<Integer> order = new java.util.concurrent.CopyOnWriteArrayList<>();
                DefaultMQProducer producer = new DefaultMQProducer("matrix-order-producer");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                for (int i = 0; i < 20; i++) {
                    Message message = new Message("MatrixOrderlyTopic", String.valueOf(i).getBytes());
                    producer.send(message, (mqs, msg, arg) -> mqs.get(0), i);
                }
                producer.shutdown();
                DefaultMQPushConsumer consumer = new DefaultMQPushConsumer("matrix-orderly-group");
                consumer.setNamesrvAddr(namesrv);
                consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                consumer.subscribe("MatrixOrderlyTopic", "*");
                consumer.registerMessageListener((MessageListenerOrderly) (msgs, ctx) -> {
                    for (MessageExt msg : msgs) {
                        order.add(Integer.parseInt(new String(msg.getBody())));
                    }
                    return ConsumeOrderlyStatus.SUCCESS;
                });
                consumer.start();
                try {
                    // Orderly consumers only start pulling a queue after the
                    // periodic lock pass, so allow more than one lock interval.
                    long deadline = System.currentTimeMillis() + 120000;
                    while (order.size() < 20 && System.currentTimeMillis() < deadline) {
                        Thread.sleep(100);
                    }
                } finally {
                    consumer.shutdown();
                }
                if (order.size() < 20) {
                    throw new IllegalStateException("order=" + order);
                }
                for (int i = 0; i < 20; i++) {
                    if (order.get(i) != i) {
                        throw new IllegalStateException("out of order: " + order);
                    }
                }
                return "ordered=" + order.size();
            });

            run("multi_consumer_group", () -> {
                final java.util.concurrent.atomic.AtomicInteger total = new java.util.concurrent.atomic.AtomicInteger();
                DefaultMQPushConsumer a = new DefaultMQPushConsumer("matrix-multi-group");
                a.setNamesrvAddr(namesrv);
                a.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                a.subscribe("MatrixMultiTopic", "*");
                a.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    total.addAndGet(msgs.size());
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                });
                a.start();
                DefaultMQPushConsumer b = new DefaultMQPushConsumer("matrix-multi-group");
                b.setNamesrvAddr(namesrv);
                b.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                b.subscribe("MatrixMultiTopic", "*");
                b.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    total.addAndGet(msgs.size());
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                });
                b.start();
                DefaultMQProducer producer = new DefaultMQProducer("matrix-multi-producer");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                try {
                    Thread.sleep(1000);
                    for (int i = 0; i < 20; i++) {
                        producer.send(new Message("MatrixMultiTopic", ("m" + i).getBytes()));
                    }
                    long deadline = System.currentTimeMillis() + 60000;
                    while (total.get() < 20 && System.currentTimeMillis() < deadline) {
                        Thread.sleep(100);
                    }
                } finally {
                    producer.shutdown();
                    a.shutdown();
                    b.shutdown();
                }
                if (total.get() < 20) {
                    throw new IllegalStateException("total=" + total.get());
                }
                return "consumed=" + total.get();
            });

            run("batch_consume", () -> {
                final java.util.concurrent.atomic.AtomicInteger batches = new java.util.concurrent.atomic.AtomicInteger();
                final java.util.concurrent.atomic.AtomicInteger total = new java.util.concurrent.atomic.AtomicInteger();
                DefaultMQPushConsumer consumer = new DefaultMQPushConsumer("matrix-batch-group");
                consumer.setNamesrvAddr(namesrv);
                consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                consumer.setConsumeMessageBatchMaxSize(10);
                consumer.subscribe("MatrixBatchTopic", "*");
                consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    batches.incrementAndGet();
                    total.addAndGet(msgs.size());
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                });
                DefaultMQProducer producer = new DefaultMQProducer("matrix-batch-producer");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                consumer.start();
                try {
                    for (int i = 0; i < 20; i++) {
                        producer.send(new Message("MatrixBatchTopic", ("b" + i).getBytes()));
                    }
                    long deadline = System.currentTimeMillis() + 30000;
                    while (total.get() < 20 && System.currentTimeMillis() < deadline) {
                        Thread.sleep(100);
                    }
                } finally {
                    producer.shutdown();
                    consumer.shutdown();
                }
                if (total.get() < 20) {
                    throw new IllegalStateException("total=" + total.get());
                }
                if (batches.get() >= total.get() && total.get() > 1) {
                    throw new IllegalStateException("no batching: batches=" + batches.get());
                }
                return "messages=" + total.get() + " batches=" + batches.get();
            });

            run("async_send", () -> {
                final java.util.concurrent.CountDownLatch done = new java.util.concurrent.CountDownLatch(20);
                final java.util.concurrent.atomic.AtomicInteger ok = new java.util.concurrent.atomic.AtomicInteger();
                final java.util.concurrent.atomic.AtomicReference<String> error = new java.util.concurrent.atomic.AtomicReference<>();
                DefaultMQProducer producer = new DefaultMQProducer("matrix-async-producer");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                try {
                    for (int i = 0; i < 20; i++) {
                        producer.send(new Message("MatrixAsyncTopic", ("a" + i).getBytes()), new SendCallback() {
                            @Override
                            public void onSuccess(SendResult result) {
                                ok.incrementAndGet();
                                done.countDown();
                            }

                            @Override
                            public void onException(Throwable e) {
                                error.set(String.valueOf(e));
                                done.countDown();
                            }
                        });
                    }
                    if (!done.await(30, java.util.concurrent.TimeUnit.SECONDS)) {
                        throw new IllegalStateException("async sends timed out ok=" + ok.get());
                    }
                } finally {
                    producer.shutdown();
                }
                if (ok.get() != 20) {
                    throw new IllegalStateException("ok=" + ok.get() + " error=" + error.get());
                }
                return "async_ok=" + ok.get();
            });

            run("send_oneway", () -> {
                final java.util.concurrent.atomic.AtomicInteger received = new java.util.concurrent.atomic.AtomicInteger();
                DefaultMQPushConsumer consumer = new DefaultMQPushConsumer("matrix-oneway-group");
                consumer.setNamesrvAddr(namesrv);
                consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                consumer.subscribe("MatrixOnewayTopic", "*");
                consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    received.addAndGet(msgs.size());
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                });
                consumer.start();
                DefaultMQProducer producer = new DefaultMQProducer("matrix-oneway-producer");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                try {
                    for (int i = 0; i < 10; i++) {
                        producer.sendOneway(new Message("MatrixOnewayTopic", ("w" + i).getBytes()));
                    }
                    long deadline = System.currentTimeMillis() + 30000;
                    while (received.get() < 10 && System.currentTimeMillis() < deadline) {
                        Thread.sleep(100);
                    }
                } finally {
                    producer.shutdown();
                    consumer.shutdown();
                }
                if (received.get() < 10) {
                    throw new IllegalStateException("received=" + received.get());
                }
                return "received=" + received.get();
            });

            run("pull_consumer", () -> {
                DefaultMQProducer producer = new DefaultMQProducer("matrix-pull-producer");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                try {
                    for (int i = 0; i < 10; i++) {
                        Message message = new Message("MatrixPullTopic", ("p" + i).getBytes());
                        producer.send(message, (mqs, msg, arg) -> mqs.get(0), i);
                    }
                } finally {
                    producer.shutdown();
                }
                DefaultMQPullConsumer consumer = new DefaultMQPullConsumer("matrix-pull-group");
                consumer.setNamesrvAddr(namesrv);
                consumer.setConsumerPullTimeoutMillis(30000);
                consumer.start();
                int received = 0;
                try {
                    java.util.Set<MessageQueue> queues = consumer.fetchSubscribeMessageQueues("MatrixPullTopic");
                    long deadline = System.currentTimeMillis() + 30000;
                    for (MessageQueue queue : queues) {
                        // All 10 messages are pinned to queue 0; pulling the empty
                        // queues would just long-poll until the suspend timeout.
                        if (queue.getQueueId() != 0) {
                            continue;
                        }
                        long offset = 0;
                        while (System.currentTimeMillis() < deadline) {
                            PullResult result = consumer.pull(queue, "*", offset, 32);
                            java.util.List<MessageExt> found = result.getMsgFoundList();
                            if (found != null) {
                                received += found.size();
                            }
                            if (result.getPullStatus() != org.apache.rocketmq.client.consumer.PullStatus.FOUND) {
                                break;
                            }
                            offset = result.getNextBeginOffset();
                            if (received >= 10) {
                                break;
                            }
                        }
                    }
                } finally {
                    consumer.shutdown();
                }
                if (received < 10) {
                    throw new IllegalStateException("pulled=" + received);
                }
                return "pulled=" + received;
            });

            run("transaction_rollback", () -> {
                TransactionMQProducer producer = new TransactionMQProducer("matrix-tx-rollback-group");
                producer.setNamesrvAddr(namesrv);
                producer.setTransactionListener(new TransactionListener() {
                    @Override
                    public LocalTransactionState executeLocalTransaction(Message msg, Object arg) {
                        return LocalTransactionState.ROLLBACK_MESSAGE;
                    }

                    @Override
                    public LocalTransactionState checkLocalTransaction(MessageExt msg) {
                        return LocalTransactionState.ROLLBACK_MESSAGE;
                    }
                });
                producer.start();
                try {
                    TransactionSendResult result = producer.sendMessageInTransaction(
                            new Message("MatrixTxRollbackTopic", "rollback-body".getBytes()), null);
                    if (result.getLocalTransactionState() != LocalTransactionState.ROLLBACK_MESSAGE) {
                        throw new IllegalStateException("tx state=" + result.getLocalTransactionState());
                    }
                } finally {
                    producer.shutdown();
                }
                final java.util.concurrent.atomic.AtomicInteger received = new java.util.concurrent.atomic.AtomicInteger();
                DefaultMQPushConsumer consumer = new DefaultMQPushConsumer("matrix-tx-rollback-consumer");
                consumer.setNamesrvAddr(namesrv);
                consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                consumer.subscribe("MatrixTxRollbackTopic", "*");
                consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    received.addAndGet(msgs.size());
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                });
                consumer.start();
                try {
                    Thread.sleep(5000);
                } finally {
                    consumer.shutdown();
                }
                if (received.get() != 0) {
                    throw new IllegalStateException("rolled back message delivered: " + received.get());
                }
                return "received=0";
            });

            run("consume_retry_redelivery", () -> {
                final java.util.concurrent.atomic.AtomicInteger delivered = new java.util.concurrent.atomic.AtomicInteger();
                final java.util.concurrent.atomic.AtomicInteger retried = new java.util.concurrent.atomic.AtomicInteger();
                final java.util.concurrent.ConcurrentHashMap<String, java.util.concurrent.atomic.AtomicInteger> attempts =
                        new java.util.concurrent.ConcurrentHashMap<>();
                DefaultMQPushConsumer consumer = new DefaultMQPushConsumer("matrix-retry-group");
                consumer.setNamesrvAddr(namesrv);
                consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                consumer.subscribe("MatrixRetryTopic", "*");
                consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    for (MessageExt msg : msgs) {
                        delivered.incrementAndGet();
                        java.util.concurrent.atomic.AtomicInteger count = attempts.computeIfAbsent(
                                new String(msg.getBody()), key -> new java.util.concurrent.atomic.AtomicInteger());
                        if (count.incrementAndGet() == 1) {
                            retried.incrementAndGet();
                            return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                        }
                    }
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                });
                DefaultMQProducer producer = new DefaultMQProducer("matrix-retry-producer");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                consumer.start();
                try {
                    for (int i = 0; i < 3; i++) {
                        producer.send(new Message("MatrixRetryTopic", ("retry-" + i).getBytes()));
                    }
                    long deadline = System.currentTimeMillis() + 120000;
                    while (delivered.get() < 6 && System.currentTimeMillis() < deadline) {
                        Thread.sleep(200);
                    }
                } finally {
                    producer.shutdown();
                    consumer.shutdown();
                }
                if (delivered.get() < 6 || retried.get() < 3) {
                    throw new IllegalStateException(
                            "keys=" + attempts.size() + " retried=" + retried.get() + " delivered=" + delivered.get());
                }
                return "redelivered=" + retried.get() + " delivered=" + delivered.get();
            });

            run("consume_throttle", () -> {
                final java.util.concurrent.atomic.AtomicInteger received = new java.util.concurrent.atomic.AtomicInteger();
                DefaultMQPushConsumer consumer = new DefaultMQPushConsumer("matrix-throttle-group");
                consumer.setNamesrvAddr(namesrv);
                consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                consumer.setPullThresholdForQueue(1);
                consumer.setPullBatchSize(2);
                consumer.setConsumeMessageBatchMaxSize(2);
                consumer.subscribe("MatrixThrottleTopic", "*");
                consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    received.addAndGet(msgs.size());
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                });
                DefaultMQProducer producer = new DefaultMQProducer("matrix-throttle-producer");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                consumer.start();
                try {
                    for (int i = 0; i < 30; i++) {
                        producer.send(new Message("MatrixThrottleTopic", ("t" + i).getBytes()));
                    }
                    long deadline = System.currentTimeMillis() + 90000;
                    while (received.get() < 30 && System.currentTimeMillis() < deadline) {
                        Thread.sleep(100);
                    }
                } finally {
                    producer.shutdown();
                    consumer.shutdown();
                }
                if (received.get() < 30) {
                    throw new IllegalStateException("received=" + received.get());
                }
                return "received=" + received.get();
            });

            run("consumer_rebalance_after_quit", () -> {
                final java.util.concurrent.atomic.AtomicInteger total = new java.util.concurrent.atomic.AtomicInteger();
                DefaultMQPushConsumer a = new DefaultMQPushConsumer("matrix-rebalance-group");
                a.setNamesrvAddr(namesrv);
                a.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                a.subscribe("MatrixRebalanceTopic", "*");
                a.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    total.addAndGet(msgs.size());
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                });
                a.start();
                DefaultMQPushConsumer b = new DefaultMQPushConsumer("matrix-rebalance-group");
                b.setNamesrvAddr(namesrv);
                b.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                b.subscribe("MatrixRebalanceTopic", "*");
                b.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                    total.addAndGet(msgs.size());
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                });
                b.start();
                DefaultMQProducer producer = new DefaultMQProducer("matrix-rebalance-producer");
                producer.setNamesrvAddr(namesrv);
                producer.start();
                try {
                    for (int i = 0; i < 20; i++) {
                        producer.send(new Message("MatrixRebalanceTopic", ("r" + i).getBytes()));
                    }
                    Thread.sleep(2000);
                    a.shutdown();
                    long deadline = System.currentTimeMillis() + 90000;
                    while (total.get() < 20 && System.currentTimeMillis() < deadline) {
                        Thread.sleep(100);
                    }
                } finally {
                    producer.shutdown();
                    b.shutdown();
                }
                if (total.get() < 20) {
                    throw new IllegalStateException("total=" + total.get());
                }
                return "consumed=" + total.get();
            });

            run("delete_group_207", () -> {
                admin.deleteSubscriptionGroup(broker, "matrix-group");
                return "deleted=matrix-group";
            });

            run("topic_delete_215_216", () -> {
                Set<String> topics = Set.of("MatrixTopic");
                admin.deleteTopicInBroker(Set.of(broker), "MatrixTopic");
                // NameServer-side deletion (216) is covered by the Rust integration
                // tests; the 4.9.8 admin helper takes a namesrv address set and is
                // exercised separately.
                return "deleted=MatrixTopic (broker)";
            });
        } finally {
            admin.shutdown();
        }

        System.out.println("MATRIX_SUMMARY passed=" + (total - failures.size()) + " failed=" + failures.size());
        if (!failures.isEmpty()) {
            System.out.println("MATRIX_FAILURES " + failures);
            System.exit(1);
        }
    }

    private interface Scenario {
        String run() throws Exception;
    }

    private static void run(String name, Scenario scenario) {
        total++;
        long started = System.currentTimeMillis();
        try {
            String detail = scenario.run();
            System.out.println("MATRIX " + name + " PASS " + detail + " (" + (System.currentTimeMillis() - started) + "ms)");
        } catch (Throwable error) {
            failures.add(name);
            Throwable root = error;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            System.out.println("MATRIX " + name + " FAIL " + root.getClass().getSimpleName() + ": " + root.getMessage());
        }
    }
}

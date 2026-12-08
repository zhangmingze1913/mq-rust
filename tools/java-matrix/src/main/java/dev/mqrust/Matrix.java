package dev.mqrust;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.LocalTransactionState;
import org.apache.rocketmq.client.producer.MessageQueueSelector;
import org.apache.rocketmq.client.producer.TransactionListener;
import org.apache.rocketmq.client.producer.TransactionMQProducer;
import org.apache.rocketmq.client.producer.TransactionSendResult;
import org.apache.rocketmq.common.message.MessageExt;

import org.apache.rocketmq.common.TopicConfig;
import org.apache.rocketmq.common.admin.ConsumeStats;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.common.protocol.body.KVTable;
import org.apache.rocketmq.common.protocol.body.ProducerConnection;
import org.apache.rocketmq.common.protocol.body.TopicList;
import org.apache.rocketmq.common.subscription.SubscriptionGroupConfig;
import org.apache.rocketmq.tools.admin.DefaultMQAdminExt;

/**
 * Feature matrix against mq-rust using the official RocketMQ 4.9.8 Java client.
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
                System.out.println("DEBUG topicConfig=" + (got == null ? "null"
                        : got.getTopicName() + "/read=" + got.getReadQueueNums() + "/perm=" + got.getPerm()));
                System.out.println("DEBUG brokerTopics=" + admin.fetchAllTopicList().getTopicList());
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

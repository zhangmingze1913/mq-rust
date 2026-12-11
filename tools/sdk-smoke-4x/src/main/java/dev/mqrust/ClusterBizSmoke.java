package dev.mqrust;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.producer.LocalTransactionState;
import org.apache.rocketmq.client.producer.TransactionListener;
import org.apache.rocketmq.client.producer.TransactionMQProducer;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;

/**
 * Cluster business smoke: delayed delivery and transactional commit/rollback
 * through a 3-node Raft group with the official 4.9.8 client.
 *
 * usage: ClusterBizSmoke <namesrv> <tag>
 */
public class ClusterBizSmoke {
    public static void main(String[] args) throws Exception {
        String namesrv = args[0];
        String tag = args.length > 1 ? args[1] : "biz";
        String delayTopic = "ClusterDelayTopic" + tag;
        String txnTopic = "ClusterTxnTopic" + tag;

        AtomicLong delaySentAt = new AtomicLong();
        CopyOnWriteArrayList<Long> delayReceivedAt = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<String> txnBodies = new CopyOnWriteArrayList<>();

        DefaultMQPushConsumer delayConsumer = new DefaultMQPushConsumer("cluster-delay-group" + tag);
        delayConsumer.setNamesrvAddr(namesrv);
        delayConsumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        delayConsumer.subscribe(delayTopic, "*");
        delayConsumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
            for (MessageExt msg : msgs) {
                delayReceivedAt.add(System.currentTimeMillis());
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        delayConsumer.start();

        DefaultMQPushConsumer txnConsumer = new DefaultMQPushConsumer("cluster-txn-group" + tag);
        txnConsumer.setNamesrvAddr(namesrv);
        txnConsumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        txnConsumer.subscribe(txnTopic, "*");
        txnConsumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
            for (MessageExt msg : msgs) {
                txnBodies.add(new String(msg.getBody()));
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        txnConsumer.start();

        org.apache.rocketmq.client.producer.DefaultMQProducer producer =
                new org.apache.rocketmq.client.producer.DefaultMQProducer("cluster-biz-producer" + tag);
        producer.setNamesrvAddr(namesrv);
        producer.start();
        try {
            Thread.sleep(1000);
            delaySentAt.set(System.currentTimeMillis());
            Message delayed = new Message(delayTopic, ("delayed-" + tag).getBytes());
            delayed.setDelayTimeLevel(1);
            producer.send(delayed);

            long deadline = System.currentTimeMillis() + 30000;
            while (delayReceivedAt.isEmpty() && System.currentTimeMillis() < deadline) {
                Thread.sleep(50);
            }
        } finally {
            producer.shutdown();
            delayConsumer.shutdown();
        }
        if (delayReceivedAt.isEmpty()) {
            throw new IllegalStateException("delayed message not delivered");
        }
        long delayMs = delayReceivedAt.get(0) - delaySentAt.get();
        if (delayMs < 800) {
            throw new IllegalStateException("delayed message arrived too early: " + delayMs + "ms");
        }

        TransactionMQProducer txnProducer = new TransactionMQProducer("cluster-txn-producer" + tag);
        txnProducer.setNamesrvAddr(namesrv);
        txnProducer.setTransactionListener(new TransactionListener() {
            @Override
            public LocalTransactionState executeLocalTransaction(Message msg, Object arg) {
                return new String(msg.getBody()).startsWith("commit")
                        ? LocalTransactionState.COMMIT_MESSAGE
                        : LocalTransactionState.ROLLBACK_MESSAGE;
            }

            @Override
            public LocalTransactionState checkLocalTransaction(MessageExt msg) {
                return LocalTransactionState.COMMIT_MESSAGE;
            }
        });
        txnProducer.start();
        try {
            txnProducer.sendMessageInTransaction(
                    new Message(txnTopic, ("commit-" + tag).getBytes()), null);
            txnProducer.sendMessageInTransaction(
                    new Message(txnTopic, ("rollback-" + tag).getBytes()), null);
            long deadline = System.currentTimeMillis() + 30000;
            while (txnBodies.isEmpty() && System.currentTimeMillis() < deadline) {
                Thread.sleep(100);
            }
            Thread.sleep(3000);
        } finally {
            txnProducer.shutdown();
            txnConsumer.shutdown();
        }
        List<String> bodies = txnBodies;
        boolean hasCommit = bodies.stream().anyMatch(body -> body.startsWith("commit"));
        boolean hasRollback = bodies.stream().anyMatch(body -> body.startsWith("rollback"));
        if (!hasCommit || hasRollback) {
            throw new IllegalStateException("txn bodies=" + bodies);
        }

        System.out.println("CLUSTER_BIZ_OK delay_ms=" + delayMs
                + " txn_received=" + bodies.size()
                + " delay_received=" + delayReceivedAt.size());
    }
}

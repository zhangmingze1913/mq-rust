import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.protocol.heartbeat.MessageModel;

public final class MqRustBroadcast {
    public static void main(String[] args) throws Exception {
        String namesrv = args.length > 0 ? args[0] : "mq-ns:9877";
        String topic = args.length > 1 ? args[1] : "BCAST_TOPIC";
        int total = args.length > 2 ? Integer.parseInt(args[2]) : 20;
        String mode = args.length > 3 ? args[3] : "broadcast";
        MessageModel model = "cluster".equalsIgnoreCase(mode)
                ? MessageModel.CLUSTERING : MessageModel.BROADCASTING;

        AtomicInteger first = new AtomicInteger();
        AtomicInteger second = new AtomicInteger();
        DefaultMQPushConsumer one = consumer(namesrv, topic, "bcast_group", "bcast-1", model, first);
        DefaultMQPushConsumer two = consumer(namesrv, topic, "bcast_group", "bcast-2", model, second);
        one.start();
        two.start();

        DefaultMQProducer producer = new DefaultMQProducer("bcast_producer");
        producer.setNamesrvAddr(namesrv);
        producer.start();
        for (int i = 0; i < total; i++) {
            producer.send(new Message(topic, ("bcast-" + i).getBytes(StandardCharsets.UTF_8)));
        }

        long deadline = System.currentTimeMillis() + 30_000;
        while ((first.get() < total || second.get() < total)
                && System.currentTimeMillis() < deadline) {
            Thread.sleep(100);
        }
        System.out.println("BCAST_RESULT mode=" + mode + " total=" + total
                + " first=" + first.get()
                + " second=" + second.get());
        producer.shutdown();
        one.shutdown();
        two.shutdown();
    }

    private static DefaultMQPushConsumer consumer(
            String namesrv,
            String topic,
            String group,
            String instance,
            MessageModel model,
            AtomicInteger counter) throws Exception {
        DefaultMQPushConsumer consumer = new DefaultMQPushConsumer(group);
        consumer.setNamesrvAddr(namesrv);
        consumer.setInstanceName(instance);
        consumer.setMessageModel(model);
        consumer.subscribe(topic, "*");
        consumer.registerMessageListener((MessageListenerConcurrently) (messages, context) -> {
            counter.addAndGet(messages.size());
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        return consumer;
    }
}

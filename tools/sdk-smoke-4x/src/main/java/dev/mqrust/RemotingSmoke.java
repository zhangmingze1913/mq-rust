package dev.mqrust;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;

/**
 * RocketMQ 4.9.8 official Java SDK (Remoting) smoke test against mq-rust:
 * producer sends N messages, a push consumer receives and acknowledges them.
 */
public final class RemotingSmoke {
    private RemotingSmoke() {}

    public static void main(String[] args) {
        try {
            run(args);
        } catch (Throwable error) {
            error.printStackTrace();
            System.err.println("SMOKE_EXCEPTION " + error);
            System.exit(1);
        }
        System.out.println("SDK4_SMOKE_OK");
        System.exit(0);
    }

    private static void run(String[] args) throws Exception {
        String namesrv = args.length > 0 ? args[0] : "127.0.0.1:9876";
        String topic = args.length > 1 ? args[1] : "SdkSmokeTopic";
        int count = args.length > 2 ? Integer.parseInt(args[2]) : 3;

        DefaultMQProducer producer = new DefaultMQProducer("sdk4-producer");
        producer.setNamesrvAddr(namesrv);
        producer.setVipChannelEnabled(false);
        producer.setSendMsgTimeout(10_000);
        producer.start();
        try {
            for (int index = 0; index < count; index++) {
                Message message = new Message(topic, ("sdk4-body-" + index).getBytes(StandardCharsets.UTF_8));
                message.setKeys("sdk4-key-" + index);
                SendResult result = producer.send(message);
                System.out.println("SENT " + result.getMsgId() + " status=" + result.getSendStatus());
            }
        } finally {
            producer.shutdown();
        }

        List<String> bodies = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch latch = new CountDownLatch(count);
        String group = args.length > 3 ? args[3] : "sdk4-consumer";
        DefaultMQPushConsumer consumer = new DefaultMQPushConsumer(group);
        consumer.setNamesrvAddr(namesrv);
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        consumer.subscribe(topic, "*");
        consumer.registerMessageListener((MessageListenerConcurrently) (messages, context) -> {
            for (MessageExt message : messages) {
                String body = new String(message.getBody(), StandardCharsets.UTF_8);
                bodies.add(body);
                latch.countDown();
                System.out.println("RECEIVED " + body);
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        consumer.start();
        try {
            if (!latch.await(30, TimeUnit.SECONDS)) {
                System.err.println("SMOKE_FAIL received " + bodies.size() + " of " + count + ": " + bodies);
                System.exit(1);
            }
        } finally {
            consumer.shutdown();
        }
        for (int index = 0; index < count; index++) {
            if (!bodies.contains("sdk4-body-" + index)) {
                System.err.println("SMOKE_FAIL missing sdk4-body-" + index);
                System.exit(1);
            }
        }
    }
}

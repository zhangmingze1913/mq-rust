package dev.mqrust;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.PushConsumer;
import org.apache.rocketmq.client.apis.message.Message;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.apache.rocketmq.client.apis.producer.SendReceipt;

/**
 * RocketMQ 5.x official SDK push-consumer smoke test against mq-rust:
 * the producer sends N messages and a PushConsumer delivers them to a listener.
 */
public final class PushSmoke {
    private PushSmoke() {}

    public static void main(String[] args) {
        try {
            run(args);
        } catch (Throwable error) {
            error.printStackTrace();
            System.err.println("PUSH_SMOKE_EXCEPTION " + error);
            System.exit(1);
        }
        System.out.println("PUSH_SMOKE_DONE");
        System.exit(0);
    }

    private static void run(String[] args) throws Exception {
        String endpoints = args.length > 0 ? args[0] : "127.0.0.1:39504";
        String topic = args.length > 1 ? args[1] : "push-smoke-topic";
        String group = args.length > 2 ? args[2] : "push-smoke-group";
        int count = args.length > 3 ? Integer.parseInt(args[3]) : 3;

        ClientServiceProvider provider = ClientServiceProvider.loadService();
        ClientConfiguration configuration = ClientConfiguration.newBuilder()
                .setEndpoints(endpoints)
                .setRequestTimeout(Duration.ofSeconds(10))
                .build();

        CountDownLatch latch = new CountDownLatch(count);
        List<String> bodies = Collections.synchronizedList(new ArrayList<>());
        PushConsumer consumer = provider.newPushConsumerBuilder()
                .setClientConfiguration(configuration)
                .setConsumerGroup(group)
                .setSubscriptionExpressions(
                        Collections.singletonMap(topic, new FilterExpression("*")))
                .setMessageListener(view -> {
                    byte[] body = new byte[view.getBody().remaining()];
                    view.getBody().get(body);
                    bodies.add(new String(body, StandardCharsets.UTF_8));
                    latch.countDown();
                    System.out.println("PUSH_RECEIVED " + new String(body, StandardCharsets.UTF_8));
                    return ConsumeResult.SUCCESS;
                })
                .build();

        Producer producer = provider.newProducerBuilder()
                .setClientConfiguration(configuration)
                .build();
        try {
            for (int index = 0; index < count; index++) {
                Message message = provider.newMessageBuilder()
                        .setTopic(topic)
                        .setKeys("push-key-" + index)
                        .setBody(("push-body-" + index).getBytes(StandardCharsets.UTF_8))
                        .build();
                SendReceipt receipt = producer.send(message);
                System.out.println("PUSH_SENT " + receipt.getMessageId());
            }
        } finally {
            producer.close();
        }

        if (!latch.await(30, TimeUnit.SECONDS)) {
            System.err.println(
                    "PUSH_SMOKE_FAIL received " + bodies.size() + " of " + count + ": " + bodies);
            consumer.close();
            System.exit(1);
        }
        consumer.close();
        for (int index = 0; index < count; index++) {
            if (!bodies.contains("push-body-" + index)) {
                System.err.println("PUSH_SMOKE_FAIL missing push-body-" + index);
                System.exit(1);
            }
        }
        System.out.println("PUSH_SMOKE_OK");
    }
}

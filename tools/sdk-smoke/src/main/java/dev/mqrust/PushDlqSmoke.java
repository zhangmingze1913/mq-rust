package dev.mqrust;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.PushConsumer;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.message.Message;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.apache.rocketmq.client.apis.producer.Producer;

/**
 * Dead-letter smoke: a push consumer always fails, so after the retry attempts
 * the client forwards the message to %DLQ%group; a simple consumer then reads it
 * back from the DLQ topic.
 */
public final class PushDlqSmoke {
    private PushDlqSmoke() {}

    public static void main(String[] args) {
        try {
            run(args);
        } catch (Throwable error) {
            error.printStackTrace();
            System.err.println("PUSH_DLQ_EXCEPTION " + error);
            System.exit(1);
        }
        System.out.println("PUSH_DLQ_SMOKE_DONE");
        System.exit(0);
    }

    private static void run(String[] args) throws Exception {
        String endpoints = args.length > 0 ? args[0] : "127.0.0.1:39504";
        String topic = args.length > 1 ? args[1] : "dlq-smoke-topic";
        String group = args.length > 2 ? args[2] : "dlq-smoke-group";

        ClientServiceProvider provider = ClientServiceProvider.loadService();
        ClientConfiguration configuration = ClientConfiguration.newBuilder()
                .setEndpoints(endpoints)
                .setRequestTimeout(Duration.ofSeconds(10))
                .build();

        AtomicInteger attempts = new AtomicInteger();
        CountDownLatch failedAttempts = new CountDownLatch(3);
        PushConsumer consumer = provider.newPushConsumerBuilder()
                .setClientConfiguration(configuration)
                .setConsumerGroup(group)
                .setSubscriptionExpressions(
                        Collections.singletonMap(topic, new FilterExpression("*")))
                .setMessageListener(view -> {
                    int attempt = attempts.incrementAndGet();
                    System.out.println("PUSH_DLQ_ATTEMPT attempt=" + attempt + " t=" + System.currentTimeMillis());
                    if (attempt <= 3) {
                        failedAttempts.countDown();
                    }
                    return ConsumeResult.FAILURE;
                })
                .build();

        Producer producer = provider.newProducerBuilder()
                .setClientConfiguration(configuration)
                .build();
        try {
            Message message = provider.newMessageBuilder()
                    .setTopic(topic)
                    .setKeys("dlq-key")
                    .setMessageGroup("dlq-message-group")
                    .setBody("dlq-body".getBytes(StandardCharsets.UTF_8))
                    .build();
            producer.send(message);
            System.out.println("PUSH_DLQ_SENT");
        } finally {
            producer.close();
        }

        if (!failedAttempts.await(90, TimeUnit.SECONDS)) {
            System.err.println("PUSH_DLQ_FAIL only " + attempts.get() + " attempts");
            consumer.close();
            System.exit(1);
        }
        System.out.println("PUSH_DLQ_ATTEMPTS so-far=" + attempts.get());

        // Keep the failing consumer running while we read the DLQ, so the
        // client's final forward happens even if we got here early.
        String dlqTopic = "%DLQ%" + group;
        SimpleConsumer reader = provider.newSimpleConsumerBuilder()
                .setClientConfiguration(configuration)
                .setConsumerGroup(group + "-reader")
                // Match the broker's advertised long-polling window: the call
                // deadline is awaitDuration + requestTimeout.
                .setAwaitDuration(Duration.ofSeconds(15))
                .setSubscriptionExpressions(
                        Collections.singletonMap(dlqTopic, new FilterExpression("*")))
                .build();
        String body = null;
        long deadline = System.currentTimeMillis() + 120_000;
        while (body == null && System.currentTimeMillis() < deadline) {
            List<MessageView> views = reader.receive(4, Duration.ofSeconds(5));
            for (MessageView view : views) {
                byte[] bytes = new byte[view.getBody().remaining()];
                view.getBody().get(bytes);
                String text = new String(bytes, StandardCharsets.UTF_8);
                System.out.println("PUSH_DLQ_READ " + text);
                if ("dlq-body".equals(text)) {
                    body = text;
                }
                reader.ack(view);
            }
        }
        reader.close();
        consumer.close();
        System.out.println("PUSH_DLQ_ATTEMPTS total=" + attempts.get());
        if (body == null) {
            System.err.println("PUSH_DLQ_FAIL message not found in " + dlqTopic);
            System.exit(1);
        }
        System.out.println("PUSH_DLQ_SMOKE_OK");
    }
}

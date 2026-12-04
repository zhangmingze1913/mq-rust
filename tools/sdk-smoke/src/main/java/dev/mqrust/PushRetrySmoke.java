package dev.mqrust;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.PushConsumer;
import org.apache.rocketmq.client.apis.message.Message;
import org.apache.rocketmq.client.apis.producer.Producer;

/**
 * Push-consumer retry smoke: every message fails its first delivery, so the
 * consumer must see it again (delivery attempt 2) before acking it.
 */
public final class PushRetrySmoke {
    private PushRetrySmoke() {}

    public static void main(String[] args) {
        try {
            run(args);
        } catch (Throwable error) {
            error.printStackTrace();
            System.err.println("PUSH_RETRY_EXCEPTION " + error);
            System.exit(1);
        }
        System.out.println("PUSH_RETRY_SMOKE_DONE");
        System.exit(0);
    }

    private static void run(String[] args) throws Exception {
        String endpoints = args.length > 0 ? args[0] : "127.0.0.1:39504";
        String topic = args.length > 1 ? args[1] : "push-retry-topic";
        String group = args.length > 2 ? args[2] : "push-retry-group";
        int count = args.length > 3 ? Integer.parseInt(args[3]) : 3;

        ClientServiceProvider provider = ClientServiceProvider.loadService();
        ClientConfiguration configuration = ClientConfiguration.newBuilder()
                .setEndpoints(endpoints)
                .setRequestTimeout(Duration.ofSeconds(10))
                .build();

        Map<String, Integer> attempts = new ConcurrentHashMap<>();
        List<String> consumed = new CopyOnWriteArrayList<>();
        CountDownLatch latch = new CountDownLatch(count);
        PushConsumer consumer = provider.newPushConsumerBuilder()
                .setClientConfiguration(configuration)
                .setConsumerGroup(group)
                .setSubscriptionExpressions(
                        Collections.singletonMap(topic, new FilterExpression("*")))
                .setMessageListener(view -> {
                    byte[] body = new byte[view.getBody().remaining()];
                    view.getBody().get(body);
                    String text = new String(body, StandardCharsets.UTF_8);
                    int attempt = attempts.merge(text, 1, Integer::sum);
                    System.out.println("PUSH_RETRY_ATTEMPT " + text + " attempt=" + attempt);
                    if (attempt == 1) {
                        return ConsumeResult.FAILURE;
                    }
                    consumed.add(text);
                    latch.countDown();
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
                        .setKeys("retry-key-" + index)
                        .setBody(("retry-body-" + index).getBytes(StandardCharsets.UTF_8))
                        .build();
                producer.send(message);
                System.out.println("PUSH_RETRY_SENT retry-body-" + index);
            }
        } finally {
            producer.close();
        }

        if (!latch.await(30, TimeUnit.SECONDS)) {
            System.err.println("PUSH_RETRY_FAIL consumed " + consumed + " attempts " + attempts);
            consumer.close();
            System.exit(1);
        }
        consumer.close();
        for (int index = 0; index < count; index++) {
            String body = "retry-body-" + index;
            int attempt = attempts.getOrDefault(body, 0);
            if (attempt < 2) {
                System.err.println("PUSH_RETRY_FAIL " + body + " attempts=" + attempt);
                System.exit(1);
            }
        }
        System.out.println("PUSH_RETRY_SMOKE_OK attempts=" + attempts);
    }
}

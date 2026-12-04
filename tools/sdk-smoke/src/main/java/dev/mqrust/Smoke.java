package dev.mqrust;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.message.Message;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.apache.rocketmq.client.apis.producer.SendReceipt;

/**
 * Minimal 5.x SDK smoke test against mq-rust:
 * send N messages with the official Producer, then consume and ack them with the
 * official SimpleConsumer.
 */
public final class Smoke {
    private Smoke() {}

    public static void main(String[] args) {
        try {
            run(args);
        } catch (Throwable error) {
            error.printStackTrace();
            System.err.println("SMOKE_EXCEPTION " + error);
            System.exit(1);
        }
        System.out.println("SMOKE_DONE");
        System.exit(0);
    }

    private static void run(String[] args) throws Exception {
        String endpoints = args.length > 0 ? args[0] : "127.0.0.1:39504";
        String topic = args.length > 1 ? args[1] : "sdk-smoke-topic";
        String group = args.length > 2 ? args[2] : "sdk-smoke-group";
        int count = args.length > 3 ? Integer.parseInt(args[3]) : 3;

        System.out.println("STAGE provider t=" + System.currentTimeMillis());
        ClientServiceProvider provider = ClientServiceProvider.loadService();
        ClientConfiguration configuration = ClientConfiguration.newBuilder()
                .setEndpoints(endpoints)
                .setRequestTimeout(Duration.ofSeconds(10))
                .build();

        System.out.println("STAGE producer-build t=" + System.currentTimeMillis());
        Producer producer = provider.newProducerBuilder()
                .setClientConfiguration(configuration)
                .build();
        List<String> sent = new ArrayList<>();
        System.out.println("STAGE send-loop t=" + System.currentTimeMillis());
        System.out.println("STAGE send-first t=" + System.currentTimeMillis());
        for (int index = 0; index < count; index++) {
            Message message = provider.newMessageBuilder()
                    .setTopic(topic)
                    .setKeys("sdk-key-" + index)
                    .setBody(("sdk-body-" + index).getBytes(StandardCharsets.UTF_8))
                    .build();
            long started = System.currentTimeMillis();
            SendReceipt receipt;
            try {
                receipt = producer.send(message);
            } catch (Throwable error) {
                System.out.println("SEND_FAILED after " + (System.currentTimeMillis() - started) + "ms");
                Throwable cause = error.getCause();
                while (cause != null) {
                    System.out.println("  cause: " + cause.getClass().getName() + ": " + cause.getMessage());
                    cause = cause.getCause();
                }
                throw error;
            }
            sent.add(receipt.getMessageId().toString());
            System.out.println("SENT " + receipt.getMessageId());
        }
        System.out.println("STAGE producer-close");
        producer.close();

        Map<String, FilterExpression> subscription =
                Collections.singletonMap(topic, new FilterExpression("*"));
        System.out.println("STAGE consumer-build");
        SimpleConsumer consumer = provider.newSimpleConsumerBuilder()
                .setClientConfiguration(configuration)
                .setConsumerGroup(group)
                .setAwaitDuration(Duration.ofSeconds(3))
                .setSubscriptionExpressions(subscription)
                .build();

        System.out.println("STAGE receive-loop");
        List<String> bodies = new ArrayList<>();
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(20);
        while (bodies.size() < count && System.nanoTime() < deadline) {
            List<MessageView> views = consumer.receive(8, Duration.ofSeconds(5));
            for (MessageView view : views) {
                byte[] body = new byte[view.getBody().remaining()];
                view.getBody().get(body);
                bodies.add(new String(body, StandardCharsets.UTF_8));
                consumer.ack(view);
            }
        }
        consumer.close();

        Collections.sort(bodies);
        System.out.println("RECEIVED " + bodies.size() + " " + bodies);
        if (bodies.size() != count) {
            System.err.println("SMOKE_FAIL expected " + count + " but received " + bodies.size());
            System.exit(1);
        }
        for (int index = 0; index < count; index++) {
            if (!bodies.contains("sdk-body-" + index)) {
                System.err.println("SMOKE_FAIL missing sdk-body-" + index);
                System.exit(1);
            }
        }
        System.out.println("SDK_SMOKE_OK");
    }
}

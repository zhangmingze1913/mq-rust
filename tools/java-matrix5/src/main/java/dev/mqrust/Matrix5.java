package dev.mqrust;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.MessageListener;
import org.apache.rocketmq.client.apis.consumer.PushConsumer;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.message.Message;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.apache.rocketmq.client.apis.producer.SendReceipt;

/**
 * Feature matrix for the official 5.x rocketmq-client-java against mq-rust gRPC.
 *
 * Prints MATRIX <name> PASS|FAIL <detail> lines and MATRIX_SUMMARY.
 */
public final class Matrix5 {
    private static final List<String> failures = new ArrayList<>();
    private static int total;
    private static ClientServiceProvider provider;
    private static ClientConfiguration configuration;

    public static void main(String[] args) {
        String endpoints = args.length > 0 ? args[0] : "127.0.0.1:39504";
        provider = ClientServiceProvider.loadService();
        configuration = ClientConfiguration.newBuilder()
                .setEndpoints(endpoints)
                .setRequestTimeout(Duration.ofSeconds(10))
                .build();

        run("producer_send_simple_ack", () -> {
            String topic = "matrix5-send-topic";
            String group = "matrix5-send-group";
            Producer producer = provider.newProducerBuilder().setClientConfiguration(configuration).build();
            List<String> ids = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                Message message = provider.newMessageBuilder()
                        .setTopic(topic)
                        .setBody(("m5-" + i).getBytes(StandardCharsets.UTF_8))
                        .build();
                SendReceipt receipt = producer.send(message);
                ids.add(receipt.getMessageId().toString());
            }
            producer.close();
            SimpleConsumer consumer = provider.newSimpleConsumerBuilder()
                    .setClientConfiguration(configuration)
                    .setConsumerGroup(group)
                    .setAwaitDuration(Duration.ofSeconds(5))
                    .setSubscriptionExpressions(Map.of(topic, new FilterExpression("*")))
                    .build();
            List<MessageView> received = new ArrayList<>();
            long deadline = System.currentTimeMillis() + 15000;
            while (received.size() < 3 && System.currentTimeMillis() < deadline) {
                received.addAll(consumer.receive(16, Duration.ofSeconds(15)));
            }
            for (MessageView view : received) {
                consumer.ack(view);
            }
            consumer.close();
            if (received.size() < 3) {
                throw new IllegalStateException("received=" + received.size());
            }
            return "sent=" + ids.size() + " received=" + received.size();
        });

        run("async_send", () -> {
            Producer producer = provider.newProducerBuilder().setClientConfiguration(configuration).build();
            List<CompletableFuture<SendReceipt>> futures = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                Message message = provider.newMessageBuilder()
                        .setTopic("matrix5-async-topic")
                        .setBody(("a5-" + i).getBytes(StandardCharsets.UTF_8))
                        .build();
                futures.add(producer.sendAsync(message));
            }
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).get(10, TimeUnit.SECONDS);
            long ok = futures.stream().filter(CompletableFuture::isCompletedExceptionally).count();
            producer.close();
            if (ok != 0) {
                throw new IllegalStateException("failed futures=" + ok);
            }
            return "futures=" + futures.size();
        });

        run("push_consumer", () -> {
            String topic = "matrix5-push-topic";
            String group = "matrix5-push-group";
            List<String> bodies = new CopyOnWriteArrayList<>();
            PushConsumer consumer = provider.newPushConsumerBuilder()
                    .setClientConfiguration(configuration)
                    .setConsumerGroup(group)
                    .setSubscriptionExpressions(Map.of(topic, new FilterExpression("*")))
                    .setMessageListener((MessageListener) messageView -> {
                        bodies.add(body(messageView));
                        return ConsumeResult.SUCCESS;
                    })
                    .build();
            Producer producer = provider.newProducerBuilder().setClientConfiguration(configuration).build();
            for (int i = 0; i < 3; i++) {
                Message message = provider.newMessageBuilder()
                        .setTopic(topic)
                        .setBody(("p5-" + i).getBytes(StandardCharsets.UTF_8))
                        .build();
                producer.send(message);
            }
            long deadline = System.currentTimeMillis() + 15000;
            while (bodies.size() < 3 && System.currentTimeMillis() < deadline) {
                Thread.sleep(100);
            }
            producer.close();
            consumer.close();
            if (bodies.size() < 3) {
                throw new IllegalStateException("push bodies=" + bodies);
            }
            return "bodies=" + bodies.size();
        });

        run("tag_filter", () -> {
            String topic = "matrix5-tag-topic";
            Producer producer = provider.newProducerBuilder().setClientConfiguration(configuration).build();
            producer.send(provider.newMessageBuilder().setTopic(topic).setTag("tagA")
                    .setBody("a".getBytes(StandardCharsets.UTF_8)).build());
            producer.send(provider.newMessageBuilder().setTopic(topic).setTag("tagB")
                    .setBody("b".getBytes(StandardCharsets.UTF_8)).build());
            producer.close();
            SimpleConsumer consumer = provider.newSimpleConsumerBuilder()
                    .setClientConfiguration(configuration)
                    .setConsumerGroup("matrix5-tag-group")
                    .setAwaitDuration(Duration.ofSeconds(5))
                    .setSubscriptionExpressions(Map.of(topic, new FilterExpression("tagA")))
                    .build();
            List<String> tags = new ArrayList<>();
            long deadline = System.currentTimeMillis() + 15000;
            while (tags.isEmpty() && System.currentTimeMillis() < deadline) {
                for (MessageView view : consumer.receive(16, Duration.ofSeconds(15))) {
                    tags.add(view.getTag().orElse(""));
                    consumer.ack(view);
                }
            }
            consumer.close();
            if (!tags.contains("tagA") || tags.contains("tagB")) {
                throw new IllegalStateException("tags=" + tags);
            }
            return "tags=" + tags;
        });

        run("delay_message", () -> {
            String topic = "matrix5-delay-topic";
            Producer producer = provider.newProducerBuilder().setClientConfiguration(configuration).build();
            long deliverAt = System.currentTimeMillis() + 2000;
            producer.send(provider.newMessageBuilder()
                    .setTopic(topic)
                    .setDeliveryTimestamp(deliverAt)
                    .setBody("later".getBytes(StandardCharsets.UTF_8))
                    .build());
            producer.close();
            SimpleConsumer consumer = provider.newSimpleConsumerBuilder()
                    .setClientConfiguration(configuration)
                    .setConsumerGroup("matrix5-delay-group")
                    .setAwaitDuration(Duration.ofSeconds(5))
                    .setSubscriptionExpressions(Map.of(topic, new FilterExpression("*")))
                    .build();
            long started = System.currentTimeMillis();
            List<MessageView> views = new ArrayList<>();
            long deadline = System.currentTimeMillis() + 15000;
            while (views.isEmpty() && System.currentTimeMillis() < deadline) {
                views.addAll(consumer.receive(4, Duration.ofSeconds(15)));
            }
            for (MessageView view : views) {
                consumer.ack(view);
            }
            consumer.close();
            if (views.isEmpty()) {
                throw new IllegalStateException("delayed message not delivered");
            }
            long elapsed = System.currentTimeMillis() - started;
            if (elapsed < 1500) {
                throw new IllegalStateException("delivered too early after " + elapsed + "ms");
            }
            return "after_ms=" + elapsed;
        });

        run("invisible_redelivery", () -> {
            String topic = "matrix5-invisible-topic";
            String group = "matrix5-invisible-group";
            Producer producer = provider.newProducerBuilder().setClientConfiguration(configuration).build();
            producer.send(provider.newMessageBuilder()
                    .setTopic(topic)
                    .setBody("retry-me".getBytes(StandardCharsets.UTF_8))
                    .build());
            producer.close();
            SimpleConsumer consumer = provider.newSimpleConsumerBuilder()
                    .setClientConfiguration(configuration)
                    .setConsumerGroup(group)
                    .setAwaitDuration(Duration.ofSeconds(5))
                    .setSubscriptionExpressions(Map.of(topic, new FilterExpression("*")))
                    .build();
            List<MessageView> first = new ArrayList<>();
            long firstDeadline = System.currentTimeMillis() + 15000;
            while (first.isEmpty() && System.currentTimeMillis() < firstDeadline) {
                first.addAll(consumer.receive(4, Duration.ofSeconds(15)));
            }
            if (first.isEmpty()) {
                consumer.close();
                throw new IllegalStateException("no first delivery");
            }
            MessageView view = first.get(0);
            consumer.changeInvisibleDuration(view, Duration.ofSeconds(1));
            Thread.sleep(1500);
            List<MessageView> second = new ArrayList<>();
            long deadline = System.currentTimeMillis() + 15000;
            while (second.isEmpty() && System.currentTimeMillis() < deadline) {
                second.addAll(consumer.receive(4, Duration.ofSeconds(15)));
            }
            for (MessageView v : second) {
                consumer.ack(v);
            }
            consumer.close();
            if (second.isEmpty()) {
                throw new IllegalStateException("message was not redelivered");
            }
            return "redelivered=true";
        });

        run("fifo_order", () -> {
            String topic = "matrix5-fifo-topic";
            String group = "matrix5-fifo-group";
            Producer producer = provider.newProducerBuilder().setClientConfiguration(configuration).build();
            for (int i = 0; i < 5; i++) {
                producer.send(provider.newMessageBuilder()
                        .setTopic(topic)
                        .setMessageGroup("g1")
                        .setBody(("f" + i).getBytes(StandardCharsets.UTF_8))
                        .build());
            }
            producer.close();
            List<String> bodies = new CopyOnWriteArrayList<>();
            var builder = provider.newPushConsumerBuilder()
                    .setClientConfiguration(configuration)
                    .setConsumerGroup(group)
                    .setSubscriptionExpressions(Map.of(topic, new FilterExpression("*")));
            // The FIFO accelerator flag exists only in newer clients; RocketMQ
            // 5.5.1 declares rocketmq-client-java 5.0.5 without it.
            try {
                builder.getClass()
                        .getMethod("setEnableFifoConsumeAccelerator", boolean.class)
                        .invoke(builder, true);
            } catch (ReflectiveOperationException ignored) {
                // Older clients order by message group without the accelerator.
            }
            PushConsumer consumer = builder
                    .setMessageListener((MessageListener) messageView -> {
                        bodies.add(body(messageView));
                        return ConsumeResult.SUCCESS;
                    })
                    .build();
            long deadline = System.currentTimeMillis() + 15000;
            while (bodies.size() < 5 && System.currentTimeMillis() < deadline) {
                Thread.sleep(100);
            }
            consumer.close();
            if (bodies.size() < 5) {
                throw new IllegalStateException("fifo bodies=" + bodies);
            }
            for (int i = 0; i < 5; i++) {
                if (!("f" + i).equals(bodies.get(i))) {
                    throw new IllegalStateException("out of order: " + bodies);
                }
            }
            return "ordered=" + bodies;
        });

        run("lite_simple_consumer", () -> {
            String topic = "matrix5-lite-topic";
            String group = "matrix5-lite-group";
            // Lite APIs exist in newer 5.x clients only; skip on older matrices.
            try {
                Class.forName("org.apache.rocketmq.client.apis.consumer.LiteSimpleConsumerBuilder");
                provider.getClass().getMethod("newLiteSimpleConsumerBuilder");
            } catch (ReflectiveOperationException unavailable) {
                return "skipped: client lacks lite API";
            }
            Producer producer = provider.newProducerBuilder().setClientConfiguration(configuration).build();
            for (int i = 0; i < 2; i++) {
                String liteTopic = i == 0 ? "lite-a" : "lite-b";
                org.apache.rocketmq.client.apis.message.MessageBuilder builder = provider.newMessageBuilder()
                        .setTopic(topic)
                        .setBody(("lite-" + liteTopic).getBytes(StandardCharsets.UTF_8));
                Class.forName("org.apache.rocketmq.client.apis.message.MessageBuilder")
                        .getMethod("setLiteTopic", String.class)
                        .invoke(builder, liteTopic);
                Message message = builder.build();
                producer.send(message);
            }
            producer.close();
            Class<?> builderApi =
                    Class.forName("org.apache.rocketmq.client.apis.consumer.LiteSimpleConsumerBuilder");
            Class<?> consumerApi =
                    Class.forName("org.apache.rocketmq.client.apis.consumer.LiteSimpleConsumer");
            Class<?> viewApi = Class.forName("org.apache.rocketmq.client.apis.message.MessageView");
            Object builder = provider.getClass().getMethod("newLiteSimpleConsumerBuilder").invoke(provider);
            builderApi.getMethod("setClientConfiguration", ClientConfiguration.class).invoke(builder, configuration);
            builderApi.getMethod("bindTopic", String.class).invoke(builder, topic);
            builderApi.getMethod("setConsumerGroup", String.class).invoke(builder, group);
            builderApi.getMethod("setAwaitDuration", Duration.class).invoke(builder, Duration.ofSeconds(5));
            Object consumer = builderApi.getMethod("build").invoke(builder);
            consumerApi.getMethod("subscribeLite", String.class).invoke(consumer, "lite-a");
            List<MessageView> received = new ArrayList<>();
            long deadline = System.currentTimeMillis() + 15000;
            while (received.isEmpty() && System.currentTimeMillis() < deadline) {
                @SuppressWarnings("unchecked")
                List<MessageView> batch =
                        (List<MessageView>) consumerApi.getMethod("receive", int.class, Duration.class)
                                .invoke(consumer, 8, Duration.ofSeconds(15));
                for (MessageView view : batch) {
                    Object liteTopic = viewApi.getMethod("getLiteTopic").invoke(view);
                    Object actualLiteTopic = ((java.util.Optional<?>) liteTopic).orElse(null);
                    if (!"lite-a".equals(actualLiteTopic)) {
                        throw new IllegalStateException("unexpected lite topic: " + liteTopic);
                    }
                    if (!"lite-lite-a".equals(body(view))) {
                        throw new IllegalStateException("unexpected lite body: " + body(view));
                    }
                    received.add(view);
                }
            }
            for (MessageView view : received) {
                consumerApi.getMethod("ack", viewApi).invoke(consumer, view);
            }
            consumerApi.getMethod("close").invoke(consumer);
            if (received.isEmpty()) {
                throw new IllegalStateException("no lite message received");
            }
            return "lite_received=" + received.size();
        });

        System.out.println("MATRIX_SUMMARY passed=" + (total - failures.size()) + " failed=" + failures.size());
        if (!failures.isEmpty()) {
            System.out.println("MATRIX_FAILURES " + failures);
            System.exit(1);
        }
    }

    private static String body(MessageView view) {
        return StandardCharsets.UTF_8.decode(view.getBody().duplicate()).toString();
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
            error.printStackTrace(System.out);
        }
    }
}

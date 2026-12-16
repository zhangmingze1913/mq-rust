package dev.mqrust;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.message.Message;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.apache.rocketmq.client.apis.producer.SendReceipt;

/**
 * 5.x gRPC throughput smoke: async send N messages, then receive+ack them with a
 * SimpleConsumer. Prints PERF5 lines.
 */
public final class Perf5 {
    public static void main(String[] args) throws Exception {
        String endpoints = args.length > 0 ? args[0] : "127.0.0.1:39504";
        String topic = args.length > 1 ? args[1] : "perf5-topic";
        String group = args.length > 2 ? args[2] : "perf5-group";
        int count = args.length > 3 ? Integer.parseInt(args[3]) : 3000;

        ClientServiceProvider provider = ClientServiceProvider.loadService();
        ClientConfiguration configuration = ClientConfiguration.newBuilder()
                .setEndpoints(endpoints)
                .setRequestTimeout(Duration.ofSeconds(10))
                .build();

        Producer producer = provider.newProducerBuilder()
                .setClientConfiguration(configuration)
                .build();
        byte[] body = new byte[1024];
        long sendStart = System.nanoTime();
        List<CompletableFuture<SendReceipt>> futures = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            Message message = provider.newMessageBuilder()
                    .setTopic(topic)
                    .setBody(body)
                    .build();
            futures.add(producer.sendAsync(message));
        }
        CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).get(60, TimeUnit.SECONDS);
        long sendMs = (System.nanoTime() - sendStart) / 1_000_000;
        producer.close();
        System.out.println("PERF5 send count=" + count + " elapsed_ms=" + sendMs
                + " tps=" + (count * 1000L / Math.max(1, sendMs)));

        SimpleConsumer consumer = provider.newSimpleConsumerBuilder()
                .setClientConfiguration(configuration)
                .setConsumerGroup(group)
                .setAwaitDuration(Duration.ofSeconds(2))
                .setSubscriptionExpressions(Map.of(topic, new FilterExpression("*")))
                .build();
        int received = 0;
        Set<String> unique = new HashSet<>();
        int emptyRounds = 0;
        int emptyLimit = Integer.parseInt(System.getenv().getOrDefault("PERF5_EMPTY_LIMIT", "20"));
        long recvStart = System.nanoTime();
        long deadline = System.currentTimeMillis() + 120_000;
        while (received < count && System.currentTimeMillis() < deadline && emptyRounds < emptyLimit) {
            List<MessageView> views = consumer.receive(32, Duration.ofSeconds(15));
            for (MessageView view : views) {
                unique.add(view.getMessageId().toString());
                consumer.ack(view);
            }
            received += views.size();
            emptyRounds = views.isEmpty() ? emptyRounds + 1 : 0;
        }
        long recvMs = (System.nanoTime() - recvStart) / 1_000_000;
        consumer.close();
        System.out.println("PERF5 recv count=" + received + " unique=" + unique.size()
                + " expected=" + count + " empty_rounds=" + emptyRounds
                + " elapsed_ms=" + recvMs + " tps=" + (received * 1000L / Math.max(1, recvMs)));
        System.out.println("PERF5_DONE");
    }
}

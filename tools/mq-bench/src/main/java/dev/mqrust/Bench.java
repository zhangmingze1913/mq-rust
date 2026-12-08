package dev.mqrust;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.rocketmq.client.consumer.DefaultLitePullConsumer;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;

/**
 * Minimal, dependency-free benchmark used by the performance plan.
 *
 * <pre>
 *   Bench send  --namesrv HOST:PORT --topic T --size 1024 --count 200000 --threads 8 [--async]
 *   Bench consume --namesrv HOST:PORT --topic T --group G --threads 8 --duration 30
 * </pre>
 *
 * Prints one JSON object so results can be collected by scripts.
 */
public final class Bench {
    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            System.err.println("usage: Bench send|consume [options]");
            System.exit(2);
        }
        String mode = args[0];
        List<String> rest = Arrays.asList(args).subList(1, args.length);
        switch (mode) {
            case "send":
                send(rest);
                break;
            case "consume":
                consume(rest);
                break;
            default:
                System.err.println("unknown mode " + mode);
                System.exit(2);
        }
    }

    private static String opt(List<String> args, String name, String fallback) {
        for (int i = 0; i < args.size() - 1; i++) {
            if (args.get(i).equals(name)) {
                return args.get(i + 1);
            }
        }
        return fallback;
    }

    private static boolean flag(List<String> args, String name) {
        return args.contains(name);
    }

    private static void send(List<String> args) throws Exception {
        String namesrv = opt(args, "--namesrv", "127.0.0.1:9876");
        String topic = opt(args, "--topic", "BenchTest");
        int size = Integer.parseInt(opt(args, "--size", "1024"));
        long count = Long.parseLong(opt(args, "--count", "200000"));
        int threads = Integer.parseInt(opt(args, "--threads", "8"));
        int callbackThreads = Integer.parseInt(opt(args, "--callback-threads", "0"));
        int retryTimes = Integer.parseInt(opt(args, "--retry-times", "-1"));
        boolean instancePerThread = flag(args, "--instance-per-thread");
        boolean async = flag(args, "--async");

        byte[] body = new byte[size];
        Arrays.fill(body, (byte) 'x');
        AtomicLong ok = new AtomicLong();
        AtomicLong failed = new AtomicLong();
        long[] latencies = new long[(int) Math.min(count, 2_000_000)];
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        List<Thread> workers = new ArrayList<>();

        for (int t = 0; t < threads; t++) {
            final int index = t;
            Thread worker = new Thread(() -> {
                DefaultMQProducer producer = new DefaultMQProducer("bench-producer-" + index);
                producer.setNamesrvAddr(namesrv);
                producer.setSendMsgTimeout(10_000);
                if (callbackThreads > 0) {
                    producer.setClientCallbackExecutorThreads(callbackThreads);
                }
                if (instancePerThread) {
                    producer.setInstanceName("bench-" + index);
                }
                if (retryTimes >= 0) {
                    producer.setRetryTimesWhenSendFailed(retryTimes);
                    producer.setRetryTimesWhenSendAsyncFailed(retryTimes);
                }
                try {
                    producer.start();
                    start.await();
                    long perThread = count / threads;
                    CountDownLatch asyncDone = new CountDownLatch((int) perThread);
                    for (long i = 0; i < perThread; i++) {
                        Message message = new Message(topic, body);
                        long begin = System.nanoTime();
                        try {
                            if (async) {
                                producer.send(message, new SendCallback() {
                                    @Override
                                    public void onSuccess(SendResult sendResult) {
                                        ok.incrementAndGet();
                                        asyncDone.countDown();
                                    }

                                    @Override
                                    public void onException(Throwable e) {
                                        failed.incrementAndGet();
                                        asyncDone.countDown();
                                    }
                                });
                            } else {
                                producer.send(message);
                                ok.incrementAndGet();
                                int slot = (int) ((index * perThread + i) % latencies.length);
                                latencies[slot] = System.nanoTime() - begin;
                            }
                        } catch (Exception e) {
                            failed.incrementAndGet();
                        }
                    }
                    if (async) {
                        asyncDone.await();
                    }
                } catch (Exception e) {
                    failed.addAndGet(count / threads);
                } finally {
                    done.countDown();
                    try {
                        producer.shutdown();
                    } catch (Exception ignored) {
                        // best effort
                    }
                }
            }, "bench-send-" + t);
            workers.add(worker);
            worker.start();
        }

        long begin = System.nanoTime();
        start.countDown();
        done.await();
        long elapsedNs = System.nanoTime() - begin;
        for (Thread worker : workers) {
            worker.join();
        }
        report("send", namesrv, topic, size, count, threads, async, ok.get(), failed.get(), elapsedNs, latencies);
    }

    private static void consume(List<String> args) throws Exception {
        String namesrv = opt(args, "--namesrv", "127.0.0.1:9876");
        String topic = opt(args, "--topic", "BenchTest");
        String group = opt(args, "--group", "bench-consumer");
        int threads = Integer.parseInt(opt(args, "--threads", "8"));
        long durationMs = Long.parseLong(opt(args, "--duration", "30")) * 1000L;
        int batch = Integer.parseInt(opt(args, "--batch", "100"));

        AtomicLong ok = new AtomicLong();
        long[] latencies = new long[0];
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        List<Thread> workers = new ArrayList<>();

        for (int t = 0; t < threads; t++) {
            final int index = t;
            Thread worker = new Thread(() -> {
                // All consumer threads join the same group so the broker
                // splits the queues between them instead of every thread
                // consuming the full topic.
                DefaultLitePullConsumer consumer = new DefaultLitePullConsumer(group);
                consumer.setNamesrvAddr(namesrv);
                consumer.setConsumerGroup(group);
                consumer.setAutoCommit(false);
                consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
                consumer.setPullBatchSize(batch);
                try {
                    consumer.subscribe(topic, "*");
                    consumer.start();
                    start.await();
                    long deadline = System.currentTimeMillis() + durationMs;
                    while (System.currentTimeMillis() < deadline) {
                        List<MessageExt> messages = consumer.poll(200);
                        ok.addAndGet(messages.size());
                    }
                } catch (Exception ignored) {
                    // counted by missing throughput
                } finally {
                    done.countDown();
                    try {
                        consumer.shutdown();
                    } catch (Exception ignored) {
                        // best effort
                    }
                }
            }, "bench-consumer-" + t);
            workers.add(worker);
            worker.start();
        }

        long begin = System.nanoTime();
        start.countDown();
        done.await();
        long elapsedNs = System.nanoTime() - begin;
        for (Thread worker : workers) {
            worker.join();
        }
        report("consume", namesrv, topic, 0, ok.get(), threads, false, ok.get(), 0, elapsedNs, latencies);
    }

    private static void report(
            String mode,
            String namesrv,
            String topic,
            int size,
            long count,
            int threads,
            boolean async,
            long ok,
            long failed,
            long elapsedNs,
            long[] latencies) {
        long elapsedMs = Math.max(1, elapsedNs / 1_000_000L);
        double tps = ok * 1000.0 / elapsedMs;
        long[] sorted = Arrays.stream(latencies).filter(v -> v > 0).sorted().toArray();
        String p50 = percentile(sorted, 50);
        String p99 = percentile(sorted, 99);
        String p999 = percentile(sorted, 99.9);
        System.out.println("{"
                + "\"mode\":\"" + mode + "\","
                + "\"namesrv\":\"" + namesrv + "\","
                + "\"topic\":\"" + topic + "\","
                + "\"size\":" + size + ","
                + "\"count\":" + count + ","
                + "\"threads\":" + threads + ","
                + "\"async\":" + async + ","
                + "\"ok\":" + ok + ","
                + "\"failed\":" + failed + ","
                + "\"elapsed_ms\":" + elapsedMs + ","
                + "\"tps\":" + Math.round(tps) + ","
                + "\"p50_us\":" + p50 + ","
                + "\"p99_us\":" + p99 + ","
                + "\"p999_us\":" + p999
                + "}");
    }

    private static String percentile(long[] sorted, double p) {
        if (sorted.length == 0) {
            return "null";
        }
        int index = (int) Math.min(sorted.length - 1, Math.floor(sorted.length * p / 100.0));
        Collections.emptyList();
        return Long.toString(sorted[index] / 1000L);
    }
}

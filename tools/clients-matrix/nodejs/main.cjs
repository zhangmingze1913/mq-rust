// RocketMQ 5.x Node.js client smoke test for mq-rust gRPC.
const { Producer, SimpleConsumer } = require('rocketmq-client-nodejs');

function env(key, fallback) {
  return process.env[key] && process.env[key].length > 0 ? process.env[key] : fallback;
}

async function main() {
  const endpoints = process.env.ROCKETMQ_ENDPOINT;
  if (!endpoints) {
    console.error('ROCKETMQ_ENDPOINT is required');
    process.exit(2);
  }
  const topic = env('TOPIC', 'clients-node-topic');
  const group = env('GROUP', 'clients-node-group');
  const count = parseInt(env('COUNT', '100'), 10);
  const sslEnabled = env('NODE_SSL', 'true') === 'true';

  const producer = new Producer({
    endpoints,
    sslEnabled,
    logger: console,
  });
  await producer.startup();

  const start = Date.now();
  for (let i = 0; i < count; i++) {
    await producer.send({
      topic,
      tag: 'node-smoke',
      body: Buffer.from(`node-${i}`),
    });
  }
  const elapsed = Date.now() - start;
  console.log(
    `NODE_SEND ok=${count} failed=0 ms=${elapsed} tps=${Math.floor(
      (count * 1000) / Math.max(1, elapsed),
    )}`,
  );
  await producer.shutdown();

  const consumer = new SimpleConsumer({
    consumerGroup: group,
    endpoints,
    sslEnabled,
    subscriptions: new Map([[topic, '*']]),
  });
  await consumer.startup();

  const seen = new Set();
  let got = 0;
  const deadline = Date.now() + 30000;
  while (got < count && Date.now() < deadline) {
    const messages = await consumer.receive(16);
    for (const message of messages) {
      seen.add(message.body.toString());
      await consumer.ack(message);
      got += 1;
    }
  }
  await consumer.shutdown();
  console.log(`NODE_RECV got=${got} unique=${seen.size} expected=${count}`);
  if (got < count || seen.size < count) {
    process.exit(1);
  }
}

main().catch((error) => {
  console.error('NODE_ERROR', error);
  process.exit(1);
});

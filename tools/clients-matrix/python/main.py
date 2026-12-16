#!/usr/bin/env python3
"""RocketMQ 5.x Python client smoke test for mq-rust gRPC."""
import os
import sys
import time

from rocketmq import (
    ClientConfiguration,
    Credentials,
    FilterExpression,
    Message,
    Producer,
    SimpleConsumer,
)


def env(key, fallback):
    value = os.environ.get(key)
    return value if value else fallback


def main():
    endpoints = os.environ.get("ROCKETMQ_ENDPOINT")
    if not endpoints:
        print("ROCKETMQ_ENDPOINT is required")
        return 2
    topic = env("TOPIC", "clients-py-topic")
    group = env("GROUP", "clients-py-group")
    count = int(env("COUNT", "100"))
    config = ClientConfiguration(endpoints, Credentials())

    producer = Producer(config, (topic,), tls_enable=True)
    producer.startup()
    start = time.time()
    for i in range(count):
        message = Message()
        message.topic = topic
        message.body = f"py-{i}".encode("utf-8")
        message.tag = "py-smoke"
        producer.send(message)
    elapsed = max(0.001, time.time() - start)
    print(
        f"PYTHON_SEND ok={count} failed=0 ms={int(elapsed * 1000)} "
        f"tps={int(count / elapsed)}"
    )
    producer.shutdown()

    consumer = SimpleConsumer(
        config,
        group,
        {topic: FilterExpression()},
        tls_enable=True,
    )
    consumer.startup()
    seen = set()
    got = 0
    deadline = time.time() + 30
    while got < count and time.time() < deadline:
        messages = consumer.receive(16, 20)
        if messages:
            for message in messages:
                seen.add(bytes(message.body).decode("utf-8"))
                consumer.ack(message)
                got += 1
    consumer.shutdown()
    print(f"PYTHON_RECV got={got} unique={len(seen)} expected={count}")
    return 0 if got >= count and len(seen) >= count else 1


if __name__ == "__main__":
    sys.exit(main())

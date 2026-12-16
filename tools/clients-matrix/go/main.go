package main

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"time"

	rmq "github.com/apache/rocketmq-clients/golang/v5"
	"github.com/apache/rocketmq-clients/golang/v5/credentials"
)

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func main() {
	endpoint := os.Getenv("ROCKETMQ_ENDPOINT")
	if endpoint == "" {
		fmt.Println("ROCKETMQ_ENDPOINT is required")
		os.Exit(2)
	}
	topic := env("TOPIC", "clients-go-topic")
	group := env("GROUP", "clients-go-group")
	count, err := strconv.Atoi(env("COUNT", "100"))
	if err != nil {
		panic(err)
	}
	os.Setenv("mq.consoleAppender.enabled", "true")
	rmq.ResetLogger()
	creds := &credentials.SessionCredentials{}

	producer, err := rmq.NewProducer(
		&rmq.Config{Endpoint: endpoint, Credentials: creds},
		rmq.WithTopics(topic),
	)
	if err != nil {
		fmt.Printf("GO_SEND error=%v\n", err)
		os.Exit(1)
	}
	if err := producer.Start(); err != nil {
		fmt.Printf("GO_SEND start_error=%v\n", err)
		os.Exit(1)
	}
	start := time.Now()
	for i := 0; i < count; i++ {
		msg := &rmq.Message{
			Topic: topic,
			Body:  []byte(fmt.Sprintf("go-%d", i)),
		}
		msg.SetKeys("go")
		if _, err := producer.Send(context.TODO(), msg); err != nil {
			fmt.Printf("GO_SEND failed_at=%d error=%v\n", i, err)
			producer.GracefulStop()
			os.Exit(1)
		}
	}
	elapsed := time.Since(start)
	ms := elapsed.Milliseconds()
	if ms < 1 {
		ms = 1
	}
	fmt.Printf("GO_SEND ok=%d failed=0 ms=%d tps=%d\n", count, elapsed.Milliseconds(), int64(count)*1000/ms)
	producer.GracefulStop()

	consumer, err := rmq.NewSimpleConsumer(
		&rmq.Config{Endpoint: endpoint, ConsumerGroup: group, Credentials: creds},
		rmq.WithSimpleAwaitDuration(5*time.Second),
		rmq.WithSimpleSubscriptionExpressions(map[string]*rmq.FilterExpression{topic: rmq.SUB_ALL}),
	)
	if err != nil {
		fmt.Printf("GO_RECV error=%v\n", err)
		os.Exit(1)
	}
	if err := consumer.Start(); err != nil {
		fmt.Printf("GO_RECV start_error=%v\n", err)
		os.Exit(1)
	}
	got := 0
	seen := map[string]bool{}
	deadline := time.Now().Add(30 * time.Second)
	for got < count && time.Now().Before(deadline) {
		mvs, err := consumer.Receive(context.TODO(), 16, 20*time.Second)
		if err != nil {
			fmt.Printf("GO_RECV receive_error=%v\n", err)
			continue
		}
		for _, mv := range mvs {
			seen[string(mv.GetBody())] = true
			if err := consumer.Ack(context.TODO(), mv); err != nil {
				fmt.Printf("GO_RECV ack_error=%v\n", err)
			}
			got++
		}
	}
	consumer.GracefulStop()
	fmt.Printf("GO_RECV got=%d unique=%d expected=%d\n", got, len(seen), count)
	if got < count || len(seen) < count {
		os.Exit(1)
	}
}

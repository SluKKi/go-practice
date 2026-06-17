package main

import (
	"fmt"
	"log"
	"os"
	"time"

	"github.com/SluKKi/go-practice/pkg/sdk"
)

func main() {
	brokerURL := envOrDefault("BROKER_URL", "http://localhost:8080")
	topic := envOrDefault("TOPIC", "orders")
	message := envOrDefault("MESSAGE", fmt.Sprintf("order-%d", time.Now().UnixNano()))

	publisher := sdk.NewPublisher(brokerURL)
	if err := publisher.Publish(topic, message); err != nil {
		log.Fatalf("publish failed: %v", err)
	}

	log.Printf("published to topic %q: %s", topic, message)
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

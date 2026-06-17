package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/SluKKi/go-practice/pkg/sdk"
)

func main() {
	brokerURL := envOrDefault("BROKER_URL", "http://localhost:8080")
	managerURL := envOrDefault("MANAGER_URL", "http://localhost:8081")
	groupID := envOrDefault("GROUP_ID", "default-group")
	topic := envOrDefault("TOPIC", "orders")
	consumerName := envOrDefault("CONSUMER_NAME", "consumer-1")

	consumer := sdk.NewConsumer(brokerURL, managerURL, groupID)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		log.Printf("[%s] subscribing to topic %q in group %q", consumerName, topic, groupID)
		err := consumer.Subscribe(topic, func(msg string) bool {
			log.Printf("[%s] received: %s", consumerName, msg)
			return true
		})
		if err != nil {
			log.Fatalf("[%s] subscribe error: %v", consumerName, err)
		}
	}()

	<-stop
	log.Printf("[%s] shutting down", consumerName)
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

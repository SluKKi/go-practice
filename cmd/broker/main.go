package main

import (
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/SluKKi/go-practice/internal/broker"
)

func main() {
	addr := envOrDefault("BROKER_ADDR", ":8080")
	storageDir := envOrDefault("STORAGE_DIR", "storage")

	storage, err := broker.NewStorage(storageDir)
	if err != nil {
		log.Fatalf("failed to init storage: %v", err)
	}
	defer storage.Close()

	server := broker.NewServer(storage)

	httpServer := &http.Server{
		Addr:    addr,
		Handler: server.Handler(),
	}

	go func() {
		log.Printf("broker listening on %s (storage: %s)", addr, storageDir)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("broker server error: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	log.Println("broker shutting down")
	if err := httpServer.Close(); err != nil {
		log.Printf("broker shutdown error: %v", err)
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

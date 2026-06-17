package main

import (
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/SluKKi/go-practice/internal/manager"
)

func main() {
	addr := envOrDefault("MANAGER_ADDR", ":8081")
	storageDir := envOrDefault("STORAGE_DIR", "storage")

	store, err := manager.NewOffsetStore(storageDir)
	if err != nil {
		log.Fatalf("failed to init offset store: %v", err)
	}

	server := manager.NewServer(store, storageDir)

	httpServer := &http.Server{
		Addr:    addr,
		Handler: server.Handler(),
	}

	go func() {
		log.Printf("manager listening on %s (storage: %s)", addr, storageDir)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("manager server error: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	log.Println("manager shutting down")
	if err := httpServer.Close(); err != nil {
		log.Printf("manager shutdown error: %v", err)
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

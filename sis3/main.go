package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	service := NewTaskService(TextAnalyzer{})
	pool, err := NewWorkerPoolWithTimeout(service, 3, 5, 5*time.Second)
	if err != nil {
		log.Fatal(err)
	}
	api := NewAPI(service, pool)
	addr := ":8080"
	if port := os.Getenv("PORT"); port != "" {
		addr = ":" + port
	}
	server := &http.Server{Addr: addr, Handler: api.Handler(), ReadHeaderTimeout: 5 * time.Second}
	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	serverErr := make(chan error, 1)
	go func() { serverErr <- server.ListenAndServe() }()
	log.Printf("SIS Checkpoint 3 API listening on http://localhost%s", addr)
	select {
	case <-signalCtx.Done():
		log.Println("shutdown signal received")
	case err := <-serverErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("HTTP server error: %v", err)
		}
	}
	api.StopAccepting()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP shutdown: %v", err)
		_ = server.Close()
	}
	if err := pool.ShutdownContext(shutdownCtx); err != nil {
		log.Printf("worker shutdown deadline exceeded: %v (unfinished jobs cannot be guaranteed)", err)
	} else {
		log.Println("all accepted tasks finished; workers stopped")
	}
}

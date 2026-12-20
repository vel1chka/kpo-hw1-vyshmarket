package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"payments-service/internal"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	dbHost := env("DB_HOST", "127.0.0.1")
	dbPort := env("DB_PORT", "5432")
	dbUser := env("DB_USER", "postgres")
	dbPass := env("DB_PASSWORD", "postgres")
	dbName := env("DB_NAME", "payments")
	rmqURL := env("RABBITMQ_URL", "amqp://guest:guest@127.0.0.1:5672/")
	port := env("PORT", "8081")

	store, err := internal.NewStore(ctx, dbHost, dbPort, dbUser, dbPass, dbName)
	if err != nil {
		log.Fatalf("failed to connect to db: %v", err)
	}
	defer store.Close()

	broker, err := internal.NewBroker(rmqURL)
	if err != nil {
		log.Fatalf("failed to connect to rabbitmq: %v", err)
	}
	defer broker.Close()

	svc := internal.NewService(store, broker)

	go svc.PaymentRequestConsumer(ctx)
	go svc.InboxWorker(ctx)
	go svc.OutboxWorker(ctx)

	mux := http.NewServeMux()
	handler := internal.NewHandler(svc)
	mux.HandleFunc("/health", handler.Health)
	mux.HandleFunc("/payments/accounts", handler.HandleAccounts)
	mux.HandleFunc("/payments/accounts/topup", handler.HandleTopup)
	mux.HandleFunc("/payments/accounts/", handler.HandleBalance)

	srv := &http.Server{
		Addr:    ":" + port,
		Handler: mux,
	}

	go func() {
		<-sigCh
		log.Println("shutting down...")
		cancel()
		srv.Close()
	}()

	log.Printf("payments-service listening on :%s", port)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("server error: %v", err)
	}
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func init() {}
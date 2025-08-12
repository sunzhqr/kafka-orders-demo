// cmd/server/main.go
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/joho/godotenv"
	"github.com/sunzhqr/kafka-orders-demo/internal/cache"
	"github.com/sunzhqr/kafka-orders-demo/internal/httpapi"
	"github.com/sunzhqr/kafka-orders-demo/internal/kafkaconsumer"
	"github.com/sunzhqr/kafka-orders-demo/internal/repo"
)

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func splitBrokers(s string) []string {
	raw := strings.Split(s, ",")
	out := make([]string, 0, len(raw))
	for _, b := range raw {
		b = strings.TrimSpace(b)
		if b != "" {
			out = append(out, b)
		}
	}
	// дефолты, если пусто
	if len(out) == 0 {
		out = []string{"localhost:29092", "kafka:9092"}
	}
	return out
}

func main() {
	_ = godotenv.Load() // не фейлим, если файла нет

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	// Config
	pgDSN := getenv("PG_DSN", "postgres://orders:orders@localhost:5432/ordersdb?sslmode=disable")
	httpAddr := getenv("HTTP_ADDR", ":8081")
	kTopic := getenv("KAFKA_TOPIC", "orders")
	kGroup := getenv("KAFKA_GROUP", "orders-svc")
	kBrokers := splitBrokers(getenv("KAFKA_BROKERS", ""))

	log.Printf("Config: HTTP=%s, PG=%s, Kafka[%v], topic=%s, group=%s",
		httpAddr, pgDSN, kBrokers, kTopic, kGroup)

	// PG
	rp, err := repo.New(ctx, pgDSN)
	if err != nil {
		log.Fatal(err)
	}

	// Cache warmup
	c := cache.New()
	if recent, err := rp.LoadRecent(ctx, 100); err == nil {
		c.Warm(recent)
	}

	// HTTP
	api := httpapi.New(c, rp)
	go func() {
		log.Printf("HTTP on %s", httpAddr)
		if err := http.ListenAndServe(httpAddr, api.Handler()); err != nil {
			log.Fatal(err)
		}
	}()

	// Kafka consumer (с ретраями внутри)
	cons := kafkaconsumer.New(kBrokers, kTopic, kGroup, rp, c)
	go func() {
		if err := cons.Run(ctx); err != nil {
			log.Printf("consumer stopped: %v", err)
			stop()
		}
	}()

	<-ctx.Done()
	log.Println("shutting down...")
	time.Sleep(300 * time.Millisecond)
}

// cmd/producer/main.go
package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"strings"
	"time"

	"github.com/joho/godotenv"
	"github.com/segmentio/kafka-go"
)

func splitBrokers(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		out = []string{"localhost:29092"} // дефолт
	}
	return out
}

func main() {
	_ = godotenv.Load()

	brokers := splitBrokers(os.Getenv("KAFKA_BROKERS")) // например: "localhost:29092,kafka:9092"
	topic := os.Getenv("KAFKA_TOPIC")
	if topic == "" {
		topic = "orders"
	}

	log.Printf("Producer brokers: %v, topic: %s", brokers, topic)

	w := &kafka.Writer{
		Addr:     kafka.TCP(brokers...), // ВАЖНО: передаём списком, а не одной строкой
		Topic:    topic,
		Balancer: &kafka.LeastBytes{},
		// Можно добавить таймауты/ретраи при желании
	}
	defer w.Close()

	sample := map[string]any{
		"order_uid":          "b563feb7b2b84b6test",
		"track_number":       "WBILMTESTTRACK",
		"entry":              "WBIL",
		"delivery":           map[string]any{"name": "Test Testov", "phone": "+9720000000", "zip": "2639809", "city": "Kiryat Mozkin", "address": "Ploshad Mira 15", "region": "Kraiot", "email": "test@gmail.com"},
		"payment":            map[string]any{"transaction": "b563feb7b2b84b6test", "request_id": "", "currency": "USD", "provider": "wbpay", "amount": 1817, "payment_dt": 1637907727, "bank": "alpha", "delivery_cost": 1500, "goods_total": 317, "custom_fee": 0},
		"items":              []any{map[string]any{"chrt_id": 9934930, "track_number": "WBILMTESTTRACK", "price": 453, "rid": "ab4219087a764ae0btest", "name": "Mascaras", "sale": 30, "size": "0", "total_price": 317, "nm_id": 2389212, "brand": "Vivienne Sabo", "status": 202}},
		"locale":             "en",
		"internal_signature": "",
		"customer_id":        "test",
		"delivery_service":   "meest",
		"shardkey":           "9",
		"sm_id":              99,
		"date_created":       time.Now().UTC().Format(time.RFC3339),
		"oof_shard":          "1",
	}

	b, _ := json.Marshal(sample)
	if err := w.WriteMessages(context.Background(), kafka.Message{Value: b}); err != nil {
		log.Fatal(err)
	}
	log.Printf("Producer wrote %d bytes", len(b))
}

// internal/kafkaconsumer/consumer.go
package kafkaconsumer

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/sunzhqr/kafka-orders-demo/internal/cache"
	"github.com/sunzhqr/kafka-orders-demo/internal/domain"
	"github.com/sunzhqr/kafka-orders-demo/internal/repo"
)

type Consumer struct {
	r     *kafka.Reader
	repo  *repo.Repo
	cache *cache.Cache
}

func New(brokers []string, topic, group string, rp *repo.Repo, c *cache.Cache) *Consumer {
	log.Printf("Kafka brokers: %v", brokers)
	return &Consumer{
		r: kafka.NewReader(kafka.ReaderConfig{
			Brokers:  brokers,
			Topic:    topic,
			GroupID:  group,
			MinBytes: 1e3,
			MaxBytes: 10e6,
		}),
		repo:  rp,
		cache: c,
	}
}

func (c *Consumer) Run(ctx context.Context) error {
	defer c.r.Close()

	backoff := time.Second
	const maxBackoff = 10 * time.Second

	for {
		m, err := c.r.FetchMessage(ctx)
		if err != nil {
			// временные сетевые/координаторные проблемы — ретрай
			log.Printf("kafka fetch error: %v; retrying in %s...", err, backoff)
			select {
			case <-time.After(backoff):
				if backoff < maxBackoff {
					backoff *= 2
					if backoff > maxBackoff {
						backoff = maxBackoff
					}
				}
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		// сбрасываем backoff на успехе
		backoff = time.Second

		var o domain.Order
		if err := json.Unmarshal(m.Value, &o); err != nil || o.OrderUID == "" {
			log.Printf("skip invalid message: %v uid=%q", err, o.OrderUID)
			_ = c.r.CommitMessages(ctx, m)
			continue
		}

		if err := c.repo.InsertOrder(ctx, o); err != nil {
			log.Printf("db error: %v; will retry later (not committing offset)", err)
			// не коммитим — чтобы перечитать позже
			continue
		}
		c.cache.Set(o)

		if err := c.r.CommitMessages(ctx, m); err != nil {
			log.Printf("commit error: %v; ignoring", err)
		}
	}
}

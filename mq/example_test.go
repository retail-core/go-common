package mq_test

import (
	"context"
	"encoding/json"
	"errors"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/retail-core/go-common/mq"
)

type businessOwnerCreated struct {
	OwnerID   string `json:"ownerId"`
	OwnerName string `json:"ownerName"`
}

// A service that consumes one queue and publishes to one exchange.
func Example() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log := zap.Must(zap.NewProduction())

	client, err := mq.Connect(ctx, mq.Config{
		URL:    "amqp://guest:guest@rabbitmq:5672/",
		Name:   "account-service",
		Logger: log,
	})
	if err != nil {
		log.Fatal("rabbitmq", zap.Error(err))
	}
	defer client.Close()

	events := mq.Exchange{Name: "domain.events"}

	consumer, err := mq.NewConsumer(client, mq.ConsumerConfig{
		Queue: mq.Queue{
			Name:        "account_service_queue",
			Exchange:    events,
			RoutingKeys: []string{"business_owner.created"},
		},
		Handler: func(ctx context.Context, d mq.Delivery) error {
			var e businessOwnerCreated
			if err := json.Unmarshal(d.Body, &e); err != nil {
				return mq.Permanent(err)
			}
			if e.OwnerID == "" {
				return mq.Permanent(errors.New("ownerId is empty"))
			}
			// Create the business. A returned error is retried.
			return nil
		},
	})
	if err != nil {
		log.Fatal("consumer", zap.Error(err))
	}
	go consumer.Run(ctx)

	publisher, err := mq.NewPublisher(client, events)
	if err != nil {
		log.Fatal("publisher", zap.Error(err))
	}
	defer publisher.Close()

	pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := publisher.PublishJSON(pubCtx, "business.created", map[string]string{"businessId": "b-1"}); err != nil {
		log.Error("publish business.created", zap.Error(err))
	}

	<-ctx.Done()
}

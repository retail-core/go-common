package mq

import (
	"context"
	"errors"
	"strings"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/zap"
)

type outcome int

const (
	none outcome = iota
	acked
	deadLettered
	requeued
)

type fakeAcknowledger struct{ got outcome }

func (f *fakeAcknowledger) Ack(uint64, bool) error { f.got = acked; return nil }

func (f *fakeAcknowledger) Nack(_ uint64, _ bool, requeue bool) error {
	if requeue {
		f.got = requeued
	} else {
		f.got = deadLettered
	}
	return nil
}

func (f *fakeAcknowledger) Reject(_ uint64, requeue bool) error { return f.Nack(0, false, requeue) }

func testConsumer(h Handler) *Consumer {
	return &Consumer{
		cfg: ConsumerConfig{Queue: testQueue(), Handler: h, Workers: 1},
		log: zap.NewNop(),
	}
}

func TestHandleSettlesEachOutcome(t *testing.T) {
	tests := []struct {
		name    string
		handler Handler
		want    outcome
	}{
		{"success acks", func(context.Context, Delivery) error { return nil }, acked},
		{"permanent error dead-letters", func(context.Context, Delivery) error { return Permanent(errors.New("bad payload")) }, deadLettered},
		{"other error requeues", func(context.Context, Delivery) error { return errors.New("db down") }, requeued},
		{"panic dead-letters", func(context.Context, Delivery) error { panic("nil map") }, deadLettered},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ack := &fakeAcknowledger{}
			testConsumer(tt.handler).handle(context.Background(), amqp.Delivery{Acknowledger: ack})
			if ack.got != tt.want {
				t.Fatalf("got outcome %d, want %d", ack.got, tt.want)
			}
		})
	}
}

func TestHandleGivesHandlerADeadlineThatSurvivesShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var handlerErr error
	var hasDeadline bool
	c := testConsumer(func(hctx context.Context, _ Delivery) error {
		_, hasDeadline = hctx.Deadline()
		handlerErr = hctx.Err()
		return nil
	})
	c.handle(ctx, amqp.Delivery{Acknowledger: &fakeAcknowledger{}})

	if !hasDeadline {
		t.Fatal("handler context has no deadline")
	}
	if handlerErr != nil {
		t.Fatalf("handler context was cancelled with the parent: %v", handlerErr)
	}
}

func TestNewConsumerValidates(t *testing.T) {
	client := &Client{log: zap.NewNop()}
	noop := func(context.Context, Delivery) error { return nil }

	if _, err := NewConsumer(client, ConsumerConfig{Queue: testQueue()}); err == nil || !strings.Contains(err.Error(), "Handler is required") {
		t.Fatalf("want missing handler error, got %v", err)
	}
	if _, err := NewConsumer(client, ConsumerConfig{Queue: Queue{}, Handler: noop}); err == nil {
		t.Fatal("want invalid queue error, got nil")
	}

	c, err := NewConsumer(client, ConsumerConfig{Queue: testQueue(), Handler: noop})
	if err != nil {
		t.Fatal(err)
	}
	if c.cfg.Workers != 1 {
		t.Fatalf("default workers: got %d, want 1", c.cfg.Workers)
	}
}

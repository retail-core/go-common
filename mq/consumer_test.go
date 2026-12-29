package mq

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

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

type fakeAcknowledger struct {
	got   outcome
	calls int
}

func (f *fakeAcknowledger) Ack(uint64, bool) error { f.got = acked; f.calls++; return nil }

func (f *fakeAcknowledger) Nack(_ uint64, _ bool, requeue bool) error {
	f.calls++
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
		cfg: ConsumerConfig{Queue: testQueue(), Handler: h, Workers: 1, MaxRetryTime: defaultMaxRetryTime},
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

func TestHandleRetriesWithBackoffUntilSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var at []time.Duration
		ack := &fakeAcknowledger{}
		c := testConsumer(func(context.Context, Delivery) error {
			at = append(at, time.Since(start))
			if len(at) < 5 {
				return errors.New("db down")
			}
			return nil
		})
		c.handle(context.Background(), amqp.Delivery{Acknowledger: ack})

		if ack.got != acked || ack.calls != 1 || len(at) != 5 {
			t.Fatalf("outcome %d settled %d times after %d attempts, want one ack after 5", ack.got, ack.calls, len(at))
		}
		for i, full := 1, initialBackoff; i < len(at); i, full = i+1, nextBackoff(full) {
			if gap := at[i] - at[i-1]; gap < full/2 || gap > full {
				t.Errorf("wait %d was %v, want between %v and %v", i, gap, full/2, full)
			}
		}
	})
}

func TestHandleDeadLettersAfterMaxRetryTime(t *testing.T) {
	for _, limit := range []time.Duration{2 * time.Minute, defaultMaxRetryTime} {
		t.Run(limit.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				attempts := 0
				ack := &fakeAcknowledger{}
				c := testConsumer(func(context.Context, Delivery) error {
					attempts++
					return errors.New("always fails")
				})
				c.cfg.MaxRetryTime = limit
				c.handle(context.Background(), amqp.Delivery{Acknowledger: ack})

				if ack.got != deadLettered || ack.calls != 1 {
					t.Fatalf("outcome %d settled %d times, want one dead-letter", ack.got, ack.calls)
				}
				if took := time.Since(start); took > limit || took < limit-maxBackoff {
					t.Fatalf("gave up after %v, want just under %v", took, limit)
				}
				if attempts < 8 {
					t.Fatalf("only %d attempts", attempts)
				}
			})
		})
	}
}

func TestHandleCountsSlowAttemptsTowardsMaxRetryTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		ack := &fakeAcknowledger{}
		c := testConsumer(func(ctx context.Context, _ Delivery) error {
			<-ctx.Done()
			return ctx.Err()
		})
		c.handle(context.Background(), amqp.Delivery{Acknowledger: ack})

		if ack.got != deadLettered {
			t.Fatalf("got outcome %d, want dead-lettered", ack.got)
		}
		if took := time.Since(start); took > defaultMaxRetryTime+handlerTimeout {
			t.Fatalf("held the message for %v", took)
		}
	})
}

func TestHandleStopsRetryingAndRequeuesWhenCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		ack := &fakeAcknowledger{}
		c := testConsumer(func(context.Context, Delivery) error { return errors.New("db down") })

		done := make(chan struct{})
		go func() {
			c.handle(ctx, amqp.Delivery{Acknowledger: ack})
			close(done)
		}()
		time.Sleep(time.Minute)
		synctest.Wait()

		start := time.Now()
		cancel()
		<-done
		if ack.got != requeued || ack.calls != 1 {
			t.Fatalf("outcome %d settled %d times, want one requeue", ack.got, ack.calls)
		}
		if took := time.Since(start); took != 0 {
			t.Fatalf("shutdown waited %v for the retry", took)
		}
	})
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
	if c.cfg.MaxRetryTime != defaultMaxRetryTime {
		t.Fatalf("default max retry time: got %v, want %v", c.cfg.MaxRetryTime, defaultMaxRetryTime)
	}

	for _, bad := range []time.Duration{-time.Second, maxRetryTimeLimit + time.Second} {
		if _, err := NewConsumer(client, ConsumerConfig{Queue: testQueue(), Handler: noop, MaxRetryTime: bad}); err == nil {
			t.Fatalf("max retry time %v was accepted", bad)
		}
	}
}

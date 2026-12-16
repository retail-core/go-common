package mq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/zap"
)

const (
	handlerTimeout = 30 * time.Second
	retryDelay     = 3 * time.Second
)

// ErrPermanent marks a message that can never succeed, such as a malformed payload.
// Permanent failures go to the dead-letter queue; any other error is retried.
var ErrPermanent = errors.New("mq: permanent failure")

func Permanent(err error) error { return fmt.Errorf("%w: %w", ErrPermanent, err) }

type Delivery = amqp.Delivery

// Handler processes one message. Return nil to ack, Permanent(err) to dead-letter,
// or any other error to retry.
type Handler func(ctx context.Context, d Delivery) error

type ConsumerConfig struct {
	Queue   Queue
	Handler Handler
	// Workers is how many messages are processed at once. Defaults to 1, which preserves order.
	Workers int
}

type Consumer struct {
	client     *Client
	cfg        ConsumerConfig
	log        *zap.Logger
	retryDelay time.Duration
	consuming  atomic.Bool
}

func NewConsumer(c *Client, cfg ConsumerConfig) (*Consumer, error) {
	if err := cfg.Queue.validate(); err != nil {
		return nil, err
	}
	if cfg.Handler == nil {
		return nil, errors.New("mq: ConsumerConfig.Handler is required")
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 1
	}
	return &Consumer{
		client:     c,
		cfg:        cfg,
		log:        c.log.With(zap.String("queue", cfg.Queue.Name)),
		retryDelay: retryDelay,
	}, nil
}

// Healthy reports whether the consumer is currently receiving messages.
func (c *Consumer) Healthy() bool { return c.consuming.Load() }

// Run blocks until ctx is cancelled, restarting the consumer whenever its channel
// or connection drops. Each restart re-declares the queue and its bindings.
func (c *Consumer) Run(ctx context.Context) {
	backoff := initialBackoff
	for ctx.Err() == nil {
		started, err := c.session(ctx)
		if started {
			backoff = initialBackoff
		}
		if ctx.Err() != nil {
			break
		}

		wait := jitter(backoff)
		c.log.Warn("consumer stopped, restarting", zap.Error(err), zap.Duration("retry_in", wait))
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
		backoff = nextBackoff(backoff)
	}
	c.log.Info("consumer stopped")
}

// session declares the topology and consumes until the channel closes or ctx is cancelled.
func (c *Consumer) session(ctx context.Context) (started bool, err error) {
	ch, err := c.client.Channel()
	if err != nil {
		return false, err
	}
	defer ch.Close()

	if err := declareQueue(ch, c.cfg.Queue, c.client.cfg.DeadLetterExchange); err != nil {
		return false, err
	}
	if err := ch.Qos(c.cfg.Workers, 0, false); err != nil {
		return false, fmt.Errorf("mq: set qos: %w", err)
	}

	tag := c.client.cfg.Name + "." + c.cfg.Queue.Name
	deliveries, err := ch.Consume(c.cfg.Queue.Name, tag, false, false, false, false, nil)
	if err != nil {
		return false, fmt.Errorf("mq: consume %s: %w", c.cfg.Queue.Name, err)
	}

	c.consuming.Store(true)
	defer c.consuming.Store(false)
	c.log.Info("consumer started", zap.Int("workers", c.cfg.Workers))

	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			// Stop new deliveries; messages already received still finish and are acked.
			_ = ch.Cancel(tag, false)
		case <-stop:
		}
	}()

	var wg sync.WaitGroup
	for range c.cfg.Workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for d := range deliveries {
				c.handle(ctx, d)
			}
		}()
	}
	wg.Wait()

	if ctx.Err() != nil {
		return true, nil
	}
	return true, errors.New("mq: delivery channel closed")
}

func (c *Consumer) handle(ctx context.Context, d Delivery) {
	// In-flight messages finish even during shutdown, so detach from ctx cancellation.
	hctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), handlerTimeout)
	defer cancel()

	log := c.log.With(
		zap.String("message_id", d.MessageId),
		zap.String("routing_key", d.RoutingKey),
		zap.Bool("redelivered", d.Redelivered),
	)

	err := c.safeHandle(hctx, d)
	switch {
	case err == nil:
		if e := d.Ack(false); e != nil {
			log.Error("ack failed", zap.Error(e))
		}

	case errors.Is(err, ErrPermanent):
		log.Error("message sent to dead-letter queue", zap.Error(err))
		if e := d.Nack(false, false); e != nil {
			log.Error("nack failed", zap.Error(e))
		}

	default:
		log.Warn("message failed, will retry", zap.Error(err))
		// Pause so a failing message doesn't spin; skipped during shutdown.
		select {
		case <-ctx.Done():
		case <-time.After(c.retryDelay):
		}
		if e := d.Nack(false, true); e != nil {
			log.Error("nack failed", zap.Error(e))
		}
	}
}

// safeHandle turns a handler panic into a permanent failure instead of crashing the service.
func (c *Consumer) safeHandle(ctx context.Context, d Delivery) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = Permanent(fmt.Errorf("panic in handler: %v", r))
		}
	}()
	return c.cfg.Handler(ctx, d)
}

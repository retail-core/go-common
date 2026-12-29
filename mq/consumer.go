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

	defaultMaxRetryTime = 10 * time.Minute
	// RabbitMQ closes the channel when a message stays unacked for 30 minutes (its
	// default consumer_timeout), so retrying has to end well before that.
	maxRetryTimeLimit = 25 * time.Minute
)

// ErrPermanent marks a message that can never succeed, such as a malformed payload.
// Permanent failures go to the dead-letter queue at once; any other error is retried first.
var ErrPermanent = errors.New("mq: permanent failure")

func Permanent(err error) error { return fmt.Errorf("%w: %w", ErrPermanent, err) }

type Delivery = amqp.Delivery

// Handler processes one message. Return nil to ack, Permanent(err) to dead-letter,
// or any other error to retry until ConsumerConfig.MaxRetryTime runs out.
type Handler func(ctx context.Context, d Delivery) error

type ConsumerConfig struct {
	Queue   Queue
	Handler Handler
	// Workers is how many messages are processed at once. Defaults to 1, which preserves order.
	Workers int
	// MaxRetryTime is how long a failing message is retried before it is dead-lettered.
	// Its worker waits with it, which keeps messages in order. Defaults to 10 minutes.
	MaxRetryTime time.Duration
}

type Consumer struct {
	client    *Client
	cfg       ConsumerConfig
	log       *zap.Logger
	consuming atomic.Bool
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
	if cfg.MaxRetryTime == 0 {
		cfg.MaxRetryTime = defaultMaxRetryTime
	}
	if cfg.MaxRetryTime < 0 || cfg.MaxRetryTime > maxRetryTimeLimit {
		return nil, fmt.Errorf("mq: ConsumerConfig.MaxRetryTime must be between 0 and %v, got %v", maxRetryTimeLimit, cfg.MaxRetryTime)
	}
	return &Consumer{
		client: c,
		cfg:    cfg,
		log:    c.log.With(zap.String("queue", cfg.Queue.Name)),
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

	// Retrying ends on shutdown, and when the channel is lost: RabbitMQ then redelivers
	// the message, so a worker still waiting would only delay the restart.
	retryCtx, stopRetrying := context.WithCancel(ctx)
	defer stopRetrying()
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	go func() {
		select {
		case <-ctx.Done():
			// Stop new deliveries; messages already received still finish and are acked.
			_ = ch.Cancel(tag, false)
		case <-closed:
			stopRetrying()
		case <-retryCtx.Done():
		}
	}()

	var wg sync.WaitGroup
	for range c.cfg.Workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for d := range deliveries {
				c.handle(retryCtx, d)
			}
		}()
	}
	wg.Wait()

	if ctx.Err() != nil {
		return true, nil
	}
	return true, errors.New("mq: delivery channel closed")
}

// handle runs the handler until d succeeds, fails permanently or has been retried for
// MaxRetryTime, then settles it. Cancelling ctx stops the retrying and requeues d.
func (c *Consumer) handle(ctx context.Context, d Delivery) {
	log := c.log.With(
		zap.String("message_id", d.MessageId),
		zap.String("routing_key", d.RoutingKey),
		zap.Bool("redelivered", d.Redelivered),
	)

	start := time.Now()
	backoff := initialBackoff
	for attempt := 1; ; attempt++ {
		err := c.attempt(ctx, d)
		if err == nil {
			if e := d.Ack(false); e != nil {
				log.Error("ack failed", zap.Error(e))
			}
			return
		}
		if errors.Is(err, ErrPermanent) {
			log.Error("message sent to dead-letter queue", zap.Error(err), zap.Int("attempt", attempt))
			c.nack(log, d, false)
			return
		}

		wait := jitter(backoff)
		if time.Since(start)+wait > c.cfg.MaxRetryTime {
			log.Error("message still failing, sent to dead-letter queue",
				zap.Error(err), zap.Int("attempt", attempt), zap.Duration("retried_for", time.Since(start)))
			c.nack(log, d, false)
			return
		}

		log.Warn("message failed, will retry",
			zap.Error(err), zap.Int("attempt", attempt), zap.Duration("retry_in", wait))
		select {
		case <-ctx.Done():
			c.nack(log, d, true)
			return
		case <-time.After(wait):
		}
		backoff = nextBackoff(backoff)
	}
}

func (c *Consumer) attempt(ctx context.Context, d Delivery) error {
	// In-flight messages finish even during shutdown, so detach from ctx cancellation.
	hctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), handlerTimeout)
	defer cancel()
	return c.safeHandle(hctx, d)
}

func (c *Consumer) nack(log *zap.Logger, d Delivery, requeue bool) {
	// On a closed channel there is nothing to nack: RabbitMQ has already requeued the message.
	if err := d.Nack(false, requeue); err != nil && !errors.Is(err, amqp.ErrClosed) {
		log.Error("nack failed", zap.Error(err))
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

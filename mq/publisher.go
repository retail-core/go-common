package mq

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/zap"
)

var (
	// ErrUnroutable means RabbitMQ accepted the message but no queue is bound for its
	// routing key, so it would have been dropped. Retrying won't help.
	ErrUnroutable = errors.New("mq: message unroutable, no queue is bound for it")
	ErrNacked     = errors.New("mq: message nacked by broker")
)

const publishRetryStart = 200 * time.Millisecond

type Message struct {
	RoutingKey string
	Body       []byte
	// MessageID defaults to a random ID. Set your own to make retried messages
	// recognisable as duplicates downstream.
	MessageID string
	// ContentType defaults to "application/json".
	ContentType string
	Headers     amqp.Table
}

// Publisher publishes to one exchange with publisher confirms.
// It is safe for concurrent use; publishes are sent one at a time.
type Publisher struct {
	client   *Client
	exchange Exchange
	log      *zap.Logger

	mu      sync.Mutex
	ch      *amqp.Channel
	returns chan amqp.Return
}

func NewPublisher(c *Client, ex Exchange) (*Publisher, error) {
	if err := ex.validate(); err != nil {
		return nil, err
	}
	return &Publisher{
		client:   c,
		exchange: ex,
		log:      c.log.With(zap.String("exchange", ex.Name)),
	}, nil
}

func (p *Publisher) PublishJSON(ctx context.Context, routingKey string, v any) error {
	body, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("mq: marshal %s: %w", routingKey, err)
	}
	return p.Publish(ctx, Message{RoutingKey: routingKey, Body: body})
}

// Publish returns only once RabbitMQ has stored m in at least one queue.
// It retries through reconnects until ctx is done, so always pass a ctx with a deadline.
// A retry after a timeout can deliver m twice; consumers must tolerate duplicates.
func (p *Publisher) Publish(ctx context.Context, m Message) error {
	if m.RoutingKey == "" {
		return errors.New("mq: routing key is required")
	}
	if m.MessageID == "" {
		m.MessageID = newMessageID()
	}
	if m.ContentType == "" {
		m.ContentType = "application/json"
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	backoff := publishRetryStart
	for {
		err := p.publishOnce(ctx, m)
		if err == nil || errors.Is(err, ErrUnroutable) {
			return err
		}
		p.resetChannel()

		wait := jitter(backoff)
		p.log.Warn("publish failed, retrying",
			zap.String("routing_key", m.RoutingKey), zap.Error(err), zap.Duration("retry_in", wait))

		select {
		case <-ctx.Done():
			return fmt.Errorf("mq: publish %s: %w", m.RoutingKey, errors.Join(ctx.Err(), err))
		case <-time.After(wait):
		}
		backoff = nextBackoff(backoff)
	}
}

func (p *Publisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.resetChannel()
	return nil
}

func (p *Publisher) publishOnce(ctx context.Context, m Message) error {
	if err := p.ensureChannel(); err != nil {
		return err
	}

	dc, err := p.ch.PublishWithDeferredConfirmWithContext(ctx, p.exchange.Name, m.RoutingKey,
		true, // mandatory: RabbitMQ returns the message if no queue is bound, instead of dropping it
		false,
		amqp.Publishing{
			ContentType:  m.ContentType,
			DeliveryMode: amqp.Persistent,
			MessageId:    m.MessageID,
			Timestamp:    time.Now().UTC(),
			AppId:        p.client.cfg.Name,
			Headers:      m.Headers,
			Body:         m.Body,
		})
	if err != nil {
		return err
	}

	acked, err := dc.WaitContext(ctx)
	if err != nil {
		return err
	}
	// RabbitMQ sends a return before the confirm, so by now it is already buffered.
	if p.wasReturned(m.MessageID) {
		return fmt.Errorf("%w: %s/%s", ErrUnroutable, p.exchange.Name, m.RoutingKey)
	}
	if !acked {
		return ErrNacked
	}
	return nil
}

func (p *Publisher) wasReturned(messageID string) bool {
	returned := false
	for {
		select {
		case r := <-p.returns:
			if r.MessageId == messageID {
				returned = true
			}
		default:
			return returned
		}
	}
}

// ensureChannel opens a confirm-mode channel and declares the exchange on first use
// and after any failure, so a reconnect also restores the exchange.
func (p *Publisher) ensureChannel() error {
	if p.ch != nil && !p.ch.IsClosed() {
		return nil
	}

	ch, err := p.client.Channel()
	if err != nil {
		return err
	}
	if err := declareExchange(ch, p.exchange); err != nil {
		_ = ch.Close()
		return err
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		return fmt.Errorf("mq: enable confirms: %w", err)
	}

	p.returns = ch.NotifyReturn(make(chan amqp.Return, 16))
	p.ch = ch
	return nil
}

func (p *Publisher) resetChannel() {
	if p.ch != nil {
		_ = p.ch.Close()
	}
	p.ch = nil
}

func newMessageID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

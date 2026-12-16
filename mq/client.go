package mq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/zap"
)

var ErrNotConnected = errors.New("mq: not connected")

const (
	defaultStartupTimeout = 30 * time.Second
	heartbeat             = 10 * time.Second
)

type Config struct {
	URL string
	// Name identifies this connection in the RabbitMQ management UI, e.g. "account-service".
	Name   string
	Logger *zap.Logger
	// StartupTimeout bounds how long Connect keeps retrying. Defaults to 30s.
	StartupTimeout time.Duration
	// DeadLetterExchange receives messages that fail permanently. Defaults to "<Name>.dlx".
	DeadLetterExchange string
}

// Client owns one RabbitMQ connection and keeps it alive until Close.
// Consumers and publishers open their own channels from it.
type Client struct {
	cfg Config
	log *zap.Logger

	mu   sync.RWMutex
	conn *amqp.Connection

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// Connect retries until StartupTimeout, then returns an error so the service
// exits and its restart policy takes over. After startup, reconnects never give up.
func Connect(ctx context.Context, cfg Config) (*Client, error) {
	if cfg.URL == "" {
		return nil, errors.New("mq: Config.URL is required")
	}
	if cfg.Name == "" {
		return nil, errors.New("mq: Config.Name is required")
	}
	if cfg.Logger == nil {
		cfg.Logger = zap.NewNop()
	}
	if cfg.StartupTimeout <= 0 {
		cfg.StartupTimeout = defaultStartupTimeout
	}
	if cfg.DeadLetterExchange == "" {
		cfg.DeadLetterExchange = cfg.Name + ".dlx"
	}

	c := &Client{cfg: cfg, log: cfg.Logger.With(zap.String("component", "mq"))}
	c.ctx, c.cancel = context.WithCancel(context.Background())

	startCtx, cancel := context.WithTimeout(ctx, cfg.StartupTimeout)
	defer cancel()

	conn, err := c.dialWithRetry(startCtx)
	if err != nil {
		c.cancel()
		return nil, err
	}
	c.conn = conn

	c.wg.Add(1)
	go c.watch(conn)

	c.log.Info("rabbitmq connected", zap.String("name", cfg.Name))
	return c, nil
}

// Channel opens a new channel on the current connection.
// It returns ErrNotConnected while a reconnect is in progress; callers retry.
func (c *Client) Channel() (*amqp.Channel, error) {
	c.mu.RLock()
	conn := c.conn
	c.mu.RUnlock()

	if conn == nil || conn.IsClosed() {
		return nil, ErrNotConnected
	}
	return conn.Channel()
}

func (c *Client) Healthy() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.conn != nil && !c.conn.IsClosed()
}

func (c *Client) Close() error {
	c.cancel()
	c.wg.Wait()

	c.mu.RLock()
	conn := c.conn
	c.mu.RUnlock()

	if conn != nil && !conn.IsClosed() {
		return conn.Close()
	}
	return nil
}

func (c *Client) watch(conn *amqp.Connection) {
	defer c.wg.Done()

	for {
		select {
		case <-c.ctx.Done():
			return
		case amqpErr := <-conn.NotifyClose(make(chan *amqp.Error, 1)):
			if c.ctx.Err() != nil {
				return
			}
			// A nil error means the channel was closed without a reason, which also
			// happens when the connection died before NotifyClose was registered.
			// Unless Close was called, that is still a lost connection.
			var reason error = errors.New("connection closed")
			if amqpErr != nil {
				reason = amqpErr
			}
			c.log.Warn("rabbitmq connection lost, reconnecting", zap.Error(reason))
		}

		newConn, err := c.dialWithRetry(c.ctx)
		if err != nil {
			return
		}

		c.mu.Lock()
		if c.ctx.Err() != nil {
			c.mu.Unlock()
			_ = newConn.Close()
			return
		}
		c.conn = newConn
		c.mu.Unlock()

		c.log.Info("rabbitmq reconnected")
		conn = newConn
	}
}

func (c *Client) dialWithRetry(ctx context.Context) (*amqp.Connection, error) {
	backoff := initialBackoff
	for {
		conn, err := c.dial()
		if err == nil {
			return conn, nil
		}

		wait := jitter(backoff)
		c.log.Warn("rabbitmq connect failed, retrying", zap.Error(err), zap.Duration("retry_in", wait))

		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("mq: connect: %w", err)
		case <-time.After(wait):
		}
		backoff = nextBackoff(backoff)
	}
}

func (c *Client) dial() (*amqp.Connection, error) {
	props := amqp.NewConnectionProperties()
	props.SetClientConnectionName(c.cfg.Name)

	return amqp.DialConfig(c.cfg.URL, amqp.Config{
		Heartbeat:  heartbeat,
		Locale:     "en_US",
		Properties: props,
	})
}

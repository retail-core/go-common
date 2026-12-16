package mq

import (
	"errors"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Exchange struct {
	Name string
	// Kind is "topic", "direct", "fanout" or "headers". Defaults to "topic".
	Kind string
}

// Queue is a durable queue bound to one exchange. Every Queue gets a
// "<name>.dlq" dead-letter queue for messages that fail permanently.
type Queue struct {
	Name        string
	Exchange    Exchange
	RoutingKeys []string
}

func (e Exchange) kind() string {
	if e.Kind == "" {
		return amqp.ExchangeTopic
	}
	return e.Kind
}

func (e Exchange) validate() error {
	if e.Name == "" {
		return errors.New("mq: exchange name is required")
	}
	return nil
}

func (q Queue) deadLetterName() string { return q.Name + ".dlq" }

func (q Queue) validate() error {
	if q.Name == "" {
		return errors.New("mq: queue name is required")
	}
	if err := q.Exchange.validate(); err != nil {
		return fmt.Errorf("queue %s: %w", q.Name, err)
	}
	if len(q.RoutingKeys) == 0 {
		return fmt.Errorf("mq: queue %s: at least one routing key is required", q.Name)
	}
	return nil
}

// declarer is the part of *amqp.Channel that declares topology, so it can be faked in tests.
type declarer interface {
	ExchangeDeclare(name, kind string, durable, autoDelete, internal, noWait bool, args amqp.Table) error
	QueueDeclare(name string, durable, autoDelete, exclusive, noWait bool, args amqp.Table) (amqp.Queue, error)
	QueueBind(name, key, exchange string, noWait bool, args amqp.Table) error
}

func declareExchange(ch declarer, e Exchange) error {
	if err := ch.ExchangeDeclare(e.Name, e.kind(), true, false, false, false, nil); err != nil {
		return fmt.Errorf("mq: declare exchange %s: %w", e.Name, err)
	}
	return nil
}

// declareQueue declares q, its exchange, its dead-letter queue and every binding.
// Declarations are idempotent, so this runs on every (re)connect and rebuilds
// anything RabbitMQ lost.
func declareQueue(ch declarer, q Queue, dlx string) error {
	if err := declareExchange(ch, q.Exchange); err != nil {
		return err
	}
	if err := declareExchange(ch, Exchange{Name: dlx, Kind: amqp.ExchangeDirect}); err != nil {
		return err
	}

	dlq := q.deadLetterName()
	if _, err := ch.QueueDeclare(dlq, true, false, false, false, nil); err != nil {
		return fmt.Errorf("mq: declare queue %s: %w", dlq, err)
	}
	if err := ch.QueueBind(dlq, dlq, dlx, false, nil); err != nil {
		return fmt.Errorf("mq: bind queue %s: %w", dlq, err)
	}

	args := amqp.Table{
		"x-dead-letter-exchange":    dlx,
		"x-dead-letter-routing-key": dlq,
	}
	if _, err := ch.QueueDeclare(q.Name, true, false, false, false, args); err != nil {
		return fmt.Errorf("mq: declare queue %s: %w", q.Name, err)
	}
	for _, key := range q.RoutingKeys {
		if err := ch.QueueBind(q.Name, key, q.Exchange.Name, false, nil); err != nil {
			return fmt.Errorf("mq: bind queue %s to %s/%s: %w", q.Name, q.Exchange.Name, key, err)
		}
	}
	return nil
}

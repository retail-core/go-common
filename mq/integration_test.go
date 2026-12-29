//go:build integration

package mq

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os/exec"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/zap/zaptest"
)

const brokerImage = "rabbitmq:3.13.7"

// broker is a throwaway RabbitMQ container, removed when the test ends.
type broker struct {
	t    *testing.T
	name string
	url  string
}

func startBroker(t *testing.T) *broker {
	t.Helper()

	// A fixed host port, so the client's URL stays valid across container restarts.
	port := freePort(t)
	name := "mq-test-" + newMessageID()[:8]

	docker(t, "run", "-d", "--name", name, "--hostname", name,
		"-p", fmt.Sprintf("127.0.0.1:%d:5672", port), brokerImage)
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", name).Run() })

	b := &broker{t: t, name: name, url: fmt.Sprintf("amqp://guest:guest@127.0.0.1:%d/", port)}
	b.waitReady()
	return b
}

func (b *broker) waitReady() {
	b.t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		if conn, err := amqp.Dial(b.url); err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	b.t.Fatal("rabbitmq did not become ready")
}

func (b *broker) restart() {
	b.t.Helper()
	docker(b.t, "restart", b.name)
	b.waitReady()
}

// wipe deletes every queue, exchange and binding, like the Dec 2026 incident.
func (b *broker) wipe() {
	b.t.Helper()
	for _, cmd := range []string{"stop_app", "reset", "start_app"} {
		docker(b.t, "exec", b.name, "rabbitmqctl", cmd)
	}
	b.waitReady()
}

func (b *broker) messagesIn(queue string) int {
	b.t.Helper()
	conn, err := amqp.Dial(b.url)
	if err != nil {
		b.t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		b.t.Fatal(err)
	}
	defer ch.Close()

	q, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil)
	if err != nil {
		return -1
	}
	return q.Messages
}

func docker(t *testing.T, args ...string) {
	t.Helper()
	if out, err := exec.Command("docker", args...).CombinedOutput(); err != nil {
		t.Fatalf("docker %v: %v\n%s", args, err, out)
	}
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func connect(t *testing.T, b *broker) *Client {
	t.Helper()
	c, err := Connect(context.Background(), Config{
		URL:    b.url,
		Name:   "mq-integration-test",
		Logger: zaptest.NewLogger(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func runConsumer(t *testing.T, c *Client, q Queue, h Handler) *Consumer {
	t.Helper()
	return runConsumerWith(t, c, ConsumerConfig{Queue: q, Handler: h})
}

func runConsumerWith(t *testing.T, c *Client, cfg ConsumerConfig) *Consumer {
	t.Helper()
	cons, err := NewConsumer(c, cfg)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		cons.Run(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	eventually(t, 30*time.Second, "consumer to start", cons.Healthy)
	return cons
}

func newPublisher(t *testing.T, c *Client, ex Exchange) *Publisher {
	t.Helper()
	p, err := NewPublisher(c, ex)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

// publishEventually retries until the message is routed, which after a wipe
// only happens once the consumer has re-declared its queue.
func publishEventually(t *testing.T, p *Publisher, key, body string) {
	t.Helper()
	eventually(t, 60*time.Second, "publish to be routed", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return p.Publish(ctx, Message{RoutingKey: key, Body: []byte(body)}) == nil
	})
}

func expectBody(t *testing.T, got <-chan string, want string) {
	t.Helper()
	select {
	case body := <-got:
		if body != want {
			t.Fatalf("got body %q, want %q", body, want)
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("message %q never arrived", want)
	}
}

func eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, what)
}

func testTopology(name string) Queue {
	return Queue{
		Name:        "it." + name,
		Exchange:    Exchange{Name: "it.events"},
		RoutingKeys: []string{"thing." + name},
	}
}

func TestIntegrationPublishAndConsume(t *testing.T) {
	b := startBroker(t)
	c := connect(t, b)
	q := testTopology("roundtrip")

	got := make(chan string, 1)
	runConsumer(t, c, q, func(_ context.Context, d Delivery) error {
		got <- string(d.Body)
		return nil
	})

	publishEventually(t, newPublisher(t, c, q.Exchange), q.RoutingKeys[0], `{"id":1}`)
	expectBody(t, got, `{"id":1}`)
}

func TestIntegrationUnroutableIsAnError(t *testing.T) {
	b := startBroker(t)
	c := connect(t, b)
	p := newPublisher(t, c, Exchange{Name: "it.events"})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := p.Publish(ctx, Message{RoutingKey: "nobody.listens", Body: []byte("{}")})
	if !errors.Is(err, ErrUnroutable) {
		t.Fatalf("got %v, want ErrUnroutable", err)
	}
}

func TestIntegrationPermanentFailureIsDeadLettered(t *testing.T) {
	b := startBroker(t)
	c := connect(t, b)
	q := testTopology("poison")

	runConsumer(t, c, q, func(context.Context, Delivery) error {
		return Permanent(errors.New("bad payload"))
	})
	publishEventually(t, newPublisher(t, c, q.Exchange), q.RoutingKeys[0], `not json`)

	eventually(t, 30*time.Second, "message in dead-letter queue", func() bool {
		return b.messagesIn(q.deadLetterName()) == 1
	})
}

func TestIntegrationRecoversFromBrokerRestart(t *testing.T) {
	b := startBroker(t)
	c := connect(t, b)
	q := testTopology("restart")

	got := make(chan string, 1)
	cons := runConsumer(t, c, q, func(_ context.Context, d Delivery) error {
		got <- string(d.Body)
		return nil
	})
	p := newPublisher(t, c, q.Exchange)

	b.restart()

	eventually(t, 60*time.Second, "client to reconnect", c.Healthy)
	eventually(t, 60*time.Second, "consumer to restart", cons.Healthy)
	publishEventually(t, p, q.RoutingKeys[0], `after restart`)
	expectBody(t, got, `after restart`)
}

func TestIntegrationRebuildsTopologyAfterBrokerWipe(t *testing.T) {
	b := startBroker(t)
	c := connect(t, b)
	q := testTopology("wipe")

	got := make(chan string, 1)
	cons := runConsumer(t, c, q, func(_ context.Context, d Delivery) error {
		got <- string(d.Body)
		return nil
	})
	p := newPublisher(t, c, q.Exchange)

	b.wipe()

	eventually(t, 60*time.Second, "consumer to restart", cons.Healthy)
	eventually(t, 30*time.Second, "queue to be re-declared", func() bool {
		return b.messagesIn(q.Name) >= 0 && b.messagesIn(q.deadLetterName()) >= 0
	})
	publishEventually(t, p, q.RoutingKeys[0], `after wipe`)
	expectBody(t, got, `after wipe`)
}

func TestIntegrationFailingMessageIsDeadLetteredAndNextOneRuns(t *testing.T) {
	b := startBroker(t)
	c := connect(t, b)
	q := testTopology("exhausted")

	got := make(chan string, 1)
	runConsumerWith(t, c, ConsumerConfig{
		Queue:        q,
		MaxRetryTime: 5 * time.Second,
		Handler: func(_ context.Context, d Delivery) error {
			if string(d.Body) == "stuck" {
				return errors.New("always fails")
			}
			got <- string(d.Body)
			return nil
		},
	})
	p := newPublisher(t, c, q.Exchange)
	publishEventually(t, p, q.RoutingKeys[0], "stuck")
	publishEventually(t, p, q.RoutingKeys[0], "next")

	expectBody(t, got, "next")
	eventually(t, 10*time.Second, "message in dead-letter queue", func() bool {
		return b.messagesIn(q.deadLetterName()) == 1
	})
}

// A worker waiting to retry must not hold up the reconnect, and the message must survive.
func TestIntegrationRetryingMessageSurvivesLostConnection(t *testing.T) {
	b := startBroker(t)
	c := connect(t, b)
	q := testTopology("retry-lost-connection")

	attempts := make(chan bool, 100)
	runConsumer(t, c, q, func(_ context.Context, d Delivery) error {
		attempts <- d.Redelivered
		if d.Redelivered {
			return nil
		}
		return errors.New("db down")
	})
	publishEventually(t, newPublisher(t, c, q.Exchange), q.RoutingKeys[0], "keep me")

	// After the sixth attempt the worker waits at least 15s.
	for range 6 {
		<-attempts
	}
	docker(t, "exec", b.name, "rabbitmqctl", "close_all_connections", "test")

	select {
	case redelivered := <-attempts:
		if !redelivered {
			t.Fatal("the old worker kept retrying after its connection was lost")
		}
	case <-time.After(12 * time.Second):
		t.Fatal("message was not redelivered while the old worker waited")
	}
	if n := b.messagesIn(q.deadLetterName()); n != 0 {
		t.Fatalf("%d messages dead-lettered, want 0", n)
	}
}

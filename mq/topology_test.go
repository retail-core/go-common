package mq

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

type fakeDeclarer struct {
	calls  []string
	args   map[string]amqp.Table
	failOn string
}

func (f *fakeDeclarer) record(call string) error {
	f.calls = append(f.calls, call)
	if f.failOn != "" && strings.HasPrefix(call, f.failOn) {
		return errors.New("boom")
	}
	return nil
}

func (f *fakeDeclarer) ExchangeDeclare(name, kind string, durable, autoDelete, internal, noWait bool, args amqp.Table) error {
	return f.record("exchange " + name + " " + kind)
}

func (f *fakeDeclarer) QueueDeclare(name string, durable, autoDelete, exclusive, noWait bool, args amqp.Table) (amqp.Queue, error) {
	if f.args == nil {
		f.args = map[string]amqp.Table{}
	}
	f.args[name] = args
	return amqp.Queue{Name: name}, f.record("queue " + name)
}

func (f *fakeDeclarer) QueueBind(name, key, exchange string, noWait bool, args amqp.Table) error {
	return f.record("bind " + name + " " + exchange + "/" + key)
}

func testQueue() Queue {
	return Queue{
		Name:        "account_service_queue",
		Exchange:    Exchange{Name: "domain.events"},
		RoutingKeys: []string{"business_owner.created", "staff.verified"},
	}
}

func TestDeclareQueueDeclaresEverythingInOrder(t *testing.T) {
	f := &fakeDeclarer{}
	if err := declareQueue(f, testQueue(), "account-service.dlx"); err != nil {
		t.Fatal(err)
	}

	want := []string{
		"exchange domain.events topic",
		"exchange account-service.dlx direct",
		"queue account_service_queue.dlq",
		"bind account_service_queue.dlq account-service.dlx/account_service_queue.dlq",
		"queue account_service_queue",
		"bind account_service_queue domain.events/business_owner.created",
		"bind account_service_queue domain.events/staff.verified",
	}
	if !reflect.DeepEqual(f.calls, want) {
		t.Fatalf("calls:\n got %q\nwant %q", f.calls, want)
	}

	wantArgs := amqp.Table{
		"x-dead-letter-exchange":    "account-service.dlx",
		"x-dead-letter-routing-key": "account_service_queue.dlq",
	}
	if !reflect.DeepEqual(f.args["account_service_queue"], wantArgs) {
		t.Fatalf("queue args: got %v, want %v", f.args["account_service_queue"], wantArgs)
	}
}

func TestDeclareQueueStopsAtFirstError(t *testing.T) {
	f := &fakeDeclarer{failOn: "queue account_service_queue.dlq"}
	err := declareQueue(f, testQueue(), "account-service.dlx")
	if err == nil || !strings.Contains(err.Error(), "account_service_queue.dlq") {
		t.Fatalf("want error naming the dlq, got %v", err)
	}
	if last := f.calls[len(f.calls)-1]; last != "queue account_service_queue.dlq" {
		t.Fatalf("kept declaring after failure, last call %q", last)
	}
}

func TestQueueValidate(t *testing.T) {
	tests := []struct {
		name    string
		q       Queue
		wantErr string
	}{
		{"valid", testQueue(), ""},
		{"no name", Queue{Exchange: Exchange{Name: "x"}, RoutingKeys: []string{"k"}}, "queue name is required"},
		{"no exchange", Queue{Name: "q", RoutingKeys: []string{"k"}}, "exchange name is required"},
		{"no routing keys", Queue{Name: "q", Exchange: Exchange{Name: "x"}}, "routing key is required"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.q.validate()
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("got %v, want error containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestExchangeKindDefaultsToTopic(t *testing.T) {
	if got := (Exchange{Name: "x"}).kind(); got != amqp.ExchangeTopic {
		t.Fatalf("got %q, want %q", got, amqp.ExchangeTopic)
	}
}

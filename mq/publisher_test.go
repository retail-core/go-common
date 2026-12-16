package mq

import (
	"context"
	"regexp"
	"testing"

	"go.uber.org/zap"
)

func TestNewPublisherValidatesExchange(t *testing.T) {
	client := &Client{log: zap.NewNop()}
	if _, err := NewPublisher(client, Exchange{}); err == nil {
		t.Fatal("want error for missing exchange name, got nil")
	}
	if _, err := NewPublisher(client, Exchange{Name: "domain.events"}); err != nil {
		t.Fatal(err)
	}
}

func TestPublishRequiresRoutingKey(t *testing.T) {
	p, err := NewPublisher(&Client{log: zap.NewNop()}, Exchange{Name: "domain.events"})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(context.Background(), Message{Body: []byte("{}")}); err == nil {
		t.Fatal("want error for missing routing key, got nil")
	}
}

func TestPublishJSONRejectsUnmarshalableValues(t *testing.T) {
	p, err := NewPublisher(&Client{log: zap.NewNop()}, Exchange{Name: "domain.events"})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.PublishJSON(context.Background(), "k", make(chan int)); err == nil {
		t.Fatal("want marshal error, got nil")
	}
}

func TestNewMessageIDIsUniqueHex(t *testing.T) {
	hex32 := regexp.MustCompile(`^[0-9a-f]{32}$`)
	seen := map[string]bool{}
	for range 1000 {
		id := newMessageID()
		if !hex32.MatchString(id) {
			t.Fatalf("id %q is not 32 hex characters", id)
		}
		if seen[id] {
			t.Fatalf("duplicate id %q", id)
		}
		seen[id] = true
	}
}

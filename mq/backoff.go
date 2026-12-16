package mq

import (
	"math/rand/v2"
	"time"
)

const (
	initialBackoff = time.Second
	maxBackoff     = 30 * time.Second
)

func nextBackoff(d time.Duration) time.Duration {
	return min(d*2, maxBackoff)
}

// jitter spreads retries over [d/2, d] so services that lost RabbitMQ together
// don't all reconnect in the same instant.
func jitter(d time.Duration) time.Duration {
	half := d / 2
	return half + rand.N(d-half+1)
}

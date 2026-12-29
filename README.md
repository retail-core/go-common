# go-common

Shared Go packages for Oja services.

| Package | Purpose |
|---|---|
| `mq` | Self-healing RabbitMQ client: reconnects, re-declares topology, retries and dead-letters |

```bash
go get github.com/retail-core/go-common@v0.2.0
```

## mq

See [`mq/example_test.go`](mq/example_test.go) for a complete, compiled example.

### Guarantees

- **Reconnects forever** after startup, with jittered exponential backoff (1s → 30s).
  `Connect` gives up after 30s at startup so the service exits and its restart policy takes over.
- **Self-healing topology.** Each consumer declares its exchange, queue, dead-letter
  queue and bindings on every (re)connect. If RabbitMQ loses them, they come back.
- **No silent drops.** Publishes use confirms and `mandatory`. `Publish` returns only once
  the message is stored, and returns `ErrUnroutable` if no queue is bound for it.
- **At-least-once delivery.** A message can arrive more than once. Handlers must be idempotent.

### Handler results

| Handler returns | Result |
|---|---|
| `nil` | Acked |
| `mq.Permanent(err)` | Sent to `<queue>.dlq` |
| any other error | Retried with backoff (1s → 30s) for `MaxRetryTime`, then sent to `<queue>.dlq` |
| panic | Sent to `<queue>.dlq`; the service keeps running |

Return `mq.Permanent` for anything that can never succeed, such as invalid JSON.

A message being retried keeps its worker, so with one worker the queue stays in order and
waits for it, up to `ConsumerConfig.MaxRetryTime` (default 10 minutes). The limit starts
again if the service restarts or loses RabbitMQ. Dead-lettered messages can be replayed
once the cause is fixed.

### Dead-letter naming

Each `Client` has a dead-letter exchange (`Config.DeadLetterExchange`, default `<Name>.dlx`).
Every queue gets `<queue>.dlq`, bound to that exchange.

### Migrating an existing queue

RabbitMQ rejects a declare whose arguments differ from the existing queue
(`PRECONDITION_FAILED`). Queues created before `mq` have no dead-letter arguments, so
delete them once when switching a service over; the service recreates them on startup:

```bash
docker exec rabbitmq rabbitmqctl delete_queue <queue>
```

Check the queue is empty first (`rabbitmqctl list_queues name messages`).

## Development

```bash
go test -race ./...                                   # unit tests
go test -tags integration -race -count=1 ./...        # against a real RabbitMQ in Docker
```

## Versioning

Releases are git tags (`vX.Y.Z`). Services pin a version in their `go.mod` and
upgrade deliberately. `v0.x` may change its API; `v1.0.0` follows once every
service uses it in production.

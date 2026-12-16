# go-common

Shared Go packages for Oja services.

| Package | Purpose |
|---|---|
| `mq` | Self-healing RabbitMQ client: reconnects, re-declares topology, retries and dead-letters |

## Usage

```bash
go get github.com/retail-core/go-common@v0.1.0
```

## Versioning

Releases are git tags (`vX.Y.Z`). Services pin a version in their `go.mod`
and upgrade deliberately.
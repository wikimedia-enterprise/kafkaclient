# kafkaclient

Public Go module providing shared Apache Kafka transport primitives for services interacting with Kafka.

**Module:** [`github.com/wikimedia-enterprise/kafkaclient`](https://github.com/wikimedia-enterprise/kafkaclient)

This repository currently contains the multi-package module scaffold, CI workflows.

## Package layout

| Package           | Path               | Purpose                                                                                                                                                               |
| ----------------- | ------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `kafkaclient`     | `/` (module root)  | `Config`, `NewProducer`, `NewConsumer`, `Producer`, `Publisher`, `Serializer`, `Handler`, `Middleware`, `Consumer`, `Hooks`, confluent message aliases, error classes |
| `subscriber`      | `/subscriber`      | Consumer-group processing                                                                                                                                             |
| `reader`          | `/reader`          | Partition reads: `Scanner` (bounded) and `Tailer` (unbounded)                                                                                                         |
| `retry`           | `/retry`           | Retry and dead-letter routing middleware                                                                                                                              |
| `kafkahealth`     | `/kafkahealth`     | Kafka consumer and producer health checks                                                                                                                             |
| `kafkaotel`       | `/kafkaotel`       | OpenTelemetry trace context propagation via Kafka headers                                                                                                             |
| `kafkaprom`       | `/kafkaprom`       | Optional Prometheus `Hooks`                                                                                                                                           |
| `kafkaclienttest` | `/kafkaclienttest` | In-memory topics and fakes for unit tests                                                                                                                             |

## Requirements

- Go 1.25+

## Development

```bash
make build   # go build ./...
make vet     # go vet ./...
make test    # go test -race ./...
make lint    # golangci-lint
make gosec   # gosec security scan
make ci      # build + vet + test + lint + gosec
```

## CI

Pull requests and pushes to `main` run:

- **test** — `go build ./...`, `go vet ./...`, `go test -race ./...`
- **lint** — `golangci-lint`
- **gosec** — `gosec`

## License

Apache License 2.0. See [LICENSE](LICENSE).

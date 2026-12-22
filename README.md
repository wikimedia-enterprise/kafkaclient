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

## kafkahealth: reachability check

`kafkahealth.ReachabilityCheck` checks that a consumer can reach Kafka, authenticate, and read its topics. For each topic it queries the watermark offsets of several partitions, then passes the topic if enough of them answer.

`ReachabilityCheck` has `Check(ctx) error`, `Name() string` and `Type() string`, so it satisfies `health-checker`'s `HealthChecker` interface without importing it.

### Usage

```go
check, err := kafkahealth.NewReachabilityCheck(consumer, kafkahealth.Config{
	Topics:                []string{"orders", "events"},
	PartitionSelection:    kafkahealth.AssignedThenSample,
	MaxPartitionsPerTopic: 3,
	QuorumPerTopic:        1,
	SampleSeed:            os.Getenv("POD_NAME"),
})
if err != nil {
	return err
}

// With health-go:
err = h.Register(health.Config{Name: check.Name(), Check: check.Check})
```

## kafkahealth: progress-based liveness check

Setting `MaxLag > 0` on `kafkahealth.ConsumerCheckConfig` enables progress-based liveness checks across every assigned partition. A partition returns `*kafkahealth.PartitionStalledError` only when `lag > MaxLag` (`high watermark - committed offset`, falling back to `position` then `low watermark`) and neither `position` nor `committed` advances for `MinStalledChecks` consecutive checks. Idle consumers and bulk ingestion with active progress stay healthy.

Wire rebalance events via `OnRevoked`/`OnAssigned` or `ProcessRebalance` to clear revoked partition state and suppress failures during active rebalances (bounded by `RebalanceTimeout`) and `RebalanceGracePeriod`. Use `NewConsumerCheckWithStore` to reuse an existing `ConsumerOffsetStore`.

```go
check, err := kafkahealth.NewConsumerCheck(consumer, kafkahealth.ConsumerCheckConfig{
	Name:                 "orders-consumer-liveness",
	Topics:               []string{"orders", "events"},
	MaxLag:               1000,
	MinStalledChecks:     2,
	RebalanceGracePeriod: 30 * time.Second,
})
if err != nil {
	return err
}

err = consumer.SubscribeTopics([]string{"orders", "events"}, func(c *kafka.Consumer, ev kafka.Event) error {
	check.ProcessRebalance(ctx, ev)
	return nil
})

// Register with health-checker:
err = h.Register(health.Config{Name: check.Name(), Check: check.Check})
```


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

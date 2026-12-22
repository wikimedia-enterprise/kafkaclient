// Package kafkahealth provides Kafka-oriented health checks.
//
// ConsumerCheck supports two composable probes:
//   - ReadAccessProbe: partition-aware, quorum-based broker reachability and ACL check.
//   - MaxLag (> 0): progress-based consumer liveness check combining per-partition
//     lag (high watermark - committed offset) with forward offset progress across
//     checks, while suppressing false failures during consumer-group rebalances.
package kafkahealth

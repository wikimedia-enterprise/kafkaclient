package kafkahealth

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/wikimedia-enterprise/kafkaclient"
)

// PartitionStalledError reports that an assigned partition exceeded MaxLag
// without forward offset progress for at least MinStalledChecks consecutive checks.
type PartitionStalledError struct {
	Topic         string
	Partition     int32
	Lag           int64
	MaxLag        int64
	Position      kafkaclient.Offset
	Committed     kafkaclient.Offset
	StalledChecks int
}

// Error returns a human-readable summary of the stalled partition.
func (e *PartitionStalledError) Error() string {
	return fmt.Sprintf(
		"topic %q partition %d stalled: lag %d exceeds max_lag %d with no forward progress for %d consecutive check(s) (position=%d, committed=%d)",
		e.Topic, e.Partition, e.Lag, e.MaxLag, e.StalledChecks, e.Position, e.Committed,
	)
}

// OnRevoked records that a consumer-group rebalance has revoked partitions.
// Revoked partition state is cleared and health failures are suppressed while
// the rebalance is in progress (bounded by RebalanceTimeout).
func (c *ConsumerCheck) OnRevoked(_ context.Context, parts []kafkaclient.TopicPartition) {
	c.store.RevokePartitions(parts)

	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.rebalancing {
		c.rebalanceStartedAt = c.now()
	}
	c.rebalancing = true
}

// OnAssigned records that partitions have been assigned after a rebalance.
// Stale state for the newly assigned partitions is cleared so the first
// post-rebalance check captures a fresh baseline once RebalanceGracePeriod elapses.
func (c *ConsumerCheck) OnAssigned(_ context.Context, parts []kafkaclient.TopicPartition) {
	c.store.RevokePartitions(parts)

	c.mu.Lock()
	defer c.mu.Unlock()
	c.rebalancing = false
	c.rebalanceStartedAt = time.Time{}
	if c.cfg.RebalanceGracePeriod > 0 {
		c.stabilizeUntil = c.now().Add(c.cfg.RebalanceGracePeriod)
	} else {
		c.stabilizeUntil = time.Time{}
	}
}

// ProcessRebalance adapts confluent-kafka-go rebalance events (AssignedPartitions
// and RevokedPartitions) for callers wiring ConsumerCheck directly from a
// RebalanceCb. It only updates health-check tracking state and does not call
// Assign or Unassign on the consumer.
func (c *ConsumerCheck) ProcessRebalance(ctx context.Context, ev kafkaclient.Event) {
	switch e := ev.(type) {
	case kafkaclient.RevokedPartitions:
		c.OnRevoked(ctx, e.Partitions)
	case *kafkaclient.RevokedPartitions:
		if e != nil {
			c.OnRevoked(ctx, e.Partitions)
		}
	case kafkaclient.AssignedPartitions:
		c.OnAssigned(ctx, e.Partitions)
	case *kafkaclient.AssignedPartitions:
		if e != nil {
			c.OnAssigned(ctx, e.Partitions)
		}
	}
}

// isSuppressed reports whether health failures should be suppressed due to an
// active rebalance or post-assignment stabilization window.
func (c *ConsumerCheck) isSuppressed() bool {
	now := c.now()

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.rebalancing {
		if now.Sub(c.rebalanceStartedAt) < c.cfg.RebalanceTimeout {
			return true
		}
		// Rebalance exceeded RebalanceTimeout (for example a cooperative
		// revoke-only rebalance or a stuck group); resume normal checks.
		c.rebalancing = false
		c.rebalanceStartedAt = time.Time{}
	}

	if !c.stabilizeUntil.IsZero() {
		if now.Before(c.stabilizeUntil) {
			return true
		}
		c.stabilizeUntil = time.Time{}
	}

	return false
}

// checkProgress evaluates lag and forward offset progress across every assigned
// partition of the configured topics.
func (c *ConsumerCheck) checkProgress(ctx context.Context) error {
	assignments, err := c.consumer.Assignment()
	if err != nil {
		return fmt.Errorf("kafka consumer check: get assignment: %w", err)
	}
	assigned := groupByTopic(assignments, c.cfg.Topics)

	topics := slices.Clone(c.cfg.Topics)
	slices.Sort(topics)

	if len(assigned) == 0 {
		for _, topic := range topics {
			c.store.PruneTopic(topic, nil)
		}
		if c.cfg.RequireAssignment {
			return fmt.Errorf("kafka consumer check: no partitions assigned for topics %q", c.cfg.Topics)
		}
		return nil
	}

	var errs []error
	for _, topic := range topics {
		if err := ctx.Err(); err != nil {
			return cancelled(err)
		}

		tps := assigned[topic]
		if len(tps) == 0 {
			c.store.PruneTopic(topic, nil)
			continue
		}

		active := make(map[int32]struct{}, len(tps))
		for _, tp := range tps {
			active[tp.Partition] = struct{}{}
		}
		c.store.PruneTopic(topic, active)

		if err := c.checkTopicProgress(ctx, topic, tps); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

// checkTopicProgress evaluates lag and forward progress for all assigned
// partitions of a single topic.
func (c *ConsumerCheck) checkTopicProgress(ctx context.Context, topic string, tps []kafkaclient.TopicPartition) error {
	positions, err := c.consumer.Position(tps)
	if err != nil {
		return fmt.Errorf("topic %q: get position: %w", topic, err)
	}
	posByPart := indexByPartition(positions)

	if err := ctx.Err(); err != nil {
		return cancelled(err)
	}

	committed, err := c.consumer.Committed(tps, c.timeoutMs(ctx))
	if err != nil {
		if ctxErr := contextErr(ctx); ctxErr != nil {
			return cancelled(ctxErr)
		}
		return fmt.Errorf("topic %q: get committed offsets: %w", topic, err)
	}
	if ctxErr := contextErr(ctx); ctxErr != nil {
		return cancelled(ctxErr)
	}
	commitByPart := indexByPartition(committed)

	var errs []error
	for _, tp := range tps {
		if err := ctx.Err(); err != nil {
			return cancelled(err)
		}
		if err := c.checkPartitionProgress(ctx, topic, tp.Partition, posByPart, commitByPart); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// checkPartitionProgress queries watermarks for one assigned partition, computes
// its lag, and evaluates forward offset progress against ConsumerOffsetStore.
func (c *ConsumerCheck) checkPartitionProgress(
	ctx context.Context,
	topic string,
	partition int32,
	posByPart map[int32]kafkaclient.TopicPartition,
	commitByPart map[int32]kafkaclient.TopicPartition,
) error {
	posTP, ok := posByPart[partition]
	if !ok {
		return fmt.Errorf("topic %q: %w", topic, &PartitionError{
			Topic:     topic,
			Partition: partition,
			Err:       errors.New("missing position response"),
		})
	}
	if posTP.Error != nil {
		return fmt.Errorf("topic %q: %w", topic, &PartitionError{
			Topic:     topic,
			Partition: partition,
			Err:       fmt.Errorf("position: %w", posTP.Error),
		})
	}

	commitTP, ok := commitByPart[partition]
	if !ok {
		return fmt.Errorf("topic %q: %w", topic, &PartitionError{
			Topic:     topic,
			Partition: partition,
			Err:       errors.New("missing committed offset response"),
		})
	}
	if commitTP.Error != nil {
		return fmt.Errorf("topic %q: %w", topic, &PartitionError{
			Topic:     topic,
			Partition: partition,
			Err:       fmt.Errorf("committed: %w", commitTP.Error),
		})
	}

	low, high, err := c.consumer.QueryWatermarkOffsets(topic, partition, c.timeoutMs(ctx))
	if err != nil {
		if ctxErr := contextErr(ctx); ctxErr != nil {
			return cancelled(ctxErr)
		}
		return fmt.Errorf("topic %q: %w", topic, &PartitionError{
			Topic:     topic,
			Partition: partition,
			Err:       fmt.Errorf("query watermarks: %w", err),
		})
	}
	if ctxErr := contextErr(ctx); ctxErr != nil {
		return cancelled(ctxErr)
	}

	lag := computeLag(low, high, posTP.Offset, commitTP.Offset)
	return c.evaluateOffsets(topic, partition, posTP.Offset, commitTP.Offset, lag)
}

// indexByPartition maps TopicPartitions by partition ID.
func indexByPartition(tps []kafkaclient.TopicPartition) map[int32]kafkaclient.TopicPartition {
	out := make(map[int32]kafkaclient.TopicPartition, len(tps))
	for _, tp := range tps {
		out[tp.Partition] = tp
	}
	return out
}

// computeLag returns unread backlog for a partition.
//
// Normally lag = high - committed. When committed is unset/invalid (for example
// OffsetInvalid on a brand-new consumer group before the first commit), it
// falls back to position if valid, otherwise to low watermark so empty
// partitions report 0 lag instead of bogus negative-offset arithmetic.
func computeLag(low, high int64, position, committed kafkaclient.Offset) int64 {
	var current int64
	switch {
	case committed >= 0:
		current = int64(committed)
	case position >= 0:
		current = int64(position)
	default:
		current = low
	}

	if high <= current {
		return 0
	}
	return high - current
}

// evaluateOffsets compares current position and committed offset against the
// prior state in ConsumerOffsetStore, combining backlog (lag > MaxLag) with
// lack of forward progress across consecutive checks.
func (c *ConsumerCheck) evaluateOffsets(topic string, partition int32, position, commit kafkaclient.Offset, lag int64) error {
	next := c.store.UpdateState(topic, partition, func(prev PartitionState, exists bool) PartitionState {
		// First observation: record baseline and stay healthy.
		if !exists {
			return PartitionState{Position: position, Commit: commit, StalledChecks: 0}
		}

		// Forward progress detected (either position or committed offset advanced):
		// consumer is healthy even if backlog exceeds MaxLag (e.g. bulk ingestion).
		if position > prev.Position || commit > prev.Commit {
			return PartitionState{Position: position, Commit: commit, StalledChecks: 0}
		}

		// Backlog is within MaxLag (e.g. idle consumer or caught up): healthy.
		if lag <= c.cfg.MaxLag {
			return PartitionState{Position: position, Commit: commit, StalledChecks: 0}
		}

		// Backlog exceeds MaxLag AND neither position nor committed offset advanced.
		return PartitionState{
			Position:      position,
			Commit:        commit,
			StalledChecks: prev.StalledChecks + 1,
		}
	})

	if next.StalledChecks < c.cfg.MinStalledChecks {
		return nil
	}

	return &PartitionStalledError{
		Topic:         topic,
		Partition:     partition,
		Lag:           lag,
		MaxLag:        c.cfg.MaxLag,
		Position:      position,
		Committed:     commit,
		StalledChecks: next.StalledChecks,
	}
}

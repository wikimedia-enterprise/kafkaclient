package kafkahealth

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/wikimedia-enterprise/kafkaclient"
)

// ConsumerClient is the part of a Kafka consumer that the consumer check uses.
type ConsumerClient interface {
	Assignment() ([]kafkaclient.TopicPartition, error)
	Position(parts []kafkaclient.TopicPartition) ([]kafkaclient.TopicPartition, error)
	Committed(parts []kafkaclient.TopicPartition, timeoutMs int) ([]kafkaclient.TopicPartition, error)
	GetMetadata(topic *string, allTopics bool, timeoutMs int) (*kafkaclient.Metadata, error)
	QueryWatermarkOffsets(topic string, partition int32, timeoutMs int) (low, high int64, err error)
}

// maxConcurrentQueries is the maximum number of watermark queries that run at the same time.
const maxConcurrentQueries = 8

// checkType is the value that ConsumerCheck.Type returns.
const checkType = "kafka"

// ConsumerCheck examines the health of a Kafka consumer.
//
// ConsumerCheck satisfies health-checker's HealthChecker interface (Check, Name,
// Type) and subscriber's RebalanceListener interface (OnAssigned, OnRevoked)
// without importing either package.
type ConsumerCheck struct {
	cfg      ConsumerCheckConfig
	consumer ConsumerClient
	store    *ConsumerOffsetStore

	mu                 sync.Mutex
	rebalancing        bool
	rebalanceStartedAt time.Time
	stabilizeUntil     time.Time

	now func() time.Time
}

// NewConsumerCheck makes a ConsumerCheck backed by a new ConsumerOffsetStore.
func NewConsumerCheck(consumer ConsumerClient, cfg ConsumerCheckConfig) (*ConsumerCheck, error) {
	return NewConsumerCheckWithStore(consumer, cfg, NewConsumerOffsetStore())
}

// NewConsumerCheckWithStore makes a ConsumerCheck using the provided
// ConsumerOffsetStore so callers can reuse or inspect per-partition offset state.
func NewConsumerCheckWithStore(consumer ConsumerClient, cfg ConsumerCheckConfig, store *ConsumerOffsetStore) (*ConsumerCheck, error) {
	if consumer == nil {
		return nil, errors.New("kafkahealth: consumer is nil")
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("kafkahealth: config is not valid: %w", err)
	}
	if store == nil {
		store = NewConsumerOffsetStore()
	}
	return &ConsumerCheck{
		cfg:      cfg.WithDefaults(),
		consumer: consumer,
		store:    store,
		now:      time.Now,
	}, nil
}

// Name returns the name of the check.
func (c *ConsumerCheck) Name() string { return c.cfg.Name }

// Type returns the type of the check.
func (c *ConsumerCheck) Type() string { return checkType }

// Check runs the enabled probes one time.
func (c *ConsumerCheck) Check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return cancelled(err)
	}
	if c.isSuppressed() {
		return nil
	}

	var errs []error
	if c.cfg.ReadAccessProbe {
		if err := c.checkReadAccess(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if c.cfg.MaxLag > 0 {
		if err := ctx.Err(); err != nil {
			return cancelled(err)
		}
		if err := c.checkProgress(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// checkReadAccess runs the read access probe.
func (c *ConsumerCheck) checkReadAccess(ctx context.Context) error {
	selected, topicErrs, err := c.selectPartitions(ctx)
	if err != nil {
		return err
	}

	results, err := c.queryPartitions(ctx, selected)
	if err != nil {
		return err
	}

	return errors.Join(append(topicErrs, decideQuorum(results, c.cfg.QuorumPerTopic))...)
}

// selectPartitions returns the partitions to query for each topic.
func (c *ConsumerCheck) selectPartitions(ctx context.Context) (map[string][]int32, []error, error) {
	mode := c.cfg.PartitionSelection

	var assigned map[string][]kafkaclient.TopicPartition
	if mode != Sample {
		assignments, err := c.consumer.Assignment()
		if err != nil {
			return nil, nil, fmt.Errorf("kafka consumer check: get assignment: %w", err)
		}
		assigned = groupByTopic(assignments, c.cfg.Topics)

		if mode == AssignedOnly && len(assigned) == 0 && c.cfg.RequireAssignment {
			return nil, nil, fmt.Errorf("kafka consumer check: no partitions assigned for topics %q", c.cfg.Topics)
		}
	}

	topics := slices.Clone(c.cfg.Topics)
	slices.Sort(topics)

	selected := make(map[string][]int32, len(topics))
	var topicErrs []error
	for _, topic := range topics {
		var candidates []int32
		switch tps, ok := assigned[topic]; {
		case ok:
			candidates = partitionIDs(tps)
		case mode == AssignedOnly:
			// The consumer has no partitions of this topic. This is normal during
			// a rebalance, or when other group members have all its partitions.
			continue
		default:
			if err := ctx.Err(); err != nil {
				return nil, nil, cancelled(err)
			}
			ids, err := c.topicPartitions(ctx, topic)
			if err != nil {
				topicErrs = append(topicErrs, err)
				continue
			}
			candidates = ids
		}
		selected[topic] = samplePartitions(c.cfg.SampleSeed, topic, candidates, c.cfg.MaxPartitionsPerTopic)
	}
	return selected, topicErrs, nil
}

// topicPartitions gets the partition IDs of a topic from the cluster metadata.
func (c *ConsumerCheck) topicPartitions(ctx context.Context, topic string) ([]int32, error) {
	md, err := c.consumer.GetMetadata(&topic, false, c.timeoutMs(ctx))
	if err != nil {
		return nil, fmt.Errorf("topic %q: get metadata: %w", topic, err)
	}
	if md == nil {
		return nil, fmt.Errorf("topic %q: get metadata: no metadata", topic)
	}
	tm, ok := md.Topics[topic]
	if !ok {
		return nil, fmt.Errorf("topic %q: not in metadata", topic)
	}
	if tm.Error.Code() != kafkaclient.ErrNoError {
		return nil, fmt.Errorf("topic %q: metadata: %w", topic, tm.Error)
	}
	if len(tm.Partitions) == 0 {
		return nil, fmt.Errorf("topic %q: metadata has no partitions", topic)
	}
	ids := make([]int32, len(tm.Partitions))
	for i, p := range tm.Partitions {
		ids[i] = p.ID
	}
	return ids, nil
}

// watermarkQuery identifies one partition to query.
type watermarkQuery struct {
	topic     string
	partition int32
}

// queryPartitions queries the watermark offsets of the selected partitions.
func (c *ConsumerCheck) queryPartitions(ctx context.Context, selected map[string][]int32) (map[string][]partitionResult, error) {
	var queries []watermarkQuery
	for topic, partitions := range selected {
		for _, p := range partitions {
			queries = append(queries, watermarkQuery{topic: topic, partition: p})
		}
	}

	// Each goroutine writes only to its own index. Thus the writes do not race.
	// This function reads errs only after all goroutines stop.
	errs := make([]error, len(queries))
	sem := make(chan struct{}, maxConcurrentQueries)
	var wg sync.WaitGroup
	for i, q := range queries {
		wg.Go(func() {
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				errs[i] = ctx.Err()
				return
			}
			defer func() { <-sem }()

			// Do not use GetWatermarkOffsets. It can return cached data.
			_, _, errs[i] = c.consumer.QueryWatermarkOffsets(q.topic, q.partition, c.timeoutMs(ctx))
		})
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		return nil, cancelled(ctx.Err())
	}
	// A query timeout can stop at the ctx deadline. Then the cause is the
	// deadline, not the partition.
	if err := contextErr(ctx); err != nil {
		return nil, cancelled(err)
	}

	results := make(map[string][]partitionResult, len(selected))
	for i, q := range queries {
		results[q.topic] = append(results[q.topic], partitionResult{Partition: q.partition, Err: errs[i]})
	}
	return results, nil
}

// timeoutMs returns the timeout for one request in milliseconds.
func (c *ConsumerCheck) timeoutMs(ctx context.Context) int {
	d := c.cfg.RequestTimeout
	if deadline, ok := ctx.Deadline(); ok {
		d = min(d, time.Until(deadline))
	}
	ms := int64((d + time.Millisecond - 1) / time.Millisecond)
	return int(min(max(ms, 1), math.MaxInt32))
}

// contextErr returns ctx.Err().
func contextErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// partitionIDs returns the partition numbers of tps.
func partitionIDs(tps []kafkaclient.TopicPartition) []int32 {
	ids := make([]int32, len(tps))
	for i, tp := range tps {
		ids[i] = tp.Partition
	}
	return ids
}

// cancelled wraps a context error.
func cancelled(err error) error {
	return fmt.Errorf("kafka consumer check: %w", err)
}

package kafkahealth

import (
	"errors"
	"fmt"
	"time"
)

// PartitionSelection tells the check which partitions of a topic to examine.
type PartitionSelection string

const (
	// AssignedOnly examines only the partitions in the consumer assignment.
	AssignedOnly PartitionSelection = "assigned_only"

	// Sample examines a deterministic sample of all partitions of the topic.
	Sample PartitionSelection = "sample"

	// AssignedThenSample examines the assigned partitions of a topic.
	AssignedThenSample PartitionSelection = "assigned_then_sample"
)

// Default values. WithDefaults applies them to zero-value fields.
const (
	DefaultName               = "kafka-consumer"
	DefaultPartitionSelection = AssignedOnly
	DefaultQuorumPerTopic     = 1
	DefaultRequestTimeout     = time.Second
	DefaultMinStalledChecks   = 1
	DefaultRebalanceTimeout   = 2 * time.Minute
)

// ConsumerCheckConfig holds the settings for the Kafka consumer check.
type ConsumerCheckConfig struct {
	Name string

	// Topics must not be empty.
	Topics []string

	// ReadAccessProbe enables the read access probe.
	ReadAccessProbe bool

	// PartitionSelection tells the check which partitions to examine.
	PartitionSelection PartitionSelection

	// MaxPartitionsPerTopic is the maximum number of partitions to examine in each topic.
	MaxPartitionsPerTopic int

	// QuorumPerTopic is the minimum number of partitions that must pass in each topic.
	QuorumPerTopic int

	// SampleSeed sets the partition sample for this replica.
	SampleSeed string

	// RequireAssignment makes an empty assignment unhealthy.
	RequireAssignment bool

	// RequestTimeout is the maximum time for one request to the cluster.
	RequestTimeout time.Duration

	// MaxLag enables progress-based liveness checks when > 0 (0 disables them).
	MaxLag int64

	// MinStalledChecks is the consecutive stalled checks required before failing.
	MinStalledChecks int

	// RebalanceGracePeriod suppresses failures after OnAssigned while consumption stabilizes.
	RebalanceGracePeriod time.Duration

	// RebalanceTimeout caps how long an active rebalance suppresses health checks.
	RebalanceTimeout time.Duration
}

// WithDefaults returns a copy of c with default values in the zero-value fields.
func (c ConsumerCheckConfig) WithDefaults() ConsumerCheckConfig {
	if c.Name == "" {
		c.Name = DefaultName
	}
	if c.PartitionSelection == "" {
		c.PartitionSelection = DefaultPartitionSelection
	}
	if c.QuorumPerTopic == 0 {
		c.QuorumPerTopic = DefaultQuorumPerTopic
	}
	if c.RequestTimeout == 0 {
		c.RequestTimeout = DefaultRequestTimeout
	}
	if c.MinStalledChecks == 0 {
		c.MinStalledChecks = DefaultMinStalledChecks
	}
	if c.RebalanceTimeout == 0 {
		c.RebalanceTimeout = DefaultRebalanceTimeout
	}
	if c.Topics != nil {
		c.Topics = append([]string(nil), c.Topics...)
	}
	return c
}

// Validate applies the defaults to c and examines the result.
// Validate returns all errors that it finds.
func (c ConsumerCheckConfig) Validate() error {
	c = c.WithDefaults()

	var errs []error

	if !c.ReadAccessProbe && c.MaxLag <= 0 {
		errs = append(errs, errors.New("probes: no probe is enabled; set ReadAccessProbe or MaxLag"))
	}

	if len(c.Topics) == 0 {
		errs = append(errs, errors.New("topics: at least one topic is necessary"))
	}
	seen := make(map[string]struct{}, len(c.Topics))
	for i, topic := range c.Topics {
		if topic == "" {
			errs = append(errs, fmt.Errorf("topics[%d]: topic name is empty", i))
			continue
		}
		if _, ok := seen[topic]; ok {
			errs = append(errs, fmt.Errorf("topics[%d]: topic %q is a duplicate", i, topic))
			continue
		}
		seen[topic] = struct{}{}
	}

	switch c.PartitionSelection {
	case AssignedOnly, Sample, AssignedThenSample:
	default:
		errs = append(errs, fmt.Errorf("partition selection: %q is not known; use %q, %q or %q",
			c.PartitionSelection, AssignedOnly, Sample, AssignedThenSample))
	}

	if c.MaxPartitionsPerTopic < 0 {
		errs = append(errs, fmt.Errorf("max partitions per topic: %d is negative; use 0 for no limit", c.MaxPartitionsPerTopic))
	}

	if c.QuorumPerTopic < 0 {
		errs = append(errs, fmt.Errorf("quorum per topic: %d is negative", c.QuorumPerTopic))
	}
	if c.MaxPartitionsPerTopic > 0 && c.QuorumPerTopic > c.MaxPartitionsPerTopic {
		errs = append(errs, fmt.Errorf("quorum per topic: %d is more than max partitions per topic %d",
			c.QuorumPerTopic, c.MaxPartitionsPerTopic))
	}

	if c.usesSample() && c.SampleSeed == "" {
		errs = append(errs, fmt.Errorf("sample seed: a seed is necessary for %q; use a value that is different on each replica, for example the pod name",
			c.PartitionSelection))
	}

	if c.RequireAssignment && c.PartitionSelection != AssignedOnly {
		errs = append(errs, fmt.Errorf("require assignment: valid only with %q, not with %q",
			AssignedOnly, c.PartitionSelection))
	}

	if c.RequestTimeout < 0 {
		errs = append(errs, fmt.Errorf("request timeout: %s is negative", c.RequestTimeout))
	}

	if c.MaxLag < 0 {
		errs = append(errs, fmt.Errorf("max lag: %d is negative; use 0 to disable lag checks", c.MaxLag))
	}

	if c.MinStalledChecks < 0 {
		errs = append(errs, fmt.Errorf("min stalled checks: %d is negative", c.MinStalledChecks))
	}

	if c.RebalanceGracePeriod < 0 {
		errs = append(errs, fmt.Errorf("rebalance grace period: %s is negative", c.RebalanceGracePeriod))
	}

	if c.RebalanceTimeout < 0 {
		errs = append(errs, fmt.Errorf("rebalance timeout: %s is negative", c.RebalanceTimeout))
	}

	return errors.Join(errs...)
}

// usesSample tells if the selection mode can use the partition sample.
func (c ConsumerCheckConfig) usesSample() bool {
	return c.PartitionSelection == Sample || c.PartitionSelection == AssignedThenSample
}

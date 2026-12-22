package kafkahealth

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// partitionResult is the result of the check on one partition.
// A nil Err means that the partition passed.
type partitionResult struct {
	Partition int32
	Err       error
}

// PartitionError tells which partition failed and why.
type PartitionError struct {
	Topic     string
	Partition int32
	Err       error
}

// Error returns the partition number and the cause.
func (e *PartitionError) Error() string {
	return fmt.Sprintf("partition %d: %v", e.Partition, e.Err)
}

// Unwrap returns the cause.
func (e *PartitionError) Unwrap() error { return e.Err }

// TopicQuorumError tells that a topic did not get its quorum.
type TopicQuorumError struct {
	Topic string

	// Quorum is the effective quorum. It is not more than Checked.
	Quorum int

	// Checked is the number of partitions that the check examined.
	Checked int

	// Passed is the number of partitions that passed.
	Passed int

	// Failed contains one entry for each failed partition, in ascending partition order.
	Failed []*PartitionError
}

// Error returns the topic, the counts and the failed partitions.
func (e *TopicQuorumError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "topic %q: %d of %d partitions passed, quorum is %d", e.Topic, e.Passed, e.Checked, e.Quorum)
	if len(e.Failed) > 0 {
		b.WriteString("; failed: ")
		for i, f := range e.Failed {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(f.Error())
		}
	}
	return b.String()
}

// Unwrap returns the partition errors. Thus errors.Is and errors.As find the causes.
func (e *TopicQuorumError) Unwrap() []error {
	errs := make([]error, len(e.Failed))
	for i, f := range e.Failed {
		errs[i] = f
	}
	return errs
}

// FailedPartitions returns the numbers of the failed partitions in ascending order.
func (e *TopicQuorumError) FailedPartitions() []int32 {
	out := make([]int32, len(e.Failed))
	for i, f := range e.Failed {
		out[i] = f.Partition
	}
	return out
}

// effectiveQuorum limits quorum to the number of checked partitions.
// A quorum less than 1 counts as 1. Thus a bad value cannot disable the check.
func effectiveQuorum(quorum, checked int) int {
	return min(max(quorum, 1), checked)
}

// decideTopic applies the quorum rule to the results of one topic.
//
// The topic fails when the number of passed partitions is less than the
// effective quorum. If the topic fails, decideTopic returns a *TopicQuorumError.
//
// If results is empty, the effective quorum is 0 and the topic passes.
// The caller must decide if an empty result is healthy. For example, an empty
// assignment during a rebalance is healthy, but a topic that is not in the
// metadata is not.
func decideTopic(topic string, results []partitionResult, quorum int) error {
	q := effectiveQuorum(quorum, len(results))

	var failed []*PartitionError
	for _, r := range results {
		if r.Err != nil {
			failed = append(failed, &PartitionError{Topic: topic, Partition: r.Partition, Err: r.Err})
		}
	}
	passed := len(results) - len(failed)

	if passed >= q {
		return nil
	}

	slices.SortFunc(failed, func(a, b *PartitionError) int {
		return cmp.Compare(a.Partition, b.Partition)
	})
	return &TopicQuorumError{
		Topic:   topic,
		Quorum:  q,
		Checked: len(results),
		Passed:  passed,
		Failed:  failed,
	}
}

// decideQuorum applies the quorum rule to each topic.
//
// It returns nil when all topics get their quorum. Otherwise it returns the
// errors of the failed topics, joined in ascending topic order.
func decideQuorum(results map[string][]partitionResult, quorum int) error {
	topics := make([]string, 0, len(results))
	for topic := range results {
		topics = append(topics, topic)
	}
	slices.Sort(topics)

	var errs []error
	for _, topic := range topics {
		if err := decideTopic(topic, results[topic], quorum); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

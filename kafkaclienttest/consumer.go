package kafkaclienttest

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/wikimedia-enterprise/kafkaclient"
)

// ErrQueryTimeout is the error that FakeConsumer.QueryWatermarkOffsets returns
// when the query delay is longer than the timeout.
var ErrQueryTimeout = errors.New("kafkaclienttest: watermark query timed out")

// WatermarkQuery records one call to FakeConsumer.QueryWatermarkOffsets.
type WatermarkQuery struct {
	Topic     string
	Partition int32
	TimeoutMs int
}

// FakeConsumer is an in-memory consumer for health check tests.
type FakeConsumer struct {
	mu            sync.Mutex
	assignment    []kafkaclient.TopicPartition
	assignmentErr error
	topics        map[string]int32
	metadataErr   error
	partitionErrs map[string]map[int32]error
	queryDelay    time.Duration
	queries       []WatermarkQuery
	metadataCalls int
}

func NewFakeConsumer() *FakeConsumer {
	return &FakeConsumer{
		topics:        make(map[string]int32),
		partitionErrs: make(map[string]map[int32]error),
	}
}

// AddAssignment adds partitions of a topic to the assignment.
func (f *FakeConsumer) AddAssignment(topic string, partitions ...int32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, p := range partitions {
		f.assignment = append(f.assignment, kafkaclient.TopicPartition{Topic: &topic, Partition: p})
	}
}

// ClearAssignment removes all partitions from the assignment.
func (f *FakeConsumer) ClearAssignment() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.assignment = nil
}

// SetAssignmentError makes Assignment return err. A nil err removes the error.
func (f *FakeConsumer) SetAssignmentError(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.assignmentErr = err
}

// AddTopic adds a topic with partitions 0 to partitions-1 to the metadata.
func (f *FakeConsumer) AddTopic(topic string, partitions int32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.topics[topic] = partitions
}

// SetMetadataError makes GetMetadata return err. A nil err removes the error.
func (f *FakeConsumer) SetMetadataError(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.metadataErr = err
}

// SetPartitionError makes the watermark query for a partition return err.
// A nil err makes the query pass again.
func (f *FakeConsumer) SetPartitionError(topic string, partition int32, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		delete(f.partitionErrs[topic], partition)
		return
	}
	if f.partitionErrs[topic] == nil {
		f.partitionErrs[topic] = make(map[int32]error)
	}
	f.partitionErrs[topic][partition] = err
}

// SetQueryDelay makes each watermark query wait for d.
func (f *FakeConsumer) SetQueryDelay(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queryDelay = d
}

// Queries returns the watermark queries in topic and partition order.
func (f *FakeConsumer) Queries() []WatermarkQuery {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := slices.Clone(f.queries)
	slices.SortFunc(out, func(a, b WatermarkQuery) int {
		if c := cmp.Compare(a.Topic, b.Topic); c != 0 {
			return c
		}
		return cmp.Compare(a.Partition, b.Partition)
	})
	return out
}

// MetadataCalls returns the number of calls to GetMetadata.
func (f *FakeConsumer) MetadataCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.metadataCalls
}

// Assignment returns a copy of the assignment.
func (f *FakeConsumer) Assignment() ([]kafkaclient.TopicPartition, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.assignmentErr != nil {
		return nil, f.assignmentErr
	}
	return slices.Clone(f.assignment), nil
}

// GetMetadata returns metadata for the topics that AddTopic added.
func (f *FakeConsumer) GetMetadata(topic *string, allTopics bool, _ int) (*kafkaclient.Metadata, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.metadataCalls++
	if f.metadataErr != nil {
		return nil, f.metadataErr
	}

	md := &kafkaclient.Metadata{Topics: make(map[string]kafkaclient.TopicMetadata)}
	for name, count := range f.topics {
		if topic != nil && *topic != name {
			continue
		}
		if topic == nil && !allTopics {
			continue
		}
		tm := kafkaclient.TopicMetadata{Topic: name, Partitions: make([]kafkaclient.PartitionMetadata, 0, count)}
		for id := range count {
			tm.Partitions = append(tm.Partitions, kafkaclient.PartitionMetadata{ID: id})
		}
		md.Topics[name] = tm
	}
	return md, nil
}

// QueryWatermarkOffsets records the query and returns the result for the partition.
func (f *FakeConsumer) QueryWatermarkOffsets(topic string, partition int32, timeoutMs int) (int64, int64, error) {
	f.mu.Lock()
	f.queries = append(f.queries, WatermarkQuery{Topic: topic, Partition: partition, TimeoutMs: timeoutMs})
	delay := f.queryDelay
	err := f.partitionErrs[topic][partition]
	f.mu.Unlock()

	if delay > 0 {
		timeout := time.Duration(timeoutMs) * time.Millisecond
		if delay > timeout {
			time.Sleep(timeout)
			return 0, 0, fmt.Errorf("%s/%d: %w", topic, partition, ErrQueryTimeout)
		}
		time.Sleep(delay)
	}
	return 0, 0, err
}

package kafkahealth

import (
	"sync"

	"github.com/wikimedia-enterprise/kafkaclient"
)

// PartitionState holds the last observed offset and stall state for one partition.
type PartitionState struct {
	Position      kafkaclient.Offset
	Commit        kafkaclient.Offset
	StalledChecks int
}

// ConsumerOffsetStore persists per-partition offset and progress state across
// health check evaluations. All methods are safe for concurrent use.
type ConsumerOffsetStore struct {
	mu     sync.RWMutex
	states map[string]map[int32]PartitionState // topic -> partition -> state
}

// NewConsumerOffsetStore creates an empty ConsumerOffsetStore.
func NewConsumerOffsetStore() *ConsumerOffsetStore {
	return &ConsumerOffsetStore{
		states: make(map[string]map[int32]PartitionState),
	}
}

// GetOffsets returns the last recorded position and committed offset for a partition.
func (s *ConsumerOffsetStore) GetOffsets(topic string, partition int32) (position, commit kafkaclient.Offset, exists bool) {
	state, ok := s.GetState(topic, partition)
	if !ok {
		return 0, 0, false
	}
	return state.Position, state.Commit, true
}

// SetOffsets records the latest position and committed offset for a partition
// and resets its consecutive stalled-check counter.
func (s *ConsumerOffsetStore) SetOffsets(topic string, partition int32, position, commit kafkaclient.Offset) {
	s.SetState(topic, partition, PartitionState{
		Position:      position,
		Commit:        commit,
		StalledChecks: 0,
	})
}

// GetState returns the full tracked state for a partition.
func (s *ConsumerOffsetStore) GetState(topic string, partition int32) (PartitionState, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	partitions, ok := s.states[topic]
	if !ok {
		return PartitionState{}, false
	}
	state, ok := partitions[partition]
	return state, ok
}

// SetState stores the full tracked state for a partition.
func (s *ConsumerOffsetStore) SetState(topic string, partition int32, state PartitionState) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.states[topic]; !ok {
		s.states[topic] = make(map[int32]PartitionState)
	}
	s.states[topic][partition] = state
}

// UpdateState atomically reads, transforms, and writes the state for one partition.
// It returns the updated PartitionState.
func (s *ConsumerOffsetStore) UpdateState(topic string, partition int32, fn func(prev PartitionState, exists bool) PartitionState) PartitionState {
	s.mu.Lock()
	defer s.mu.Unlock()

	var prev PartitionState
	var exists bool
	if partitions, ok := s.states[topic]; ok {
		prev, exists = partitions[partition]
	}

	next := fn(prev, exists)
	if _, ok := s.states[topic]; !ok {
		s.states[topic] = make(map[int32]PartitionState)
	}
	s.states[topic][partition] = next
	return next
}

// RevokePartitions removes tracked state for the given partitions (for example,
// when partitions are revoked or freshly assigned during a rebalance).
func (s *ConsumerOffsetStore) RevokePartitions(revoked []kafkaclient.TopicPartition) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, tp := range revoked {
		if tp.Topic == nil {
			continue
		}
		partitions, ok := s.states[*tp.Topic]
		if !ok {
			continue
		}
		delete(partitions, tp.Partition)
		if len(partitions) == 0 {
			delete(s.states, *tp.Topic)
		}
	}
}

// PruneTopic drops tracked partitions for topic that are not present in active.
func (s *ConsumerOffsetStore) PruneTopic(topic string, active map[int32]struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()

	partitions, ok := s.states[topic]
	if !ok {
		return
	}
	for partition := range partitions {
		if _, keep := active[partition]; !keep {
			delete(partitions, partition)
		}
	}
	if len(partitions) == 0 {
		delete(s.states, topic)
	}
}

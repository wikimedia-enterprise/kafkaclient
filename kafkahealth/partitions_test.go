package kafkahealth

import (
	"reflect"
	"testing"

	"github.com/wikimedia-enterprise/kafkaclient"
)

func tp(topic string, partition int32) kafkaclient.TopicPartition {
	return kafkaclient.TopicPartition{Topic: &topic, Partition: partition}
}

// partitionsOf returns the partition numbers for each topic. Tests compare these numbers.
// They do not compare the Topic pointers.
func partitionsOf(grouped map[string][]kafkaclient.TopicPartition) map[string][]int32 {
	out := make(map[string][]int32, len(grouped))
	for topic, tps := range grouped {
		for _, p := range tps {
			if p.Topic == nil || *p.Topic != topic {
				panic("partition is in the wrong topic group")
			}
			out[topic] = append(out[topic], p.Partition)
		}
	}
	return out
}

func TestGroupByTopic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		assignments []kafkaclient.TopicPartition
		topics      []string
		want        map[string][]int32
	}{
		{
			name:        "nil assignments",
			assignments: nil,
			topics:      []string{"a"},
			want:        map[string][]int32{},
		},
		{
			name:        "no topics",
			assignments: []kafkaclient.TopicPartition{tp("a", 0)},
			topics:      nil,
			want:        map[string][]int32{},
		},
		{
			name:        "all partitions of a topic are kept",
			assignments: []kafkaclient.TopicPartition{tp("a", 0), tp("a", 1), tp("a", 2)},
			topics:      []string{"a"},
			want:        map[string][]int32{"a": {0, 1, 2}},
		},
		{
			name:        "partition 0 is not necessary",
			assignments: []kafkaclient.TopicPartition{tp("a", 3), tp("a", 5)},
			topics:      []string{"a"},
			want:        map[string][]int32{"a": {3, 5}},
		},
		{
			name: "multiple topics",
			assignments: []kafkaclient.TopicPartition{
				tp("a", 1), tp("b", 0), tp("a", 0), tp("b", 4),
			},
			topics: []string{"a", "b"},
			want:   map[string][]int32{"a": {0, 1}, "b": {0, 4}},
		},
		{
			name:        "topics not in the list are ignored",
			assignments: []kafkaclient.TopicPartition{tp("a", 0), tp("other", 1)},
			topics:      []string{"a"},
			want:        map[string][]int32{"a": {0}},
		},
		{
			name:        "listed topic without assignments is not in the result",
			assignments: []kafkaclient.TopicPartition{tp("a", 0)},
			topics:      []string{"a", "b"},
			want:        map[string][]int32{"a": {0}},
		},
		{
			name: "entries without a topic are ignored",
			assignments: []kafkaclient.TopicPartition{
				{Topic: nil, Partition: 7}, tp("a", 1),
			},
			topics: []string{"a"},
			want:   map[string][]int32{"a": {1}},
		},
		{
			name:        "duplicate partitions are removed",
			assignments: []kafkaclient.TopicPartition{tp("a", 2), tp("a", 1), tp("a", 2)},
			topics:      []string{"a"},
			want:        map[string][]int32{"a": {1, 2}},
		},
		{
			name:        "partitions are sorted",
			assignments: []kafkaclient.TopicPartition{tp("a", 9), tp("a", 3), tp("a", 6), tp("a", 0)},
			topics:      []string{"a"},
			want:        map[string][]int32{"a": {0, 3, 6, 9}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := partitionsOf(groupByTopic(tt.assignments, tt.topics))
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("groupByTopic() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestGroupByTopicDoesNotChangeInput(t *testing.T) {
	t.Parallel()

	in := []kafkaclient.TopicPartition{tp("a", 2), tp("a", 0), tp("a", 1)}
	before := append([]kafkaclient.TopicPartition(nil), in...)

	_ = groupByTopic(in, []string{"a"})

	if !reflect.DeepEqual(in, before) {
		t.Errorf("groupByTopic changed its input: got %v, want %v", in, before)
	}
}

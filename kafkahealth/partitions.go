package kafkahealth

import (
	"cmp"
	"slices"

	"github.com/wikimedia-enterprise/kafkaclient"
)

// groupByTopic puts the assigned partitions into groups by topic.
func groupByTopic(assignments []kafkaclient.TopicPartition, topics []string) map[string][]kafkaclient.TopicPartition {
	wanted := make(map[string]struct{}, len(topics))
	for _, topic := range topics {
		wanted[topic] = struct{}{}
	}

	grouped := make(map[string][]kafkaclient.TopicPartition, len(topics))
	seen := make(map[string]map[int32]struct{}, len(topics))

	for _, tp := range assignments {
		if tp.Topic == nil {
			continue
		}
		topic := *tp.Topic
		if _, ok := wanted[topic]; !ok {
			continue
		}
		if seen[topic] == nil {
			seen[topic] = make(map[int32]struct{})
		}
		if _, ok := seen[topic][tp.Partition]; ok {
			continue
		}
		seen[topic][tp.Partition] = struct{}{}
		grouped[topic] = append(grouped[topic], tp)
	}

	for _, partitions := range grouped {
		slices.SortFunc(partitions, func(a, b kafkaclient.TopicPartition) int {
			return cmp.Compare(a.Partition, b.Partition)
		})
	}

	return grouped
}

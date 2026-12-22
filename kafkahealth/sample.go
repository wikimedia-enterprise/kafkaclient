package kafkahealth

import (
	"cmp"
	"hash/fnv"
	"slices"
	"strconv"
)

// samplePartitions selects a deterministic sample of partitions from candidates.
func samplePartitions(seed, topic string, candidates []int32, limit int) []int32 {
	unique := slices.Clone(candidates)
	slices.Sort(unique)
	unique = slices.Compact(unique)

	if limit <= 0 || limit >= len(unique) {
		return unique
	}

	type scored struct {
		partition int32
		score     uint64
	}
	ranked := make([]scored, len(unique))
	for i, p := range unique {
		ranked[i] = scored{partition: p, score: partitionScore(seed, topic, p)}
	}
	slices.SortFunc(ranked, func(a, b scored) int {
		if c := cmp.Compare(a.score, b.score); c != 0 {
			return c
		}
		return cmp.Compare(a.partition, b.partition)
	})

	sample := make([]int32, limit)
	for i := range sample {
		sample[i] = ranked[i].partition
	}
	slices.Sort(sample)
	return sample
}

// partitionScore returns a stable 64-bit hash of seed, topic and partition.
//
// The key has length prefixes. Thus the pairs ("ab", "c") and ("a", "bc")
// give different keys. FNV-1a is stable across processes and Go versions.
// The final mix step spreads small changes in the key across all bits.
func partitionScore(seed, topic string, partition int32) uint64 {
	key := make([]byte, 0, len(seed)+len(topic)+32)
	key = strconv.AppendInt(key, int64(len(seed)), 10)
	key = append(key, ':')
	key = append(key, seed...)
	key = strconv.AppendInt(key, int64(len(topic)), 10)
	key = append(key, ':')
	key = append(key, topic...)
	key = strconv.AppendInt(key, int64(partition), 10)

	h := fnv.New64a()
	_, _ = h.Write(key)
	return mix64(h.Sum64())
}

// mix64 is the SplitMix64 finalizer.
func mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

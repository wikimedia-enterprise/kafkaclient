package kafkahealth

import (
	"fmt"
	"reflect"
	"slices"
	"testing"
)

// partitionRange returns the partitions 0 to n-1.
func partitionRange(n int) []int32 {
	out := make([]int32, n)
	for i := range out {
		out[i] = int32(i)
	}
	return out
}

func TestSamplePartitionsLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		candidates []int32
		limit      int
		want       []int32 // Nil means: examine only the length and the subset rule.
		wantLen    int
	}{
		{name: "no candidates", candidates: nil, limit: 3, wantLen: 0},
		{name: "limit 0 selects all", candidates: partitionRange(5), limit: 0, want: partitionRange(5), wantLen: 5},
		{name: "negative limit selects all", candidates: partitionRange(5), limit: -1, want: partitionRange(5), wantLen: 5},
		{name: "limit equal to count selects all", candidates: partitionRange(5), limit: 5, want: partitionRange(5), wantLen: 5},
		{name: "limit more than count selects all", candidates: partitionRange(5), limit: 9, want: partitionRange(5), wantLen: 5},
		{name: "limit less than count", candidates: partitionRange(12), limit: 3, wantLen: 3},
		{name: "limit 1", candidates: partitionRange(12), limit: 1, wantLen: 1},
		{name: "duplicates are removed", candidates: []int32{4, 2, 4, 2, 7}, limit: 0, want: []int32{2, 4, 7}, wantLen: 3},
		{name: "duplicates do not count toward the limit", candidates: []int32{1, 1, 1, 2}, limit: 2, want: []int32{1, 2}, wantLen: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := samplePartitions("pod-0", "orders", tt.candidates, tt.limit)

			if len(got) != tt.wantLen {
				t.Fatalf("len(sample) = %d, want %d (sample %v)", len(got), tt.wantLen, got)
			}
			if tt.want != nil && !reflect.DeepEqual(got, tt.want) {
				t.Errorf("sample = %v, want %v", got, tt.want)
			}
			if !slices.IsSorted(got) {
				t.Errorf("sample %v is not sorted", got)
			}
			for i := 1; i < len(got); i++ {
				if got[i] == got[i-1] {
					t.Errorf("sample %v has duplicate partition %d", got, got[i])
				}
			}
			for _, p := range got {
				if !slices.Contains(tt.candidates, p) {
					t.Errorf("sample %v has partition %d that is not a candidate", got, p)
				}
			}
		})
	}
}

func TestSamplePartitionsStableForSeed(t *testing.T) {
	t.Parallel()

	first := samplePartitions("pod-0", "orders", partitionRange(32), 4)
	for range 100 {
		if got := samplePartitions("pod-0", "orders", partitionRange(32), 4); !reflect.DeepEqual(got, first) {
			t.Fatalf("sample changed for the same seed: got %v, want %v", got, first)
		}
	}
}

func TestSamplePartitionsCandidateOrderDoesNotMatter(t *testing.T) {
	t.Parallel()

	ascending := partitionRange(16)
	descending := slices.Clone(ascending)
	slices.Reverse(descending)
	shuffled := []int32{7, 0, 13, 4, 15, 2, 9, 11, 1, 14, 6, 3, 12, 8, 10, 5}

	want := samplePartitions("pod-0", "orders", ascending, 3)
	for _, in := range [][]int32{descending, shuffled} {
		if got := samplePartitions("pod-0", "orders", in, 3); !reflect.DeepEqual(got, want) {
			t.Errorf("samplePartitions(%v) = %v, want %v", in, got, want)
		}
	}
}

func TestSamplePartitionsDifferentAcrossSeeds(t *testing.T) {
	t.Parallel()

	distinct := map[string]struct{}{}
	for i := range 10 {
		sample := samplePartitions(fmt.Sprintf("pod-%d", i), "orders", partitionRange(32), 3)
		distinct[fmt.Sprint(sample)] = struct{}{}
	}
	// The hash is deterministic, so this result does not change between runs.
	if len(distinct) < 8 {
		t.Errorf("10 seeds gave %d distinct samples, want at least 8", len(distinct))
	}
}

func TestSamplePartitionsDifferentAcrossTopics(t *testing.T) {
	t.Parallel()

	a := samplePartitions("pod-0", "orders", partitionRange(32), 3)
	b := samplePartitions("pod-0", "events", partitionRange(32), 3)
	if reflect.DeepEqual(a, b) {
		t.Errorf("same seed gave the same sample %v for two topics, want different samples", a)
	}
}

func TestSamplePartitionsCoversAllPartitions(t *testing.T) {
	t.Parallel()

	// Over many replicas, each partition must be in some sample.
	// If a partition is never examined, no replica sees a fault on it.
	counts := map[int32]int{}
	for i := range 100 {
		for _, p := range samplePartitions(fmt.Sprintf("pod-%d", i), "orders", partitionRange(12), 2) {
			counts[p]++
		}
	}
	for _, p := range partitionRange(12) {
		if counts[p] == 0 {
			t.Errorf("partition %d is in no sample of 100 seeds; counts %v", p, counts)
		}
	}
}

func TestSamplePartitionsGolden(t *testing.T) {
	t.Parallel()

	// These values pin the hash. If this test fails, the hash changed.
	// A changed hash moves each replica to a new sample. Make this change
	// only on purpose.
	tests := []struct {
		seed, topic string
		want        []int32
	}{
		{seed: "pod-0", topic: "orders", want: []int32{1, 4, 8}},
		{seed: "pod-1", topic: "orders", want: []int32{0, 5, 8}},
		{seed: "pod-0", topic: "events", want: []int32{1, 2, 11}},
	}
	for _, tt := range tests {
		if got := samplePartitions(tt.seed, tt.topic, partitionRange(12), 3); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("samplePartitions(%q, %q, 0..11, 3) = %v, want %v", tt.seed, tt.topic, got, tt.want)
		}
	}
}

func TestSamplePartitionsDoesNotChangeInput(t *testing.T) {
	t.Parallel()

	in := []int32{5, 3, 3, 1}
	before := slices.Clone(in)

	_ = samplePartitions("pod-0", "orders", in, 2)

	if !reflect.DeepEqual(in, before) {
		t.Errorf("samplePartitions changed its input: got %v, want %v", in, before)
	}
}

func TestPartitionScoreKeyHasNoAmbiguity(t *testing.T) {
	t.Parallel()

	if partitionScore("ab", "c", 1) == partitionScore("a", "bc", 1) {
		t.Error(`partitionScore("ab", "c", 1) = partitionScore("a", "bc", 1), want different scores`)
	}
	if partitionScore("a", "b", 12) == partitionScore("a", "b1", 2) {
		t.Error(`partitionScore("a", "b", 12) = partitionScore("a", "b1", 2), want different scores`)
	}
}

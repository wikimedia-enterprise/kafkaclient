package kafkahealth

import (
	"sync"
	"testing"

	"github.com/wikimedia-enterprise/kafkaclient"
)

func strPtr(s string) *string { return &s }

func TestConsumerOffsetStore_GetSetOffsets(t *testing.T) {
	t.Parallel()

	store := NewConsumerOffsetStore()

	if _, _, ok := store.GetOffsets("topic-a", 0); ok {
		t.Fatal("expected missing partition to return exists=false")
	}

	store.SetState("topic-a", 0, PartitionState{Position: 10, Commit: 9, StalledChecks: 2})
	st, ok := store.GetState("topic-a", 0)
	if !ok || st.Position != 10 || st.Commit != 9 || st.StalledChecks != 2 {
		t.Fatalf("unexpected state: %+v (ok=%v)", st, ok)
	}

	// SetOffsets resets StalledChecks to 0.
	store.SetOffsets("topic-a", 0, 15, 14)
	pos, commit, ok := store.GetOffsets("topic-a", 0)
	if !ok || pos != 15 || commit != 14 {
		t.Fatalf("unexpected offsets: pos=%d commit=%d ok=%v", pos, commit, ok)
	}
	st, _ = store.GetState("topic-a", 0)
	if st.StalledChecks != 0 {
		t.Fatalf("expected StalledChecks=0 after SetOffsets, got %d", st.StalledChecks)
	}
}

func TestConsumerOffsetStore_UpdateState(t *testing.T) {
	t.Parallel()

	store := NewConsumerOffsetStore()

	first := store.UpdateState("topic-a", 0, func(prev PartitionState, exists bool) PartitionState {
		if exists {
			t.Fatalf("expected exists=false on first update, got %+v", prev)
		}
		return PartitionState{Position: 10, Commit: 10, StalledChecks: 0}
	})
	if first.Position != 10 || first.StalledChecks != 0 {
		t.Fatalf("unexpected first state: %+v", first)
	}

	second := store.UpdateState("topic-a", 0, func(prev PartitionState, exists bool) PartitionState {
		if !exists {
			t.Fatal("expected exists=true on second update")
		}
		return PartitionState{Position: prev.Position, Commit: prev.Commit, StalledChecks: prev.StalledChecks + 1}
	})
	if second.StalledChecks != 1 {
		t.Fatalf("expected StalledChecks=1, got %+v", second)
	}
}

func TestConsumerOffsetStore_RevokePartitions(t *testing.T) {
	t.Parallel()

	store := NewConsumerOffsetStore()
	store.SetOffsets("topic-a", 0, 100, 95)
	store.SetOffsets("topic-a", 1, 200, 195)
	store.SetOffsets("topic-b", 0, 50, 50)

	store.RevokePartitions([]kafkaclient.TopicPartition{
		{Topic: nil, Partition: 0},
		{Topic: strPtr("topic-a"), Partition: 0},
		{Topic: strPtr("topic-b"), Partition: 0},
		{Topic: strPtr("unknown"), Partition: 3},
	})

	if _, _, ok := store.GetOffsets("topic-a", 0); ok {
		t.Fatal("expected topic-a[0] to be revoked")
	}
	if _, _, ok := store.GetOffsets("topic-a", 1); !ok {
		t.Fatal("expected topic-a[1] to remain")
	}
	if _, _, ok := store.GetOffsets("topic-b", 0); ok {
		t.Fatal("expected topic-b[0] to be revoked")
	}
}

func TestConsumerOffsetStore_PruneTopic(t *testing.T) {
	t.Parallel()

	store := NewConsumerOffsetStore()
	store.SetOffsets("topic-a", 0, 10, 10)
	store.SetOffsets("topic-a", 1, 20, 20)
	store.SetOffsets("topic-a", 2, 30, 30)

	store.PruneTopic("topic-a", map[int32]struct{}{1: {}})

	if _, _, ok := store.GetOffsets("topic-a", 0); ok {
		t.Fatal("expected partition 0 to be pruned")
	}
	if _, _, ok := store.GetOffsets("topic-a", 1); !ok {
		t.Fatal("expected partition 1 to remain")
	}
	if _, _, ok := store.GetOffsets("topic-a", 2); ok {
		t.Fatal("expected partition 2 to be pruned")
	}

	// Pruning with nil active removes the whole topic cleanly.
	store.PruneTopic("topic-a", nil)
	if _, _, ok := store.GetOffsets("topic-a", 1); ok {
		t.Fatal("expected partition 1 to be pruned when active is nil")
	}
	// Pruning an unknown topic is a no-op.
	store.PruneTopic("missing", nil)
}

func TestConsumerOffsetStore_ConcurrentAccess(t *testing.T) {
	t.Parallel()

	store := NewConsumerOffsetStore()
	const workers = 8
	const iters = 100

	partitions := []int32{0, 1, 2}
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			part := partitions[w%len(partitions)]
			for i := range iters {
				off := kafkaclient.Offset(i)
				store.SetOffsets("topic-a", part, off, off)
				_, _, _ = store.GetOffsets("topic-a", part)
				_, _ = store.GetState("topic-a", part)
				store.UpdateState("topic-a", part, func(prev PartitionState, _ bool) PartitionState {
					return PartitionState{Position: off, Commit: off, StalledChecks: prev.StalledChecks}
				})
				if i%10 == 0 {
					store.RevokePartitions([]kafkaclient.TopicPartition{
						{Topic: strPtr("topic-a"), Partition: part},
					})
				}
				if i%25 == 0 {
					store.PruneTopic("topic-a", map[int32]struct{}{0: {}, 1: {}, 2: {}})
				}
			}
		})
	}
	wg.Wait()
}

package kafkahealth

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wikimedia-enterprise/kafkaclient"
	"github.com/wikimedia-enterprise/kafkaclient/kafkaclienttest"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestConsumerCheck_ProgressIdleConsumerHealthy(t *testing.T) {
	t.Parallel()

	f := kafkaclienttest.NewFakeConsumer()
	f.AddAssignment("articles", 0)
	f.SetPartitionOffsets("articles", 0, 100, 100)
	f.SetPartitionWatermarks("articles", 0, 0, 100)

	chk := newCheck(t, f, ConsumerCheckConfig{
		Name:   "idle",
		Topics: []string{"articles"},
		MaxLag: 10,
	})

	// Repeated checks with no new messages (lag = 0) stay healthy.
	for i := range 5 {
		if err := chk.Check(context.Background()); err != nil {
			t.Fatalf("check %d: expected healthy idle consumer, got %v", i, err)
		}
	}

	// Backlog within MaxLag (lag = 10 <= MaxLag 10) with no progress stays healthy.
	f.SetPartitionWatermarks("articles", 0, 0, 110)
	for i := range 3 {
		if err := chk.Check(context.Background()); err != nil {
			t.Fatalf("within-threshold check %d: expected healthy, got %v", i, err)
		}
	}
}

func TestConsumerCheck_ProgressBulkIngestionWithForwardProgressHealthy(t *testing.T) {
	t.Parallel()

	f := kafkaclienttest.NewFakeConsumer()
	f.AddAssignment("articles", 0)
	f.SetPartitionOffsets("articles", 0, 100, 90)
	f.SetPartitionWatermarks("articles", 0, 0, 10000)

	chk := newCheck(t, f, ConsumerCheckConfig{
		Name:   "bulk",
		Topics: []string{"articles"},
		MaxLag: 50,
	})

	// Check 1: baseline.
	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("baseline check failed: %v", err)
	}

	// Check 2: position advances while committed has not flushed yet; lag still >> MaxLag.
	f.SetPartitionOffsets("articles", 0, 150, 90)
	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("position-progress check failed: %v", err)
	}

	// Check 3: committed advances while position holds steady; lag still >> MaxLag.
	f.SetPartitionOffsets("articles", 0, 150, 150)
	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("commit-progress check failed: %v", err)
	}
}

func TestConsumerCheck_ProgressStuckRequiresBacklogAndSustainedNoProgress(t *testing.T) {
	t.Parallel()

	f := kafkaclienttest.NewFakeConsumer()
	f.AddAssignment("articles", 0)
	f.SetPartitionOffsets("articles", 0, 100, 100)
	f.SetPartitionWatermarks("articles", 0, 0, 200)

	chk := newCheck(t, f, ConsumerCheckConfig{
		Name:             "stuck",
		Topics:           []string{"articles"},
		MaxLag:           50,
		MinStalledChecks: 2,
	})

	// Check 1: baseline observation -> healthy.
	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("baseline check should pass: %v", err)
	}

	// Check 2: stalled once (< MinStalledChecks=2) -> within grace, healthy.
	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("first stalled check should be within grace: %v", err)
	}

	// Check 3: stalled twice (== MinStalledChecks=2) with lag 100 > MaxLag 50 -> unhealthy.
	err := chk.Check(context.Background())
	if err == nil {
		t.Fatal("expected unhealthy after sustained lack of progress with backlog")
	}

	var stalled *PartitionStalledError
	if !errors.As(err, &stalled) {
		t.Fatalf("Check() = %v, want *PartitionStalledError", err)
	}
	if stalled.Topic != "articles" || stalled.Partition != 0 || stalled.Lag != 100 || stalled.MaxLag != 50 || stalled.StalledChecks != 2 {
		t.Fatalf("unexpected PartitionStalledError: %+v", stalled)
	}

	// Check 4: consumer resumes progress -> healthy and stall counter resets.
	f.SetPartitionOffsets("articles", 0, 120, 110)
	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("expected recovery once progress resumes, got %v", err)
	}

	// Check 5: single stalled check after recovery is back within grace.
	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("expected reset grace after recovery, got %v", err)
	}
}

func TestConsumerCheck_ProgressMultiPartitionChecksEveryAssignedPartition(t *testing.T) {
	t.Parallel()

	f := kafkaclienttest.NewFakeConsumer()
	f.AddAssignment("articles", 0, 1, 2)
	f.SetPartitionOffsets("articles", 0, 100, 100)
	f.SetPartitionWatermarks("articles", 0, 0, 100)
	f.SetPartitionOffsets("articles", 1, 100, 100)
	f.SetPartitionWatermarks("articles", 1, 0, 100)
	f.SetPartitionOffsets("articles", 2, 100, 100)
	f.SetPartitionWatermarks("articles", 2, 0, 500)

	chk := newCheck(t, f, ConsumerCheckConfig{
		Name:   "multi-part",
		Topics: []string{"articles"},
		MaxLag: 20,
	})

	// Baseline.
	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("baseline check failed: %v", err)
	}

	// Partitions 0 and 1 advance; partition 2 stays stuck with lag 400 > 20.
	f.SetPartitionOffsets("articles", 0, 110, 110)
	f.SetPartitionWatermarks("articles", 0, 0, 110)
	f.SetPartitionOffsets("articles", 1, 120, 120)
	f.SetPartitionWatermarks("articles", 1, 0, 120)

	err := chk.Check(context.Background())
	var stalled *PartitionStalledError
	if !errors.As(err, &stalled) || stalled.Topic != "articles" || stalled.Partition != 2 || stalled.Lag != 400 {
		t.Fatalf("Check() = %v, want *PartitionStalledError for articles partition 2 lag 400", err)
	}
}

func TestConsumerCheck_ProgressCombinedWithReadAccessProbe(t *testing.T) {
	t.Parallel()

	f := kafkaclienttest.NewFakeConsumer()
	f.AddAssignment("articles", 0, 1)
	f.SetPartitionOffsets("articles", 0, 100, 100)
	f.SetPartitionWatermarks("articles", 0, 0, 100)
	f.SetPartitionOffsets("articles", 1, 100, 100)
	f.SetPartitionWatermarks("articles", 1, 0, 500)

	chk := newCheck(t, f, ConsumerCheckConfig{
		Topics:          []string{"articles"},
		ReadAccessProbe: true,
		MaxLag:          20,
	})

	// Baseline passes both probes.
	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("baseline Check() = %v, want nil", err)
	}

	// Second check: read access succeeds, but partition 1 is stalled -> Check fails.
	err := chk.Check(context.Background())
	var stalled *PartitionStalledError
	if !errors.As(err, &stalled) || stalled.Partition != 1 {
		t.Fatalf("Check() = %v, want *PartitionStalledError on partition 1", err)
	}
}

func TestConsumerCheck_ProgressReuseExistingStore(t *testing.T) {
	t.Parallel()

	store := NewConsumerOffsetStore()
	// Pre-populate baseline in a shared store (for example across check restarts).
	store.SetOffsets("articles", 0, 100, 100)

	f := kafkaclienttest.NewFakeConsumer()
	f.AddAssignment("articles", 0)
	f.SetPartitionOffsets("articles", 0, 100, 100)
	f.SetPartitionWatermarks("articles", 0, 0, 250)

	chk, err := NewConsumerCheckWithStore(f, ConsumerCheckConfig{
		Topics: []string{"articles"},
		MaxLag: 50,
	}, store)
	if err != nil {
		t.Fatalf("NewConsumerCheckWithStore() = %v, want nil", err)
	}

	// Immediately detects stall against the reused baseline.
	err = chk.Check(context.Background())
	var stalled *PartitionStalledError
	if !errors.As(err, &stalled) || stalled.Lag != 150 {
		t.Fatalf("Check() = %v, want *PartitionStalledError with lag 150", err)
	}

	// Nil store falls back to a fresh store without error.
	chk2, err := NewConsumerCheckWithStore(f, ConsumerCheckConfig{
		Topics: []string{"articles"},
		MaxLag: 50,
	}, nil)
	if err != nil {
		t.Fatalf("NewConsumerCheckWithStore(nil store) = %v, want nil", err)
	}
	if err := chk2.Check(context.Background()); err != nil {
		t.Fatalf("first Check() with fresh store = %v, want nil baseline", err)
	}
}

func TestConsumerCheck_ComputeLagEdgeCases(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		low, high int64
		pos, com  kafkaclient.Offset
		want      int64
	}{
		{"normal lag", 0, 500, 460, 450, 50},
		{"caught up", 0, 500, 500, 500, 0},
		{"committed ahead of watermark clamped", 0, 500, 505, 505, 0},
		{"empty partition uncommitted", 0, 0, kafkaclient.OffsetInvalid, kafkaclient.OffsetInvalid, 0},
		{"uncommitted falls back to position", 0, 500, 480, kafkaclient.OffsetInvalid, 20},
		{"both unset falls back to low watermark", 100, 500, kafkaclient.OffsetInvalid, kafkaclient.OffsetInvalid, 400},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := computeLag(tc.low, tc.high, tc.pos, tc.com); got != tc.want {
				t.Fatalf("computeLag(%d,%d,%d,%d) = %d, want %d", tc.low, tc.high, tc.pos, tc.com, got, tc.want)
			}
		})
	}
}

func TestConsumerCheck_RebalanceSuppressionAndStabilization(t *testing.T) {
	t.Parallel()

	f := kafkaclienttest.NewFakeConsumer()
	f.AddAssignment("articles", 0)
	f.SetPartitionOffsets("articles", 0, 100, 100)
	f.SetPartitionWatermarks("articles", 0, 0, 500)

	clk := newFakeClock()
	store := NewConsumerOffsetStore()
	chk, err := NewConsumerCheckWithStore(f, ConsumerCheckConfig{
		Name:                 "rebalance",
		Topics:               []string{"articles"},
		MaxLag:               10,
		RequireAssignment:    true,
		RebalanceGracePeriod: 30 * time.Second,
		RebalanceTimeout:     2 * time.Minute,
	}, store)
	if err != nil {
		t.Fatalf("NewConsumerCheckWithStore() = %v", err)
	}
	chk.now = clk.Now

	// Establish initial baseline before rebalance.
	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("baseline check failed: %v", err)
	}

	// Rebalance begins: partitions revoked, Assignment() is now empty.
	part0 := []kafkaclient.TopicPartition{{Topic: strPtr("articles"), Partition: 0}}
	chk.OnRevoked(context.Background(), part0)
	f.ClearAssignment()

	if _, _, exists := store.GetOffsets("articles", 0); exists {
		t.Fatal("expected revoked partition state to be cleared from store")
	}

	// Health checks are suppressed while rebalance is active.
	clk.Advance(10 * time.Second)
	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("expected suppression during active rebalance, got %v", err)
	}

	// Rebalance completes: partition reassigned, still inside RebalanceGracePeriod.
	f.AddAssignment("articles", 0)
	chk.OnAssigned(context.Background(), part0)

	clk.Advance(15 * time.Second)
	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("expected suppression during RebalanceGracePeriod, got %v", err)
	}

	// Stabilization window expires: first check captures fresh baseline -> healthy.
	clk.Advance(20 * time.Second)
	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("first check after stabilization should capture fresh baseline, got %v", err)
	}

	// Next check with no progress and lag > MaxLag -> unhealthy.
	if err := chk.Check(context.Background()); err == nil {
		t.Fatal("expected unhealthy after stabilization when consumer remains stalled")
	}
}

func TestConsumerCheck_ProcessRebalanceEvents(t *testing.T) {
	t.Parallel()

	f := kafkaclienttest.NewFakeConsumer()
	f.AddAssignment("articles", 0)
	f.SetPartitionOffsets("articles", 0, 100, 100)
	f.SetPartitionWatermarks("articles", 0, 0, 500)

	clk := newFakeClock()
	store := NewConsumerOffsetStore()
	chk, err := NewConsumerCheckWithStore(f, ConsumerCheckConfig{
		Topics:               []string{"articles"},
		MaxLag:               10,
		RequireAssignment:    true,
		RebalanceGracePeriod: 10 * time.Second,
	}, store)
	if err != nil {
		t.Fatalf("NewConsumerCheckWithStore() = %v", err)
	}
	chk.now = clk.Now

	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("baseline check failed: %v", err)
	}

	part0 := []kafkaclient.TopicPartition{{Topic: strPtr("articles"), Partition: 0}}

	// Value RevokedPartitions event suppresses checks and clears store.
	chk.ProcessRebalance(context.Background(), kafkaclient.RevokedPartitions{Partitions: part0})
	f.ClearAssignment()
	if _, _, exists := store.GetOffsets("articles", 0); exists {
		t.Fatal("expected ProcessRebalance(RevokedPartitions) to clear store")
	}
	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("expected suppression after RevokedPartitions, got %v", err)
	}

	// Value AssignedPartitions event exits rebalance and starts grace period.
	f.AddAssignment("articles", 0)
	chk.ProcessRebalance(context.Background(), kafkaclient.AssignedPartitions{Partitions: part0})
	clk.Advance(5 * time.Second)
	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("expected suppression inside grace period after AssignedPartitions, got %v", err)
	}

	// Pointer forms and unrelated/nil events are handled safely.
	chk.ProcessRebalance(context.Background(), &kafkaclient.RevokedPartitions{Partitions: part0})
	chk.ProcessRebalance(context.Background(), &kafkaclient.AssignedPartitions{Partitions: part0})
	chk.ProcessRebalance(context.Background(), (*kafkaclient.RevokedPartitions)(nil))
	chk.ProcessRebalance(context.Background(), (*kafkaclient.AssignedPartitions)(nil))
	chk.ProcessRebalance(context.Background(), nil)

	clk.Advance(15 * time.Second)
	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("fresh baseline after grace period failed: %v", err)
	}
	if err := chk.Check(context.Background()); err == nil {
		t.Fatal("expected stall error on second check after grace period")
	}
}

func TestConsumerCheck_RebalanceTimeoutResumesChecks(t *testing.T) {
	t.Parallel()

	f := kafkaclienttest.NewFakeConsumer()
	f.AddAssignment("articles", 0)
	f.SetPartitionOffsets("articles", 0, 100, 100)
	f.SetPartitionWatermarks("articles", 0, 0, 500)

	clk := newFakeClock()
	chk := newCheck(t, f, ConsumerCheckConfig{
		Name:              "rebalance-timeout",
		Topics:            []string{"articles"},
		MaxLag:            10,
		RequireAssignment: true,
		RebalanceTimeout:  time.Minute,
	})
	chk.now = clk.Now

	// Revoke without a matching OnAssigned (e.g. stuck group rebalance).
	chk.OnRevoked(context.Background(), []kafkaclient.TopicPartition{{Topic: strPtr("articles"), Partition: 0}})
	f.ClearAssignment()

	clk.Advance(30 * time.Second)
	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("expected suppression before RebalanceTimeout, got %v", err)
	}

	// Once RebalanceTimeout elapses, checks resume and report missing assignments.
	clk.Advance(31 * time.Second)
	if err := chk.Check(context.Background()); err == nil {
		t.Fatal("expected error once RebalanceTimeout elapsed with no assignments")
	}
}

func TestConsumerCheck_ProgressEmptyAssignmentAndPruning(t *testing.T) {
	t.Parallel()

	store := NewConsumerOffsetStore()
	store.SetOffsets("articles", 0, 100, 100)
	store.SetOffsets("events", 0, 50, 50)

	f := kafkaclienttest.NewFakeConsumer()
	// Empty assignment with RequireAssignment=false prunes store and passes.
	chk, err := NewConsumerCheckWithStore(f, ConsumerCheckConfig{
		Topics: []string{"articles", "events"},
		MaxLag: 10,
	}, store)
	if err != nil {
		t.Fatalf("NewConsumerCheckWithStore() = %v", err)
	}
	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("empty assignment with RequireAssignment=false = %v, want nil", err)
	}
	if _, _, ok := store.GetOffsets("articles", 0); ok {
		t.Fatal("expected stale articles[0] to be pruned on empty assignment")
	}

	// Partial topic assignment: events has no partitions, articles has partition 0.
	store.SetOffsets("events", 0, 50, 50)
	f.AddAssignment("articles", 0)
	f.SetPartitionOffsets("articles", 0, 10, 10)
	f.SetPartitionWatermarks("articles", 0, 0, 10)
	if err := chk.Check(context.Background()); err != nil {
		t.Fatalf("partial topic assignment = %v, want nil", err)
	}
	if _, _, ok := store.GetOffsets("events", 0); ok {
		t.Fatal("expected stale events[0] to be pruned when events has no assignment")
	}
}

func TestConsumerCheck_ProgressErrorPaths(t *testing.T) {
	t.Parallel()

	t.Run("assignment error", func(t *testing.T) {
		t.Parallel()
		f := kafkaclienttest.NewFakeConsumer()
		f.SetAssignmentError(errors.New("assign boom"))
		chk := newCheck(t, f, ConsumerCheckConfig{Topics: []string{"articles"}, MaxLag: 10})
		if err := chk.Check(context.Background()); err == nil || !strings.Contains(err.Error(), "assign boom") {
			t.Fatalf("Check() = %v, want error containing assign boom", err)
		}
	})

	t.Run("position/committed/watermark errors", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			name   string
			mutate func(*kafkaclienttest.FakeConsumer)
			want   string
		}{
			{"position err", func(f *kafkaclienttest.FakeConsumer) { f.SetPositionError(errors.New("pos err")) }, "pos err"},
			{"empty position", func(f *kafkaclienttest.FakeConsumer) { f.SetEmptyPosition(true) }, "missing position response"},
			{"committed err", func(f *kafkaclienttest.FakeConsumer) { f.SetCommittedError(errors.New("com err")) }, "com err"},
			{"empty committed", func(f *kafkaclienttest.FakeConsumer) { f.SetEmptyCommitted(true) }, "missing committed offset response"},
			{"watermark err", func(f *kafkaclienttest.FakeConsumer) { f.SetPartitionError("articles", 0, errors.New("wm err")) }, "wm err"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				f := kafkaclienttest.NewFakeConsumer()
				f.AddAssignment("articles", 0)
				tc.mutate(f)
				chk := newCheck(t, f, ConsumerCheckConfig{Topics: []string{"articles"}, MaxLag: 10})
				err := chk.Check(context.Background())
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("Check() = %v, want error containing %q", err, tc.want)
				}
			})
		}
	})

	t.Run("context deadline during watermark query", func(t *testing.T) {
		t.Parallel()
		f := kafkaclienttest.NewFakeConsumer()
		f.AddAssignment("articles", 0)
		f.SetQueryDelay(200 * time.Millisecond)
		chk := newCheck(t, f, ConsumerCheckConfig{
			Topics:         []string{"articles"},
			MaxLag:         10,
			RequestTimeout: time.Second,
		})
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		err := chk.Check(ctx)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Check() = %v, want context.DeadlineExceeded", err)
		}
	})
}

func TestConsumerCheck_ConcurrentProgressCheckAndRebalance(t *testing.T) {
	t.Parallel()

	f := kafkaclienttest.NewFakeConsumer()
	f.AddAssignment("articles", 0)
	f.SetPartitionOffsets("articles", 0, 100, 100)
	f.SetPartitionWatermarks("articles", 0, 0, 100)

	chk := newCheck(t, f, ConsumerCheckConfig{
		Name:                 "race",
		Topics:               []string{"articles"},
		MaxLag:               10,
		RebalanceGracePeriod: time.Millisecond,
	})

	part0 := []kafkaclient.TopicPartition{{Topic: strPtr("articles"), Partition: 0}}

	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			_ = chk.Check(context.Background())
		}
	})
	wg.Go(func() {
		for range 100 {
			chk.OnRevoked(context.Background(), part0)
			chk.OnAssigned(context.Background(), part0)
		}
	})
	wg.Wait()
}

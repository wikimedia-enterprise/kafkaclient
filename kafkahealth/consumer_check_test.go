package kafkahealth

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wikimedia-enterprise/kafkaclient/kafkaclienttest"
)

// This line makes sure that the fake satisfies ConsumerClient.
var _ ConsumerClient = (*kafkaclienttest.FakeConsumer)(nil)

// queriedPartitions returns the queried partitions for each topic.
func queriedPartitions(f *kafkaclienttest.FakeConsumer) map[string][]int32 {
	out := map[string][]int32{}
	for _, q := range f.Queries() {
		out[q.Topic] = append(out[q.Topic], q.Partition)
	}
	return out
}

func newCheck(t *testing.T, f *kafkaclienttest.FakeConsumer, cfg ConsumerCheckConfig) *ConsumerCheck {
	t.Helper()
	c, err := NewConsumerCheck(f, cfg)
	if err != nil {
		t.Fatalf("NewConsumerCheck() = %v", err)
	}
	return c
}

func TestConsumerCheck(t *testing.T) {
	t.Parallel()

	errBroker := errors.New("broker down")

	tests := []struct {
		name  string
		cfg   ConsumerCheckConfig
		setup func(f *kafkaclienttest.FakeConsumer)

		// wantErr contains substrings of the error. Nil means healthy.
		wantErr []string
		// wantQueries, if not nil, is the exact set of queried partitions.
		wantQueries map[string][]int32
		// wantQueryCount, if not nil, is the number of queried partitions for each topic.
		wantQueryCount map[string]int
	}{
		{
			name: "partition 0 down, others up",
			cfg:  ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}},
			setup: func(f *kafkaclienttest.FakeConsumer) {
				f.AddAssignment("orders", 0, 1, 2)
				f.SetPartitionError("orders", 0, errBroker)
			},
			wantQueries: map[string][]int32{"orders": {0, 1, 2}},
		},
		{
			name: "all partitions down",
			cfg:  ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}},
			setup: func(f *kafkaclienttest.FakeConsumer) {
				f.AddAssignment("orders", 0, 1, 2)
				for p := range int32(3) {
					f.SetPartitionError("orders", p, errBroker)
				}
			},
			wantErr: []string{`topic "orders"`, "0 of 3", "partition 0: broker down", "partition 1", "partition 2"},
		},
		{
			name: "quorum 2 of 3, one down",
			cfg:  ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}, QuorumPerTopic: 2},
			setup: func(f *kafkaclienttest.FakeConsumer) {
				f.AddAssignment("orders", 0, 1, 2)
				f.SetPartitionError("orders", 1, errBroker)
			},
		},
		{
			name: "quorum 2 of 3, two down",
			cfg:  ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}, QuorumPerTopic: 2},
			setup: func(f *kafkaclienttest.FakeConsumer) {
				f.AddAssignment("orders", 0, 1, 2)
				f.SetPartitionError("orders", 0, errBroker)
				f.SetPartitionError("orders", 2, errBroker)
			},
			wantErr: []string{`topic "orders"`, "1 of 3", "quorum is 2", "partition 0", "partition 2"},
		},
		{
			name: "each assigned partition of each topic is checked",
			cfg:  ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a", "b"}},
			setup: func(f *kafkaclienttest.FakeConsumer) {
				f.AddAssignment("a", 3, 0, 2, 1)
				f.AddAssignment("b", 5, 1)
			},
			wantQueries: map[string][]int32{"a": {0, 1, 2, 3}, "b": {1, 5}},
		},
		{
			name: "topics not in config are not checked",
			cfg:  ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}},
			setup: func(f *kafkaclienttest.FakeConsumer) {
				f.AddAssignment("orders", 0)
				f.AddAssignment("other", 0, 1)
			},
			wantQueries: map[string][]int32{"orders": {0}},
		},
		{
			name:        "empty assignment is healthy",
			cfg:         ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}},
			setup:       func(*kafkaclienttest.FakeConsumer) {},
			wantQueries: map[string][]int32{},
		},
		{
			name:    "empty assignment fails with RequireAssignment",
			cfg:     ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}, RequireAssignment: true},
			setup:   func(*kafkaclienttest.FakeConsumer) {},
			wantErr: []string{"no partitions assigned", "orders"},
		},
		{
			name:        "assignment for other topics only is healthy",
			cfg:         ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}},
			setup:       func(f *kafkaclienttest.FakeConsumer) { f.AddAssignment("other", 0) },
			wantQueries: map[string][]int32{},
		},
		{
			name: "topic without assignment is skipped in assigned only",
			cfg:  ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a", "b"}},
			setup: func(f *kafkaclienttest.FakeConsumer) {
				f.AddAssignment("a", 0)
				f.AddTopic("b", 4)
			},
			wantQueries: map[string][]int32{"a": {0}},
		},
		{
			name:    "assignment error",
			cfg:     ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}},
			setup:   func(f *kafkaclienttest.FakeConsumer) { f.SetAssignmentError(errBroker) },
			wantErr: []string{"get assignment", "broker down"},
		},
		{
			name: "max partitions bounds the assigned partitions",
			cfg:  ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}, MaxPartitionsPerTopic: 3},
			setup: func(f *kafkaclienttest.FakeConsumer) {
				f.AddAssignment("orders", 0, 1, 2, 3, 4, 5, 6, 7, 8, 9)
			},
			wantQueryCount: map[string]int{"orders": 3},
		},
		{
			name: "sample mode with no assignment uses metadata",
			cfg: ConsumerCheckConfig{
				ReadAccessProbe:       true,
				Topics:                []string{"orders"},
				PartitionSelection:    Sample,
				SampleSeed:            "pod-0",
				MaxPartitionsPerTopic: 3,
			},
			setup:          func(f *kafkaclienttest.FakeConsumer) { f.AddTopic("orders", 12) },
			wantQueryCount: map[string]int{"orders": 3},
		},
		{
			name:  "sample mode ignores the assignment",
			cfg:   ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}, PartitionSelection: Sample, SampleSeed: "pod-0"},
			setup: func(f *kafkaclienttest.FakeConsumer) { f.AddAssignment("orders", 7); f.AddTopic("orders", 4) },
			// MaxPartitionsPerTopic is 0, thus all partitions in the metadata.
			wantQueries: map[string][]int32{"orders": {0, 1, 2, 3}},
		},
		{
			name: "sample mode with partition 0 down",
			cfg:  ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}, PartitionSelection: Sample, SampleSeed: "pod-0"},
			setup: func(f *kafkaclienttest.FakeConsumer) {
				f.AddTopic("orders", 3)
				f.SetPartitionError("orders", 0, errBroker)
			},
		},
		{
			name:    "sample mode with topic not in metadata",
			cfg:     ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}, PartitionSelection: Sample, SampleSeed: "pod-0"},
			setup:   func(*kafkaclienttest.FakeConsumer) {},
			wantErr: []string{`topic "orders"`, "not in metadata"},
		},
		{
			name:    "sample mode with metadata error",
			cfg:     ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}, PartitionSelection: Sample, SampleSeed: "pod-0"},
			setup:   func(f *kafkaclienttest.FakeConsumer) { f.SetMetadataError(errBroker) },
			wantErr: []string{`topic "orders"`, "get metadata", "broker down"},
		},
		{
			name: "sample mode: one topic missing, other topic still checked",
			cfg:  ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a", "b"}, PartitionSelection: Sample, SampleSeed: "pod-0"},
			setup: func(f *kafkaclienttest.FakeConsumer) {
				f.AddTopic("b", 2)
			},
			wantErr:     []string{`topic "a"`, "not in metadata"},
			wantQueries: map[string][]int32{"b": {0, 1}},
		},
		{
			name: "assigned then sample falls back for a topic without assignment",
			cfg:  ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a", "b"}, PartitionSelection: AssignedThenSample, SampleSeed: "pod-0"},
			setup: func(f *kafkaclienttest.FakeConsumer) {
				f.AddAssignment("a", 1)
				f.AddTopic("a", 4)
				f.AddTopic("b", 2)
			},
			wantQueries: map[string][]int32{"a": {1}, "b": {0, 1}},
		},
		{
			name: "multiple failed topics are all named",
			cfg:  ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a", "b"}},
			setup: func(f *kafkaclienttest.FakeConsumer) {
				f.AddAssignment("a", 0)
				f.AddAssignment("b", 4)
				f.SetPartitionError("a", 0, errBroker)
				f.SetPartitionError("b", 4, errBroker)
			},
			wantErr: []string{`topic "a"`, "partition 0", `topic "b"`, "partition 4"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := kafkaclienttest.NewFakeConsumer()
			tt.setup(f)
			err := newCheck(t, f, tt.cfg).Check(context.Background())

			if tt.wantErr == nil {
				if err != nil {
					t.Fatalf("Check() = %v, want nil", err)
				}
			} else {
				if err == nil {
					t.Fatalf("Check() = nil, want error with %q", tt.wantErr)
				}
				for _, want := range tt.wantErr {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("Check() = %q, want it to contain %q", err, want)
					}
				}
			}

			got := queriedPartitions(f)
			if tt.wantQueries != nil && !reflect.DeepEqual(got, tt.wantQueries) {
				t.Errorf("queried partitions = %v, want %v", got, tt.wantQueries)
			}
			for topic, n := range tt.wantQueryCount {
				if len(got[topic]) != n {
					t.Errorf("topic %q: %d partitions queried (%v), want %d", topic, len(got[topic]), got[topic], n)
				}
			}
		})
	}
}

func TestConsumerCheckErrorsAreInspectable(t *testing.T) {
	t.Parallel()

	errBroker := errors.New("broker down")
	f := kafkaclienttest.NewFakeConsumer()
	f.AddAssignment("orders", 0, 1)
	f.SetPartitionError("orders", 0, errBroker)
	f.SetPartitionError("orders", 1, errBroker)

	err := newCheck(t, f, ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}}).Check(context.Background())

	var qe *TopicQuorumError
	if !errors.As(err, &qe) {
		t.Fatalf("Check() = %v, want a *TopicQuorumError", err)
	}
	if qe.Topic != "orders" || !reflect.DeepEqual(qe.FailedPartitions(), []int32{0, 1}) {
		t.Errorf("TopicQuorumError = %s %v, want orders [0 1]", qe.Topic, qe.FailedPartitions())
	}
	if !errors.Is(err, errBroker) {
		t.Error("errors.Is(err, errBroker) = false, want true")
	}
}

func TestConsumerCheckAssignedOnlyDoesNotGetMetadata(t *testing.T) {
	t.Parallel()

	f := kafkaclienttest.NewFakeConsumer()
	f.AddTopic("orders", 3)
	if err := newCheck(t, f, ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}}).Check(context.Background()); err != nil {
		t.Fatalf("Check() = %v, want nil", err)
	}
	if n := f.MetadataCalls(); n != 0 {
		t.Errorf("GetMetadata calls = %d, want 0", n)
	}
}

func TestConsumerCheckSampleIsDifferentAcrossReplicas(t *testing.T) {
	t.Parallel()

	distinct := map[string]struct{}{}
	for _, seed := range []string{"pod-0", "pod-1", "pod-2", "pod-3", "pod-4"} {
		f := kafkaclienttest.NewFakeConsumer()
		f.AddTopic("orders", 32)
		cfg := ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}, PartitionSelection: Sample, SampleSeed: seed, MaxPartitionsPerTopic: 3}
		if err := newCheck(t, f, cfg).Check(context.Background()); err != nil {
			t.Fatalf("seed %q: Check() = %v, want nil", seed, err)
		}
		distinct[fmt.Sprint(queriedPartitions(f)["orders"])] = struct{}{}
	}
	if len(distinct) < 2 {
		t.Errorf("5 replicas queried %d distinct samples, want more than 1", len(distinct))
	}
}

func TestConsumerCheckContextAlreadyCancelled(t *testing.T) {
	t.Parallel()

	f := kafkaclienttest.NewFakeConsumer()
	f.AddAssignment("orders", 0, 1, 2)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := newCheck(t, f, ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}}).Check(ctx)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Check() = %v, want context.Canceled", err)
	}
	if q := f.Queries(); len(q) != 0 {
		t.Errorf("queries = %v, want none", q)
	}
}

func TestConsumerCheckContextDeadline(t *testing.T) {
	t.Parallel()

	f := kafkaclienttest.NewFakeConsumer()
	f.AddAssignment("orders", 0, 1, 2)
	f.SetQueryDelay(10 * time.Second)
	cfg := ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}, RequestTimeout: 10 * time.Second}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := newCheck(t, f, cfg).Check(ctx)
	elapsed := time.Since(start)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Check() = %v, want context.DeadlineExceeded", err)
	}
	if elapsed > 2*time.Second {
		t.Errorf("Check() took %s, want it to stop near the 50ms deadline", elapsed)
	}
}

func TestConsumerCheckQueryTimeout(t *testing.T) {
	t.Parallel()

	t.Run("request timeout is used", func(t *testing.T) {
		t.Parallel()

		f := kafkaclienttest.NewFakeConsumer()
		f.AddAssignment("orders", 0)
		cfg := ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}, RequestTimeout: 250 * time.Millisecond}
		if err := newCheck(t, f, cfg).Check(context.Background()); err != nil {
			t.Fatalf("Check() = %v, want nil", err)
		}
		if q := f.Queries(); len(q) != 1 || q[0].TimeoutMs != 250 {
			t.Errorf("queries = %+v, want one query with TimeoutMs 250", q)
		}
	})

	t.Run("ctx deadline shortens the timeout", func(t *testing.T) {
		t.Parallel()

		f := kafkaclienttest.NewFakeConsumer()
		f.AddAssignment("orders", 0)
		cfg := ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}, RequestTimeout: time.Minute}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := newCheck(t, f, cfg).Check(ctx); err != nil {
			t.Fatalf("Check() = %v, want nil", err)
		}
		if q := f.Queries(); len(q) != 1 || q[0].TimeoutMs > 5000 || q[0].TimeoutMs < 1 {
			t.Errorf("queries = %+v, want one query with TimeoutMs in 1..5000", q)
		}
	})

	t.Run("slow partition fails at its timeout", func(t *testing.T) {
		t.Parallel()

		f := kafkaclienttest.NewFakeConsumer()
		f.AddAssignment("orders", 0)
		f.SetQueryDelay(time.Second)
		cfg := ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}, RequestTimeout: 20 * time.Millisecond}
		err := newCheck(t, f, cfg).Check(context.Background())
		if !errors.Is(err, kafkaclienttest.ErrQueryTimeout) {
			t.Errorf("Check() = %v, want ErrQueryTimeout", err)
		}
	})
}

func TestConsumerCheckConcurrentUse(t *testing.T) {
	t.Parallel()

	f := kafkaclienttest.NewFakeConsumer()
	f.AddAssignment("orders", 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11)
	f.SetPartitionError("orders", 3, errors.New("down"))
	c := newCheck(t, f, ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}})

	errs := make(chan error, 8)
	for range 8 {
		go func() { errs <- c.Check(context.Background()) }()
	}
	for range 8 {
		if err := <-errs; err != nil {
			t.Errorf("Check() = %v, want nil", err)
		}
	}
}

func TestNewConsumerCheck(t *testing.T) {
	t.Parallel()

	if _, err := NewConsumerCheck(nil, ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}}); err == nil {
		t.Error("NewConsumerCheck(nil, ...) = nil error, want error")
	}

	_, err := NewConsumerCheck(kafkaclienttest.NewFakeConsumer(), ConsumerCheckConfig{ReadAccessProbe: true})
	if err == nil || !strings.Contains(err.Error(), "at least one topic") {
		t.Errorf("NewConsumerCheck with no topics = %v, want config error", err)
	}

	_, err = NewConsumerCheck(kafkaclienttest.NewFakeConsumer(), ConsumerCheckConfig{Topics: []string{"orders"}})
	if err == nil || !strings.Contains(err.Error(), "no probe is enabled") {
		t.Errorf("NewConsumerCheck with no probe = %v, want config error", err)
	}

	c := newCheck(t, kafkaclienttest.NewFakeConsumer(), ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"orders"}})
	if c.Name() != DefaultName {
		t.Errorf("Name() = %q, want %q", c.Name(), DefaultName)
	}
	if c.Type() != "kafka" {
		t.Errorf("Type() = %q, want %q", c.Type(), "kafka")
	}

	c = newCheck(t, kafkaclienttest.NewFakeConsumer(), ConsumerCheckConfig{ReadAccessProbe: true, Name: "custom", Topics: []string{"orders"}})
	if c.Name() != "custom" {
		t.Errorf("Name() = %q, want %q", c.Name(), "custom")
	}
}

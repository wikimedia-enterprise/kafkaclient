package kafkahealth

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
)

var errDown = errors.New("leader not available")

// results makes partition results. A partition in down has an error.
func results(partitions []int32, down ...int32) []partitionResult {
	out := make([]partitionResult, len(partitions))
	for i, p := range partitions {
		out[i] = partitionResult{Partition: p}
		for _, d := range down {
			if p == d {
				out[i].Err = errDown
			}
		}
	}
	return out
}

func TestEffectiveQuorum(t *testing.T) {
	t.Parallel()

	tests := []struct {
		quorum, checked, want int
	}{
		{quorum: 1, checked: 3, want: 1},
		{quorum: 2, checked: 3, want: 2},
		{quorum: 3, checked: 3, want: 3},
		{quorum: 5, checked: 3, want: 3}, // Capped at checked.
		{quorum: 2, checked: 1, want: 1}, // Capped at checked.
		{quorum: 0, checked: 3, want: 1}, // Less than 1 counts as 1.
		{quorum: -4, checked: 3, want: 1},
		{quorum: 1, checked: 0, want: 0}, // Nothing checked.
	}
	for _, tt := range tests {
		if got := effectiveQuorum(tt.quorum, tt.checked); got != tt.want {
			t.Errorf("effectiveQuorum(%d, %d) = %d, want %d", tt.quorum, tt.checked, got, tt.want)
		}
	}
}

func TestDecideTopic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		results     []partitionResult
		quorum      int
		wantErr     bool
		wantFailed  []int32
		wantQuorum  int
		wantChecked int
		wantPassed  int
	}{
		{
			name:    "all pass",
			results: results([]int32{0, 1, 2}),
			quorum:  1,
		},
		{
			name:    "partition 0 down, others up, quorum 1",
			results: results([]int32{0, 1, 2}, 0),
			quorum:  1,
		},
		{
			name:        "all down",
			results:     results([]int32{0, 1, 2}, 0, 1, 2),
			quorum:      1,
			wantErr:     true,
			wantFailed:  []int32{0, 1, 2},
			wantQuorum:  1,
			wantChecked: 3,
			wantPassed:  0,
		},
		{
			name:    "quorum 2 of 3, one down",
			results: results([]int32{0, 1, 2}, 1),
			quorum:  2,
		},
		{
			name:        "quorum 2 of 3, two down",
			results:     results([]int32{0, 1, 2}, 0, 2),
			quorum:      2,
			wantErr:     true,
			wantFailed:  []int32{0, 2},
			wantQuorum:  2,
			wantChecked: 3,
			wantPassed:  1,
		},
		{
			name:    "quorum more than checked is capped, all pass",
			results: results([]int32{4, 7}),
			quorum:  5,
		},
		{
			name:        "quorum more than checked is capped, one down",
			results:     results([]int32{4, 7}, 7),
			quorum:      5,
			wantErr:     true,
			wantFailed:  []int32{7},
			wantQuorum:  2,
			wantChecked: 2,
			wantPassed:  1,
		},
		{
			name:    "no results passes",
			results: nil,
			quorum:  1,
		},
		{
			name:        "quorum 0 counts as 1",
			results:     results([]int32{0}, 0),
			quorum:      0,
			wantErr:     true,
			wantFailed:  []int32{0},
			wantQuorum:  1,
			wantChecked: 1,
			wantPassed:  0,
		},
		{
			name:        "failed partitions are sorted",
			results:     results([]int32{9, 3, 6}, 9, 3, 6),
			quorum:      1,
			wantErr:     true,
			wantFailed:  []int32{3, 6, 9},
			wantQuorum:  1,
			wantChecked: 3,
			wantPassed:  0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := decideTopic("orders", tt.results, tt.quorum)
			if !tt.wantErr {
				if err != nil {
					t.Fatalf("decideTopic() = %v, want nil", err)
				}
				return
			}

			var qe *TopicQuorumError
			if !errors.As(err, &qe) {
				t.Fatalf("decideTopic() = %v (%T), want *TopicQuorumError", err, err)
			}
			if qe.Topic != "orders" {
				t.Errorf("Topic = %q, want %q", qe.Topic, "orders")
			}
			if got := qe.FailedPartitions(); !reflect.DeepEqual(got, tt.wantFailed) {
				t.Errorf("FailedPartitions() = %v, want %v", got, tt.wantFailed)
			}
			if qe.Quorum != tt.wantQuorum || qe.Checked != tt.wantChecked || qe.Passed != tt.wantPassed {
				t.Errorf("quorum/checked/passed = %d/%d/%d, want %d/%d/%d",
					qe.Quorum, qe.Checked, qe.Passed, tt.wantQuorum, tt.wantChecked, tt.wantPassed)
			}
		})
	}
}

func TestTopicQuorumErrorMessage(t *testing.T) {
	t.Parallel()

	err := decideTopic("orders", results([]int32{0, 1, 2}, 2, 0), 2)
	if err == nil {
		t.Fatal("decideTopic() = nil, want error")
	}

	want := `topic "orders": 1 of 3 partitions passed, quorum is 2; ` +
		`failed: partition 0: leader not available, partition 2: leader not available`
	if err.Error() != want {
		t.Errorf("Error() =\n%s\nwant\n%s", err, want)
	}
}

func TestTopicQuorumErrorUnwrap(t *testing.T) {
	t.Parallel()

	in := []partitionResult{
		{Partition: 0, Err: context.DeadlineExceeded},
		{Partition: 1, Err: errDown},
	}
	err := decideTopic("orders", in, 1)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("errors.Is(err, context.DeadlineExceeded) = false, want true")
	}
	if !errors.Is(err, errDown) {
		t.Errorf("errors.Is(err, errDown) = false, want true")
	}

	var pe *PartitionError
	if !errors.As(err, &pe) {
		t.Fatalf("errors.As(err, *PartitionError) = false, want true")
	}
	if pe.Topic != "orders" || pe.Partition != 0 {
		t.Errorf("first PartitionError = %s/%d, want orders/0", pe.Topic, pe.Partition)
	}
}

func TestDecideQuorum(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		results    map[string][]partitionResult
		quorum     int
		wantTopics []string // Topics that must fail, in this order.
	}{
		{
			name:    "no topics",
			results: nil,
			quorum:  1,
		},
		{
			name: "all topics pass",
			results: map[string][]partitionResult{
				"a": results([]int32{0, 1}, 0),
				"b": results([]int32{0, 1}, 1),
			},
			quorum: 1,
		},
		{
			name: "one topic fails, other passes",
			results: map[string][]partitionResult{
				"a": results([]int32{0, 1}),
				"b": results([]int32{0, 1}, 0, 1),
			},
			quorum:     1,
			wantTopics: []string{"b"},
		},
		{
			name: "failed topics are in ascending order",
			results: map[string][]partitionResult{
				"c": results([]int32{0}, 0),
				"a": results([]int32{0}, 0),
				"b": results([]int32{0}),
			},
			quorum:     1,
			wantTopics: []string{"a", "c"},
		},
		{
			name: "quorum applies to each topic",
			results: map[string][]partitionResult{
				"a": results([]int32{0, 1, 2}, 0),    // 2 of 3 pass.
				"b": results([]int32{0, 1, 2}, 0, 1), // 1 of 3 pass.
			},
			quorum:     2,
			wantTopics: []string{"b"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := decideQuorum(tt.results, tt.quorum)
			if len(tt.wantTopics) == 0 {
				if err != nil {
					t.Fatalf("decideQuorum() = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("decideQuorum() = nil, want failures for %v", tt.wantTopics)
			}

			joined, ok := err.(interface{ Unwrap() []error })
			if !ok {
				t.Fatalf("decideQuorum() = %T, want a joined error", err)
			}
			var gotTopics []string
			for _, e := range joined.Unwrap() {
				var qe *TopicQuorumError
				if !errors.As(e, &qe) {
					t.Fatalf("joined error %v is not *TopicQuorumError", e)
				}
				gotTopics = append(gotTopics, qe.Topic)
			}
			if !reflect.DeepEqual(gotTopics, tt.wantTopics) {
				t.Errorf("failed topics = %v, want %v", gotTopics, tt.wantTopics)
			}
			for _, topic := range tt.wantTopics {
				if !strings.Contains(err.Error(), `topic "`+topic+`"`) {
					t.Errorf("error %q does not name topic %q", err, topic)
				}
			}
		})
	}
}

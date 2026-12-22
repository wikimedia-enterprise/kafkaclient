package kafkahealth

import (
	"strings"
	"testing"
	"time"
)

func TestConsumerCheckConfigWithDefaults(t *testing.T) {
	t.Parallel()

	got := ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a"}}.WithDefaults()

	if got.Name != DefaultName {
		t.Errorf("Name = %q, want %q", got.Name, DefaultName)
	}
	if got.PartitionSelection != DefaultPartitionSelection {
		t.Errorf("PartitionSelection = %q, want %q", got.PartitionSelection, DefaultPartitionSelection)
	}
	if got.QuorumPerTopic != DefaultQuorumPerTopic {
		t.Errorf("QuorumPerTopic = %d, want %d", got.QuorumPerTopic, DefaultQuorumPerTopic)
	}
	if got.RequestTimeout != DefaultRequestTimeout {
		t.Errorf("RequestTimeout = %s, want %s", got.RequestTimeout, DefaultRequestTimeout)
	}
	if got.MinStalledChecks != DefaultMinStalledChecks {
		t.Errorf("MinStalledChecks = %d, want %d", got.MinStalledChecks, DefaultMinStalledChecks)
	}
	if got.RebalanceTimeout != DefaultRebalanceTimeout {
		t.Errorf("RebalanceTimeout = %s, want %s", got.RebalanceTimeout, DefaultRebalanceTimeout)
	}
	if got.MaxPartitionsPerTopic != 0 {
		t.Errorf("MaxPartitionsPerTopic = %d, want 0 (no limit)", got.MaxPartitionsPerTopic)
	}
	if got.RequireAssignment {
		t.Error("RequireAssignment = true, want false")
	}

	// A probe is enabled only on purpose. WithDefaults does not enable a probe.
	if (ConsumerCheckConfig{}).WithDefaults().ReadAccessProbe {
		t.Error("WithDefaults enabled ReadAccessProbe, want it unchanged")
	}
	if (ConsumerCheckConfig{}).WithDefaults().MaxLag != 0 {
		t.Error("WithDefaults changed MaxLag, want 0")
	}
}

func TestConsumerCheckConfigWithDefaultsKeepsExplicitValues(t *testing.T) {
	t.Parallel()

	in := ConsumerCheckConfig{
		ReadAccessProbe:       true,
		Name:                  "custom",
		Topics:                []string{"a"},
		PartitionSelection:    Sample,
		MaxPartitionsPerTopic: 4,
		QuorumPerTopic:        2,
		SampleSeed:            "pod-1",
		RequestTimeout:        3 * time.Second,
		MaxLag:                100,
		MinStalledChecks:      3,
		RebalanceGracePeriod:  15 * time.Second,
		RebalanceTimeout:      5 * time.Minute,
	}
	got := in.WithDefaults()

	if got.Name != in.Name || got.PartitionSelection != in.PartitionSelection ||
		got.MaxPartitionsPerTopic != in.MaxPartitionsPerTopic || got.QuorumPerTopic != in.QuorumPerTopic ||
		got.SampleSeed != in.SampleSeed || got.RequestTimeout != in.RequestTimeout ||
		got.MaxLag != in.MaxLag || got.MinStalledChecks != in.MinStalledChecks ||
		got.RebalanceGracePeriod != in.RebalanceGracePeriod || got.RebalanceTimeout != in.RebalanceTimeout {
		t.Errorf("WithDefaults changed explicit values: got %+v, want %+v", got, in)
	}
}

func TestConsumerCheckConfigWithDefaultsCopiesTopics(t *testing.T) {
	t.Parallel()

	topics := []string{"a", "b"}
	got := ConsumerCheckConfig{ReadAccessProbe: true, Topics: topics}.WithDefaults()
	topics[0] = "changed"

	if got.Topics[0] != "a" {
		t.Errorf("Topics[0] = %q after caller changed its slice, want %q", got.Topics[0], "a")
	}
}

func TestConsumerCheckConfigValidate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		cfg     ConsumerCheckConfig
		wantErr []string // Each substring must be in the error. Nil means no error.
	}{
		{
			name: "minimal config is valid",
			cfg:  ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a"}},
		},
		{
			name: "assigned only with require assignment is valid",
			cfg:  ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a"}, PartitionSelection: AssignedOnly, RequireAssignment: true},
		},
		{
			name: "sample with seed and limit is valid",
			cfg: ConsumerCheckConfig{
				ReadAccessProbe:       true,
				Topics:                []string{"a", "b"},
				PartitionSelection:    Sample,
				SampleSeed:            "pod-1",
				MaxPartitionsPerTopic: 3,
				QuorumPerTopic:        2,
			},
		},
		{
			name: "sample with no limit is valid",
			cfg:  ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a"}, PartitionSelection: Sample, SampleSeed: "pod-1"},
		},
		{
			name: "assigned then sample with seed is valid",
			cfg:  ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a"}, PartitionSelection: AssignedThenSample, SampleSeed: "pod-1"},
		},
		{
			name: "quorum equal to max partitions is valid",
			cfg:  ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a"}, MaxPartitionsPerTopic: 2, QuorumPerTopic: 2},
		},
		{
			name: "quorum with no limit is valid",
			cfg:  ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a"}, QuorumPerTopic: 10},
		},
		{
			name:    "no topics",
			cfg:     ConsumerCheckConfig{ReadAccessProbe: true},
			wantErr: []string{"at least one topic"},
		},
		{
			name:    "no probe enabled",
			cfg:     ConsumerCheckConfig{Topics: []string{"a"}},
			wantErr: []string{"no probe is enabled", "ReadAccessProbe"},
		},
		{
			name:    "empty topic name",
			cfg:     ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a", ""}},
			wantErr: []string{"topics[1]", "empty"},
		},
		{
			name:    "duplicate topic",
			cfg:     ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a", "b", "a"}},
			wantErr: []string{"topics[2]", `"a"`, "duplicate"},
		},
		{
			name:    "unknown partition selection",
			cfg:     ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a"}, PartitionSelection: "random"},
			wantErr: []string{`"random"`, "not known"},
		},
		{
			name:    "negative max partitions",
			cfg:     ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a"}, MaxPartitionsPerTopic: -1},
			wantErr: []string{"max partitions per topic", "negative"},
		},
		{
			name:    "negative quorum",
			cfg:     ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a"}, QuorumPerTopic: -1},
			wantErr: []string{"quorum per topic", "negative"},
		},
		{
			name:    "quorum more than max partitions",
			cfg:     ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a"}, MaxPartitionsPerTopic: 2, QuorumPerTopic: 3},
			wantErr: []string{"quorum per topic: 3", "max partitions per topic 2"},
		},
		{
			name:    "sample without seed",
			cfg:     ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a"}, PartitionSelection: Sample},
			wantErr: []string{"sample seed", `"sample"`},
		},
		{
			name:    "assigned then sample without seed",
			cfg:     ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a"}, PartitionSelection: AssignedThenSample},
			wantErr: []string{"sample seed", `"assigned_then_sample"`},
		},
		{
			name:    "require assignment with sample",
			cfg:     ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a"}, PartitionSelection: Sample, SampleSeed: "pod-1", RequireAssignment: true},
			wantErr: []string{"require assignment"},
		},
		{
			name: "require assignment with assigned then sample",
			cfg: ConsumerCheckConfig{
				ReadAccessProbe:    true,
				Topics:             []string{"a"},
				PartitionSelection: AssignedThenSample,
				SampleSeed:         "pod-1",
				RequireAssignment:  true,
			},
			wantErr: []string{"require assignment"},
		},
		{
			name:    "negative request timeout",
			cfg:     ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a"}, RequestTimeout: -time.Second},
			wantErr: []string{"request timeout", "negative"},
		},
		{
			name: "max lag alone enables progress probe",
			cfg:  ConsumerCheckConfig{Topics: []string{"a"}, MaxLag: 100},
		},
		{
			name: "both read access and max lag enabled",
			cfg: ConsumerCheckConfig{
				ReadAccessProbe:      true,
				Topics:               []string{"a"},
				MaxLag:               100,
				MinStalledChecks:     3,
				RebalanceGracePeriod: 10 * time.Second,
				RebalanceTimeout:     time.Minute,
			},
		},
		{
			name:    "negative max lag",
			cfg:     ConsumerCheckConfig{ReadAccessProbe: true, Topics: []string{"a"}, MaxLag: -1},
			wantErr: []string{"max lag", "negative"},
		},
		{
			name:    "negative min stalled checks",
			cfg:     ConsumerCheckConfig{Topics: []string{"a"}, MaxLag: 10, MinStalledChecks: -1},
			wantErr: []string{"min stalled checks", "negative"},
		},
		{
			name:    "negative rebalance grace period",
			cfg:     ConsumerCheckConfig{Topics: []string{"a"}, MaxLag: 10, RebalanceGracePeriod: -time.Second},
			wantErr: []string{"rebalance grace period", "negative"},
		},
		{
			name:    "negative rebalance timeout",
			cfg:     ConsumerCheckConfig{Topics: []string{"a"}, MaxLag: 10, RebalanceTimeout: -time.Second},
			wantErr: []string{"rebalance timeout", "negative"},
		},
		{
			name: "all errors are returned",
			cfg: ConsumerCheckConfig{
				ReadAccessProbe:       true,
				PartitionSelection:    Sample,
				MaxPartitionsPerTopic: -1,
				QuorumPerTopic:        -1,
			},
			wantErr: []string{"at least one topic", "max partitions per topic", "quorum per topic", "sample seed"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.cfg.Validate()
			if tt.wantErr == nil {
				if err != nil {
					t.Fatalf("Validate() = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("Validate() = nil, want error with %q", tt.wantErr)
			}
			for _, want := range tt.wantErr {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("Validate() = %q, want it to contain %q", err, want)
				}
			}
		})
	}
}

package config

import (
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

// Experiment defines a reproducible RIFT fault & correctness test.
type Experiment struct {
	ID          string            `yaml:"id" json:"id"`
	Name        string            `yaml:"name" json:"name"`
	Target      string            `yaml:"target" json:"target"` // qdrant | weaviate | toyrep
	ComposeFile string            `yaml:"compose_file,omitempty" json:"compose_file,omitempty"`
	NodeAddrs   []string          `yaml:"node_addrs,omitempty" json:"node_addrs,omitempty"`
	Claims      []string          `yaml:"claims" json:"claims"`
	Collection  CollectionSection `yaml:"collection" json:"collection"`
	WriteOpts   WriteSection      `yaml:"write_opts" json:"write_opts"`
	ReadOpts    ReadSection       `yaml:"read_opts" json:"read_opts"`
	SearchOpts  SearchSection     `yaml:"search_opts" json:"search_opts"`
	Workload    WorkloadSection   `yaml:"workload" json:"workload"`
	Faults      []FaultSpec       `yaml:"faults,omitempty" json:"faults,omitempty"`
	Checks      ChecksSection     `yaml:"checks" json:"checks"`
	Seeds       []int64           `yaml:"seeds,omitempty" json:"seeds,omitempty"`
	ToyRep      ToyRepSection     `yaml:"toyrep,omitempty" json:"toyrep,omitempty"`
}

type CollectionSection struct {
	Name                   string `yaml:"name" json:"name"`
	Dim                    int    `yaml:"dim" json:"dim"`
	Distance               string `yaml:"distance" json:"distance"`
	ReplicationFactor      int    `yaml:"replication_factor" json:"replication_factor"`
	ShardNumber            int    `yaml:"shard_number" json:"shard_number"`
	WriteConsistencyFactor int    `yaml:"write_consistency_factor" json:"write_consistency_factor"`
	DeletionStrategy       string `yaml:"deletion_strategy,omitempty" json:"deletion_strategy,omitempty"`
	AsyncReplication       bool   `yaml:"async_replication" json:"async_replication"`
}

type WriteSection struct {
	Wait        bool   `yaml:"wait" json:"wait"`
	Ordering    string `yaml:"ordering,omitempty" json:"ordering,omitempty"`
	Consistency string `yaml:"consistency,omitempty" json:"consistency,omitempty"`
}

type ReadSection struct {
	Consistency string `yaml:"consistency,omitempty" json:"consistency,omitempty"`
}

type SearchSection struct {
	Consistency string `yaml:"consistency,omitempty" json:"consistency,omitempty"`
	Exact       bool   `yaml:"exact" json:"exact"`
}

type WorkloadSection struct {
	Points                 int  `yaml:"points" json:"points"`
	Dim                    int  `yaml:"dim" json:"dim"`
	HotSetSize             int  `yaml:"hot_set_size" json:"hot_set_size"`
	Clients                int  `yaml:"clients" json:"clients"`
	UpsertPct              int  `yaml:"upsert_pct" json:"upsert_pct"`
	DeletePct              int  `yaml:"delete_pct" json:"delete_pct"`
	GetPct                 int  `yaml:"get_pct" json:"get_pct"`
	SearchPct              int  `yaml:"search_pct" json:"search_pct"`
	QueryCount             int  `yaml:"query_count" json:"query_count"`
	TopK                   int  `yaml:"top_k" json:"top_k"`
	WarmupSec              int  `yaml:"warmup_sec" json:"warmup_sec"`
	FaultSec               int  `yaml:"fault_sec" json:"fault_sec"`
	QuiesceSec             int  `yaml:"quiesce_sec" json:"quiesce_sec"`
	FinalReadSec           int  `yaml:"final_read_sec" json:"final_read_sec"`
	OpIntervalMs           int  `yaml:"op_interval_ms" json:"op_interval_ms"`
	ExactSearchDuringFault bool `yaml:"exact_search_during_fault" json:"exact_search_during_fault"`
}

type FaultSpec struct {
	Kind        string  `yaml:"kind" json:"kind"`
	AtSec       int     `yaml:"at_sec" json:"at_sec"`
	DurationSec int     `yaml:"duration_sec" json:"duration_sec"`
	NodeIndex   int     `yaml:"node_index" json:"node_index"` // -1 means seed-chosen or leader
	DelayMs     int     `yaml:"delay_ms,omitempty" json:"delay_ms,omitempty"`
	JitterMs    int     `yaml:"jitter_ms,omitempty" json:"jitter_ms,omitempty"`
	LossPct     float64 `yaml:"loss_pct,omitempty" json:"loss_pct,omitempty"`
	SkewMs      int64   `yaml:"skew_ms,omitempty" json:"skew_ms,omitempty"`
}

type ChecksSection struct {
	Porcupine           bool `yaml:"porcupine" json:"porcupine"`
	Durability          bool `yaml:"durability" json:"durability"`
	DeleteDurability    bool `yaml:"delete_durability" json:"delete_durability"`
	Convergence         bool `yaml:"convergence" json:"convergence"`
	StalenessAllowed    bool `yaml:"staleness_allowed" json:"staleness_allowed"`
	ResurrectionAllowed bool `yaml:"resurrection_allowed" json:"resurrection_allowed"`
	Recall              bool `yaml:"recall" json:"recall"`
}

type ToyRepSection struct {
	BugDropAckWrite          bool `yaml:"bug_drop_ack_write" json:"bug_drop_ack_write"`
	BugResurrectDelete       bool `yaml:"bug_resurrect_delete" json:"bug_resurrect_delete"`
	BugStaleReadQuorum       bool `yaml:"bug_stale_read_quorum" json:"bug_stale_read_quorum"`
	BugStaleReadOne          bool `yaml:"bug_stale_read_one" json:"bug_stale_read_one"`
	BugDelayConvergence      bool `yaml:"bug_delay_convergence" json:"bug_delay_convergence"`
	BugSearchIndexLag        bool `yaml:"bug_search_index_lag" json:"bug_search_index_lag"`
	BugIllegalAckDuringFault bool `yaml:"bug_illegal_ack_during_fault" json:"bug_illegal_ack_during_fault"`
	BugGhostSearchHit        bool `yaml:"bug_ghost_search_hit" json:"bug_ghost_search_hit"`
	BugTornVector            bool `yaml:"bug_torn_vector" json:"bug_torn_vector"`
	ConvergenceDelayMs       int  `yaml:"convergence_delay_ms,omitempty" json:"convergence_delay_ms,omitempty"`
}

// ValidClaims is the canonical set of claim IDs defined in docs/guarantees/.
var ValidClaims = map[string]bool{
	"Q1": true, "Q2": true, "Q3": true, "Q4": true, "Q5": true, "Q6": true, "Q7": true,
	"W1": true, "W2": true, "W3": true, "W4": true, "W5": true, "W6": true, "W7": true, "W8": true,
}

// ValidFaultKinds enumerates supported fault injection actions.
var ValidFaultKinds = map[string]bool{
	"kill_restart":         true,
	"kill_leader":          true,
	"kill_all_restart":     true,
	"stop_start":           true,
	"pause":                true,
	"partition":            true,
	"asymmetric_partition": true,
	"bridge_partition":     true,
	"netem_delay":          true,
	"netem_loss":           true,
	"move_shard":           true,
	"move_and_kill_sender": true,
	"clock_skew":           true,
}

// PorcupineAllowedClaims lists claims that reason about single-key linearizability / staleness.
var PorcupineAllowedClaims = map[string]bool{
	"Q2": true, "Q3": true, "Q4": true, "Q5": true, "Q7": true,
	"W2": true, "W3": true, "W7": true, "W8": true,
}

// Load reads and validates an experiment YAML file.
func Load(path string) (*Experiment, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read experiment %s: %w", path, err)
	}
	var exp Experiment
	if err := yaml.Unmarshal(data, &exp); err != nil {
		return nil, fmt.Errorf("parse experiment %s: %w", path, err)
	}
	exp.ApplyDefaults()
	if err := exp.Validate(); err != nil {
		return nil, fmt.Errorf("invalid experiment %s: %w", path, err)
	}
	return &exp, nil
}

// ApplyDefaults populates sensible defaults where optional fields are omitted.
func (e *Experiment) ApplyDefaults() {
	if e.Collection.Dim == 0 {
		e.Collection.Dim = 128
	}
	if e.Collection.Distance == "" {
		e.Collection.Distance = "cosine"
	}
	if e.Collection.ReplicationFactor == 0 {
		e.Collection.ReplicationFactor = 3
	}
	if e.Collection.ShardNumber == 0 {
		e.Collection.ShardNumber = 1
	}
	if e.Workload.Dim == 0 {
		e.Workload.Dim = e.Collection.Dim
	}
	if e.Workload.Points == 0 {
		e.Workload.Points = 10000
	}
	if e.Workload.HotSetSize == 0 {
		e.Workload.HotSetSize = 50
	}
	if e.Workload.Clients == 0 {
		e.Workload.Clients = 10
	}
	if e.Workload.QueryCount == 0 {
		e.Workload.QueryCount = 200
	}
	if e.Workload.TopK == 0 {
		e.Workload.TopK = 10
	}
	if e.Workload.WarmupSec == 0 {
		e.Workload.WarmupSec = 3
	}
	if e.Workload.QuiesceSec == 0 {
		e.Workload.QuiesceSec = 5
	}
	if e.Workload.FinalReadSec == 0 {
		e.Workload.FinalReadSec = 2
	}
	if e.Workload.OpIntervalMs == 0 {
		e.Workload.OpIntervalMs = 20
	}
	if len(e.Seeds) == 0 {
		e.Seeds = []int64{1}
	}
}

// Validate enforces RIFT correctness rules on experiment configuration.
func (e *Experiment) Validate() error {
	if strings.TrimSpace(e.ID) == "" {
		return fmt.Errorf("id is required")
	}
	switch e.Target {
	case "qdrant", "weaviate", "toyrep":
	default:
		return fmt.Errorf("unsupported target %q (want qdrant|weaviate|toyrep)", e.Target)
	}
	if len(e.Claims) == 0 {
		return fmt.Errorf("Hard Rule #2: experiment must cite at least one claim ID from docs/guarantees/")
	}
	for _, c := range e.Claims {
		if !ValidClaims[c] {
			return fmt.Errorf("Hard Rule #2: unknown claim ID %q", c)
		}
	}
	if e.Collection.Name == "" {
		return fmt.Errorf("collection.name is required")
	}
	if e.Workload.Dim <= 0 || e.Workload.Points <= 0 || e.Workload.HotSetSize <= 0 {
		return fmt.Errorf("workload dim, points, and hot_set_size must be positive")
	}
	if e.Workload.HotSetSize > e.Workload.Points {
		return fmt.Errorf("workload.hot_set_size (%d) cannot exceed workload.points (%d)", e.Workload.HotSetSize, e.Workload.Points)
	}
	if e.Workload.Clients <= 0 {
		return fmt.Errorf("workload.clients must be positive")
	}
	sum := e.Workload.UpsertPct + e.Workload.DeletePct + e.Workload.GetPct + e.Workload.SearchPct
	if sum != 100 {
		return fmt.Errorf("workload percentages must sum to 100, got %d", sum)
	}
	for _, f := range e.Faults {
		if !ValidFaultKinds[f.Kind] {
			return fmt.Errorf("unknown fault kind %q", f.Kind)
		}
	}
	if e.Checks.Porcupine {
		aligned := false
		for _, c := range e.Claims {
			if PorcupineAllowedClaims[c] {
				aligned = true
				break
			}
		}
		if !aligned {
			return fmt.Errorf("checks.porcupine=true requires at least one linearizability/staleness claim (e.g. Q3, W3, W7)")
		}
	}
	return nil
}

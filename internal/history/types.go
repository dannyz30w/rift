package history

import (
	"rift/internal/adapter"
	"rift/internal/config"
)

// Op matches the canonical RIFT history operation schema (Blueprint Section 7).
type Op struct {
	Client   int    `json:"client"`
	ID       uint64 `json:"id"`
	Kind     string `json:"kind"` // upsert | delete | get | search
	Node     string `json:"node"`
	Key      uint64 `json:"key"`
	Rev      uint64 `json:"rev"`
	Call     int64  `json:"call"`   // monotonic nanoseconds
	Return   int64  `json:"return"` // monotonic nanoseconds
	Output   any    `json:"output,omitempty"`
	ErrClass string `json:"err_class"` // ok | definite | indeterminate
	Phase    string `json:"phase,omitempty"`
}

// GetOutput captures the decoded outcome of a Get operation.
type GetOutput struct {
	Found bool   `json:"found"`
	Rev   uint64 `json:"rev"`
}

// SearchOutput captures compact summary hits from an online Search operation.
type SearchOutput struct {
	Hits []adapter.Hit `json:"hits"`
}

// FaultEvent records a fault injection window in run.json.
type FaultEvent struct {
	Kind               string `json:"kind"`
	Target             string `json:"target"`
	StartNano          int64  `json:"start_nano"`
	EndNano            int64  `json:"end_nano"`
	EffectiveStartNano int64  `json:"effective_start_nano,omitempty"`
	EffectiveEndNano   int64  `json:"effective_end_nano,omitempty"`
	Details            string `json:"details,omitempty"`
}

// RunMeta is saved as run.json in every results/<run-id>/ directory (Hard Rule #5).
type RunMeta struct {
	RunID         string             `json:"run_id"`
	ExperimentID  string             `json:"experiment_id"`
	Name          string             `json:"name"`
	Target        string             `json:"target"`
	Seed          int64              `json:"seed"`
	DBVersion     string             `json:"db_version"`
	HarnessVer    string             `json:"harness_version"`
	StartedAt     string             `json:"started_at"`
	FinishedAt    string             `json:"finished_at"`
	Claims        []string           `json:"claims"`
	Nodes         []adapter.Node     `json:"nodes"`
	FaultSchedule []FaultEvent       `json:"fault_schedule"`
	Config        *config.Experiment `json:"config"`
}

// ConvergenceProbe records a periodic replica-agreement sample during quiesce.
type ConvergenceProbe struct {
	TimestampNano int64 `json:"timestamp_nano"`
	ElapsedMs     int64 `json:"elapsed_ms"`
	Agreed        bool  `json:"agreed"`
	MismatchKeys  int   `json:"mismatch_keys"`
}

// StoredState is saved as stored_state.json and represents S (plus initial bulk load).
type StoredState struct {
	InitialRevs       map[uint64]uint64          `json:"initial_revs,omitempty"`
	BaselineRevs      map[uint64]uint64          `json:"baseline_revs,omitempty"`
	NodeDumps         map[string][]adapter.Point `json:"node_dumps"`
	StrongDump        []adapter.Point            `json:"strong_dump"`
	LocalSamples      map[string][]adapter.Point `json:"local_samples,omitempty"`
	ExpectedHolders   int                        `json:"expected_holders,omitempty"`
	DumpErrors        []string                   `json:"dump_errors,omitempty"`
	ConvergenceProbes []ConvergenceProbe         `json:"convergence_probes,omitempty"`
	ConvergedAtMs     int64                      `json:"converged_at_ms"`
	PostQuiesceAgreed bool                       `json:"post_quiesce_agreed"`
}

// QuerySnapshot captures search results R for one query in a named phase.
type QuerySnapshot struct {
	QueryIndex int           `json:"query_index"`
	Hits       []adapter.Hit `json:"hits"`
	ErrClass   string        `json:"err_class"`
	LatencyMs  float64       `json:"latency_ms"`
}

// ServedQueries is saved as served_queries.json and represents R for the fixed 200 queries.
type ServedQueries struct {
	TopK       int                        `json:"top_k"`
	Queries    [][]float32                `json:"queries"`
	Phases     map[string][]QuerySnapshot `json:"phases"` // baseline | fault | fault_exact | post_quiesce
	PhaseTimes map[string]int64           `json:"phase_times,omitempty"`
}

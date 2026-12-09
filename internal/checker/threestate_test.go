package checker

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"rift/internal/adapter"
	"rift/internal/history"
)

func TestIsAckUpsertLostTable(t *testing.T) {
	tests := []struct {
		name     string
		ops      []history.Op
		initRev  uint64
		stored   adapter.Point
		exists   bool
		wantLost bool
	}{
		{
			name:     "cold key intact",
			initRev:  1,
			stored:   adapter.Point{ID: 1, Rev: 1},
			exists:   true,
			wantLost: false,
		},
		{
			name:     "cold key missing without indet delete",
			initRev:  1,
			exists:   false,
			wantLost: true,
		},
		{
			name: "indeterminate delete excuses missing key",
			ops: []history.Op{
				{Key: 1, Kind: "upsert", Rev: 5, Call: 10, Return: 20, ErrClass: "ok"},
				{Key: 1, Kind: "delete", Call: 30, Return: 40, ErrClass: "indeterminate"},
			},
			exists:   false,
			wantLost: false,
		},
		{
			name: "indeterminate delete NEVER excuses stale revision rollback",
			ops: []history.Op{
				{Key: 1, Kind: "upsert", Rev: 1, Call: 1, Return: 5, ErrClass: "ok"},
				{Key: 1, Kind: "upsert", Rev: 5, Call: 10, Return: 20, ErrClass: "ok"},
				{Key: 1, Kind: "delete", Call: 30, Return: 40, ErrClass: "indeterminate"},
			},
			stored:   adapter.Point{ID: 1, Rev: 1},
			exists:   true,
			wantLost: true,
		},
		{
			name: "concurrent acked upsert can supersede",
			ops: []history.Op{
				{Key: 1, Kind: "upsert", Rev: 2, Call: 10, Return: 30, ErrClass: "ok"},
				{Key: 1, Kind: "upsert", Rev: 3, Call: 15, Return: 25, ErrClass: "ok"},
			},
			stored:   adapter.Point{ID: 1, Rev: 3},
			exists:   true,
			wantLost: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			init := map[uint64]uint64{}
			if tc.initRev > 0 {
				init[1] = tc.initRev
			}
			expMap := BuildExpectedState(tc.ops, init)
			gotLost, _ := isAckUpsertLost(expMap[1], tc.stored, tc.exists)
			if gotLost != tc.wantLost {
				t.Fatalf("got lost=%v want=%v", gotLost, tc.wantLost)
			}
		})
	}
}

func TestFindDivergentKeysPresenceAbsence(t *testing.T) {
	stored := history.StoredState{
		NodeDumps: map[string][]adapter.Point{
			"n1": {{ID: 1, Rev: 2}, {ID: 42, Rev: 5}},
			"n2": {{ID: 1, Rev: 2}},
		},
	}
	div := findDivergentKeys(stored)
	if len(div) != 1 || div[0] != 42 {
		t.Fatalf("expected divergent key [42], got %v", div)
	}
}

func TestEvaluateFaultErrorsAndRecallDisabled(t *testing.T) {
	exp := baseToyRepExperiment("TEST-HARNESS", "Harness error surfacing", []string{"W2", "W6"})
	exp.Checks.Porcupine = false
	exp.Checks.Recall = false

	meta := history.RunMeta{
		RunID:        "test-run",
		ExperimentID: "TEST-HARNESS",
		Target:       "toyrep",
		Seed:         1,
		Claims:       []string{"W2", "W6"},
		FaultSchedule: []history.FaultEvent{
			{Kind: "partition", Target: "node1", Details: "fault error: docker exec failed"},
		},
	}
	stored := history.StoredState{
		StrongDump:        []adapter.Point{{ID: 1, Rev: 1, Vector: []float32{1, 0}}},
		PostQuiesceAgreed: true,
	}
	served := history.ServedQueries{
		TopK:    1,
		Queries: [][]float32{{0, 1}},
		Phases: map[string][]history.QuerySnapshot{
			"post_quiesce": {{QueryIndex: 0, ErrClass: "ok", Hits: []adapter.Hit{}}}, // would miss if recall checked
		},
	}
	v, err := Evaluate(exp, meta, nil, stored, served, "")
	if err != nil {
		t.Fatalf("Evaluate failed: %v", err)
	}
	if v.Status != "harness-error" {
		t.Fatalf("expected status=harness-error, got %s", v.Status)
	}
	if v.Buckets[BucketApproximation].Count != 0 {
		t.Fatalf("expected 0 approximation anomalies when checks.recall=false, got %d", v.Buckets[BucketApproximation].Count)
	}
}

func TestFindIllegalWriteAcksAndGhostSearchHits(t *testing.T) {
	exp := baseToyRepExperiment("TEST-ORACLE", "Oracle unit test", []string{"Q2", "W5"})
	exp.WriteOpts.Consistency = "ALL"

	ops := []history.Op{
		{Key: 7, Kind: "upsert", Rev: 2, Call: 1000, Return: 2000, ErrClass: "ok"},
		{Key: 9, Kind: "upsert", Rev: 1, Call: 100, Return: 200, ErrClass: "ok"},
		{Key: 9, Kind: "delete", Call: 300, Return: 400, ErrClass: "ok"},
	}
	faults := []history.FaultEvent{
		{Kind: "kill_restart", Target: "node1", StartNano: 500, EndNano: 3000, EffectiveStartNano: 800, EffectiveEndNano: 2500},
	}
	illegal := findIllegalWriteAcks(exp, ops, faults)
	if len(illegal) != 1 || illegal[0].Key != 7 {
		t.Fatalf("expected illegal write ack for key 7, got %+v", illegal)
	}

	expected := BuildExpectedState(ops, nil)
	ghosts := findGhostSearchHits(map[uint64]adapter.Point{7: {ID: 7, Rev: 2}}, expected, []history.QuerySnapshot{
		{QueryIndex: 0, ErrClass: "ok", Hits: []adapter.Hit{{ID: 9, Rev: 1, Score: 0.9}}},
	})
	if len(ghosts) != 1 || ghosts[0].Key != 9 {
		t.Fatalf("expected ghost search hit for deleted key 9, got %+v", ghosts)
	}

	// Q-07 setup: RF=3, WCF=2 under kill_all_restart must flag ok writes unconditionally.
	q07Exp := baseToyRepExperiment("Q-07-UNIT", "Full cluster crash", []string{"Q2"})
	q07Exp.Target = "qdrant"
	q07Exp.Collection.ReplicationFactor = 3
	q07Exp.Collection.WriteConsistencyFactor = 2
	q07Exp.WriteOpts.Consistency = ""
	q07Faults := []history.FaultEvent{
		{Kind: "kill_all_restart", Target: "all", StartNano: 500, EndNano: 3000, EffectiveStartNano: 800, EffectiveEndNano: 2500},
	}
	illegalQ07 := findIllegalWriteAcks(q07Exp, ops, q07Faults)
	if len(illegalQ07) != 1 || illegalQ07[0].Key != 7 {
		t.Fatalf("expected kill_all_restart illegal ack for key 7 even at WCF=2, got %+v", illegalQ07)
	}
}

func TestFaultPhaseRecallAtTimeAndRecallCSVStaleHits(t *testing.T) {
	exp := baseToyRepExperiment("TEST-FAULT-RECALL", "Fault recall point-in-time + stale_hits CSV", []string{"W4", "Q6"})
	exp.Checks.Porcupine = false
	exp.Workload.Dim = 2

	// At fault cutoff t=1500, key 1 is rev=1 ([1,0]), while key 2 is not yet inserted (post-quiesce rev=2 at t=2500).
	ops := []history.Op{
		{Key: 1, Kind: "upsert", Rev: 1, Call: 100, Return: 200, ErrClass: "ok"},
		{Key: 1, Kind: "upsert", Rev: 2, Call: 2000, Return: 2500, ErrClass: "ok"},
	}
	postStored := map[uint64]adapter.Point{
		1: {ID: 1, Rev: 2, Vector: []float32{0, 1}}, // post-quiesce vector orthogonal to query [1,0]
	}
	faultMap := buildStoredMapAtTime(42, 2, postStored, nil, ops, 1500)
	if pt, ok := faultMap[1]; !ok || pt.Rev != 1 {
		t.Fatalf("expected fault-time rev=1 for key 1, got (%+v, %v)", pt, ok)
	}

	// Verify CompareThreeStatesWithMeta evaluates fault phase against fault-time S and emits stale_hits in recall.csv.
	stored := history.StoredState{
		InitialRevs:       map[uint64]uint64{1: 1},
		StrongDump:        []adapter.Point{{ID: 1, Rev: 2, Vector: []float32{0, 1}}},
		PostQuiesceAgreed: true,
	}
	served := history.ServedQueries{
		TopK:       1,
		Queries:    [][]float32{{0, 1}},
		PhaseTimes: map[string]int64{"baseline": 50, "fault": 1500, "post_quiesce": 3000},
		Phases: map[string][]history.QuerySnapshot{
			"post_quiesce": {{QueryIndex: 0, ErrClass: "ok", LatencyMs: 1.5, Hits: []adapter.Hit{{ID: 1, Rev: 1, Score: 0.9}}}},
		},
	}
	ts := CompareThreeStatesWithMeta(exp, history.RunMeta{Seed: 42}, ops, stored, served)
	if len(ts.RecallRows) != 1 || ts.RecallRows[0].StaleHits != 1 {
		t.Fatalf("expected StaleHits=1 in RecallRows, got %+v", ts.RecallRows)
	}
	csvPath := filepath.Join(t.TempDir(), "recall.csv")
	if err := WriteRecallCSV(csvPath, ts.RecallRows); err != nil {
		t.Fatalf("WriteRecallCSV: %v", err)
	}
	raw, err := os.ReadFile(csvPath)
	if err != nil {
		t.Fatalf("read recall.csv: %v", err)
	}
	s := string(raw)
	if !strings.Contains(s, "stale_hits") || !strings.Contains(s, "post_quiesce,0,1.000000,1,1,1,1.500") {
		t.Fatalf("unexpected recall.csv content:\n%s", s)
	}
}

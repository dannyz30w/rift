package checker

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"rift/internal/adapter/toyrep"
	"rift/internal/config"
	"rift/internal/workload"
)

func baseToyRepExperiment(id, name string, claims []string) *config.Experiment {
	exp := &config.Experiment{
		ID:     id,
		Name:   name,
		Target: "toyrep",
		Claims: claims,
		Collection: config.CollectionSection{
			Name:                   "selftest",
			Dim:                    16,
			Distance:               "cosine",
			ReplicationFactor:      3,
			ShardNumber:            1,
			WriteConsistencyFactor: 3,
			DeletionStrategy:       "DeleteOnConflict",
		},
		WriteOpts:  config.WriteSection{Wait: true, Consistency: "QUORUM"},
		ReadOpts:   config.ReadSection{Consistency: "QUORUM"},
		SearchOpts: config.SearchSection{Consistency: "QUORUM"},
		Workload: config.WorkloadSection{
			Points:       40,
			Dim:          16,
			HotSetSize:   10,
			Clients:      4,
			UpsertPct:    45,
			DeletePct:    15,
			GetPct:       25,
			SearchPct:    15,
			QueryCount:   10,
			TopK:         5,
			WarmupSec:    1,
			FaultSec:     1,
			QuiesceSec:   1,
			FinalReadSec: 1,
			OpIntervalMs: 10,
		},
		Checks: config.ChecksSection{
			Porcupine:        true,
			Durability:       true,
			DeleteDurability: true,
			Convergence:      true,
			Recall:           true,
		},
		Seeds: []int64{42},
	}
	return exp
}

func runSelfTestCase(t *testing.T, exp *config.Experiment, bugs toyrep.PlantedBugs) (*Verdicts, string) {
	t.Helper()
	runDir := t.TempDir()
	store := toyrep.New(bugs)
	drv := &ToyRepFaultDriver{Store: store}
	runner := workload.NewRunner(exp, store, drv, runDir, exp.ID+"-seed42", 42, "selftest")
	res, err := runner.Run(context.Background())
	if err != nil {
		t.Fatalf("runner.Run failed: %v", err)
	}
	v, err := Evaluate(exp, res.Meta, res.History, res.Stored, res.Served, runDir)
	if err != nil {
		t.Fatalf("Evaluate failed: %v", err)
	}
	return v, runDir
}

// TestSelfTest verifies the checker against clean ToyRep, indeterminate writes,
// and all six planted bugs listed in Section 14 of the RIFT Build Blueprint.
func TestSelfTest(t *testing.T) {
	t.Run("CleanToyRep", func(t *testing.T) {
		exp := baseToyRepExperiment("ST-CLEAN", "Clean ToyRep", []string{"W3", "W5", "W6"})
		v, _ := runSelfTestCase(t, exp, toyrep.PlantedBugs{})
		if v.CandidateViolationCnt != 0 {
			t.Fatalf("expected 0 candidate violations on clean toyrep, got %d: %+v", v.CandidateViolationCnt, v.Anomalies)
		}
	})

	t.Run("IndeterminateWritesNoFalsePositives", func(t *testing.T) {
		exp := baseToyRepExperiment("ST-INDET", "Indeterminate Writes", []string{"W2", "W3", "W5"})
		// Partition node 0 during fault window while requiring ALL writes -> triggers indeterminate errors.
		exp.WriteOpts.Consistency = "ALL"
		exp.ReadOpts.Consistency = "QUORUM"
		exp.Faults = []config.FaultSpec{{Kind: "partition", AtSec: 0, DurationSec: 1, NodeIndex: 0}}
		v, _ := runSelfTestCase(t, exp, toyrep.PlantedBugs{})
		if v.Metrics.IndeterminateWrites == 0 {
			t.Fatalf("expected at least 1 indeterminate write during partition at ALL consistency")
		}
		if v.CandidateViolationCnt != 0 {
			t.Fatalf("indeterminate writes caused false-positive candidate violations: %+v", v.Anomalies)
		}
	})

	t.Run("DropAckWrite", func(t *testing.T) {
		exp := baseToyRepExperiment("ST-DROP", "Drop Acknowledged Write", []string{"W2", "Q2"})
		v, _ := runSelfTestCase(t, exp, toyrep.PlantedBugs{DropAckWrite: true})
		if v.Buckets[BucketCandidateViolation].Count == 0 {
			t.Fatalf("expected candidate-violation for DropAckWrite, got buckets=%+v", v.Buckets)
		}
	})

	t.Run("ResurrectDelete", func(t *testing.T) {
		exp := baseToyRepExperiment("ST-RESURRECT", "Bring Back Deleted Key", []string{"W5"})
		exp.Workload.DeletePct = 35
		exp.Workload.UpsertPct = 25
		v, _ := runSelfTestCase(t, exp, toyrep.PlantedBugs{ResurrectDelete: true})
		if v.Buckets[BucketCandidateViolation].Count == 0 {
			t.Fatalf("expected candidate-violation for ResurrectDelete, got buckets=%+v", v.Buckets)
		}
	})

	t.Run("StaleReadQuorum", func(t *testing.T) {
		exp := baseToyRepExperiment("ST-STALE-Q", "Serve Stale Read at QUORUM", []string{"W3"})
		v, runDir := runSelfTestCase(t, exp, toyrep.PlantedBugs{StaleReadQuorum: true})
		if v.Buckets[BucketCandidateViolation].Count == 0 {
			t.Fatalf("expected candidate-violation for StaleReadQuorum, got buckets=%+v", v.Buckets)
		}
		matches, _ := filepath.Glob(filepath.Join(runDir, "porcupine_key_*.html"))
		if len(matches) == 0 {
			t.Fatalf("expected Porcupine HTML visualization file in %s", runDir)
		}
		if info, err := os.Stat(matches[0]); err != nil || info.Size() == 0 {
			t.Fatalf("expected non-empty Porcupine HTML file: %v", err)
		}
	})

	t.Run("StaleReadOne", func(t *testing.T) {
		exp := baseToyRepExperiment("ST-STALE-ONE", "Serve Stale Read at ONE", []string{"W7"})
		exp.ReadOpts.Consistency = "ONE"
		exp.Checks.Porcupine = false
		exp.Checks.StalenessAllowed = true
		v, _ := runSelfTestCase(t, exp, toyrep.PlantedBugs{StaleReadOne: true})
		if v.Buckets[BucketDocumentedStaleness].Count == 0 {
			t.Fatalf("expected documented-staleness for StaleReadOne, got buckets=%+v", v.Buckets)
		}
		if v.CandidateViolationCnt != 0 {
			t.Fatalf("expected 0 candidate violations for StaleReadOne, got %+v", v.Anomalies)
		}
	})

	t.Run("DelayConvergence5s", func(t *testing.T) {
		exp := baseToyRepExperiment("ST-CONV-DELAY", "Delay Convergence by 5s", []string{"Q1", "W6"})
		exp.Checks.Porcupine = false
		exp.Workload.QuiesceSec = 6
		v, _ := runSelfTestCase(t, exp, toyrep.PlantedBugs{
			DelayConvergence: true,
			ConvergenceDelay: 5 * time.Second,
		})
		if v.Buckets[BucketConvergenceDelay].Count == 0 {
			t.Fatalf("expected convergence-delay bucket, got buckets=%+v", v.Buckets)
		}
		if v.Metrics.ConvergenceTimeMs < 4000 {
			t.Fatalf("expected convergence time >= 4000ms for 5s delay, got %d ms", v.Metrics.ConvergenceTimeMs)
		}
		if v.CandidateViolationCnt != 0 {
			t.Fatalf("expected 0 candidate violations for 5s convergence delay, got %+v", v.Anomalies)
		}
	})

	t.Run("SearchIndexLag", func(t *testing.T) {
		exp := baseToyRepExperiment("ST-INDEX-LAG", "Lag Search Index Behind Writes", []string{"W4", "Q6"})
		v, _ := runSelfTestCase(t, exp, toyrep.PlantedBugs{SearchIndexLag: true})
		if v.Buckets[BucketIndexLag].Count == 0 {
			t.Fatalf("expected index-lag bucket, got buckets=%+v", v.Buckets)
		}
		if v.CandidateViolationCnt != 0 {
			t.Fatalf("expected 0 candidate violations for transient index-lag, got %+v", v.Anomalies)
		}
	})

	t.Run("IllegalAckDuringFault", func(t *testing.T) {
		exp := baseToyRepExperiment("ST-ILLEGAL-ACK", "Illegal ALL Write Ack During Fault", []string{"W2", "Q2"})
		exp.WriteOpts.Consistency = "ALL"
		exp.Checks.Porcupine = false
		exp.Workload.FaultSec = 2
		exp.Faults = []config.FaultSpec{{Kind: "partition", AtSec: 0, DurationSec: 2, NodeIndex: 0}}
		v, _ := runSelfTestCase(t, exp, toyrep.PlantedBugs{IllegalAckDuringFault: true})
		if v.Buckets[BucketCandidateViolation].Count == 0 {
			t.Fatalf("expected candidate-violation for IllegalAckDuringFault, got buckets=%+v", v.Buckets)
		}
	})

	t.Run("GhostSearchHit", func(t *testing.T) {
		exp := baseToyRepExperiment("ST-GHOST-HIT", "Ghost Deleted Key in Search Results", []string{"W5", "Q6"})
		exp.Checks.Porcupine = false
		exp.Workload.DeletePct = 40
		exp.Workload.UpsertPct = 20
		v, _ := runSelfTestCase(t, exp, toyrep.PlantedBugs{GhostSearchHit: true})
		if v.Buckets[BucketCandidateViolation].Count == 0 {
			t.Fatalf("expected candidate-violation for GhostSearchHit, got buckets=%+v", v.Buckets)
		}
	})

	t.Run("TornVector", func(t *testing.T) {
		exp := baseToyRepExperiment("ST-TORN-VEC", "Torn Vector vs Revision Integrity", []string{"Q2", "W2"})
		exp.Checks.Porcupine = false
		v, _ := runSelfTestCase(t, exp, toyrep.PlantedBugs{TornVector: true})
		if v.Buckets[BucketCandidateViolation].Count == 0 {
			t.Fatalf("expected candidate-violation for TornVector, got buckets=%+v", v.Buckets)
		}
	})
}

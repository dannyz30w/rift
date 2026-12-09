package checker

import (
	"fmt"
	"path/filepath"
	"time"

	"rift/internal/config"
	"rift/internal/history"
)

// The five canonical buckets from docs/classification.md.
const (
	BucketApproximation       = "approximation"
	BucketIndexLag            = "index-lag"
	BucketDocumentedStaleness = "documented-staleness"
	BucketConvergenceDelay    = "convergence-delay"
	BucketCandidateViolation  = "candidate-violation"
)

// Anomaly is a single classified observation linked to a claim ID in docs/guarantees/.
type Anomaly struct {
	Bucket        string         `json:"bucket"`
	ClaimID       string         `json:"claim_id"`
	Key           uint64         `json:"key,omitempty"`
	Summary       string         `json:"summary"`
	Details       string         `json:"details,omitempty"`
	PorcupineHTML string         `json:"porcupine_html,omitempty"`
	Metrics       map[string]any `json:"metrics,omitempty"`
}

// BucketSummary summarizes counts and key metrics for one of the five buckets.
type BucketSummary struct {
	Count int `json:"count"`
}

// Verdicts is written as verdicts.json in results/<run-id>/.
type Verdicts struct {
	RunID                 string                   `json:"run_id"`
	ExperimentID          string                   `json:"experiment_id"`
	Target                string                   `json:"target"`
	Seed                  int64                    `json:"seed"`
	Claims                []string                 `json:"claims"`
	Status                string                   `json:"status"` // "clean" | "candidate-violation"
	CandidateViolationCnt int                      `json:"candidate_violation_count"`
	Buckets               map[string]BucketSummary `json:"buckets"`
	Anomalies             []Anomaly                `json:"anomalies"`
	Metrics               VerdictMetrics           `json:"metrics"`
}

// VerdictMetrics summarizes recall, lag, staleness, convergence, and Porcupine stats.
type VerdictMetrics struct {
	TotalOps            int     `json:"total_ops"`
	IndeterminateWrites int     `json:"indeterminate_writes"`
	PorcupineKeys       int     `json:"porcupine_keys"`
	PorcupineFailures   int     `json:"porcupine_failures"`
	ConvergenceTimeMs   int64   `json:"convergence_time_ms"`
	ExactRecallBaseline float64 `json:"exact_recall_baseline"`
	ExactRecallFault    float64 `json:"exact_recall_fault"`
	ExactRecallQuiesce  float64 `json:"exact_recall_quiesce"`
}

// Evaluate runs all applicable checks (Porcupine + three-state comparison + classifier),
// enforces Hard Rule #2 (every check cites a claim ID), and writes verdicts.json.
func Evaluate(
	exp *config.Experiment,
	meta history.RunMeta,
	ops []history.Op,
	stored history.StoredState,
	served history.ServedQueries,
	runDir string,
) (*Verdicts, error) {
	if err := ValidateClaims(exp.Claims); err != nil {
		return nil, err
	}

	v := &Verdicts{
		RunID:        meta.RunID,
		ExperimentID: exp.ID,
		Target:       exp.Target,
		Seed:         meta.Seed,
		Claims:       exp.Claims,
		Buckets: map[string]BucketSummary{
			BucketApproximation:       {Count: 0},
			BucketIndexLag:            {Count: 0},
			BucketDocumentedStaleness: {Count: 0},
			BucketConvergenceDelay:    {Count: 0},
			BucketCandidateViolation:  {Count: 0},
		},
		Anomalies: []Anomaly{},
	}

	v.Metrics.TotalOps = len(ops)
	for _, op := range ops {
		if (op.Kind == "upsert" || op.Kind == "delete") && op.ErrClass == "indeterminate" {
			v.Metrics.IndeterminateWrites++
		}
	}

	// 1. Porcupine per-key linearizability check (only when enabled or staleness frequency measured).
	if exp.Checks.Porcupine || exp.Checks.StalenessAllowed {
		pRes, err := RunPorcupinePerKey(ops, stored.InitialRevs, runDir, 10*time.Second)
		if err != nil {
			return nil, fmt.Errorf("porcupine check: %w", err)
		}
		v.Metrics.PorcupineKeys = len(pRes)
		for _, r := range pRes {
			if !r.Linearizable && !r.TimedOut {
				v.Metrics.PorcupineFailures++
				if exp.Checks.StalenessAllowed {
					claim := PickClaim(exp.Claims, "W7", "Q1")
					v.Anomalies = append(v.Anomalies, Anomaly{
						Bucket:        BucketDocumentedStaleness,
						ClaimID:       claim,
						Key:           r.Key,
						Summary:       fmt.Sprintf("Stale read observed on key %d under availability-first consistency", r.Key),
						PorcupineHTML: r.VisualizeFile,
						Metrics:       map[string]any{"op_count": r.OpCount},
					})
				} else {
					claim := PickClaim(exp.Claims, "W3", "Q3", "Q2", "Q4")
					v.Anomalies = append(v.Anomalies, Anomaly{
						Bucket:        BucketCandidateViolation,
						ClaimID:       claim,
						Key:           r.Key,
						Summary:       fmt.Sprintf("Non-linearizable read/write history on key %d", r.Key),
						PorcupineHTML: r.VisualizeFile,
						Metrics:       map[string]any{"op_count": r.OpCount},
					})
				}
			}
		}
	}

	// 2. Three-state comparison (E vs S and S vs R).
	ts := CompareThreeStates(exp, ops, stored, served)
	v.Metrics.ConvergenceTimeMs = ts.ConvergenceDelayMs
	v.Metrics.ExactRecallBaseline = ts.ExactRecallBaseline
	v.Metrics.ExactRecallFault = ts.ExactRecallFault
	v.Metrics.ExactRecallQuiesce = ts.ExactRecallQuiesce

	// Lost acknowledged writes -> candidate-violation.
	for _, lost := range ts.LostAckWrites {
		claim := PickClaim(exp.Claims, "Q2", "Q4", "W2", "W8")
		v.Anomalies = append(v.Anomalies, Anomaly{
			Bucket:  BucketCandidateViolation,
			ClaimID: claim,
			Key:     lost.Key,
			Summary: fmt.Sprintf("Lost acknowledged write on key %d (expected %s, observed %s)", lost.Key, lost.Expected, lost.Observed),
		})
	}

	// Resurrected deletes -> candidate-violation (DeleteOnConflict/Qdrant) or documented-staleness (NoAutomatedResolution).
	for _, res := range ts.ResurrectedDeletes {
		if exp.Checks.ResurrectionAllowed {
			claim := PickClaim(exp.Claims, "W5")
			v.Anomalies = append(v.Anomalies, Anomaly{
				Bucket:  BucketDocumentedStaleness,
				ClaimID: claim,
				Key:     res.Key,
				Summary: fmt.Sprintf("Documented delete resurrection on key %d under %s", res.Key, exp.Collection.DeletionStrategy),
			})
		} else {
			claim := PickClaim(exp.Claims, "W5", "Q2", "Q6")
			v.Anomalies = append(v.Anomalies, Anomaly{
				Bucket:  BucketCandidateViolation,
				ClaimID: claim,
				Key:     res.Key,
				Summary: fmt.Sprintf("Resurrected deleted key %d after heal/quiesce (observed %s)", res.Key, res.Observed),
			})
		}
	}

	// Convergence delay vs persistent replica divergence.
	if len(ts.PersistentDiverge) > 0 {
		claim := PickClaim(exp.Claims, "Q1", "W6")
		v.Anomalies = append(v.Anomalies, Anomaly{
			Bucket:  BucketCandidateViolation,
			ClaimID: claim,
			Summary: fmt.Sprintf("Replicas failed to converge after quiesce across %d keys", len(ts.PersistentDiverge)),
			Metrics: map[string]any{"divergent_keys": ts.PersistentDiverge},
		})
	} else if ts.ConvergenceDelayMs > 0 {
		claim := PickClaim(exp.Claims, "Q1", "W6")
		v.Anomalies = append(v.Anomalies, Anomaly{
			Bucket:  BucketConvergenceDelay,
			ClaimID: claim,
			Summary: fmt.Sprintf("Replicas disagreed after heal and converged in %d ms during quiesce", ts.ConvergenceDelayMs),
			Metrics: map[string]any{"convergence_time_ms": ts.ConvergenceDelayMs},
		})
	}

	// Index lag vs persistent search staleness.
	if ts.TransientIndexLag > 0 {
		claim := PickClaim(exp.Claims, "W4", "Q6", "Q1")
		v.Anomalies = append(v.Anomalies, Anomaly{
			Bucket:  BucketIndexLag,
			ClaimID: claim,
			Summary: fmt.Sprintf("Search index lagged behind stored state S on %d hits and cleared after quiesce", ts.TransientIndexLag),
			Metrics: map[string]any{"lag_hits": ts.TransientIndexLag},
		})
	}
	if ts.PersistentIndexLag > 0 {
		claim := PickClaim(exp.Claims, "W4", "Q6")
		v.Anomalies = append(v.Anomalies, Anomaly{
			Bucket:  BucketCandidateViolation,
			ClaimID: claim,
			Summary: fmt.Sprintf("Search index remained stale behind stored state S on %d hits after quiesce", ts.PersistentIndexLag),
			Metrics: map[string]any{"stale_hits": ts.PersistentIndexLag},
		})
	}

	// Approximation error (Recall@k < 1.0).
	if ts.ApproximationMisses > 0 {
		claim := PickClaim(exp.Claims, "W4", "Q1")
		v.Anomalies = append(v.Anomalies, Anomaly{
			Bucket:  BucketApproximation,
			ClaimID: claim,
			Summary: fmt.Sprintf("ANN search missed %d exact top-k neighbors (recall baseline=%.4f, quiesce=%.4f)", ts.ApproximationMisses, ts.ExactRecallBaseline, ts.ExactRecallQuiesce),
			Metrics: map[string]any{
				"missed_neighbors": ts.ApproximationMisses,
				"recall_baseline":  ts.ExactRecallBaseline,
				"recall_quiesce":   ts.ExactRecallQuiesce,
			},
		})
	}

	for _, a := range v.Anomalies {
		bs := v.Buckets[a.Bucket]
		bs.Count++
		v.Buckets[a.Bucket] = bs
	}
	v.CandidateViolationCnt = v.Buckets[BucketCandidateViolation].Count
	if v.CandidateViolationCnt > 0 {
		v.Status = "candidate-violation"
	} else {
		v.Status = "clean"
	}

	if runDir != "" {
		if err := history.WriteJSON(filepath.Join(runDir, "verdicts.json"), v); err != nil {
			return nil, fmt.Errorf("write verdicts.json: %w", err)
		}
	}
	return v, nil
}

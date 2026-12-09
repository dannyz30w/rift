package checker

import (
	"container/heap"
	"encoding/csv"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"

	"rift/internal/adapter"
	"rift/internal/config"
	"rift/internal/history"
	"rift/internal/workload"
)

// ExpectedKeyState captures E for a single key, accounting for concurrent and indeterminate writes.
type ExpectedKeyState struct {
	Key              uint64
	InitialRev       uint64
	AckUpserts       []history.Op
	AckDeletes       []history.Op
	IndetUpserts     []history.Op
	IndetDeletes     []history.Op
	DeleteAllowed    bool // True if any acked or indeterminate delete exists (and wasn't strictly superseded? checked per op)
	MustBeDeleted    bool // True if a definitive acked delete happened strictly after all upserts
	LatestCertainRev uint64
}

// RecallRow captures per-query exact-kNN recall metrics for recall.csv and report.py.
type RecallRow struct {
	Phase      string
	QueryIndex int
	Recall     float64
	HitCount   int
	TopK       int
	StaleHits  int
	LatencyMs  float64
}

// ThreeStateFindings captures raw anomalies derived from E vs S and S vs R before final bucketing.
type ThreeStateFindings struct {
	LostAckWrites       []KeyAnomaly
	ResurrectedDeletes  []KeyAnomaly
	IllegalWriteAcks    []KeyAnomaly
	GhostSearchHits     []KeyAnomaly
	VectorCorruptions   []KeyAnomaly
	PersistentDiverge   []uint64
	ConvergenceDelayMs  int64
	TransientIndexLag   int
	PersistentIndexLag  int
	ExactRecallBaseline float64
	ExactRecallFault    float64
	ExactRecallQuiesce  float64
	ApproximationMisses int
	RecallRows          []RecallRow
}

// KeyAnomaly describes a per-key discrepancy between E and S.
type KeyAnomaly struct {
	Key      uint64 `json:"key"`
	Expected string `json:"expected"`
	Observed string `json:"observed"`
}

// BuildExpectedState builds E from initial_revs and history.jsonl.
// Indeterminate writes are treated as possible (effective interval [Call, +inf))
// so concurrent or subsequent indeterminate ops never produce false positives.
func BuildExpectedState(ops []history.Op, initialRevs map[uint64]uint64) map[uint64]*ExpectedKeyState {
	byKey := make(map[uint64][]history.Op)
	allKeys := make(map[uint64]struct{})

	for k := range initialRevs {
		allKeys[k] = struct{}{}
	}
	for _, op := range ops {
		if op.Key == 0 || (op.Kind != "upsert" && op.Kind != "delete") {
			continue
		}
		if op.ErrClass == "definite" {
			continue
		}
		allKeys[op.Key] = struct{}{}
		byKey[op.Key] = append(byKey[op.Key], op)
	}

	out := make(map[uint64]*ExpectedKeyState, len(allKeys))
	for k := range allKeys {
		kops := byKey[k]
		initRev := initialRevs[k]
		st := &ExpectedKeyState{
			Key:        k,
			InitialRev: initRev,
		}

		for _, op := range kops {
			switch op.Kind {
			case "upsert":
				if op.ErrClass == "ok" {
					st.AckUpserts = append(st.AckUpserts, op)
					if op.Rev > st.LatestCertainRev {
						st.LatestCertainRev = op.Rev
					}
				} else {
					st.IndetUpserts = append(st.IndetUpserts, op)
				}
			case "delete":
				if op.ErrClass == "ok" {
					st.AckDeletes = append(st.AckDeletes, op)
				} else {
					st.IndetDeletes = append(st.IndetDeletes, op)
				}
			}
		}

		if len(st.AckDeletes) > 0 || len(st.IndetDeletes) > 0 {
			st.DeleteAllowed = true
		}

		// Definitive delete: an acked delete strictly after all upserts (acked and indeterminate).
		var latestAckDelete *history.Op
		for i := range st.AckDeletes {
			if latestAckDelete == nil || st.AckDeletes[i].Return > latestAckDelete.Return {
				latestAckDelete = &st.AckDeletes[i]
			}
		}
		if latestAckDelete != nil {
			overtakenByUpsert := false
			for _, u := range st.AckUpserts {
				if u.Return >= latestAckDelete.Call {
					overtakenByUpsert = true
					break
				}
			}
			for _, u := range st.IndetUpserts {
				// Indeterminate upsert may take effect any time after its Call.
				// If it started before or concurrent with the delete, or after it, it could overtake.
				if u.Return >= latestAckDelete.Call || u.Call <= latestAckDelete.Return {
					overtakenByUpsert = true
					break
				}
			}
			if !overtakenByUpsert {
				st.MustBeDeleted = true
			}
		}

		out[k] = st
	}
	return out
}

// isAckUpsertLost returns (lost, expectedStr) for key state e vs observed S entry (sp, exists).
// An acknowledged upsert u is NOT considered lost if:
//   - Any acked delete d could overlap or follow u (d.Return >= u.Call), OR
//   - Any indeterminate delete exists (effective interval [d_ind.Call, +inf)), OR
//   - Any other acked upsert u2 overlapping/following u has its rev stored, OR
//   - Any indeterminate upsert's rev is stored.
func isAckUpsertLost(e *ExpectedKeyState, sp adapter.Point, exists bool) (bool, string) {
	// Build map from rev -> upsert Return timestamp for all acked upserts.
	ackByRev := make(map[uint64]history.Op, len(e.AckUpserts))
	for _, u := range e.AckUpserts {
		ackByRev[u.Rev] = u
	}
	indetByRev := make(map[uint64]bool, len(e.IndetUpserts))
	for _, u := range e.IndetUpserts {
		indetByRev[u.Rev] = true
	}

	// Check initial cold-load rev=1 if no writes touched this key.
	if len(e.AckUpserts) == 0 && e.InitialRev > 0 && len(e.AckDeletes) == 0 {
		if !exists {
			if len(e.IndetDeletes) > 0 {
				return false, ""
			}
			return true, formatExpectedRev(e.InitialRev)
		}
		if sp.Rev != e.InitialRev && !indetByRev[sp.Rev] {
			return true, formatExpectedRev(e.InitialRev)
		}
		return false, ""
	}

	// Find latest acknowledged upsert u not followed/overlapped by any acked delete.
	var mustExist *history.Op
	for i := range e.AckUpserts {
		u := &e.AckUpserts[i]
		blockedByDel := false
		for _, d := range e.AckDeletes {
			if d.Return >= u.Call {
				blockedByDel = true
				break
			}
		}
		if blockedByDel {
			continue
		}
		if mustExist == nil || u.Call > mustExist.Call {
			mustExist = u
		}
	}
	if mustExist == nil {
		return false, ""
	}

	// An indeterminate delete can explain absence (!exists), never a stale revision rollback.
	if !exists {
		if len(e.IndetDeletes) > 0 {
			return false, ""
		}
		return true, formatExpectedRev(mustExist.Rev)
	}
	// Observed rev matches mustExist or an indeterminate upsert -> valid!
	if sp.Rev == mustExist.Rev || indetByRev[sp.Rev] {
		return false, ""
	}
	// Observed rev matches another acknowledged upsert: valid iff that upsert could
	// serialize after or concurrently with mustExist (obs.Return >= mustExist.Call).
	if obs, ok := ackByRev[sp.Rev]; ok {
		if obs.Return >= mustExist.Call {
			return false, ""
		}
	}
	// Otherwise observed rev belongs to a strictly older write (or 0) than mustExist!
	return true, formatExpectedRev(mustExist.Rev)
}

// CompareThreeStates evaluates E vs S and S vs R with empty RunMeta (backward-compatible wrapper).
func CompareThreeStates(
	exp *config.Experiment,
	ops []history.Op,
	stored history.StoredState,
	served history.ServedQueries,
) ThreeStateFindings {
	return CompareThreeStatesWithMeta(exp, history.RunMeta{}, ops, stored, served)
}

// CompareThreeStatesWithMeta evaluates E vs S, fault-window write-ack legality,
// vector-to-revision integrity, ghost search hits, and parallel min-heap S vs R recall.
func CompareThreeStatesWithMeta(
	exp *config.Experiment,
	meta history.RunMeta,
	ops []history.Op,
	stored history.StoredState,
	served history.ServedQueries,
) ThreeStateFindings {
	findings := ThreeStateFindings{
		ExactRecallBaseline: 1.0,
		ExactRecallFault:    1.0,
		ExactRecallQuiesce:  1.0,
	}

	expected := BuildExpectedState(ops, stored.InitialRevs)

	// Build stored lookup map S from StrongDump (falling back to node dumps).
	storedMap := make(map[uint64]adapter.Point, len(stored.StrongDump))
	for _, p := range stored.StrongDump {
		storedMap[p.ID] = p
	}
	if len(storedMap) == 0 {
		for _, pts := range stored.NodeDumps {
			for _, p := range pts {
				if cur, ok := storedMap[p.ID]; !ok || p.Rev > cur.Rev {
					storedMap[p.ID] = p
				}
			}
		}
	}

	// 1. Compare E vs S (lost acknowledged writes, resurrected deletes, replica convergence).
	keys := make([]uint64, 0, len(expected))
	for k := range expected {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })

	for _, k := range keys {
		e := expected[k]
		sp, exists := storedMap[k]

		if exp.Checks.Durability {
			if lost, expectedStr := isAckUpsertLost(e, sp, exists); lost {
				findings.LostAckWrites = append(findings.LostAckWrites, KeyAnomaly{
					Key:      k,
					Expected: expectedStr,
					Observed: formatObservedPoint(sp, exists),
				})
			}
		}

		if exp.Checks.DeleteDurability && e.MustBeDeleted && exists {
			findings.ResurrectedDeletes = append(findings.ResurrectedDeletes, KeyAnomaly{
				Key:      k,
				Expected: "deleted",
				Observed: formatObservedPoint(sp, true),
			})
		}
	}

	// Check illegal ALL/WCF=N write acknowledgments strictly inside confirmed kill/partition windows.
	findings.IllegalWriteAcks = findIllegalWriteAcks(exp, ops, meta.FaultSchedule)

	// Check deterministic vector-to-revision integrity against VectorFor(seed, dim, id, rev).
	if exp.Checks.Durability && meta.RunID != "" && exp.Workload.Dim > 0 {
		findings.VectorCorruptions = verifyVectorIntegrity(meta.Seed, exp.Workload.Dim, storedMap)
	}

	// Check replica convergence and transient convergence delays.
	if exp.Checks.Convergence {
		if !stored.PostQuiesceAgreed {
			findings.PersistentDiverge = findDivergentKeys(stored)
			if len(findings.PersistentDiverge) == 0 {
				findings.PersistentDiverge = []uint64{0}
			}
		} else if stored.ConvergedAtMs > 0 {
			sawDisagree := false
			for _, p := range stored.ConvergenceProbes {
				if !p.Agreed {
					sawDisagree = true
					break
				}
			}
			if sawDisagree {
				findings.ConvergenceDelayMs = stored.ConvergedAtMs
			}
		}
	}

	// 2. Compare S vs R (exact kNN recall, ghost search hits, and search index lag).
	if len(storedMap) > 0 && len(served.Queries) > 0 {
		// Detect ghost search hits (definitively deleted keys missing from S still served post-quiesce).
		if exp.Checks.DeleteDurability {
			findings.GhostSearchHits = findGhostSearchHits(storedMap, expected, served.Phases["post_quiesce"])
		}

		baselineRef := buildRefRevMap(storedMap, stored.InitialRevs, ops, served.PhaseTimes["baseline"])
		faultRef := buildRefRevMap(storedMap, stored.InitialRevs, ops, served.PhaseTimes["fault"])
		quiesceRef := buildRefRevMap(storedMap, nil, nil, 0)

		faultStale := countStaleFromRef(faultRef, served.Phases["fault"])
		quiesceStale := countStaleFromRef(quiesceRef, served.Phases["post_quiesce"])
		if faultStale > 0 && quiesceStale == 0 {
			findings.TransientIndexLag = faultStale
		} else if quiesceStale > 0 {
			findings.PersistentIndexLag = quiesceStale
		}

		if exp.Checks.Recall {
			baselineMap := buildStoredMapAtTime(meta.Seed, exp.Workload.Dim, storedMap, stored.InitialRevs, ops, served.PhaseTimes["baseline"])
			if snaps, ok := served.Phases["baseline"]; ok && len(snaps) > 0 {
				r, misses, rows := computeExactRecall("baseline", baselineMap, baselineRef, served.Queries, snaps, served.TopK)
				findings.ExactRecallBaseline = r
				findings.ApproximationMisses += misses
				findings.RecallRows = append(findings.RecallRows, rows...)
			}
			faultMap := buildStoredMapAtTime(meta.Seed, exp.Workload.Dim, storedMap, stored.InitialRevs, ops, served.PhaseTimes["fault"])
			if snaps, ok := served.Phases["fault"]; ok && len(snaps) > 0 {
				r, _, rows := computeExactRecall("fault", faultMap, faultRef, served.Queries, snaps, served.TopK)
				findings.ExactRecallFault = r
				findings.RecallRows = append(findings.RecallRows, rows...)
			}
			if snaps, ok := served.Phases["post_quiesce"]; ok && len(snaps) > 0 {
				r, misses, rows := computeExactRecall("post_quiesce", storedMap, quiesceRef, served.Queries, snaps, served.TopK)
				findings.ExactRecallQuiesce = r
				findings.ApproximationMisses += misses
				findings.RecallRows = append(findings.RecallRows, rows...)
			}
		}
	}

	return findings
}

func findIllegalWriteAcks(exp *config.Experiment, ops []history.Op, faults []history.FaultEvent) []KeyAnomaly {
	strictAll := strings.EqualFold(exp.WriteOpts.Consistency, "ALL") ||
		(exp.Target == "qdrant" && exp.Collection.ReplicationFactor >= 3 && exp.Collection.WriteConsistencyFactor >= exp.Collection.ReplicationFactor)
	if len(faults) == 0 {
		return nil
	}
	var out []KeyAnomaly
	for _, ev := range faults {
		if ev.EffectiveStartNano <= 0 || ev.EffectiveEndNano <= ev.EffectiveStartNano {
			continue
		}
		if strings.Contains(ev.Details, "fault error:") {
			continue
		}
		isFullOutage := ev.Kind == "kill_all_restart"
		if !isFullOutage && !strictAll {
			continue
		}
		switch ev.Kind {
		case "kill_restart", "kill_leader", "kill_all_restart", "stop_start", "pause", "partition", "move_and_kill_sender":
		default:
			continue
		}
		expectedMsg := "unavailable_reject_all_write"
		if isFullOutage {
			expectedMsg = "unavailable_reject_all_nodes_down"
		}
		for _, op := range ops {
			if (op.Kind != "upsert" && op.Kind != "delete") || op.ErrClass != "ok" {
				continue
			}
			if op.Call >= ev.EffectiveStartNano && op.Return <= ev.EffectiveEndNano {
				out = append(out, KeyAnomaly{
					Key:      op.Key,
					Expected: expectedMsg,
					Observed: fmt.Sprintf("ok %s rev=%d inside %s on %s", op.Kind, op.Rev, ev.Kind, ev.Target),
				})
			}
		}
	}
	return out
}

func verifyVectorIntegrity(seed int64, dim int, storedMap map[uint64]adapter.Point) []KeyAnomaly {
	gen := workload.NewVectorGenerator(seed, dim)
	var out []KeyAnomaly
	for id, pt := range storedMap {
		if pt.Rev == 0 || len(pt.Vector) != dim {
			continue
		}
		expVec := gen.VectorFor(id, pt.Rev)
		sim := cosine64(pt.Vector, expVec)
		var maxDiff float64
		for i := range pt.Vector {
			d := math.Abs(float64(pt.Vector[i] - expVec[i]))
			if d > maxDiff {
				maxDiff = d
			}
		}
		if sim < 0.99 || maxDiff > 1e-2 {
			out = append(out, KeyAnomaly{
				Key:      id,
				Expected: fmt.Sprintf("vector(id=%d,rev=%d)", id, pt.Rev),
				Observed: fmt.Sprintf("mismatch(cos=%.4f,max_diff=%.4f)", sim, maxDiff),
			})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

func findGhostSearchHits(storedMap map[uint64]adapter.Point, expected map[uint64]*ExpectedKeyState, snaps []history.QuerySnapshot) []KeyAnomaly {
	seen := make(map[uint64]bool)
	var out []KeyAnomaly
	for _, sn := range snaps {
		if sn.ErrClass != "ok" {
			continue
		}
		for _, h := range sn.Hits {
			if seen[h.ID] {
				continue
			}
			if _, inS := storedMap[h.ID]; inS {
				continue
			}
			if st := expected[h.ID]; st != nil && st.MustBeDeleted {
				seen[h.ID] = true
				out = append(out, KeyAnomaly{
					Key:      h.ID,
					Expected: "absent_deleted",
					Observed: fmt.Sprintf("search_hit(rev=%d)", h.Rev),
				})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

func buildStoredMapAtTime(
	seed int64,
	dim int,
	postStored map[uint64]adapter.Point,
	initialRevs map[uint64]uint64,
	ops []history.Op,
	cutoffNano int64,
) map[uint64]adapter.Point {
	if cutoffNano <= 0 || len(ops) == 0 {
		return postStored
	}
	stateAtTime := make(map[uint64]uint64, len(initialRevs)+64)
	for k, rev := range initialRevs {
		if rev > 0 {
			stateAtTime[k] = rev
		}
	}
	// Apply acknowledged ops ordered by Return <= cutoffNano.
	var pre []history.Op
	for _, op := range ops {
		if (op.Kind == "upsert" || op.Kind == "delete") && op.ErrClass == "ok" && op.Return <= cutoffNano {
			pre = append(pre, op)
		}
	}
	sort.Slice(pre, func(i, j int) bool { return pre[i].Return < pre[j].Return })
	touched := make(map[uint64]bool)
	for _, op := range pre {
		touched[op.Key] = true
		if op.Kind == "delete" {
			delete(stateAtTime, op.Key)
		} else if op.Rev > stateAtTime[op.Key] {
			stateAtTime[op.Key] = op.Rev
		}
	}
	// Identify keys touched AFTER cutoffNano so removed/updated hot keys aren't leaked from postStored.
	for _, op := range ops {
		if (op.Kind == "upsert" || op.Kind == "delete") && op.Return > cutoffNano {
			touched[op.Key] = true
		}
	}

	var gen *workload.VectorGenerator
	out := make(map[uint64]adapter.Point, len(postStored))
	for id, pt := range postStored {
		if !touched[id] {
			out[id] = pt
		}
	}
	for id, rev := range stateAtTime {
		if sp, ok := postStored[id]; ok && sp.Rev == rev && len(sp.Vector) > 0 {
			out[id] = sp
			continue
		}
		if dim > 0 {
			if gen == nil {
				gen = workload.NewVectorGenerator(seed, dim)
			}
			out[id] = adapter.Point{
				ID:     id,
				Rev:    rev,
				Vector: gen.VectorFor(id, rev),
			}
		}
	}
	return out
}

func buildRefRevMap(
	storedMap map[uint64]adapter.Point,
	initialRevs map[uint64]uint64,
	ops []history.Op,
	cutoffNano int64,
) map[uint64]uint64 {
	refRev := make(map[uint64]uint64, len(storedMap))
	if cutoffNano > 0 && len(ops) > 0 {
		for k, rev := range initialRevs {
			if rev > 0 {
				refRev[k] = rev
			}
		}
		var pre []history.Op
		for _, op := range ops {
			if (op.Kind == "upsert" || op.Kind == "delete") && op.ErrClass == "ok" && op.Return <= cutoffNano {
				pre = append(pre, op)
			}
		}
		sort.Slice(pre, func(i, j int) bool { return pre[i].Return < pre[j].Return })
		for _, op := range pre {
			if op.Kind == "delete" {
				delete(refRev, op.Key)
			} else if op.Rev > refRev[op.Key] {
				refRev[op.Key] = op.Rev
			}
		}
		return refRev
	}
	for id, sp := range storedMap {
		refRev[id] = sp.Rev
	}
	return refRev
}

func countStaleFromRef(refRev map[uint64]uint64, snaps []history.QuerySnapshot) int {
	stale := 0
	for _, sn := range snaps {
		if sn.ErrClass != "ok" {
			continue
		}
		for _, h := range sn.Hits {
			expRev, ok := refRev[h.ID]
			if !ok {
				continue
			}
			if h.Rev > 0 && expRev > h.Rev {
				stale++
			}
		}
	}
	return stale
}

// WriteRecallCSV writes per-query exact-kNN recall metrics produced by the Go checker
// so analysis/report.py reuses the single source of truth without duplicating Brute-Force kNN.
func WriteRecallCSV(path string, rows []RecallRow) error {
	if len(rows) == 0 {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	w := csv.NewWriter(f)
	if err := w.Write([]string{"phase", "query_index", "exact_recall", "hit_count", "top_k", "stale_hits", "latency_ms"}); err != nil {
		return err
	}
	for _, r := range rows {
		if err := w.Write([]string{
			r.Phase,
			strconv.Itoa(r.QueryIndex),
			fmt.Sprintf("%.6f", r.Recall),
			strconv.Itoa(r.HitCount),
			strconv.Itoa(r.TopK),
			strconv.Itoa(r.StaleHits),
			fmt.Sprintf("%.3f", r.LatencyMs),
		}); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}

func computeExactRecall(phase string, storedMap map[uint64]adapter.Point, refRev map[uint64]uint64, queries [][]float32, snaps []history.QuerySnapshot, topK int) (float64, int, []RecallRow) {
	if topK <= 0 {
		topK = 10
	}
	pts := make([]adapter.Point, 0, len(storedMap))
	for _, p := range storedMap {
		if len(p.Vector) > 0 {
			pts = append(pts, p)
		}
	}
	if len(pts) == 0 || len(snaps) == 0 {
		return 1.0, 0, nil
	}

	type snapResult struct {
		recall float64
		misses int
		valid  bool
		row    RecallRow
	}
	results := make([]snapResult, len(snaps))

	workers := runtime.GOMAXPROCS(0)
	if workers < 1 {
		workers = 1
	}
	if workers > len(snaps) {
		workers = len(snaps)
	}
	jobs := make(chan int, len(snaps))
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				sn := snaps[idx]
				if sn.ErrClass != "ok" || sn.QueryIndex < 0 || sn.QueryIndex >= len(queries) {
					continue
				}
				q := queries[sn.QueryIndex]
				exactIDs := exactTopK(pts, q, topK)
				if len(exactIDs) == 0 {
					continue
				}
				servedSet := make(map[uint64]bool, len(sn.Hits))
				staleHits := 0
				for _, h := range sn.Hits {
					servedSet[h.ID] = true
					if expRev, ok := refRev[h.ID]; ok && h.Rev > 0 && expRev > h.Rev {
						staleHits++
					}
				}
				hits := 0
				misses := 0
				for _, id := range exactIDs {
					if servedSet[id] {
						hits++
					} else {
						misses++
					}
				}
				rec := float64(hits) / float64(len(exactIDs))
				results[idx] = snapResult{
					recall: rec,
					misses: misses,
					valid:  true,
					row: RecallRow{
						Phase:      phase,
						QueryIndex: sn.QueryIndex,
						Recall:     rec,
						HitCount:   len(sn.Hits),
						TopK:       len(exactIDs),
						StaleHits:  staleHits,
						LatencyMs:  sn.LatencyMs,
					},
				}
			}
		}()
	}
	for i := range snaps {
		jobs <- i
	}
	close(jobs)
	wg.Wait()

	var totalRecall float64
	var validCount int
	var totalMisses int
	rows := make([]RecallRow, 0, len(snaps))
	for _, r := range results {
		if !r.valid {
			continue
		}
		totalRecall += r.recall
		totalMisses += r.misses
		validCount++
		rows = append(rows, r.row)
	}
	if validCount == 0 {
		return 1.0, 0, nil
	}
	return totalRecall / float64(validCount), totalMisses, rows
}

type scoredPoint struct {
	id    uint64
	score float64
}

// minScoreHeap keeps the worst (lowest score / highest ID) top-K candidate at index 0
// so each point needs at most one comparison and O(log K) sift instead of O(N log N) sort.
type minScoreHeap []scoredPoint

func (h minScoreHeap) Len() int { return len(h) }
func (h minScoreHeap) Less(i, j int) bool {
	if h[i].score == h[j].score {
		return h[i].id > h[j].id
	}
	return h[i].score < h[j].score
}
func (h minScoreHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *minScoreHeap) Push(x any)   { *h = append(*h, x.(scoredPoint)) }
func (h *minScoreHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

func exactTopK(pts []adapter.Point, q []float32, k int) []uint64 {
	if k <= 0 || len(pts) == 0 {
		return nil
	}
	if k > len(pts) {
		k = len(pts)
	}
	hp := make(minScoreHeap, 0, k)
	for _, p := range pts {
		sc := cosine64(q, p.Vector)
		if len(hp) < k {
			heap.Push(&hp, scoredPoint{id: p.ID, score: sc})
		} else if sc > hp[0].score || (sc == hp[0].score && p.ID < hp[0].id) {
			hp[0] = scoredPoint{id: p.ID, score: sc}
			heap.Fix(&hp, 0)
		}
	}
	sort.Slice(hp, func(i, j int) bool {
		if hp[i].score == hp[j].score {
			return hp[i].id < hp[j].id
		}
		return hp[i].score > hp[j].score
	})
	out := make([]uint64, len(hp))
	for i := range hp {
		out[i] = hp[i].id
	}
	return out
}

func cosine64(a, b []float32) float64 {
	if len(a) == 0 || len(a) != len(b) {
		return 0
	}
	var dot, na, nb float64
	for i := range a {
		x := float64(a[i])
		y := float64(b[i])
		dot += x * y
		na += x * x
		nb += y * y
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return dot / (math.Sqrt(na) * math.Sqrt(nb))
}

func findDivergentKeys(stored history.StoredState) []uint64 {
	src := stored.NodeDumps
	if len(stored.LocalSamples) >= 2 {
		src = stored.LocalSamples
	}
	if len(src) < 2 {
		return nil
	}
	nodeMaps := make([]map[uint64]uint64, 0, len(src))
	allKeys := make(map[uint64]struct{})
	for _, pts := range src {
		m := make(map[uint64]uint64, len(pts))
		for _, p := range pts {
			m[p.ID] = p.Rev
			allKeys[p.ID] = struct{}{}
		}
		nodeMaps = append(nodeMaps, m)
	}
	var out []uint64
	for k := range allKeys {
		first, ok0 := nodeMaps[0][k]
		for _, m := range nodeMaps[1:] {
			v, ok := m[k]
			if ok != ok0 || v != first {
				out = append(out, k)
				break
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func formatExpectedRev(rev uint64) string {
	return "rev=" + formatUint(rev)
}

func formatObservedPoint(p adapter.Point, exists bool) string {
	if !exists {
		return "missing"
	}
	return "rev=" + formatUint(p.Rev)
}

func formatUint(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

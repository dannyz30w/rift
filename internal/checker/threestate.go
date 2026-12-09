package checker

import (
	"math"
	"sort"

	"rift/internal/adapter"
	"rift/internal/config"
	"rift/internal/history"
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

// ThreeStateFindings captures raw anomalies derived from E vs S and S vs R before final bucketing.
type ThreeStateFindings struct {
	LostAckWrites       []KeyAnomaly
	ResurrectedDeletes  []KeyAnomaly
	PersistentDiverge   []uint64
	ConvergenceDelayMs  int64
	TransientIndexLag   int
	PersistentIndexLag  int
	ExactRecallBaseline float64
	ExactRecallFault    float64
	ExactRecallQuiesce  float64
	ApproximationMisses int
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
	// If any indeterminate delete occurred, absence is possible from that point onward.
	if len(e.IndetDeletes) > 0 {
		return false, ""
	}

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
		if !exists || (sp.Rev != e.InitialRev && !indetByRev[sp.Rev]) {
			return true, formatExpectedRev(e.InitialRev)
		}
		return false, ""
	}

	// Find any acknowledged upsert u not followed/overlapped by any acked delete.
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

	// If missing from S, mustExist was lost!
	if !exists {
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

// CompareThreeStates evaluates E vs S and S vs R using exact cosine kNN for S vs R.
func CompareThreeStates(
	exp *config.Experiment,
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

	// 2. Compare S vs R (exact kNN recall + search index lag).
	if len(storedMap) > 0 && len(served.Queries) > 0 {
		if snaps, ok := served.Phases["baseline"]; ok && len(snaps) > 0 {
			r, misses := computeExactRecall(storedMap, served.Queries, snaps, served.TopK)
			findings.ExactRecallBaseline = r
			findings.ApproximationMisses += misses
		}
		if snaps, ok := served.Phases["fault"]; ok && len(snaps) > 0 {
			r, _ := computeExactRecall(storedMap, served.Queries, snaps, served.TopK)
			findings.ExactRecallFault = r
		}
		if snaps, ok := served.Phases["post_quiesce"]; ok && len(snaps) > 0 {
			r, misses := computeExactRecall(storedMap, served.Queries, snaps, served.TopK)
			findings.ExactRecallQuiesce = r
			findings.ApproximationMisses += misses
		}

		faultStale := countStaleSearchHits(storedMap, served.Phases["fault"])
		quiesceStale := countStaleSearchHits(storedMap, served.Phases["post_quiesce"])
		if faultStale > 0 && quiesceStale == 0 {
			findings.TransientIndexLag = faultStale
		} else if quiesceStale > 0 {
			findings.PersistentIndexLag = quiesceStale
		}
	}

	return findings
}

func countStaleSearchHits(storedMap map[uint64]adapter.Point, snaps []history.QuerySnapshot) int {
	stale := 0
	for _, sn := range snaps {
		if sn.ErrClass != "ok" {
			continue
		}
		for _, h := range sn.Hits {
			sp, ok := storedMap[h.ID]
			if !ok {
				continue
			}
			if h.Rev > 0 && sp.Rev > h.Rev {
				stale++
			}
		}
	}
	return stale
}

func computeExactRecall(storedMap map[uint64]adapter.Point, queries [][]float32, snaps []history.QuerySnapshot, topK int) (float64, int) {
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
		return 1.0, 0
	}

	var totalRecall float64
	var validCount int
	var totalMisses int

	for _, sn := range snaps {
		if sn.ErrClass != "ok" || sn.QueryIndex < 0 || sn.QueryIndex >= len(queries) {
			continue
		}
		q := queries[sn.QueryIndex]
		exactIDs := exactTopK(pts, q, topK)
		if len(exactIDs) == 0 {
			continue
		}
		servedSet := make(map[uint64]bool, len(sn.Hits))
		for _, h := range sn.Hits {
			servedSet[h.ID] = true
		}
		hits := 0
		for _, id := range exactIDs {
			if servedSet[id] {
				hits++
			} else {
				totalMisses++
			}
		}
		totalRecall += float64(hits) / float64(len(exactIDs))
		validCount++
	}
	if validCount == 0 {
		return 1.0, 0
	}
	return totalRecall / float64(validCount), totalMisses
}

func exactTopK(pts []adapter.Point, q []float32, k int) []uint64 {
	type scored struct {
		id    uint64
		score float64
	}
	arr := make([]scored, len(pts))
	for i, p := range pts {
		arr[i] = scored{id: p.ID, score: cosine64(q, p.Vector)}
	}
	sort.Slice(arr, func(i, j int) bool {
		if arr[i].score == arr[j].score {
			return arr[i].id < arr[j].id
		}
		return arr[i].score > arr[j].score
	})
	if k > len(arr) {
		k = len(arr)
	}
	out := make([]uint64, k)
	for i := 0; i < k; i++ {
		out[i] = arr[i].id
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
	perKey := make(map[uint64]map[uint64]bool)
	for _, pts := range src {
		for _, p := range pts {
			if perKey[p.ID] == nil {
				perKey[p.ID] = make(map[uint64]bool)
			}
			perKey[p.ID][p.Rev] = true
		}
	}
	var out []uint64
	for k, revs := range perKey {
		if len(revs) > 1 {
			out = append(out, k)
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

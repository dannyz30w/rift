package workload

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"rift/internal/adapter"
	"rift/internal/config"
	"rift/internal/history"
)

// FaultDriver executes faults scheduled during the fault window and heals them afterward.
type FaultDriver interface {
	ExecuteFault(ctx context.Context, spec config.FaultSpec, rng *rand.Rand) (history.FaultEvent, error)
	HealAll(ctx context.Context) error
}

// RunResult holds paths and in-memory artifacts produced by a single seeded run.
type RunResult struct {
	RunDir  string
	Meta    history.RunMeta
	History []history.Op
	Stored  history.StoredState
	Served  history.ServedQueries
}

// Runner drives the five-phase RIFT workload:
// warmup -> fault window -> heal -> quiesce -> final reads.
type Runner struct {
	exp     *config.Experiment
	store   adapter.Adapter
	faults  FaultDriver
	runDir  string
	runID   string
	seed    int64
	harness string
}

// NewRunner creates a Runner for one seeded experiment execution.
func NewRunner(exp *config.Experiment, store adapter.Adapter, faults FaultDriver, runDir, runID string, seed int64, harnessVer string) *Runner {
	return &Runner{
		exp:     exp,
		store:   store,
		faults:  faults,
		runDir:  runDir,
		runID:   runID,
		seed:    seed,
		harness: harnessVer,
	}
}

// Run executes the entire five-phase experiment and writes run.json, history.jsonl,
// stored_state.json, and served_queries.json into runDir.
func (r *Runner) Run(ctx context.Context) (*RunResult, error) {
	rec, err := history.NewRecorder(r.runDir)
	if err != nil {
		return nil, err
	}
	defer rec.Close()

	startedAt := time.Now().UTC().Format(time.RFC3339)

	cfg := adapter.CollectionConfig{
		Name:                   r.exp.Collection.Name,
		Dim:                    r.exp.Collection.Dim,
		Distance:               r.exp.Collection.Distance,
		ReplicationFactor:      r.exp.Collection.ReplicationFactor,
		ShardNumber:            r.exp.Collection.ShardNumber,
		WriteConsistencyFactor: r.exp.Collection.WriteConsistencyFactor,
		DeletionStrategy:       r.exp.Collection.DeletionStrategy,
		AsyncReplication:       r.exp.Collection.AsyncReplication,
	}
	if err := r.store.Setup(ctx, cfg); err != nil {
		return nil, fmt.Errorf("adapter setup: %w", err)
	}

	dbVersion := "unknown"
	if cc, ok := r.store.(adapter.ClusterController); ok {
		if v, err := cc.Version(ctx); err == nil && v != "" {
			dbVersion = v
		}
	}

	nodes := r.store.Nodes()
	if len(nodes) == 0 {
		return nil, fmt.Errorf("adapter returned zero nodes")
	}

	vecGen := NewVectorGenerator(r.seed, r.exp.Workload.Dim)
	queries := vecGen.FixedQueries(r.exp.Workload.QueryCount)

	// Preload initial dataset: hot keys via recorded history ops, cold keys via initial_revs.
	initialRevs := make(map[uint64]uint64)
	var revCounters []atomic.Uint64
	maxKey := uint64(r.exp.Workload.Points)
	if maxKey < uint64(r.exp.Workload.HotSetSize) {
		maxKey = uint64(r.exp.Workload.HotSetSize)
	}
	revCounters = make([]atomic.Uint64, maxKey+1)

	hotCount := uint64(r.exp.Workload.HotSetSize)
	if hotCount > maxKey {
		hotCount = maxKey
	}

	// Bulk-load cold background keys in parallel workers (rev=1).
	if maxKey > hotCount {
		if err := r.preloadColdKeys(ctx, nodes, vecGen, hotCount+1, maxKey, initialRevs, revCounters); err != nil {
			return nil, fmt.Errorf("preload cold keys: %w", err)
		}
	}

	// Load hot keys via recorded ops so every hot key's full lifecycle is in history.jsonl.
	for k := uint64(1); k <= hotCount; k++ {
		node := nodes[int(k)%len(nodes)].Name
		rev := revCounters[k].Add(1)
		vec := vecGen.VectorFor(k, rev)
		call := rec.Clock().Now()
		err := r.store.Upsert(ctx, adapter.Point{ID: k, Rev: rev, Vector: vec}, r.writeOpts(node))
		ret := rec.Clock().Now()
		if err := rec.Record(history.Op{
			Client:   0,
			ID:       rec.NextOpID(),
			Kind:     "upsert",
			Node:     node,
			Key:      k,
			Rev:      rev,
			Call:     call,
			Return:   ret,
			ErrClass: adapter.ClassifyError(err),
			Phase:    "preload",
		}); err != nil {
			return nil, err
		}
	}

	served := history.ServedQueries{
		TopK:    r.exp.Workload.TopK,
		Queries: queries,
		Phases:  make(map[string][]history.QuerySnapshot),
	}

	// Phase 1: Warmup
	if err := r.runClientWindow(ctx, rec, nodes, vecGen, revCounters, maxKey, hotCount,
		time.Duration(r.exp.Workload.WarmupSec)*time.Second, "warmup", 0); err != nil {
		return nil, err
	}
	served.Phases["baseline"] = r.captureQueries(ctx, nodes[0].Name, queries, false)

	// Phase 2: Fault Window + Concurrent Clients
	faultWindow := time.Duration(r.exp.Workload.FaultSec) * time.Second
	var faultEvents []history.FaultEvent
	var faultMu sync.Mutex
	var faultWG sync.WaitGroup

	if faultWindow > 0 {
		faultCtx, cancelFaults := context.WithTimeout(ctx, faultWindow+5*time.Second)
		defer cancelFaults()

		// Launch each fault spec concurrently at its scheduled AtSec offset.
		startTime := time.Now()
		for _, fSpec := range r.exp.Faults {
			f := fSpec
			faultWG.Add(1)
			go func(spec config.FaultSpec) {
				defer faultWG.Done()
				wait := time.Duration(spec.AtSec)*time.Second - time.Since(startTime)
				if wait > 0 {
					select {
					case <-faultCtx.Done():
						return
					case <-time.After(wait):
					}
				}
				if r.faults != nil {
					rng := rand.New(rand.NewSource(r.seed ^ 0x4641554C ^ int64(spec.AtSec)*31 ^ int64(spec.NodeIndex)*17))
					callNano := rec.Clock().Now()
					ev, ferr := r.faults.ExecuteFault(faultCtx, spec, rng)
					if ferr != nil {
						ev.Details = fmt.Sprintf("fault error: %v", ferr)
					}
					if ev.StartNano == 0 {
						ev.StartNano = callNano
					}
					if ev.EndNano == 0 {
						ev.EndNano = rec.Clock().Now()
					}
					faultMu.Lock()
					faultEvents = append(faultEvents, ev)
					faultMu.Unlock()
				}
			}(f)
		}

		// Capture mid-fault search snapshots halfway through the fault window
		var snapWG sync.WaitGroup
		snapWG.Add(1)
		go func() {
			defer snapWG.Done()
			half := faultWindow / 2
			if half <= 0 {
				half = 100 * time.Millisecond
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(half):
			}
			served.Phases["fault"] = r.captureQueries(ctx, nodes[0].Name, queries, false)
			if r.exp.Workload.ExactSearchDuringFault && r.exp.Target == "qdrant" {
				served.Phases["fault_exact"] = r.captureQueries(ctx, nodes[0].Name, queries, true)
			}
		}()

		if err := r.runClientWindow(ctx, rec, nodes, vecGen, revCounters, maxKey, hotCount,
			faultWindow, "fault", 0); err != nil {
			return nil, err
		}
		faultWG.Wait()
		snapWG.Wait()
	}

	// Phase 3: Heal
	if r.faults != nil {
		if err := r.faults.HealAll(ctx); err != nil {
			return nil, fmt.Errorf("heal faults: %w", err)
		}
	}

	// Wait briefly for cluster nodes to pass health checks after heal.
	if cc, ok := r.store.(adapter.ClusterController); ok {
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			if err := cc.HealthCheck(ctx); err == nil {
				break
			}
			select {
			case <-ctx.Done():
				break
			case <-time.After(300 * time.Millisecond):
			}
		}
	}

	// Phase 4: Quiesce (no writes) + periodic convergence probes
	quiesceStart := time.Now()
	quiesceDur := time.Duration(r.exp.Workload.QuiesceSec) * time.Second
	probes, convergedAtMs := r.runQuiesceAndProbe(ctx, rec.Clock(), nodes, hotCount, quiesceDur)

	// Phase 5: Final Reads & Post-Quiesce Snapshots
	finalReadDur := time.Duration(r.exp.Workload.FinalReadSec) * time.Second
	if finalReadDur > 0 {
		// Final read-only verification phase (100% gets) so Porcupine can observe post-quiesce state
		if err := r.runReadOnlyWindow(ctx, rec, nodes, hotCount, finalReadDur, "final_reads"); err != nil {
			return nil, err
		}
	}
	served.Phases["post_quiesce"] = r.captureQueries(ctx, nodes[0].Name, queries, false)

	// Dump S from every node + strongest read
	stored := history.StoredState{
		InitialRevs:       initialRevs,
		NodeDumps:         make(map[string][]adapter.Point, len(nodes)),
		LocalSamples:      make(map[string][]adapter.Point, len(nodes)),
		ConvergenceProbes: probes,
		ConvergedAtMs:     convergedAtMs,
	}

	hotKeys := make([]uint64, 0, hotCount)
	for k := uint64(1); k <= hotCount; k++ {
		hotKeys = append(hotKeys, k)
	}
	touchedSet := make(map[uint64]struct{}, len(hotKeys))
	for _, k := range hotKeys {
		touchedSet[k] = struct{}{}
	}
	for _, op := range rec.Ops() {
		if op.Key > 0 && (op.Kind == "upsert" || op.Kind == "delete") {
			touchedSet[op.Key] = struct{}{}
		}
	}
	inspectKeys := make([]uint64, 0, len(touchedSet))
	for k := range touchedSet {
		inspectKeys = append(inspectKeys, k)
	}
	sort.Slice(inspectKeys, func(i, j int) bool { return inspectKeys[i] < inspectKeys[j] })

	for _, n := range nodes {
		pts, derr := r.store.Dump(ctx, n.Name)
		if derr == nil {
			stored.NodeDumps[n.Name] = pts
		}
		if li, ok := r.store.(adapter.LocalReplicaInspector); ok {
			if lpts, lerr := li.DumpNodeLocal(ctx, n.Name, inspectKeys); lerr == nil {
				stored.LocalSamples[n.Name] = lpts
			}
		}
	}
	// Pick strongest dump from node 0 (or first successful node dump), and overlay
	// StrongKeyReader results for all touched/hot keys when supported (e.g. Weaviate ALL/QUORUM).
	if pts, ok := stored.NodeDumps[nodes[0].Name]; ok && len(pts) > 0 {
		stored.StrongDump = pts
	} else {
		for _, n := range nodes {
			if pts := stored.NodeDumps[n.Name]; len(pts) > 0 {
				stored.StrongDump = pts
				break
			}
		}
	}
	if sr, ok := r.store.(adapter.StrongKeyReader); ok && len(inspectKeys) > 0 {
		if strongPts, serr := sr.ReadStrongKeys(ctx, inspectKeys); serr == nil {
			byID := make(map[uint64]adapter.Point, len(stored.StrongDump)+len(strongPts))
			for _, p := range stored.StrongDump {
				byID[p.ID] = p
			}
			touchedMap := make(map[uint64]bool, len(inspectKeys))
			for _, k := range inspectKeys {
				touchedMap[k] = true
				delete(byID, k)
			}
			for _, p := range strongPts {
				byID[p.ID] = p
			}
			merged := make([]adapter.Point, 0, len(byID))
			for _, p := range byID {
				merged = append(merged, p)
			}
			sort.Slice(merged, func(i, j int) bool { return merged[i].ID < merged[j].ID })
			stored.StrongDump = merged
		}
	}
	stored.PostQuiesceAgreed = checkReplicaAgreement(stored.NodeDumps, stored.LocalSamples, nodes)
	if !stored.PostQuiesceAgreed && convergedAtMs >= 0 {
		stored.ConvergedAtMs = -1
	} else if stored.PostQuiesceAgreed && stored.ConvergedAtMs < 0 {
		stored.ConvergedAtMs = time.Since(quiesceStart).Milliseconds()
	}

	if err := rec.Flush(); err != nil {
		return nil, err
	}
	ops := rec.Ops()

	meta := history.RunMeta{
		RunID:         r.runID,
		ExperimentID:  r.exp.ID,
		Name:          r.exp.Name,
		Target:        r.exp.Target,
		Seed:          r.seed,
		DBVersion:     dbVersion,
		HarnessVer:    r.harness,
		StartedAt:     startedAt,
		FinishedAt:    time.Now().UTC().Format(time.RFC3339),
		Claims:        r.exp.Claims,
		Nodes:         nodes,
		FaultSchedule: faultEvents,
		Config:        r.exp,
	}

	if err := history.WriteJSON(r.runDir+"/run.json", meta); err != nil {
		return nil, err
	}
	if err := history.WriteJSON(r.runDir+"/stored_state.json", stored); err != nil {
		return nil, err
	}
	if err := history.WriteJSON(r.runDir+"/served_queries.json", served); err != nil {
		return nil, err
	}

	return &RunResult{
		RunDir:  r.runDir,
		Meta:    meta,
		History: ops,
		Stored:  stored,
		Served:  served,
	}, nil
}

func (r *Runner) preloadColdKeys(
	ctx context.Context,
	nodes []adapter.Node,
	vecGen *VectorGenerator,
	startKey, endKey uint64,
	initialRevs map[uint64]uint64,
	revCounters []atomic.Uint64,
) error {
	if bu, ok := r.store.(adapter.BatchUpserter); ok {
		const chunk = 200
		pts := make([]adapter.Point, 0, chunk)
		nodeIdx := 0
		for k := startKey; k <= endKey; k++ {
			initialRevs[k] = 1
			revCounters[k].Store(1)
			pts = append(pts, adapter.Point{
				ID:     k,
				Rev:    1,
				Vector: vecGen.VectorFor(k, 1),
			})
			if len(pts) == chunk || k == endKey {
				nodeName := nodes[nodeIdx%len(nodes)].Name
				nodeIdx++
				if err := bu.UpsertBatch(ctx, pts, r.writeOpts(nodeName)); err != nil {
					return err
				}
				pts = pts[:0]
			}
		}
		return nil
	}

	workers := 8
	if int(endKey-startKey+1) < workers {
		workers = int(endKey - startKey + 1)
	}
	ch := make(chan uint64, 256)
	var errMu sync.Mutex
	var firstErr error
	var wg sync.WaitGroup

	for w := 0; w < workers; w++ {
		node := nodes[w%len(nodes)].Name
		wg.Add(1)
		go func(nodeName string) {
			defer wg.Done()
			for k := range ch {
				vec := vecGen.VectorFor(k, 1)
				if err := r.store.Upsert(ctx, adapter.Point{ID: k, Rev: 1, Vector: vec}, r.writeOpts(nodeName)); err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					errMu.Unlock()
					return
				}
			}
		}(node)
	}

	for k := startKey; k <= endKey; k++ {
		initialRevs[k] = 1
		revCounters[k].Store(1)
		ch <- k
	}
	close(ch)
	wg.Wait()
	return firstErr
}

func (r *Runner) runClientWindow(
	ctx context.Context,
	rec *history.Recorder,
	nodes []adapter.Node,
	vecGen *VectorGenerator,
	revCounters []atomic.Uint64,
	maxKey, hotCount uint64,
	dur time.Duration,
	phase string,
	seedOffset int64,
) error {
	if dur <= 0 {
		return nil
	}
	winCtx, cancel := context.WithTimeout(ctx, dur)
	defer cancel()

	var wg sync.WaitGroup
	var errMu sync.Mutex
	var recErr error
	interval := time.Duration(r.exp.Workload.OpIntervalMs) * time.Millisecond

	for c := 0; c < r.exp.Workload.Clients; c++ {
		clientID := c + 1
		pinnedNode := nodes[c%len(nodes)].Name
		wg.Add(1)
		go func(cid int, nodeName string) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(r.seed ^ int64(cid)*1000003 ^ seedOffset))
			for {
				select {
				case <-winCtx.Done():
					return
				default:
				}

				key := pickKey(rng, hotCount, maxKey)
				roll := rng.Intn(100)
				upEnd := r.exp.Workload.UpsertPct
				delEnd := upEnd + r.exp.Workload.DeletePct
				getEnd := delEnd + r.exp.Workload.GetPct

				switch {
				case roll < upEnd:
					rev := revCounters[key].Add(1)
					vec := vecGen.VectorFor(key, rev)
					call := rec.Clock().Now()
					err := r.store.Upsert(winCtx, adapter.Point{ID: key, Rev: rev, Vector: vec}, r.writeOpts(nodeName))
					ret := rec.Clock().Now()
					if werr := rec.Record(history.Op{
						Client:   cid,
						ID:       rec.NextOpID(),
						Kind:     "upsert",
						Node:     nodeName,
						Key:      key,
						Rev:      rev,
						Call:     call,
						Return:   ret,
						ErrClass: adapter.ClassifyError(err),
						Phase:    phase,
					}); werr != nil {
						errMu.Lock()
						if recErr == nil {
							recErr = werr
						}
						errMu.Unlock()
						return
					}
				case roll < delEnd:
					call := rec.Clock().Now()
					err := r.store.Delete(winCtx, key, r.writeOpts(nodeName))
					ret := rec.Clock().Now()
					if werr := rec.Record(history.Op{
						Client:   cid,
						ID:       rec.NextOpID(),
						Kind:     "delete",
						Node:     nodeName,
						Key:      key,
						Call:     call,
						Return:   ret,
						ErrClass: adapter.ClassifyError(err),
						Phase:    phase,
					}); werr != nil {
						errMu.Lock()
						if recErr == nil {
							recErr = werr
						}
						errMu.Unlock()
						return
					}
				case roll < getEnd:
					call := rec.Clock().Now()
					pt, found, err := r.store.Get(winCtx, key, adapter.ReadOpts{
						Node:        nodeName,
						Consistency: r.exp.ReadOpts.Consistency,
					})
					ret := rec.Clock().Now()
					errClass := "ok"
					if err != nil {
						errClass = "indeterminate"
					}
					if werr := rec.Record(history.Op{
						Client:   cid,
						ID:       rec.NextOpID(),
						Kind:     "get",
						Node:     nodeName,
						Key:      key,
						Call:     call,
						Return:   ret,
						Output:   history.GetOutput{Found: found, Rev: pt.Rev},
						ErrClass: errClass,
						Phase:    phase,
					}); werr != nil {
						errMu.Lock()
						if recErr == nil {
							recErr = werr
						}
						errMu.Unlock()
						return
					}
				default:
					q := vecGen.VectorFor(key, 1)
					call := rec.Clock().Now()
					hits, err := r.store.Search(winCtx, q, r.exp.Workload.TopK, adapter.SearchOpts{
						Node:        nodeName,
						Consistency: r.exp.SearchOpts.Consistency,
						Exact:       r.exp.SearchOpts.Exact,
					})
					ret := rec.Clock().Now()
					errClass := "ok"
					if err != nil {
						errClass = "indeterminate"
					}
					if werr := rec.Record(history.Op{
						Client:   cid,
						ID:       rec.NextOpID(),
						Kind:     "search",
						Node:     nodeName,
						Key:      key,
						Call:     call,
						Return:   ret,
						Output:   history.SearchOutput{Hits: hits},
						ErrClass: errClass,
						Phase:    phase,
					}); werr != nil {
						errMu.Lock()
						if recErr == nil {
							recErr = werr
						}
						errMu.Unlock()
						return
					}
				}

				if interval > 0 {
					select {
					case <-winCtx.Done():
						return
					case <-time.After(interval):
					}
				}
			}
		}(clientID, pinnedNode)
	}

	wg.Wait()
	return recErr
}

func (r *Runner) runReadOnlyWindow(
	ctx context.Context,
	rec *history.Recorder,
	nodes []adapter.Node,
	hotCount uint64,
	dur time.Duration,
	phase string,
) error {
	winCtx, cancel := context.WithTimeout(ctx, dur)
	defer cancel()

	var wg sync.WaitGroup
	var errMu sync.Mutex
	var recErr error
	interval := time.Duration(r.exp.Workload.OpIntervalMs) * time.Millisecond

	for c := 0; c < r.exp.Workload.Clients; c++ {
		clientID := c + 1
		pinnedNode := nodes[c%len(nodes)].Name
		wg.Add(1)
		go func(cid int, nodeName string) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(r.seed ^ int64(cid)*7919 ^ 0x46494E))
			for {
				select {
				case <-winCtx.Done():
					return
				default:
				}
				key := uint64(rng.Intn(int(hotCount)) + 1)
				call := rec.Clock().Now()
				pt, found, err := r.store.Get(winCtx, key, adapter.ReadOpts{
					Node:        nodeName,
					Consistency: r.exp.ReadOpts.Consistency,
				})
				ret := rec.Clock().Now()
				errClass := "ok"
				if err != nil {
					errClass = "indeterminate"
				}
				if werr := rec.Record(history.Op{
					Client:   cid,
					ID:       rec.NextOpID(),
					Kind:     "get",
					Node:     nodeName,
					Key:      key,
					Call:     call,
					Return:   ret,
					Output:   history.GetOutput{Found: found, Rev: pt.Rev},
					ErrClass: errClass,
					Phase:    phase,
				}); werr != nil {
					errMu.Lock()
					if recErr == nil {
						recErr = werr
					}
					errMu.Unlock()
					return
				}
				if interval > 0 {
					select {
					case <-winCtx.Done():
						return
					case <-time.After(interval):
					}
				}
			}
		}(clientID, pinnedNode)
	}
	wg.Wait()
	return recErr
}

func (r *Runner) runQuiesceAndProbe(
	ctx context.Context,
	clock *history.MonotonicClock,
	nodes []adapter.Node,
	hotCount uint64,
	quiesceDur time.Duration,
) ([]history.ConvergenceProbe, int64) {
	if quiesceDur <= 0 {
		return nil, 0
	}
	start := time.Now()
	deadline := start.Add(quiesceDur)
	probeInterval := 500 * time.Millisecond
	if quiesceDur < 2*time.Second {
		probeInterval = 200 * time.Millisecond
	}

	hotKeys := make([]uint64, 0, hotCount)
	for k := uint64(1); k <= hotCount; k++ {
		hotKeys = append(hotKeys, k)
	}

	var probes []history.ConvergenceProbe
	var convergedAtMs int64 = -1

	for time.Now().Before(deadline) {
		nodeMaps := make(map[string]map[uint64]uint64, len(nodes))
		if li, ok := r.store.(adapter.LocalReplicaInspector); ok {
			for _, n := range nodes {
				pts, err := li.DumpNodeLocal(ctx, n.Name, hotKeys)
				if err == nil {
					m := make(map[uint64]uint64, len(pts))
					for _, p := range pts {
						m[p.ID] = p.Rev
					}
					nodeMaps[n.Name] = m
				}
			}
		}
		agreed, mismatches := compareNodeMaps(nodeMaps)
		elapsed := time.Since(start).Milliseconds()
		probes = append(probes, history.ConvergenceProbe{
			TimestampNano: clock.Now(),
			ElapsedMs:     elapsed,
			Agreed:        agreed,
			MismatchKeys:  mismatches,
		})
		if agreed && len(nodeMaps) == len(nodes) && convergedAtMs < 0 {
			convergedAtMs = elapsed
		} else if !agreed {
			convergedAtMs = -1
		}

		rem := time.Until(deadline)
		if rem <= 0 {
			break
		}
		sleep := probeInterval
		if rem < sleep {
			sleep = rem
		}
		select {
		case <-ctx.Done():
			return probes, convergedAtMs
		case <-time.After(sleep):
		}
	}
	return probes, convergedAtMs
}

func (r *Runner) captureQueries(ctx context.Context, node string, queries [][]float32, exact bool) []history.QuerySnapshot {
	snaps := make([]history.QuerySnapshot, len(queries))
	for i, q := range queries {
		t0 := time.Now()
		hits, err := r.store.Search(ctx, q, r.exp.Workload.TopK, adapter.SearchOpts{
			Node:        node,
			Consistency: r.exp.SearchOpts.Consistency,
			Exact:       exact || r.exp.SearchOpts.Exact,
		})
		latMs := float64(time.Since(t0).Nanoseconds()) / 1e6
		errClass := "ok"
		if err != nil {
			errClass = "indeterminate"
		}
		snaps[i] = history.QuerySnapshot{
			QueryIndex: i,
			Hits:       hits,
			ErrClass:   errClass,
			LatencyMs:  latMs,
		}
	}
	return snaps
}

func (r *Runner) writeOpts(node string) adapter.WriteOpts {
	return adapter.WriteOpts{
		Node:        node,
		Wait:        r.exp.WriteOpts.Wait,
		Ordering:    r.exp.WriteOpts.Ordering,
		Consistency: r.exp.WriteOpts.Consistency,
	}
}

func pickKey(rng *rand.Rand, hotCount, maxKey uint64) uint64 {
	// 80% of operations hit the hot set so concurrent conflicts actually occur.
	if hotCount > 0 && (maxKey <= hotCount || rng.Intn(100) < 80) {
		return uint64(rng.Intn(int(hotCount)) + 1)
	}
	return uint64(rng.Intn(int(maxKey)) + 1)
}

func compareNodeMaps(nodeMaps map[string]map[uint64]uint64) (bool, int) {
	if len(nodeMaps) < 2 {
		return len(nodeMaps) == 1, 0
	}
	names := make([]string, 0, len(nodeMaps))
	for n := range nodeMaps {
		names = append(names, n)
	}
	sort.Strings(names)

	allKeys := make(map[uint64]struct{})
	for _, m := range nodeMaps {
		for k := range m {
			allKeys[k] = struct{}{}
		}
	}

	mismatches := 0
	for k := range allKeys {
		first, ok0 := nodeMaps[names[0]][k]
		for _, n := range names[1:] {
			v, ok := nodeMaps[n][k]
			if ok != ok0 || v != first {
				mismatches++
				break
			}
		}
	}
	return mismatches == 0, mismatches
}

func checkReplicaAgreement(nodeDumps map[string][]adapter.Point, localSamples map[string][]adapter.Point, nodes []adapter.Node) bool {
	if len(localSamples) >= len(nodes) {
		m := make(map[string]map[uint64]uint64, len(localSamples))
		for n, pts := range localSamples {
			km := make(map[uint64]uint64, len(pts))
			for _, p := range pts {
				km[p.ID] = p.Rev
			}
			m[n] = km
		}
		ok, _ := compareNodeMaps(m)
		if !ok {
			return false
		}
	}
	if len(nodeDumps) == 0 {
		return false
	}
	m := make(map[string]map[uint64]uint64, len(nodeDumps))
	for n, pts := range nodeDumps {
		km := make(map[uint64]uint64, len(pts))
		for _, p := range pts {
			km[p.ID] = p.Rev
		}
		m[n] = km
	}
	ok, _ := compareNodeMaps(m)
	return ok
}

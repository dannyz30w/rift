package toyrep

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"rift/internal/adapter"
)

// PlantedBugs configures deliberate fault behaviors in ToyRep for checker self-testing.
type PlantedBugs struct {
	DropAckWrite          bool
	ResurrectDelete       bool
	StaleReadQuorum       bool
	StaleReadOne          bool
	DelayConvergence      bool
	SearchIndexLag        bool
	IllegalAckDuringFault bool
	GhostSearchHit        bool
	TornVector            bool
	ConvergenceDelay      time.Duration // defaults to 5s when DelayConvergence is true
}

type storedEntry struct {
	point   adapter.Point
	prev    *adapter.Point
	deleted bool
	prevDel bool
	seq     uint64
}

type replica struct {
	name       string
	crashed    bool
	paused     bool
	partition  map[string]bool // blocked peer names
	data       map[uint64]storedEntry
	indexSnap  map[uint64]adapter.Point // lagged search index snapshot
	deletedLog map[uint64]adapter.Point // remembers deleted points for BugResurrectDelete
}

// Store is an in-process 3-replica vector store with tunable consistency and planted bugs.
type Store struct {
	mu       sync.RWMutex
	cfg      adapter.CollectionConfig
	nodes    []adapter.Node
	replicas map[string]*replica
	bugs     PlantedBugs

	convergenceUntil time.Time
	indexLagActive   bool
	resurrectedOnce  bool
	staleInjected    int
	seq              uint64
}

// New creates a 3-node ToyRep store.
func New(bugs PlantedBugs) *Store {
	if bugs.DelayConvergence && bugs.ConvergenceDelay <= 0 {
		bugs.ConvergenceDelay = 5 * time.Second
	}
	names := []string{"toyrep-node1", "toyrep-node2", "toyrep-node3"}
	nodes := make([]adapter.Node, len(names))
	reps := make(map[string]*replica, len(names))
	for i, n := range names {
		nodes[i] = adapter.Node{
			Name:      n,
			Addr:      fmt.Sprintf("inmem://%s", n),
			Container: n,
			Sidecar:   n + "-net",
		}
		reps[n] = &replica{
			name:       n,
			partition:  make(map[string]bool),
			data:       make(map[uint64]storedEntry),
			indexSnap:  make(map[uint64]adapter.Point),
			deletedLog: make(map[uint64]adapter.Point),
		}
	}
	return &Store{
		nodes:          nodes,
		replicas:       reps,
		bugs:           bugs,
		indexLagActive: bugs.SearchIndexLag,
	}
}

func (s *Store) Nodes() []adapter.Node {
	out := make([]adapter.Node, len(s.nodes))
	copy(out, s.nodes)
	return out
}

func (s *Store) Version(context.Context) (string, error) {
	return "toyrep-1.0.0", nil
}

func (s *Store) HealthCheck(context.Context) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, r := range s.replicas {
		if r.crashed || r.paused {
			return fmt.Errorf("replica %s unavailable", r.name)
		}
	}
	return nil
}

func (s *Store) LeaderNode(context.Context) (string, error) {
	return s.nodes[0].Name, nil
}

func (s *Store) MoveShardOrReplica(context.Context, string, string) error {
	return nil
}

func (s *Store) Close() error {
	return nil
}

func (s *Store) Setup(_ context.Context, cfg adapter.CollectionConfig) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cfg.Dim <= 0 {
		return adapter.DefiniteError(errors.New("dim must be positive"))
	}
	if cfg.ReplicationFactor <= 0 {
		cfg.ReplicationFactor = 3
	}
	s.cfg = cfg
	for _, r := range s.replicas {
		r.crashed = false
		r.paused = false
		r.partition = make(map[string]bool)
		r.data = make(map[uint64]storedEntry)
		r.indexSnap = make(map[uint64]adapter.Point)
		r.deletedLog = make(map[uint64]adapter.Point)
	}
	s.resurrectedOnce = false
	s.staleInjected = 0
	s.indexLagActive = s.bugs.SearchIndexLag
	return nil
}

func (s *Store) Upsert(_ context.Context, p adapter.Point, w adapter.WriteOpts) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p.ID == 0 || (s.cfg.Dim > 0 && len(p.Vector) != s.cfg.Dim) {
		return adapter.DefiniteError(fmt.Errorf("invalid point id=%d dim=%d", p.ID, len(p.Vector)))
	}

	coord, ok := s.replicas[w.Node]
	if !ok {
		coord = s.replicas[s.nodes[0].Name]
	}
	if coord.crashed || coord.paused {
		return fmt.Errorf("coordinator %s unavailable", coord.name)
	}

	reqAck := s.requiredWriteAcks(w)
	reachable := s.reachableReplicasLocked(coord)
	if len(reachable) < reqAck {
		s.seq++
		opSeq := s.seq
		// Under partial availability we write to whatever is reachable (could be >=1) and fail -> indeterminate!
		for _, r := range reachable {
			s.applyUpsertLocked(r, p, opSeq)
		}
		// Bug: IllegalAckDuringFault acknowledges an ALL/3 write even while nodes are down.
		if s.bugs.IllegalAckDuringFault && reqAck >= len(s.nodes) && p.Rev > 1 {
			return nil
		}
		return fmt.Errorf("write quorum unreachable: need %d have %d", reqAck, len(reachable))
	}

	// Bug: DropAckWrite silently drops a non-preload write while returning nil (ok).
	if s.bugs.DropAckWrite && p.Rev > 1 && p.ID <= 10 {
		return nil
	}

	// Bug: TornVector updates rift_rev while storing a mismatched vector.
	if s.bugs.TornVector && p.Rev > 1 && p.ID <= 10 && len(p.Vector) > 0 {
		p = clonePoint(p)
		p.Vector[0] += 0.5
	}

	s.seq++
	opSeq := s.seq
	// Bug: DelayConvergence leaves one replica behind on hot keys until convergenceUntil.
	for idx, r := range reachable {
		if s.bugs.DelayConvergence && idx == len(reachable)-1 && len(reachable) > 1 && p.Rev > 1 {
			continue
		}
		s.applyUpsertLocked(r, p, opSeq)
	}
	return nil
}

func (s *Store) Delete(_ context.Context, id uint64, w adapter.WriteOpts) error {
	if id == 0 {
		return adapter.DefiniteError(errors.New("id must be positive"))
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	coord, ok := s.replicas[w.Node]
	if !ok {
		coord = s.replicas[s.nodes[0].Name]
	}
	if coord.crashed || coord.paused {
		return fmt.Errorf("coordinator %s unavailable", coord.name)
	}

	reqAck := s.requiredWriteAcks(w)
	reachable := s.reachableReplicasLocked(coord)
	s.seq++
	opSeq := s.seq
	if len(reachable) < reqAck {
		for _, r := range reachable {
			s.applyDeleteLocked(r, id, opSeq)
		}
		return fmt.Errorf("delete quorum unreachable: need %d have %d", reqAck, len(reachable))
	}

	for _, r := range reachable {
		s.applyDeleteLocked(r, id, opSeq)
	}
	return nil
}

func (s *Store) Get(_ context.Context, id uint64, rOpts adapter.ReadOpts) (adapter.Point, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	coord, ok := s.replicas[rOpts.Node]
	if !ok {
		coord = s.replicas[s.nodes[0].Name]
	}
	if coord.crashed || coord.paused {
		return adapter.Point{}, false, fmt.Errorf("coordinator %s unavailable", coord.name)
	}

	reqRead := s.requiredReadAcks(rOpts.Consistency)
	reachable := s.reachableReplicasLocked(coord)
	if len(reachable) < reqRead {
		return adapter.Point{}, false, fmt.Errorf("read quorum unreachable: need %d have %d", reqRead, len(reachable))
	}

	// Pick latest non-deleted entry across queried replicas.
	var best storedEntry
	var hasBest bool
	for _, rep := range reachable[:reqRead] {
		e, exists := rep.data[id]
		if !exists {
			continue
		}
		if !hasBest || e.point.Rev > best.point.Rev {
			best = e
			hasBest = true
		}
	}
	if !hasBest {
		return adapter.Point{}, false, nil
	}

	// Planted bug: serve previous revision on QUORUM/majority read.
	consUpper := strings.ToUpper(rOpts.Consistency)
	if s.bugs.StaleReadQuorum && (consUpper == "QUORUM" || consUpper == "MAJORITY" || consUpper == "ALL") {
		if !best.deleted && best.prev != nil && best.point.Rev > 1 {
			s.staleInjected++
			return clonePoint(*best.prev), true, nil
		}
	}
	// Planted bug: serve previous revision on ONE read.
	if s.bugs.StaleReadOne && consUpper == "ONE" {
		if !best.deleted && best.prev != nil && best.point.Rev > 1 {
			s.staleInjected++
			return clonePoint(*best.prev), true, nil
		}
	}

	if best.deleted {
		return adapter.Point{}, false, nil
	}
	return clonePoint(best.point), true, nil
}

func (s *Store) Search(_ context.Context, q []float32, k int, sOpts adapter.SearchOpts) ([]adapter.Hit, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	coord, ok := s.replicas[sOpts.Node]
	if !ok {
		coord = s.replicas[s.nodes[0].Name]
	}
	if coord.crashed || coord.paused {
		return nil, fmt.Errorf("coordinator %s unavailable", coord.name)
	}

	source := make(map[uint64]adapter.Point, len(coord.data))
	if s.bugs.SearchIndexLag && s.indexLagActive && !sOpts.Exact {
		for id, pt := range coord.indexSnap {
			source[id] = pt
		}
	} else {
		for id, e := range coord.data {
			if !e.deleted {
				source[id] = e.point
			}
		}
		if s.bugs.GhostSearchHit && !sOpts.Exact {
			for id, pt := range coord.deletedLog {
				if _, alive := source[id]; !alive {
					source[id] = pt
				}
			}
		}
	}

	hits := make([]adapter.Hit, 0, len(source))
	for _, pt := range source {
		score := cosine(q, pt.Vector)
		hits = append(hits, adapter.Hit{
			ID:    pt.ID,
			Rev:   pt.Rev,
			Score: score,
		})
	}
	sort.Slice(hits, func(i, j int) bool {
		if hits[i].Score == hits[j].Score {
			return hits[i].ID < hits[j].ID
		}
		return hits[i].Score > hits[j].Score
	})
	if k > 0 && len(hits) > k {
		hits = hits[:k]
	}
	return hits, nil
}

func (s *Store) Dump(_ context.Context, node string) ([]adapter.Point, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.maybeConvergeLocked()

	rep, ok := s.replicas[node]
	if !ok {
		return nil, fmt.Errorf("unknown node %s", node)
	}
	out := make([]adapter.Point, 0, len(rep.data))
	for _, e := range rep.data {
		if !e.deleted {
			out = append(out, clonePoint(e.point))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (s *Store) DumpNodeLocal(_ context.Context, node string, keys []uint64) ([]adapter.Point, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.maybeConvergeLocked()

	rep, ok := s.replicas[node]
	if !ok {
		return nil, fmt.Errorf("unknown node %s", node)
	}
	out := make([]adapter.Point, 0, len(keys))
	for _, k := range keys {
		if e, exists := rep.data[k]; exists && !e.deleted {
			out = append(out, clonePoint(e.point))
		}
	}
	return out, nil
}

// Fault injection methods invoked by the ToyRep fault driver.

func (s *Store) KillNode(node string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.replicas[node]; ok {
		r.crashed = true
	}
}

func (s *Store) StartNode(node string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.replicas[node]; ok {
		r.crashed = false
	}
}

func (s *Store) PauseNode(node string, paused bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.replicas[node]; ok {
		r.paused = paused
	}
}

func (s *Store) IsolateNode(node string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for name, r := range s.replicas {
		if name == node {
			for _, n := range s.nodes {
				if n.Name != node {
					r.partition[n.Name] = true
				}
			}
		} else {
			r.partition[node] = true
		}
	}
}

func (s *Store) ClearPartitions() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.replicas {
		r.partition = make(map[string]bool)
	}
}

func (s *Store) HealAllFaults() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.replicas {
		r.crashed = false
		r.paused = false
		r.partition = make(map[string]bool)
	}
	if s.bugs.DelayConvergence {
		s.convergenceUntil = time.Now().Add(s.bugs.ConvergenceDelay)
	} else {
		s.syncReplicasLocked()
	}
	if s.bugs.SearchIndexLag {
		s.indexLagActive = false
		for _, r := range s.replicas {
			r.indexSnap = make(map[uint64]adapter.Point, len(r.data))
			for id, e := range r.data {
				if !e.deleted {
					r.indexSnap[id] = clonePoint(e.point)
				}
			}
		}
	}
	if s.bugs.ResurrectDelete && !s.resurrectedOnce {
		s.resurrectedOnce = true
		for _, r := range s.replicas {
			for id, oldPt := range r.deletedLog {
				r.data[id] = storedEntry{point: clonePoint(oldPt), deleted: false}
				r.indexSnap[id] = clonePoint(oldPt)
			}
		}
	}
}

func (s *Store) maybeConvergeLocked() {
	if s.bugs.DelayConvergence && !s.convergenceUntil.IsZero() && time.Now().After(s.convergenceUntil) {
		s.syncReplicasLocked()
		s.convergenceUntil = time.Time{}
	}
}

func (s *Store) syncReplicasLocked() {
	merged := make(map[uint64]storedEntry)
	for _, r := range s.replicas {
		for id, e := range r.data {
			cur, ok := merged[id]
			if !ok || e.seq > cur.seq {
				merged[id] = e
			}
		}
	}
	for _, r := range s.replicas {
		for id, e := range merged {
			cp := e
			cp.point = clonePoint(e.point)
			r.data[id] = cp
			if !cp.deleted {
				r.indexSnap[id] = clonePoint(cp.point)
			} else {
				delete(r.indexSnap, id)
			}
		}
	}
}

func (s *Store) applyUpsertLocked(r *replica, p adapter.Point, opSeq uint64) {
	cur, exists := r.data[p.ID]
	var prevPtr *adapter.Point
	if exists && !cur.deleted {
		cp := clonePoint(cur.point)
		prevPtr = &cp
	}
	r.data[p.ID] = storedEntry{
		point:   clonePoint(p),
		prev:    prevPtr,
		deleted: false,
		seq:     opSeq,
	}
	delete(r.deletedLog, p.ID)
	if !s.indexLagActive {
		r.indexSnap[p.ID] = clonePoint(p)
	} else {
		// Keep index snapshot at rev=1 (or initial entry) while lag is active.
		if _, hasSnap := r.indexSnap[p.ID]; !hasSnap && p.Rev == 1 {
			r.indexSnap[p.ID] = clonePoint(p)
		}
	}
}

func (s *Store) applyDeleteLocked(r *replica, id uint64, opSeq uint64) {
	cur, exists := r.data[id]
	var prevPtr *adapter.Point
	rev := uint64(1)
	if exists {
		if !cur.deleted {
			cp := clonePoint(cur.point)
			prevPtr = &cp
			r.deletedLog[id] = clonePoint(cur.point)
		}
		rev = cur.point.Rev + 1
	}
	r.data[id] = storedEntry{
		point:   adapter.Point{ID: id, Rev: rev},
		prev:    prevPtr,
		deleted: true,
		prevDel: exists && cur.deleted,
		seq:     opSeq,
	}
	if !s.indexLagActive {
		delete(r.indexSnap, id)
	}
}

func (s *Store) reachableReplicasLocked(coord *replica) []*replica {
	out := []*replica{coord}
	for _, n := range s.nodes {
		if n.Name == coord.name {
			continue
		}
		peer := s.replicas[n.Name]
		if peer.crashed || peer.paused || coord.partition[peer.name] || peer.partition[coord.name] {
			continue
		}
		out = append(out, peer)
	}
	return out
}

func (s *Store) requiredWriteAcks(w adapter.WriteOpts) int {
	n := len(s.nodes)
	if s.cfg.ReplicationFactor > 0 && s.cfg.ReplicationFactor < n {
		n = s.cfg.ReplicationFactor
	}
	switch strings.ToUpper(w.Consistency) {
	case "ALL":
		return n
	case "QUORUM":
		return n/2 + 1
	case "ONE":
		return 1
	}
	if s.cfg.WriteConsistencyFactor > 0 {
		if s.cfg.WriteConsistencyFactor > n {
			return n
		}
		return s.cfg.WriteConsistencyFactor
	}
	return 1
}

func (s *Store) requiredReadAcks(cons string) int {
	n := len(s.nodes)
	if s.cfg.ReplicationFactor > 0 && s.cfg.ReplicationFactor < n {
		n = s.cfg.ReplicationFactor
	}
	switch strings.ToUpper(cons) {
	case "ALL":
		return n
	case "QUORUM", "MAJORITY":
		return n/2 + 1
	default:
		return 1
	}
}

func clonePoint(p adapter.Point) adapter.Point {
	vec := make([]float32, len(p.Vector))
	copy(vec, p.Vector)
	return adapter.Point{ID: p.ID, Rev: p.Rev, Vector: vec}
}

func cosine(a, b []float32) float32 {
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
	return float32(dot / (math.Sqrt(na) * math.Sqrt(nb)))
}

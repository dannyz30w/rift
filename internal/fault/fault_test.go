package fault

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"rift/internal/adapter"
	"rift/internal/config"
	"rift/internal/history"
)

type recordedCmd struct {
	name string
	args []string
}

type mockCmdRunner struct {
	mu   sync.Mutex
	cmds []recordedCmd
}

func (m *mockCmdRunner) Run(_ context.Context, name string, args ...string) (string, error) {
	m.mu.Lock()
	m.cmds = append(m.cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
	m.mu.Unlock()
	if name == "docker" && len(args) > 0 && args[0] == "inspect" {
		if len(args) > 2 && strings.Contains(args[2], "Pid") {
			return "1234", nil
		}
		if len(args) > 3 {
			switch {
			case strings.HasSuffix(args[3], "node1"):
				return "172.20.0.2", nil
			case strings.HasSuffix(args[3], "node2"):
				return "172.20.0.3", nil
			default:
				return "172.20.0.4", nil
			}
		}
		return "172.20.0.2", nil
	}
	return "", nil
}

type fakeClusterAdapter struct {
	nodes          []adapter.Node
	fromMoved      string
	toMoved        string
	waitTransfered bool
}

func (f *fakeClusterAdapter) Setup(context.Context, adapter.CollectionConfig) error   { return nil }
func (f *fakeClusterAdapter) Upsert(context.Context, adapter.Point, adapter.WriteOpts) error {
	return nil
}
func (f *fakeClusterAdapter) Delete(context.Context, uint64, adapter.WriteOpts) error { return nil }
func (f *fakeClusterAdapter) Get(context.Context, uint64, adapter.ReadOpts) (adapter.Point, bool, error) {
	return adapter.Point{}, false, nil
}
func (f *fakeClusterAdapter) Search(context.Context, []float32, int, adapter.SearchOpts) ([]adapter.Hit, error) {
	return nil, nil
}
func (f *fakeClusterAdapter) Dump(context.Context, string) ([]adapter.Point, error) { return nil, nil }
func (f *fakeClusterAdapter) Nodes() []adapter.Node                                  { return f.nodes }
func (f *fakeClusterAdapter) Version(context.Context) (string, error)                { return "test", nil }
func (f *fakeClusterAdapter) HealthCheck(context.Context) error                      { return nil }
func (f *fakeClusterAdapter) LeaderNode(context.Context) (string, error)             { return f.nodes[0].Name, nil }
func (f *fakeClusterAdapter) Close() error                                           { return nil }
func (f *fakeClusterAdapter) ShardHolders(context.Context) ([]string, error) {
	return []string{"node2", "node3"}, nil
}
func (f *fakeClusterAdapter) FindMovePair(context.Context) (string, string, error) {
	return "node2", "node1", nil
}
func (f *fakeClusterAdapter) WaitForActiveTransfer(context.Context, time.Duration) (bool, error) {
	f.waitTransfered = true
	return true, nil
}
func (f *fakeClusterAdapter) MoveShardOrReplica(_ context.Context, fromNode, toNode string) error {
	f.fromMoved = fromNode
	f.toMoved = toNode
	return nil
}

func testNodes() []adapter.Node {
	return []adapter.Node{
		{Name: "node1", Container: "c1", Sidecar: "s1"},
		{Name: "node2", Container: "c2", Sidecar: "s2"},
		{Name: "node3", Container: "c3", Sidecar: "s3"},
	}
}

func TestDockerFaultDriverMoveAndKillUsesPlacementAndRestartsSidecar(t *testing.T) {
	runner := &mockCmdRunner{}
	store := &fakeClusterAdapter{nodes: testNodes()}
	clk := history.NewMonotonicClock()
	drv := NewDockerFaultDriver(runner, store, nil)
	drv.SetClock(clk)

	// Even with NodeIndex: -1, FindMovePair picks node2 -> node1 instead of panicking or colliding.
	ev, err := drv.ExecuteFault(context.Background(), config.FaultSpec{
		Kind:        "move_and_kill_sender",
		NodeIndex:   -1,
		DurationSec: 0,
	}, nil)
	if err != nil {
		t.Fatalf("move_and_kill_sender failed: %v", err)
	}
	if ev.Target != "node2" {
		t.Fatalf("expected FaultEvent.Target == node2, got %q", ev.Target)
	}
	if store.fromMoved != "node2" || store.toMoved != "node1" {
		t.Fatalf("expected FindMovePair node2->node1, got %s->%s", store.fromMoved, store.toMoved)
	}
	if !store.waitTransfered {
		t.Fatalf("expected WaitForActiveTransfer to be polled before killing sender")
	}

	sawKillC2 := false
	sawStartC2 := false
	sawRestartS2 := false
	for _, c := range runner.cmds {
		if c.name == "docker" && len(c.args) == 2 {
			if c.args[0] == "kill" && c.args[1] == "c2" {
				sawKillC2 = true
			}
			if c.args[0] == "start" && c.args[1] == "c2" {
				sawStartC2 = true
			}
			if c.args[0] == "restart" && c.args[1] == "s2" {
				sawRestartS2 = true
			}
		}
	}
	if !sawKillC2 || !sawStartC2 || !sawRestartS2 {
		t.Fatalf("expected kill c2, start c2, restart s2 sidecar; got cmds=%+v", runner.cmds)
	}

	// Completed kill+start must prune c2 from d.killedNodes so HealAll does NOT double-restart c2/s2.
	beforeHeal := len(runner.cmds)
	if err := drv.HealAll(context.Background()); err != nil {
		t.Fatalf("HealAll: %v", err)
	}
	if len(runner.cmds) != beforeHeal {
		t.Fatalf("expected HealAll after completed fault to run 0 commands, ran %+v", runner.cmds[beforeHeal:])
	}
}

func TestHealAllOnCanceledContext(t *testing.T) {
	runner := &mockCmdRunner{}
	store := &fakeClusterAdapter{nodes: testNodes()}
	drv := NewDockerFaultDriver(runner, store, nil)

	ctx, cancel := context.WithCancel(context.Background())
	_, err := drv.ExecuteFault(ctx, config.FaultSpec{
		Kind:      "asymmetric_partition",
		NodeIndex: 0,
	}, nil)
	if err != nil {
		t.Fatalf("asymmetric_partition failed: %v", err)
	}

	cancel() // canceled caller context must still allow HealAll cleanup
	if err := drv.HealAll(ctx); err != nil {
		t.Fatalf("HealAll failed: %v", err)
	}
	sawDropDelete := false
	for _, c := range runner.cmds {
		if strings.Contains(strings.Join(c.args, " "), "iptables -D") {
			sawDropDelete = true
		}
	}
	if !sawDropDelete {
		t.Fatalf("expected iptables -D cleanup even under canceled caller ctx")
	}
}

func TestKillAllRestartRecoversOnCanceledFaultCtx(t *testing.T) {
	runner := &mockCmdRunner{}
	store := &fakeClusterAdapter{nodes: testNodes()}
	drv := NewDockerFaultDriver(runner, store, nil)

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()

	ev, err := drv.ExecuteFault(ctx, config.FaultSpec{
		Kind:        "kill_all_restart",
		NodeIndex:   -1,
		DurationSec: 1,
	}, nil)
	if err != nil {
		t.Fatalf("kill_all_restart failed when faultCtx canceled mid-sleep: %v", err)
	}
	if ev.Target != "all" {
		t.Fatalf("expected Target=all, got %q", ev.Target)
	}
	starts := 0
	for _, c := range runner.cmds {
		if c.name == "docker" && len(c.args) == 2 && c.args[0] == "start" {
			starts++
		}
	}
	if starts != 3 {
		t.Fatalf("expected 3 parallel docker start calls, got %d", starts)
	}
}

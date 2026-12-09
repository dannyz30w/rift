package fault

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"time"

	"rift/internal/adapter"
	"rift/internal/config"
	"rift/internal/history"
)

// DockerFaultDriver implements workload.FaultDriver for Docker Compose clusters.
type DockerFaultDriver struct {
	runner CmdRunner
	store  adapter.Adapter
	nodes  []adapter.Node
	clock  *history.MonotonicClock

	mu             sync.Mutex
	partitionRules []PartitionRule
	pausedNodes    []string
	killedNodes    []string
	skewedPIDs     []int
}

// NewDockerFaultDriver builds a FaultDriver targeting live Docker Compose nodes.
func NewDockerFaultDriver(runner CmdRunner, store adapter.Adapter, clock *history.MonotonicClock) *DockerFaultDriver {
	if runner == nil {
		runner = ExecRunner{}
	}
	return &DockerFaultDriver{
		runner: runner,
		store:  store,
		nodes:  store.Nodes(),
		clock:  clock,
	}
}

func (d *DockerFaultDriver) pickNode(ctx context.Context, spec config.FaultSpec, rng *rand.Rand) (adapter.Node, error) {
	if spec.Kind == "kill_leader" {
		if cc, ok := d.store.(adapter.ClusterController); ok {
			if leader, err := cc.LeaderNode(ctx); err == nil {
				for _, n := range d.nodes {
					if n.Name == leader {
						return n, nil
					}
				}
			}
		}
	}
	if spec.NodeIndex >= 0 && spec.NodeIndex < len(d.nodes) {
		return d.nodes[spec.NodeIndex], nil
	}
	if rng != nil {
		return d.nodes[rng.Intn(len(d.nodes))], nil
	}
	return d.nodes[0], nil
}

func (d *DockerFaultDriver) ExecuteFault(ctx context.Context, spec config.FaultSpec, rng *rand.Rand) (history.FaultEvent, error) {
	target, err := d.pickNode(ctx, spec, rng)
	if err != nil {
		return history.FaultEvent{Kind: spec.Kind}, err
	}
	startNano := d.now()
	dur := time.Duration(spec.DurationSec) * time.Second
	if dur <= 0 {
		dur = 3 * time.Second
	}

	var opErr error
	var details string

	switch spec.Kind {
	case "kill_restart", "kill_leader":
		d.mu.Lock()
		d.killedNodes = append(d.killedNodes, target.Container)
		d.mu.Unlock()
		_, opErr = d.runner.Run(ctx, "docker", "kill", target.Container)
		time.Sleep(dur)
		_, startErr := d.runner.Run(ctx, "docker", "start", target.Container)
		if opErr == nil {
			opErr = startErr
		}
	case "stop_start":
		_, opErr = d.runner.Run(ctx, "docker", "stop", target.Container)
		time.Sleep(dur)
		_, startErr := d.runner.Run(ctx, "docker", "start", target.Container)
		if opErr == nil {
			opErr = startErr
		}
	case "pause":
		d.mu.Lock()
		d.pausedNodes = append(d.pausedNodes, target.Container)
		d.mu.Unlock()
		_, opErr = d.runner.Run(ctx, "docker", "pause", target.Container)
		time.Sleep(dur)
		_, unpErr := d.runner.Run(ctx, "docker", "unpause", target.Container)
		if opErr == nil {
			opErr = unpErr
		}
	case "partition":
		rules, pErr := IsolateNode(ctx, d.runner, target, d.nodes)
		d.mu.Lock()
		d.partitionRules = append(d.partitionRules, rules...)
		d.mu.Unlock()
		opErr = pErr
		if opErr == nil {
			time.Sleep(dur)
			opErr = HealPartitionRules(ctx, d.runner, rules)
		}
	case "netem_delay":
		opErr = ApplyNetemDelay(ctx, d.runner, target.Container, spec.DurationSec, spec.DelayMs, spec.JitterMs)
	case "netem_loss":
		opErr = ApplyNetemAndIngressLoss(ctx, d.runner, target, spec.DurationSec, spec.LossPct)
	case "move_shard", "move_and_kill_sender":
		peer := d.nodes[(spec.NodeIndex+1)%len(d.nodes)]
		if cc, ok := d.store.(adapter.ClusterController); ok {
			opErr = cc.MoveShardOrReplica(ctx, target.Name, peer.Name)
			details = fmt.Sprintf("%s -> %s", target.Name, peer.Name)
			if opErr == nil && spec.Kind == "move_and_kill_sender" {
				time.Sleep(500 * time.Millisecond)
				_, opErr = d.runner.Run(ctx, "docker", "kill", target.Container)
				time.Sleep(dur)
				_, startErr := d.runner.Run(ctx, "docker", "start", target.Container)
				if opErr == nil {
					opErr = startErr
				}
			}
		}
	case "clock_skew":
		pid, skewErr := ApplyClockSkew(ctx, d.runner, target.Container, spec.SkewMs)
		if pid > 0 {
			d.mu.Lock()
			d.skewedPIDs = append(d.skewedPIDs, pid)
			d.mu.Unlock()
		}
		opErr = skewErr
		if opErr == nil {
			time.Sleep(dur)
			opErr = ResetClockSkew(ctx, d.runner, pid)
		}
	default:
		opErr = fmt.Errorf("unknown fault kind %q", spec.Kind)
	}

	return history.FaultEvent{
		Kind:      spec.Kind,
		Target:    target.Name,
		StartNano: startNano,
		EndNano:   d.now(),
		Details:   details,
	}, opErr
}

func (d *DockerFaultDriver) HealAll(ctx context.Context) error {
	d.mu.Lock()
	rules := append([]PartitionRule(nil), d.partitionRules...)
	d.partitionRules = nil
	paused := append([]string(nil), d.pausedNodes...)
	d.pausedNodes = nil
	killed := append([]string(nil), d.killedNodes...)
	d.killedNodes = nil
	pids := append([]int(nil), d.skewedPIDs...)
	d.skewedPIDs = nil
	d.mu.Unlock()

	if len(rules) > 0 {
		_ = HealPartitionRules(ctx, d.runner, rules)
	}
	for _, c := range paused {
		_, _ = d.runner.Run(ctx, "docker", "unpause", c)
	}
	for _, c := range killed {
		_, _ = d.runner.Run(ctx, "docker", "start", c)
	}
	for _, p := range pids {
		_ = ResetClockSkew(ctx, d.runner, p)
	}
	return nil
}

func (d *DockerFaultDriver) now() int64 {
	if d.clock != nil {
		return d.clock.Now()
	}
	return time.Now().UnixNano()
}

// VerifyPartitionIsolation proves Milestone 3's partition invariant:
// isolating node0 drops peer-to-peer traffic while host-to-all-nodes HTTP traffic stays alive.
func VerifyPartitionIsolation(ctx context.Context, runner CmdRunner, store adapter.Adapter) error {
	if runner == nil {
		runner = ExecRunner{}
	}
	nodes := store.Nodes()
	if len(nodes) < 3 {
		return fmt.Errorf("need >= 3 nodes for partition verification, got %d", len(nodes))
	}
	cc, ok := store.(adapter.ClusterController)
	if !ok {
		return fmt.Errorf("adapter does not implement ClusterController")
	}
	if err := cc.HealthCheck(ctx); err != nil {
		return fmt.Errorf("pre-partition health check failed: %w", err)
	}

	rules, err := IsolateNode(ctx, runner, nodes[0], nodes)
	if err != nil {
		_ = HealPartitionRules(ctx, runner, rules)
		return fmt.Errorf("isolate %s: %w", nodes[0].Name, err)
	}
	defer func() {
		_ = HealPartitionRules(ctx, runner, rules)
	}()

	// 1. Host client HTTP traffic to ALL 3 nodes MUST still succeed.
	if err := cc.HealthCheck(ctx); err != nil {
		return fmt.Errorf("host client traffic blocked during peer partition: %w", err)
	}

	// 2. Peer-to-peer traffic between isolated sidecar and peer0 IP MUST fail.
	peerIP, err := ContainerIP(ctx, runner, nodes[1].Container)
	if err != nil {
		return err
	}
	probeURL := fmt.Sprintf("http://%s:6333/readyz", peerIP)
	if strings.Contains(nodes[1].Container, "weaviate") {
		probeURL = fmt.Sprintf("http://%s:8080/v1/.well-known/ready", peerIP)
	}
	_, peerErr := runner.Run(ctx, "docker", "exec", nodes[0].Sidecar,
		"curl", "-sS", "--max-time", "2", probeURL)
	if peerErr == nil {
		return fmt.Errorf("peer traffic from %s to %s (%s) unexpectedly succeeded during partition", nodes[0].Name, nodes[1].Name, peerIP)
	}

	// 3. Heal and confirm peer-to-peer connectivity recovers.
	if err := HealPartitionRules(ctx, runner, rules); err != nil {
		return fmt.Errorf("heal partition: %w", err)
	}
	if _, err := runner.Run(ctx, "docker", "exec", nodes[0].Sidecar,
		"curl", "-sf", "--max-time", "3", probeURL); err != nil {
		return fmt.Errorf("peer traffic did not recover after heal: %w", err)
	}
	return nil
}

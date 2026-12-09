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

	mu               sync.Mutex
	partitionRules   []PartitionRule
	ingressLossRules []IngressLossRule
	pausedNodes      []string
	killedNodes      []string
	skewedPIDs       []int
}

// SetClock attaches the workload's MonotonicClock so FaultEvent timestamps share the exact time base as history ops.
func (d *DockerFaultDriver) SetClock(clock *history.MonotonicClock) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.clock = clock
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

	targetName := target.Name
	var opErr error
	var details string
	var effStartNano, effEndNano int64

	recoveryContext := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 30*time.Second)
	}

	restartSidecar := func(rctx context.Context, n adapter.Node) {
		if n.Sidecar != "" {
			_, _ = d.runner.Run(rctx, "docker", "restart", n.Sidecar)
		}
	}

	switch spec.Kind {
	case "kill_restart", "kill_leader":
		d.mu.Lock()
		d.killedNodes = append(d.killedNodes, target.Container)
		d.mu.Unlock()
		_, opErr = d.runner.Run(ctx, "docker", "kill", target.Container)
		if opErr == nil {
			effStartNano = d.now()
		}
		time.Sleep(dur)
		effEndNano = d.now()
		recCtx, recCancel := recoveryContext()
		_, startErr := d.runner.Run(recCtx, "docker", "start", target.Container)
		if startErr == nil {
			restartSidecar(recCtx, target)
			d.pruneKilled(target.Container)
		}
		recCancel()
		if opErr == nil {
			opErr = startErr
		}
	case "kill_all_restart":
		targetName = "all"
		d.mu.Lock()
		for _, n := range d.nodes {
			d.killedNodes = append(d.killedNodes, n.Container)
		}
		d.mu.Unlock()

		var killWG sync.WaitGroup
		var errMu sync.Mutex
		for _, n := range d.nodes {
			node := n
			killWG.Add(1)
			go func() {
				defer killWG.Done()
				if _, err := d.runner.Run(ctx, "docker", "kill", node.Container); err != nil {
					errMu.Lock()
					if opErr == nil {
						opErr = err
					}
					errMu.Unlock()
				}
			}()
		}
		killWG.Wait()

		if opErr == nil {
			effStartNano = d.now()
		}
		time.Sleep(dur)
		effEndNano = d.now()

		recCtx, recCancel := recoveryContext()
		var startWG sync.WaitGroup
		for _, n := range d.nodes {
			node := n
			startWG.Add(1)
			go func() {
				defer startWG.Done()
				if _, err := d.runner.Run(recCtx, "docker", "start", node.Container); err != nil {
					errMu.Lock()
					if opErr == nil {
						opErr = err
					}
					errMu.Unlock()
				} else {
					restartSidecar(recCtx, node)
					d.pruneKilled(node.Container)
				}
			}()
		}
		startWG.Wait()
		recCancel()
		details = "all nodes killed & restarted"
	case "stop_start":
		d.mu.Lock()
		d.killedNodes = append(d.killedNodes, target.Container)
		d.mu.Unlock()
		_, opErr = d.runner.Run(ctx, "docker", "stop", target.Container)
		if opErr == nil {
			effStartNano = d.now()
		}
		time.Sleep(dur)
		effEndNano = d.now()
		recCtx, recCancel := recoveryContext()
		_, startErr := d.runner.Run(recCtx, "docker", "start", target.Container)
		if startErr == nil {
			restartSidecar(recCtx, target)
			d.pruneKilled(target.Container)
		}
		recCancel()
		if opErr == nil {
			opErr = startErr
		}
	case "pause":
		d.mu.Lock()
		d.pausedNodes = append(d.pausedNodes, target.Container)
		d.mu.Unlock()
		_, opErr = d.runner.Run(ctx, "docker", "pause", target.Container)
		if opErr == nil {
			effStartNano = d.now()
		}
		time.Sleep(dur)
		effEndNano = d.now()
		recCtx, recCancel := recoveryContext()
		_, unpErr := d.runner.Run(recCtx, "docker", "unpause", target.Container)
		if unpErr == nil {
			d.prunePaused(target.Container)
		}
		recCancel()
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
			effStartNano = d.now()
			time.Sleep(dur)
			effEndNano = d.now()
			recCtx, recCancel := recoveryContext()
			opErr = HealPartitionRules(recCtx, d.runner, rules)
			recCancel()
			if opErr == nil {
				d.prunePartitionRules(rules)
			}
		}
	case "asymmetric_partition":
		peerIdx := 0
		for i, n := range d.nodes {
			if n.Name != target.Name {
				peerIdx = i
				break
			}
		}
		peer := d.nodes[peerIdx]
		rules, pErr := AsymmetricPartition(ctx, d.runner, target, peer)
		d.mu.Lock()
		d.partitionRules = append(d.partitionRules, rules...)
		d.mu.Unlock()
		details = fmt.Sprintf("%s -> %s dropped", target.Name, peer.Name)
		opErr = pErr
		if opErr == nil {
			time.Sleep(dur)
			recCtx, recCancel := recoveryContext()
			opErr = HealPartitionRules(recCtx, d.runner, rules)
			recCancel()
			if opErr == nil {
				d.prunePartitionRules(rules)
			}
		}
	case "bridge_partition":
		if len(d.nodes) < 3 {
			opErr = fmt.Errorf("bridge_partition requires >= 3 nodes, got %d", len(d.nodes))
			break
		}
		other := d.nodes[(spec.NodeIndex+2)%len(d.nodes)]
		if spec.NodeIndex < 0 {
			target = d.nodes[0]
			other = d.nodes[2]
		}
		rules, pErr := BridgePartition(ctx, d.runner, target, other)
		d.mu.Lock()
		d.partitionRules = append(d.partitionRules, rules...)
		d.mu.Unlock()
		details = fmt.Sprintf("%s </-> %s", target.Name, other.Name)
		opErr = pErr
		if opErr == nil {
			time.Sleep(dur)
			recCtx, recCancel := recoveryContext()
			opErr = HealPartitionRules(recCtx, d.runner, rules)
			recCancel()
			if opErr == nil {
				d.prunePartitionRules(rules)
			}
		}
	case "netem_delay":
		opErr = ApplyNetemDelay(ctx, d.runner, target.Container, spec.DurationSec, spec.DelayMs, spec.JitterMs)
	case "netem_loss":
		_, lossErr := ApplyNetemAndIngressLoss(ctx, d.runner, target, d.nodes, spec.DurationSec, spec.LossPct)
		opErr = lossErr
	case "move_shard", "move_and_kill_sender":
		senderNode := target
		peerIdx := 0
		for i, n := range d.nodes {
			if n.Name != senderNode.Name {
				peerIdx = i
				break
			}
		}
		peer := d.nodes[peerIdx]
		if insp, ok := d.store.(adapter.ShardPlacementInspector); ok {
			if fn, tn, pairErr := insp.FindMovePair(ctx); pairErr == nil {
				for _, n := range d.nodes {
					if n.Name == fn {
						senderNode = n
					}
					if n.Name == tn {
						peer = n
					}
				}
			}
		}
		if cc, ok := d.store.(adapter.ClusterController); ok {
			targetName = senderNode.Name
			opErr = cc.MoveShardOrReplica(ctx, senderNode.Name, peer.Name)
			details = fmt.Sprintf("%s -> %s", senderNode.Name, peer.Name)
			if opErr == nil && spec.Kind == "move_and_kill_sender" {
				if insp, ok := d.store.(adapter.ShardPlacementInspector); ok {
					detected, _ := insp.WaitForActiveTransfer(ctx, 3*time.Second)
					if detected {
						details += " (transfer-triggered)"
					}
				} else {
					time.Sleep(500 * time.Millisecond)
				}
				d.mu.Lock()
				d.killedNodes = append(d.killedNodes, senderNode.Container)
				d.mu.Unlock()
				_, opErr = d.runner.Run(ctx, "docker", "kill", senderNode.Container)
				if opErr == nil {
					effStartNano = d.now()
				}
				time.Sleep(dur)
				effEndNano = d.now()
				recCtx, recCancel := recoveryContext()
				_, startErr := d.runner.Run(recCtx, "docker", "start", senderNode.Container)
				if startErr == nil {
					restartSidecar(recCtx, senderNode)
					d.pruneKilled(senderNode.Container)
				}
				recCancel()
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
			recCtx, recCancel := recoveryContext()
			opErr = ResetClockSkew(recCtx, d.runner, pid)
			recCancel()
			if opErr == nil {
				d.pruneSkewPID(pid)
			}
		}
	default:
		opErr = fmt.Errorf("unknown fault kind %q", spec.Kind)
	}

	return history.FaultEvent{
		Kind:               spec.Kind,
		Target:             targetName,
		StartNano:          startNano,
		EndNano:            d.now(),
		EffectiveStartNano: effStartNano,
		EffectiveEndNano:   effEndNano,
		Details:            details,
	}, opErr
}

func (d *DockerFaultDriver) HealAll(ctx context.Context) error {
	cleanCtx, cancel := liveCleanupContext(ctx)
	defer cancel()

	d.mu.Lock()
	rules := append([]PartitionRule(nil), d.partitionRules...)
	d.partitionRules = nil
	lossRules := append([]IngressLossRule(nil), d.ingressLossRules...)
	d.ingressLossRules = nil
	paused := append([]string(nil), d.pausedNodes...)
	d.pausedNodes = nil
	killed := append([]string(nil), d.killedNodes...)
	d.killedNodes = nil
	pids := append([]int(nil), d.skewedPIDs...)
	d.skewedPIDs = nil
	d.mu.Unlock()

	if len(rules) > 0 {
		_ = HealPartitionRules(cleanCtx, d.runner, rules)
	}
	if len(lossRules) > 0 {
		_ = HealIngressLossRules(cleanCtx, d.runner, lossRules)
	}
	for _, c := range paused {
		_, _ = d.runner.Run(cleanCtx, "docker", "unpause", c)
	}
	sidecarByContainer := make(map[string]string, len(d.nodes))
	for _, n := range d.nodes {
		sidecarByContainer[n.Container] = n.Sidecar
	}
	for _, c := range killed {
		if _, err := d.runner.Run(cleanCtx, "docker", "start", c); err == nil {
			if sc := sidecarByContainer[c]; sc != "" {
				_, _ = d.runner.Run(cleanCtx, "docker", "restart", sc)
			}
		}
	}
	for _, p := range pids {
		_ = ResetClockSkew(cleanCtx, d.runner, p)
	}
	return nil
}

func (d *DockerFaultDriver) pruneKilled(container string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.killedNodes = removeAllStrings(d.killedNodes, container)
}

func (d *DockerFaultDriver) prunePaused(container string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.pausedNodes = removeAllStrings(d.pausedNodes, container)
}

func (d *DockerFaultDriver) prunePartitionRules(healed []PartitionRule) {
	d.mu.Lock()
	defer d.mu.Unlock()
	healedSet := make(map[PartitionRule]bool, len(healed))
	for _, r := range healed {
		healedSet[r] = true
	}
	kept := d.partitionRules[:0]
	for _, r := range d.partitionRules {
		if !healedSet[r] {
			kept = append(kept, r)
		}
	}
	d.partitionRules = kept
}

func (d *DockerFaultDriver) pruneSkewPID(pid int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	kept := d.skewedPIDs[:0]
	for _, p := range d.skewedPIDs {
		if p != pid {
			kept = append(kept, p)
		}
	}
	d.skewedPIDs = kept
}

func removeAllStrings(slice []string, target string) []string {
	kept := slice[:0]
	for _, s := range slice {
		if s != target {
			kept = append(kept, s)
		}
	}
	return kept
}

func (d *DockerFaultDriver) now() int64 {
	d.mu.Lock()
	clk := d.clock
	d.mu.Unlock()
	if clk != nil {
		return clk.Now()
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

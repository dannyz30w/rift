package fault

import (
	"context"
	"fmt"
	"strings"
	"time"

	"rift/internal/adapter"
)

const (
	// Pinned Pumba container image matching ADR 002 / Hard Rule #6.
	PumbaImage = "ghcr.io/alexei-led/pumba:1.6.0"
)

// PartitionRule describes a peer-only iptables DROP rule pair (or single direction).
// Client traffic arriving from the Docker bridge gateway is explicitly spared.
type PartitionRule struct {
	Sidecar   string
	PeerIP    string
	Direction string // "" or "both" | "in" | "out"
}

// IngressLossRule describes an iptables statistical ingress packet drop rule.
type IngressLossRule struct {
	Sidecar string
	PeerIP  string
	Prob    string
}

// BuildPeerPartitionCommands builds iptables commands that block ONLY peer node IPs.
// It never installs a default-DROP policy on INPUT/OUTPUT so host client connections stay alive.
func BuildPeerPartitionCommands(peerIPs []string) [][]string {
	cmds := make([][]string, 0, len(peerIPs)*2)
	for _, ip := range peerIPs {
		ip = strings.TrimSpace(ip)
		if ip == "" {
			continue
		}
		cmds = append(cmds,
			[]string{"iptables", "-I", "INPUT", "-s", ip, "-j", "DROP"},
			[]string{"iptables", "-I", "OUTPUT", "-d", ip, "-j", "DROP"},
		)
	}
	return cmds
}

// BuildHealPartitionCommands removes the exact peer-only DROP rules.
func BuildHealPartitionCommands(peerIPs []string) [][]string {
	cmds := make([][]string, 0, len(peerIPs)*2)
	for _, ip := range peerIPs {
		ip = strings.TrimSpace(ip)
		if ip == "" {
			continue
		}
		cmds = append(cmds,
			[]string{"iptables", "-D", "INPUT", "-s", ip, "-j", "DROP"},
			[]string{"iptables", "-D", "OUTPUT", "-d", ip, "-j", "DROP"},
		)
	}
	return cmds
}

// IsolateNode installs bidirectional peer-only iptables DROP rules between isolated
// and every other cluster node, keeping Docker bridge gateway host traffic intact.
func IsolateNode(ctx context.Context, runner CmdRunner, isolated adapter.Node, all []adapter.Node) ([]PartitionRule, error) {
	ipByNode := make(map[string]string, len(all))
	for _, n := range all {
		ip, err := ContainerIP(ctx, runner, n.Container)
		if err != nil {
			return nil, fmt.Errorf("resolve IP for %s: %w", n.Container, err)
		}
		ipByNode[n.Name] = ip
	}

	isoIP := ipByNode[isolated.Name]
	var peerIPs []string
	for _, n := range all {
		if n.Name != isolated.Name {
			peerIPs = append(peerIPs, ipByNode[n.Name])
		}
	}

	var applied []PartitionRule
	// Block peers on isolated node's sidecar.
	for _, cmdArgs := range BuildPeerPartitionCommands(peerIPs) {
		execArgs := append([]string{"exec", isolated.Sidecar}, cmdArgs...)
		if _, err := runner.Run(ctx, "docker", execArgs...); err != nil {
			return applied, err
		}
	}
	for _, pip := range peerIPs {
		applied = append(applied, PartitionRule{Sidecar: isolated.Sidecar, PeerIP: pip})
	}

	// Block isolated IP symmetrically on each peer's sidecar.
	for _, n := range all {
		if n.Name == isolated.Name {
			continue
		}
		for _, cmdArgs := range BuildPeerPartitionCommands([]string{isoIP}) {
			execArgs := append([]string{"exec", n.Sidecar}, cmdArgs...)
			if _, err := runner.Run(ctx, "docker", execArgs...); err != nil {
				return applied, err
			}
		}
		applied = append(applied, PartitionRule{Sidecar: n.Sidecar, PeerIP: isoIP})
	}
	return applied, nil
}

// HealRuleCommands returns iptables delete commands matching the rule's Direction.
func HealRuleCommands(r PartitionRule) [][]string {
	ip := strings.TrimSpace(r.PeerIP)
	if ip == "" {
		return nil
	}
	switch r.Direction {
	case "in":
		return [][]string{{"iptables", "-D", "INPUT", "-s", ip, "-j", "DROP"}}
	case "out":
		return [][]string{{"iptables", "-D", "OUTPUT", "-d", ip, "-j", "DROP"}}
	default:
		return [][]string{
			{"iptables", "-D", "INPUT", "-s", ip, "-j", "DROP"},
			{"iptables", "-D", "OUTPUT", "-d", ip, "-j", "DROP"},
		}
	}
}

// AsymmetricPartition blocks traffic strictly from fromNode -> toNode while allowing toNode -> fromNode.
func AsymmetricPartition(ctx context.Context, runner CmdRunner, fromNode, toNode adapter.Node) ([]PartitionRule, error) {
	fromIP, err := ContainerIP(ctx, runner, fromNode.Container)
	if err != nil {
		return nil, fmt.Errorf("resolve IP for %s: %w", fromNode.Container, err)
	}
	toIP, err := ContainerIP(ctx, runner, toNode.Container)
	if err != nil {
		return nil, fmt.Errorf("resolve IP for %s: %w", toNode.Container, err)
	}
	var applied []PartitionRule
	if _, err := runner.Run(ctx, "docker", "exec", fromNode.Sidecar,
		"iptables", "-I", "OUTPUT", "-d", toIP, "-j", "DROP"); err != nil {
		return applied, err
	}
	applied = append(applied, PartitionRule{Sidecar: fromNode.Sidecar, PeerIP: toIP, Direction: "out"})
	if _, err := runner.Run(ctx, "docker", "exec", toNode.Sidecar,
		"iptables", "-I", "INPUT", "-s", fromIP, "-j", "DROP"); err != nil {
		return applied, err
	}
	applied = append(applied, PartitionRule{Sidecar: toNode.Sidecar, PeerIP: fromIP, Direction: "in"})
	return applied, nil
}

// BridgePartition splits nodeA and nodeC while keeping both connected to nodeB (A <-> B <-> C, A </-> C).
func BridgePartition(ctx context.Context, runner CmdRunner, nodeA, nodeC adapter.Node) ([]PartitionRule, error) {
	ipA, err := ContainerIP(ctx, runner, nodeA.Container)
	if err != nil {
		return nil, fmt.Errorf("resolve IP for %s: %w", nodeA.Container, err)
	}
	ipC, err := ContainerIP(ctx, runner, nodeC.Container)
	if err != nil {
		return nil, fmt.Errorf("resolve IP for %s: %w", nodeC.Container, err)
	}
	var applied []PartitionRule
	for _, cmdArgs := range BuildPeerPartitionCommands([]string{ipC}) {
		execArgs := append([]string{"exec", nodeA.Sidecar}, cmdArgs...)
		if _, err := runner.Run(ctx, "docker", execArgs...); err != nil {
			return applied, err
		}
	}
	applied = append(applied, PartitionRule{Sidecar: nodeA.Sidecar, PeerIP: ipC})
	for _, cmdArgs := range BuildPeerPartitionCommands([]string{ipA}) {
		execArgs := append([]string{"exec", nodeC.Sidecar}, cmdArgs...)
		if _, err := runner.Run(ctx, "docker", execArgs...); err != nil {
			return applied, err
		}
	}
	applied = append(applied, PartitionRule{Sidecar: nodeC.Sidecar, PeerIP: ipA})
	return applied, nil
}

func liveCleanupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx != nil && ctx.Err() == nil {
		return ctx, func() {}
	}
	return context.WithTimeout(context.Background(), 5*time.Second)
}

// HealPartitionRules removes previously installed peer-only DROP rules.
func HealPartitionRules(ctx context.Context, runner CmdRunner, rules []PartitionRule) error {
	cleanCtx, cancel := liveCleanupContext(ctx)
	defer cancel()
	var firstErr error
	for _, r := range rules {
		for _, cmdArgs := range HealRuleCommands(r) {
			execArgs := append([]string{"exec", r.Sidecar}, cmdArgs...)
			if _, err := runner.Run(cleanCtx, "docker", execArgs...); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// ApplyNetemDelay injects egress delay and jitter using pinned Pumba 1.6.0.
func ApplyNetemDelay(ctx context.Context, runner CmdRunner, container string, durationSec, delayMs, jitterMs int) error {
	dur := fmt.Sprintf("%ds", durationSec)
	_, err := runner.Run(ctx, "docker", "run", "--rm",
		"-v", "/var/run/docker.sock:/var/run/docker.sock",
		PumbaImage, "netem", "--duration", dur,
		"delay", "--time", fmt.Sprintf("%d", delayMs), "--jitter", fmt.Sprintf("%d", jitterMs),
		container,
	)
	return err
}

// ApplyNetemAndIngressLoss injects egress packet loss via pinned Pumba 1.6.0 and
// peer-scoped ingress packet loss via iptables statistic probability on the sidecar.
// Cleanup always executes with a live background timeout context so canceling ctx never leaks rules.
func ApplyNetemAndIngressLoss(ctx context.Context, runner CmdRunner, node adapter.Node, allNodes []adapter.Node, durationSec int, lossPct float64) ([]IngressLossRule, error) {
	var rules []IngressLossRule
	if node.Sidecar != "" && lossPct > 0 {
		prob := fmt.Sprintf("%.4f", lossPct/100.0)
		var peerIPs []string
		for _, n := range allNodes {
			if n.Name == node.Name {
				continue
			}
			if ip, err := ContainerIP(ctx, runner, n.Container); err == nil && ip != "" {
				peerIPs = append(peerIPs, ip)
			}
		}
		if len(peerIPs) > 0 {
			for _, pip := range peerIPs {
				_, _ = runner.Run(ctx, "docker", "exec", node.Sidecar,
					"iptables", "-I", "INPUT", "-s", pip, "-m", "statistic", "--mode", "random", "--probability", prob, "-j", "DROP")
				rules = append(rules, IngressLossRule{Sidecar: node.Sidecar, PeerIP: pip, Prob: prob})
			}
		} else {
			_, _ = runner.Run(ctx, "docker", "exec", node.Sidecar,
				"iptables", "-I", "INPUT", "-m", "statistic", "--mode", "random", "--probability", prob, "-j", "DROP")
			rules = append(rules, IngressLossRule{Sidecar: node.Sidecar, Prob: prob})
		}
	}
	dur := fmt.Sprintf("%ds", durationSec)
	_, err := runner.Run(ctx, "docker", "run", "--rm",
		"-v", "/var/run/docker.sock:/var/run/docker.sock",
		PumbaImage, "netem", "--duration", dur,
		"loss", "--percent", fmt.Sprintf("%.2f", lossPct),
		node.Container,
	)
	cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = HealIngressLossRules(cleanCtx, runner, rules)
	return rules, err
}

// HealIngressLossRules removes peer-scoped ingress loss iptables rules.
func HealIngressLossRules(ctx context.Context, runner CmdRunner, rules []IngressLossRule) error {
	cleanCtx, cancel := liveCleanupContext(ctx)
	defer cancel()
	var firstErr error
	for _, r := range rules {
		args := []string{"exec", r.Sidecar, "iptables", "-D", "INPUT"}
		if r.PeerIP != "" {
			args = append(args, "-s", r.PeerIP)
		}
		args = append(args, "-m", "statistic", "--mode", "random", "--probability", r.Prob, "-j", "DROP")
		if _, err := runner.Run(cleanCtx, "docker", args...); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

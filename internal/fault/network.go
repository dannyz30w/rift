package fault

import (
	"context"
	"fmt"
	"strings"

	"rift/internal/adapter"
)

const (
	// Pinned Pumba container image matching ADR 002 / Hard Rule #6.
	PumbaImage = "ghcr.io/alexei-led/pumba:1.6.0"
)

// PartitionRule describes a peer-only iptables DROP rule pair.
// Client traffic arriving from the Docker bridge gateway is explicitly spared.
type PartitionRule struct {
	Sidecar string
	PeerIP  string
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

// HealPartitionRules removes previously installed peer-only DROP rules.
func HealPartitionRules(ctx context.Context, runner CmdRunner, rules []PartitionRule) error {
	var firstErr error
	for _, r := range rules {
		for _, cmdArgs := range BuildHealPartitionCommands([]string{r.PeerIP}) {
			execArgs := append([]string{"exec", r.Sidecar}, cmdArgs...)
			if _, err := runner.Run(ctx, "docker", execArgs...); err != nil && firstErr == nil {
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
// ingress packet loss via iptables statistic probability on the sidecar.
func ApplyNetemAndIngressLoss(ctx context.Context, runner CmdRunner, node adapter.Node, durationSec int, lossPct float64) error {
	if node.Sidecar != "" && lossPct > 0 {
		prob := fmt.Sprintf("%.4f", lossPct/100.0)
		_, _ = runner.Run(ctx, "docker", "exec", node.Sidecar,
			"iptables", "-I", "INPUT", "-m", "statistic", "--mode", "random", "--probability", prob, "-j", "DROP")
	}
	dur := fmt.Sprintf("%ds", durationSec)
	_, err := runner.Run(ctx, "docker", "run", "--rm",
		"-v", "/var/run/docker.sock:/var/run/docker.sock",
		PumbaImage, "netem", "--duration", dur,
		"loss", "--percent", fmt.Sprintf("%.2f", lossPct),
		node.Container,
	)
	if node.Sidecar != "" && lossPct > 0 {
		prob := fmt.Sprintf("%.4f", lossPct/100.0)
		_, _ = runner.Run(ctx, "docker", "exec", node.Sidecar,
			"iptables", "-D", "INPUT", "-m", "statistic", "--mode", "random", "--probability", prob, "-j", "DROP")
	}
	return err
}

package fault

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"rift/internal/adapter"
)

type recordedCall struct {
	name string
	args []string
}

type fakeRunner struct {
	calls   []recordedCall
	ips     map[string]string
	failCmd string
}

func (f *fakeRunner) Run(_ context.Context, name string, args ...string) (string, error) {
	f.calls = append(f.calls, recordedCall{name: name, args: args})
	full := name + " " + strings.Join(args, " ")
	if f.failCmd != "" && strings.Contains(full, f.failCmd) {
		return "", fmt.Errorf("simulated failure on %s", full)
	}
	if name == "docker" && len(args) >= 4 && args[0] == "inspect" {
		target := args[len(args)-1]
		if ip, ok := f.ips[target]; ok {
			return ip, nil
		}
	}
	return "", nil
}

func TestPeerOnlyPartitionRulesNeverDropDefaultPolicy(t *testing.T) {
	cmds := BuildPeerPartitionCommands([]string{"172.20.0.3", "172.20.0.4"})
	if len(cmds) != 4 {
		t.Fatalf("expected 4 iptables commands, got %d", len(cmds))
	}
	for _, c := range cmds {
		joined := strings.Join(c, " ")
		if strings.Contains(joined, "-P ") || !strings.Contains(joined, "172.20.0.") {
			t.Fatalf("partition rule must only drop peer IP, got: %s", joined)
		}
	}
}

func TestIsolateNodeAndHealSymmetric(t *testing.T) {
	nodes := []adapter.Node{
		{Name: "n1", Container: "c1", Sidecar: "s1"},
		{Name: "n2", Container: "c2", Sidecar: "s2"},
		{Name: "n3", Container: "c3", Sidecar: "s3"},
	}
	fr := &fakeRunner{
		ips: map[string]string{"c1": "10.0.0.11", "c2": "10.0.0.12", "c3": "10.0.0.13"},
	}
	rules, err := IsolateNode(context.Background(), fr, nodes[0], nodes)
	if err != nil {
		t.Fatalf("IsolateNode: %v", err)
	}
	if len(rules) != 4 {
		t.Fatalf("expected 4 partition rules (2 on s1, 1 on s2, 1 on s3), got %d", len(rules))
	}
	if err := HealPartitionRules(context.Background(), fr, rules); err != nil {
		t.Fatalf("HealPartitionRules: %v", err)
	}
}

func TestPumbaImagePinned(t *testing.T) {
	if strings.Contains(PumbaImage, ":latest") || PumbaImage != "ghcr.io/alexei-led/pumba:1.6.0" {
		t.Fatalf("Pumba image must be pinned to 1.6.0, got %q", PumbaImage)
	}
}

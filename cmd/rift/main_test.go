package main

import (
	"strings"
	"testing"

	"rift/internal/history"
)

func TestParseRunArgsBooleanFlagsAndPositionals(t *testing.T) {
	opts, err := parseRunArgs([]string{
		"--fail-on-violation",
		"experiments/toyrep-clean.yaml",
		"--seeds", "3",
		"--fresh-cluster",
	})
	if err != nil {
		t.Fatalf("parseRunArgs failed: %v", err)
	}
	if opts.expPath != "experiments/toyrep-clean.yaml" {
		t.Fatalf("unexpected expPath: %s", opts.expPath)
	}
	if !opts.failOnViolation || !opts.freshCluster || opts.seedsCount != 3 {
		t.Fatalf("unexpected opts: %+v", opts)
	}
}

func TestFormatKeyTraceInterleavesOpsAndFaults(t *testing.T) {
	faults := []history.FaultEvent{
		{Kind: "partition", Target: "node1", StartNano: 15_000_000, EndNano: 25_000_000},
	}
	ops := []history.Op{
		{Client: 1, Kind: "upsert", Key: 5, Rev: 2, Call: 10_000_000, Return: 12_000_000, ErrClass: "ok"},
		{Client: 2, Kind: "get", Key: 5, Call: 20_000_000, Return: 22_000_000, ErrClass: "indeterminate"},
		{Client: 2, Kind: "get", Key: 99, Call: 18_000_000, Return: 19_000_000, ErrClass: "ok"},
	}
	lines := formatKeyTrace(5, faults, ops)
	if len(lines) != 3 {
		t.Fatalf("expected 3 trace lines (2 for key 5 + 1 fault), got %d: %v", len(lines), lines)
	}
	if !strings.Contains(lines[1], "FAULT partition") {
		t.Fatalf("expected fault interleaved at t=15ms between t=10ms and t=20ms ops, got: %v", lines)
	}
}

func TestCmdRunRejectsInvalidPointsOverride(t *testing.T) {
	err := cmdRun([]string{"../../experiments/toyrep-clean.yaml", "--points", "10"})
	if err == nil || !strings.Contains(err.Error(), "hot_set_size") {
		t.Fatalf("expected hot_set_size validation failure when --points 10 overrides points < hot_set_size=20, got: %v", err)
	}
}

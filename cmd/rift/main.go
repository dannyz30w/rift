package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"rift/internal/adapter"
	"rift/internal/adapter/qdrant"
	"rift/internal/adapter/toyrep"
	"rift/internal/adapter/weaviate"
	"rift/internal/checker"
	"rift/internal/config"
	"rift/internal/fault"
	"rift/internal/history"
	"rift/internal/workload"
)

const harnessVersion = "rift-0.1.0"

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "run":
		if err := cmdRun(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "rift run error: %v\n", err)
			os.Exit(1)
		}
	case "check":
		if err := cmdCheck(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "rift check error: %v\n", err)
			os.Exit(1)
		}
	case "verify-partition":
		if err := cmdVerifyPartition(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "rift verify-partition error: %v\n", err)
			os.Exit(1)
		}
	case "trace":
		if err := cmdTrace(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "rift trace error: %v\n", err)
			os.Exit(1)
		}
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `RIFT - Reproducible Invariant and Fault Testing

Usage:
  rift run <experiment.yaml> [--seed N] [--seeds K] [--points N] [--out results] [--fail-on-violation] [--fresh-cluster] [--save-logs]
  rift check <results/run-id>
  rift trace <results/run-id> --key K
  rift verify-partition --target qdrant|weaviate [--compose deploy/qdrant.yml]
`)
}

type runOptions struct {
	expPath         string
	seed            int64
	seedsCount      int
	points          int
	outBase         string
	failOnViolation bool
	freshCluster    bool
	saveLogs        bool
}

func parseRunArgs(args []string) (runOptions, error) {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	sFlag := fs.Int64("seed", 0, "override single seed")
	scFlag := fs.Int("seeds", 0, "run first K seeds (generating 1..K if needed)")
	pFlag := fs.Int("points", 0, "override workload.points (e.g., 100000)")
	oFlag := fs.String("out", "results", "base output directory")
	failFlag := fs.Bool("fail-on-violation", false, "exit non-zero if any seed produces candidate violations or harness errors")
	freshFlag := fs.Bool("fresh-cluster", false, "recreate Docker Compose volumes/containers before each seed")
	logsFlag := fs.Bool("save-logs", false, "always save docker compose logs for every run")

	valueFlags := map[string]bool{
		"-seed": true, "--seed": true,
		"-seeds": true, "--seeds": true,
		"-points": true, "--points": true,
		"-out": true, "--out": true,
	}

	// Separate flags from positional args so flags work both before and after <experiment.yaml>.
	var flagArgs, posArgs []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if strings.HasPrefix(a, "-") {
			flagArgs = append(flagArgs, a)
			if valueFlags[a] && !strings.Contains(a, "=") && i+1 < len(args) {
				flagArgs = append(flagArgs, args[i+1])
				i++
			}
		} else {
			posArgs = append(posArgs, a)
		}
	}
	if err := fs.Parse(flagArgs); err != nil {
		return runOptions{}, err
	}
	posArgs = append(posArgs, fs.Args()...)
	if len(posArgs) < 1 {
		return runOptions{}, fmt.Errorf("missing experiment YAML path")
	}
	return runOptions{
		expPath:         posArgs[0],
		seed:            *sFlag,
		seedsCount:      *scFlag,
		points:          *pFlag,
		outBase:         *oFlag,
		failOnViolation: *failFlag,
		freshCluster:    *freshFlag,
		saveLogs:        *logsFlag,
	}, nil
}

func cmdRun(args []string) error {
	opts, err := parseRunArgs(args)
	if err != nil {
		return err
	}
	exp, err := config.Load(opts.expPath)
	if err != nil {
		return err
	}
	if err := checker.ValidateClaims(exp.Claims); err != nil {
		return err
	}
	if opts.points > 0 {
		exp.Workload.Points = opts.points
		if err := exp.Validate(); err != nil {
			return err
		}
	}

	seeds := exp.Seeds
	if opts.seed != 0 {
		seeds = []int64{opts.seed}
	} else if opts.seedsCount > 0 {
		seeds = make([]int64, opts.seedsCount)
		for i := 0; i < opts.seedsCount; i++ {
			if i < len(exp.Seeds) {
				seeds[i] = exp.Seeds[i]
			} else {
				seeds[i] = int64(i + 1)
			}
		}
	}

	ts := time.Now().UTC().Format("20060102-150405")
	ctx := context.Background()

	var cleanCount, violationCount, harnessErrCount int
	for _, seed := range seeds {
		if opts.freshCluster && exp.ComposeFile != "" {
			if err := resetClusterForSeed(ctx, exp); err != nil {
				return fmt.Errorf("fresh-cluster reset before seed %d: %w", seed, err)
			}
		}

		runID := fmt.Sprintf("%s-%s-s%d", strings.ToLower(exp.ID), ts, seed)
		runDir := filepath.Join(opts.outBase, runID)

		store, drv, err := buildTarget(exp)
		if err != nil {
			return err
		}

		runStartISO := time.Now().UTC().Format(time.RFC3339)
		runner := workload.NewRunner(exp, store, drv, runDir, runID, seed, harnessVersion)
		res, runErr := runner.Run(ctx)
		if runErr != nil {
			if exp.ComposeFile != "" {
				_ = fault.CaptureComposeLogs(ctx, fault.ExecRunner{}, exp.ComposeFile, filepath.Join(runDir, "logs"), runStartISO)
			}
			if cc, ok := store.(adapter.ClusterController); ok {
				_ = cc.Close()
			}
			return fmt.Errorf("seed %d run failed: %w", seed, runErr)
		}

		v, err := checker.Evaluate(exp, res.Meta, res.History, res.Stored, res.Served, runDir)
		if err != nil {
			if cc, ok := store.(adapter.ClusterController); ok {
				_ = cc.Close()
			}
			return fmt.Errorf("seed %d evaluate failed: %w", seed, err)
		}

		if (v.CandidateViolationCnt > 0 || v.Status == "harness-error" || opts.saveLogs) && exp.ComposeFile != "" {
			_ = fault.CaptureComposeLogs(ctx, fault.ExecRunner{}, exp.ComposeFile, filepath.Join(runDir, "logs"), runStartISO)
		}
		if cc, ok := store.(adapter.ClusterController); ok {
			_ = cc.Close()
		}

		switch v.Status {
		case "clean":
			cleanCount++
		case "harness-error":
			harnessErrCount++
		default:
			violationCount++
		}

		fmt.Printf("[%s] seed=%d status=%s candidate_violations=%d indeterminate=%d recall_q=%.4f dir=%s\n",
			exp.ID, seed, v.Status, v.CandidateViolationCnt, v.Metrics.IndeterminateWrites, v.Metrics.ExactRecallQuiesce, runDir)
	}

	fmt.Printf("Summary %s: %d/%d clean, %d/%d candidate-violation, %d/%d harness-error\n",
		exp.ID, cleanCount, len(seeds), violationCount, len(seeds), harnessErrCount, len(seeds))

	if opts.failOnViolation && (violationCount > 0 || harnessErrCount > 0) {
		return fmt.Errorf("%d candidate-violation(s) and %d harness-error(s) detected with --fail-on-violation", violationCount, harnessErrCount)
	}
	return nil
}

func resetClusterForSeed(ctx context.Context, exp *config.Experiment) error {
	if err := fault.ComposeDown(ctx, fault.ExecRunner{}, exp.ComposeFile); err != nil {
		return err
	}
	if err := fault.ComposeUp(ctx, fault.ExecRunner{}, exp.ComposeFile); err != nil {
		return err
	}
	store, _, err := buildTarget(exp)
	if err != nil {
		return err
	}
	if cc, ok := store.(adapter.ClusterController); ok {
		defer cc.Close()
		deadline := time.Now().Add(90 * time.Second)
		for time.Now().Before(deadline) {
			if herr := cc.HealthCheck(ctx); herr == nil {
				return nil
			}
			time.Sleep(time.Second)
		}
		return cc.HealthCheck(ctx)
	}
	return nil
}

func cmdCheck(args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: rift check <results/run-id>")
	}
	runDir := args[0]

	var meta history.RunMeta
	if err := history.ReadJSON(filepath.Join(runDir, "run.json"), &meta); err != nil {
		return fmt.Errorf("read run.json: %w", err)
	}
	if meta.Config == nil {
		return fmt.Errorf("run.json missing embedded config")
	}
	meta.Config.ApplyDefaults()

	ops, err := history.LoadHistory(filepath.Join(runDir, "history.jsonl"))
	if err != nil {
		return fmt.Errorf("read history.jsonl: %w", err)
	}
	var stored history.StoredState
	if err := history.ReadJSON(filepath.Join(runDir, "stored_state.json"), &stored); err != nil {
		return fmt.Errorf("read stored_state.json: %w", err)
	}
	var served history.ServedQueries
	if err := history.ReadJSON(filepath.Join(runDir, "served_queries.json"), &served); err != nil {
		return fmt.Errorf("read served_queries.json: %w", err)
	}

	v, err := checker.Evaluate(meta.Config, meta, ops, stored, served, runDir)
	if err != nil {
		return err
	}
	fmt.Printf("Checked %s: status=%s candidate_violations=%d\n", runDir, v.Status, v.CandidateViolationCnt)
	return nil
}

func cmdVerifyPartition(args []string) error {
	fs := flag.NewFlagSet("verify-partition", flag.ContinueOnError)
	target := fs.String("target", "", "target database: qdrant|weaviate")
	composePath := fs.String("compose", "", "compose file path (used to infer target when --target is omitted)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *target == "" {
		if strings.Contains(strings.ToLower(*composePath), "weaviate") {
			*target = "weaviate"
		} else {
			*target = "qdrant"
		}
	}
	if *composePath != "" {
		if _, err := os.Stat(*composePath); err != nil {
			return fmt.Errorf("compose file %s: %w", *composePath, err)
		}
	}
	var store adapter.Adapter
	switch *target {
	case "qdrant":
		store = qdrant.New(nil)
	case "weaviate":
		store = weaviate.New(nil)
	default:
		return fmt.Errorf("unsupported target %q", *target)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := fault.VerifyPartitionIsolation(ctx, fault.ExecRunner{}, store); err != nil {
		return err
	}
	fmt.Printf("Partition isolation verified for %s: peer traffic blocked, host client traffic spared.\n", *target)
	return nil
}

func cmdTrace(args []string) error {
	fs := flag.NewFlagSet("trace", flag.ContinueOnError)
	keyFlag := fs.Uint64("key", 0, "key ID to trace chronologically with faults")
	var flagArgs, posArgs []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if strings.HasPrefix(a, "-") {
			flagArgs = append(flagArgs, a)
			if (a == "-key" || a == "--key") && !strings.Contains(a, "=") && i+1 < len(args) {
				flagArgs = append(flagArgs, args[i+1])
				i++
			}
		} else {
			posArgs = append(posArgs, a)
		}
	}
	if err := fs.Parse(flagArgs); err != nil {
		return err
	}
	posArgs = append(posArgs, fs.Args()...)
	if len(posArgs) < 1 || *keyFlag == 0 {
		return fmt.Errorf("usage: rift trace <results/run-id> --key K")
	}
	runDir := posArgs[0]
	var meta history.RunMeta
	if err := history.ReadJSON(filepath.Join(runDir, "run.json"), &meta); err != nil {
		return fmt.Errorf("read run.json: %w", err)
	}
	ops, err := history.LoadHistory(filepath.Join(runDir, "history.jsonl"))
	if err != nil {
		return fmt.Errorf("read history.jsonl: %w", err)
	}
	lines := formatKeyTrace(*keyFlag, meta.FaultSchedule, ops)
	for _, l := range lines {
		fmt.Println(l)
	}
	return nil
}

func formatKeyTrace(key uint64, faults []history.FaultEvent, ops []history.Op) []string {
	type item struct {
		t    int64
		line string
	}
	var items []item
	for _, f := range faults {
		items = append(items, item{
			t: f.StartNano,
			line: fmt.Sprintf("[%8.2fms -> %8.2fms] FAULT %-16s target=%s %s",
				float64(f.StartNano)/1e6, float64(f.EndNano)/1e6, f.Kind, f.Target, f.Details),
		})
	}
	for _, op := range ops {
		if op.Key != key {
			continue
		}
		items = append(items, item{
			t: op.Call,
			line: fmt.Sprintf("[%8.2fms -> %8.2fms] c%-2d %-6s key=%d rev=%d node=%s err=%s phase=%s out=%v",
				float64(op.Call)/1e6, float64(op.Return)/1e6, op.Client, op.Kind, op.Key, op.Rev, op.Node, op.ErrClass, op.Phase, op.Output),
		})
	}
	sort.SliceStable(items, func(i, j int) bool { return items[i].t < items[j].t })
	out := make([]string, len(items))
	for i := range items {
		out[i] = items[i].line
	}
	return out
}

func buildTarget(exp *config.Experiment) (adapter.Adapter, workload.FaultDriver, error) {
	switch exp.Target {
	case "toyrep":
		delay := time.Duration(exp.ToyRep.ConvergenceDelayMs) * time.Millisecond
		store := toyrep.New(toyrep.PlantedBugs{
			DropAckWrite:          exp.ToyRep.BugDropAckWrite,
			ResurrectDelete:       exp.ToyRep.BugResurrectDelete,
			StaleReadQuorum:       exp.ToyRep.BugStaleReadQuorum,
			StaleReadOne:          exp.ToyRep.BugStaleReadOne,
			DelayConvergence:      exp.ToyRep.BugDelayConvergence,
			SearchIndexLag:        exp.ToyRep.BugSearchIndexLag,
			IllegalAckDuringFault: exp.ToyRep.BugIllegalAckDuringFault,
			GhostSearchHit:        exp.ToyRep.BugGhostSearchHit,
			TornVector:            exp.ToyRep.BugTornVector,
			ConvergenceDelay:      delay,
		})
		return store, &checker.ToyRepFaultDriver{Store: store}, nil
	case "qdrant":
		var nodes []adapter.Node
		if len(exp.NodeAddrs) > 0 {
			defaults := qdrant.DefaultNodes()
			for i, addr := range exp.NodeAddrs {
				n := adapter.Node{Name: fmt.Sprintf("qdrant-node%d", i+1), Addr: addr}
				if i < len(defaults) {
					n.Container = defaults[i].Container
					n.Sidecar = defaults[i].Sidecar
				}
				nodes = append(nodes, n)
			}
		}
		store := qdrant.New(nodes)
		return store, fault.NewDockerFaultDriver(fault.ExecRunner{}, store, nil), nil
	case "weaviate":
		var nodes []adapter.Node
		if len(exp.NodeAddrs) > 0 {
			defaults := weaviate.DefaultNodes()
			for i, addr := range exp.NodeAddrs {
				n := adapter.Node{Name: fmt.Sprintf("node%d", i+1), Addr: addr}
				if i < len(defaults) {
					n.Container = defaults[i].Container
					n.Sidecar = defaults[i].Sidecar
				}
				nodes = append(nodes, n)
			}
		}
		store := weaviate.New(nodes)
		return store, fault.NewDockerFaultDriver(fault.ExecRunner{}, store, nil), nil
	default:
		return nil, nil, fmt.Errorf("unknown target %q", exp.Target)
	}
}

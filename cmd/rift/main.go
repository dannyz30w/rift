package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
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
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `RIFT - Reproducible Invariant and Fault Testing

Usage:
  rift run <experiment.yaml> [--seed N] [--seeds K] [--points N] [--out results]
  rift check <results/run-id>
  rift verify-partition --target qdrant|weaviate [--compose deploy/qdrant.yml]
`)
}

func parseRunArgs(args []string) (expPath string, seedFlag int64, seedsCount int, pointsFlag int, outBase string, err error) {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	sFlag := fs.Int64("seed", 0, "override single seed")
	scFlag := fs.Int("seeds", 0, "run first K seeds (generating 1..K if needed)")
	pFlag := fs.Int("points", 0, "override workload.points (e.g., 100000)")
	oFlag := fs.String("out", "results", "base output directory")

	// Separate flags from positional args so flags work both before and after <experiment.yaml>.
	var flagArgs, posArgs []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if strings.HasPrefix(a, "-") {
			flagArgs = append(flagArgs, a)
			if !strings.Contains(a, "=") && i+1 < len(args) {
				flagArgs = append(flagArgs, args[i+1])
				i++
			}
		} else {
			posArgs = append(posArgs, a)
		}
	}
	if err = fs.Parse(flagArgs); err != nil {
		return
	}
	posArgs = append(posArgs, fs.Args()...)
	if len(posArgs) < 1 {
		err = fmt.Errorf("missing experiment YAML path")
		return
	}
	return posArgs[0], *sFlag, *scFlag, *pFlag, *oFlag, nil
}

func cmdRun(args []string) error {
	expPath, seedVal, seedsCount, pointsVal, outBase, err := parseRunArgs(args)
	if err != nil {
		return err
	}
	exp, err := config.Load(expPath)
	if err != nil {
		return err
	}
	if err := checker.ValidateClaims(exp.Claims); err != nil {
		return err
	}
	if pointsVal > 0 {
		exp.Workload.Points = pointsVal
	}

	seeds := exp.Seeds
	if seedVal != 0 {
		seeds = []int64{seedVal}
	} else if seedsCount > 0 {
		seeds = make([]int64, seedsCount)
		for i := 0; i < seedsCount; i++ {
			if i < len(exp.Seeds) {
				seeds[i] = exp.Seeds[i]
			} else {
				seeds[i] = int64(i + 1)
			}
		}
	}

	ts := time.Now().UTC().Format("20060102-150405")
	ctx := context.Background()

	var cleanCount, violationCount int
	for _, seed := range seeds {
		runID := fmt.Sprintf("%s-%s-s%d", strings.ToLower(exp.ID), ts, seed)
		runDir := filepath.Join(outBase, runID)

		store, drv, err := buildTarget(exp)
		if err != nil {
			return err
		}

		runner := workload.NewRunner(exp, store, drv, runDir, runID, seed, harnessVersion)
		res, err := runner.Run(ctx)
		if cc, ok := store.(adapter.ClusterController); ok {
			_ = cc.Close()
		}
		if err != nil {
			return fmt.Errorf("seed %d run failed: %w", seed, err)
		}

		v, err := checker.Evaluate(exp, res.Meta, res.History, res.Stored, res.Served, runDir)
		if err != nil {
			return fmt.Errorf("seed %d evaluate failed: %w", seed, err)
		}

		if v.CandidateViolationCnt == 0 {
			cleanCount++
		} else {
			violationCount++
		}

		fmt.Printf("[%s] seed=%d status=%s candidate_violations=%d indeterminate=%d recall_q=%.4f dir=%s\n",
			exp.ID, seed, v.Status, v.CandidateViolationCnt, v.Metrics.IndeterminateWrites, v.Metrics.ExactRecallQuiesce, runDir)
	}

	fmt.Printf("Summary %s: %d/%d clean, %d/%d candidate-violation\n",
		exp.ID, cleanCount, len(seeds), violationCount, len(seeds))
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
	target := fs.String("target", "qdrant", "target database: qdrant|weaviate")
	_ = fs.String("compose", "deploy/qdrant.yml", "compose file path")
	if err := fs.Parse(args); err != nil {
		return err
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

func buildTarget(exp *config.Experiment) (adapter.Adapter, workload.FaultDriver, error) {
	switch exp.Target {
	case "toyrep":
		delay := time.Duration(exp.ToyRep.ConvergenceDelayMs) * time.Millisecond
		store := toyrep.New(toyrep.PlantedBugs{
			DropAckWrite:     exp.ToyRep.BugDropAckWrite,
			ResurrectDelete:  exp.ToyRep.BugResurrectDelete,
			StaleReadQuorum:  exp.ToyRep.BugStaleReadQuorum,
			StaleReadOne:     exp.ToyRep.BugStaleReadOne,
			DelayConvergence: exp.ToyRep.BugDelayConvergence,
			SearchIndexLag:   exp.ToyRep.BugSearchIndexLag,
			ConvergenceDelay: delay,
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

package config

import (
	"path/filepath"
	"testing"
)

func validTestExp() *Experiment {
	e := &Experiment{
		ID:     "TEST-01",
		Target: "qdrant",
		Claims: []string{"Q3"},
		Collection: CollectionSection{
			Name: "test_col",
		},
		Checks: ChecksSection{Porcupine: true},
	}
	e.ApplyDefaults()
	return e
}

func TestExperimentValidateRejectsInvalidHotSetFaultOrPorcupine(t *testing.T) {
	e := validTestExp()
	e.Workload.Points = 100
	e.Workload.HotSetSize = 101
	if err := e.Validate(); err == nil {
		t.Fatalf("expected error when hot_set_size > points")
	}

	e = validTestExp()
	e.Faults = []FaultSpec{{Kind: "bogus_fault"}}
	if err := e.Validate(); err == nil {
		t.Fatalf("expected error for unknown fault kind")
	}

	e = validTestExp()
	e.Claims = []string{"Q1"} // eventual/convergence claim only, not linearizable
	e.Checks.Porcupine = true
	if err := e.Validate(); err == nil {
		t.Fatalf("expected error when porcupine=true has no linearizable/staleness claim")
	}
}

func TestAllRepoExperimentsLoadAndValidate(t *testing.T) {
	files, err := filepath.Glob("../../experiments/*.yaml")
	if err != nil {
		t.Fatalf("glob experiments: %v", err)
	}
	if len(files) < 15 {
		t.Fatalf("expected at least 15 experiment configs, found %d", len(files))
	}
	for _, f := range files {
		if _, err := Load(f); err != nil {
			t.Fatalf("experiment %s failed strict validation: %v", f, err)
		}
	}
}

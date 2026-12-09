package config

import (
	"path/filepath"
	"testing"
)

func TestAllExperimentYAMLsValid(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("..", "..", "experiments", "*.yaml"))
	if err != nil {
		t.Fatalf("glob experiments: %v", err)
	}
	if len(files) < 14 {
		t.Fatalf("expected at least 14 experiment YAMLs, found %d", len(files))
	}
	for _, f := range files {
		exp, err := Load(f)
		if err != nil {
			t.Errorf("experiment %s failed Load/Validate: %v", f, err)
			continue
		}
		if len(exp.Claims) == 0 {
			t.Errorf("experiment %s has no claims", f)
		}
	}
}

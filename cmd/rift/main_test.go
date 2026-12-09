package main

import "testing"

func TestParseRunArgsFlagsAfterPath(t *testing.T) {
	exp, seed, seeds, pts, out, err := parseRunArgs([]string{"experiments/q-01.yaml", "--points", "1000", "--seed", "42", "--out", "tmp_res"})
	if err != nil {
		t.Fatalf("parseRunArgs: %v", err)
	}
	if exp != "experiments/q-01.yaml" || seed != 42 || seeds != 0 || pts != 1000 || out != "tmp_res" {
		t.Fatalf("unexpected parsed args: exp=%s seed=%d seeds=%d pts=%d out=%s", exp, seed, seeds, pts, out)
	}

	exp2, seed2, seeds2, pts2, out2, err := parseRunArgs([]string{"--seeds=20", "--points=100000", "experiments/w-01.yaml"})
	if err != nil {
		t.Fatalf("parseRunArgs2: %v", err)
	}
	if exp2 != "experiments/w-01.yaml" || seed2 != 0 || seeds2 != 20 || pts2 != 100000 || out2 != "results" {
		t.Fatalf("unexpected parsed args2: exp=%s seed=%d seeds=%d pts=%d out=%s", exp2, seed2, seeds2, pts2, out2)
	}
}

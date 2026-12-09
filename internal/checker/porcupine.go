package checker

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"sort"
	"time"

	"github.com/anishathalye/porcupine"
	"rift/internal/history"
)

type registerInput struct {
	Kind string // "upsert" | "delete" | "get"
	Rev  uint64
}

type registerOutput struct {
	Found bool
	Rev   uint64
}

// PerKeyPorcupineResult holds linearizability outcomes for a single key.
type PerKeyPorcupineResult struct {
	Key           uint64 `json:"key"`
	OpCount       int    `json:"op_count"`
	Linearizable  bool   `json:"linearizable"`
	TimedOut      bool   `json:"timed_out,omitempty"`
	VisualizeFile string `json:"visualize_file,omitempty"`
}

func makeRegisterModel(initialRev uint64) porcupine.Model {
	return porcupine.Model{
		Init: func() interface{} {
			return initialRev // 0 means not present / deleted
		},
		Step: func(state, input, output interface{}) (bool, interface{}) {
			st := state.(uint64)
			in := input.(registerInput)
			out := output.(registerOutput)
			switch in.Kind {
			case "upsert":
				return true, in.Rev
			case "delete":
				return true, uint64(0)
			case "get":
				if !out.Found {
					return st == 0, st
				}
				return out.Rev == st, st
			default:
				return false, st
			}
		},
		Equal: func(s1, s2 interface{}) bool {
			return s1.(uint64) == s2.(uint64)
		},
		DescribeOperation: func(input, output interface{}) string {
			in := input.(registerInput)
			out := output.(registerOutput)
			switch in.Kind {
			case "upsert":
				return fmt.Sprintf("upsert(rev=%d)", in.Rev)
			case "delete":
				return "delete()"
			case "get":
				if !out.Found {
					return "get() -> missing"
				}
				return fmt.Sprintf("get() -> rev=%d", out.Rev)
			default:
				return in.Kind
			}
		},
		DescribeState: func(state interface{}) string {
			st := state.(uint64)
			if st == 0 {
				return "deleted"
			}
			return fmt.Sprintf("rev=%d", st)
		},
	}
}

// RunPorcupinePerKey runs Porcupine per key with Hard Rule #3 indeterminate handling:
//   - Indeterminate writes get Return = maxReturn + 1000 (may take effect any time after Call).
//   - Definite failed writes are dropped.
//   - Non-ok reads and search ops are dropped.
// For any non-linearizable key, it writes <runDir>/porcupine_key_<k>.html.
func RunPorcupinePerKey(ops []history.Op, initialRevs map[uint64]uint64, runDir string, timeout time.Duration) ([]PerKeyPorcupineResult, error) {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}

	var maxRet int64
	for _, op := range ops {
		if op.Return > maxRet {
			maxRet = op.Return
		}
	}
	endOfHistory := maxRet + 1000

	byKey := make(map[uint64][]porcupine.Operation)
	for _, op := range ops {
		if op.Key == 0 || op.Kind == "search" {
			continue
		}
		switch op.Kind {
		case "upsert", "delete":
			if op.ErrClass == "definite" {
				continue
			}
			ret := op.Return
			if op.ErrClass != "ok" {
				// Indeterminate write: extend return time to end of history.
				ret = endOfHistory
			}
			call := op.Call
			if ret < call {
				ret = call + 1
			}
			byKey[op.Key] = append(byKey[op.Key], porcupine.Operation{
				ClientId: op.Client,
				Input:    registerInput{Kind: op.Kind, Rev: op.Rev},
				Call:     call,
				Output:   registerOutput{},
				Return:   ret,
			})
		case "get":
			if op.ErrClass != "ok" {
				continue
			}
			out := decodeGetOutput(op.Output)
			call := op.Call
			ret := op.Return
			if ret < call {
				ret = call + 1
			}
			byKey[op.Key] = append(byKey[op.Key], porcupine.Operation{
				ClientId: op.Client,
				Input:    registerInput{Kind: "get"},
				Call:     call,
				Output:   out,
				Return:   ret,
			})
		}
	}

	keys := make([]uint64, 0, len(byKey))
	for k := range byKey {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })

	var results []PerKeyPorcupineResult
	for _, k := range keys {
		keyOps := byKey[k]
		if !hasReadAndWrite(keyOps) {
			continue
		}
		initRev := initialRevs[k]
		model := makeRegisterModel(initRev)
		res, info := porcupine.CheckOperationsVerbose(model, keyOps, timeout)
		item := PerKeyPorcupineResult{
			Key:          k,
			OpCount:      len(keyOps),
			Linearizable: res == porcupine.Ok,
			TimedOut:     res == porcupine.Unknown,
		}
		if res == porcupine.Illegal && runDir != "" {
			visName := fmt.Sprintf("porcupine_key_%d.html", k)
			visPath := filepath.Join(runDir, visName)
			if err := porcupine.VisualizePath(model, info, visPath); err != nil {
				return results, fmt.Errorf("visualize key %d: %w", k, err)
			}
			item.VisualizeFile = visName
		}
		results = append(results, item)
	}
	return results, nil
}

func hasReadAndWrite(ops []porcupine.Operation) bool {
	hasGet := false
	hasWrite := false
	for _, op := range ops {
		in := op.Input.(registerInput)
		if in.Kind == "get" {
			hasGet = true
		} else {
			hasWrite = true
		}
		if hasGet && hasWrite {
			return true
		}
	}
	return false
}

func decodeGetOutput(raw any) registerOutput {
	if raw == nil {
		return registerOutput{}
	}
	switch v := raw.(type) {
	case history.GetOutput:
		return registerOutput{Found: v.Found, Rev: v.Rev}
	case *history.GetOutput:
		if v == nil {
			return registerOutput{}
		}
		return registerOutput{Found: v.Found, Rev: v.Rev}
	default:
		b, err := json.Marshal(raw)
		if err != nil {
			return registerOutput{}
		}
		var out history.GetOutput
		if err := json.Unmarshal(b, &out); err != nil {
			return registerOutput{}
		}
		return registerOutput{Found: out.Found, Rev: out.Rev}
	}
}

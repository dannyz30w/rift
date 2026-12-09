package checker

import (
	"context"
	"math/rand"
	"time"

	"rift/internal/adapter/toyrep"
	"rift/internal/config"
	"rift/internal/history"
)

// ToyRepFaultDriver connects workload.FaultDriver to an in-process ToyRep store.
type ToyRepFaultDriver struct {
	Store *toyrep.Store
	Clock *history.MonotonicClock
}

func (d *ToyRepFaultDriver) ExecuteFault(_ context.Context, spec config.FaultSpec, _ *rand.Rand) (history.FaultEvent, error) {
	nodes := d.Store.Nodes()
	target := nodes[0].Name
	if spec.NodeIndex >= 0 && spec.NodeIndex < len(nodes) {
		target = nodes[spec.NodeIndex].Name
	}
	start := time.Now().UnixNano()
	if d.Clock != nil {
		start = d.Clock.Now()
	}

	switch spec.Kind {
	case "kill_restart", "kill_leader":
		d.Store.KillNode(target)
		if spec.DurationSec > 0 {
			time.Sleep(time.Duration(spec.DurationSec) * time.Second)
		} else {
			time.Sleep(150 * time.Millisecond)
		}
		d.Store.StartNode(target)
	case "pause":
		d.Store.PauseNode(target, true)
		if spec.DurationSec > 0 {
			time.Sleep(time.Duration(spec.DurationSec) * time.Second)
		} else {
			time.Sleep(150 * time.Millisecond)
		}
		d.Store.PauseNode(target, false)
	case "partition":
		d.Store.IsolateNode(target)
	}

	end := time.Now().UnixNano()
	if d.Clock != nil {
		end = d.Clock.Now()
	}
	return history.FaultEvent{
		Kind:      spec.Kind,
		Target:    target,
		StartNano: start,
		EndNano:   end,
	}, nil
}

func (d *ToyRepFaultDriver) HealAll(_ context.Context) error {
	d.Store.HealAllFaults()
	return nil
}

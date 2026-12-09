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

func (d *ToyRepFaultDriver) SetClock(c *history.MonotonicClock) {
	d.Clock = c
}

func (d *ToyRepFaultDriver) ExecuteFault(_ context.Context, spec config.FaultSpec, _ *rand.Rand) (history.FaultEvent, error) {
	nodes := d.Store.Nodes()
	target := nodes[0].Name
	if spec.NodeIndex >= 0 && spec.NodeIndex < len(nodes) {
		target = nodes[spec.NodeIndex].Name
	}
	now := func() int64 {
		if d.Clock != nil {
			return d.Clock.Now()
		}
		return time.Now().UnixNano()
	}
	start := now()
	var effStart, effEnd int64
	holdDur := time.Duration(spec.DurationSec) * time.Second
	if holdDur <= 0 {
		holdDur = 150 * time.Millisecond
	}

	switch spec.Kind {
	case "kill_restart", "kill_leader":
		d.Store.KillNode(target)
		effStart = now()
		time.Sleep(holdDur)
		effEnd = now()
		d.Store.StartNode(target)
	case "kill_all_restart":
		for _, n := range nodes {
			d.Store.KillNode(n.Name)
		}
		effStart = now()
		time.Sleep(holdDur)
		effEnd = now()
		for _, n := range nodes {
			d.Store.StartNode(n.Name)
		}
	case "pause":
		d.Store.PauseNode(target, true)
		effStart = now()
		time.Sleep(holdDur)
		effEnd = now()
		d.Store.PauseNode(target, false)
	case "partition", "asymmetric_partition", "bridge_partition":
		d.Store.IsolateNode(target)
		effStart = now()
		time.Sleep(holdDur)
		effEnd = now()
		d.Store.ClearPartitions()
	}

	return history.FaultEvent{
		Kind:               spec.Kind,
		Target:             target,
		StartNano:          start,
		EndNano:            now(),
		EffectiveStartNano: effStart,
		EffectiveEndNano:   effEnd,
	}, nil
}

func (d *ToyRepFaultDriver) HealAll(_ context.Context) error {
	d.Store.HealAllFaults()
	return nil
}

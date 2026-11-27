package sim_test

import (
	"testing"
	"time"

	"github.com/harisaisundhar/seedkv/sim"
	"github.com/harisaisundhar/seedkv/sim/simtest"
)

func toyRun(seed uint64, bug bool) sim.Result {
	g := simtest.NewCounterGhost()
	return sim.Run(seed, simtest.Counters(g, bug), nil, []sim.Checker{g}, func(o *sim.Options) {
		o.Clients = 0
		o.MaxTime, o.LiveWithin = 5*time.Second, time.Second
	})
}

func TestDeterministic(t *testing.T) {
	simtest.AssertDeterministic(t, 200, func(seed uint64) sim.Result { return toyRun(seed, false) })
}

func TestMinimizeFindsTheLostSync(t *testing.T) {
	for seed := uint64(1); seed < 200; seed++ {
		r := toyRun(seed, true)
		if r.Failure == nil {
			continue
		}
		g := func() []sim.Checker { return []sim.Checker{simtest.NewCounterGhost()} }
		var ghost *simtest.CounterGhost
		nodes := func(id sim.NodeID) sim.Process { return simtest.Counters(ghost, true)(id) }
		checks := func() []sim.Checker {
			ghost = g()[0].(*simtest.CounterGhost)
			return []sim.Checker{ghost}
		}
		min := sim.Minimize(r, nodes, nil, checks)
		if min.Failure == nil || min.Failure.Checker != "DUR" {
			t.Fatalf("seed %d: minimized run lost the failure", seed)
		}
		if len(min.Schedule.Tokens) > 3 {
			t.Fatalf("seed %d: %d tokens left of %d", seed, len(min.Schedule.Tokens), len(r.Schedule.Tokens))
		}
		again := sim.Replay(min.Schedule, nodes, nil, checks())
		if again.TraceHash != min.TraceHash {
			t.Fatal("minimized schedule does not replay")
		}
		return
	}
	t.Fatal("the planted bug was never found")
}

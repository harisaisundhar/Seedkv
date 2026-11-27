package simnode

import (
	"testing"

	"github.com/harisaisundhar/seedkv/sim"
	"github.com/harisaisundhar/seedkv/sim/simtest"
)

func TestSeedsPass(t *testing.T) {
	seeds := 60
	if testing.Short() {
		seeds = 10
	}
	for _, nodes := range []int{3, 5} {
		for s := uint64(1); s <= uint64(seeds); s++ {
			r, _ := Run(s, nodes, nil)
			if r.Failure != nil {
				t.Fatalf("nodes=%d seed=%d: %s at %dms: %s\n%s", nodes, s, r.Failure.Checker, r.Failure.At/1e6, r.Failure.Msg, sim.Timeline(r.Result))
			}
			if r.ClientOps == 0 {
				t.Fatalf("nodes=%d seed=%d: no client operation completed", nodes, s)
			}
		}
	}
}

func TestSameSeedSameTrace(t *testing.T) {
	simtest.AssertDeterministic(t, 20, func(seed uint64) sim.Result {
		r, _ := Run(seed, 3, nil)
		return r.Result
	})
}

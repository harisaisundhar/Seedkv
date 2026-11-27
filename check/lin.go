package check

import (
	"fmt"
	"io"
	"math"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/harisaisundhar/seedkv/sim"
)

// kvState is one key: absent, or holding val.
type kvState struct {
	exists bool
	val    string
}

// KVModel is the Porcupine model for get/put/delete/cas, partitioned per key.
// It is nondeterministic so an Unknown write may or may not have happened.
// The shape follows etcd's tests/robustness/model.
var KVModel = (&porcupine.NondeterministicModel{
	Partition: func(h []porcupine.Operation) [][]porcupine.Operation {
		by := map[string][]porcupine.Operation{}
		var keys []string
		for _, op := range h {
			k := op.Input.(Input).Key
			if _, ok := by[k]; !ok {
				keys = append(keys, k)
			}
			by[k] = append(by[k], op)
		}
		out := make([][]porcupine.Operation, 0, len(keys))
		for _, k := range keys {
			out = append(out, by[k])
		}
		return out
	},
	Init: func() []any { return []any{kvState{}} },
	Step: func(st, in, out any) []any {
		s, i, o := st.(kvState), in.(Input), out.(Output)
		switch i.Kind {
		case OpGet:
			if o.Found == s.exists && (!o.Found || o.Value == s.val) {
				return []any{s}
			}
			return nil
		case OpPut:
			return []any{kvState{exists: true, val: i.Value}}
		case OpDelete:
			if o.Unknown || o.Found == s.exists {
				return []any{kvState{}}
			}
			return nil
		default:
			match := i.ExpectAbsent && !s.exists || !i.ExpectAbsent && s.exists && s.val == i.Expect
			next := kvState{exists: true, val: i.Value}
			switch {
			case o.Unknown && match:
				return []any{next, s}
			case o.Unknown:
				return []any{s}
			case o.OK && match:
				return []any{next}
			case !o.OK && !match:
				return []any{s}
			}
			return nil
		}
	},
	DescribeOperation: func(in, out any) string {
		return in.(Input).String() + " -> " + out.(Output).String()
	},
	DescribeState: func(st any) string {
		s := st.(kvState)
		if !s.exists {
			return "absent"
		}
		return s.val
	},
}).ToModel()

// Lin checks linearizability at the end of a run, and LIVE: no operation may
// still be pending after the liveness phase.
type Lin struct {
	History *History
	Timeout time.Duration
	// Unchecked is set when Porcupine timed out. A timeout is never a pass.
	Unchecked bool
	info      porcupine.LinearizationInfo
	failed    bool
}

// NewLin checks h with a 30 s Porcupine budget.
func NewLin(h *History) *Lin { return &Lin{History: h, Timeout: 30 * time.Second} }

func (l *Lin) AfterEvent(*sim.World) error { return nil }

func (l *Lin) AtEnd(w *sim.World) error {
	if p := l.History.Pending(); len(p) > 0 && w.Liveness() {
		return sim.Fail("LIVE", fmt.Sprintf("client %d: %s issued at %dms still pending after the liveness phase%s",
			p[0].Client, p[0].In, p[0].Call/1e6, describe(w)))
	}
	ops := make([]porcupine.Operation, 0, len(l.History.Ops))
	for _, op := range l.History.Ops {
		ret, out := op.Return, op.Out
		if !op.done {
			if op.In.Kind == OpGet {
				continue // an unanswered read constrains nothing
			}
			ret, out = math.MaxInt64, Output{Unknown: true}
		}
		ops = append(ops, porcupine.Operation{ClientId: op.Client, Input: op.In, Call: op.Call, Output: out, Return: ret})
	}
	res, info := porcupine.CheckOperationsVerbose(KVModel, ops, l.Timeout)
	switch res {
	case porcupine.Ok:
		return nil
	case porcupine.Unknown:
		l.Unchecked = true
		return nil
	}
	l.info, l.failed = info, true
	return sim.Fail("LIN", fmt.Sprintf("history of %d operations is not linearizable", len(ops)))
}

// Visualize writes Porcupine's HTML view of a failed check.
func (l *Lin) Visualize(out io.Writer) error {
	if !l.failed {
		return fmt.Errorf("check: no linearizability failure to show")
	}
	return porcupine.Visualize(KVModel, l.info, out)
}

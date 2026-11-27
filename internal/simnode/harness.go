package simnode

import (
	"github.com/harisaisundhar/seedkv/check"
	"github.com/harisaisundhar/seedkv/sim"
)

// Harness binds node and client factories to one set of checkers. Reset
// starts a fresh set, so the minimizer can replay many times.
type Harness struct {
	voters int
	ghost  *check.Ghost
	lin    *check.Lin
}

// NewHarness is for a cluster that boots with voters nodes.
func NewHarness(voters int) *Harness {
	h := &Harness{voters: voters}
	h.Reset()
	return h
}

// Reset returns fresh checkers: the ghost (ES, LM, LC, SMS, CM, DUR, EO)
// and the history checker (LIN, LIVE).
func (h *Harness) Reset() []sim.Checker {
	h.ghost = check.NewGhost()
	h.lin = check.NewLin(h.ghost.History)
	return []sim.Checker{h.ghost, h.lin}
}

func (h *Harness) Nodes(id sim.NodeID) sim.Process   { return &Node{h: h} }
func (h *Harness) Clients(id sim.NodeID) sim.Process { return &Client{h: h} }

// Lin is the current history checker (for the Porcupine visualization).
func (h *Harness) Lin() *check.Lin { return h.lin }

// Report is one seedkv simulation run.
type Report struct {
	sim.Result
	ClientOps    int
	LinUnchecked bool
}

func (h *Harness) report(r sim.Result) Report {
	return Report{Result: r, ClientOps: h.ghost.History.Completed(), LinUnchecked: h.lin.Unchecked}
}

// Run simulates one seed. tweak adjusts the options after the swarm draw.
func Run(seed uint64, nodes int, tweak func(*sim.Options)) (Report, *Harness) {
	h := NewHarness(nodes)
	r := sim.Run(seed, h.Nodes, h.Clients, h.Reset(), func(o *sim.Options) {
		o.Nodes = nodes
		if tweak != nil {
			tweak(o)
		}
	})
	return h.report(r), h
}

// Replay runs a schedule (a failure artifact or a minimized one).
func Replay(s sim.Schedule) (Report, *Harness) {
	h := NewHarness(s.Options.Nodes)
	r := sim.Replay(s, h.Nodes, h.Clients, h.Reset())
	return h.report(r), h
}

// Minimize shrinks a failing run.
func Minimize(r Report) (Report, *Harness) {
	h := NewHarness(r.Schedule.Options.Nodes)
	m := sim.Minimize(r.Result, h.Nodes, h.Clients, h.Reset)
	return Replay(m.Schedule)
}

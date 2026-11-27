// Package simtest has helpers for testing code on the simulator: a
// determinism assertion, and a toy counter process with a plantable bug.
package simtest

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/harisaisundhar/seedkv/sim"
	"github.com/harisaisundhar/seedkv/vfs"
)

// AssertDeterministic runs each seed twice and fails if the trace hashes
// differ, or if two different seeds produce the same hash.
func AssertDeterministic(t testing.TB, seeds int, run func(seed uint64) sim.Result) {
	t.Helper()
	seen := map[[32]byte]uint64{}
	for s := uint64(1); s <= uint64(seeds); s++ {
		a, b := run(s), run(s)
		if a.TraceHash != b.TraceHash {
			t.Fatalf("seed %d is not deterministic", s)
		}
		if prev, ok := seen[a.TraceHash]; ok {
			t.Fatalf("seeds %d and %d produced the same trace", prev, s)
		}
		seen[a.TraceHash] = s
	}
}

// CounterGhost is the toy's checker: a counter value acknowledged before a
// crash must still be there after the restart.
type CounterGhost struct {
	acked map[sim.NodeID]uint64
	err   error
}

func NewCounterGhost() *CounterGhost { return &CounterGhost{acked: map[sim.NodeID]uint64{}} }

func (g *CounterGhost) AfterEvent(*sim.World) error { return g.err }
func (g *CounterGhost) AtEnd(*sim.World) error      { return g.err }

// Counters returns a factory for counter processes. With skipSync set, a
// counter acknowledges its value without making it durable.
func Counters(g *CounterGhost, skipSync bool) sim.Factory {
	return func(id sim.NodeID) sim.Process { return &counter{g: g, skip: skipSync} }
}

type counter struct {
	g    *CounterGhost
	env  sim.Env
	fs   vfs.FS
	n    uint64
	skip bool
}

type ping uint64

func (p ping) String() string { return fmt.Sprintf("ping{%d}", uint64(p)) }

func (c *counter) Start(env sim.Env) error {
	c.env, c.fs = env, env.FS()
	b, err := vfs.ReadFile(c.fs, "counter")
	if err == nil && len(b) == 8 {
		c.n = binary.LittleEndian.Uint64(b)
	}
	if c.n < c.g.acked[env.ID()] && c.g.err == nil {
		c.g.err = sim.Fail("DUR", fmt.Sprintf("n%d restarted at %d, acked %d", env.ID(), c.n, c.g.acked[env.ID()]))
	}
	return nil
}

func (c *counter) Tick() {
	c.n++
	f, err := c.fs.Create("counter")
	if err != nil {
		c.env.Fail(err)
		return
	}
	f.Write(binary.LittleEndian.AppendUint64(nil, c.n))
	if !c.skip {
		if err := f.Sync(); err != nil {
			c.env.Fail(err)
			return
		}
	}
	f.Close()
	c.g.acked[c.env.ID()] = c.n
	c.env.Send(c.env.ID()%3+1, ping(c.n))
}

func (c *counter) Deliver(sim.NodeID, sim.Message) {}

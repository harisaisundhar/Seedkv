// Package check holds the invariant checkers that run inside the simulator.
//
// Processes report ghost events (a leader elected, entries appended, an
// entry applied, a write acknowledged) to a shared Ghost. The World is
// single-threaded, so the Ghost needs no locking. Codes:
//
//	ES   at most one leader per term
//	LM   two logs with an entry at the same (index, term) hold the same entry
//	LC   a committed entry is in every later leader's log
//	SMS  no two nodes apply different entries at one index
//	CM   commit and applied never go backwards within a process lifetime
//	DUR  every acknowledged write is applied on a majority at the end
//	EO   each (client, seq) changes state at most once
//	LIN  the client history is linearizable (lin.go)
//	LIVE every client operation finishes in the liveness phase (lin.go)
package check

import (
	"fmt"
	"hash/fnv"
	"sort"
	"strings"

	"github.com/harisaisundhar/seedkv/sim"
)

// Hash identifies an entry by its type and bytes.
func Hash(typ byte, data []byte) uint64 {
	h := fnv.New64a()
	h.Write([]byte{typ})
	h.Write(data)
	return h.Sum64()
}

// Log is a leader's log, for the leader-completeness check.
type Log interface {
	FirstIndex() uint64
	LastIndex() uint64
	EntryHash(i uint64) (uint64, bool)
}

type life struct {
	commit, applied uint64
}

// Ghost accumulates the cluster's history as processes report it.
type Ghost struct {
	err      error
	leaders  map[uint64]sim.NodeID
	at       map[[2]uint64]uint64 // (index, term) -> hash
	applied  map[uint64]uint64    // index -> hash
	maxIndex uint64
	once     map[[2]uint64]uint64 // (client, seq) -> index that executed it
	lives    map[sim.NodeID]*life
	acked    map[uint64]uint64 // index -> hash
	// History is the client history that Lin checks.
	History *History
}

func NewGhost() *Ghost {
	return &Ghost{
		leaders: map[uint64]sim.NodeID{}, at: map[[2]uint64]uint64{}, applied: map[uint64]uint64{},
		once: map[[2]uint64]uint64{}, lives: map[sim.NodeID]*life{}, acked: map[uint64]uint64{},
		History: &History{},
	}
}

func (g *Ghost) fail(code, format string, args ...any) {
	if g.err == nil {
		g.err = sim.Fail(code, fmt.Sprintf(format, args...))
	}
}

// Err is the first violation reported so far.
func (g *Ghost) Err() error { return g.err }

// Restarted starts a new lifetime for node at its durable applied index.
func (g *Ghost) Restarted(node sim.NodeID, applied uint64) {
	g.lives[node] = &life{commit: applied, applied: applied}
}

// BecameLeader is ES and LC.
func (g *Ghost) BecameLeader(node sim.NodeID, term uint64, log Log) {
	if prev, ok := g.leaders[term]; ok && prev != node {
		g.fail("ES", "n%d and n%d both led term %d", prev, node, term)
		return
	}
	g.leaders[term] = node
	first := log.FirstIndex()
	for i := first; i <= g.maxIndex; i++ {
		want, ok := g.applied[i]
		if !ok {
			continue
		}
		got, has := log.EntryHash(i)
		if !has || got != want {
			g.fail("LC", "n%d leads term %d without committed entry %d", node, term, i)
			return
		}
	}
}

// Appended is LM: entries a node wrote to its log.
func (g *Ghost) Appended(node sim.NodeID, index, term, hash uint64) {
	k := [2]uint64{index, term}
	if prev, ok := g.at[k]; ok && prev != hash {
		g.fail("LM", "n%d holds a different entry at index %d term %d", node, index, term)
		return
	}
	g.at[k] = hash
}

// Commit is CM for the commit index.
func (g *Ghost) Commit(node sim.NodeID, commit uint64) {
	l := g.lives[node]
	if l == nil {
		return
	}
	if commit < l.commit {
		g.fail("CM", "n%d commit went from %d to %d", node, l.commit, commit)
		return
	}
	l.commit = commit
}

// Installed is CM for a snapshot install: it may only move applied forward.
func (g *Ghost) Installed(node sim.NodeID, index uint64) {
	l := g.lives[node]
	if l == nil {
		return
	}
	if index < l.applied {
		g.fail("CM", "n%d installed a snapshot at %d after applying %d", node, index, l.applied)
		return
	}
	l.applied = index
}

// Applied is SMS, CM and EO. client and seq are zero for entries without a session.
func (g *Ghost) Applied(node sim.NodeID, index, hash, client, seq uint64, executed bool) {
	if l := g.lives[node]; l != nil {
		if index <= l.applied {
			g.fail("CM", "n%d applied %d again after %d", node, index, l.applied)
			return
		}
		l.applied = index
	}
	if prev, ok := g.applied[index]; ok && prev != hash {
		g.fail("SMS", "n%d applied a different entry at index %d", node, index)
		return
	}
	g.applied[index] = hash
	if index > g.maxIndex {
		g.maxIndex = index
	}
	if client != 0 && executed {
		k := [2]uint64{client, seq}
		if prev, ok := g.once[k]; ok && prev != index {
			g.fail("EO", "client %d seq %d executed at index %d and again at %d", client, seq, prev, index)
			return
		}
		g.once[k] = index
	}
}

// Acked records a write the system acknowledged at index.
func (g *Ghost) Acked(index, hash uint64) { g.acked[index] = hash }

// AppliedBy reports the applied index of each live node, for DUR.
type AppliedBy interface{ AppliedIndex() uint64 }

// VotersOf is optional: the node's current voter set, for DUR's quorum.
type VotersOf interface{ Voters() []uint64 }

// Describer is optional: a one-line node state for DUR failure messages.
type Describer interface{ Describe() string }

func describe(w *sim.World) string {
	var b strings.Builder
	for _, id := range w.Nodes() {
		switch p := w.Process(id).(type) {
		case nil:
			fmt.Fprintf(&b, "\n  n%d down", id)
		case Describer:
			fmt.Fprintf(&b, "\n  n%d %s", id, p.Describe())
		}
	}
	return b.String()
}

func (g *Ghost) AfterEvent(*sim.World) error { return g.err }

// AtEnd is DUR: every acknowledged index holds its entry and a majority of
// the voters applied it.
func (g *Ghost) AtEnd(w *sim.World) error {
	if g.err != nil {
		return g.err
	}
	var applied []uint64
	need := w.Options().Nodes/2 + 1
	var newest uint64
	for _, id := range w.Nodes() {
		p, ok := w.Process(id).(AppliedBy)
		if !ok {
			continue
		}
		a := p.AppliedIndex()
		applied = append(applied, a)
		// Removed voters stop receiving entries, so the quorum comes from
		// the configuration of the most advanced node.
		if v, ok := p.(VotersOf); ok && a >= newest {
			newest = a
			need = min(w.Options().Nodes, len(v.Voters()))/2 + 1
		}
	}
	idx := make([]uint64, 0, len(g.acked))
	for i := range g.acked {
		idx = append(idx, i)
	}
	sort.Slice(idx, func(a, b int) bool { return idx[a] < idx[b] })
	for _, i := range idx {
		if got, ok := g.applied[i]; !ok || got != g.acked[i] {
			return sim.Fail("DUR", fmt.Sprintf("acknowledged write at index %d was lost", i))
		}
		n := 0
		for _, a := range applied {
			if a >= i {
				n++
			}
		}
		if n < need {
			return sim.Fail("DUR", fmt.Sprintf("acknowledged index %d is applied on %d nodes, need %d%s", i, n, need, describe(w)))
		}
	}
	return nil
}

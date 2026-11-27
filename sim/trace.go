package sim

import (
	"crypto/sha256"
	"fmt"
	"hash"
	"strings"
)

const ringSize = 2000

// TraceEvent is one structured trace record, for the trace viewer.
type TraceEvent struct {
	T    int64  `json:"t"`
	Sent int64  `json:"sent,omitempty"` // deliver and lost: when the message was sent
	Kind string `json:"kind"`           // start, restart, crash, failstop, fault, deliver, drop, lost, log, liveness
	Node NodeID `json:"node,omitempty"`
	From NodeID `json:"from,omitempty"`
	To   NodeID `json:"to,omitempty"`
	Msg  string `json:"msg,omitempty"`
	Note string `json:"note,omitempty"`
}

func (e TraceEvent) String() string {
	var b strings.Builder
	b.WriteString(fmtTime(e.T))
	switch {
	case e.To != 0:
		fmt.Fprintf(&b, " n%d->n%d %s", e.From, e.To, e.Kind)
	case e.Node != 0:
		fmt.Fprintf(&b, " n%d %s", e.Node, e.Kind)
	default:
		b.WriteString(" " + e.Kind)
	}
	if e.Msg != "" {
		b.WriteString(" " + e.Msg)
	}
	if e.Note != "" {
		b.WriteString(" (" + e.Note + ")")
	}
	return b.String()
}

// tracer hashes every line as it goes and keeps a ring of the last lines,
// or everything when full is set.
type tracer struct {
	h      hash.Hash
	full   bool
	ring   []string
	pos    int
	all    []string
	events []TraceEvent
}

func newTracer(full bool) *tracer {
	return &tracer{h: sha256.New(), full: full, ring: make([]string, 0, ringSize)}
}

func (t *tracer) line(at int64, format string, args ...any) {
	t.add(fmtTime(at) + " " + fmt.Sprintf(format, args...))
}

func (t *tracer) event(at int64, e TraceEvent) {
	e.T = at
	t.add(e.String())
	if t.full {
		t.events = append(t.events, e)
	}
}

func (t *tracer) add(s string) {
	t.h.Write([]byte(s))
	t.h.Write([]byte{'\n'})
	if t.full {
		t.all = append(t.all, s)
		return
	}
	if len(t.ring) < ringSize {
		t.ring = append(t.ring, s)
		return
	}
	t.ring[t.pos] = s
	t.pos = (t.pos + 1) % ringSize
}

func (t *tracer) sum() [32]byte {
	var out [32]byte
	copy(out[:], t.h.Sum(nil))
	return out
}

func (t *tracer) tail() []string {
	if t.full {
		return t.all
	}
	return append(append([]string(nil), t.ring[t.pos:]...), t.ring[:t.pos]...)
}

// Timeline is a human summary of a result: the schedule's tokens, then the
// trace from the last 200 ms before the failure.
func Timeline(r Result) string {
	var b strings.Builder
	fmt.Fprintf(&b, "seed %#x  nodes=%d clients=%d  swarm=%s\n", r.Seed, r.Schedule.Options.Nodes, r.Schedule.Options.Clients, r.Schedule.Options.Swarm)
	fmt.Fprintf(&b, "flags %+v  atlas=%v\n\ntokens (%d):\n", r.Schedule.Options.Flags, r.Schedule.Options.Atlas, len(r.Schedule.Tokens))
	for _, t := range r.Schedule.Tokens {
		b.WriteString("  " + t.String() + "\n")
	}
	if r.Failure == nil {
		b.WriteString("\nno failure\n")
		return b.String()
	}
	fmt.Fprintf(&b, "\nFAIL %s at %s during %q: %s\n\nlast 200ms:\n", r.Failure.Checker, fmtTime(r.Failure.At), r.Failure.Event, r.Failure.Msg)
	from := fmtTime(r.Failure.At - 200_000_000)
	for _, l := range r.Tail {
		if l >= from {
			b.WriteString("  " + l + "\n")
		}
	}
	return b.String()
}

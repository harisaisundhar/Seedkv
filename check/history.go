package check

import "fmt"

// OpKind is a client operation in the history.
type OpKind uint8

const (
	OpGet OpKind = iota + 1
	OpPut
	OpDelete
	OpCAS
)

// Input is what the client asked.
type Input struct {
	Kind         OpKind
	Key, Value   string
	Expect       string
	ExpectAbsent bool
}

// Output is the definite answer, or Unknown if there never was one.
type Output struct {
	Unknown bool
	OK      bool // CAS swapped
	Found   bool // Get found the key; Delete removed one
	Value   string
}

// Op is one client operation. Call and Return are virtual nanoseconds.
type Op struct {
	Client       int
	Call, Return int64
	In           Input
	Out          Output
	done         bool
	abandoned    bool
}

// History records every client operation, in call order.
type History struct {
	Ops []*Op
}

// Begin records a new operation and returns its handle.
func (h *History) Begin(client int, at int64, in Input) *Op {
	op := &Op{Client: client, Call: at, In: in}
	h.Ops = append(h.Ops, op)
	return op
}

// End records a definite answer.
func (h *History) End(op *Op, at int64, out Output) {
	op.Return, op.Out, op.done = at, out, true
}

// Abandon gives up on op: its outcome stays unknown, and LIVE ignores it.
func (h *History) Abandon(op *Op) { op.abandoned = true }

// Pending returns the operations still waiting for an answer.
func (h *History) Pending() []*Op {
	var out []*Op
	for _, op := range h.Ops {
		if !op.done && !op.abandoned {
			out = append(out, op)
		}
	}
	return out
}

// Completed is how many operations got a definite answer.
func (h *History) Completed() int {
	n := 0
	for _, op := range h.Ops {
		if op.done {
			n++
		}
	}
	return n
}

func (in Input) String() string {
	switch in.Kind {
	case OpGet:
		return fmt.Sprintf("get(%s)", in.Key)
	case OpPut:
		return fmt.Sprintf("put(%s,%s)", in.Key, in.Value)
	case OpDelete:
		return fmt.Sprintf("del(%s)", in.Key)
	default:
		if in.ExpectAbsent {
			return fmt.Sprintf("cas(%s,absent,%s)", in.Key, in.Value)
		}
		return fmt.Sprintf("cas(%s,%s,%s)", in.Key, in.Expect, in.Value)
	}
}

func (o Output) String() string {
	switch {
	case o.Unknown:
		return "?"
	case o.Found && o.Value != "":
		return o.Value
	case o.Found:
		return "found"
	case o.OK:
		return "ok"
	default:
		return "-"
	}
}

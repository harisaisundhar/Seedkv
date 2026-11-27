package sim

import (
	"container/heap"
	"fmt"
	"hash/fnv"
	"math/rand/v2"

	"github.com/harisaisundhar/seedkv/sim/disk"
	"github.com/harisaisundhar/seedkv/vfs"
)

type eventKind uint8

const (
	evTick eventKind = iota + 1
	evDeliver
	evFault
	evRestart
	evPhase
	evEnd
)

// A run past these limits is a runaway message loop, reported as STORM.
const (
	maxEvents = 5_000_000
	maxQueued = 500_000
)

// event is ordered by (at, seq); seq is the insertion counter, so ties break
// by insertion order and the loop is deterministic.
type event struct {
	at, seq uint64
	sent    int64
	kind    eventKind
	node    NodeID
	from    NodeID
	gen     uint64
	msg     Message
	tok     FaultToken
}

type eventHeap []*event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	return h[i].at < h[j].at || h[i].at == h[j].at && h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(*event)) }
func (h *eventHeap) Pop() any {
	old := *h
	e := old[len(old)-1]
	*h = old[:len(old)-1]
	return e
}

type slot struct {
	id       NodeID
	client   bool
	proc     Process
	env      *nodeEnv
	fs       *disk.FS
	up       bool
	failed   bool
	gen      uint64
	drift    int
	offset   int64
	jump     int64
	rand     *rand.Rand
	injected bool
	armed    int64 // > 0: crash for this long right after the next send
}

// World is one simulated run. Checkers read it between events.
type World struct {
	s        Schedule
	o        Options
	now      int64
	seq      uint64
	q        eventHeap
	nodes    []*slot // index id-1
	clients  []*slot
	nodeF    Factory
	clientF  Factory
	checks   []Checker
	cut      map[[2]NodeID]bool
	clog     map[[2]NodeID]int64
	lossPPM  int
	rNet     *rand.Rand
	rDisk    *rand.Rand
	rBug     *rand.Rand
	bug      map[string]bool
	liveness bool
	done     bool
	tr       *tracer
	stats    Stats
	failure  *Failure
	cover    map[uint64]struct{}
	current  string
}

func newWorld(s Schedule, nodeF, clientF Factory, checks []Checker) *World {
	o := s.Options
	w := &World{
		s: s, o: o, nodeF: nodeF, clientF: clientF, checks: checks,
		cut: map[[2]NodeID]bool{}, clog: map[[2]NodeID]int64{},
		lossPPM: o.Net.LossPPM,
		rNet:    stream(s.Seed, streamNet), rDisk: stream(s.Seed, streamDisk),
		rBug: stream(s.Seed, streamBuggify), bug: map[string]bool{},
		tr: newTracer(o.Trace), cover: map[uint64]struct{}{},
	}
	rClock := stream(s.Seed, streamClock)
	atlas := map[NodeID]bool{}
	for _, id := range o.Atlas {
		atlas[id] = true
	}
	for i := 0; i < o.Nodes+o.Learners; i++ {
		id := NodeID(i + 1)
		sl := &slot{id: id, fs: disk.New(), rand: stream(s.Seed, streamNode+id)}
		sl.fs.TornProb = float64(o.Disk.TornPPM) / 1e6
		if o.Clock.MaxDriftPPM > 0 {
			sl.drift = rClock.IntN(2*o.Clock.MaxDriftPPM+1) - o.Clock.MaxDriftPPM
		}
		if o.Clock.MaxOffset > 0 {
			sl.offset = rClock.Int64N(2*int64(o.Clock.MaxOffset)+1) - int64(o.Clock.MaxOffset)
		}
		w.nodes = append(w.nodes, sl)
	}
	for i := 0; i < o.Clients; i++ {
		id := ClientBase + NodeID(i+1)
		w.clients = append(w.clients, &slot{id: id, client: true, rand: stream(s.Seed, streamWorkload+id)})
	}
	return w
}

func (w *World) push(e *event) {
	w.seq++
	e.seq = w.seq
	heap.Push(&w.q, e)
}

func (w *World) run() {
	for _, sl := range w.nodes {
		w.start(sl)
	}
	if w.clientF != nil {
		for _, sl := range w.clients {
			w.start(sl)
		}
	}
	for _, t := range w.s.Tokens {
		w.push(&event{at: uint64(t.At), kind: evFault, tok: t})
	}
	w.push(&event{at: uint64(w.o.MaxTime), kind: evPhase})
	w.push(&event{at: uint64(w.o.MaxTime + w.o.LiveWithin), kind: evEnd})
	for !w.done && w.failure == nil && w.q.Len() > 0 {
		e := heap.Pop(&w.q).(*event)
		w.now = int64(e.at)
		w.dispatch(e)
		w.stats.Events++
		if w.stats.Events > maxEvents || w.q.Len() > maxQueued {
			w.fail(Fail("STORM", fmt.Sprintf("message storm: %d events processed, %d queued (a normal run has under 200k)", w.stats.Events, w.q.Len())))
			break
		}
		w.coverage()
		for _, c := range w.checks {
			if w.failure != nil {
				break
			}
			if err := c.AfterEvent(w); err != nil {
				w.fail(err)
			}
		}
	}
	if w.failure == nil {
		for _, c := range w.checks {
			if err := c.AtEnd(w); err != nil {
				w.fail(err)
				break
			}
		}
	}
}

func (w *World) fail(err error) {
	if w.failure != nil {
		return
	}
	msg := err.Error()
	if v, ok := err.(*Violation); ok {
		msg = v.Msg
	}
	w.failure = &Failure{At: w.now, Event: w.current, Checker: CodeOf(err), Msg: msg}
	w.tr.line(w.now, "FAIL %s: %s", w.failure.Checker, msg)
}

func (w *World) slotOf(id NodeID) *slot {
	if id >= 1 && id <= NodeID(len(w.nodes)) {
		return w.nodes[id-1]
	}
	if id > ClientBase && id <= ClientBase+NodeID(len(w.clients)) {
		return w.clients[id-ClientBase-1]
	}
	return nil
}

func (w *World) interval(sl *slot) int64 {
	if sl.client {
		return int64(w.o.ClientEvery)
	}
	return int64(w.o.TickEvery) * 1_000_000 / int64(1_000_000+sl.drift)
}

func (w *World) start(sl *slot) {
	f := w.nodeF
	if sl.client {
		f = w.clientF
	}
	sl.env = &nodeEnv{w: w, sl: sl}
	sl.proc = f(sl.id)
	w.current = fmt.Sprintf("start n%d", sl.id)
	w.tr.event(w.now, TraceEvent{Kind: "start", Node: sl.id})
	if err := sl.proc.Start(sl.env); err != nil {
		sl.proc = nil
		w.failStop(sl, err)
		return
	}
	sl.up = true
	w.push(&event{at: uint64(w.now + 1 + sl.rand.Int64N(w.interval(sl))), kind: evTick, node: sl.id, gen: sl.gen})
}

// failStop stops a node whose storage failed. That is only allowed when a
// disk fault was injected into it; otherwise recovery is broken.
func (w *World) failStop(sl *slot, err error) {
	w.tr.event(w.now, TraceEvent{Kind: "failstop", Node: sl.id, Note: err.Error()})
	if !sl.injected {
		w.fail(Fail("BOOT", fmt.Sprintf("n%d stopped without an injected disk fault: %v", sl.id, err)))
	}
	sl.failed, sl.up, sl.proc = true, false, nil
	sl.gen++
	w.stats.FailStops++
}

func (w *World) dispatch(e *event) {
	switch e.kind {
	case evTick:
		sl := w.slotOf(e.node)
		if sl == nil || !sl.up || e.gen != sl.gen {
			return
		}
		w.current = fmt.Sprintf("tick n%d", sl.id)
		w.tr.line(w.now, "n%d tick", sl.id)
		sl.proc.Tick()
		if sl.up && e.gen == sl.gen {
			w.push(&event{at: uint64(w.now + w.interval(sl)), kind: evTick, node: sl.id, gen: sl.gen})
		}
	case evDeliver:
		sl := w.slotOf(e.node)
		if sl == nil || !sl.up || e.gen != sl.gen {
			w.stats.Dropped++
			w.tr.event(w.now, TraceEvent{Kind: "lost", Sent: e.sent, From: e.from, To: e.node, Msg: e.msg.String()})
			return
		}
		w.stats.Delivered++
		w.current = fmt.Sprintf("n%d<-n%d %s", e.node, e.from, e.msg)
		w.tr.event(w.now, TraceEvent{Kind: "deliver", Sent: e.sent, From: e.from, To: e.node, Msg: e.msg.String()})
		sl.proc.Deliver(e.from, e.msg)
	case evFault:
		w.current = e.tok.String()
		w.apply(e.tok)
	case evRestart:
		sl := w.slotOf(e.node)
		if sl != nil && !sl.up && !sl.failed {
			w.tr.event(w.now, TraceEvent{Kind: "restart", Node: sl.id})
			w.start(sl)
		}
	case evPhase:
		w.current = "liveness"
		w.enterLiveness()
	case evEnd:
		w.done = true
	}
}

func (w *World) send(from, to NodeID, msg Message) {
	w.stats.Sent++
	if src := w.slotOf(from); src != nil && src.armed > 0 {
		// Crash before the sender's next step, so work it deferred past the
		// send (an fsync, a hard-state write) never happens.
		w.push(&event{at: uint64(w.now), kind: evFault, tok: FaultToken{At: w.now, Kind: TokCrash, Node: from, Arg: src.armed}})
		src.armed = 0
	}
	dst := w.slotOf(to)
	note := ""
	switch {
	case dst == nil:
		note = "no such node"
	case !dst.client && !w.slotOf(from).client && w.cut[[2]NodeID{from, to}]:
		note = "cut"
	case chance(w.rNet, w.lossPPM):
		note = "loss"
	}
	if note != "" {
		w.stats.Dropped++
		w.tr.event(w.now, TraceEvent{Kind: "drop", From: from, To: to, Msg: msg.String(), Note: note})
		return
	}
	w.enqueue(from, dst, msg)
	if chance(w.rNet, w.o.Net.DupPPM) {
		w.enqueue(from, dst, msg)
	}
}

func (w *World) enqueue(from NodeID, dst *slot, msg Message) {
	d := int64(w.o.Net.MinDelay)
	if w.o.Net.MeanDelay > 0 {
		d += int64(w.rNet.ExpFloat64() * float64(w.o.Net.MeanDelay))
	}
	if max := int64(w.o.Net.MaxDelay); max > 0 && d > max {
		d = max
	}
	at := w.now + d
	if c, ok := w.clog[[2]NodeID{from, dst.id}]; ok && c > at {
		at = c
	}
	w.push(&event{at: uint64(at), sent: w.now, kind: evDeliver, node: dst.id, from: from, gen: dst.gen, msg: msg})
}

func (w *World) crash(sl *slot) {
	if sl == nil || sl.client || !sl.up {
		return
	}
	w.stats.Crashes++
	w.tr.event(w.now, TraceEvent{Kind: "crash", Node: sl.id})
	sl.up, sl.proc, sl.armed = false, nil, 0
	sl.gen++
	sl.fs.Crash(w.rDisk.Uint64)
}

func (w *World) apply(t FaultToken) {
	w.stats.Faults++
	w.tr.event(w.now, TraceEvent{Kind: "fault", Node: t.Node, Msg: t.String()})
	n := NodeID(len(w.nodes))
	cut := func(a, b NodeID) {
		w.cut[[2]NodeID{a, b}] = true
		w.cut[[2]NodeID{b, a}] = true
	}
	switch t.Kind {
	case TokCrash:
		sl := w.slotOf(t.Node)
		if sl != nil && sl.up && t.Sub == 1 {
			sl.armed = t.Arg
		} else if sl != nil && sl.up {
			w.crash(sl)
			w.push(&event{at: uint64(w.now + t.Arg), kind: evRestart, node: t.Node})
		}
	case TokPartition:
		side := map[NodeID]bool{}
		for _, p := range t.Peers {
			side[p] = true
		}
		for a := NodeID(1); a <= n; a++ {
			for b := NodeID(1); b <= n; b++ {
				if side[a] && !side[b] {
					cut(a, b)
				}
			}
		}
	case TokOneWay:
		for _, p := range t.Peers {
			w.cut[[2]NodeID{t.Node, p}] = true
		}
	case TokIsolate:
		for b := NodeID(1); b <= n; b++ {
			if b != t.Node {
				cut(t.Node, b)
			}
		}
	case TokPartial:
		for _, p := range t.Peers {
			cut(t.Node, p)
		}
	case TokHeal:
		w.cut = map[[2]NodeID]bool{}
	case TokClog:
		if len(t.Peers) > 0 {
			w.clog[[2]NodeID{t.Node, t.Peers[0]}] = w.now + t.Arg
		}
	case TokSetLoss:
		w.lossPPM = int(t.Arg)
	case TokEIO:
		if sl := w.slotOf(t.Node); sl != nil && !sl.client {
			sl.injected = true
			sl.fs.ArmEIO(disk.Op(t.Sub%3), int(t.Arg))
		}
	case TokBitFlip:
		if sl := w.slotOf(t.Node); sl != nil && !sl.client {
			prefix := flipPrefixes[int(t.Sub)%len(flipPrefixes)]
			guard := 0
			if prefix == "wal/" {
				guard = w.o.Disk.TailGuard
			}
			if sl.fs.BitFlip(prefix, uint64(t.Arg), guard) {
				sl.injected = true
			}
		}
	case TokMisdirect:
		if sl := w.slotOf(t.Node); sl != nil && !sl.client {
			sl.injected = true
			sl.fs.ArmMisdirect(int(t.Arg))
		}
	case TokClockJump:
		if sl := w.slotOf(t.Node); sl != nil {
			sl.jump += t.Arg
		}
	}
}

// enterLiveness heals the network, disarms disk faults and restarts every
// node whose disk is not corrupt (TigerBeetle VOPR's liveness mode).
func (w *World) enterLiveness() {
	w.liveness = true
	w.cut = map[[2]NodeID]bool{}
	w.clog = map[[2]NodeID]int64{}
	w.lossPPM = 0
	w.tr.event(w.now, TraceEvent{Kind: "liveness"})
	for _, sl := range w.nodes {
		sl.fs.Disarm()
		sl.armed = 0
		if sl.up {
			continue
		}
		if sl.failed {
			if sl.fs.Corrupted() {
				continue
			}
			sl.fs.Crash(w.rDisk.Uint64) // a reboot clears the sticky fsync error
			sl.failed = false
		}
		w.start(sl)
	}
}

func (w *World) coverage() {
	h := fnv.New64a()
	any := false
	var b [16]byte
	for _, sl := range w.nodes {
		a, ok := sl.proc.(Abstract)
		if !sl.up || !ok {
			continue
		}
		any = true
		v := a.Abstract()
		for i := 0; i < 8; i++ {
			b[i] = byte(sl.id >> (8 * i))
			b[8+i] = byte(v >> (8 * i))
		}
		h.Write(b[:])
	}
	if any {
		w.cover[h.Sum64()] = struct{}{}
	}
}

func (w *World) result() Result {
	w.stats.DistinctStates = len(w.cover)
	w.stats.VirtualNs = w.now
	r := Result{
		Seed: w.s.Seed, Schedule: w.s, Failure: w.failure,
		TraceHash: w.tr.sum(), Stats: w.stats, Tail: w.tr.tail(),
	}
	if w.o.Trace {
		r.Events = w.tr.events
	}
	return r
}

// Now is the virtual time in nanoseconds.
func (w *World) Now() int64 { return w.now }

// Liveness reports whether the fault phase is over.
func (w *World) Liveness() bool { return w.liveness }

// Options returns the resolved run options.
func (w *World) Options() Options { return w.o }

// Nodes returns every node id, voters and learners, in order.
func (w *World) Nodes() []NodeID {
	out := make([]NodeID, len(w.nodes))
	for i := range w.nodes {
		out[i] = NodeID(i + 1)
	}
	return out
}

// Clients returns every client id, in order.
func (w *World) Clients() []NodeID {
	out := make([]NodeID, len(w.clients))
	for i := range w.clients {
		out[i] = ClientBase + NodeID(i+1)
	}
	return out
}

// Process is the live process object for id, or nil while it is down.
func (w *World) Process(id NodeID) Process {
	if sl := w.slotOf(id); sl != nil && sl.up {
		return sl.proc
	}
	return nil
}

// FailStopped reports whether id stopped on a storage fault.
func (w *World) FailStopped(id NodeID) bool {
	sl := w.slotOf(id)
	return sl != nil && sl.failed
}

type nodeEnv struct {
	w  *World
	sl *slot
}

func (e *nodeEnv) ID() NodeID { return e.sl.id }

func (e *nodeEnv) Now() int64 {
	return e.w.now*int64(1_000_000+e.sl.drift)/1_000_000 + e.sl.offset + e.sl.jump
}

func (e *nodeEnv) FS() vfs.FS {
	if e.sl.fs == nil {
		return nil
	}
	return e.sl.fs
}

func (e *nodeEnv) Rand() uint64   { return e.sl.rand.Uint64() }
func (e *nodeEnv) Flags() Flags   { return e.w.o.Flags }
func (e *nodeEnv) Liveness() bool { return e.w.liveness }

func (e *nodeEnv) Send(to NodeID, msg Message) {
	if e.sl.env != e || e.sl.failed {
		return // a dropped process object
	}
	e.w.send(e.sl.id, to, msg)
}

func (e *nodeEnv) Log(format string, args ...any) {
	e.w.tr.event(e.w.now, TraceEvent{Kind: "log", Node: e.sl.id, Note: fmt.Sprintf(format, args...)})
}

func (e *nodeEnv) Fail(err error) {
	if e.sl.up && e.sl.env == e {
		e.w.failStop(e.sl, err)
	}
}

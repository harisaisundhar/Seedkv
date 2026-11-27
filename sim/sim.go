// Package sim is a deterministic simulator for distributed processes, in the
// style of FoundationDB's simulation and TigerBeetle's VOPR.
//
// A World runs every process on one goroutine against a virtual clock, a
// simulated network, and a crashable disk per node. Every random choice comes
// from a stream seeded by one number, so a seed replays the same run exactly,
// and a failing run shrinks to a short schedule of fault tokens.
//
// A process may touch the outside world only through its Env.
package sim

import (
	"errors"
	"time"

	"github.com/harisaisundhar/seedkv/vfs"
)

// NodeID names a process. Nodes are 1..Nodes; clients are ClientBase+1...
type NodeID = uint64

// ClientBase offsets client ids from node ids.
const ClientBase NodeID = 1000

// Message is anything a process sends. String feeds the trace and its hash,
// so it must be deterministic.
type Message interface{ String() string }

// Env is what a simulated process may touch.
type Env interface {
	ID() NodeID
	// Now is this node's clock in nanoseconds: virtual time with drift and offset.
	Now() int64
	// FS is this node's disk. It survives crashes; clients have none.
	FS() vfs.FS
	// Rand is this process's random stream.
	Rand() uint64
	Send(to NodeID, msg Message)
	Log(format string, args ...any)
	// Flags is the per-seed configuration the process should honor.
	Flags() Flags
	// Liveness is true once faults have stopped and the cluster must recover.
	Liveness() bool
	// Fail stops this node for good: storage failed and it must not continue.
	Fail(err error)
}

// Process is one simulated node or client. A crash drops the object; a
// restart calls the Factory again and Starts the new object on the same disk.
type Process interface {
	Start(env Env) error
	Tick()
	Deliver(from NodeID, msg Message)
}

// Factory builds a fresh process object.
type Factory func(id NodeID) Process

// Abstract is implemented by processes that report an abstract state for
// coverage counting.
type Abstract interface{ Abstract() uint64 }

// Checker checks invariants. AfterEvent runs after every event; AtEnd once.
type Checker interface {
	AfterEvent(w *World) error
	AtEnd(w *World) error
}

// Violation is an invariant failure. Code is the checker name, such as SMS.
type Violation struct {
	Code, Msg string
}

func (v *Violation) Error() string { return v.Code + ": " + v.Msg }

// Fail builds a Violation.
func Fail(code, msg string) error { return &Violation{Code: code, Msg: msg} }

// CodeOf returns an error's checker code, or "ERROR".
func CodeOf(err error) string {
	var v *Violation
	if errors.As(err, &v) {
		return v.Code
	}
	return "ERROR"
}

// Flags are the per-seed process settings, drawn with the schedule.
type Flags struct {
	PreVote, CheckQuorum, LeaseReads bool
	Membership                       bool   // run a learner node and an admin process
	SnapshotPressure                 bool   // checkpoint every 50 entries
	ShortSessions                    bool   // 5 s session TTL
	Engine                           string `json:",omitempty"` // v1 or v2; empty is v1. Not drawn by the swarm.
}

// NetOptions shape every link.
type NetOptions struct {
	MinDelay, MeanDelay, MaxDelay time.Duration
	LossPPM, DupPPM               int
}

// DiskOptions shape every disk.
type DiskOptions struct {
	TornPPM   int
	TailGuard int
}

// ClockOptions shape every clock.
type ClockOptions struct {
	MaxDriftPPM int
	MaxOffset   time.Duration
	Jumps       bool // ClockJump tokens; only for lease-read bug hunts
}

// CrashOptions bound how long a crashed node stays down.
type CrashOptions struct {
	MinDown, MaxDown time.Duration
}

// Options is a fully resolved run configuration. It is logged in the schedule.
type Options struct {
	Nodes       int
	Learners    int // extra nodes that start outside the voter set
	Clients     int
	TickEvery   time.Duration
	ClientEvery time.Duration
	MaxTime     time.Duration // the fault phase
	LiveWithin  time.Duration // the liveness phase after it
	TokenRate   float64       // tokens per enabled class per virtual second
	Net         NetOptions
	Disk        DiskOptions
	Clock       ClockOptions
	Crash       CrashOptions
	Swarm       SwarmMask
	Flags       Flags
	Atlas       []NodeID // nodes whose disks may be corrupted (at most f)
	// Trace keeps every trace line and the structured events. It does not
	// change the run, so it is not part of the schedule.
	Trace bool `json:"-"`
}

// DefaultOptions is a 3-node, 3-client, 20 s run with a 10 s liveness phase.
func DefaultOptions() Options {
	return Options{
		Nodes: 3, Clients: 3,
		TickEvery: 10 * time.Millisecond, ClientEvery: 5 * time.Millisecond,
		MaxTime: 20 * time.Second, LiveWithin: 10 * time.Second,
		TokenRate: 0.25,
		Net: NetOptions{
			MinDelay: time.Millisecond, MeanDelay: 3 * time.Millisecond, MaxDelay: 60 * time.Millisecond,
			LossPPM: 20_000, DupPPM: 10_000,
		},
		Disk:  DiskOptions{TornPPM: 300_000, TailGuard: 4096},
		Clock: ClockOptions{MaxDriftPPM: 200, MaxOffset: 2 * time.Second},
		Crash: CrashOptions{MinDown: 100 * time.Millisecond, MaxDown: 3 * time.Second},
	}
}

// Failure is the first invariant violation of a run.
type Failure struct {
	At      int64  `json:"at"`
	Event   string `json:"event"`
	Checker string `json:"checker"`
	Msg     string `json:"msg"`
}

// Stats counts what a run did.
type Stats struct {
	Events, Sent, Delivered, Dropped int
	Crashes, Faults, FailStops       int
	DistinctStates                   int
	VirtualNs                        int64
}

// Result is one run.
type Result struct {
	Seed      uint64
	Schedule  Schedule
	Failure   *Failure
	TraceHash [32]byte
	Stats     Stats
	// Tail is the last trace lines (all of them when Options.Trace is set).
	Tail []string
	// Events is the structured trace, kept only when Options.Trace is set.
	Events []TraceEvent
}

// Run generates the schedule for seed and runs it. tweak, if set, adjusts
// the options after the swarm draw (for example, the node count).
func Run(seed uint64, nodes, clients Factory, checks []Checker, tweak func(*Options)) Result {
	return Replay(Generate(seed, tweak), nodes, clients, checks)
}

// Replay runs a schedule exactly. A minimized schedule replays the same way.
func Replay(s Schedule, nodes, clients Factory, checks []Checker) Result {
	w := newWorld(s, nodes, clients, checks)
	w.run()
	return w.result()
}

package sim

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"time"
)

// TokenKind is a fault type.
type TokenKind uint8

const (
	TokCrash     TokenKind = iota + 1 // Node down for Arg ns, then restarted; Sub 1 waits for the node's next send
	TokPartition                      // Peers on one side, everyone else on the other
	TokOneWay                         // Node can no longer send to Peers
	TokIsolate                        // Node cut off from every other node
	TokPartial                        // links between Node and Peers cut both ways
	TokHeal                           // every link restored
	TokClog                           // Node -> Peers[0] held for Arg ns, then released
	TokSetLoss                        // loss on every link set to Arg ppm
	TokEIO                            // Node's Sub op number Arg (1-based) returns EIO
	TokBitFlip                        // flip a bit in a durable file under prefix Sub, at Arg ppm
	TokMisdirect                      // Node's write number Arg lands a sector off
	TokClockJump                      // Node's clock jumps by Arg ns
)

var tokenNames = map[TokenKind]string{
	TokCrash: "Crash", TokPartition: "Partition", TokOneWay: "OneWay", TokIsolate: "Isolate",
	TokPartial: "Partial", TokHeal: "Heal", TokClog: "Clog", TokSetLoss: "SetLoss",
	TokEIO: "EIO", TokBitFlip: "BitFlip", TokMisdirect: "Misdirect", TokClockJump: "ClockJump",
}

func (k TokenKind) String() string { return tokenNames[k] }

// FaultToken is one fault at a virtual time. The minimizer shrinks a list of them.
type FaultToken struct {
	At    int64     `json:"at"`
	Kind  TokenKind `json:"kind"`
	Node  NodeID    `json:"node,omitempty"`
	Peers []NodeID  `json:"peers,omitempty"`
	Arg   int64     `json:"arg,omitempty"`
	Sub   uint8     `json:"sub,omitempty"`
}

func (t FaultToken) String() string {
	s := fmt.Sprintf("%s %s", fmtTime(t.At), t.Kind)
	if t.Node != 0 {
		s += fmt.Sprintf(" n%d", t.Node)
	}
	if len(t.Peers) > 0 {
		s += fmt.Sprintf(" peers=%v", t.Peers)
	}
	if t.Arg != 0 {
		s += fmt.Sprintf(" arg=%d", t.Arg)
	}
	if t.Sub != 0 {
		s += fmt.Sprintf(" sub=%d", t.Sub)
	}
	return s
}

// Schedule is everything a run depends on. It is the failure artifact.
type Schedule struct {
	Seed    uint64       `json:"seed"`
	Options Options      `json:"options"`
	Tokens  []FaultToken `json:"tokens"`
}

// JSON encodes the schedule for artifacts/<seed>/schedule.json.
func (s Schedule) JSON() []byte {
	b, _ := json.MarshalIndent(s, "", "  ")
	return b
}

// ParseSchedule reads a schedule written by JSON.
func ParseSchedule(b []byte) (Schedule, error) {
	var s Schedule
	err := json.Unmarshal(b, &s)
	return s, err
}

// BitFlip targets, by Sub. Hard-state slots are out of the fault model: a
// rotted newest slot looks like a torn write, and falling back to the older
// slot would forget a vote (the same ambiguity as the last log record).
var flipPrefixes = []string{"wal/", "ckpt/"}

// Generate draws the options and tokens for seed.
func Generate(seed uint64, tweak func(*Options)) Schedule {
	o := DefaultOptions()
	o.Swarm = drawMask(seed)
	odd := seed%2 == 1
	r := stream(seed, streamSchedule)
	o.Flags = Flags{
		// Odd seeds run without PreVote and CheckQuorum, so deposed leaders linger.
		PreVote: !odd, CheckQuorum: !odd,
		LeaseReads: r.IntN(2) == 0,
	}
	if tweak != nil {
		tweak(&o)
	}
	o.Flags.Membership = o.Swarm.Has(Membership)
	o.Flags.SnapshotPressure = o.Swarm.Has(SnapshotPressure)
	o.Flags.ShortSessions = o.Swarm.Has(ShortSessions)
	if o.Flags.Membership {
		if o.Learners == 0 {
			o.Learners = 1
		}
		// A removed voter that never hears of its removal campaigns forever
		// unless PreVote or CheckQuorum stops it (Ongaro thesis §4.2.3).
		// seedkv has no other guard yet: docs/ISSUES.md, "removed voter".
		o.Flags.PreVote, o.Flags.CheckQuorum = true, true
	}
	if !o.Swarm.Has(Loss) {
		o.Net.LossPPM = 0
	}
	if !o.Swarm.Has(Dup) {
		o.Net.DupPPM = 0
	}
	if !o.Swarm.Has(Delay) {
		o.Net.MeanDelay = 0
	}
	if !o.Swarm.Has(TornWrite) {
		o.Disk.TornPPM = 0
	}
	if !o.Swarm.Has(ClockDrift) {
		o.Clock.MaxDriftPPM = 0
	}
	total := o.Nodes + o.Learners
	// The fault atlas: at most f nodes may have their disks corrupted, so a
	// majority always holds good data (TigerBeetle's storage fault atlas).
	f := (o.Nodes - 1) / 2
	if o.Flags.Membership {
		f = min(f, 1) // the admin may shrink the voter set to 3
	}
	perm := r.Perm(total)
	for i := 0; i < f; i++ {
		o.Atlas = append(o.Atlas, NodeID(perm[i]+1))
	}
	sort.Slice(o.Atlas, func(i, j int) bool { return o.Atlas[i] < o.Atlas[j] })

	window := int64(float64(o.MaxTime) * 0.8)
	node := func() NodeID { return NodeID(r.IntN(total) + 1) }
	atlas := func() NodeID {
		if len(o.Atlas) == 0 {
			return 0
		}
		return o.Atlas[r.IntN(len(o.Atlas))]
	}
	others := func(n NodeID) []NodeID {
		var out []NodeID
		for id := NodeID(1); id <= NodeID(total); id++ {
			if id != n && r.IntN(2) == 0 {
				out = append(out, id)
			}
		}
		if len(out) == 0 {
			out = append(out, n%NodeID(total)+1)
		}
		return out
	}
	dur := func(lo, hi time.Duration) int64 { return int64(lo) + r.Int64N(int64(hi-lo)+1) }
	var toks []FaultToken
	add := func(class SwarmMask, gen func(at int64) []FaultToken) {
		if !o.Swarm.Has(class) {
			return
		}
		n := poisson(r, o.TokenRate*float64(window)/float64(time.Second))
		for i := 0; i < n; i++ {
			toks = append(toks, gen(r.Int64N(window))...)
		}
	}
	healAfter := func(at int64) FaultToken {
		return FaultToken{At: at + dur(200*time.Millisecond, 3*time.Second), Kind: TokHeal}
	}
	add(Crash, func(at int64) []FaultToken {
		return []FaultToken{{At: at, Kind: TokCrash, Node: node(), Arg: dur(o.Crash.MinDown, o.Crash.MaxDown), Sub: uint8(r.IntN(2))}}
	})
	add(Partition, func(at int64) []FaultToken {
		if r.IntN(2) == 0 {
			return []FaultToken{{At: at, Kind: TokIsolate, Node: node()}, healAfter(at)}
		}
		n := node()
		return []FaultToken{{At: at, Kind: TokPartition, Peers: append([]NodeID{n}, others(n)[:1]...)}, healAfter(at)}
	})
	add(OneWay, func(at int64) []FaultToken {
		n := node()
		return []FaultToken{{At: at, Kind: TokOneWay, Node: n, Peers: others(n)}, healAfter(at)}
	})
	add(Partial, func(at int64) []FaultToken {
		n := node()
		return []FaultToken{{At: at, Kind: TokPartial, Node: n, Peers: others(n)}, healAfter(at)}
	})
	add(Clog, func(at int64) []FaultToken {
		n := node()
		return []FaultToken{{At: at, Kind: TokClog, Node: n, Peers: others(n)[:1], Arg: dur(50*time.Millisecond, 2*time.Second)}}
	})
	add(Loss, func(at int64) []FaultToken {
		return []FaultToken{{At: at, Kind: TokSetLoss, Arg: int64(r.IntN(200_000))}}
	})
	add(EIO, func(at int64) []FaultToken {
		if n := atlas(); n != 0 {
			return []FaultToken{{At: at, Kind: TokEIO, Node: n, Sub: uint8(r.IntN(3)), Arg: 1 + r.Int64N(20)}}
		}
		return nil
	})
	add(BitFlip, func(at int64) []FaultToken {
		if n := atlas(); n != 0 {
			return []FaultToken{{At: at, Kind: TokBitFlip, Node: n, Sub: uint8(r.IntN(len(flipPrefixes))), Arg: r.Int64N(1_000_000)}}
		}
		return nil
	})
	add(Misdirect, func(at int64) []FaultToken {
		if n := atlas(); n != 0 {
			return []FaultToken{{At: at, Kind: TokMisdirect, Node: n, Arg: 1 + r.Int64N(20)}}
		}
		return nil
	})
	if o.Clock.Jumps {
		add(ClockDrift, func(at int64) []FaultToken {
			return []FaultToken{{At: at, Kind: TokClockJump, Node: node(), Arg: r.Int64N(int64(2*time.Second)) - int64(time.Second)}}
		})
	}
	sort.SliceStable(toks, func(i, j int) bool { return toks[i].At < toks[j].At })
	return Schedule{Seed: seed, Options: o, Tokens: toks}
}

func poisson(r interface{ Float64() float64 }, lambda float64) int {
	// Knuth's method; lambda is small.
	l, k, p := math.Exp(-lambda), 0, 1.0
	for {
		p *= r.Float64()
		if p <= l {
			return k
		}
		k++
	}
}

func fmtTime(ns int64) string {
	return fmt.Sprintf("t=%06d.%06dms", ns/1e6, ns%1e6)
}

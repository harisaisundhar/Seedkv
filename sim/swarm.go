package sim

import (
	"strings"
)

// SwarmMask says which fault classes are on for a seed. Drawing a random
// subset per seed finds more bugs than turning everything on (Groce et al.,
// "Swarm Testing", ISSTA 2012).
type SwarmMask uint32

const (
	Loss SwarmMask = 1 << iota
	Dup
	Delay
	Partition
	OneWay
	Partial
	Clog
	Crash
	TornWrite
	EIO
	BitFlip
	Misdirect
	ClockDrift
	Membership
	SnapshotPressure
	ShortSessions
	numClasses = iota
)

var classNames = []string{
	"Loss", "Dup", "Delay", "Partition", "OneWay", "Partial", "Clog", "Crash",
	"TornWrite", "EIO", "BitFlip", "Misdirect", "ClockDrift", "Membership",
	"SnapshotPressure", "ShortSessions",
}

// Has reports whether every class in c is on.
func (m SwarmMask) Has(c SwarmMask) bool { return m&c == c }

func (m SwarmMask) String() string {
	var on []string
	for i, n := range classNames {
		if m&(1<<i) != 0 {
			on = append(on, n)
		}
	}
	if len(on) == 0 {
		return "none"
	}
	return strings.Join(on, ",")
}

// ParseClass returns the mask bit for a class name.
func ParseClass(name string) (SwarmMask, bool) {
	for i, n := range classNames {
		if strings.EqualFold(n, name) {
			return 1 << i, true
		}
	}
	return 0, false
}

// Classes lists every class bit.
func Classes() []SwarmMask {
	out := make([]SwarmMask, numClasses)
	for i := range out {
		out[i] = 1 << i
	}
	return out
}

// drawMask turns each class on with p=0.5. Every 10th seed has no faults at
// all, a sanity baseline.
func drawMask(seed uint64) SwarmMask {
	if seed%10 == 0 {
		return 0
	}
	r := stream(seed, streamSwarm)
	var m SwarmMask
	for i := 0; i < numClasses; i++ {
		if r.IntN(2) == 0 {
			m |= 1 << i
		}
	}
	return m
}

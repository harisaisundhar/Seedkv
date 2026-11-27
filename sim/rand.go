package sim

import "math/rand/v2"

// Stream purposes. Separate streams keep unrelated draws stable when the
// minimizer removes a token: only the event order it caused changes.
const (
	streamSchedule uint64 = iota + 1
	streamNet
	streamDisk
	streamWorkload
	streamBuggify
	streamClock
	streamSwarm
	streamNode = 1 << 32 // + node id
)

func splitmix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func stream(seed, purpose uint64) *rand.Rand {
	return rand.New(rand.NewPCG(splitmix(seed), splitmix(seed^purpose*0x2545f4914f6cdd1d)))
}

// chance is true with probability ppm/1e6.
func chance(r *rand.Rand, ppm int) bool { return ppm > 0 && r.IntN(1_000_000) < ppm }

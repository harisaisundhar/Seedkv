package sim

import "time"

// Minimize shrinks a failing run to a smaller schedule that fails with the
// same checker. Three passes:
//
//  1. ddmin over the fault tokens (Zeller and Hildebrandt, TSE 2002);
//  2. turn swarm classes off one at a time, keeping each off if it still fails;
//  3. cut the fault phase to the failure time plus 10%.
//
// Every test is a full Replay, never a re-draw from the seed, so a token's
// removal changes only the events it caused.
func Minimize(r Result, nodes, clients Factory, checks func() []Checker) Result {
	if r.Failure == nil {
		return r
	}
	want := r.Failure.Checker
	best := r
	test := func(s Schedule) bool {
		got := Replay(s, nodes, clients, checks())
		if got.Failure != nil && got.Failure.Checker == want {
			best = got
			return true
		}
		return false
	}

	toks := append([]FaultToken(nil), r.Schedule.Tokens...)
	n := 2
	for len(toks) >= 2 {
		chunk := (len(toks) + n - 1) / n
		removed := false
		for start := 0; start < len(toks); start += chunk {
			end := min(start+chunk, len(toks))
			rest := append(append([]FaultToken(nil), toks[:start]...), toks[end:]...)
			s := best.Schedule
			s.Tokens = rest
			if test(s) {
				toks = rest
				n = max(n-1, 2)
				removed = true
				break
			}
		}
		if !removed {
			if n >= len(toks) {
				break
			}
			n = min(2*n, len(toks))
		}
	}
	if len(toks) == 1 {
		s := best.Schedule
		s.Tokens = nil
		test(s)
	}

	for _, c := range Classes() {
		if !best.Schedule.Options.Swarm.Has(c) {
			continue
		}
		s := best.Schedule
		s.Options.Swarm &^= c
		switch c {
		case Loss:
			s.Options.Net.LossPPM = 0
		case Dup:
			s.Options.Net.DupPPM = 0
		case Delay:
			s.Options.Net.MeanDelay = 0
		case TornWrite:
			s.Options.Disk.TornPPM = 0
		case ClockDrift:
			s.Options.Clock.MaxDriftPPM = 0
		case SnapshotPressure:
			s.Options.Flags.SnapshotPressure = false
		case ShortSessions:
			s.Options.Flags.ShortSessions = false
		default:
			continue // token classes are already minimized; Membership changes the topology
		}
		test(s)
	}

	if at := best.Failure.At; at < int64(best.Schedule.Options.MaxTime) {
		s := best.Schedule
		cut := at + at/10
		s.Options.MaxTime = time.Duration(cut)
		s.Tokens = nil
		for _, t := range best.Schedule.Tokens {
			if t.At < cut {
				s.Tokens = append(s.Tokens, t)
			}
		}
		test(s)
	}
	return best
}

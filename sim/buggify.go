package sim

// Buggify is FoundationDB's cooperative fault hook. The first call for a
// site in a run decides whether the site is active (p=0.25); every later call
// at an active site fires with p=0.25. Outside the simulator it is false.
func Buggify(env Env, site string) bool {
	e, ok := env.(*nodeEnv)
	if !ok || e.w.liveness || e.w.o.Swarm == 0 {
		return false
	}
	w := e.w
	on, seen := w.bug[site]
	if !seen {
		on = w.rBug.IntN(4) == 0
		w.bug[site] = on
	}
	return on && w.rBug.IntN(4) == 0
}

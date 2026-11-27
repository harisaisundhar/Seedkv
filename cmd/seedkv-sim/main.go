// Command seedkv-sim runs seedkv inside the deterministic simulator.
//
//	seedkv-sim run      --seed 0x1f --nodes 3 [--time 20s] [--trace] [--bug B04]
//	seedkv-sim sweep    --seeds 1000 [--from 0] [--nodes 3,5] [--parallel N] [--fixed] > results/sweep.json
//	seedkv-sim replay   artifacts/0x1f/schedule.json [--trace] [--timeline]
//	seedkv-sim minimize artifacts/0x1f/schedule.json
//	seedkv-sim bugs     [--only B01] [--budget 2000] [--minutes 10]
//	seedkv-sim view     artifacts/0x1f [--html out.html]
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/harisaisundhar/seedkv/internal/bugs"
	"github.com/harisaisundhar/seedkv/internal/simnode"
	"github.com/harisaisundhar/seedkv/sim"
)

var version = "dev"

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "run":
		err = cmdRun(args)
	case "sweep":
		err = cmdSweep(args)
	case "replay":
		err = cmdReplay(args)
	case "minimize":
		err = cmdMinimize(args)
	case "bugs":
		err = cmdBugs(args)
	case "hunt":
		err = cmdHunt(args)
	case "view":
		err = cmdView(args)
	case "version":
		fmt.Println("seedkv-sim", version, "bugs:", bugs.Active())
	default:
		usage()
	}
	if err != nil {
		if err != errFailed {
			fmt.Fprintln(os.Stderr, "seedkv-sim:", err)
		}
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage: seedkv-sim <command> [flags]

  run       run one seed
  sweep     run many seeds in parallel and print a JSON report
  replay    replay a schedule.json or min.json exactly
  minimize  shrink a failing schedule to min.json and timeline.txt
  bugs      plant each corpus bug and hunt for it (writes results/bugs.*)
  view      render artifacts/<seed>/trace.jsonl as an HTML timeline
  version   print the version and the bugs compiled in`)
	os.Exit(2)
}

// errFailed means a run found a violation; the details are already printed.
var errFailed = fmt.Errorf("violation")

func parseSeed(s string) (uint64, error) { return strconv.ParseUint(s, 0, 64) }

func seedDir(root string, seed uint64) string { return filepath.Join(root, fmt.Sprintf("%#x", seed)) }

func cmdRun(args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	seedS := fs.String("seed", "1", "seed (decimal or 0x hex)")
	nodes := fs.Int("nodes", 3, "voters")
	dur := fs.Duration("time", 0, "fault phase length (default 20s)")
	trace := fs.Bool("trace", false, "keep the full trace and write trace.jsonl")
	bug := fs.String("bug", "", "plant a corpus bug (re-runs as a mutant build)")
	needs := fs.String("needs", "", "comma-separated swarm classes to force on (as the bug hunt does)")
	out := fs.String("out", "artifacts", "artifact directory")
	engine := fs.String("engine", "v1", "storage engine: v1 or v2 (LSM)")
	fs.Parse(args)
	if *bug != "" && !slices.Contains(bugs.Active(), strings.ToUpper(*bug)) {
		return reexecMutant(*bug, args)
	}
	seed, err := parseSeed(*seedS)
	if err != nil {
		return err
	}
	var mask sim.SwarmMask
	if *needs != "" {
		if mask, err = needsMask(strings.Split(*needs, ",")); err != nil {
			return err
		}
	}
	rep, h := simnode.Run(seed, *nodes, func(o *sim.Options) {
		o.Swarm |= mask
		if *dur > 0 {
			o.MaxTime = *dur
		}
		o.Trace = *trace
		o.Flags.Engine = *engine
	})
	return finish(rep, h, *out, "run")
}

// finish prints a run's outcome and writes the failure artifacts.
func finish(rep simnode.Report, h *simnode.Harness, out, how string) error {
	st := rep.Stats
	fmt.Printf("seed=%#x nodes=%d swarm=%s tokens=%d ops=%d events=%d virtual=%s trace=%x\n",
		rep.Seed, rep.Schedule.Options.Nodes, rep.Schedule.Options.Swarm, len(rep.Schedule.Tokens),
		rep.ClientOps, st.Events, time.Duration(st.VirtualNs), rep.TraceHash[:8])
	if rep.Failure == nil && len(rep.Events) == 0 {
		return nil
	}
	dir := seedDir(out, rep.Seed)
	if err := writeArtifacts(dir, rep, h, how); err != nil {
		return err
	}
	if rep.Failure == nil {
		fmt.Printf("ok; trace in %s\n", dir)
		return nil
	}
	printFail(rep, dir)
	return errFailed
}

func printFail(rep simnode.Report, dir string) {
	fmt.Printf("FAIL seed=%#x checker=%s t=%.1fs replay: seedkv-sim replay %s\n",
		rep.Seed, rep.Failure.Checker, float64(rep.Failure.At)/1e9, filepath.Join(dir, "schedule.json"))
	fmt.Printf("  %s\n", rep.Failure.Msg)
}

// writeArtifacts writes schedule.json (or min.json), trace.txt, failure.txt,
// timeline.txt, porcupine.html for history failures, and trace.jsonl when
// the run kept its structured trace.
func writeArtifacts(dir string, rep simnode.Report, h *simnode.Harness, how string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	name := "schedule.json"
	if how == "minimize" {
		name = "min.json"
	}
	files := map[string][]byte{
		"trace.txt":    []byte(strings.Join(rep.Tail, "\n") + "\n"),
		"timeline.txt": []byte(sim.Timeline(rep.Result)),
	}
	if how != "replay" {
		files[name] = rep.Schedule.JSON()
	}
	if f := rep.Failure; f != nil {
		files["failure.txt"] = fmt.Appendf(nil, "seed %#x\nchecker %s\nat %s\nevent %s\n\n%s\n",
			rep.Seed, f.Checker, time.Duration(f.At), f.Event, f.Msg)
	}
	for n, b := range files {
		if err := os.WriteFile(filepath.Join(dir, n), b, 0o644); err != nil {
			return err
		}
	}
	if rep.Failure != nil && (rep.Failure.Checker == "LIN" || rep.Failure.Checker == "LIVE") {
		if f, err := os.Create(filepath.Join(dir, "porcupine.html")); err == nil {
			h.Lin().Visualize(f)
			f.Close()
		}
	}
	if len(rep.Events) > 0 {
		f, err := os.Create(filepath.Join(dir, "trace.jsonl"))
		if err != nil {
			return err
		}
		enc := json.NewEncoder(f)
		for _, e := range rep.Events {
			enc.Encode(e)
		}
		if err := f.Close(); err != nil {
			return err
		}
	}
	return nil
}

func readSchedule(path string) (sim.Schedule, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return sim.Schedule{}, err
	}
	return sim.ParseSchedule(b)
}

func cmdReplay(args []string) error {
	fs := flag.NewFlagSet("replay", flag.ExitOnError)
	trace := fs.Bool("trace", false, "keep the full trace and write trace.jsonl")
	timeline := fs.Bool("timeline", false, "print the human timeline")
	fs.Parse(reorder(args))
	if fs.NArg() != 1 {
		return fmt.Errorf("replay needs a schedule file")
	}
	s, err := readSchedule(fs.Arg(0))
	if err != nil {
		return err
	}
	s.Options.Trace = *trace
	rep, h := simnode.Replay(s)
	if *timeline {
		fmt.Print(sim.Timeline(rep.Result))
	}
	return finishReplay(rep, h, filepath.Dir(fs.Arg(0)))
}

// finishReplay is finish for a replay: artifacts go next to the schedule.
func finishReplay(rep simnode.Report, h *simnode.Harness, dir string) error {
	fmt.Printf("seed=%#x tokens=%d ops=%d virtual=%s trace=%x\n", rep.Seed, len(rep.Schedule.Tokens),
		rep.ClientOps, time.Duration(rep.Stats.VirtualNs), rep.TraceHash[:8])
	if rep.Failure == nil && len(rep.Events) == 0 {
		return nil
	}
	if err := writeArtifacts(dir, rep, h, "replay"); err != nil {
		return err
	}
	if rep.Failure != nil {
		printFail(rep, dir)
		return errFailed
	}
	return nil
}

func cmdMinimize(args []string) error {
	fs := flag.NewFlagSet("minimize", flag.ExitOnError)
	fs.Parse(args)
	if fs.NArg() != 1 {
		return fmt.Errorf("minimize needs a schedule file")
	}
	s, err := readSchedule(fs.Arg(0))
	if err != nil {
		return err
	}
	rep, _ := simnode.Replay(s)
	if rep.Failure == nil {
		return fmt.Errorf("%s does not fail; nothing to minimize", fs.Arg(0))
	}
	before := len(s.Tokens)
	m, _ := simnode.Minimize(rep)
	m.Schedule.Options.Trace = true
	m, h := simnode.Replay(m.Schedule) // the minimized replay always keeps its trace
	dir := filepath.Dir(fs.Arg(0))
	if err := writeArtifacts(dir, m, h, "minimize"); err != nil {
		return err
	}
	fmt.Printf("minimized %d -> %d tokens, fault phase %s; wrote %s and timeline.txt\n",
		before, len(m.Schedule.Tokens), m.Schedule.Options.MaxTime, filepath.Join(dir, "min.json"))
	if m.Failure != nil {
		printFail(m, dir)
	}
	return nil
}

// reorder moves a leading positional argument after the flags, so
// "replay file --timeline" works as well as "replay --timeline file".
func reorder(args []string) []string {
	if len(args) > 1 && !strings.HasPrefix(args[0], "-") {
		return append(append([]string(nil), args[1:]...), args[0])
	}
	return args
}

type sweepFailure struct {
	Seed    string `json:"seed"`
	Nodes   int    `json:"nodes"`
	Checker string `json:"checker"`
	At      string `json:"at"`
	Msg     string `json:"msg"`
}

type sweepReport struct {
	Seeds          int            `json:"seeds"`
	From           uint64         `json:"from"`
	Nodes          []int          `json:"nodes"`
	Swarm          bool           `json:"swarm"`
	Runs           int            `json:"runs"`
	VirtualHours   float64        `json:"virtual_hours"`
	ClientOps      int            `json:"client_ops"`
	DistinctStates int            `json:"distinct_states"`
	Crashes        int            `json:"crashes"`
	Faults         int            `json:"faults"`
	Violations     int            `json:"violations"`
	ByChecker      map[string]int `json:"by_checker"`
	Failures       []sweepFailure `json:"failures,omitempty"`
	LinUnchecked   int            `json:"lin_unchecked"`
	WallSeconds    float64        `json:"wall_seconds"`
	Env            map[string]any `json:"env"`
}

func cmdSweep(args []string) error {
	fs := flag.NewFlagSet("sweep", flag.ExitOnError)
	seeds := fs.Int("seeds", 1000, "seeds per node count")
	from := fs.Uint64("from", 0, "first seed")
	nodesS := fs.String("nodes", "3,5", "comma-separated voter counts")
	par := fs.Int("parallel", runtime.NumCPU(), "runs in parallel (each run is single-threaded)")
	fixed := fs.Bool("fixed", false, "every fault class on, instead of a swarm draw per seed")
	out := fs.String("out", "artifacts", "artifact directory for failing seeds")
	engine := fs.String("engine", "v1", "storage engine: v1 or v2 (LSM)")
	fs.Parse(args)
	var nodes []int
	for _, p := range strings.Split(*nodesS, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(p))
		if err != nil || n < 1 {
			return fmt.Errorf("bad --nodes %q", *nodesS)
		}
		nodes = append(nodes, n)
	}
	type job struct {
		seed  uint64
		nodes int
	}
	jobs := make(chan job)
	var mu sync.Mutex
	rep := sweepReport{Seeds: *seeds, From: *from, Nodes: nodes, Swarm: !*fixed, ByChecker: map[string]int{}}
	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < max(*par, 1); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				r, h := simnode.Run(j.seed, j.nodes, func(o *sim.Options) {
					if *fixed {
						for _, c := range sim.Classes() {
							o.Swarm |= c
						}
					}
					o.Flags.Engine = *engine
				})
				mu.Lock()
				rep.Runs++
				rep.VirtualHours += float64(r.Stats.VirtualNs) / 3.6e12
				rep.ClientOps += r.ClientOps
				rep.DistinctStates += r.Stats.DistinctStates
				rep.Crashes += r.Stats.Crashes
				rep.Faults += r.Stats.Faults
				if r.LinUnchecked {
					rep.LinUnchecked++
				}
				if f := r.Failure; f != nil {
					rep.Violations++
					rep.ByChecker[f.Checker]++
					rep.Failures = append(rep.Failures, sweepFailure{fmt.Sprintf("%#x", j.seed), j.nodes, f.Checker, time.Duration(f.At).String(), f.Msg})
					dir := seedDir(filepath.Join(*out, fmt.Sprintf("n%d", j.nodes)), j.seed)
					if err := writeArtifacts(dir, r, h, "run"); err != nil {
						fmt.Fprintln(os.Stderr, err)
					}
					fmt.Fprintf(os.Stderr, "FAIL seed=%#x nodes=%d checker=%s t=%.1fs replay: seedkv-sim replay %s\n",
						j.seed, j.nodes, f.Checker, float64(f.At)/1e9, filepath.Join(dir, "schedule.json"))
				}
				mu.Unlock()
			}
		}()
	}
	for s := *from; s < *from+uint64(*seeds); s++ {
		for _, n := range nodes {
			jobs <- job{s, n}
		}
	}
	close(jobs)
	wg.Wait()
	rep.WallSeconds = time.Since(start).Seconds()
	rep.VirtualHours = float64(int(rep.VirtualHours*10)) / 10
	slices.SortFunc(rep.Failures, func(a, b sweepFailure) int { return strings.Compare(a.Seed, b.Seed) })
	rep.Env = envInfo()
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	enc.Encode(rep)
	fmt.Fprintf(os.Stderr, "sweep: %d runs, %.1f virtual hours, %d client ops, %d violations, %d lin-unchecked, %.0fs wall\n",
		rep.Runs, rep.VirtualHours, rep.ClientOps, rep.Violations, rep.LinUnchecked, rep.WallSeconds)
	if rep.Violations > 0 || rep.LinUnchecked*100 > rep.Runs {
		return errFailed
	}
	return nil
}

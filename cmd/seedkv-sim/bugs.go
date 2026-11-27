package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/harisaisundhar/seedkv/internal/bugs"
	"github.com/harisaisundhar/seedkv/internal/simnode"
	"github.com/harisaisundhar/seedkv/sim"
)

// huntResult is one bug's row in results/bugs.json.
type huntResult struct {
	ID         string   `json:"id"`
	Name       string   `json:"name"`
	Source     string   `json:"source"`
	Detector   string   `json:"expected_detector"`
	Needs      []string `json:"needs"`
	Found      bool     `json:"found"`
	Seed       string   `json:"seed,omitempty"`
	Nodes      int      `json:"nodes,omitempty"`
	SeedsTried int      `json:"seeds_tried"`
	// VirtualToFind is the virtual time simulated up to and including the
	// failing seed.
	VirtualToFind string  `json:"virtual_to_find"`
	Checker       string  `json:"checker,omitempty"`
	Msg           string  `json:"msg,omitempty"`
	Tokens        int     `json:"tokens,omitempty"`
	MinTokens     int     `json:"min_tokens,omitempty"`
	MinFaultPhase string  `json:"min_fault_phase,omitempty"`
	Replays       string  `json:"replays,omitempty"` // "3/3": the minimized schedule fails the same way, same trace hash
	Control       string  `json:"control,omitempty"` // the unmutated build on the same seeds
	Artifacts     string  `json:"artifacts,omitempty"`
	WallSeconds   float64 `json:"wall_seconds"`
	Error         string  `json:"error,omitempty"`
}

func needsMask(needs []string) (sim.SwarmMask, error) {
	var m sim.SwarmMask
	for _, n := range needs {
		c, ok := sim.ParseClass(n)
		if !ok {
			return 0, fmt.Errorf("unknown swarm class %q", n)
		}
		m |= c
	}
	return m, nil
}

// nodesFor alternates cluster sizes across seeds: 3, 3, 5, 5, ...
func nodesFor(seed uint64) int {
	if seed%4 < 2 {
		return 3
	}
	return 5
}

func forced(mask sim.SwarmMask) func(*sim.Options) {
	return func(o *sim.Options) { o.Swarm |= mask }
}

// scan runs seeds [0, budget) in parallel batches and returns the lowest
// failing seed's report, so the answer does not depend on scheduling.
func scan(mask sim.SwarmMask, budget, par int, deadline time.Time) (found *simnode.Report, tried int, virtual time.Duration) {
	for b := 0; b < budget && time.Now().Before(deadline); b += par {
		n := min(par, budget-b)
		reps := make([]simnode.Report, n)
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				s := uint64(b + i)
				reps[i], _ = simnode.Run(s, nodesFor(s), forced(mask))
			}(i)
		}
		wg.Wait()
		for i := range reps {
			tried++
			virtual += time.Duration(reps[i].Stats.VirtualNs)
			if reps[i].Failure != nil {
				return &reps[i], tried, virtual
			}
		}
	}
	return nil, tried, virtual
}

// cmdHunt runs inside a mutant binary: find the bug, minimize it, replay
// the minimized schedule three times, and print one JSON huntResult.
func cmdHunt(args []string) error {
	fs := flag.NewFlagSet("hunt", flag.ExitOnError)
	needs := fs.String("needs", "", "comma-separated swarm classes to force on")
	budget := fs.Int("budget", 2000, "seeds")
	minutes := fs.Float64("minutes", 10, "wall-clock budget")
	par := fs.Int("parallel", 8, "runs in parallel")
	out := fs.String("out", "artifacts", "artifact directory")
	fs.Parse(args)
	start := time.Now()
	var res huntResult
	if act := bugs.Active(); len(act) == 1 {
		res.ID = act[0]
	}
	var list []string
	if *needs != "" {
		list = strings.Split(*needs, ",")
	}
	mask, err := needsMask(list)
	if err != nil {
		return err
	}
	deadline := start.Add(time.Duration(*minutes * float64(time.Minute)))
	rep, tried, virt := scan(mask, *budget, *par, deadline)
	res.SeedsTried, res.VirtualToFind = tried, virt.Round(time.Second).String()
	if rep != nil {
		res.Found = true
		res.Seed, res.Nodes = fmt.Sprintf("%#x", rep.Seed), rep.Schedule.Options.Nodes
		res.Checker, res.Msg, res.Tokens = rep.Failure.Checker, rep.Failure.Msg, len(rep.Schedule.Tokens)
		dir := seedDir(*out, rep.Seed)
		res.Artifacts = dir
		_, h := simnode.Replay(rep.Schedule)
		if err := writeArtifacts(dir, *rep, h, "run"); err != nil {
			return err
		}
		m, _ := simnode.Minimize(*rep)
		res.MinTokens, res.MinFaultPhase = len(m.Schedule.Tokens), m.Schedule.Options.MaxTime.String()
		ok := 0
		for i := 0; i < 3; i++ {
			r, _ := simnode.Replay(m.Schedule)
			if r.Failure != nil && r.Failure.Checker == m.Failure.Checker && r.TraceHash == m.TraceHash {
				ok++
			}
		}
		res.Replays = fmt.Sprintf("%d/3", ok)
		m.Schedule.Options.Trace = true
		mt, h := simnode.Replay(m.Schedule)
		if err := writeArtifacts(dir, mt, h, "minimize"); err != nil {
			return err
		}
	}
	res.WallSeconds = time.Since(start).Seconds()
	return json.NewEncoder(os.Stdout).Encode(res)
}

func buildMutant(id, bin string) (string, error) {
	path := filepath.Join(bin, "sim-"+strings.ToLower(id))
	cmd := exec.Command("go", "build", "-tags", "bug_"+strings.ToLower(id), "-o", path, "./cmd/seedkv-sim")
	cmd.Stderr = os.Stderr
	return path, cmd.Run()
}

// reexecMutant runs "run --bug X" through a freshly built mutant binary.
func reexecMutant(id string, args []string) error {
	path, err := buildMutant(id, "bin")
	if err != nil {
		return err
	}
	var rest []string
	for i := 0; i < len(args); i++ {
		if a := args[i]; a == "--bug" || a == "-bug" {
			i++
		} else if !strings.HasPrefix(a, "--bug=") && !strings.HasPrefix(a, "-bug=") {
			rest = append(rest, a)
		}
	}
	cmd := exec.Command(path, append([]string{"run"}, rest...)...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		return errFailed
	}
	return nil
}

func cmdBugs(args []string) error {
	fs := flag.NewFlagSet("bugs", flag.ExitOnError)
	only := fs.String("only", "", "comma-separated bug IDs (default: all)")
	budget := fs.Int("budget", 2000, "seeds per bug")
	minutes := fs.Float64("minutes", 10, "wall-clock budget per bug")
	par := fs.Int("parallel", 8, "runs in parallel")
	controlCap := fs.Int("control", 500, "max seeds for the unmutated control run")
	results := fs.String("results", "results", "where bugs.json and bugs.md go (empty: don't write)")
	out := fs.String("out", "artifacts/bugs", "artifact directory")
	fs.Parse(args)
	if len(bugs.Active()) > 0 {
		return fmt.Errorf("run bugs from an unmutated build (this one has %v)", bugs.Active())
	}
	want := map[string]bool{}
	for _, id := range strings.Split(*only, ",") {
		if id = strings.ToUpper(strings.TrimSpace(id)); id != "" {
			want[id] = true
		}
	}
	var rows []huntResult
	for _, b := range bugs.Corpus {
		if len(want) > 0 && !want[b.ID] {
			continue
		}
		fmt.Fprintf(os.Stderr, "%s %s: building mutant\n", b.ID, b.Name)
		row := huntResult{ID: b.ID, Name: b.Name, Source: b.Source, Detector: b.Detector, Needs: b.Needs}
		path, err := buildMutant(b.ID, "bin")
		if err != nil {
			row.Error = "build: " + err.Error()
			rows = append(rows, row)
			continue
		}
		cmd := exec.Command(path, "hunt", "--needs", strings.Join(b.Needs, ","), "--budget", fmt.Sprint(*budget),
			"--minutes", fmt.Sprint(*minutes), "--parallel", fmt.Sprint(*par), "--out", filepath.Join(*out, b.ID))
		var stdout bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, os.Stderr
		if err := cmd.Run(); err != nil {
			row.Error = "hunt: " + err.Error()
			rows = append(rows, row)
			continue
		}
		var got huntResult
		if err := json.Unmarshal(stdout.Bytes(), &got); err != nil {
			row.Error = "hunt output: " + err.Error()
			rows = append(rows, row)
			continue
		}
		got.ID, got.Name, got.Source, got.Detector, got.Needs = row.ID, row.Name, row.Source, row.Detector, row.Needs
		got.Control = control(b.Needs, got, min(got.SeedsTried, *controlCap), *par)
		rows = append(rows, got)
		if got.Found {
			fmt.Printf("FAIL seed=%s checker=%s bug=%s seeds=%d min_tokens=%d replays=%s replay: seedkv-sim replay %s\n",
				got.Seed, got.Checker, got.ID, got.SeedsTried, got.MinTokens, got.Replays, filepath.Join(got.Artifacts, "min.json"))
		} else {
			fmt.Printf("MISSED bug=%s after %d seeds (%s virtual)\n", got.ID, got.SeedsTried, got.VirtualToFind)
		}
	}
	if *results == "" {
		return nil
	}
	if err := os.MkdirAll(*results, 0o755); err != nil {
		return err
	}
	doc := map[string]any{"bugs": rows, "budget_seeds": *budget, "budget_minutes": *minutes, "env": envInfo()}
	b, _ := json.MarshalIndent(doc, "", "  ")
	if err := os.WriteFile(filepath.Join(*results, "bugs.json"), append(b, '\n'), 0o644); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(*results, "bugs.md"), []byte(bugsTable(rows)), 0o644)
}

// control runs the unmutated build over the seeds the mutant tried, and
// replays the mutant's minimized schedule; both must stay clean.
func control(needs []string, got huntResult, seeds, par int) string {
	mask, _ := needsMask(needs)
	bad, _, _ := scan(mask, seeds, par, time.Now().Add(time.Hour))
	if bad != nil {
		return fmt.Sprintf("DIRTY: seed %#x fails %s without the bug", bad.Seed, bad.Failure.Checker)
	}
	if got.Found {
		if s, err := readSchedule(filepath.Join(got.Artifacts, "min.json")); err == nil {
			if r, _ := simnode.Replay(s); r.Failure != nil {
				return "DIRTY: the minimized schedule fails without the bug: " + r.Failure.Checker
			}
		}
	}
	return fmt.Sprintf("clean (%d seeds)", seeds)
}

func bugsTable(rows []huntResult) string {
	var b strings.Builder
	b.WriteString("| ID | Bug | Source | Found | Seeds to find | Virtual time | Min tokens | Caught by | Expected | Replays | Control |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|---|---|\n")
	found := 0
	for _, r := range rows {
		f, seeds, toks, by := "no", fmt.Sprintf("— (%d tried)", r.SeedsTried), "—", "—"
		if r.Found {
			found++
			f, seeds, toks, by = "yes", fmt.Sprint(r.SeedsTried), fmt.Sprint(r.MinTokens), r.Checker
		}
		if r.Error != "" {
			f = "error: " + r.Error
		}
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n",
			r.ID, r.Name, r.Source, f, seeds, r.VirtualToFind, toks, by, r.Detector, r.Replays, r.Control)
	}
	fmt.Fprintf(&b, "\n%d of %d found.\n", found, len(rows))
	return b.String()
}

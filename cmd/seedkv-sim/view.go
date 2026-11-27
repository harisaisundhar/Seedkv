package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"html/template"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/harisaisundhar/seedkv/sim"
)

const (
	viewWidth   = 1600.0
	laneHeight  = 46.0
	laneLeft    = 70.0
	maxMessages = 4000
)

type lane struct {
	ID    sim.NodeID
	Label string
	Y     float64
}

type rect struct {
	X, Y, W, H float64
	Class      string
	Title      string
}

type arrow struct {
	X1, Y1, X2, Y2 float64
	Class          string
	Title          string
}

type mark struct {
	X, Y  float64
	Class string
	Title string
}

type viewPage struct {
	Title         string
	Width, Height float64
	Lanes         []lane
	Bands, Roles  []rect
	Arrows        []arrow
	Marks         []mark
	Ticks         []mark
	Fail          *mark
	FailMsg       string
	From, To      string
	Shown, Total  int
	PorcupineLink string
}

// cmdView renders artifacts/<seed>/trace.jsonl as one self-contained HTML
// file: a lane per process, messages as arrows, faults as bands, roles as
// lane colors and the failure point marked.
func cmdView(args []string) error {
	fs := flag.NewFlagSet("view", flag.ExitOnError)
	out := fs.String("html", "", "output file (default <dir>/trace.html)")
	fromF := fs.Duration("from", -1, "window start (default: 2s before the failure)")
	toF := fs.Duration("to", -1, "window end (default: the failure, or the end)")
	fs.Parse(reorder(args))
	if fs.NArg() != 1 {
		return fmt.Errorf("view needs an artifact directory")
	}
	dir := fs.Arg(0)
	evs, err := readEvents(filepath.Join(dir, "trace.jsonl"))
	if err != nil {
		return fmt.Errorf("%w (replay with --trace, or run minimize, to write it)", err)
	}
	if len(evs) == 0 {
		return fmt.Errorf("trace.jsonl is empty")
	}
	failAt, failMsg := readFailure(filepath.Join(dir, "failure.txt"))
	end := evs[len(evs)-1].T
	from, to := int64(0), end
	if failAt > 0 {
		from, to = max(0, failAt-int64(2*time.Second)), min(end, failAt+int64(50*time.Millisecond))
	}
	if *fromF >= 0 {
		from = int64(*fromF)
	}
	if *toF >= 0 {
		to = int64(*toF)
	}
	if to <= from {
		return fmt.Errorf("empty window %s..%s", time.Duration(from), time.Duration(to))
	}
	p := render(evs, from, to, failAt, failMsg)
	p.Title = "seedkv trace " + filepath.Base(dir)
	if _, err := os.Stat(filepath.Join(dir, "porcupine.html")); err == nil {
		p.PorcupineLink = "porcupine.html"
	}
	if *out == "" {
		*out = filepath.Join(dir, "trace.html")
	}
	f, err := os.Create(*out)
	if err != nil {
		return err
	}
	if err := viewTmpl.Execute(f, p); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	fmt.Printf("wrote %s (%d of %d messages in %s..%s)\n", *out, p.Shown, p.Total, p.From, p.To)
	return nil
}

func readEvents(path string) ([]sim.TraceEvent, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var evs []sim.TraceEvent
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<24)
	for sc.Scan() {
		var e sim.TraceEvent
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			return nil, err
		}
		evs = append(evs, e)
	}
	return evs, sc.Err()
}

// readFailure parses the "at" and message lines of failure.txt.
func readFailure(path string) (int64, string) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, ""
	}
	var at int64
	head, msg, _ := strings.Cut(string(b), "\n\n")
	for _, l := range strings.Split(head, "\n") {
		if v, ok := strings.CutPrefix(l, "at "); ok {
			if d, err := time.ParseDuration(v); err == nil {
				at = int64(d)
			}
		}
	}
	return at, strings.TrimSpace(head + "\n" + msg)
}

func render(evs []sim.TraceEvent, from, to, failAt int64, failMsg string) viewPage {
	ids := map[sim.NodeID]bool{}
	for _, e := range evs {
		for _, id := range []sim.NodeID{e.Node, e.From, e.To} {
			if id != 0 {
				ids[id] = true
			}
		}
	}
	var order []sim.NodeID
	for id := range ids {
		order = append(order, id)
	}
	slices.Sort(order)
	p := viewPage{From: time.Duration(from).String(), To: time.Duration(to).String(), FailMsg: failMsg}
	y := map[sim.NodeID]float64{}
	for i, id := range order {
		l := lane{ID: id, Y: 30 + float64(i)*laneHeight}
		if id >= sim.ClientBase {
			l.Label = fmt.Sprintf("client %d", id-sim.ClientBase)
		} else {
			l.Label = fmt.Sprintf("n%d", id)
		}
		y[id] = l.Y
		p.Lanes = append(p.Lanes, l)
	}
	p.Width = laneLeft + viewWidth + 20
	p.Height = 30 + float64(len(order))*laneHeight + 30
	span := float64(to - from)
	x := func(t int64) float64 {
		t = min(max(t, from), to)
		return laneLeft + float64(t-from)/span*viewWidth
	}
	in := func(t int64) bool { return t >= from && t <= to }
	for i := 0; i <= 10; i++ {
		t := from + int64(span*float64(i)/10)
		p.Ticks = append(p.Ticks, mark{X: x(t), Y: p.Height - 10, Title: time.Duration(t).Round(time.Millisecond).String()})
	}

	// Roles: a lane is colored from each role change to the next, or to a crash.
	type roleAt struct {
		t     int64
		class string
		note  string
	}
	cur := map[sim.NodeID]roleAt{}
	closeRole := func(id sim.NodeID, t int64) {
		r, ok := cur[id]
		if !ok || r.class == "" || t < from || r.t > to {
			delete(cur, id)
			return
		}
		p.Roles = append(p.Roles, rect{X: x(r.t), Y: y[id] - 14, W: x(t) - x(r.t), H: 28, Class: r.class, Title: r.note})
		delete(cur, id)
	}
	// Faults: crash bands per lane; partitions are global until Heal.
	down := map[sim.NodeID]int64{}
	var netSince int64 = -1
	var netNote string
	var lastHeal int64 = -1
	var msgs []arrow
	total := 0
	for _, e := range evs {
		switch e.Kind {
		case "log":
			if note, ok := strings.CutPrefix(e.Note, "role="); ok {
				closeRole(e.Node, e.T)
				class := "follower"
				if strings.HasPrefix(note, "leader") {
					class = "leader"
				} else if strings.HasPrefix(note, "candidate") {
					class = "candidate"
				}
				cur[e.Node] = roleAt{e.T, class, "n" + fmt.Sprint(e.Node) + " " + note}
			}
		case "crash", "failstop":
			closeRole(e.Node, e.T)
			down[e.Node] = e.T
		case "restart", "start":
			if t, ok := down[e.Node]; ok {
				if t <= to && e.T >= from {
					p.Bands = append(p.Bands, rect{X: x(t), Y: y[e.Node] - 18, W: x(e.T) - x(t), H: 36, Class: "crash",
						Title: fmt.Sprintf("n%d down %s..%s", e.Node, time.Duration(t), time.Duration(e.T))})
				}
				delete(down, e.Node)
			}
		case "fault":
			kind := faultKind(e.Msg)
			switch kind {
			case "Partition", "Isolate", "OneWay", "Partial":
				if netSince < 0 {
					netSince, netNote = e.T, e.Msg
				} else {
					netNote += "; " + e.Msg
				}
			case "Heal":
				if netSince >= 0 && netSince <= to && e.T >= from {
					p.Bands = append(p.Bands, rect{X: x(netSince), Y: 20, W: x(e.T) - x(netSince), H: p.Height - 50, Class: "net", Title: netNote})
				}
				netSince, lastHeal = -1, e.T
			case "EIO", "BitFlip", "Misdirect", "ClockJump", "Clog", "SetLoss":
				if in(e.T) {
					yy := 18.0
					if e.Node != 0 {
						yy = y[e.Node]
					}
					p.Marks = append(p.Marks, mark{X: x(e.T), Y: yy, Class: "disk", Title: e.Msg})
				}
			}
		case "deliver", "lost":
			if !in(e.T) && !in(e.Sent) {
				continue
			}
			total++
			a := arrow{X1: x(e.Sent), Y1: y[e.From], X2: x(e.T), Y2: y[e.To], Class: "msg",
				Title: fmt.Sprintf("%s n%d->n%d %s", time.Duration(e.T), e.From, e.To, e.Msg)}
			if e.Kind == "lost" {
				a.Class = "dropped"
			} else if lastHeal >= 0 && e.Sent < lastHeal && e.T >= lastHeal {
				a.Class = "late"
			}
			if e.From >= sim.ClientBase || e.To >= sim.ClientBase {
				a.Class += " client"
			}
			msgs = append(msgs, a)
		case "drop":
			if !in(e.T) {
				continue
			}
			total++
			dir := 12.0
			if y[e.To] < y[e.From] {
				dir = -12
			}
			msgs = append(msgs, arrow{X1: x(e.T), Y1: y[e.From], X2: x(e.T) + 6, Y2: y[e.From] + dir, Class: "dropped",
				Title: fmt.Sprintf("%s n%d->n%d %s (%s)", time.Duration(e.T), e.From, e.To, e.Msg, e.Note)})
		}
	}
	for id := range cur {
		closeRole(id, to)
	}
	if netSince >= 0 && netSince <= to {
		p.Bands = append(p.Bands, rect{X: x(netSince), Y: 20, W: x(to) - x(netSince), H: p.Height - 50, Class: "net", Title: netNote})
	}
	for id, t := range down {
		if t <= to {
			p.Bands = append(p.Bands, rect{X: x(t), Y: y[id] - 18, W: x(to) - x(t), H: 36, Class: "crash", Title: fmt.Sprintf("n%d down", id)})
		}
	}
	if len(msgs) > maxMessages {
		msgs = msgs[len(msgs)-maxMessages:]
	}
	p.Arrows, p.Shown, p.Total = msgs, len(msgs), total
	if failAt > 0 && in(failAt) {
		p.Fail = &mark{X: x(failAt), Y: 20, Title: failMsg}
	}
	return p
}

// faultKind pulls the token kind out of a FaultToken string ("t=... Kind n1 ...").
func faultKind(s string) string {
	f := strings.Fields(s)
	if len(f) < 2 {
		return ""
	}
	return f[1]
}

var viewTmpl = template.Must(template.New("view").Parse(`<!doctype html>
<html><head><meta charset="utf-8"><title>{{.Title}}</title>
<style>
body{font:13px -apple-system,system-ui,sans-serif;margin:16px;color:#222}
h1{font-size:16px;margin:0 0 4px}
.meta{color:#666;margin-bottom:8px}
pre.fail{background:#fff0f0;border:1px solid #e99;padding:8px;white-space:pre-wrap}
.legend span{display:inline-block;margin-right:14px}
.sw{display:inline-block;width:12px;height:12px;vertical-align:middle;margin-right:4px}
svg text{font-size:11px;fill:#333}
.laneline{stroke:#ccc}
.leader{fill:#c8f0c8}.candidate{fill:#fde7b0}.follower{fill:#eef}
.crash{fill:#999;opacity:.45}.net{fill:#f7b267;opacity:.18}
.msg{stroke:#4a78c2;stroke-width:.6;opacity:.55}
.msg.client{stroke:#8a8a8a}
.dropped{stroke:#b33;stroke-width:.8;stroke-dasharray:3 2;opacity:.8}
.late{stroke:#e00;stroke-width:1.4}
.disk{fill:#7b2cbf}
.failline{stroke:#d00;stroke-width:2}
</style></head><body>
<h1>{{.Title}}</h1>
<div class="meta">window {{.From}} .. {{.To}} · {{.Shown}} of {{.Total}} messages drawn{{if .PorcupineLink}} · <a href="{{.PorcupineLink}}">Porcupine history</a>{{end}} · hover anything for details</div>
<div class="legend">
<span><i class="sw" style="background:#c8f0c8"></i>leader</span>
<span><i class="sw" style="background:#fde7b0"></i>candidate</span>
<span><i class="sw" style="background:#bbb"></i>crashed</span>
<span><i class="sw" style="background:#f7b267;opacity:.5"></i>network fault</span>
<span><i class="sw" style="background:#4a78c2"></i>message</span>
<span><i class="sw" style="background:#b33"></i>dropped</span>
<span><i class="sw" style="background:#e00"></i>delivered after heal</span>
<span><i class="sw" style="background:#7b2cbf"></i>disk/clock fault</span>
</div>
{{if .FailMsg}}<pre class="fail">{{.FailMsg}}</pre>{{end}}
<svg width="{{.Width}}" height="{{.Height}}" xmlns="http://www.w3.org/2000/svg">
{{range .Bands}}<rect x="{{.X}}" y="{{.Y}}" width="{{.W}}" height="{{.H}}" class="{{.Class}}"><title>{{.Title}}</title></rect>
{{end}}{{range .Roles}}<rect x="{{.X}}" y="{{.Y}}" width="{{.W}}" height="{{.H}}" class="{{.Class}}"><title>{{.Title}}</title></rect>
{{end}}{{range .Lanes}}<line x1="70" x2="1670" y1="{{.Y}}" y2="{{.Y}}" class="laneline"/><text x="4" y="{{.Y}}" dy="4">{{.Label}}</text>
{{end}}{{range .Arrows}}<line x1="{{.X1}}" y1="{{.Y1}}" x2="{{.X2}}" y2="{{.Y2}}" class="{{.Class}}"><title>{{.Title}}</title></line>
{{end}}{{range .Marks}}<circle cx="{{.X}}" cy="{{.Y}}" r="5" class="{{.Class}}"><title>{{.Title}}</title></circle>
{{end}}{{range .Ticks}}<text x="{{.X}}" y="{{.Y}}" text-anchor="middle">{{.Title}}</text>
{{end}}{{with .Fail}}<line x1="{{.X}}" x2="{{.X}}" y1="{{.Y}}" y2="2000" class="failline"><title>{{.Title}}</title></line><text x="{{.X}}" y="14" text-anchor="middle" fill="#d00">FAIL</text>
{{end}}</svg>
</body></html>
`))

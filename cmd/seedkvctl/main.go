// Command seedkvctl talks to a seedkv cluster.
//
//	seedkvctl [--endpoints h1:7001,...] [-o json] put <k> <v>
//	seedkvctl get <k> [--mode stale|lease]
//	seedkvctl del <k>
//	seedkvctl cas <k> <expect|--absent> <new>
//	seedkvctl scan <start> [<end>] [--limit 100]
//	seedkvctl cluster status
//	seedkvctl member list | add <id> <peer-addr> | promote <id> | remove <id> | replace <id> <peer-addr>
//	seedkvctl bench [--ops 10000] [--conc 16] [--mix 50r50w]
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"text/tabwriter"
	"time"

	"github.com/harisaisundhar/seedkv/client"
)

var version = "dev"

type globals struct {
	endpoints string
	output    string
	timeout   time.Duration
	ca, cert  string
	key       string
}

func main() {
	g := globals{}
	fs := flag.NewFlagSet("seedkvctl", flag.ExitOnError)
	fs.StringVar(&g.endpoints, "endpoints", envOr("SEEDKV_ENDPOINTS", "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"), "comma-separated client addresses (env SEEDKV_ENDPOINTS)")
	fs.StringVar(&g.output, "o", "text", "output: text or json")
	fs.DurationVar(&g.timeout, "timeout", 10*time.Second, "per-command timeout")
	fs.StringVar(&g.ca, "tls-ca", "", "CA bundle for mTLS")
	fs.StringVar(&g.cert, "tls-cert", "", "client certificate for mTLS")
	fs.StringVar(&g.key, "tls-key", "", "client key for mTLS")
	fs.Usage = usage
	fs.Parse(os.Args[1:])
	args := fs.Args()
	if len(args) == 0 {
		usage()
		os.Exit(2)
	}
	if args[0] == "version" {
		fmt.Println("seedkvctl", version)
		return
	}
	if err := run(g, args); err != nil {
		fmt.Fprintln(os.Stderr, "seedkvctl:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `usage: seedkvctl [--endpoints h1:7001,...] [-o json] [--tls-ca ca.pem --tls-cert c.pem --tls-key k.pem] <command>

  put <key> <value>                  write a value (exactly-once)
  get <key> [--mode stale|lease]     read a value (linearizable by default)
  del <key>                          delete a key
  cas <key> <expect|--absent> <new>  compare-and-swap
  scan <start> [<end>] [--limit N]   list keys in [start, end)
  cluster status                     every endpoint's view of the cluster
  member list                        the configuration, as the leader sees it
  member add <id> <peer-addr>        add a node (started with --join) as a learner
  member promote <id>                make a caught-up learner a voter
  member remove <id>                 remove a node
  member replace <id> <peer-addr>    remove a node, then re-add it as a fresh learner and promote it
  bench [--ops N] [--conc N] [--mix 50r50w]   quick smoke load (YCSB is the real benchmark)
  version
`)
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func run(g globals, args []string) error {
	cfg := client.Config{Endpoints: strings.Split(g.endpoints, ",")}
	if g.ca != "" || g.cert != "" || g.key != "" {
		t, err := clientTLS(g.ca, g.cert, g.key)
		if err != nil {
			return err
		}
		cfg.TLS = t
	}
	c, err := client.New(cfg)
	if err != nil {
		return err
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), g.timeout)
	defer cancel()
	out := printer{json: g.output == "json"}

	cmd, rest := args[0], args[1:]
	switch cmd {
	case "put":
		if len(rest) != 2 {
			return errors.New("usage: put <key> <value>")
		}
		ver, err := c.Put(ctx, []byte(rest[0]), []byte(rest[1]))
		if err != nil {
			return err
		}
		return out.print(map[string]any{"key": rest[0], "version": ver}, fmt.Sprintf("OK (version %d)", ver))
	case "get":
		f := flag.NewFlagSet("get", flag.ExitOnError)
		mode := f.String("mode", "linearizable", "linearizable, lease or stale")
		f.Parse(flagsLast(rest))
		if f.NArg() != 1 {
			return errors.New("usage: get <key> [--mode stale|lease]")
		}
		m := map[string]client.ReadMode{"linearizable": client.Linearizable, "lease": client.Lease, "stale": client.Stale}
		rm, ok := m[*mode]
		if !ok {
			return fmt.Errorf("--mode %q: want linearizable, lease or stale", *mode)
		}
		it, err := c.GetItem(ctx, []byte(f.Arg(0)), client.WithReadMode(rm))
		if errors.Is(err, client.ErrNotFound) {
			out.print(map[string]any{"key": f.Arg(0), "found": false}, "(not found)")
			os.Exit(3)
		}
		if err != nil {
			return err
		}
		return out.print(map[string]any{"key": f.Arg(0), "found": true, "value": string(it.Value), "version": it.Version}, string(it.Value))
	case "del", "delete":
		if len(rest) != 1 {
			return errors.New("usage: del <key>")
		}
		if err := c.Delete(ctx, []byte(rest[0])); err != nil {
			return err
		}
		return out.print(map[string]any{"key": rest[0], "deleted": true}, "OK")
	case "cas":
		if len(rest) != 3 {
			return errors.New("usage: cas <key> <expect|--absent> <new>")
		}
		var expect []byte = client.Absent
		if rest[1] != "--absent" {
			expect = []byte(rest[1])
		}
		ok, cur, err := c.CAS(ctx, []byte(rest[0]), expect, []byte(rest[2]))
		if err != nil {
			return err
		}
		text := "OK"
		if !ok {
			text = fmt.Sprintf("FAILED: current value is %q", cur)
		}
		if err := out.print(map[string]any{"key": rest[0], "ok": ok, "current": string(cur)}, text); err != nil {
			return err
		}
		if !ok {
			os.Exit(4)
		}
		return nil
	case "scan":
		f := flag.NewFlagSet("scan", flag.ExitOnError)
		limit := f.Int("limit", 100, "max pairs (0 = no limit)")
		f.Parse(flagsLast(rest))
		if f.NArg() < 1 || f.NArg() > 2 {
			return errors.New("usage: scan <start> [<end>] [--limit N]")
		}
		var end []byte
		if f.NArg() == 2 {
			end = []byte(f.Arg(1))
		}
		it := c.Scan(ctx, []byte(f.Arg(0)), end)
		var rows []map[string]any
		tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		n := 0
		for (*limit == 0 || n < *limit) && it.Next() {
			n++
			kv := it.Item()
			if out.json {
				rows = append(rows, map[string]any{"key": string(kv.Key), "value": string(kv.Value), "version": kv.Version})
			} else {
				fmt.Fprintf(tw, "%s\t%s\t(v%d)\n", kv.Key, kv.Value, kv.Version)
			}
		}
		if err := it.Err(); err != nil {
			return err
		}
		if out.json {
			return out.print(rows, "")
		}
		return tw.Flush()
	case "cluster":
		if len(rest) != 1 || rest[0] != "status" {
			return errors.New("usage: cluster status")
		}
		sts := c.Statuses(ctx)
		if out.json {
			return out.print(sts, "")
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "ENDPOINT\tID\tROLE\tTERM\tLEADER\tCOMMIT\tAPPLIED\tCHECKPOINT\tERROR")
		for _, s := range sts {
			fmt.Fprintf(tw, "%s\t%d\t%s\t%d\t%d\t%d\t%d\t%d\t%s\n", s.Endpoint, s.ID, s.Role, s.Term, s.Leader, s.Commit, s.Applied, s.Checkpoint, s.Err)
		}
		return tw.Flush()
	case "member":
		return member(ctx, c, out, rest)
	case "bench":
		return bench(c, out, rest)
	}
	usage()
	return fmt.Errorf("unknown command %q", cmd)
}

func member(ctx context.Context, c *client.Client, out printer, rest []string) error {
	if len(rest) == 0 {
		return errors.New("usage: member list|add|promote|remove|replace")
	}
	id := func(s string) (uint64, error) {
		v, err := strconv.ParseUint(s, 10, 64)
		if err != nil || v == 0 {
			return 0, fmt.Errorf("bad node id %q", s)
		}
		return v, nil
	}
	var ms []client.Member
	var err error
	switch rest[0] {
	case "list":
		ms, err = c.Members(ctx)
	case "add":
		if len(rest) != 3 {
			return errors.New("usage: member add <id> <peer-addr>")
		}
		n, e := id(rest[1])
		if e != nil {
			return e
		}
		ms, err = c.MemberAdd(ctx, n, rest[2])
	case "promote":
		if len(rest) != 2 {
			return errors.New("usage: member promote <id>")
		}
		n, e := id(rest[1])
		if e != nil {
			return e
		}
		ms, err = promote(ctx, c, n)
	case "remove":
		if len(rest) != 2 {
			return errors.New("usage: member remove <id>")
		}
		n, e := id(rest[1])
		if e != nil {
			return e
		}
		ms, err = c.MemberRemove(ctx, n)
	case "replace":
		if len(rest) != 3 {
			return errors.New("usage: member replace <id> <peer-addr>")
		}
		n, e := id(rest[1])
		if e != nil {
			return e
		}
		if _, err = c.MemberRemove(ctx, n); err != nil {
			return fmt.Errorf("remove: %w", err)
		}
		fmt.Fprintf(os.Stderr, "removed node %d. Wipe its --data-dir and restart it with --join; waiting for it...\n", n)
		if _, err = retry(ctx, func() ([]client.Member, error) { return c.MemberAdd(ctx, n, rest[2]) }); err != nil {
			return fmt.Errorf("add: %w", err)
		}
		ms, err = promote(ctx, c, n)
	default:
		return fmt.Errorf("unknown member command %q", rest[0])
	}
	if err != nil {
		return err
	}
	if out.json {
		return out.print(ms, "")
	}
	sort.Slice(ms, func(i, j int) bool { return ms[i].ID < ms[j].ID })
	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tROLE\tPEER\tCLIENT\tMATCH")
	for _, m := range ms {
		role := "voter"
		if m.Learner {
			role = "learner"
		}
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%d\n", m.ID, role, m.PeerAddr, m.ClientAddr, m.Match)
	}
	return tw.Flush()
}

// promote retries while the learner catches up.
func promote(ctx context.Context, c *client.Client, id uint64) ([]client.Member, error) {
	return retry(ctx, func() ([]client.Member, error) { return c.MemberPromote(ctx, id) })
}

func retry(ctx context.Context, fn func() ([]client.Member, error)) ([]client.Member, error) {
	for {
		ms, err := fn()
		var e *client.Error
		if err == nil || !errors.As(err, &e) || !strings.Contains(e.Message, "refused") {
			return ms, err
		}
		select {
		case <-time.After(300 * time.Millisecond):
		case <-ctx.Done():
			return nil, err
		}
	}
}

func bench(c *client.Client, out printer, rest []string) error {
	f := flag.NewFlagSet("bench", flag.ExitOnError)
	ops := f.Int("ops", 10_000, "total operations")
	conc := f.Int("conc", 16, "concurrent workers")
	mix := f.String("mix", "50r50w", "read/write mix, like 50r50w or 95r5w")
	keys := f.Int("keys", 1000, "distinct keys")
	size := f.Int("value-size", 100, "value bytes")
	f.Parse(rest)
	var rpct, wpct int
	if _, err := fmt.Sscanf(*mix, "%dr%dw", &rpct, &wpct); err != nil || rpct+wpct != 100 {
		return fmt.Errorf("--mix %q: want like 50r50w", *mix)
	}
	val := []byte(strings.Repeat("x", *size))
	var next, errs atomic.Int64
	lat := make([][]time.Duration, *conc)
	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < *conc; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for next.Add(1) <= int64(*ops) {
				k := []byte(fmt.Sprintf("bench/%06d", rand.IntN(*keys)))
				t := time.Now()
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				var err error
				if rand.IntN(100) < rpct {
					_, err = c.Get(ctx, k)
					if errors.Is(err, client.ErrNotFound) {
						err = nil
					}
				} else {
					_, err = c.Put(ctx, k, val)
				}
				cancel()
				if err != nil {
					errs.Add(1)
				}
				lat[w] = append(lat[w], time.Since(t))
			}
		}(w)
	}
	wg.Wait()
	el := time.Since(start)
	var all []time.Duration
	for _, l := range lat {
		all = append(all, l...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	pct := func(p float64) time.Duration {
		if len(all) == 0 {
			return 0
		}
		return all[min(len(all)-1, int(p*float64(len(all))))]
	}
	res := map[string]any{"ops": len(all), "errors": errs.Load(), "seconds": el.Seconds(),
		"ops_per_sec": float64(len(all)) / el.Seconds(), "p50_ms": ms(pct(.5)), "p99_ms": ms(pct(.99)), "p999_ms": ms(pct(.999)),
		"conc": *conc, "mix": *mix, "note": "smoke test only; use bench/ (YCSB) for real numbers"}
	return out.print(res, fmt.Sprintf("%d ops in %.1fs: %.0f ops/s, p50 %.2fms p99 %.2fms p99.9 %.2fms, %d errors (smoke test; YCSB is the real benchmark)",
		len(all), el.Seconds(), res["ops_per_sec"], ms(pct(.5)), ms(pct(.99)), ms(pct(.999)), errs.Load()))
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// flagsLast lets flags follow positional args ("get k --mode stale").
func flagsLast(args []string) []string {
	var flags, pos []string
	for i := 0; i < len(args); i++ {
		if strings.HasPrefix(args[i], "-") {
			flags = append(flags, args[i])
			if !strings.Contains(args[i], "=") && i+1 < len(args) {
				flags = append(flags, args[i+1])
				i++
			}
		} else {
			pos = append(pos, args[i])
		}
	}
	return append(flags, pos...)
}

type printer struct{ json bool }

func (p printer) print(v any, text string) error {
	if p.json {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(v)
	}
	if text != "" {
		fmt.Println(text)
	}
	return nil
}

func clientTLS(ca, cert, key string) (*tls.Config, error) {
	if ca == "" || cert == "" || key == "" {
		return nil, errors.New("mTLS needs all of --tls-ca, --tls-cert and --tls-key")
	}
	b, err := os.ReadFile(ca)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(b) {
		return nil, fmt.Errorf("%s: no certificates", ca)
	}
	kp, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		return nil, err
	}
	return &tls.Config{Certificates: []tls.Certificate{kp}, RootCAs: pool, MinVersion: tls.VersionTLS13}, nil
}

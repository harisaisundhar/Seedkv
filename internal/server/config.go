// Package server is the production driver: the same replica core the
// simulator runs, behind gRPC, with a real disk, clock and network. It makes
// no consensus decisions; those live in internal/raft, where the sim sees them.
package server

import (
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Read modes for LINEARIZABLE requests.
const (
	ReadIndex = "readindex" // confirm leadership with a heartbeat round (default)
	ReadLease = "lease"     // serve inside the leader lease; needs bounded clock drift
	ReadLog   = "log"       // propose a no-op and answer after it applies (benchmark baseline)
)

// Config is one node. The same flags work on every node (rqlite style).
type Config struct {
	ID         uint64
	DataDir    string
	ClientAddr string // gRPC client API listen address
	PeerAddr   string // gRPC peer transport listen address
	AdminAddr  string // HTTP: /livez /readyz /status /metrics /debug/pprof
	// AdvertiseClient is the client address other nodes hand out in
	// not-leader redirects. It defaults to ClientAddr.
	AdvertiseClient string

	// InitialCluster maps node id to peer address. Without Join it is the
	// bootstrap voter set and must contain ID. With Join it lists the
	// running members to contact; this node waits to be added as a learner.
	InitialCluster map[uint64]string
	Join           bool

	ReadMode        string
	Engine          string // v1 (memory) or v2 (LSM). Empty means v1.
	LeaseDriftPPM   int
	Tick            time.Duration
	ElectionTicks   int
	HeartbeatTicks  int
	SnapshotEntries uint64
	MaxRequestBytes int
	SessionTTL      time.Duration

	// ServerTLS secures the client and peer listeners, PeerTLS the dials to
	// peers. Both nil means plaintext.
	ServerTLS *tls.Config
	PeerTLS   *tls.Config

	Log *slog.Logger
}

func (c *Config) setDefaults() {
	if c.AdvertiseClient == "" {
		c.AdvertiseClient = c.ClientAddr
	}
	if c.ReadMode == "" {
		c.ReadMode = ReadIndex
	}
	if c.LeaseDriftPPM == 0 {
		c.LeaseDriftPPM = 500
	}
	if c.Tick == 0 {
		c.Tick = 100 * time.Millisecond
	}
	if c.ElectionTicks == 0 {
		c.ElectionTicks = 10
	}
	if c.HeartbeatTicks == 0 {
		c.HeartbeatTicks = 1
	}
	if c.SnapshotEntries == 0 {
		c.SnapshotEntries = 10_000
	}
	if c.MaxRequestBytes == 0 {
		c.MaxRequestBytes = 1 << 20
	}
	if c.Log == nil {
		c.Log = slog.Default()
	}
}

// Validate checks the config after defaults are applied.
func (c *Config) Validate() error {
	c.setDefaults()
	var errs []error
	if c.ID == 0 {
		errs = append(errs, errors.New("--id must be > 0"))
	}
	if c.DataDir == "" {
		errs = append(errs, errors.New("--data-dir is required"))
	}
	if c.ClientAddr == "" || c.PeerAddr == "" {
		errs = append(errs, errors.New("--client-addr and --peer-addr are required"))
	}
	if len(c.InitialCluster) == 0 {
		errs = append(errs, errors.New("--initial-cluster is required"))
	}
	if _, ok := c.InitialCluster[c.ID]; !ok && !c.Join {
		errs = append(errs, fmt.Errorf("--initial-cluster must contain --id %d (or pass --join)", c.ID))
	}
	switch c.ReadMode {
	case ReadIndex, ReadLease, ReadLog:
	default:
		errs = append(errs, fmt.Errorf("--read-mode %q: want readindex, lease or log", c.ReadMode))
	}
	switch c.Engine {
	case "", "v1", "v2":
	default:
		errs = append(errs, fmt.Errorf("--engine %q: want v1 or v2", c.Engine))
	}
	if c.ElectionTicks <= c.HeartbeatTicks {
		errs = append(errs, errors.New("--election-ticks must be greater than --heartbeat-ticks"))
	}
	return errors.Join(errs...)
}

// voters is the bootstrap voter set: the initial cluster, minus this node
// when it is joining.
func (c *Config) voters() []uint64 {
	var ids []uint64
	for id := range c.InitialCluster {
		if !c.Join || id != c.ID {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// ParseCluster parses "1=host1:7101,2=host2:7101".
func ParseCluster(s string) (map[uint64]string, error) {
	out := map[uint64]string{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		id, err := strconv.ParseUint(k, 10, 64)
		if !ok || err != nil || id == 0 || v == "" {
			return nil, fmt.Errorf("bad --initial-cluster entry %q (want id=host:port)", part)
		}
		if _, dup := out[id]; dup {
			return nil, fmt.Errorf("--initial-cluster lists id %d twice", id)
		}
		out[id] = v
	}
	return out, nil
}

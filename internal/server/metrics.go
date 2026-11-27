package server

import (
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"github.com/harisaisundhar/seedkv/vfs"
)

// metrics follow etcd's names, under seedkv_. Each server has its own
// registry, so several can run in one process (the end-to-end test).
type metrics struct {
	reg *prometheus.Registry

	hasLeader, isLeader       prometheus.Gauge
	leaderChanges             prometheus.Counter
	term, commit, applied     prometheus.Gauge
	proposalsCommitted        prometheus.Counter
	proposalsFailed           prometheus.Counter
	walFsync, checkpointFsync prometheus.Histogram
	requests                  *prometheus.CounterVec
	latency                   *prometheus.HistogramVec
	readIndexWait             prometheus.Histogram
}

func newMetrics() *metrics {
	m := &metrics{reg: prometheus.NewRegistry()}
	g := func(name, help string) prometheus.Gauge {
		return prometheus.NewGauge(prometheus.GaugeOpts{Name: name, Help: help})
	}
	c := func(name, help string) prometheus.Counter {
		return prometheus.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
	}
	h := func(name, help string) prometheus.Histogram {
		return prometheus.NewHistogram(prometheus.HistogramOpts{Name: name, Help: help,
			Buckets: prometheus.ExponentialBuckets(0.0001, 2, 16)})
	}
	m.hasLeader = g("seedkv_server_has_leader", "1 if this node knows a leader.")
	m.isLeader = g("seedkv_server_is_leader", "1 if this node is the leader.")
	m.leaderChanges = c("seedkv_server_leader_changes_total", "Leader changes seen by this node.")
	m.term = g("seedkv_raft_term", "Current Raft term.")
	m.commit = g("seedkv_raft_commit_index", "Raft commit index.")
	m.applied = g("seedkv_raft_applied_index", "Highest index applied to the state machine.")
	m.proposalsCommitted = c("seedkv_raft_proposals_committed_total", "Proposals from this node that applied.")
	m.proposalsFailed = c("seedkv_raft_proposals_failed_total", "Proposals from this node whose outcome became unknown here.")
	m.walFsync = h("seedkv_disk_wal_fsync_duration_seconds", "fsync latency of the write-ahead log.")
	m.checkpointFsync = h("seedkv_disk_checkpoint_duration_seconds", "fsync latency of checkpoint files.")
	m.readIndexWait = h("seedkv_read_index_wait_seconds", "Time from a linearizable read's start to its confirmation and apply.")
	m.requests = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "seedkv_kv_requests_total",
		Help: "Client requests by operation and gRPC code."}, []string{"op", "code"})
	m.latency = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "seedkv_kv_request_duration_seconds",
		Help: "Client request latency by operation.", Buckets: prometheus.ExponentialBuckets(0.0001, 2, 18)}, []string{"op"})
	m.reg.MustRegister(m.hasLeader, m.isLeader, m.leaderChanges, m.term, m.commit, m.applied,
		m.proposalsCommitted, m.proposalsFailed, m.walFsync, m.checkpointFsync, m.readIndexWait,
		m.requests, m.latency,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}

func (m *metrics) observe(st *Status) {
	b := func(v bool) float64 {
		if v {
			return 1
		}
		return 0
	}
	m.hasLeader.Set(b(st.Leader != 0))
	m.isLeader.Set(b(st.Leader == st.ID))
	m.term.Set(float64(st.Term))
	m.commit.Set(float64(st.Commit))
	m.applied.Set(float64(st.Applied))
}

// timedFS times every fsync, by file kind.
type timedFS struct {
	vfs.FS
	m *metrics
}

func (t timedFS) wrap(name string, f vfs.File, err error) (vfs.File, error) {
	if err != nil {
		return nil, err
	}
	var h prometheus.Histogram
	switch {
	case strings.HasPrefix(name, "wal/") || strings.Contains(name, "/wal/"):
		h = t.m.walFsync
	case strings.HasPrefix(name, "ckpt/") || strings.Contains(name, "/ckpt/"):
		h = t.m.checkpointFsync
	default:
		return f, nil
	}
	return timedFile{File: f, h: h}, nil
}

func (t timedFS) Create(name string) (vfs.File, error) {
	f, err := t.FS.Create(name)
	return t.wrap(name, f, err)
}

func (t timedFS) OpenReadWrite(name string) (vfs.File, error) {
	f, err := t.FS.OpenReadWrite(name)
	return t.wrap(name, f, err)
}

type timedFile struct {
	vfs.File
	h prometheus.Histogram
}

func (f timedFile) Sync() error {
	start := time.Now()
	err := f.File.Sync()
	f.h.Observe(time.Since(start).Seconds())
	return err
}

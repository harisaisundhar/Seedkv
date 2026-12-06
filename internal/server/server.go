package server

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/harisaisundhar/seedkv/api/seedkvpb"
	"github.com/harisaisundhar/seedkv/internal/kv"
	"github.com/harisaisundhar/seedkv/internal/raft"
	"github.com/harisaisundhar/seedkv/internal/replica"
	"github.com/harisaisundhar/seedkv/vfs/osfs"
)

// ErrRemoved means this node was removed from the cluster; it exits cleanly.
var ErrRemoved = errors.New("server: removed from the cluster")

const (
	maxGRPCMessage = 80 << 20 // a snapshot is one message, capped at 64 MiB in v0.1
	maxBatch       = 256      // proposals per group commit
	readTimeout    = 5 * time.Second
)

// Server is one seedkv node. One goroutine (loop) owns the replica, so the
// single-threaded core stays single-threaded; everything else talks to it
// over channels.
type Server struct {
	cfg Config
	rep *replica.Replica
	m   *metrics
	tr  *transport

	propc chan *proposal
	readc chan *readReq
	recvc chan raft.Message

	status      atomic.Pointer[Status]
	clientAddrs sync.Map // node id -> advertised client address (from peer stream metadata)
	ready       atomic.Bool

	// loop-owned state
	waiters   map[uint64]*waiter
	reads     []*pendingRead
	lastStamp int64
	member    bool
	leader    uint64
}

type proposal struct {
	cmd   kv.Command
	conf  *raft.ConfChange
	read  *readReq // a ReadLog read: answered when its no-op applies
	start time.Time
	resc  chan propResult
}

type propResult struct {
	res   kv.Result
	index uint64
	err   error
}

type waiter struct {
	p    *proposal
	data []byte
}

type readReq struct {
	key, start, end []byte
	scan            bool
	limit           int
	stale           bool
	start0          time.Time
	resc            chan readResult
}

type readResult struct {
	value   []byte
	version uint64
	found   bool
	kvs     []kv.Pair
	next    []byte
	index   uint64
	err     error
}

type pendingRead struct {
	id    uint64
	req   *readReq
	since time.Time
}

// notLeaderError carries the leader's client address for the redirect trailer.
type notLeaderError struct{ addr string }

func (e notLeaderError) Error() string { return "not leader" }

// errUnknown means the outcome is unknown here; retrying with the same
// (client_id, seq) is safe.
var errUnknown = errors.New("outcome unknown; retry with the same sequence number")

// errBusy means the leader refused a membership change right now.
var errBusy = errors.New("membership change refused: another is in flight, the leader has not committed in its term yet, or the learner is not caught up (retry shortly)")

// Status is the published view of the node, refreshed after every loop step.
type Status struct {
	ID         uint64                   `json:"id"`
	Role       string                   `json:"role"`
	Term       uint64                   `json:"term"`
	Leader     uint64                   `json:"leader"`
	LeaderAddr string                   `json:"leader_addr,omitempty"`
	Commit     uint64                   `json:"commit"`
	Applied    uint64                   `json:"applied"`
	Checkpoint uint64                   `json:"checkpoint"`
	FirstIndex uint64                   `json:"first_index"`
	LastIndex  uint64                   `json:"last_index"`
	Voters     []uint64                 `json:"voters"`
	Learners   []uint64                 `json:"learners"`
	Progress   map[uint64]raft.Progress `json:"progress,omitempty"`
	Peers      map[uint64]string        `json:"peers"`
	Segments   int                      `json:"segments"`
	LogBytes   int64                    `json:"log_bytes"`
	Err        string                   `json:"error,omitempty"`
}

// New opens the node's data directory and recovers its state.
func New(cfg Config) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	s := &Server{
		cfg:     cfg,
		m:       newMetrics(),
		propc:   make(chan *proposal, 4096),
		readc:   make(chan *readReq, 4096),
		recvc:   make(chan raft.Message, 4096),
		waiters: map[uint64]*waiter{},
	}
	fs := timedFS{FS: osfs.New(cfg.DataDir), m: s.m}
	if err := fs.MkdirAll("."); err != nil {
		return nil, err
	}
	rep, err := replica.Open(replica.Options{
		ID:             cfg.ID,
		Peers:          cfg.voters(),
		FS:             fs,
		Dir:            ".",
		Rand:           rand.IntN,
		EngineRand:     rand.Uint32,
		Engine:         cfg.Engine,
		SnapAfter:      cfg.SnapshotEntries,
		SessionTTL:     cfg.SessionTTL.Milliseconds(),
		ElectionTicks:  cfg.ElectionTicks,
		HeartbeatTicks: cfg.HeartbeatTicks,
		LeaseReads:     cfg.ReadMode == ReadLease,
		MaxDriftPPM:    cfg.LeaseDriftPPM,
	})
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", cfg.DataDir, err)
	}
	if r := rep.Report; r.TornTailTruncatedBytes > 0 || r.RemovedSegments > 0 {
		cfg.Log.Warn("recovered the log", "torn_bytes", r.TornTailTruncatedBytes, "removed_segments", r.RemovedSegments)
	}
	s.rep = rep
	s.tr = newTransport(cfg.ID, cfg.AdvertiseClient, cfg.PeerTLS, cfg.Log)
	s.publish(nil)
	return s, nil
}

// Status is the latest published node view. Safe from any goroutine.
func (s *Server) Status() Status { return *s.status.Load() }

// Run serves until ctx is canceled (returns nil), the node is removed
// (ErrRemoved) or storage fails (fail-stop: the error).
func (s *Server) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	opts := []grpc.ServerOption{grpc.MaxRecvMsgSize(maxGRPCMessage), grpc.MaxSendMsgSize(maxGRPCMessage)}
	if s.cfg.ServerTLS != nil {
		opts = append(opts, grpc.Creds(credentials.NewTLS(s.cfg.ServerTLS)))
	}
	clientSrv, peerSrv := grpc.NewServer(opts...), grpc.NewServer(opts...)
	seedkvpb.RegisterKVServer(clientSrv, kvService{s: s})
	seedkvpb.RegisterSessionServer(clientSrv, sessionService{s: s})
	seedkvpb.RegisterClusterServer(clientSrv, clusterService{s: s})
	seedkvpb.RegisterRaftServer(peerSrv, raftService{s: s})

	cl, err := net.Listen("tcp", s.cfg.ClientAddr)
	if err != nil {
		return err
	}
	pl, err := net.Listen("tcp", s.cfg.PeerAddr)
	if err != nil {
		cl.Close()
		return err
	}
	var admin *http.Server
	var al net.Listener
	if s.cfg.AdminAddr != "" {
		if al, err = net.Listen("tcp", s.cfg.AdminAddr); err != nil {
			cl.Close()
			pl.Close()
			return err
		}
		admin = &http.Server{Handler: s.adminHandler(), ReadHeaderTimeout: 5 * time.Second}
	}
	s.tr.start(ctx)
	s.tr.setAddrs(s.peers())

	errc := make(chan error, 4)
	go func() { errc <- serveErr(clientSrv.Serve(cl)) }()
	go func() { errc <- serveErr(peerSrv.Serve(pl)) }()
	if admin != nil {
		go func() { errc <- serveErr(admin.Serve(al)) }()
	}
	// Snapshot the recovered membership before the loop takes ownership.
	startupVoters := s.rep.Voters()
	loopc := make(chan error, 1)
	go func() { loopc <- s.loop(ctx) }()
	s.ready.Store(true)
	s.cfg.Log.Info("seedkv node up", "id", s.cfg.ID, "client", cl.Addr().String(), "peer", pl.Addr().String(),
		"admin", s.cfg.AdminAddr, "read_mode", s.cfg.ReadMode, "engine", s.cfg.Engine, "voters", startupVoters)

	var runErr error
	select {
	case runErr = <-loopc:
	case runErr = <-errc:
		cancel()
		<-loopc
	case <-ctx.Done():
		runErr = <-loopc
	}
	s.ready.Store(false)
	s.cfg.Log.Info("shutting down", "id", s.cfg.ID, "applied", s.rep.Applied(), "err", runErr)
	stopped := make(chan struct{})
	go func() {
		clientSrv.GracefulStop()
		peerSrv.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		clientSrv.Stop()
		peerSrv.Stop()
	}
	if admin != nil {
		sctx, scancel := context.WithTimeout(context.Background(), time.Second)
		admin.Shutdown(sctx)
		scancel()
	}
	s.tr.stop()
	if err := s.rep.Close(); err != nil && runErr == nil {
		runErr = err
	}
	return runErr
}

func serveErr(err error) error {
	if err == nil || errors.Is(err, grpc.ErrServerStopped) || errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// loop is the only goroutine that touches the replica.
func (s *Server) loop(ctx context.Context) error {
	t := time.NewTicker(s.cfg.Tick)
	defer t.Stop()
	defer s.failAll(errors.New("server stopping"))
	for {
		var msgs []raft.Message
		var err error
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			msgs, err = s.rep.Tick()
		case m := <-s.recvc:
			msgs, err = s.rep.StepBatch(s.queued(m))
		case p := <-s.propc:
			msgs, err = s.propose(p)
		case r := <-s.readc:
			msgs, err = s.startRead(r)
		}
		if err != nil {
			s.publish(err)
			s.cfg.Log.Error("storage failed; stopping (fail-stop)", "err", err)
			return err
		}
		s.tr.send(msgs)
		s.resolve()
		s.publish(nil)
		inConf := slices.Contains(s.rep.Voters(), s.cfg.ID) || slices.Contains(s.rep.Learners(), s.cfg.ID)
		if inConf {
			s.member = true
		} else if s.member {
			s.cfg.Log.Warn("removed from the cluster; exiting")
			return ErrRemoved
		}
	}
}

// queued returns first plus every peer message already waiting, so one fsync
// covers them all.
func (s *Server) queued(first raft.Message) []raft.Message {
	ms := []raft.Message{first}
	for len(ms) < maxBatch {
		select {
		case m := <-s.recvc:
			ms = append(ms, m)
		default:
			return ms
		}
	}
	return ms
}

// propose handles one proposal plus whatever else is queued: one log write
// and one fsync for the whole batch.
func (s *Server) propose(first *proposal) ([]raft.Message, error) {
	if s.rep.Role() != raft.Leader {
		s.reject(first)
		return nil, nil
	}
	if first.conf != nil {
		idx, msgs, ok, err := s.rep.ProposeConf(*first.conf)
		if !ok {
			first.resc <- propResult{err: errBusy}
			return msgs, err
		}
		s.waiters[idx] = &waiter{p: first, data: first.conf.Encode()}
		return msgs, err
	}
	batch := []*proposal{first}
	for len(batch) < maxBatch {
		select {
		case p := <-s.propc:
			if p.conf != nil {
				// Membership changes go alone; put it back for the next turn.
				go func() { s.propc <- p }()
				goto full
			}
			batch = append(batch, p)
			continue
		default:
		}
		break
	}
full:
	now := time.Now().UnixMilli()
	if now < s.lastStamp {
		now = s.lastStamp // the leader's stamps never go backwards
	}
	s.lastStamp = now
	datas := make([][]byte, 0, len(batch))
	keep := batch[:0]
	for _, p := range batch {
		p.cmd.LeaderTimeUnixMs = now
		d, err := kv.Encode(p.cmd)
		if err != nil {
			p.resc <- propResult{err: err}
			continue
		}
		datas = append(datas, d)
		keep = append(keep, p)
	}
	if len(datas) == 0 {
		return nil, nil
	}
	idx, msgs, ok, err := s.rep.ProposeBatch(datas)
	for i, p := range keep {
		if !ok || i >= len(idx) {
			s.reject(p)
			continue
		}
		s.waiters[idx[i]] = &waiter{p: p, data: datas[i]}
	}
	return msgs, err
}

func (s *Server) reject(p *proposal) {
	err := s.notLeader()
	if p.read != nil {
		p.read.resc <- readResult{err: err}
		return
	}
	p.resc <- propResult{err: err}
}

func (s *Server) notLeader() error {
	return notLeaderError{addr: s.clientAddr(s.rep.Leader())}
}

func (s *Server) clientAddr(id uint64) string {
	if id == 0 {
		return ""
	}
	if id == s.cfg.ID {
		return s.cfg.AdvertiseClient
	}
	if v, ok := s.clientAddrs.Load(id); ok {
		return v.(string)
	}
	return ""
}

func (s *Server) startRead(r *readReq) ([]raft.Message, error) {
	if r.stale {
		r.resc <- s.serveRead(r, s.rep.Applied())
		return nil, nil
	}
	if s.rep.Role() != raft.Leader {
		r.resc <- readResult{err: s.notLeader()}
		return nil, nil
	}
	if s.cfg.ReadMode == ReadLog {
		return s.propose(&proposal{cmd: kv.Command{Kind: kv.Noop}, read: r, start: r.start0})
	}
	id, msgs, ok, err := s.rep.StartRead()
	if !ok {
		r.resc <- readResult{err: errUnknown}
		return msgs, err
	}
	s.reads = append(s.reads, &pendingRead{id: id, req: r, since: time.Now()})
	return msgs, err
}

func (s *Server) serveRead(r *readReq, at uint64) readResult {
	if r.scan {
		kvs, next := s.rep.Scan(r.start, r.end, r.limit)
		return readResult{kvs: kvs, next: next, index: at}
	}
	v, ver, ok := s.rep.Get(r.key)
	return readResult{value: v, version: ver, found: ok, index: at}
}

// resolve answers every proposal and read whose outcome is now known.
func (s *Server) resolve() {
	if len(s.waiters) > 0 {
		idx := make([]uint64, 0, len(s.waiters))
		for i := range s.waiters {
			idx = append(idx, i)
		}
		sort.Slice(idx, func(a, b int) bool { return idx[a] < idx[b] })
		for _, i := range idx {
			w := s.waiters[i]
			done, failed, res := s.rep.State(i, w.data)
			if !done && !failed {
				continue
			}
			delete(s.waiters, i)
			if failed {
				s.m.proposalsFailed.Inc()
				if w.p.read != nil {
					w.p.read.resc <- readResult{err: errUnknown}
				} else {
					w.p.resc <- propResult{err: errUnknown}
				}
				continue
			}
			s.m.proposalsCommitted.Inc()
			if w.p.read != nil {
				w.p.read.resc <- s.serveRead(w.p.read, i)
				continue
			}
			w.p.resc <- propResult{res: res, index: i}
		}
	}
	if len(s.reads) == 0 {
		return
	}
	keep := s.reads[:0]
	for _, rd := range s.reads {
		at, ok := s.rep.ReadAt(rd.id)
		switch {
		case s.rep.Role() != raft.Leader:
			s.rep.EndRead(rd.id)
			rd.req.resc <- readResult{err: s.notLeader()}
		case ok && s.rep.Applied() >= at:
			s.rep.EndRead(rd.id)
			s.m.readIndexWait.Observe(time.Since(rd.since).Seconds())
			rd.req.resc <- s.serveRead(rd.req, at)
		case time.Since(rd.since) > readTimeout:
			s.rep.EndRead(rd.id)
			rd.req.resc <- readResult{err: errUnknown}
		default:
			keep = append(keep, rd)
		}
	}
	s.reads = keep
}

// failAll answers everything still waiting when the loop exits.
func (s *Server) failAll(err error) {
	for i, w := range s.waiters {
		delete(s.waiters, i)
		if w.p.read != nil {
			w.p.read.resc <- readResult{err: err}
		} else {
			w.p.resc <- propResult{err: err}
		}
	}
	for _, rd := range s.reads {
		rd.req.resc <- readResult{err: err}
	}
	s.reads = nil
}

// peers is every known peer address: the initial cluster, overridden by the
// replicated member list.
func (s *Server) peers() map[uint64]string {
	out := map[uint64]string{}
	for id, a := range s.cfg.InitialCluster {
		out[id] = a
	}
	for id, a := range s.rep.Members() {
		out[id] = a
	}
	delete(out, s.cfg.ID)
	return out
}

func (s *Server) publish(failure error) {
	st := &Status{
		ID: s.cfg.ID, Role: roleName(s.rep.Role()), Term: s.rep.Term(), Leader: s.rep.Leader(),
		Commit: s.rep.Commit(), Applied: s.rep.Applied(), Checkpoint: s.rep.Checkpoint(),
		FirstIndex: s.rep.FirstIndex(), LastIndex: s.rep.LastIndex(),
		Voters: s.rep.Voters(), Learners: s.rep.Learners(), Peers: s.peers(),
	}
	st.LeaderAddr = s.clientAddr(st.Leader)
	if s.rep.Role() == raft.Leader {
		st.Progress = s.rep.Progress()
	}
	st.Segments, st.LogBytes = s.rep.Segments()
	if failure != nil {
		st.Err = failure.Error()
	} else if prev := s.status.Load(); prev != nil {
		st.Err = prev.Err
	}
	if prev := s.status.Load(); prev == nil || !peersEqual(prev.Peers, st.Peers) {
		if s.tr != nil {
			s.tr.setAddrs(st.Peers)
		}
	}
	if st.Leader != s.leader {
		if st.Leader != 0 {
			s.m.leaderChanges.Inc()
		}
		s.leader = st.Leader
	}
	s.m.observe(st)
	s.status.Store(st)
}

func peersEqual(a, b map[uint64]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

func roleName(r uint8) string {
	switch r {
	case raft.Leader:
		return "leader"
	case raft.Candidate:
		return "candidate"
	}
	return "follower"
}

// submit hands a write to the loop and waits for its outcome.
func (s *Server) submit(ctx context.Context, p *proposal) (propResult, error) {
	if !s.ready.Load() {
		return propResult{}, errUnknown
	}
	p.start, p.resc = time.Now(), make(chan propResult, 1)
	select {
	case s.propc <- p:
	case <-ctx.Done():
		return propResult{}, ctx.Err()
	}
	select {
	case r := <-p.resc:
		return r, r.err
	case <-ctx.Done():
		return propResult{}, ctx.Err()
	}
}

// read hands a read to the loop and waits for it.
func (s *Server) read(ctx context.Context, r *readReq) (readResult, error) {
	if !s.ready.Load() {
		return readResult{}, errUnknown
	}
	r.start0, r.resc = time.Now(), make(chan readResult, 1)
	select {
	case s.readc <- r:
	case <-ctx.Done():
		return readResult{}, ctx.Err()
	}
	select {
	case res := <-r.resc:
		return res, res.err
	case <-ctx.Done():
		return readResult{}, ctx.Err()
	}
}

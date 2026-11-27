package server

import (
	"context"
	"crypto/tls"
	"io"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/harisaisundhar/seedkv/api/seedkvpb"
	"github.com/harisaisundhar/seedkv/internal/raft"
)

// FastReconnect caps gRPC's reconnect backoff at 1s (its default grows to
// 120s), so a restarted peer rejoins within a heartbeat or two.
var FastReconnect = grpc.ConnectParams{
	Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
	MinConnectTimeout: time.Second,
}

const (
	mdFrom       = "seedkv-from"
	mdClientAddr = "seedkv-client-addr"
	peerQueue    = 4096
)

// transport keeps one outbound gRPC stream per peer. A full queue or a
// broken stream drops messages: Raft retries everything it needs.
type transport struct {
	id         uint64
	clientAddr string
	tls        *tls.Config
	log        *slog.Logger

	mu    sync.Mutex
	ctx   context.Context
	peers map[uint64]*peer
	addrs map[uint64]string
}

type peer struct {
	ch     chan *seedkvpb.RaftMessage
	cancel context.CancelFunc
}

func newTransport(id uint64, clientAddr string, tlsConf *tls.Config, log *slog.Logger) *transport {
	return &transport{id: id, clientAddr: clientAddr, tls: tlsConf, log: log,
		peers: map[uint64]*peer{}, addrs: map[uint64]string{}}
}

func (t *transport) start(ctx context.Context) {
	t.mu.Lock()
	t.ctx = ctx
	t.mu.Unlock()
}

func (t *transport) stop() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for id, p := range t.peers {
		p.cancel()
		delete(t.peers, id)
	}
}

// setAddrs updates peer addresses; a peer whose address changed or went
// away gets a fresh stream.
func (t *transport) setAddrs(addrs map[uint64]string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for id, p := range t.peers {
		if a, ok := addrs[id]; !ok || a != t.addrs[id] {
			p.cancel()
			delete(t.peers, id)
		}
	}
	t.addrs = map[uint64]string{}
	for id, a := range addrs {
		t.addrs[id] = a
	}
}

func (t *transport) send(msgs []raft.Message) {
	for _, m := range msgs {
		p := t.peer(m.To)
		if p == nil {
			continue
		}
		select {
		case p.ch <- toPB(m):
		default: // queue full: drop, Raft retries
		}
	}
}

func (t *transport) peer(id uint64) *peer {
	t.mu.Lock()
	defer t.mu.Unlock()
	if p, ok := t.peers[id]; ok {
		return p
	}
	addr, ok := t.addrs[id]
	if !ok || t.ctx == nil {
		return nil
	}
	ctx, cancel := context.WithCancel(t.ctx)
	p := &peer{ch: make(chan *seedkvpb.RaftMessage, peerQueue), cancel: cancel}
	t.peers[id] = p
	go t.run(ctx, id, addr, p)
	return p
}

func (t *transport) run(ctx context.Context, id uint64, addr string, p *peer) {
	creds := insecure.NewCredentials()
	if t.tls != nil {
		creds = credentials.NewTLS(t.tls)
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(maxGRPCMessage)),
		grpc.WithConnectParams(FastReconnect))
	if err != nil {
		t.log.Error("bad peer address", "peer", id, "addr", addr, "err", err)
		return
	}
	defer conn.Close()
	client := seedkvpb.NewRaftClient(conn)
	backoff := 50 * time.Millisecond
	for ctx.Err() == nil {
		sctx := metadata.AppendToOutgoingContext(ctx, mdFrom, strconv.FormatUint(t.id, 10), mdClientAddr, t.clientAddr)
		stream, err := client.Stream(sctx)
		if err == nil {
			backoff = 50 * time.Millisecond
			err = pump(ctx, stream, p.ch)
		}
		if ctx.Err() != nil {
			return
		}
		t.log.Debug("peer stream down", "peer", id, "addr", addr, "err", err)
		drain(p.ch) // stale messages are worse than none
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return
		}
		backoff = min(2*backoff, time.Second)
	}
}

func pump(ctx context.Context, stream seedkvpb.Raft_StreamClient, ch chan *seedkvpb.RaftMessage) error {
	for {
		select {
		case <-ctx.Done():
			stream.CloseSend()
			return ctx.Err()
		case m := <-ch:
			if err := stream.Send(m); err != nil {
				return err
			}
		}
	}
}

func drain(ch chan *seedkvpb.RaftMessage) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

// raftService receives peer streams.
type raftService struct {
	seedkvpb.UnimplementedRaftServer
	s *Server
}

func (r raftService) Stream(stream seedkvpb.Raft_StreamServer) error {
	ctx := stream.Context()
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		from, _ := strconv.ParseUint(first(md.Get(mdFrom)), 10, 64)
		if a := first(md.Get(mdClientAddr)); from != 0 && a != "" {
			r.s.clientAddrs.Store(from, a)
		}
	}
	for {
		m, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		select {
		case r.s.recvc <- fromPB(m):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func first(v []string) string {
	if len(v) == 0 {
		return ""
	}
	return v[0]
}

func toPB(m raft.Message) *seedkvpb.RaftMessage {
	out := &seedkvpb.RaftMessage{
		Type: uint32(m.Type), From: m.From, To: m.To, Term: m.Term, LogTerm: m.LogTerm, Index: m.Index,
		Commit: m.Commit, Reject: m.Reject, Match: m.Match, Context: m.Context, Data: m.Data,
		Voters: m.Voters, Learners: m.Learners,
	}
	if len(m.Entries) > 0 {
		out.Entries = make([]*seedkvpb.Entry, len(m.Entries))
		for i, e := range m.Entries {
			out.Entries[i] = &seedkvpb.Entry{Index: e.Index, Term: e.Term, Type: uint32(e.Type), Data: e.Data}
		}
	}
	return out
}

func fromPB(m *seedkvpb.RaftMessage) raft.Message {
	out := raft.Message{
		Type: uint8(m.Type), From: m.From, To: m.To, Term: m.Term, LogTerm: m.LogTerm, Index: m.Index,
		Commit: m.Commit, Reject: m.Reject, Match: m.Match, Context: m.Context, Data: m.Data,
		Voters: m.Voters, Learners: m.Learners,
	}
	if len(m.Entries) > 0 {
		out.Entries = make([]raft.Entry, len(m.Entries))
		for i, e := range m.Entries {
			out.Entries[i] = raft.Entry{Index: e.Index, Term: e.Term, Type: byte(e.Type), Data: e.Data}
		}
	}
	return out
}

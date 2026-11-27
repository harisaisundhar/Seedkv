package server

import (
	"context"
	"errors"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/harisaisundhar/seedkv/api/seedkvpb"
	"github.com/harisaisundhar/seedkv/internal/kv"
	"github.com/harisaisundhar/seedkv/internal/raft"
)

// LeaderTrailer carries the leader's client address on a not-leader error.
const LeaderTrailer = "seedkv-leader"

const (
	defaultScanLimit = 100
	maxScanLimit     = 10_000
)

// toStatus maps internal errors onto gRPC status codes.
func toStatus(ctx context.Context, err error) error {
	var nl notLeaderError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &nl):
		if nl.addr != "" {
			grpc.SetTrailer(ctx, metadata.Pairs(LeaderTrailer, nl.addr))
		}
		return status.Error(codes.FailedPrecondition, "not leader")
	case errors.Is(err, errUnknown):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, errBusy):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, kv.ErrBadKey), errors.Is(err, kv.ErrTooLarge):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "deadline exceeded; the write may still apply, retry with the same sequence number")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	}
	return status.Error(codes.Unavailable, err.Error())
}

func resultErr(res kv.Result) error {
	switch res.Err {
	case kv.ErrSessionExpired:
		return status.Error(codes.Unauthenticated, "session expired; register again")
	case kv.ErrStale:
		return status.Error(codes.InvalidArgument, "stale sequence number for this session")
	case kv.ErrBadCommand:
		return status.Error(codes.InvalidArgument, "bad command")
	}
	return nil
}

func codeLabel(err error) string { return status.Code(err).String() }

// observe records one request in the metrics and maps its error.
func (s *Server) observe(ctx context.Context, op string, start time.Time, err error) error {
	err = toStatus(ctx, err)
	s.m.requests.WithLabelValues(op, codeLabel(err)).Inc()
	s.m.latency.WithLabelValues(op).Observe(time.Since(start).Seconds())
	return err
}

func (s *Server) write(ctx context.Context, op string, h *seedkvpb.Header, c kv.Command) (kv.Result, error) {
	start := time.Now()
	c.ClientID, c.Seq = h.GetClientId(), h.GetSeq()
	if len(c.Key)+len(c.Value)+len(c.Expect) > s.cfg.MaxRequestBytes {
		return kv.Result{}, s.observe(ctx, op, start, kv.ErrTooLarge)
	}
	if _, err := kv.Encode(c); err != nil {
		return kv.Result{}, s.observe(ctx, op, start, err)
	}
	r, err := s.submit(ctx, &proposal{cmd: c})
	if err != nil {
		return kv.Result{}, s.observe(ctx, op, start, err)
	}
	if err := resultErr(r.res); err != nil {
		s.m.requests.WithLabelValues(op, codeLabel(err)).Inc()
		return kv.Result{}, err
	}
	s.observe(ctx, op, start, nil)
	return r.res, nil
}

type kvService struct {
	seedkvpb.UnimplementedKVServer
	s *Server
}

func (k kvService) Get(ctx context.Context, req *seedkvpb.GetRequest) (*seedkvpb.GetResponse, error) {
	start := time.Now()
	if err := kv.CheckKey(req.Key); err != nil {
		return nil, k.s.observe(ctx, "get", start, err)
	}
	r, err := k.s.read(ctx, &readReq{key: req.Key, stale: req.Mode == seedkvpb.ReadMode_STALE})
	if err != nil {
		return nil, k.s.observe(ctx, "get", start, err)
	}
	k.s.observe(ctx, "get", start, nil)
	return &seedkvpb.GetResponse{Found: r.found, Value: r.value, Version: r.version, ReadIndex: r.index}, nil
}

func (k kvService) Put(ctx context.Context, req *seedkvpb.PutRequest) (*seedkvpb.PutResponse, error) {
	res, err := k.s.write(ctx, "put", req.H, kv.Command{Kind: kv.Put, Key: req.Key, Value: req.Value})
	if err != nil {
		return nil, err
	}
	return &seedkvpb.PutResponse{Version: res.Version, PrevVersion: res.PrevVersion}, nil
}

func (k kvService) Delete(ctx context.Context, req *seedkvpb.DeleteRequest) (*seedkvpb.DeleteResponse, error) {
	res, err := k.s.write(ctx, "delete", req.H, kv.Command{Kind: kv.Delete, Key: req.Key})
	if err != nil {
		return nil, err
	}
	return &seedkvpb.DeleteResponse{Existed: res.Existed}, nil
}

func (k kvService) CAS(ctx context.Context, req *seedkvpb.CASRequest) (*seedkvpb.CASResponse, error) {
	res, err := k.s.write(ctx, "cas", req.H, kv.Command{Kind: kv.CAS, Key: req.Key, Value: req.Value,
		Expect: req.Expect, ExpectAbsent: req.ExpectAbsent})
	if err != nil {
		return nil, err
	}
	if res.Err == kv.ErrPrecondition {
		return &seedkvpb.CASResponse{Ok: false, Current: res.Prev, Version: res.Version}, nil
	}
	return &seedkvpb.CASResponse{Ok: true, Version: res.Version}, nil
}

func (k kvService) Scan(ctx context.Context, req *seedkvpb.ScanRequest) (*seedkvpb.ScanResponse, error) {
	start := time.Now()
	limit := int(req.Limit)
	if limit <= 0 {
		limit = defaultScanLimit
	}
	limit = min(limit, maxScanLimit)
	r, err := k.s.read(ctx, &readReq{scan: true, start: req.Start, end: req.End, limit: limit,
		stale: req.Mode == seedkvpb.ReadMode_STALE})
	if err != nil {
		return nil, k.s.observe(ctx, "scan", start, err)
	}
	k.s.observe(ctx, "scan", start, nil)
	out := &seedkvpb.ScanResponse{Next: r.next, Kvs: make([]*seedkvpb.KeyValue, len(r.kvs))}
	for i, p := range r.kvs {
		out.Kvs[i] = &seedkvpb.KeyValue{Key: p.Key, Value: p.Value, Version: p.Version}
	}
	return out, nil
}

type sessionService struct {
	seedkvpb.UnimplementedSessionServer
	s *Server
}

func (ss sessionService) Register(ctx context.Context, _ *seedkvpb.RegisterRequest) (*seedkvpb.RegisterResponse, error) {
	res, err := ss.s.write(ctx, "register", nil, kv.Command{Kind: kv.Register})
	if err != nil {
		return nil, err
	}
	return &seedkvpb.RegisterResponse{ClientId: res.ClientID}, nil
}

type clusterService struct {
	seedkvpb.UnimplementedClusterServer
	s *Server
}

func (c clusterService) members(st Status) []*seedkvpb.Member {
	var out []*seedkvpb.Member
	add := func(id uint64, learner bool) {
		m := &seedkvpb.Member{Id: id, Learner: learner, PeerAddr: st.Peers[id], ClientAddr: c.s.clientAddr(id)}
		if id == c.s.cfg.ID {
			m.PeerAddr = c.s.cfg.PeerAddr
		}
		if pr, ok := st.Progress[id]; ok {
			m.Match, m.Next = pr.Match, pr.Next
		}
		if id == st.ID && st.Leader == st.ID {
			m.Match, m.Next = st.LastIndex, st.LastIndex+1
		}
		out = append(out, m)
	}
	for _, id := range st.Voters {
		add(id, false)
	}
	for _, id := range st.Learners {
		add(id, true)
	}
	return out
}

func (c clusterService) Status(ctx context.Context, _ *seedkvpb.StatusRequest) (*seedkvpb.StatusResponse, error) {
	st := c.s.Status()
	return &seedkvpb.StatusResponse{
		Id: st.ID, Role: st.Role, Term: st.Term, Leader: st.Leader, LeaderAddr: st.LeaderAddr,
		Commit: st.Commit, Applied: st.Applied, Checkpoint: st.Checkpoint, Members: c.members(st),
	}, nil
}

func (c clusterService) change(ctx context.Context, op string, cc raft.ConfChange) (*seedkvpb.MemberResponse, error) {
	start := time.Now()
	if _, err := c.s.submit(ctx, &proposal{conf: &cc}); err != nil {
		return nil, c.s.observe(ctx, op, start, err)
	}
	c.s.observe(ctx, op, start, nil)
	return &seedkvpb.MemberResponse{Members: c.members(c.s.Status())}, nil
}

func (c clusterService) MemberAdd(ctx context.Context, req *seedkvpb.MemberAddRequest) (*seedkvpb.MemberResponse, error) {
	if req.Id == 0 || req.PeerAddr == "" {
		return nil, status.Error(codes.InvalidArgument, "member add needs an id and a peer address")
	}
	st := c.s.Status()
	if slices.Contains(st.Voters, req.Id) || slices.Contains(st.Learners, req.Id) {
		return nil, status.Errorf(codes.AlreadyExists, "node %d is already a member", req.Id)
	}
	return c.change(ctx, "member_add", raft.ConfChange{Op: raft.ConfAddLearner, ID: req.Id, URL: req.PeerAddr})
}

func (c clusterService) MemberPromote(ctx context.Context, req *seedkvpb.MemberPromoteRequest) (*seedkvpb.MemberResponse, error) {
	return c.change(ctx, "member_promote", raft.ConfChange{Op: raft.ConfPromote, ID: req.Id})
}

func (c clusterService) MemberRemove(ctx context.Context, req *seedkvpb.MemberRemoveRequest) (*seedkvpb.MemberResponse, error) {
	return c.change(ctx, "member_remove", raft.ConfChange{Op: raft.ConfRemove, ID: req.Id})
}

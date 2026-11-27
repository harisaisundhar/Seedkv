package simnode

import (
	"fmt"
	"sort"

	"github.com/harisaisundhar/seedkv/check"
	"github.com/harisaisundhar/seedkv/internal/kv"
	"github.com/harisaisundhar/seedkv/internal/raft"
	"github.com/harisaisundhar/seedkv/internal/replica"
	"github.com/harisaisundhar/seedkv/sim"
)

const readTimeoutTicks = 30

// Node is one seedkv replica inside the simulator.
type Node struct {
	h    *Harness
	g    *check.Ghost
	env  sim.Env
	rep  *replica.Replica
	role uint8
	term uint64

	ticks     int
	lastStamp int64
	waiters   map[uint64]waiter
	reads     []read
}

type waiter struct {
	from sim.NodeID
	req  Req
	data []byte
}

type read struct {
	id    uint64
	from  sim.NodeID
	req   Req
	since int
}

func (n *Node) Start(env sim.Env) error {
	n.env, n.g = env, n.h.ghost
	f := env.Flags()
	id := env.ID()
	snapAfter, keep := uint64(400), uint64(100)
	if f.SnapshotPressure {
		snapAfter, keep = 50, 10
	}
	ttl := int64(0)
	if f.ShortSessions {
		ttl = 5000
	}
	peers := make([]uint64, n.h.voters)
	for i := range peers {
		peers[i] = uint64(i + 1)
	}
	rep, err := replica.Open(replica.Options{
		ID: id, Peers: peers, FS: env.FS(), Dir: ".",
		Rand: func(k int) int {
			if k <= 1 {
				return 0
			}
			return int(env.Rand() % uint64(k))
		},
		EngineRand:    func() uint32 { return uint32(env.Rand()) },
		SnapAfter:     snapAfter,
		KeepEntries:   keep,
		SegmentSize:   64 << 10,
		SessionTTL:    ttl,
		ElectionTicks: 10, HeartbeatTicks: 1,
		DisablePreVote: !f.PreVote, DisableCheckQuor: !f.CheckQuorum,
		LeaseReads: f.LeaseReads,
		Engine:     f.Engine,
		OnApply: func(e raft.Entry, res kv.Result) {
			var client, seq uint64
			if e.Type == raft.EntryNormal {
				if c, err := kv.Decode(e.Data); err == nil {
					client, seq = c.ClientID, c.Seq
				}
			}
			n.g.Applied(id, e.Index, check.Hash(e.Type, e.Data), client, seq, res.Executed)
		},
		OnAppend: func(ents []raft.Entry) {
			for _, e := range ents {
				n.g.Appended(id, e.Index, e.Term, check.Hash(e.Type, e.Data))
			}
		},
		OnSnapshot: func(index uint64) { n.g.Installed(id, index) },
		Buggify:    func(site string) bool { return sim.Buggify(env, site) },
	})
	if err != nil {
		return err
	}
	n.rep = rep
	n.waiters = map[uint64]waiter{}
	n.g.Restarted(id, rep.Applied())
	if r := rep.Report; r.TornTailTruncatedBytes > 0 || r.RemovedSegments > 0 {
		env.Log("recovered: truncated %d torn bytes, removed %d segments", r.TornTailTruncatedBytes, r.RemovedSegments)
	}
	return nil
}

func (n *Node) Tick() {
	n.ticks++
	n.after(n.rep.Tick())
}

func (n *Node) Deliver(from sim.NodeID, msg sim.Message) {
	switch m := msg.(type) {
	case RaftMsg:
		n.after(n.rep.Step(m.M))
	case Req:
		n.request(from, m)
	}
}

// AppliedIndex is for the DUR check.
func (n *Node) AppliedIndex() uint64 { return n.rep.Applied() }

// Voters is the node's current voter set, for DUR's quorum.
func (n *Node) Voters() []uint64 { return n.rep.Voters() }

// Describe is the node's state line in DUR failure messages.
func (n *Node) Describe() string {
	return fmt.Sprintf("%s term=%d commit=%d applied=%d log=[%d,%d] voters=%v learners=%v",
		roleName(n.rep.Role()), n.rep.Term(), n.rep.Commit(), n.rep.Applied(), n.rep.FirstIndex(), n.rep.LastIndex(), n.rep.Voters(), n.rep.Learners())
}

// Abstract is the coverage state: role, term mod 8, apply lag and log length, bucketed.
func (n *Node) Abstract() uint64 {
	bucket := func(v uint64) uint64 {
		b := uint64(0)
		for v > 0 && b < 7 {
			v >>= 2
			b++
		}
		return b
	}
	lag := n.rep.Commit() - min(n.rep.Commit(), n.rep.Applied())
	length := n.rep.LastIndex() + 1 - n.rep.FirstIndex()
	return uint64(n.rep.Role()) | n.rep.Term()%8<<2 | bucket(lag)<<5 | bucket(length)<<8
}

func (n *Node) FirstIndex() uint64 { return n.rep.FirstIndex() }
func (n *Node) LastIndex() uint64  { return n.rep.LastIndex() }

func (n *Node) EntryHash(i uint64) (uint64, bool) {
	e, ok := n.rep.Entry(i)
	if !ok {
		return 0, false
	}
	return check.Hash(e.Type, e.Data), true
}

func (n *Node) after(msgs []raft.Message, err error) {
	if err != nil {
		n.env.Fail(err)
		return
	}
	for _, m := range msgs {
		n.env.Send(m.To, RaftMsg{m})
	}
	if role, term := n.rep.Role(), n.rep.Term(); role != n.role || term != n.term {
		if role == raft.Leader {
			n.env.Log("role=leader term=%d", term)
			n.g.BecameLeader(n.env.ID(), term, n)
		} else if n.role == raft.Leader || role == raft.Candidate {
			n.env.Log("role=%s term=%d", roleName(role), term)
		}
		n.role, n.term = role, term
	}
	n.g.Commit(n.env.ID(), n.rep.Commit())
	n.resolve()
}

func roleName(r uint8) string {
	return [...]string{"follower", "candidate", "leader"}[r]
}

func (n *Node) reply(to sim.NodeID, r Resp) { n.env.Send(to, r) }

func (n *Node) notLeader(to sim.NodeID, id uint64) {
	n.reply(to, Resp{ID: id, Code: CodeNotLeader, Hint: n.rep.Leader()})
}

func (n *Node) request(from sim.NodeID, q Req) {
	if n.rep.Role() != raft.Leader {
		n.notLeader(from, q.ID)
		return
	}
	switch q.Kind {
	case ReqGet, ReqScan:
		id, msgs, ok, err := n.rep.StartRead()
		if !ok && err == nil {
			n.reply(from, Resp{ID: q.ID, Code: CodeUnknown})
			return
		}
		n.reads = append(n.reads, read{id: id, from: from, req: q, since: n.ticks})
		n.after(msgs, err)
	case ReqStatus:
		n.reply(from, Resp{ID: q.ID, Code: CodeOK, Voters: n.rep.Voters(), Learners: n.rep.Learners()})
	case ReqConf:
		idx, msgs, ok, err := n.rep.ProposeConf(q.Conf)
		if !ok && err == nil {
			n.reply(from, Resp{ID: q.ID, Code: CodeRefused})
			return
		}
		if ok {
			n.waiters[idx] = waiter{from: from, req: q, data: q.Conf.Encode()}
		}
		n.after(msgs, err)
	default:
		now := n.env.Now() / 1e6
		if now < n.lastStamp {
			now = n.lastStamp
		}
		n.lastStamp = now
		c := kv.Command{ClientID: q.Session, Seq: q.Seq, Key: []byte(q.Key), Value: []byte(q.Value), LeaderTimeUnixMs: now}
		switch q.Kind {
		case ReqRegister:
			c = kv.Command{Kind: kv.Register, LeaderTimeUnixMs: now}
		case ReqPut:
			c.Kind = kv.Put
		case ReqDelete:
			c.Kind, c.Value = kv.Delete, nil
		case ReqCAS:
			c.Kind, c.Expect, c.ExpectAbsent = kv.CAS, []byte(q.Expect), q.Absent
		}
		data, err := kv.Encode(c)
		if err != nil {
			n.env.Fail(fmt.Errorf("simnode: workload built a bad command: %v", err))
			return
		}
		idx, msgs, ok, err := n.rep.Propose(data)
		if ok {
			n.waiters[idx] = waiter{from: from, req: q, data: data}
		}
		n.after(msgs, err)
	}
}

// resolve answers every proposal and read whose outcome is now known, in
// index order so the run stays deterministic.
func (n *Node) resolve() {
	idx := make([]uint64, 0, len(n.waiters))
	for i := range n.waiters {
		idx = append(idx, i)
	}
	sort.Slice(idx, func(a, b int) bool { return idx[a] < idx[b] })
	for _, i := range idx {
		w := n.waiters[i]
		done, failed, res := n.rep.State(i, w.data)
		if !done && !failed {
			continue
		}
		delete(n.waiters, i)
		if failed {
			n.reply(w.from, Resp{ID: w.req.ID, Code: CodeUnknown})
			continue
		}
		r := Resp{ID: w.req.ID, Code: CodeOK}
		switch res.Err {
		case kv.ErrSessionExpired:
			r.Code = CodeExpired
		case kv.ErrStale, kv.ErrBadCommand:
			r.Code = CodeUnknown
		case kv.ErrPrecondition:
		default:
			r.OK, r.Found, r.Session = true, res.Existed, res.ClientID
			if w.req.Kind != ReqConf && w.req.Kind != ReqRegister {
				n.g.Acked(i, check.Hash(raft.EntryNormal, w.data))
			}
		}
		n.reply(w.from, r)
	}
	keep := n.reads[:0]
	for _, rd := range n.reads {
		at, ok := n.rep.ReadAt(rd.id)
		switch {
		case n.rep.Role() != raft.Leader:
			n.rep.EndRead(rd.id)
			n.notLeader(rd.from, rd.req.ID)
		case ok && n.rep.Applied() >= at:
			n.rep.EndRead(rd.id)
			r := Resp{ID: rd.req.ID, Code: CodeOK}
			if rd.req.Kind == ReqGet {
				v, _, found := n.rep.Get([]byte(rd.req.Key))
				r.Found, r.Value = found, string(v)
			} else {
				rows, _ := n.rep.Scan([]byte(rd.req.Key), nil, 10)
				r.Found = len(rows) > 0
			}
			n.reply(rd.from, r)
		case n.ticks-rd.since > readTimeoutTicks:
			n.rep.EndRead(rd.id)
			n.reply(rd.from, Resp{ID: rd.req.ID, Code: CodeUnknown})
		default:
			keep = append(keep, rd)
		}
	}
	n.reads = keep
}

package simnode

import (
	"fmt"

	"github.com/harisaisundhar/seedkv/check"
	"github.com/harisaisundhar/seedkv/internal/raft"
	"github.com/harisaisundhar/seedkv/sim"
)

const baseTimeout = 200_000_000 // 200 ms virtual

// Client is a workload process: one session, one outstanding operation,
// retries with the same (session, seq) until it gets a definite answer.
// Client 1 is also the membership admin when the Membership class is on.
type Client struct {
	h     *Harness
	env   sim.Env
	keys  []string
	nodes int

	session  uint64
	seq      uint64
	nextID   uint64
	values   int
	lastSeen map[string]string

	cur *call
	// admin state
	admin  bool
	nextAt int64
}

type call struct {
	req      Req
	op       *check.Op // nil for requests outside the history
	target   sim.NodeID
	attempts int
	deadline int64
}

func (c *Client) Start(env sim.Env) error {
	c.env = env
	c.nodes = c.h.voters
	if env.Flags().Membership {
		c.nodes++ // the learner the admin adds and removes
	}
	n := 3 + int(env.Rand()%6)
	for i := 0; i < n; i++ {
		c.keys = append(c.keys, fmt.Sprintf("k%d", i))
	}
	c.lastSeen = map[string]string{}
	c.admin = env.ID() == sim.ClientBase+1 && env.Flags().Membership
	c.nextAt = 2e9
	return nil
}

func (c *Client) pick(n int) int { return int(c.env.Rand() % uint64(n)) }

func (c *Client) Tick() {
	now := c.env.Now()
	if c.cur != nil {
		if now >= c.cur.deadline {
			// Round-robin on timeout: a random pick can stick on a dead
			// node for the whole liveness window.
			c.send(c.cur.target%sim.NodeID(c.nodes) + 1)
		}
		return
	}
	if c.env.Liveness() {
		return
	}
	if c.admin && now >= c.nextAt {
		c.begin(Req{Kind: ReqStatus}, nil)
		return
	}
	if c.pick(5) != 0 {
		return // think time
	}
	key := c.keys[c.pick(len(c.keys))]
	in := check.Input{Key: key}
	r := c.pick(100)
	switch {
	case r < 40:
		in.Kind = check.OpGet
	case r < 70:
		in.Kind = check.OpPut
	case r < 90:
		in.Kind = check.OpCAS
		if v, ok := c.lastSeen[key]; ok && c.pick(10) < 7 {
			in.Expect = v
		} else {
			in.ExpectAbsent = true
		}
	case r < 98:
		in.Kind = check.OpDelete
	default:
		c.begin(Req{Kind: ReqScan, Key: key}, nil)
		return
	}
	if in.Kind != check.OpGet && c.session == 0 {
		c.begin(Req{Kind: ReqRegister}, nil)
		return
	}
	if in.Kind == check.OpPut || in.Kind == check.OpCAS {
		c.values++
		in.Value = fmt.Sprintf("c%d.%d", c.env.ID()-sim.ClientBase, c.values)
	}
	q := Req{Kind: ReqKind(in.Kind), Key: in.Key, Value: in.Value, Expect: in.Expect, Absent: in.ExpectAbsent}
	if in.Kind != check.OpGet {
		c.seq++
		q.Session, q.Seq = c.session, c.seq
	}
	c.begin(q, c.h.ghost.History.Begin(int(c.env.ID()-sim.ClientBase-1), c.env.Now(), in))
}

func (c *Client) begin(q Req, op *check.Op) {
	c.nextID++
	q.ID = c.nextID
	c.cur = &call{req: q, op: op}
	c.send(sim.NodeID(c.pick(c.nodes) + 1))
}

func (c *Client) send(to sim.NodeID) {
	cl := c.cur
	cl.target = to
	cl.attempts++
	backoff := int64(1) << min(cl.attempts-1, 3)
	cl.deadline = c.env.Now() + baseTimeout*backoff
	c.env.Send(to, cl.req)
}

func (c *Client) Deliver(from sim.NodeID, msg sim.Message) {
	r, ok := msg.(Resp)
	if !ok || c.cur == nil || r.ID != c.cur.req.ID {
		return // a reply to an attempt we gave up on
	}
	cl := c.cur
	switch r.Code {
	case CodeNotLeader:
		if r.Hint != 0 && r.Hint != uint64(from) {
			c.send(sim.NodeID(r.Hint))
		} else {
			cl.deadline = c.env.Now() + 10_000_000
		}
		return
	case CodeUnknown:
		cl.deadline = c.env.Now() + 20_000_000
		return
	case CodeExpired:
		// The session is gone, so this write may or may not have applied
		// under it. Record it as unknown and start a new session.
		c.session = 0
		if cl.op != nil {
			c.h.ghost.History.Abandon(cl.op)
		}
		c.cur = nil
		return
	case CodeRefused:
		c.cur = nil
		c.nextAt = c.env.Now() + 500_000_000
		return
	}
	c.cur = nil
	switch cl.req.Kind {
	case ReqRegister:
		c.session, c.seq = r.Session, 0
	case ReqStatus:
		c.admin1(r)
	case ReqConf:
		c.nextAt = c.env.Now() + 2e9 + int64(c.pick(3000))*1e6
	}
	if cl.op == nil {
		return
	}
	out := check.Output{OK: r.OK, Found: r.Found, Value: r.Value}
	switch cl.op.In.Kind {
	case check.OpGet:
		if r.Found {
			c.lastSeen[cl.op.In.Key] = r.Value
		} else {
			delete(c.lastSeen, cl.op.In.Key)
		}
	case check.OpPut:
		c.lastSeen[cl.op.In.Key] = cl.op.In.Value
	case check.OpCAS:
		if r.OK {
			c.lastSeen[cl.op.In.Key] = cl.op.In.Value
		}
	case check.OpDelete:
		delete(c.lastSeen, cl.op.In.Key)
	}
	c.h.ghost.History.End(cl.op, c.env.Now(), out)
}

// admin1 picks the next membership change from the leader's configuration:
// promote a learner, else remove a voter while there are more than three,
// else add a node back as a learner.
func (c *Client) admin1(r Resp) {
	var cc raft.ConfChange
	in := map[uint64]bool{}
	for _, id := range append(append([]uint64(nil), r.Voters...), r.Learners...) {
		in[id] = true
	}
	switch {
	case len(r.Learners) > 0:
		cc = raft.ConfChange{Op: raft.ConfPromote, ID: r.Learners[0]}
	case len(r.Voters) > 3:
		cc = raft.ConfChange{Op: raft.ConfRemove, ID: r.Voters[c.pick(len(r.Voters))]}
	default:
		for id := uint64(1); id <= uint64(c.nodes); id++ {
			if !in[id] {
				cc = raft.ConfChange{Op: raft.ConfAddLearner, ID: id, URL: fmt.Sprintf("n%d", id)}
				break
			}
		}
	}
	if cc.ID == 0 {
		c.nextAt = c.env.Now() + 2e9
		return
	}
	c.begin(Req{Kind: ReqConf, Conf: cc}, nil)
}

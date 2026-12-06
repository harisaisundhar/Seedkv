package raft

import (
	"sort"
	"testing"
)

// cluster delivers messages between in-memory nodes. drop, when set, loses a message.
type cluster struct {
	nodes map[uint64]*Node
	q     []Message
	drop  func(Message) bool
}

func newNode(t *testing.T, id uint64, peers []uint64) *Node {
	t.Helper()
	n, err := New(Config{
		ID: id, Peers: peers,
		Rand:       func(k int) int { return int(id-1) % k },
		LeaseReads: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func newCluster(t *testing.T) *cluster {
	t.Helper()
	c := &cluster{nodes: map[uint64]*Node{}}
	for id := uint64(1); id <= 3; id++ {
		c.nodes[id] = newNode(t, id, []uint64{1, 2, 3})
	}
	return c
}

func (c *cluster) ids() []uint64 {
	ids := make([]uint64, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func (c *cluster) take(n *Node) {
	rd := n.Ready()
	n.Advance(rd)
	c.q = append(c.q, rd.Messages...)
}

func (c *cluster) flush() {
	for len(c.q) > 0 {
		m := c.q[0]
		c.q = c.q[1:]
		dst := c.nodes[m.To]
		if dst == nil || (c.drop != nil && c.drop(m)) {
			continue
		}
		dst.Step(m)
		c.take(dst)
	}
}

func (c *cluster) run(rounds int) {
	for r := 0; r < rounds; r++ {
		for _, id := range c.ids() {
			c.nodes[id].Tick()
			c.take(c.nodes[id])
		}
		c.flush()
	}
}

func (c *cluster) leader(t *testing.T) *Node {
	t.Helper()
	for _, id := range c.ids() {
		if c.nodes[id].Role() == Leader {
			return c.nodes[id]
		}
	}
	t.Fatal("no leader")
	return nil
}

func (c *cluster) ns() []*Node {
	var out []*Node
	for _, id := range c.ids() {
		out = append(out, c.nodes[id])
	}
	return out
}

func TestElectAndCommit(t *testing.T) {
	c := newCluster(t)
	c.run(30)
	idx, ok := c.leader(t).Propose([]byte("hello"))
	if !ok {
		t.Fatal("propose")
	}
	c.run(10)
	for _, n := range c.ns() {
		if n.Commit() < idx {
			t.Fatalf("node %d commit %d want >= %d", n.id, n.Commit(), idx)
		}
		e, ok := n.Entry(idx)
		if !ok || string(e.Data) != "hello" {
			t.Fatalf("node %d entry %v %q", n.id, ok, e.Data)
		}
	}
}

func TestVoteIsInTheSameReadyAsTheResponse(t *testing.T) {
	a := newNode(t, 1, []uint64{1, 2})
	b := newNode(t, 2, []uint64{1, 2})
	b.ticks = uint64(b.electionTicks) // past the boot window
	// PreVote does not touch the hard state. The real vote does, in the same Ready as the response.
	var inbox []Message
	a.campaign()
	ard := a.Ready()
	a.Advance(ard)
	inbox = append(inbox, ard.Messages...)
	for step := 0; step < 6 && len(inbox) > 0; step++ {
		m := inbox[0]
		inbox = inbox[1:]
		n := a
		if m.To == 2 {
			n = b
		}
		n.Step(m)
		rd := n.Ready()
		n.Advance(rd)
		inbox = append(inbox, rd.Messages...)
		for _, out := range rd.Messages {
			if out.Type == MsgVoteResp && !out.Reject {
				if rd.HardState == nil || rd.HardState.Vote != out.To {
					t.Fatalf("vote response without a persisted vote: %+v", rd.HardState)
				}
				return
			}
		}
	}
	t.Fatal("no vote response")
}

func TestAppendBatches(t *testing.T) {
	c := newCluster(t)
	c.run(30)
	lead := c.leader(t)
	lead.Propose([]byte("a"))
	lead.Propose([]byte("b"))
	lead.Propose([]byte("c"))
	rd := lead.Ready()
	lead.Advance(rd)
	var batched int
	for _, m := range rd.Messages {
		if m.Type == MsgApp && len(m.Entries) > batched {
			batched = len(m.Entries)
		}
	}
	if batched < 2 {
		t.Fatalf("batch = %d", batched)
	}
}

// B01: a leader must not count replicas to commit an entry from an older term.
// Fails under -tags bug_b01.
func TestStaleMatchDoesNotCommitOldTerm(t *testing.T) {
	lead := replicateUncommitted(t, newCluster(t))
	old := lead.LastIndex() - 1
	if old == 0 || lead.termOf(old) == lead.Term() {
		t.Fatalf("index %d is not an older term", old)
	}
	before := lead.Commit()
	for _, from := range []uint64{1, 2, 3} {
		if from == lead.ID() {
			continue
		}
		lead.Step(Message{Type: MsgAppResp, From: from, To: lead.ID(), Term: lead.Term(), Match: old})
	}
	if lead.Commit() != before {
		t.Fatalf("leader committed an old term by counting replicas: %d -> %d", before, lead.Commit())
	}
}

// replicateUncommitted elects a leader, copies one entry to the other two nodes
// without letting the leader commit it, then elects one of those nodes.
// The returned leader's last entry is its new-term noop.
func replicateUncommitted(t *testing.T, c *cluster) *Node {
	t.Helper()
	c.run(30)
	lead := c.leader(t)
	if _, ok := lead.Propose([]byte("old")); !ok {
		t.Fatal("propose")
	}
	rd := lead.Ready()
	lead.Advance(rd)
	for _, m := range rd.Messages {
		if m.Type != MsgApp {
			continue
		}
		c.nodes[m.To].Step(m)
		c.nodes[m.To].Advance(c.nodes[m.To].Ready())
	}
	lead.becomeFollower(lead.Term(), lead.Vote())
	old := lead.ID()
	delete(c.nodes, old)
	c.q = nil
	for step := 0; step < 80; step++ {
		for _, id := range c.ids() {
			n := c.nodes[id]
			n.Tick()
			c.take(n)
			if n.Role() == Leader {
				c.nodes[old] = lead
				return n
			}
		}
		for len(c.q) > 0 {
			m := c.q[0]
			c.q = c.q[1:]
			dst := c.nodes[m.To]
			if dst == nil {
				continue
			}
			dst.Step(m)
			c.take(dst)
			if dst.Role() == Leader {
				c.nodes[old] = lead
				return dst
			}
		}
	}
	t.Fatal("no successor")
	return nil
}

// follower returns node 2 holding entries 1..len(terms) from leader 1, uncommitted.
func follower(t *testing.T, terms ...uint64) *Node {
	t.Helper()
	f := newNode(t, 2, []uint64{1, 2, 3})
	var ents []Entry
	for i, term := range terms {
		ents = append(ents, Entry{Index: uint64(i + 1), Term: term, Data: []byte{byte(i)}})
	}
	f.Step(Message{Type: MsgApp, From: 1, To: 2, Term: terms[len(terms)-1], Entries: ents})
	f.Advance(f.Ready())
	if f.LastIndex() != uint64(len(terms)) || f.Commit() != 0 {
		t.Fatalf("setup: last %d commit %d", f.LastIndex(), f.Commit())
	}
	return f
}

// B08: a delayed, shorter append from the same leader must not cut acknowledged entries.
func TestLateAppendDoesNotTruncate(t *testing.T) {
	f := follower(t, 1, 1, 1)
	f.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Entries: []Entry{{Index: 1, Term: 1, Data: []byte{0}}}})
	if f.LastIndex() != 3 {
		t.Fatalf("late append truncated the log to %d", f.LastIndex())
	}
}

// B10: a follower commits at most the last entry the leader's append vouched for.
func TestFollowerCommitBoundedByLastNew(t *testing.T) {
	f := follower(t, 1, 1, 1)
	// A new leader in term 2 matches only index 1. Its commit index 2 names its
	// own entry 2, not this node's stale entry 2 from term 1.
	f.Step(Message{Type: MsgApp, From: 3, To: 2, Term: 2, Index: 1, LogTerm: 1, Commit: 2})
	if f.Commit() != 1 {
		t.Fatalf("commit %d, want 1", f.Commit())
	}
}

// A ReadIndex heartbeat must not let a follower commit past what it is known to hold.
func TestHeartbeatCommitBoundedByMatch(t *testing.T) {
	c := newCluster(t)
	c.run(30)
	lead := c.leader(t)
	lag := c.ids()[0]
	if lag == lead.ID() {
		lag = c.ids()[1]
	}
	c.drop = func(m Message) bool { return m.To == lag || m.From == lag }
	for i := 0; i < 3; i++ {
		lead.Propose([]byte{byte(i)})
		c.take(lead)
		c.flush()
	}
	if lead.prs[lag].match >= lead.Commit() {
		t.Fatalf("setup: lagging match %d commit %d", lead.prs[lag].match, lead.Commit())
	}
	lead.ticks += 100 // no lease left, so the read needs a heartbeat round
	if !lead.ReadIndex(1) {
		t.Fatal("read index refused")
	}
	for _, m := range lead.Ready().Messages {
		if m.Type == MsgHeartbeat && m.To == lag && m.Commit > lead.prs[lag].match {
			t.Fatalf("heartbeat commit %d above match %d", m.Commit, lead.prs[lag].match)
		}
	}
}

// A snapshot for an index the log already holds must not discard the suffix.
func TestSnapshotOnMatchingLogKeepsSuffix(t *testing.T) {
	f := follower(t, 1, 1, 1, 1, 1)
	f.Step(Message{Type: MsgSnap, From: 1, To: 2, Term: 1, Index: 3, LogTerm: 1, Data: []byte("s"), Voters: []uint64{1, 2, 3}})
	rd := f.Ready()
	if rd.Snapshot != nil || f.LastIndex() != 5 || f.Commit() != 3 {
		t.Fatalf("snapshot %v last %d commit %d", rd.Snapshot != nil, f.LastIndex(), f.Commit())
	}
}

// B14: a snapshot at or below the commit index is stale and ignored.
func TestStaleSnapshotIgnored(t *testing.T) {
	f := follower(t, 1, 1, 1, 1, 1)
	f.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Index: 5, LogTerm: 1, Commit: 5})
	f.Advance(f.Ready())
	f.Step(Message{Type: MsgSnap, From: 1, To: 2, Term: 1, Index: 3, LogTerm: 9, Data: []byte("old"), Voters: []uint64{1, 2, 3}})
	rd := f.Ready()
	if rd.Snapshot != nil || f.snapIndex != 0 || f.LastIndex() != 5 {
		t.Fatalf("stale snapshot applied: snap %d last %d", f.snapIndex, f.LastIndex())
	}
	for _, m := range rd.Messages {
		if m.Type == MsgAppResp && m.Match != 5 {
			t.Fatalf("reply match %d, want commit 5", m.Match)
		}
	}
}

// B15: a new leader may not change membership before it commits in its own
// term, and only one change may be in flight.
func TestConfChangeGates(t *testing.T) {
	a := newNode(t, 1, []uint64{1, 2, 3})
	a.term = 1
	a.becomeLeader()
	learner := ConfChange{Op: ConfAddLearner, ID: 4, URL: "http://n4"}
	if _, ok := a.ProposeConf(learner); ok {
		t.Fatal("conf change accepted before a current-term commit")
	}
	a.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 1, Match: 1})
	if a.Commit() != 1 {
		t.Fatalf("noop not committed: %d", a.Commit())
	}
	if _, ok := a.ProposeConf(learner); !ok {
		t.Fatal("conf change refused after the noop committed")
	}
	if _, ok := a.ProposeConf(ConfChange{Op: ConfAddLearner, ID: 5, URL: "http://n5"}); ok {
		t.Fatal("second conf change accepted while the first is uncommitted")
	}
	if !contains(a.Learners(), 4) {
		t.Fatal("conf change did not take effect on append")
	}
	if _, ok := a.ProposeConf(ConfChange{Op: ConfPromote, ID: 4}); ok {
		t.Fatal("promoted a learner that holds nothing")
	}
}

func TestVotesIgnoredInLeaseAndAtBoot(t *testing.T) {
	fresh := newNode(t, 2, []uint64{1, 2, 3})
	fresh.Step(Message{Type: MsgVote, From: 3, To: 2, Term: 1})
	if fresh.Term() != 0 || len(fresh.Ready().Messages) != 0 {
		t.Fatal("a just-booted node answered a vote")
	}
	f := follower(t, 1)
	f.Step(Message{Type: MsgVote, From: 3, To: 2, Term: 5, Index: 9, LogTerm: 5})
	if f.Term() != 1 || f.Leader() != 1 {
		t.Fatalf("vote disturbed a node with a live leader: term %d leader %d", f.Term(), f.Leader())
	}
	g := follower(t, 1)
	for i := 0; i < 3*g.electionTicks && g.inLease(); i++ {
		g.ticks++
		g.electionElapsed++
	}
	g.Step(Message{Type: MsgVote, From: 3, To: 2, Term: 5, Index: 9, LogTerm: 5})
	if g.Term() != 5 || g.Vote() != 3 {
		t.Fatalf("vote refused after the lease: term %d vote %d", g.Term(), g.Vote())
	}
}

func TestLeaseNeedsFreshAcks(t *testing.T) {
	c := newCluster(t)
	c.run(30)
	lead := c.leader(t)
	if !lead.ReadIndex(1) || len(lead.Ready().ReadStates) != 1 {
		t.Fatal("fresh lease did not serve a read locally")
	}
	lead.Advance(lead.Ready())
	for i := 0; i < lead.electionTicks; i++ {
		lead.ticks++ // time passes, no acks arrive
	}
	if lead.leaseValid() {
		t.Fatal("lease outlived its acks")
	}
	if !lead.ReadIndex(2) {
		t.Fatal("read refused")
	}
	rd := lead.Ready()
	if len(rd.ReadStates) != 0 {
		t.Fatal("read served without a lease or a quorum round")
	}
	var beats int
	for _, m := range rd.Messages {
		if m.Type == MsgHeartbeat && m.Context == 2 {
			beats++
		}
	}
	if beats != 2 {
		t.Fatalf("heartbeats %d, want 2", beats)
	}
}

// B06: a node cut off from the others must not inflate its term, so it cannot
// depose the leader when it returns.
func TestPreVoteKeepsAPartitionedNodesTerm(t *testing.T) {
	c := newCluster(t)
	c.run(30)
	lead := c.leader(t)
	cut := c.ids()[0]
	if cut == lead.ID() {
		cut = c.ids()[1]
	}
	term := lead.Term()
	c.drop = func(m Message) bool { return m.From == cut || m.To == cut }
	c.run(100)
	if got := c.nodes[cut].Term(); got != term {
		t.Fatalf("partitioned node moved to term %d from %d", got, term)
	}
	c.drop = nil
	c.run(20)
	if c.leader(t) != lead || lead.Term() != term {
		t.Fatal("the returning node disrupted the leader")
	}
}

// B07: a leader that cannot hear a quorum steps down within an election timeout.
func TestCheckQuorumStepsDownAnIsolatedLeader(t *testing.T) {
	c := newCluster(t)
	c.run(30)
	lead := c.leader(t)
	c.drop = func(m Message) bool { return m.From == lead.ID() || m.To == lead.ID() }
	c.run(3 * lead.electionTicks)
	if lead.Role() == Leader {
		t.Fatal("isolated leader kept leading")
	}
}

// B09: a stale, reordered reply must not move a follower's match backwards.
func TestStaleReplyDoesNotLowerMatch(t *testing.T) {
	c := newCluster(t)
	c.run(30)
	lead := c.leader(t)
	for i := 0; i < 3; i++ {
		lead.Propose([]byte{byte(i)})
	}
	c.take(lead)
	c.flush()
	peer := c.ids()[0]
	if peer == lead.ID() {
		peer = c.ids()[1]
	}
	match := lead.prs[peer].match
	lead.Step(Message{Type: MsgAppResp, From: peer, To: lead.ID(), Term: lead.Term(), Match: 1})
	if lead.prs[peer].match != match || lead.prs[peer].next <= match {
		t.Fatalf("match %d next %d after a stale reply, was %d", lead.prs[peer].match, lead.prs[peer].next, match)
	}
}

func TestRejectOnlyRetriesWhenProbeMovesBack(t *testing.T) {
	c := newCluster(t)
	c.run(30)
	lead := c.leader(t)
	peer := c.ids()[0]
	if peer == lead.ID() {
		peer = c.ids()[1]
	}
	pr := lead.prs[peer]
	matched := pr.match
	if matched == 0 || pr.next != matched+1 {
		t.Fatalf("expected progress at the acknowledged boundary, got match %d next %d", pr.match, pr.next)
	}
	lead.msgs = nil
	reject := Message{Type: MsgAppResp, From: peer, To: lead.ID(), Term: lead.Term(), Reject: true, Index: matched}
	lead.Step(reject)
	if len(lead.msgs) != 0 || pr.match != matched || pr.next != matched+1 {
		t.Fatalf("rejection at the boundary should leave progress unchanged and queue nothing; progress %+v, messages %+v", pr, lead.msgs)
	}

	// With no acknowledged entries, the same rejection can move a probe back.
	pr.match = 0
	lead.Step(reject)
	if pr.next != 1 || len(lead.msgs) != 1 || lead.msgs[0].Type != MsgApp || lead.msgs[0].Index != 0 {
		t.Fatalf("rejection above match should send one earlier probe; progress %+v, messages %+v", pr, lead.msgs)
	}
}

func TestFollowerWithDivergentUncommittedTailCatchesUp(t *testing.T) {
	c := &cluster{nodes: map[uint64]*Node{}}
	for _, id := range []uint64{1, 2, 3} {
		tail := Entry{Index: 2, Term: 2, Data: []byte("winning tail")}
		if id == 3 {
			tail = Entry{Index: 2, Term: 1, Data: []byte("old tail")}
		}
		n, err := New(Config{
			ID: id, Peers: []uint64{1, 2, 3}, Term: 2, Applied: 1,
			Log:  []Entry{{Index: 1, Term: 1, Data: []byte("common prefix")}, tail},
			Rand: func(int) int { return 0 },
		})
		if err != nil {
			t.Fatal(err)
		}
		n.ticks = uint64(n.electionTicks) // past the boot lease
		c.nodes[id] = n
	}

	rejected := false
	c.drop = func(m Message) bool {
		if m.Type == MsgAppResp && m.From == 3 && m.Index == 2 && m.Reject {
			rejected = true
		}
		return false
	}
	lead := c.nodes[1]
	lead.startElection()
	c.take(lead)
	c.flush()
	c.run(3)

	if !rejected {
		t.Fatal("expected an initial reject from the follower with a divergent tail")
	}
	f := c.nodes[3]
	if f.Commit() != lead.Commit() || f.Commit() < 3 {
		t.Fatalf("follower commit %d, leader commit %d", f.Commit(), lead.Commit())
	}
	common, commonOK := f.Entry(1)
	tail, tailOK := f.Entry(2)
	if !commonOK || string(common.Data) != "common prefix" || !tailOK || tail.Term != 2 || string(tail.Data) != "winning tail" {
		t.Fatalf("unexpected repaired log: prefix %+v, tail %+v", common, tail)
	}
}

func TestRejectHintSkipsATerm(t *testing.T) {
	f := follower(t, 1, 1, 2, 2, 2)
	if got := f.findConflictByTerm(5, 1); got != 2 {
		t.Fatalf("hint %d, want 2", got)
	}
	f.Step(Message{Type: MsgApp, From: 3, To: 2, Term: 3, Index: 5, LogTerm: 3})
	for _, m := range f.Ready().Messages {
		if m.Type == MsgAppResp && (!m.Reject || m.Match != 5 || m.LogTerm != 2) {
			t.Fatalf("reply %+v", m)
		}
	}
}

func TestRemovedLeaderStepsDown(t *testing.T) {
	c := newCluster(t)
	c.run(30)
	lead := c.leader(t)
	idx, ok := lead.ProposeConf(ConfChange{Op: ConfRemove, ID: lead.ID()})
	if !ok {
		t.Fatal("remove refused")
	}
	c.take(lead)
	c.flush()
	if lead.Commit() < idx || lead.Role() == Leader {
		t.Fatalf("commit %d role %d after removing itself", lead.Commit(), lead.Role())
	}
	old := lead.ID()
	c.run(40)
	next := c.leader(t)
	if next.ID() == old || len(next.Voters()) != 2 {
		t.Fatalf("leader %d voters %v", next.ID(), next.Voters())
	}
}

func TestLearnerCatchesUpBySnapshotThenPromotes(t *testing.T) {
	c := newCluster(t)
	c.run(30)
	lead := c.leader(t)
	for i := 0; i < 8; i++ {
		if _, ok := lead.Propose([]byte{byte(i)}); !ok {
			t.Fatal("propose")
		}
		c.run(2)
	}
	idx := lead.Applied()
	if idx == 0 || !lead.Compact(idx, []byte("snap-bytes")) {
		t.Fatalf("compact applied %d", idx)
	}
	if _, ok := lead.ProposeConf(ConfChange{Op: ConfAddLearner, ID: 4, URL: "http://n4"}); !ok {
		t.Fatal("add learner")
	}
	n4 := newNode(t, 4, []uint64{1, 2, 3})
	c.nodes[4] = n4
	c.take(lead)
	for round := 0; round < 40 && n4.Commit() <= idx; round++ {
		c.run(1)
	}
	if n4.snapIndex != idx || string(n4.snapData) != "snap-bytes" || n4.Commit() <= idx {
		t.Fatalf("learner snap %d data %q commit %d", n4.snapIndex, n4.snapData, n4.Commit())
	}
	if n4.IsVoter(4) || !contains(n4.Learners(), 4) {
		t.Fatalf("learner config voters %v learners %v", n4.Voters(), n4.Learners())
	}
	if _, ok := lead.ProposeConf(ConfChange{Op: ConfPromote, ID: 4}); !ok {
		t.Fatal("promote refused")
	}
	c.take(lead)
	c.run(10)
	for _, n := range c.ns() {
		if !n.IsVoter(4) {
			t.Fatalf("node %d voters %v", n.ID(), n.Voters())
		}
	}
}

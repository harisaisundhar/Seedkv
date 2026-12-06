// Package raft is a single-group Raft state machine.
// It has no goroutines, clock, or disk. The driver persists Ready, then sends.
package raft

import (
	"sort"
	"strconv"
	"strings"

	"github.com/harisaisundhar/seedkv/internal/bugs"
)

const (
	EntryNormal byte = 0
	EntryNoop   byte = 1
	EntryConf   byte = 2
)

const (
	MsgVote uint8 = iota + 1
	MsgVoteResp
	MsgPreVote
	MsgPreVoteResp
	MsgApp
	MsgAppResp
	MsgHeartbeat
	MsgHeartbeatResp
	MsgSnap
)

const (
	Follower uint8 = iota
	Candidate
	Leader
)

const (
	ConfAddLearner byte = 1
	ConfPromote    byte = 2
	ConfRemove     byte = 3
)

const (
	maxBatch     = 64
	promoteSlack = 100
)

// Entry is one log record. Index 0 does not exist; the log starts at 1.
type Entry struct {
	Index uint64
	Term  uint64
	Type  byte
	Data  []byte
}

// HardState is what must be durable before a vote response is sent.
// Commit is intentionally absent: it is re-learned from the leader.
type HardState struct {
	Term uint64
	Vote uint64
}

// Message is one RPC. Index and LogTerm describe the entry before Entries.
// On a rejected MsgAppResp, Match is the follower's hint and LogTerm its term there.
// On MsgApp and MsgAppResp, Context is the leader tick the append was sent at.
// On MsgHeartbeat and MsgHeartbeatResp, Context is a read id.
type Message struct {
	Type     uint8
	From, To uint64
	Term     uint64
	LogTerm  uint64
	Index    uint64
	Entries  []Entry
	Commit   uint64
	Reject   bool
	Match    uint64
	Context  uint64
	Data     []byte   `json:",omitempty"`
	Voters   []uint64 `json:",omitempty"`
	Learners []uint64 `json:",omitempty"`
}

// Snapshot is a compacted prefix. Data is the state machine at Index.
type Snapshot struct {
	Index    uint64
	Term     uint64
	Voters   []uint64
	Learners []uint64
	Data     []byte
}

// ReadState is a linearizable-read index that has been confirmed.
type ReadState struct {
	ID    uint64
	Index uint64
}

// Ready is the unit the driver must persist, send, and apply, in that order.
type Ready struct {
	HardState  *HardState
	Entries    []Entry
	Snapshot   *Snapshot
	Messages   []Message
	Committed  []Entry
	ReadStates []ReadState
}

// ConfChange is one single-server membership change.
type ConfChange struct {
	Op  byte
	ID  uint64
	URL string
}

// Config builds a node. Peers are the voters when there is no snapshot.
// Applied is the durable applied index of the state machine.
type Config struct {
	ID           uint64
	Peers        []uint64
	Term, Vote   uint64
	Log          []Entry
	Applied      uint64
	SnapIndex    uint64
	SnapTerm     uint64
	SnapVoters   []uint64
	SnapLearners []uint64
	// SnapData is the state machine at SnapIndex, sent to peers that are behind it.
	SnapData []byte

	ElectionTicks  int
	HeartbeatTicks int
	// MaxDriftPPM bounds the clock-rate difference between any two nodes.
	// It sets the lease margin. Default 500.
	MaxDriftPPM int
	Rand        func(int) int

	// PreVote and CheckQuorum are on unless disabled. The simulator turns both
	// off on odd seeds, where deposed leaders linger.
	DisablePreVote     bool
	DisableCheckQuorum bool
	// LeaseReads serves ReadIndex from the leader lease when it is valid,
	// skipping the heartbeat round. It needs CheckQuorum.
	LeaseReads bool
}

type progress struct {
	next, match uint64
	ack         uint64 // newest leader tick (plus one) this peer acknowledged in this term
	snapWait    int
}

type pendingRead struct {
	id, index uint64
	acks      map[uint64]bool
}

type conf struct {
	voters, learners []uint64
}

// Node is one Raft peer.
type Node struct {
	id     uint64
	role   uint8
	term   uint64
	vote   uint64
	leader uint64

	log         []Entry // log[0] is the snapshot sentinel; log[i].Index == snapIndex+i
	snapIndex   uint64
	snapTerm    uint64
	snapData    []byte
	snapPending bool
	base, cur   conf // base is the configuration at snapIndex; cur adds every conf entry in the log

	commit, applied, unstable uint64
	hsDirty                   bool

	ticks            uint64
	electionElapsed  int
	electionTimeout  int
	heartbeatElapsed int
	electionTicks    int
	heartbeatTicks   int
	leaseMargin      int
	rand             func(int) int

	votes   map[uint64]bool
	prevote bool
	prs     map[uint64]*progress
	recent  map[uint64]bool
	msgs    []Message
	reads   []ReadState
	pending []*pendingRead

	preVote, checkQuorum, leaseReads bool
}

func New(cfg Config) (*Node, error) {
	if cfg.Rand == nil || cfg.ID == 0 {
		return nil, errConfig
	}
	base := conf{voters: sorted(cfg.Peers)}
	if cfg.SnapIndex > 0 && len(cfg.SnapVoters) > 0 {
		base = conf{voters: sorted(cfg.SnapVoters), learners: sorted(cfg.SnapLearners)}
	}
	if len(base.voters) == 0 {
		return nil, errConfig
	}
	n := &Node{
		id: cfg.ID, term: cfg.Term, vote: cfg.Vote,
		snapIndex: cfg.SnapIndex, snapTerm: cfg.SnapTerm, base: base,
		snapData:      append([]byte(nil), cfg.SnapData...),
		electionTicks: cfg.ElectionTicks, heartbeatTicks: cfg.HeartbeatTicks,
		rand:   cfg.Rand,
		recent: map[uint64]bool{},
		// B06 drops PreVote even when the config asks for it.
		preVote:     !cfg.DisablePreVote && !bugs.B06,
		checkQuorum: !cfg.DisableCheckQuorum,
		leaseReads:  cfg.LeaseReads,
	}
	if n.leaseReads && !n.checkQuorum && !bugs.B05 {
		// A lease is safe only while followers refuse votes during it, which
		// they do only with CheckQuorum on.
		n.leaseReads = false
	}
	if n.electionTicks <= 0 {
		n.electionTicks = 10
	}
	if n.heartbeatTicks <= 0 {
		n.heartbeatTicks = 1
	}
	drift := cfg.MaxDriftPPM
	if drift <= 0 {
		drift = 500
	}
	n.leaseMargin = (n.electionTicks*2*drift + 999_999) / 1_000_000
	if 2*n.leaseMargin >= n.electionTicks {
		return nil, errConfig
	}
	n.log = []Entry{{Index: n.snapIndex, Term: n.snapTerm}}
	for _, e := range cfg.Log {
		if e.Index != n.last()+1 {
			return nil, errConfig
		}
		n.log = append(n.log, copyEntry(e))
	}
	if cfg.Applied < n.snapIndex || cfg.Applied > n.last() {
		return nil, errConfig
	}
	n.commit = cfg.Applied
	n.applied = cfg.Applied
	n.unstable = n.last() + 1
	n.recomputeConf()
	n.resetElection()
	return n, nil
}

var errConfig = errStr("raft: bad config")

type errStr string

func (e errStr) Error() string { return string(e) }

func (n *Node) ID() uint64             { return n.id }
func (n *Node) Role() uint8            { return n.role }
func (n *Node) Term() uint64           { return n.term }
func (n *Node) Vote() uint64           { return n.vote }
func (n *Node) Leader() uint64         { return n.leader }
func (n *Node) Commit() uint64         { return n.commit }
func (n *Node) Applied() uint64        { return n.applied }
func (n *Node) LastIndex() uint64      { return n.last() }
func (n *Node) Voters() []uint64       { return append([]uint64(nil), n.cur.voters...) }
func (n *Node) Learners() []uint64     { return append([]uint64(nil), n.cur.learners...) }
func (n *Node) IsVoter(id uint64) bool { return contains(n.cur.voters, id) }

// Progress is a leader's view of one peer.
type Progress struct {
	Match, Next uint64
}

// Progress returns the leader's per-peer replication state; nil on a follower.
func (n *Node) Progress() map[uint64]Progress {
	if n.role != Leader {
		return nil
	}
	out := make(map[uint64]Progress, len(n.prs))
	for id, pr := range n.prs {
		out[id] = Progress{Match: pr.match, Next: pr.next}
	}
	return out
}

// FirstIndex is the first entry still in the log. A snapshot covers everything below it.
func (n *Node) FirstIndex() uint64 { return n.snapIndex + 1 }

// ConfAt is the configuration in force at index, for a snapshot taken there.
func (n *Node) ConfAt(index uint64) (voters, learners []uint64) {
	c := n.confAt(index)
	return c.voters, c.learners
}

func (n *Node) Entry(i uint64) (Entry, bool) {
	e, ok := n.entryAt(i)
	if !ok {
		return Entry{}, false
	}
	return copyEntry(e), true
}

func (n *Node) Tick() {
	n.ticks++
	if n.role == Leader {
		for _, id := range n.members() {
			if pr := n.prs[id]; pr != nil && pr.snapWait > 0 {
				pr.snapWait--
			}
		}
		n.heartbeatElapsed++
		n.electionElapsed++
		if n.heartbeatElapsed >= n.heartbeatTicks {
			n.heartbeatElapsed = 0
			n.bcast()
		}
		if n.electionElapsed >= n.electionTimeout {
			n.electionElapsed = 0
			if n.checkQuorum && !bugs.B07 && !n.quorumActive() {
				n.becomeFollower(n.term, n.vote)
				return
			}
			n.recent = map[uint64]bool{}
		}
		return
	}
	n.electionElapsed++
	if n.electionElapsed >= n.electionTimeout && n.IsVoter(n.id) {
		n.campaign()
	}
}

func (n *Node) Step(m Message) {
	switch {
	case m.Term > n.term:
		// A node that has a live leader, or has just booted, ignores vote requests
		// from a higher term. This is what keeps a leader's lease safe.
		if (m.Type == MsgVote || m.Type == MsgPreVote) && n.inLease() {
			return
		}
		switch {
		case m.Type == MsgPreVote:
		case m.Type == MsgPreVoteResp && !m.Reject:
		default:
			n.becomeFollower(m.Term, 0)
		}
	case m.Term < n.term:
		switch m.Type {
		case MsgApp, MsgHeartbeat, MsgSnap:
			n.send(Message{Type: MsgAppResp, From: n.id, To: m.From, Term: n.term})
		case MsgVote:
			n.send(Message{Type: MsgVoteResp, From: n.id, To: m.From, Term: n.term, Reject: true})
		case MsgPreVote:
			n.send(Message{Type: MsgPreVoteResp, From: n.id, To: m.From, Term: n.term, Reject: true})
		}
		return
	}
	switch m.Type {
	case MsgPreVote:
		n.onPreVote(m)
	case MsgPreVoteResp:
		n.onPreVoteResp(m)
	case MsgVote:
		n.onVote(m)
	case MsgVoteResp:
		n.onVoteResp(m)
	case MsgApp:
		n.onApp(m)
	case MsgAppResp:
		n.onAppResp(m)
	case MsgHeartbeat:
		n.onHeartbeat(m)
	case MsgHeartbeatResp:
		n.onHeartbeatResp(m)
	case MsgSnap:
		n.onSnap(m)
	}
}

// Propose appends a client command. The index is meaningful only when ok.
func (n *Node) Propose(data []byte) (uint64, bool) {
	if n.role != Leader {
		return 0, false
	}
	e := n.appendLocal(Entry{Type: EntryNormal, Term: n.term, Data: data})
	n.maybeCommit()
	n.bcast()
	return e.Index, true
}

// ProposeConf appends one membership change. The change takes effect on append.
// It is refused until this leader has committed an entry of its own term, and
// while an earlier change is uncommitted.
func (n *Node) ProposeConf(cc ConfChange) (uint64, bool) {
	if n.role != Leader || (!bugs.B15 && n.termOf(n.commit) != n.term) || n.busyConf() || !n.allows(cc) {
		return 0, false
	}
	e := n.appendLocal(Entry{Type: EntryConf, Term: n.term, Data: cc.Encode()})
	n.recomputeConf()
	n.maybeCommit()
	n.bcast()
	return e.Index, true
}

// ReadIndex asks for a linearizable read at the current commit index.
// It returns false when this node is not a leader that has committed in its own term.
func (n *Node) ReadIndex(id uint64) bool {
	if n.role != Leader || !n.IsVoter(n.id) || n.termOf(n.commit) != n.term {
		return false
	}
	if bugs.B04 || n.leaseReads && n.leaseValid() {
		n.reads = append(n.reads, ReadState{ID: id, Index: n.commit})
		return true
	}
	pr := &pendingRead{id: id, index: n.commit, acks: map[uint64]bool{n.id: true}}
	if n.countVoters(pr.acks) >= n.quorum() {
		n.reads = append(n.reads, ReadState{ID: id, Index: pr.index})
		return true
	}
	n.pending = append(n.pending, pr)
	for _, p := range n.cur.voters {
		if p == n.id {
			continue
		}
		commit := n.commit
		if pr := n.prs[p]; pr != nil && pr.match < commit {
			commit = pr.match
		}
		n.send(Message{Type: MsgHeartbeat, From: n.id, To: p, Term: n.term, Commit: commit, Context: id})
	}
	return true
}

// Compact drops the log prefix through index. data is the state machine at index,
// which a lagging peer installs.
func (n *Node) Compact(index uint64, data []byte) bool {
	if index <= n.snapIndex || index > n.applied {
		return false
	}
	term := n.termOf(index)
	c := n.confAt(index)
	var suffix []Entry
	if index < n.last() {
		suffix = n.slice(index+1, n.last())
	}
	n.snapIndex = index
	n.snapTerm = term
	n.snapData = append([]byte(nil), data...)
	n.base = c
	n.log = append([]Entry{{Index: index, Term: term}}, suffix...)
	if n.unstable <= index {
		n.unstable = index + 1
	}
	return true
}

func (n *Node) Ready() Ready {
	var rd Ready
	if n.hsDirty {
		hs := HardState{Term: n.term, Vote: n.vote}
		rd.HardState = &hs
	}
	if n.snapPending {
		rd.Snapshot = &Snapshot{
			Index: n.snapIndex, Term: n.snapTerm,
			Voters:   append([]uint64(nil), n.base.voters...),
			Learners: append([]uint64(nil), n.base.learners...),
			Data:     append([]byte(nil), n.snapData...),
		}
	}
	if n.unstable <= n.last() {
		rd.Entries = n.slice(n.unstable, n.last())
	}
	rd.Messages = append([]Message(nil), n.msgs...)
	if n.applied < n.commit {
		rd.Committed = n.slice(n.applied+1, n.commit)
	}
	rd.ReadStates = append([]ReadState(nil), n.reads...)
	return rd
}

// Advance marks rd as persisted, sent, and applied by the driver.
func (n *Node) Advance(rd Ready) {
	if rd.HardState != nil {
		n.hsDirty = false
	}
	if rd.Snapshot != nil {
		n.snapPending = false
	}
	if len(rd.Entries) > 0 {
		n.unstable = rd.Entries[len(rd.Entries)-1].Index + 1
	}
	if len(rd.Committed) > 0 {
		n.applied = rd.Committed[len(rd.Committed)-1].Index
	}
	n.msgs = nil
	n.reads = nil
}

func (n *Node) campaign() {
	if !n.preVote {
		n.startElection()
		return
	}
	n.role = Candidate
	n.leader = 0
	n.prevote = true
	n.votes = map[uint64]bool{n.id: true}
	n.resetElection()
	if n.countVoters(n.votes) >= n.quorum() {
		n.startElection()
		return
	}
	for _, p := range n.cur.voters {
		if p != n.id {
			n.send(Message{
				Type: MsgPreVote, From: n.id, To: p, Term: n.term + 1,
				Index: n.last(), LogTerm: n.termOf(n.last()),
			})
		}
	}
}

func (n *Node) startElection() {
	n.prevote = false
	n.role = Candidate
	n.term++
	n.vote = n.id
	n.hsDirty = true
	n.leader = 0
	n.votes = map[uint64]bool{n.id: true}
	n.resetElection()
	if n.countVoters(n.votes) >= n.quorum() {
		n.becomeLeader()
		return
	}
	for _, p := range n.cur.voters {
		if p != n.id {
			n.send(Message{
				Type: MsgVote, From: n.id, To: p, Term: n.term,
				Index: n.last(), LogTerm: n.termOf(n.last()),
			})
		}
	}
}

func (n *Node) becomeLeader() {
	n.role = Leader
	n.leader = n.id
	n.prevote = false
	n.prs = map[uint64]*progress{}
	n.recent = map[uint64]bool{}
	n.pending = nil
	n.syncProgress()
	n.heartbeatElapsed = 0
	n.electionElapsed = 0
	n.appendLocal(Entry{Type: EntryNoop, Term: n.term})
	n.maybeCommit()
	n.bcast()
}

func (n *Node) becomeFollower(term, vote uint64) {
	n.role = Follower
	n.leader = 0
	n.prevote = false
	n.prs = nil
	n.pending = nil
	n.recent = map[uint64]bool{}
	if term != n.term {
		n.term = term
		n.vote = vote
		n.hsDirty = true
	}
	n.resetElection()
}

func (n *Node) follow(leader uint64) {
	if n.role != Follower {
		n.becomeFollower(n.term, n.vote)
	}
	n.electionElapsed = 0
	n.leader = leader
}

func (n *Node) onPreVote(m Message) {
	if m.Term > n.term && n.logOK(m.LogTerm, m.Index) {
		n.send(Message{Type: MsgPreVoteResp, From: n.id, To: m.From, Term: m.Term})
		return
	}
	n.send(Message{Type: MsgPreVoteResp, From: n.id, To: m.From, Term: n.term, Reject: true})
}

func (n *Node) onPreVoteResp(m Message) {
	if n.role != Candidate || !n.prevote || m.Term != n.term+1 {
		return
	}
	n.votes[m.From] = !m.Reject
	if n.countVoters(n.votes) >= n.quorum() {
		n.startElection()
	}
}

func (n *Node) onVote(m Message) {
	free := n.vote == m.From || (n.vote == 0 && n.leader == 0)
	grant := free && n.logOK(m.LogTerm, m.Index)
	if grant {
		n.vote = m.From
		n.hsDirty = true
		n.resetElection()
	}
	n.send(Message{Type: MsgVoteResp, From: n.id, To: m.From, Term: n.term, Reject: !grant})
}

func (n *Node) onVoteResp(m Message) {
	if n.role != Candidate || n.prevote {
		return
	}
	n.votes[m.From] = !m.Reject
	if n.countVoters(n.votes) >= n.quorum() {
		n.becomeLeader()
	}
}

func (n *Node) onApp(m Message) {
	n.follow(m.From)
	if m.Index < n.commit {
		n.send(Message{Type: MsgAppResp, From: n.id, To: m.From, Term: n.term, Match: n.commit, Context: m.Context})
		return
	}
	if !n.matchTerm(m.Index, m.LogTerm) {
		hint := n.findConflictByTerm(m.Index, m.LogTerm)
		n.send(Message{
			Type: MsgAppResp, From: n.id, To: m.From, Term: n.term, Reject: true,
			Index: m.Index, Match: hint, LogTerm: n.termOf(hint), Context: m.Context,
		})
		return
	}
	for i, e := range m.Entries {
		if e.Index != m.Index+uint64(i)+1 {
			return
		}
	}
	lastNew := m.Index + uint64(len(m.Entries))
	if bugs.B08 && m.Index >= n.commit {
		n.truncate(m.Index + 1)
	}
	// Truncate only at a real conflict. A late, shorter append must not cut entries
	// this node already acknowledged.
	for i, e := range m.Entries {
		if n.matchTerm(e.Index, e.Term) {
			continue
		}
		if e.Index <= n.commit {
			return // a committed entry never changes
		}
		n.truncate(e.Index)
		for _, rest := range m.Entries[i:] {
			n.log = append(n.log, copyEntry(rest))
		}
		n.recomputeConf()
		break
	}
	if m.Commit > n.commit {
		if bugs.B10 {
			n.advanceCommit(m.Commit)
		} else {
			n.advanceCommit(min(m.Commit, lastNew))
		}
	}
	n.send(Message{Type: MsgAppResp, From: n.id, To: m.From, Term: n.term, Match: lastNew, Context: m.Context})
}

func (n *Node) onAppResp(m Message) {
	pr := n.prs[m.From]
	if n.role != Leader || pr == nil {
		return
	}
	if n.IsVoter(m.From) {
		n.recent[m.From] = true
	}
	if m.Context > pr.ack {
		pr.ack = m.Context
	}
	if m.Reject {
		if m.Index <= pr.match || m.Index != pr.next-1 {
			// A rejection may only move an outstanding probe backwards.
			// Never retry synchronously at the acknowledged boundary: the
			// retry would have the same predecessor and could be rejected again.
			return
		}
		next := m.Index
		if probe := n.findConflictByTerm(m.Match, m.LogTerm); probe+1 < next {
			next = probe + 1
		}
		if next < pr.match+1 {
			next = pr.match + 1
		}
		pr.next = next
		n.sendAppend(m.From)
		return
	}
	if bugs.B09 {
		pr.match, pr.next = m.Match, m.Match+1
	} else if m.Match > pr.match {
		pr.match = m.Match
	}
	if pr.next < pr.match+1 {
		pr.next = pr.match + 1
	}
	if pr.match >= n.snapIndex {
		pr.snapWait = 0
	}
	n.maybeCommit()
	if n.role == Leader && pr.next <= n.last() {
		n.sendAppend(m.From)
	}
}

func (n *Node) onHeartbeat(m Message) {
	n.follow(m.From)
	if m.Commit > n.commit {
		n.advanceCommit(min(m.Commit, n.last()))
	}
	n.send(Message{Type: MsgHeartbeatResp, From: n.id, To: m.From, Term: n.term, Context: m.Context})
}

func (n *Node) onHeartbeatResp(m Message) {
	if n.role != Leader || !n.IsVoter(m.From) {
		return
	}
	n.recent[m.From] = true
	keep := n.pending[:0]
	for _, pr := range n.pending {
		if pr.id == m.Context {
			pr.acks[m.From] = true
		}
		if n.countVoters(pr.acks) >= n.quorum() {
			n.reads = append(n.reads, ReadState{ID: pr.id, Index: pr.index})
			continue
		}
		keep = append(keep, pr)
	}
	n.pending = keep
}

func (n *Node) onSnap(m Message) {
	n.follow(m.From)
	if !bugs.B14 {
		if m.Index <= n.commit {
			n.send(Message{Type: MsgAppResp, From: n.id, To: m.From, Term: n.term, Match: n.commit, Context: m.Context})
			return
		}
		if n.matchTerm(m.Index, m.LogTerm) {
			n.advanceCommit(m.Index)
			n.send(Message{Type: MsgAppResp, From: n.id, To: m.From, Term: n.term, Match: m.Index, Context: m.Context})
			return
		}
	}
	n.snapIndex = m.Index
	n.snapTerm = m.LogTerm
	n.snapData = append([]byte(nil), m.Data...)
	n.base = conf{voters: sorted(m.Voters), learners: sorted(m.Learners)}
	n.log = []Entry{{Index: m.Index, Term: m.LogTerm}}
	n.unstable = m.Index + 1
	n.commit = m.Index
	n.applied = m.Index
	n.snapPending = true
	n.recomputeConf()
	n.send(Message{Type: MsgAppResp, From: n.id, To: m.From, Term: n.term, Match: m.Index, Context: m.Context})
}

func (n *Node) maybeCommit() {
	if n.role != Leader {
		return
	}
	idx := n.quorumIndex()
	if idx <= n.commit {
		return
	}
	if bugs.B01 || n.termOf(idx) == n.term {
		n.advanceCommit(idx)
	}
}

func (n *Node) advanceCommit(idx uint64) {
	if idx > n.last() {
		idx = n.last()
	}
	if idx <= n.commit {
		return
	}
	n.commit = idx
	// A leader that removed itself keeps leading until that change commits.
	if n.role == Leader && !n.IsVoter(n.id) && !n.busyConf() {
		n.becomeFollower(n.term, n.vote)
	}
}

func (n *Node) quorumIndex() uint64 {
	a := make([]uint64, 0, len(n.cur.voters))
	for _, p := range n.cur.voters {
		switch {
		case p == n.id:
			a = append(a, n.last())
		case n.prs[p] != nil:
			a = append(a, n.prs[p].match)
		default:
			a = append(a, 0)
		}
	}
	sort.Slice(a, func(i, j int) bool { return a[i] > a[j] })
	return a[n.quorum()-1]
}

// leaseValid reports whether a quorum acknowledged an append sent recently enough
// that no follower in it can have voted for anyone else yet. A follower rejects
// votes for at least electionTicks-1 of its ticks after the append arrives, and
// a restarted node does the same after boot.
func (n *Node) leaseValid() bool {
	acks := make([]uint64, 0, len(n.cur.voters))
	for _, p := range n.cur.voters {
		switch {
		case p == n.id:
			acks = append(acks, n.ticks+1)
		case n.prs[p] != nil:
			acks = append(acks, n.prs[p].ack)
		default:
			acks = append(acks, 0)
		}
	}
	sort.Slice(acks, func(i, j int) bool { return acks[i] > acks[j] })
	q := acks[n.quorum()-1]
	return q != 0 && n.ticks+2+uint64(n.leaseMargin) < q+uint64(n.electionTicks)
}

func (n *Node) bcast() {
	for _, id := range n.members() {
		n.sendAppend(id)
	}
}

func (n *Node) sendAppend(to uint64) {
	pr := n.prs[to]
	if pr == nil {
		return
	}
	if n.snapIndex > 0 && pr.next <= n.snapIndex {
		if pr.snapWait > 0 {
			return
		}
		pr.snapWait = n.electionTicks
		n.send(Message{
			Type: MsgSnap, From: n.id, To: to, Term: n.term,
			Index: n.snapIndex, LogTerm: n.snapTerm, Commit: n.commit, Context: n.ticks + 1,
			Data:     append([]byte(nil), n.snapData...),
			Voters:   append([]uint64(nil), n.base.voters...),
			Learners: append([]uint64(nil), n.base.learners...),
		})
		return
	}
	prev := pr.next - 1
	var ents []Entry
	if pr.next <= n.last() {
		ents = n.slice(pr.next, min(n.last(), pr.next+maxBatch-1))
	}
	n.send(Message{
		Type: MsgApp, From: n.id, To: to, Term: n.term,
		Index: prev, LogTerm: n.termOf(prev),
		Entries: ents, Commit: n.commit, Context: n.ticks + 1,
	})
}

func (n *Node) appendLocal(e Entry) Entry {
	e.Index = n.last() + 1
	e.Data = append([]byte(nil), e.Data...)
	n.log = append(n.log, e)
	return e
}

func (n *Node) truncate(from uint64) {
	if from <= n.snapIndex || from > n.last() {
		return
	}
	n.log = n.log[:from-n.snapIndex]
	if n.unstable > from {
		n.unstable = from
	}
}

// inLease is true while this node has a live leader, and for the first election
// timeout after boot, when it cannot know whether it had one.
func (n *Node) inLease() bool {
	if !n.checkQuorum || n.electionElapsed >= n.electionTimeout {
		return false
	}
	return n.leader != 0 || n.ticks < uint64(n.electionTicks)
}

func (n *Node) logOK(term, index uint64) bool {
	my := n.termOf(n.last())
	if term != my {
		return term > my
	}
	return index >= n.last()
}

func (n *Node) quorumActive() bool {
	k := 0
	for _, p := range n.cur.voters {
		if p == n.id || n.recent[p] {
			k++
		}
	}
	return k >= n.quorum()
}

func (n *Node) countVoters(set map[uint64]bool) int {
	k := 0
	for _, p := range n.cur.voters {
		if set[p] {
			k++
		}
	}
	return k
}

func (n *Node) quorum() int { return len(n.cur.voters)/2 + 1 }

func (n *Node) resetElection() {
	n.electionElapsed = 0
	n.electionTimeout = n.electionTicks + n.rand(n.electionTicks)
}

// findConflictByTerm returns the largest index at or below index whose term is at
// most term. A rejected append skips a whole term this way, not one entry.
func (n *Node) findConflictByTerm(index, term uint64) uint64 {
	if index > n.last() {
		index = n.last()
	}
	for index > n.snapIndex {
		if n.termOf(index) <= term {
			return index
		}
		index--
	}
	return n.snapIndex
}

func (n *Node) members() []uint64 {
	out := make([]uint64, 0, len(n.cur.voters)+len(n.cur.learners))
	for _, id := range n.cur.voters {
		if id != n.id {
			out = append(out, id)
		}
	}
	for _, id := range n.cur.learners {
		if id != n.id {
			out = append(out, id)
		}
	}
	return out
}

func (n *Node) syncProgress() {
	keep := map[uint64]bool{}
	for _, id := range n.members() {
		keep[id] = true
		if n.prs[id] == nil {
			n.prs[id] = &progress{next: n.last() + 1}
		}
	}
	for id := range n.prs {
		if !keep[id] {
			delete(n.prs, id)
		}
	}
}

func (n *Node) recomputeConf() {
	n.cur = n.confAt(n.last())
	if n.role == Leader {
		n.syncProgress()
	}
}

func (n *Node) confAt(index uint64) conf {
	c := conf{voters: append([]uint64(nil), n.base.voters...), learners: append([]uint64(nil), n.base.learners...)}
	for i := n.snapIndex + 1; i <= index && i <= n.last(); i++ {
		e := n.log[i-n.snapIndex]
		if e.Type != EntryConf {
			continue
		}
		if cc, ok := ParseConf(e.Data); ok {
			c = c.apply(cc)
		}
	}
	return c
}

func (n *Node) busyConf() bool {
	for i := n.commit + 1; i <= n.last(); i++ {
		if e, ok := n.entryAt(i); ok && e.Type == EntryConf {
			return true
		}
	}
	return false
}

func (n *Node) allows(cc ConfChange) bool {
	if cc.ID == 0 {
		return false
	}
	voter, learner := contains(n.cur.voters, cc.ID), contains(n.cur.learners, cc.ID)
	switch cc.Op {
	case ConfAddLearner:
		return !voter && !learner
	case ConfPromote:
		// A far-behind voter would stall commits, so promote only a caught-up learner.
		pr := n.prs[cc.ID]
		return learner && pr != nil && pr.match > 0 && pr.match+promoteSlack >= n.commit
	case ConfRemove:
		return learner || (voter && len(n.cur.voters) > 1)
	}
	return false
}

func (c conf) apply(cc ConfChange) conf {
	switch cc.Op {
	case ConfAddLearner:
		if !contains(c.voters, cc.ID) && !contains(c.learners, cc.ID) {
			c.learners = sorted(append(c.learners, cc.ID))
		}
	case ConfPromote:
		if contains(c.learners, cc.ID) {
			c.learners = without(c.learners, cc.ID)
			c.voters = sorted(append(c.voters, cc.ID))
		}
	case ConfRemove:
		c.voters = without(c.voters, cc.ID)
		c.learners = without(c.learners, cc.ID)
	}
	return c
}

// Encode writes "learner <id> <url>", "promote <id>", or "remove <id>".
func (cc ConfChange) Encode() []byte {
	id := strconv.FormatUint(cc.ID, 10)
	switch cc.Op {
	case ConfAddLearner:
		return []byte("learner " + id + " " + cc.URL)
	case ConfPromote:
		return []byte("promote " + id)
	default:
		return []byte("remove " + id)
	}
}

func ParseConf(data []byte) (ConfChange, bool) {
	f := strings.Fields(string(data))
	if len(f) < 2 {
		return ConfChange{}, false
	}
	id, err := strconv.ParseUint(f[1], 10, 64)
	if err != nil || id == 0 {
		return ConfChange{}, false
	}
	switch {
	case f[0] == "learner" && len(f) == 3:
		return ConfChange{Op: ConfAddLearner, ID: id, URL: f[2]}, true
	case f[0] == "promote" && len(f) == 2:
		return ConfChange{Op: ConfPromote, ID: id}, true
	case f[0] == "remove" && len(f) == 2:
		return ConfChange{Op: ConfRemove, ID: id}, true
	}
	return ConfChange{}, false
}

func (n *Node) last() uint64 { return n.snapIndex + uint64(len(n.log)-1) }

func (n *Node) entryAt(i uint64) (Entry, bool) {
	if i <= n.snapIndex || i > n.last() {
		return Entry{}, false
	}
	return n.log[i-n.snapIndex], true
}

func (n *Node) matchTerm(i, term uint64) bool {
	if i == n.snapIndex {
		return term == n.snapTerm
	}
	e, ok := n.entryAt(i)
	return ok && e.Term == term
}

func (n *Node) termOf(i uint64) uint64 {
	if i == n.snapIndex {
		return n.snapTerm
	}
	e, ok := n.entryAt(i)
	if !ok {
		return 0
	}
	return e.Term
}

func (n *Node) slice(lo, hi uint64) []Entry {
	if lo <= n.snapIndex || lo > hi || hi > n.last() {
		return nil
	}
	out := make([]Entry, 0, hi-lo+1)
	for i := lo; i <= hi; i++ {
		out = append(out, copyEntry(n.log[i-n.snapIndex]))
	}
	return out
}

func (n *Node) send(m Message) { n.msgs = append(n.msgs, m) }

func copyEntry(e Entry) Entry {
	e.Data = append([]byte(nil), e.Data...)
	return e
}

func contains(list []uint64, id uint64) bool {
	for _, v := range list {
		if v == id {
			return true
		}
	}
	return false
}

func without(list []uint64, id uint64) []uint64 {
	out := make([]uint64, 0, len(list))
	for _, v := range list {
		if v != id {
			out = append(out, v)
		}
	}
	return out
}

func sorted(list []uint64) []uint64 {
	out := append([]uint64(nil), list...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func min(a, b uint64) uint64 {
	if a < b {
		return a
	}
	return b
}

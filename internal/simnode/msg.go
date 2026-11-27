// Package simnode runs seedkv inside the simulator: KV nodes that drive the
// real replica (Raft, log store, engine) on simulated disks, clients that
// record a history for Porcupine, and an admin that changes membership.
package simnode

import (
	"fmt"

	"github.com/harisaisundhar/seedkv/check"
	"github.com/harisaisundhar/seedkv/internal/raft"
)

// RaftMsg carries a Raft message between simulated nodes.
type RaftMsg struct{ M raft.Message }

var msgNames = map[uint8]string{
	raft.MsgVote: "Vote", raft.MsgVoteResp: "VoteResp", raft.MsgPreVote: "PreVote",
	raft.MsgPreVoteResp: "PreVoteResp", raft.MsgApp: "App", raft.MsgAppResp: "AppResp",
	raft.MsgHeartbeat: "Heartbeat", raft.MsgHeartbeatResp: "HeartbeatResp", raft.MsgSnap: "Snap",
}

func (r RaftMsg) String() string {
	m := r.M
	s := fmt.Sprintf("%s{term=%d", msgNames[m.Type], m.Term)
	switch m.Type {
	case raft.MsgApp:
		s += fmt.Sprintf(" idx=%d lt=%d n=%d commit=%d", m.Index, m.LogTerm, len(m.Entries), m.Commit)
	case raft.MsgAppResp:
		s += fmt.Sprintf(" match=%d", m.Match)
		if m.Reject {
			s += " reject"
		}
	case raft.MsgSnap:
		s += fmt.Sprintf(" idx=%d lt=%d bytes=%d", m.Index, m.LogTerm, len(m.Data))
	case raft.MsgVote, raft.MsgPreVote:
		s += fmt.Sprintf(" last=%d lt=%d", m.Index, m.LogTerm)
	case raft.MsgVoteResp, raft.MsgPreVoteResp:
		if m.Reject {
			s += " reject"
		}
	}
	return s + "}"
}

// ReqKind is a client request.
type ReqKind uint8

const (
	ReqGet ReqKind = iota + 1
	ReqPut
	ReqDelete
	ReqCAS
	ReqScan
	ReqRegister
	ReqConf
	ReqStatus
)

// Req is a client or admin request.
type Req struct {
	ID           uint64
	Kind         ReqKind
	Session, Seq uint64
	Key, Value   string
	Expect       string
	Absent       bool
	Conf         raft.ConfChange
}

func (r Req) String() string {
	switch r.Kind {
	case ReqRegister:
		return fmt.Sprintf("Register{#%d}", r.ID)
	case ReqConf:
		return fmt.Sprintf("Conf{#%d %s}", r.ID, r.Conf.Encode())
	case ReqStatus:
		return fmt.Sprintf("Status{#%d}", r.ID)
	case ReqScan:
		return fmt.Sprintf("Scan{#%d from=%s}", r.ID, r.Key)
	}
	in := check.Input{Kind: check.OpKind(r.Kind), Key: r.Key, Value: r.Value, Expect: r.Expect, ExpectAbsent: r.Absent}
	return fmt.Sprintf("Req{#%d s=%d/%d %s}", r.ID, r.Session, r.Seq, in)
}

// Code is a response status.
type Code uint8

const (
	CodeOK Code = iota
	CodeNotLeader
	CodeUnknown // the outcome is not known here; retry with the same seq
	CodeExpired
	CodeRefused
)

var codeNames = []string{"OK", "NotLeader", "Unknown", "Expired", "Refused"}

// Resp answers a Req.
type Resp struct {
	ID       uint64
	Code     Code
	Hint     uint64
	OK       bool   // CAS swapped
	Found    bool   // Get found; Delete existed
	Value    string // Get
	Session  uint64 // Register
	Voters   []uint64
	Learners []uint64
}

func (r Resp) String() string {
	s := fmt.Sprintf("Resp{#%d %s", r.ID, codeNames[r.Code])
	if r.Code == CodeNotLeader {
		s += fmt.Sprintf(" hint=%d", r.Hint)
	}
	if r.Code == CodeOK {
		s += fmt.Sprintf(" ok=%t found=%t", r.OK, r.Found)
		if r.Value != "" {
			s += " v=" + r.Value
		}
		if r.Session != 0 {
			s += fmt.Sprintf(" session=%d", r.Session)
		}
	}
	return s + "}"
}

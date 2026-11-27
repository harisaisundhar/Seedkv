// Package kv is the replicated state machine: keys with versions, plus the
// client session table (Ongaro's thesis §6.3) that makes retries exactly-once.
// Everything lives in the engine, so checkpoints and snapshots carry sessions.
package kv

import (
	"bytes"
	"encoding/binary"
	"strconv"

	"github.com/harisaisundhar/seedkv/internal/bugs"
	"github.com/harisaisundhar/seedkv/internal/engine"
)

// ErrCode is a command's outcome.
type ErrCode uint8

const (
	OK ErrCode = iota
	// ErrPrecondition: a CAS did not match. Result.Prev holds the current value.
	ErrPrecondition
	// ErrSessionExpired: the session is unknown or expired; the client registers again.
	ErrSessionExpired
	// ErrBadCommand: the entry did not decode. It is skipped on every replica alike.
	ErrBadCommand
	// ErrStale: a sequence number older than the session's last one.
	ErrStale
)

// Result is what applying a command did.
type Result struct {
	Err         ErrCode
	ClientID    uint64 // Register: the new session id
	Version     uint64 // Put, CAS: the new version; failed CAS: the current version
	PrevVersion uint64 // Put: the version it replaced, 0 if none
	Existed     bool   // Delete: the key was there
	Prev        []byte // failed CAS: the current value
	// Executed is false when the command was answered from the session cache.
	Executed bool
}

// DefaultSessionTTL is how long a session lives without a write, in log time.
const DefaultSessionTTL = int64(10 * 60 * 1000)

var (
	sessionPrefix = []byte("\x00s/")
	memberPrefix  = []byte("\x00c/")
	clockKey      = []byte("\x00m/clock")
)

// StateMachine applies commands to an engine. Single-threaded.
type StateMachine struct {
	eng engine.DB
	ttl int64
}

// New wraps eng. ttl <= 0 means DefaultSessionTTL.
func New(eng engine.DB, ttl int64) *StateMachine {
	if ttl <= 0 {
		ttl = DefaultSessionTTL
	}
	return &StateMachine{eng: eng, ttl: ttl}
}

func (s *StateMachine) Engine() engine.DB { return s.eng }
func (s *StateMachine) Applied() uint64        { return s.eng.AppliedIndex() }

// Get reads a user key. The caller has already made the read linearizable.
func (s *StateMachine) Get(key []byte) ([]byte, uint64, bool) {
	if CheckKey(key) != nil {
		return nil, 0, false
	}
	return s.eng.Get(key)
}

// Pair is one scan row.
type Pair struct {
	Key, Value []byte
	Version    uint64
}

// Scan returns up to limit user keys in [start, end), and the key to resume
// from (nil when there is nothing more). Internal keys are never returned.
func (s *StateMachine) Scan(start, end []byte, limit int) ([]Pair, []byte) {
	if limit <= 0 || limit > 10000 {
		limit = 100
	}
	if bytes.Compare(start, []byte{1}) < 0 {
		start = []byte{1}
	}
	var out []Pair
	var next []byte
	s.eng.Scan(start, end, limit+1, func(k, v []byte, ver uint64) bool {
		if len(out) == limit {
			next = append([]byte(nil), k...)
			return false
		}
		out = append(out, Pair{Key: append([]byte(nil), k...), Value: append([]byte(nil), v...), Version: ver})
		return true
	})
	return out, next
}

// Members is the id -> peer address table that membership changes maintain.
func (s *StateMachine) Members() map[uint64]string {
	out := map[uint64]string{}
	end := append(append([]byte(nil), memberPrefix...), 0xff)
	s.eng.Scan(memberPrefix, end, 0, func(k, v []byte, _ uint64) bool {
		if id, err := strconv.ParseUint(string(k[len(memberPrefix):]), 10, 64); err == nil {
			out[id] = string(v)
		}
		return true
	})
	return out
}

func memberKey(id uint64) []byte {
	return strconv.AppendUint(append([]byte(nil), memberPrefix...), id, 10)
}

// SetMember records a peer address at index (a conf-change entry).
func (s *StateMachine) SetMember(index, id uint64, addr string) error {
	return s.eng.Apply(engine.Batch{Ops: []engine.Op{{Kind: engine.Put, Key: memberKey(id), Value: []byte(addr), Version: index}}}, index)
}

// RemoveMember forgets a peer at index.
func (s *StateMachine) RemoveMember(index, id uint64) error {
	return s.eng.Apply(engine.Batch{Ops: []engine.Op{{Kind: engine.Delete, Key: memberKey(id), Version: index}}}, index)
}

// Mark advances the applied index for an entry that changes no keys.
func (s *StateMachine) Mark(index uint64) error {
	return s.eng.Apply(engine.Batch{}, index)
}

type session struct {
	lastSeq    uint64
	lastActive int64
	last       Result
}

func sessionKey(id uint64) []byte {
	return binary.BigEndian.AppendUint64(append([]byte(nil), sessionPrefix...), id)
}

// Apply executes the command in data at index.
func (s *StateMachine) Apply(index uint64, data []byte) (Result, error) {
	c, err := Decode(data)
	if err != nil {
		return Result{Err: ErrBadCommand}, s.Mark(index)
	}
	var b engine.Batch
	now, pruned := s.clock()
	if c.LeaderTimeUnixMs > now {
		now = c.LeaderTimeUnixMs
	}
	if now-pruned >= s.ttl/10 {
		s.expire(now, &b)
		pruned = now
	}
	b.Ops = append(b.Ops, engine.Op{Kind: engine.Put, Key: clockKey, Value: encodeClock(now, pruned)})

	if c.Kind == Register {
		res := Result{ClientID: index, Executed: true}
		b.Ops = append(b.Ops, s.putSession(index, session{lastActive: now, last: res}))
		return res, s.eng.Apply(b, index)
	}
	if c.Kind == Noop {
		return Result{Executed: true}, s.eng.Apply(b, index)
	}
	var sess *session
	if c.ClientID != 0 {
		sess = s.session(c.ClientID)
		if sess != nil && sess.lastActive < now-s.ttl {
			sess = nil
		}
		switch {
		case sess == nil:
			// Unknown or expired. A retry of an applied write may be in flight,
			// so refuse it; the client registers a new session.
			b.Ops = append(b.Ops, engine.Op{Kind: engine.Delete, Key: sessionKey(c.ClientID)})
			return Result{Err: ErrSessionExpired}, s.eng.Apply(b, index)
		case !bugs.B11 && c.Seq == sess.lastSeq:
			sess.lastActive = now
			b.Ops = append(b.Ops, s.putSession(c.ClientID, *sess))
			return sess.last, s.eng.Apply(b, index)
		case !bugs.B11 && c.Seq < sess.lastSeq:
			return Result{Err: ErrStale}, s.eng.Apply(b, index)
		}
	}
	res := s.exec(index, c, &b)
	res.Executed = true
	if sess != nil {
		cached := res
		cached.Executed = false
		b.Ops = append(b.Ops, s.putSession(c.ClientID, session{lastSeq: c.Seq, lastActive: now, last: cached}))
	}
	return res, s.eng.Apply(b, index)
}

func (s *StateMachine) exec(index uint64, c Command, b *engine.Batch) Result {
	cur, ver, found := s.eng.Get(c.Key)
	switch c.Kind {
	case Put:
		b.Ops = append(b.Ops, engine.Op{Kind: engine.Put, Key: c.Key, Value: c.Value, Version: index})
		return Result{Version: index, PrevVersion: ver}
	case Delete:
		if found {
			b.Ops = append(b.Ops, engine.Op{Kind: engine.Delete, Key: c.Key, Version: index})
		}
		return Result{Existed: found}
	default: // CAS
		match := c.ExpectAbsent && !found ||
			!c.ExpectAbsent && found && bytes.Equal(cur, c.Expect) && (c.ExpectVersion == 0 || c.ExpectVersion == ver)
		if !match {
			return Result{Err: ErrPrecondition, Prev: append([]byte(nil), cur...), Version: ver}
		}
		b.Ops = append(b.Ops, engine.Op{Kind: engine.Put, Key: c.Key, Value: c.Value, Version: index})
		return Result{Version: index}
	}
}

// expire queues deletes for every session idle past the TTL. Its schedule is
// log time, so every replica prunes at the same entries.
func (s *StateMachine) expire(now int64, b *engine.Batch) {
	end := append(append([]byte(nil), sessionPrefix...), 0xff)
	s.eng.Scan(sessionPrefix, end, 0, func(k, v []byte, _ uint64) bool {
		if sess, ok := decodeSession(v); ok && sess.lastActive < now-s.ttl {
			b.Ops = append(b.Ops, engine.Op{Kind: engine.Delete, Key: append([]byte(nil), k...)})
		}
		return true
	})
}

func (s *StateMachine) clock() (now, pruned int64) {
	v, _, ok := s.eng.Get(clockKey)
	if !ok || len(v) != 16 {
		return 0, 0
	}
	return int64(binary.LittleEndian.Uint64(v)), int64(binary.LittleEndian.Uint64(v[8:]))
}

func encodeClock(now, pruned int64) []byte {
	b := binary.LittleEndian.AppendUint64(nil, uint64(now))
	return binary.LittleEndian.AppendUint64(b, uint64(pruned))
}

func (s *StateMachine) session(id uint64) *session {
	v, _, ok := s.eng.Get(sessionKey(id))
	if !ok {
		return nil
	}
	sess, ok := decodeSession(v)
	if !ok {
		return nil
	}
	return &sess
}

func (s *StateMachine) putSession(id uint64, sess session) engine.Op {
	b := binary.AppendUvarint(nil, sess.lastSeq)
	b = binary.AppendVarint(b, sess.lastActive)
	b = append(b, encodeResult(sess.last)...)
	return engine.Op{Kind: engine.Put, Key: sessionKey(id), Value: b}
}

func decodeSession(v []byte) (session, bool) {
	r := reader{b: v}
	sess := session{lastSeq: r.uvarint(), lastActive: r.varint()}
	res, ok := decodeResult(r.b)
	if r.err || !ok {
		return session{}, false
	}
	sess.last = res
	return sess, true
}

func encodeResult(r Result) []byte {
	b := []byte{byte(r.Err)}
	if r.Existed {
		b[0] |= 0x80
	}
	b = binary.AppendUvarint(b, r.ClientID)
	b = binary.AppendUvarint(b, r.Version)
	b = binary.AppendUvarint(b, r.PrevVersion)
	return appendBytes(b, r.Prev)
}

func decodeResult(v []byte) (Result, bool) {
	r := reader{b: v}
	f := r.byte()
	res := Result{Err: ErrCode(f & 0x7f), Existed: f&0x80 != 0}
	res.ClientID = r.uvarint()
	res.Version = r.uvarint()
	res.PrevVersion = r.uvarint()
	res.Prev = r.bytes(MaxValue)
	return res, !r.err && len(r.b) == 0
}

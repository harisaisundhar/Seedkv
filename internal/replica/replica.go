// Package replica is the driver both the server and the simulator run: it
// owns one Raft node, its log store, and its state machine, and handles each
// Ready in this order:
//
//	hard state -> snapshot install -> log append -> fsync -> apply -> reads -> Advance -> checkpoint
//
// The caller sends the returned messages only after the call returns, so
// nothing leaves the node before it is durable. One implementation means the
// persistence bugs (B02, B03) and their fixes reach both drivers.
package replica

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/harisaisundhar/seedkv/internal/bugs"
	"github.com/harisaisundhar/seedkv/internal/engine"
	"github.com/harisaisundhar/seedkv/internal/kv"
	"github.com/harisaisundhar/seedkv/internal/logstore"
	"github.com/harisaisundhar/seedkv/internal/raft"
	"github.com/harisaisundhar/seedkv/vfs"
)

const (
	// DefaultSnapAfter is how many applied entries past the last checkpoint trigger a new one.
	DefaultSnapAfter = 10000
	// DefaultKeepEntries is how much log stays behind a checkpoint for slow followers.
	DefaultKeepEntries = 1000
)

// Options opens a replica in Dir on FS. Peers are the initial voters. A node
// joining a running cluster passes the existing voters, without itself, and
// waits to be added as a learner.
type Options struct {
	ID    uint64
	Peers []uint64
	FS    vfs.FS
	Dir   string
	// Rand picks election timeouts; EngineRand picks skiplist heights.
	Rand       func(int) int
	EngineRand func() uint32
	// Engine is "v1" (memory) or "v2" (LSM). Empty means v1.
	Engine string

	SnapAfter   uint64
	KeepEntries uint64
	SegmentSize int64
	SessionTTL  int64

	ElectionTicks, HeartbeatTicks    int
	DisablePreVote, DisableCheckQuor bool
	LeaseReads                       bool
	MaxDriftPPM                      int

	// OnApply sees every applied entry and its result (the simulator's ghost checks).
	OnApply func(e raft.Entry, res kv.Result)
	// OnAppend sees entries once they are written to the log.
	OnAppend func(ents []raft.Entry)
	// OnSnapshot sees every snapshot install, by index.
	OnSnapshot func(index uint64)
	// Buggify, when set, may force rare paths (an early checkpoint).
	Buggify func(site string) bool
}

// ErrCorrupt means the checkpoint and the log disagree beyond repair.
var ErrCorrupt = errors.New("replica: checkpoint and log disagree")

// Replica is single-threaded. Any error it returns is a storage failure: the
// caller must stop using it (fail-stop).
type Replica struct {
	o    Options
	log  *logstore.Store
	eng  engine.DB
	sm   *kv.StateMachine
	raft *raft.Node
	ckpt uint64

	watch   map[uint64]uint64 // proposal index -> term it was proposed in
	outcome map[uint64]outcome
	reads   map[uint64]uint64
	readSeq uint64

	deferredHS   *raft.HardState // B02
	deferredSync bool            // B03
	Report       logstore.RecoveryReport
}

type outcome struct {
	ours bool // the applied entry has the term we proposed in
	data []byte
	res  kv.Result
}

// Open recovers the replica from disk.
func Open(o Options) (*Replica, error) {
	if o.SnapAfter == 0 {
		o.SnapAfter = DefaultSnapAfter
	}
	if o.KeepEntries == 0 {
		o.KeepEntries = DefaultKeepEntries
	}
	var eng engine.DB
	var err error
	switch o.Engine {
	case "", "v1":
		eng, err = engine.OpenV1(o.FS, o.Dir, engine.Options{Rand: o.EngineRand})
	case "v2":
		eng, err = engine.OpenLSM(o.FS, o.Dir, engine.LSMOptions{Rand: o.EngineRand})
	default:
		return nil, fmt.Errorf("engine %q: want v1 or v2", o.Engine)
	}
	if err != nil {
		return nil, err
	}
	log, rep, err := logstore.Open(o.FS, o.Dir, logstore.Options{SegmentSize: o.SegmentSize})
	if err != nil {
		return nil, err
	}
	applied := eng.AppliedIndex()
	var meta snapMeta
	var snapData []byte
	if ref, ok := eng.LastCheckpoint(); ok {
		if meta, err = decodeMeta(ref.Meta); err != nil {
			return nil, err
		}
		if applied+1 < log.FirstIndex() {
			// The log was compacted past this checkpoint: a newer one was lost.
			return nil, fmt.Errorf("%w: checkpoint %d, log starts at %d", ErrCorrupt, applied, log.FirstIndex())
		}
		// The checkpoint is written before the log is cut, so a log that ends
		// before it, or disagrees at it, is an interrupted snapshot install.
		if t, ok := log.TermAt(applied); !ok || t != meta.term {
			if err := log.ApplySnapshot(applied, meta.term); err != nil {
				return nil, err
			}
		}
		if snapData, err = vfs.ReadFile(o.FS, ref.Path); err != nil {
			return nil, err
		}
	} else if log.FirstIndex() > 1 {
		return nil, fmt.Errorf("%w: log starts at %d with no checkpoint", ErrCorrupt, log.FirstIndex())
	}
	ents, err := log.Entries(applied+1, log.LastIndex())
	if err != nil {
		return nil, err
	}
	rn, err := raft.New(raft.Config{
		ID: o.ID, Peers: o.Peers,
		Term: log.Term(), Vote: log.Vote(),
		Log: ents, Applied: applied,
		SnapIndex: applied, SnapTerm: meta.term,
		SnapVoters: meta.voters, SnapLearners: meta.learners, SnapData: snapData,
		ElectionTicks: o.ElectionTicks, HeartbeatTicks: o.HeartbeatTicks,
		DisablePreVote: o.DisablePreVote, DisableCheckQuorum: o.DisableCheckQuor,
		LeaseReads: o.LeaseReads, MaxDriftPPM: o.MaxDriftPPM,
		Rand: o.Rand,
	})
	if err != nil {
		return nil, err
	}
	return &Replica{
		o: o, log: log, eng: eng, sm: kv.New(eng, o.SessionTTL), raft: rn, ckpt: applied,
		watch: map[uint64]uint64{}, outcome: map[uint64]outcome{}, reads: map[uint64]uint64{},
		Report: rep,
	}, nil
}

func (r *Replica) ID() uint64                         { return r.o.ID }
func (r *Replica) Role() uint8                        { return r.raft.Role() }
func (r *Replica) Leader() uint64                     { return r.raft.Leader() }
func (r *Replica) Term() uint64                       { return r.raft.Term() }
func (r *Replica) Commit() uint64                     { return r.raft.Commit() }
func (r *Replica) Applied() uint64                    { return r.sm.Applied() }
func (r *Replica) Checkpoint() uint64                 { return r.ckpt }
func (r *Replica) FirstIndex() uint64                 { return r.raft.FirstIndex() }
func (r *Replica) LastIndex() uint64                  { return r.raft.LastIndex() }
func (r *Replica) Voters() []uint64                   { return r.raft.Voters() }
func (r *Replica) Learners() []uint64                 { return r.raft.Learners() }
func (r *Replica) Progress() map[uint64]raft.Progress { return r.raft.Progress() }
func (r *Replica) Entry(i uint64) (raft.Entry, bool)  { return r.raft.Entry(i) }
func (r *Replica) Members() map[uint64]string         { return r.sm.Members() }
func (r *Replica) Segments() (int, int64)             { return r.log.Segments() }

// Get reads the local state machine; the caller makes it linearizable first.
func (r *Replica) Get(key []byte) ([]byte, uint64, bool) { return r.sm.Get(key) }

// Scan reads the local state machine; see Get.
func (r *Replica) Scan(start, end []byte, limit int) ([]kv.Pair, []byte) {
	return r.sm.Scan(start, end, limit)
}

func (r *Replica) Tick() ([]raft.Message, error) {
	r.raft.Tick()
	return r.drain()
}

func (r *Replica) Step(m raft.Message) ([]raft.Message, error) {
	r.raft.Step(m)
	return r.drain()
}

// StepBatch steps several messages, then persists and syncs once for all of them.
func (r *Replica) StepBatch(ms []raft.Message) ([]raft.Message, error) {
	for _, m := range ms {
		r.raft.Step(m)
	}
	return r.drain()
}

// Propose appends data when this node is leader. ok is false otherwise.
func (r *Replica) Propose(data []byte) (index uint64, msgs []raft.Message, ok bool, err error) {
	idx, ok := r.raft.Propose(data)
	if !ok {
		return 0, nil, false, nil
	}
	r.watch[idx] = r.raft.Term()
	msgs, err = r.drain()
	return idx, msgs, true, err
}

// ProposeBatch appends several proposals with one log write and one fsync
// (group commit). It returns their indexes, or ok false when not leader.
func (r *Replica) ProposeBatch(datas [][]byte) (idx []uint64, msgs []raft.Message, ok bool, err error) {
	for _, d := range datas {
		i, ok := r.raft.Propose(d)
		if !ok {
			break
		}
		r.watch[i] = r.raft.Term()
		idx = append(idx, i)
	}
	if len(idx) == 0 {
		return nil, nil, false, nil
	}
	msgs, err = r.drain()
	return idx, msgs, true, err
}

// ProposeConf appends a membership change when this leader may make one now.
func (r *Replica) ProposeConf(cc raft.ConfChange) (uint64, []raft.Message, bool, error) {
	idx, ok := r.raft.ProposeConf(cc)
	if !ok {
		return 0, nil, false, nil
	}
	r.watch[idx] = r.raft.Term()
	msgs, err := r.drain()
	return idx, msgs, true, err
}

// State reports a proposal made here. done means data was applied at index
// and res is what it did. failed means the outcome is unknown here: another
// entry took the index, or a snapshot covered it. A session makes a retry safe.
// Matching on the term as well as the bytes matters: two Register commands
// are byte-identical, and one from a newer leader can take our index.
func (r *Replica) State(index uint64, data []byte) (done, failed bool, res kv.Result) {
	if out, ok := r.outcome[index]; ok {
		delete(r.outcome, index)
		if out.ours && bytes.Equal(out.data, data) {
			return true, false, out.res
		}
		return false, true, kv.Result{}
	}
	if term, ok := r.watch[index]; ok {
		if e, ok := r.raft.Entry(index); ok && e.Term == term && bytes.Equal(e.Data, data) {
			return false, false, kv.Result{}
		}
		delete(r.watch, index)
	}
	return false, true, kv.Result{}
}

// StartRead begins a linearizable read. ok is false when this node cannot serve one.
func (r *Replica) StartRead() (id uint64, msgs []raft.Message, ok bool, err error) {
	r.readSeq++
	id = r.readSeq
	if !r.raft.ReadIndex(id) {
		return 0, nil, false, nil
	}
	msgs, err = r.drain()
	return id, msgs, true, err
}

// ReadAt is the index a confirmed read must wait for: serve it once Applied reaches it.
func (r *Replica) ReadAt(id uint64) (uint64, bool) {
	idx, ok := r.reads[id]
	return idx, ok
}

// EndRead forgets a read the caller finished with or abandoned.
func (r *Replica) EndRead(id uint64) { delete(r.reads, id) }

func (r *Replica) drain() ([]raft.Message, error) {
	if r.deferredHS != nil {
		if err := r.log.SetHardState(r.deferredHS.Term, r.deferredHS.Vote); err != nil {
			return nil, err
		}
		r.deferredHS = nil
	}
	if r.deferredSync {
		if err := r.log.Sync(); err != nil {
			return nil, err
		}
		r.deferredSync = false
	}
	rd := r.raft.Ready()
	if rd.HardState != nil {
		if bugs.B02 {
			// Write the vote only after its response has gone out.
			hs := *rd.HardState
			r.deferredHS = &hs
		} else if err := r.log.SetHardState(rd.HardState.Term, rd.HardState.Vote); err != nil {
			return nil, err
		}
	}
	if rd.Snapshot != nil {
		if err := r.install(rd.Snapshot); err != nil {
			return nil, err
		}
	}
	if len(rd.Entries) > 0 {
		if err := r.log.Append(rd.Entries); err != nil {
			return nil, err
		}
		if r.o.OnAppend != nil {
			r.o.OnAppend(rd.Entries)
		}
	}
	if bugs.B03 && len(rd.Entries) > 0 {
		r.deferredSync = true // acknowledge first, fsync on the next Ready
	} else if err := r.log.Sync(); err != nil {
		return nil, err
	}
	for _, e := range rd.Committed {
		if err := r.apply(e); err != nil {
			return nil, err
		}
	}
	for _, rs := range rd.ReadStates {
		r.reads[rs.ID] = rs.Index
	}
	r.raft.Advance(rd)
	if err := r.maybeCheckpoint(); err != nil {
		return nil, err
	}
	return rd.Messages, nil
}

// install makes a leader's snapshot durable: the engine checkpoint first,
// then the log boundary. Open finishes the second step after a crash.
func (r *Replica) install(s *raft.Snapshot) error {
	if _, err := r.eng.Restore(bytes.NewReader(s.Data)); err != nil {
		return err
	}
	if r.eng.AppliedIndex() != s.Index {
		return fmt.Errorf("%w: snapshot says %d, payload is at %d", ErrCorrupt, s.Index, r.eng.AppliedIndex())
	}
	if _, err := r.eng.Checkpoint(encodeMeta(snapMeta{s.Term, s.Voters, s.Learners})); err != nil {
		return err
	}
	if err := r.log.ApplySnapshot(s.Index, s.Term); err != nil {
		return err
	}
	r.ckpt = s.Index
	for idx := range r.watch {
		if idx <= s.Index {
			delete(r.watch, idx)
		}
	}
	if r.o.OnSnapshot != nil {
		r.o.OnSnapshot(s.Index)
	}
	return nil
}

func (r *Replica) apply(e raft.Entry) error {
	var res kv.Result
	var err error
	switch e.Type {
	case raft.EntryConf:
		res.Executed = true
		cc, ok := raft.ParseConf(e.Data)
		switch {
		case ok && cc.Op == raft.ConfAddLearner:
			err = r.sm.SetMember(e.Index, cc.ID, cc.URL)
		case ok && cc.Op == raft.ConfRemove:
			err = r.sm.RemoveMember(e.Index, cc.ID)
		default:
			err = r.sm.Mark(e.Index)
		}
	case raft.EntryNoop:
		res.Executed = true
		err = r.sm.Mark(e.Index)
	default:
		res, err = r.sm.Apply(e.Index, e.Data)
	}
	if err != nil {
		return err
	}
	if term, ok := r.watch[e.Index]; ok {
		delete(r.watch, e.Index)
		r.outcome[e.Index] = outcome{ours: e.Term == term, data: e.Data, res: res}
	}
	if r.o.OnApply != nil {
		r.o.OnApply(e, res)
	}
	return nil
}

// maybeCheckpoint writes a checkpoint once enough entries are applied, then
// compacts the in-memory log to it and the on-disk log to KeepEntries behind it.
func (r *Replica) maybeCheckpoint() error {
	applied := r.sm.Applied()
	if applied == 0 || applied <= r.ckpt {
		return nil
	}
	if applied < r.ckpt+r.o.SnapAfter && (r.o.Buggify == nil || !r.o.Buggify("replica.early-checkpoint")) {
		return nil
	}
	term, ok := r.log.TermAt(applied)
	if !ok {
		return nil
	}
	voters, learners := r.raft.ConfAt(applied)
	ref, err := r.eng.Checkpoint(encodeMeta(snapMeta{term, voters, learners}))
	if err != nil {
		return err
	}
	data, err := vfs.ReadFile(r.o.FS, ref.Path)
	if err != nil {
		return err
	}
	// A misdirected write can corrupt the file we just wrote; never serve
	// it to followers as a snapshot.
	if err := engine.Verify(data); err != nil {
		return fmt.Errorf("%w: checkpoint %d reads back bad: %v", ErrCorrupt, applied, err)
	}
	if r.eng.FlushedIndex() < applied {
		// The Raft log is the LSM's WAL. Don't cut it past what an SST covers.
		return nil
	}
	if !r.raft.Compact(applied, data) {
		return fmt.Errorf("%w: raft refused compaction at %d", ErrCorrupt, applied)
	}
	r.ckpt = applied
	if applied > r.o.KeepEntries {
		return r.log.Compact(applied - r.o.KeepEntries)
	}
	return nil
}

// Close releases the log files. The engine has nothing to flush: everything
// above the last checkpoint is in the log.
func (r *Replica) Close() error { return r.log.Close() }

type snapMeta struct {
	term             uint64
	voters, learners []uint64
}

func encodeMeta(m snapMeta) []byte {
	b := binary.AppendUvarint(nil, m.term)
	for _, set := range [][]uint64{m.voters, m.learners} {
		b = binary.AppendUvarint(b, uint64(len(set)))
		for _, id := range set {
			b = binary.AppendUvarint(b, id)
		}
	}
	return b
}

func decodeMeta(b []byte) (snapMeta, error) {
	var m snapMeta
	bad := fmt.Errorf("%w: checkpoint meta", ErrCorrupt)
	next := func() (uint64, bool) {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			return 0, false
		}
		b = b[n:]
		return v, true
	}
	var ok bool
	if m.term, ok = next(); !ok {
		return m, bad
	}
	for _, set := range []*[]uint64{&m.voters, &m.learners} {
		n, ok := next()
		if !ok || n > 1<<16 {
			return m, bad
		}
		for i := uint64(0); i < n; i++ {
			id, ok := next()
			if !ok {
				return m, bad
			}
			*set = append(*set, id)
		}
	}
	return m, nil
}

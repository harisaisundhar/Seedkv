# seedkv design

One Raft group replicates a log of key-value commands. Raft is a pure state machine; one driver (`internal/replica`) owns the log store and the state machine, and two hosts run that driver: the server (real disk, gRPC) and the simulator (virtual disk, network and clock). This document states the rules each layer keeps.

## 1. Raft (`internal/raft`)

The shape is etcd's raw node: `Step`, `Tick`, `Propose`, `Ready`. No I/O, no clock, no goroutines, and iteration over sorted id slices only, so the simulator can run it deterministically.

- Elections use PreVote and CheckQuorum. A follower ignores vote requests while it has a live leader and for one election timeout after boot.
- A leader commits by counting replicas only entries of its own term (Figure 8); it appends a no-op on election.
- A follower truncates only at a real conflict, and commits `min(leaderCommit, last new index)`.
- `match` only grows; `next` never falls below `match+1`; stale rejections are ignored. A rejection carries a conflict hint so the leader skips a term per round trip.
- A heartbeat carries `min(match, commit)` for that follower.
- Snapshots: the leader sends one when a follower's `next` is at or below the log base, at most once per election timeout. A follower ignores a snapshot at or below its commit. A snapshot carries the configuration at its index.
- Membership is single-server and takes effect on append (Ongaro ch. 4): add learner, promote, remove. A leader proposes a change only after committing in its term (the 2015 fix) and only when no change is uncommitted. Promotion requires the learner to be caught up.

## 2. Reads

- **ReadIndex** (default): the leader records its commit index, confirms leadership with a heartbeat round, and serves once applied reaches it.
- **Lease**: measured in ticks. Each append carries the leader's tick at send time, echoed back. Once a quorum acknowledges an append sent at tick `q`, no other leader can be elected before about `q + electionTicks`. The leader serves locally while `now + 2 + margin < q + electionTicks`, `margin = ceil(electionTicks × 2 × drift)`.
- **Log**: the read proposes a no-op and serves after it applies.
- **Stale**: any node answers from its applied state.

A node serves linearizable reads only as a leader that has committed an entry of its own term. Pending reads are dropped when it stops leading.

## 3. Fault model

Inside the model (all simulated, per seed a random subset): message loss, duplication, delay and reordering, symmetric and one-way partitions, partial partitions, directional clogs, process crashes at any point (including right after a send), lost unsynced bytes, torn sectors, EIO on read, write or sync (a failed sync stays failed), bit flips in durable log and checkpoint bytes, misdirected writes, clock drift, membership changes, snapshot pressure and short session TTLs. At most `f` nodes get disk corruption (`f = 1` when membership changes are on), the fault atlas.

Outside the model: Byzantine nodes, bit flips in the hard-state slots, corruption of more than `f` nodes, real OS and runtime behavior, clock rates differing by more than the configured drift.

Under the model the checkers in §8 must hold for every seed.

## 4. Driver (`internal/replica`)

For each Ready, in order:

1. Save the hard state (term, vote) if it changed.
2. Install a snapshot if there is one (state machine first, durably, then reset the log).
3. Append new entries.
4. fsync the log (one fsync for the whole Ready: group commit).
5. Apply committed entries.
6. Record confirmed reads, then advance.
7. Checkpoint when enough entries have been applied; the checkpoint is read back and verified before the log is compacted.

The caller sends the returned messages only after the call returns. Any storage error is returned and the host stops the node.

Proposal outcomes: the driver remembers each index proposed on this node and the term it was proposed in. When the index applies, the outcome is "done" only if the applied entry has that term and those bytes; otherwise "unknown" and the client retries under its session. Matching the term matters: two Register commands are byte-identical.

## 5. Log store (`internal/logstore`)

Layout (little-endian): two 512-byte hard-state slots (`hardstate.0`, `hardstate.1`; the valid one with the higher sequence number wins), `logmeta` (the index and term before the first entry), and segments `wal/<first index>.seg`. A segment has a 32-byte CRC'd header; a record is 8-byte aligned with a 16-byte header (magic, type, length, CRC32C over header and payload).

Recovery truncates a short or bad final record (a torn write) and refuses to start on a bad record followed by valid data (corruption), following Alagappan et al., FAST'18. Indexes must be contiguous. File creation and rename are followed by a directory fsync. A failed fsync is sticky.

## 6. Engine and state machine (`internal/engine`, `internal/kv`)

The engine is an in-memory skiplist with atomic checkpoint files (`ckpt/<applied index>.ckpt`: magic, version, applied index, Raft metadata, entries, CRC32C, trailing magic), written temp-fsync-rename-fsync-dir. Between checkpoints, durability comes from the log, replayed above the checkpoint index.

Commands: put, delete, CAS (by value, version, or absent), scan, register, no-op. Every key has a version (the index that wrote it). Each write carries a session id, a sequence number, and the leader's wall time, stamped by the leader and clamped so it never goes backwards. Sessions follow Ongaro §6.3: a repeated sequence returns the cached result; an older one is refused; a session idle longer than the TTL (log time) expires, and writes on an unknown session are refused so the client re-registers. Sessions live in the engine, so checkpoints carry them.

## 7. Server (`internal/server`)

One goroutine owns the replica. gRPC handlers hand proposals and reads to it over channels and read a published status snapshot. Proposals queued together go in one batch (one append, one fsync); peer messages already queued are stepped together before one drain. Peer transport: one outbound gRPC stream per peer, drop when full, reconnect backoff 100 ms to 1 s. A follower answers writes with `FailedPrecondition "not leader"` plus the leader's client address in a trailer. A node removed from the configuration exits 0.

## 8. Simulator and checkers (`sim`, `sim/disk`, `check`, `internal/simnode`)

One goroutine, an event heap ordered by (time, sequence), separate seeded streams for network, disk, clients and buggify. A seed picks the cluster flags, the swarm mask and a schedule of fault tokens. After the fault phase a liveness phase heals everything and restarts every node that can restart.

Checkers: ES (one leader per term), LM (log matching), LC (leader completeness), SMS (state-machine safety), CM (commit and applied monotonic per lifetime), DUR (acknowledged writes on a majority at the end), EO (exactly-once), LIN (Porcupine over the client history), LIVE (every client op finishes in the liveness phase), STORM (more than 5M events or 500k queued), BOOT (a node fails to start without an injected fault).

A failing schedule is minimized by delta debugging over tokens. The same seed always gives the same trace hash.

## Review notes (deviations from the plan)

- Raft takes a `Config` and returns a `Ready`; there is no `Storage` interface. The replica is the only driver.
- Hard state uses two CRC'd slots instead of write-rename, so a torn hard-state write falls back to the other slot. Bit flips in those slots are out of the fault model.
- B02 and B03 are implemented as deferred durability (the write happens one Ready late) so that a crash in between loses it.
- Clients are exempt from partitions; partitions cut peer links only.
- DUR's quorum is taken from the final configuration (see ISSUES).
- The fault atlas is limited to `f = 1` when membership changes are on.
- Membership forces PreVote and CheckQuorum on in the simulator, working around the removed-voter problem (ISSUES).
- STORM and BOOT checkers were added; they were not in the plan.
- Crash tokens can be armed to fire right after the node's next send.
- Sweeps run seeds in parallel goroutines; each run is still single-threaded and deterministic.
- The Raft stream is bidirectional in the proto but used client-streaming.
- The demo uses B04 instead of B01: the hunt does not find B01 (its apparent find is the open 0x2e7 storm, see ISSUES), because the leader's election no-op masks most Figure 8 interleavings. B04 falls in a few seeds with a one-token schedule. A directed raft test covers B01.
- Tests are deliberately light in v0.1 (see ISSUES); there are no fuzz targets and no `detcheck` yet.
- The YCSB module and eval scripts are not written; performance is not claimed.

# Raft

[`internal/raft`](../../internal/raft/raft.go) is a pure Raft state machine: no I/O, no clocks, no networking. The [`replica`](../../internal/replica/replica.go) and [`server`](../../internal/server/server.go) are drivers that persist `Ready`, ship messages, and apply committed entries.

```mermaid
stateDiagram-v2
  [*] --> Follower
  Follower --> PreCandidate: Tick, election timeout
  PreCandidate --> Candidate: quorum PreVote OK
  PreCandidate --> Follower: PreVote lost
  Candidate --> Leader: quorum votes
  Candidate --> Follower: higher term
  Leader --> Follower: higher term or CheckQuorum loss
  Leader --> Leader: heartbeats, append, commit
```

## Ready and Advance

[`Ready`](../../internal/raft/raft.go#L99) batches hard state, snapshot to install, unstable log entries, outbound messages, committed entries to apply, and read states. The driver persists append and hard state, applies `Committed`, sends `Messages`, then [`Advance`](../../internal/raft/raft.go#L491) so the node can accept the next turn. Unstable entries move to stable only after Advance.

## Elections: PreVote and CheckQuorum

When [`DisablePreVote`](../../internal/raft/raft.go#L117) is false, [`campaign`](../../internal/raft/raft.go#L508) runs a PreVote round first ([`onPreVote`](../../internal/raft/raft.go#L593)). A follower grants PreVote only if the candidate's log is at least as up to date ([`logOK`](../../internal/raft/raft.go#L904)). After election, a leader with CheckQuorum enabled steps down if it cannot see responses from a quorum of voters recently ([`quorumActive`](../../internal/raft/raft.go#L912)).

## Learners and membership

Configuration changes are normal log entries ([`ConfChange`](../../internal/raft/raft.go#L109)): add voter, add learner, promote, remove. [`ConfAt`](../../internal/raft/raft.go#L298) replays membership at a past index. Learners receive replication but do not count toward commit quorum. The KV layer stores peer addresses in the state machine; the server publishes membership over gRPC.

## Linearizable reads

[`ReadIndex`](../../internal/raft/raft.go#L415) on the leader records the current commit index. With [`LeaseReads`](../../internal/raft/raft.go#L824) and a valid lease ([`leaseValid`](../../internal/raft/raft.go#L824)), the leader answers immediately; otherwise it collects heartbeat responses carrying the read context until a quorum confirms the index. Followers do not serve linearizable reads. The server maps `--read-mode` to ReadIndex, lease, or a log no-op baseline ([`config.go`](../../internal/server/config.go#L17)).

## Snapshots and compaction

When the applied index passes a threshold, the replica checkpoints the engine, then [`Compact`](../../internal/raft/raft.go#L444) replaces the in-memory log prefix with snapshot metadata and opaque state bytes. A lagging peer receives [`MsgSnap`](../../internal/raft/raft.go#L751); the driver calls [`replica.install`](../../internal/replica/replica.go#L350) which restores engine state and moves the on-disk log boundary. For v2, compaction of the Raft log waits until [`FlushedIndex`](../../internal/engine/lsm.go#L128) covers the checkpoint index ([`maybeCheckpoint`](../../internal/replica/replica.go#L439)).

## Driver contract

[`Tick`](../../internal/raft/raft.go#L311) advances election and heartbeat timers. [`Step`](../../internal/raft/raft.go#L341) handles inbound messages. [`Propose`](../../internal/raft/raft.go#L389) and [`ProposeConf`](../../internal/raft/raft.go#L402) append locally on the leader. Random tie breaks use the `Rand` injected in [`Config`](../../internal/raft/raft.go#L117), never a global PRNG.

## Conflict resolution

On append, the leader finds the first conflicting index by term ([`findConflictByTerm`](../../internal/raft/raft.go#L941)), truncates its log suffix if needed, then appends new entries. Followers do the same before acking. Progress maps track each peer's `match` and `next` indices for pipelined replication ([`sendAppend`](../../internal/raft/raft.go#L847)).
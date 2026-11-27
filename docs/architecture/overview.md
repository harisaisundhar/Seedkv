# Overview

seedkv is one Raft group and a key-value state machine. The same core runs on a real server and inside the simulator. [`docs/DESIGN.md`](../DESIGN.md) states the rules; these pages show how the layers fit.

## Index

| Layer | File |
|---|---|
| Simulation | [simulation.md](simulation.md) |
| Raft | [raft.md](raft.md) |
| Storage | [storage.md](storage.md) |
| KV state machine | [kv.md](kv.md) |
| Server and client | [server.md](server.md) |

How-to guides: [docs/guides/](../guides/) (quickstart, clustering, ctl, operations, testing, benchmarks).

```mermaid
flowchart TB
  subgraph host_server["server host (internal/server)"]
    grpc["gRPC: KV, Session, Cluster"] --> loop["loop goroutine"]
    peers["peer streams"] <--> loop
    admin["admin HTTP: livez, readyz, status, metrics"]
  end
  subgraph host_sim["simulator host (internal/simnode + sim)"]
    world["World: event heap, virtual clock, network"] --> simnode["simnode.Node"]
    clients["simulated clients"] --> world
    checkers["checkers: ES LM LC SMS CM DUR EO LIN LIVE STORM BOOT"] -.reads.-> world
  end
  loop --> replica
  simnode --> replica
  subgraph core["shared core"]
    replica["internal/replica (driver)"] --> raft["internal/raft (pure)"]
    replica --> logstore["internal/logstore"]
    replica --> kv["internal/kv"] --> engine["internal/engine (v1 or v2)"]
    logstore --> vfs["vfs.FS"]
    engine --> vfs
  end
  vfs --> osfs["vfs/osfs (real disk)"]
  vfs --> simdisk["sim/disk (crashable)"]
```

## A write, end to end

1. [`client.Put`](../../client/client.go#L383) picks a session, sends `Put` with `client_id` and `seq` to the cached leader, and follows a `not leader` trailer if needed.
2. The gRPC handler hands the proposal to the [`loop`](../../internal/server/server.go#L276). The loop batches up to 256 proposals, stamps leader time, and calls `ProposeBatch`.
3. The [`replica`](../../internal/replica/replica.go#L294) appends to Raft, drains `Ready`: hard state, append, one fsync, apply. Outbound Raft messages leave only after the drain returns.
4. Followers do the same for the append and acknowledge. The leader commits once a quorum has it durable, applies, and checks the waiter: same index, same term, same bytes. The handler answers.

## Where the planted bugs live

[`internal/bugs`](../../internal/bugs/bugs.go) defines one constant per corpus bug, `false` unless the binary is built with `-tags bug_bNN`. Each constant guards exactly one mutation in raft, logstore, kv, replica, engine, or vfs. `seedkv-sim bugs` builds each mutant, hunts it with the swarm classes it needs, minimizes and replays the failure, and runs an unmutated control.

## What was taken from the literature

Raft and Ongaro's dissertation (protocol, sessions, reads, membership), etcd's raft (Ready shape, PreVote, CheckQuorum, learners, conflict hints, lease rule), LevelDB/Pebble and FAST'18 (record framing, torn tail versus corruption), PostgreSQL and OSDI'14 (durable rename, sticky fsync failure), FoundationDB and TigerBeetle (deterministic simulation, buggify, fault atlas, liveness phase), Groce et al. (swarm testing), Porcupine (linearizability). [ACKNOWLEDGEMENTS.md](../../ACKNOWLEDGEMENTS.md) has the full table. No source was copied.

## What this is not (v0.1)

- Not sharded: one group is the whole store.
- Not a full production LSM by default: [`--engine v1`](../../internal/replica/replica.go#L106) is an in-memory skiplist plus checkpoints; [`--engine v2`](../../internal/replica/replica.go#L109) is an on-disk LSM (memtable, SSTs, bloom filters, leveled compaction) whose WAL is the Raft log.
- Not benchmarked: no YCSB or Linux numbers yet.
- Not hardened: see the Security section of [ISSUES.md](../ISSUES.md).
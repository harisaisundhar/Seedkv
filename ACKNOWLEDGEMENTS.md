# Acknowledgements

seedkv is written from scratch. These projects and papers were read as prior art; ideas were borrowed, no source was copied. Dependencies are listed with their licenses at the end.

| Idea | Source | License | Where in seedkv |
|---|---|---|---|
| Step/Tick/Ready contract, PreVote, CheckQuorum, learners, conflict hints, heartbeat commit `min(match, commit)` | etcd-io/raft | Apache-2.0 | `internal/raft` |
| ReadIndex and lease reads | etcd-io/raft `read_only.go`; Ongaro dissertation ch. 6 | Apache-2.0; CC-BY | `internal/raft`, `internal/server` |
| Client sessions, single-server membership and its 2015 fix | Ongaro dissertation ch. 4, 6, 9; raft-dev 2015 | CC-BY | `internal/kv`, `internal/raft` |
| Chaos lessons (odd seeds, truncation, MatchIndex) | raftlab | MIT | `internal/simnode`, `internal/raft` |
| Record framing | LevelDB `doc/log_format.md` | BSD-3 | `internal/logstore` |
| Torn tail versus mid-log corruption | Pebble `record`; hashicorp/raft-wal; Alagappan et al., FAST'18 | BSD-3; MPL-2.0; paper | `internal/logstore` |
| VFS interface, crashable in-memory FS | Pebble `vfs` | BSD-3 | `vfs`, `sim/disk` |
| Durable rename (fsync the directory) | PostgreSQL `fd.c`; Pillai et al., OSDI'14 | PostgreSQL; paper | `vfs/osfs`, `internal/logstore` |
| Sticky fsync failure | "fsyncgate", PostgreSQL 2018 | — | `vfs/osfs`, `internal/logstore` |
| Partitions, clogging, fault atlas, liveness phase | TigerBeetle VOPR | Apache-2.0 | `sim` |
| BUGGIFY, directional clog | FoundationDB | Apache-2.0 | `sim` |
| Failure artifacts, trace hash | faultline (UX idea only) | MPL-2.0 | `cmd/seedkv-sim` |
| Swarm testing | Groce et al., ISSTA 2012 | paper | `sim/swarm.go` |
| Linearizability checking | Porcupine (dependency) | MIT | `check` |
| Cluster UX, `/readyz` | rqlite | MIT | `internal/server/admin.go` |
| KV proto shape, ctl verbs, metric names | etcd | Apache-2.0 | `api/seedkvpb`, `cmd/seedkvctl` |
| Architecture-doc style | toyDB | Apache-2.0 | `docs/` |

## Dependencies

| Module | License |
|---|---|
| github.com/anishathalye/porcupine | MIT |
| google.golang.org/grpc | Apache-2.0 |
| google.golang.org/protobuf | BSD-3-Clause |
| github.com/prometheus/client_golang (and its transitive deps) | Apache-2.0 / MIT / BSD |

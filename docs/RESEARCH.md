# Research and prior art

Seedkv is written from scratch. This map explains which ideas shaped the implementation; [Acknowledgements](../ACKNOWLEDGEMENTS.md) tracks source and dependency licenses. See [Design](DESIGN.md) for Seedkv's own rules and limits.

| Seedkv design choice | Source | What we took |
|---|---|---|
| Raft core and persistence boundary ([`internal/raft`](../internal/raft), [`internal/replica`](../internal/replica)) | [etcd-io/raft](https://github.com/etcd-io/raft) | A deterministic Step/Tick/Ready boundary, plus PreVote, CheckQuorum, learners and replication hints. Bound heartbeat commit by what the follower is known to have matched. |
| Read paths ([`internal/raft`](../internal/raft), [`internal/server`](../internal/server)) | [etcd-io/raft's read tracking](https://github.com/etcd-io/raft/blob/main/read_only.go); [Ongaro's dissertation, ch. 6](https://github.com/ongardie/dissertation/blob/master/stanford.pdf) | Confirm leadership for ReadIndex and wait for its index to apply. Lease reads are separate and rely on timing assumptions. |
| Membership and retries ([`internal/raft`](../internal/raft), [`internal/kv`](../internal/kv)) | [Ongaro's dissertation](https://github.com/ongardie/dissertation/blob/master/stanford.pdf); [2015 membership correction](https://groups.google.com/g/raft-dev/c/t4xj6dJTP6E) | Change one voter at a time with the correction in mind. Use client sessions and sequence numbers to deduplicate retries. |
| Raft fault cases ([`internal/simnode`](../internal/simnode), [`internal/raft`](../internal/raft)) | raftlab, credited in [Acknowledgements](../ACKNOWLEDGEMENTS.md) | Look beyond ordinary elections and check odd seeds, conflicting-log truncation and MatchIndex assumptions. |
| Log record framing ([`internal/logstore`](../internal/logstore)) | [LevelDB's log format](https://github.com/google/leveldb/blob/main/doc/log_format.md) | Use checksummed record framing; this is not a claim of compatibility with LevelDB's on-disk format. |
| Damaged records on recovery ([`internal/logstore`](../internal/logstore)) | [Pebble record reader](https://github.com/cockroachdb/pebble/tree/master/record); [HashiCorp Raft WAL](https://github.com/hashicorp/raft-wal); [Alagappan et al., FAST '18](https://www.usenix.org/conference/fast18/presentation/alagappan) | Distinguish an incomplete tail from corruption in the body of the log. Seedkv rejects mid-log corruption; it does not implement the paper's protocol-aware repair. |
| Replace a durable file ([`vfs/osfs`](../vfs/osfs), [`internal/logstore`](../internal/logstore)) | [PostgreSQL's file utilities](https://github.com/postgres/postgres/blob/master/src/backend/storage/file/fd.c); [Pillai et al., OSDI '14](https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai) | Sync the file before replacing it and sync the parent directory afterward. An atomic rename alone is not a persistence guarantee. |
| Sync failure policy ([`vfs/osfs`](../vfs/osfs), [`internal/logstore`](../internal/logstore)) | [PostgreSQL's 2018 fsync failure change](https://www.postgresql.org/message-id/E1gObRo-00029h-OW%40gemulon.postgresql.org) | Treat a sync error as sticky and stop rather than trusting that a later successful sync saved the lost write. |
| Disk abstraction and crash tests ([`vfs`](../vfs), [`sim/disk`](../sim/disk)) | [Pebble VFS](https://github.com/cockroachdb/pebble/tree/master/vfs) | Run storage code against a narrow interface with a crashable in-memory implementation for simulation. |
| Deterministic fault injection ([`sim`](../sim)) | [FoundationDB testing and BUGGIFY](https://apple.github.io/foundationdb/testing.html); [TigerBeetle VOPR](https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/internals/vopr.md) | Drive simulation from a seed, inject behaviors such as directional clogs and partitions, and use a fault-free phase to check whether the cluster recovers. |
| Fault selection ([`sim/swarm.go`](../sim/swarm.go)) | [Groce et al., *Swarm Testing*, ISSTA 2012](https://www.flux.utah.edu/paper/groce-issta12/) | Vary the enabled fault families by seed so frequent faults do not always drown out rarer combinations. |
| Replay artifacts ([`cmd/seedkv-sim`](../cmd/seedkv-sim)) | faultline, credited in [Acknowledgements](../ACKNOWLEDGEMENTS.md) | Make failures easy to carry around: save the schedule and use a trace hash to compare replays. The influence is on tooling, not implementation. |
| History checking ([`check`](../check)) | [Porcupine](https://github.com/anishathalye/porcupine) | Check whether concurrent operation histories fit the sequential KV model. Porcupine is a dependency, not a replacement for Raft-specific invariants. |
| Server and CLI conventions ([`internal/server`](../internal/server), [`api/seedkvpb`](../api/seedkvpb), [`cmd/seedkvctl`](../cmd/seedkvctl)) | [rqlite](https://github.com/rqlite/rqlite); [etcd](https://github.com/etcd-io/etcd) | Borrow the readiness and local cluster workflow from rqlite, and use familiar KV RPC shapes, CLI verbs and metrics naming from etcd. |
| Architecture notes | [toyDB](https://github.com/erikgrinaker/toydb) | Explain components and boundaries in short, separate notes, as in [`docs/architecture`](architecture). |

## Trace viewer

![Seedkv trace viewer showing node and client lanes, role intervals, and message arrows](img/trace-viewer.png)

The image is from an unmodified, three-voter run. To render the same sample:

```sh
make build
./bin/seedkv-sim run --seed 1 --nodes 3 --trace
./bin/seedkv-sim view artifacts/0x1 --from 0s --to 400ms
```

Open the generated `artifacts/0x1/trace.html` in a browser. The viewer displays virtual time; hover over a role band or arrow for details.

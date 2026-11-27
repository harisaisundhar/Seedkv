# Open issues (seed list for GitHub)

Each `###` heading is one GitHub issue: the title, a `Labels:` line, the problem, and "Done when". Items marked **untested** were built but not exercised; the issue is to test them. Status as of 2026-11-27, v0.1.0-dev, with LSM engine v2 behind `--engine v2`.

## Correctness and the simulator

### STORM on the unmutated build: seeds 0x428 (5 nodes) and 0x2e7 (3 nodes), with armed crashes
Labels: bug, sim, priority
`seedkv-sim sweep --seeds 3000 --nodes 3,5` reports 1 violation in 6000 runs after armed crashes (`Crash sub=1`) were added. The bug hunt hits the same storm at seed 0x2e7 (16 tokens), which made B01, B05 and B06 look "found"; their minimized schedules fail identically without the bug. Minimized to 6 tokens (crash n5 armed ×2, SetLoss, Clog n4→n2, BitFlip n2, Crash n2). At the failure, thousands of identical `n4->n2 App{term=1 idx=142 n=64}` deliveries share one virtual timestamp, so virtual time stops advancing. Unknown yet whether this is the simulator (a zero-delay requeue) or the product (leader resend loop against a node whose log was bit-flipped). Replay: `seedkv-sim minimize` on the seed, then `seedkv-sim view`.
Done when: root cause found, fixed, and `make sim SEEDS=10000` is clean.

### Leader resends forever on a reject whose hint equals match
Labels: bug, raft, robustness
In `onAppResp`, a reject clamps `next` to `match+1` and resends immediately. If the follower lost entries it had acknowledged (only possible with a durability bug or disk fault), the pair ping-pongs and duplication turns it into a storm (this is how B03, B08, B13 and B16 surface). etcd ignores a reject whose index is below `match`. Decide on the rule, then rate-limit or ignore.
Done when: a directed raft test covers it and B03 is caught by DUR/SMS instead of STORM.

### A removed voter campaigns forever when PreVote and CheckQuorum are off
Labels: bug, raft, membership
Ongaro §4.2.3. The simulator forces PreVote and CheckQuorum on whenever Membership is in the swarm mask (`sim/schedule.go`), which hides the problem. Fix in raft (ignore RequestVote within a minimum election timeout of hearing from a leader regardless of flags, or refuse to disable them with membership), then drop the workaround.
Done when: the workaround is removed and sweeps stay clean.

### The bug hunt misses several corpus bugs
Labels: sim, help wanted
See `results/bugs.md` for the current list. The run before armed crashes missed B01, B02, B06, B07, B09, B10 and B15; with armed crashes B03 is found (via STORM). B02, B07, B09, B10 and B15 are still missed. B01, B05 and B06 show "found" only because their control is dirty: the same seed 0x2e7 storms without the bug. Each miss needs a better workload, fault mix or checker. B01 (Figure 8) is partly masked by the no-op a new leader appends; B06/B07 need a stronger LIVE detector (bounded term growth, bounded unavailability); B09/B10 need more reordering.
Done when: each is found within the default budget, or the README explains why it can't be.

### Some planted bugs are caught by the wrong checker
Labels: sim, check
In the last full run B05 was caught by LIVE (expected LIN), and B08, B13, B16 by STORM (expected LM/SMS/DUR); with armed crashes B03 is also caught by STORM. The detection is real but indirect.
Done when: each is caught by its expected checker, or the corpus' expected column is corrected with a reason.

### Add a session-uniqueness checker
Labels: check, good first issue
Two clients were once handed the same session id (fixed: proposal outcomes now match on term as well as bytes, `internal/replica.State`). No checker caught it; it showed only as a LIVE hang. Add a ghost check: every Register result is returned to exactly one client.
Done when: reverting the term match in `replica.State` fails the new checker.

### DUR checks quorum against the final configuration only
Labels: check
`check/ghost.go` takes the voter set of the node with the highest applied index. An entry acknowledged under an older configuration is checked against the wrong quorum. Track the config at each acknowledged index.

### Hard-state bit flips are outside the fault model
Labels: sim, storage
`flipPrefixes` excludes the dual-slot hard state. Model it (both slots are CRC'd, so a flip should fall back to the other slot or fail-stop) and add it to the swarm.

### Write retried after its session expired can apply twice
Labels: bug, client, kv
The client re-registers on `Unauthenticated` and resends. If the first attempt applied and the session then expired (a long partition), the write applies again under the new session. Return an error to the caller instead (the outcome is unknown), and document it.
Done when: a simulator workload with `ShortSessions` exercises it and EO stays clean.

### Determinism lint (`internal/tools/detcheck`)
Labels: tooling, good first issue
A `go/analysis` pass that flags `time.Now`, global `math/rand`, `go` statements and map ranges in deterministic packages (see CONTRIBUTING).
Done when: `make lint` runs it and it is clean.

### Fuzz targets for recovery and decoding
Labels: testing, good first issue
None exist yet. Targets: `logstore` open on arbitrary bytes, `kv.Decode`, `engine.Verify`, raft message `fromPB`.
Done when: `make fuzz` runs each for 10 s in CI.

### Directed bug regressions with and without tags
Labels: testing
`testdata/bugs/<id>` with a pinned seed per found bug; CI runs it with the tag (must fail) and without (must pass).

### More unit tests
Labels: testing, good first issue
Tests are deliberately light in v0.1: raft, simulator, simnode, server end-to-end and client examples. Add focused tests for `logstore` (torn tail, mid-log corruption, segment roll), `engine` (checkpoint round trip), `kv` (sessions, CAS absent, expiry) and `server.Config`.

### 10k-seed sweep result
Labels: sim, release
`results/sweep-10k.json` is a v0.1 exit criterion. Blocked on the 0x428 STORM.

## Server, client and operations

### Docker image and compose cluster are untested
Labels: packaging, untested
`Dockerfile` and `cluster/compose.yaml` were written on a machine without Docker. Verify `docker compose -f cluster/compose.yaml up --build` gives 3 healthy nodes and `seedkvctl --endpoints localhost:7001,localhost:7002,localhost:7003 cluster status` works from the host.

### Release pipeline is untested
Labels: packaging, untested
`.goreleaser.yaml`, `Dockerfile.release` and `.github/workflows/release.yml` have never run. Check: `goreleaser release --snapshot --clean`, multi-arch image, SBOM, and that `/data` is writable by the nonroot user in the release image (it is created by a build stage only in `Dockerfile`).

### CI workflows are untested
Labels: ci, untested
`ci.yml` and `nightly-sim.yml` have not run on GitHub yet.

### No append pipelining
Labels: performance, raft
`sendAppend` never advances `next` optimistically, so every proposal resends everything from `match+1` and a follower re-receives overlapping batches. Add etcd-style probe/replicate states with an inflight window.
Done when: ops per fsync and YCSB-A throughput improve, sweeps stay clean.

### Restarted follower takes ~3 s to catch up
Labels: performance
After 15 s down, a follower 1,700 entries behind caught up in 2.8 s on a laptop (peer reconnect backoff is now 100 ms to 1 s). Profile where the time goes (startup replay, reconnect, one batch per round trip).

### Unhelpful error when TLS settings don't match
Labels: cli, good first issue
A plaintext client against an mTLS cluster reports `dial tcp [::1]:7003: connection refused` or a deadline (the last endpoint's error). Report the TLS handshake failure instead.

### Requests to `localhost` endpoints intermittently time out
Labels: bug, client, server
With `--client-addr localhost:7001` the server listens on 127.0.0.1 only, while `localhost` resolves to `::1` first. On one macOS dev laptop (with a local network filter) about 1 in 6 fresh-process requests to a `localhost` endpoint, or redirected to a `localhost` leader address, hung until the deadline: 6 of 24 gets failed. The same test on `127.0.0.1` failed 0 of 40, so `cluster/run.sh`, compose and the CLI defaults now use `127.0.0.1`. Fix properly: listen on every resolved address, and find out why the `::1` attempt hangs instead of being refused (gRPC pick_first behavior or the local filter).
Done when: 100 fresh `seedkvctl --endpoints localhost:700N get` calls all succeed.

### Log role and leader changes
Labels: observability, good first issue
The server logs no line when it becomes leader, steps down or sees a new leader. Add INFO lines (term, leader id).

### Checkpoint on graceful shutdown
Labels: server
SIGTERM stops cleanly but does not checkpoint, so the next start replays the log since the last checkpoint.

### macOS directory fsync is unverified
Labels: storage
`vfs/osfs` fsyncs directories after rename/create. Confirm it is effective on APFS (F_FULLFSYNC semantics on a directory fd).

### Expose client session count in `seedkvctl bench`
Labels: cli, good first issue
The client pool (default 8 sessions) caps in-flight writes. Add `--sessions`.

### Scans page without a snapshot
Labels: kv, limitation
Each page is linearizable on its own, not the whole scan. Document it, or add a read-at-index for later pages.

## Security

### Peer port accepts any certificate the CA signed
Labels: security
mTLS proves the CA, not which node is talking. Check the certificate's identity against the claimed node id. Without TLS, the `seedkv-from` metadata is unauthenticated.

### Admin HTTP has no TLS or auth
Labels: security
`/debug/pprof` and `/metrics` are open on `--admin-addr`. Bind to localhost by default or add TLS.

## Evaluation and docs

### YCSB benchmark module (`bench/`)
Labels: performance, help wanted
Separate `go.mod` with a go-ycsb binding (`ycsb.RegisterDBCreator("seedkv", ...)`, properties `seedkv.endpoints`, `seedkv.readmode`). Workloads A, B, C, F; concurrency 1/16/64/256.

### Evaluation scripts
Labels: performance
`scripts/eval.sh`, `failover.sh` (10 runs, kill -9 the leader under load, time to first acked write), `readmodes.sh`, `plot.py`, each writing `results/<name>.json` and an `env.json`. Linux numbers only in tables.

### RESEARCH.md
Labels: docs, good first issue
Add `docs/RESEARCH.md`: one page tying each major design choice to a primary source (Raft dissertation, etcd raft, FAST'18 record recovery, FoundationDB simulation, and the rest of the ACKNOWLEDGEMENTS table) with a short "what we took" note per row.

### Demo GIF and trace-viewer screenshot
Labels: docs
Record `demos/seed-replay.tape` with VHS; commit `docs/img/trace-viewer.png`.

## LSM engine v2

### Wire LSM into the server and the simulator
Labels: engine
`--engine v2` (default `v1`) opens `engine.LSM` in the replica, the `seedkv` server, and `seedkv-sim run` / `sweep`. The Raft log stays the WAL: compaction waits until `FlushedIndex` covers the applied index, and a snapshot is a v1 checkpoint so install still works. Still open: a crash-point sweep, a snapshot scan, and `make sim SEEDS=1000` on v2.
Done when: `make sim SEEDS=1000` is clean with `--engine v2`.

### The replica never calls `Step`, so v2 never compacts
Labels: engine, bug, priority
`LSM.Step` runs only from inside `Apply` when a full memtable meets a pending immutable one, and from `Checkpoint`'s drain. Nothing in `replica.drain` calls it, so leveled compaction never runs in the server or the simulator, and L0 grows without bound. Call `eng.Step()` once per drain loop (bounded work) and in the server's idle tick.
Done when: a v2 sim run with snapshot pressure ends with L0 ≤ 4 files and no L1+ overlap.

### `Replica.Close` does not close the engine
Labels: engine, bug
`Close` closes the logstore only. With v2, SST file handles and the block cache leak on shutdown and on every simulated restart. Add `Close() error` to `engine.DB` (v1 already has it; make `LSM.Close` return an error) and call it.

### `LSM.Restore` leaves dropped SSTs on disk
Labels: engine
Snapshot install removes every SST from the manifest but never deletes the files. Delete them after the manifest sync, and sweep `sst/` for files the manifest does not name at open.

### A checkpoint with nothing to flush leaves `FlushedIndex` behind
Labels: engine
`drain` flushes only when the memtable has bytes. If the entries since the last flush were all no-ops or membership changes, `FlushedIndex` stays below `applied` and the Raft log is not cut until the next write. Write a manifest edit that advances `FlushedIndex` when the memtable is empty.

### v2 `Scan` and `Checkpoint` read every SST in full
Labels: engine, performance
`Scan` collects every record from every table, then merges. Every checkpoint does the same to build a v1 image. Add a merging iterator with seek, and stream the checkpoint instead of building a skiplist.

### LSM test depth: model test, crash-point sweep, decoder fuzz
Labels: engine, testing
Phase 9 exit criteria: a `rapid` model test against a map, a crash after every synced write of a flush and a compaction (each must reopen to a prefix-consistent state), and fuzz targets for the block, SST footer and manifest decoders. Also a `rapid` model for engine v1.

### Hunt B18 and B19
Labels: engine, sim
Both are in the corpus, but the bug hunt runs v1 only. Thread `--engine` into `seedkv-sim bugs`, and run B18/B19 with `--engine v2` plus armed crashes. Add their rows to `results/bugs.md`.

### Make v2 the default and release v0.2.0
Labels: engine, release
After the v2 sweep is clean: write and space amplification numbers, engine metrics (`/metrics`: flushes, compactions, L0 files, cache hit rate), flip `--engine` to `v2`, tag v0.2.0. Optionally move the LSM to `internal/engine/lsm/` as the plan laid out.

## Raft features

### Leader transfer
Labels: raft, enhancement
`MsgTimeoutNow` (Ongaro thesis §3.10, etcd `raft.go`): the leader stops taking proposals, catches the target up, and sends `TimeoutNow`, and the target campaigns at once, skipping PreVote. Add `seedkvctl member transfer-leader <id>` and transfer automatically before a graceful shutdown.
Done when: failover p50 during a rolling restart drops from the election timeout to about one RTT (`scripts/failover.sh --graceful`).

### Chunked snapshots
Labels: raft, enhancement
One `Snap` message carries the whole checkpoint today. Stream 1 MiB `MsgSnapChunk` frames over the peer stream, each with an offset and a CRC. The follower stages them in `snap.tmp`, does `DurableRename` when complete, and resumes a restarted transfer from the last durable offset.
Done when: a 1 GiB snapshot transfers while the leader's RSS stays flat, and a sim fault that drops chunks still converges.

## Ecosystem (M2, v0.3.0)

### Document `sim` and `sim/disk` as public packages
Labels: sim, docs, ecosystem
Audit `go doc -all ./sim` and hide seedkv-specific parts behind `internal/simnode`. Add runnable `Example*` tests, a stability note ("v0: may change; pinned by semver minor"), and `docs/guides/simulate-your-system.md`: a toy replicated counter as a `Process`, a checker, a sweep, a replay.

### etcd-io/raft adapter (`examples/etcdraft`)
Labels: sim, ecosystem
A separate module that runs an etcd-io/raft KV under the simulator: `sim.Process` over `raft.RawNode`, etcd's persist → sync → send → apply → advance order, a CRC'd append-only file, a Porcupine check via the public `check` package. Plant B20 (`-tags bug_b20`: send before persist).
Done when: the sim finds B20 in under 2,000 seeds; credit etcd-io/raft (Apache-2.0).

### Maelstrom `lin-kv` (`cmd/seedkv-maelstrom`)
Labels: ecosystem, testing
JSON over stdin/stdout: `init`, `read`, `write`, `cas`; code 11 only when the op definitely did not happen, otherwise let the client time out. Raft messages ride as base64 bodies. Maelstrom stays an external tool (EPL-1.0, needs an OpenJDK 17+).
Done when: `lin-kv` with the partition nemesis passes on 5 nodes for 60 s, 3 runs, output in `results/maelstrom/`.

### Release v0.3.0
Labels: release, ecosystem
Freeze the `check` and `sim/disk` names, drop the adapter's `replace` directive, tag, and write "Test your etcd-raft app with a simulated disk".

## Stretch (M3, pick by value)

### TLA+ trace validation
Labels: raft, research
Adapt etcd-io/raft's `etcdraft.tla` / `Traceetcdraft.tla` (Cirstea, Kuppe, Merz et al., 2024). Add `raft.TraceLogger` hooks, write `trace.ndjson` per seed, and run TLC with `make tla-trace SEED=N`.
Done when: 100 random seeds validate and B01, B03, B07 traces are rejected.

### Protocol-aware recovery for an ambiguous log tail
Labels: storage, research
CTRL (Alagappan et al., FAST '18): after truncating a tail record, start in `Recovering{uncertainIndex}`, grant no votes and don't count acks until a leader's log covers it. Then remove `TailGuard`, add a "flip last record" fault, and plant B21 (vote while recovering).

### Point-in-time restore
Labels: ops, enhancement
`--archive-dir` keeps checkpoints and sealed segments; `seedkv restore --timestamp T` replays to the newest entry at or before T into a fresh single-node cluster. Sim test: a random restore point matches the model at that index.

### Multi-Raft with static ranges
Labels: raft, enhancement
One group per range per node, shared peer stream and tick loop, clients route by range map. Its own milestone; joint consensus (Raft §6) only alongside it.

### etcd comparison
Labels: performance
Same Linux VMs, disks, fsync settings and go-ycsb workloads as etcd, plus etcd's `tools/benchmark`. Publish both configs and raw JSON, including where etcd wins.

### Raft package coverage report
Labels: testing, good first issue
The plan asks for coverage of `internal/raft` from unit tests plus the sim. Publish the number in `results/` and close the gaps it shows.

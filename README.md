# seedkv 🌱

**A Raft key-value store that can't hide its bugs.** Every failure replays from one number.

seedkv is a replicated, linearizable KV store in Go. The real Raft, log and state machine also run inside a deterministic simulator that crashes nodes, cuts networks and corrupts disks on purpose. When something breaks, you get a seed. Same seed, same bug, every time.

> **Status: v0.1-dev.** Correct under its fault model in simulation; not production-hardened yet. Known gaps: [docs/ISSUES.md](docs/ISSUES.md).

## ⚡ Get started in 60 seconds

You need Go 1.27.

```bash
git clone https://github.com/harisaisundhar/seedkv && cd seedkv
make build                       # -> bin/seedkv, bin/seedkvctl, bin/seedkv-sim
cluster/run.sh                   # 3 nodes on 127.0.0.1, waits for a leader
```

In a second terminal:

```bash
./bin/seedkvctl put hello world        # OK (version 3)
./bin/seedkvctl get hello              # world
./bin/seedkvctl cas hello world hi     # swap only if it's still "world"
./bin/seedkvctl cluster status         # who's leader, term, commit
```

Now be mean to it:

```bash
kill -9 <leader pid>                   # run.sh printed the pids
./bin/seedkvctl put still alive        # works ~1.5 s later: new leader
```

Ctrl-C in the first terminal stops the cluster.

## 🎲 Break it on purpose

![Plant a bug, catch it, replay it, remove it](demos/seed-replay.gif)

```bash
./bin/seedkv-sim sweep --seeds 1000        # 2,000 runs (3 and 5 nodes), faults everywhere
./bin/seedkv-sim bugs --only B04           # plant a real Raft bug, watch the sim catch it
```

A failure prints one line you can paste:

```
FAIL seed=0x5 checker=LIN replay: seedkv-sim replay artifacts/bugs/B04/0x5/min.json
```

Then dig in:

```bash
./bin/seedkv-sim minimize <dir>/schedule.json   # shrink to the few faults that matter
./bin/seedkv-sim replay <dir>/min.json --timeline
./bin/seedkv-sim view <dir>                      # HTML timeline of every message
```

## 🧠 What's inside

| Layer | What it does |
|---|---|
| **Raft** | PreVote, CheckQuorum, learners, single-server membership, snapshots. Pure: no I/O, no clock, no goroutines. |
| **Log store** | Segmented, CRC32C on every record, dual-slot hard state. A torn tail gets truncated; mid-log corruption refuses to boot. |
| **State machine** | Versions, CAS, scans, client sessions for **exactly-once** retries. |
| **Server** | gRPC, group commit (one fsync per batch), Prometheus metrics, `/readyz`, mTLS. |
| **Simulator** | Virtual clock, network and disk. Loss, dupes, reordering, partitions, clogs, crashes, torn writes, EIO, bit flips, clock drift. A random mix per seed (swarm testing). |
| **Checkers** | Election safety, log matching, leader completeness, state-machine safety, durability, exactly-once, **Porcupine linearizability**, liveness, message storms. |

**The promise:** nothing is acknowledged, voted for or sent before it's on disk, and a failed fsync stops the node instead of pretending.

See [Research and prior art](docs/RESEARCH.md) for the design sources and a trace viewer screenshot.

## 📊 Receipts

- [`results/sweep-3k.json`](results/sweep-3k.json): 6,000 runs, 50 virtual hours, 4.7M client ops, 131k injected faults, 60 s on a laptop. 1 open storm, tracked in [ISSUES](docs/ISSUES.md).
- [`results/bugs.md`](results/bugs.md): 17 planted bugs from the literature (Figure 8, fsyncgate, torn writes, stale reads…), each hunted, minimized and replayed 3/3. 9 are caught cleanly today; the misses are open issues.
- Real bugs the sim caught in seedkv itself: [docs/BUGS.md](docs/BUGS.md).

No benchmark claims yet. YCSB on Linux is [an open issue](docs/ISSUES.md).

## 🔌 Use it from Go

```go
c, _ := client.New(client.Config{Endpoints: []string{"127.0.0.1:7001", "127.0.0.1:7002", "127.0.0.1:7003"}})
defer c.Close()

c.Put(ctx, []byte("greeting"), []byte("hello"))
v, _ := c.Get(ctx, []byte("greeting"))                          // linearizable
ok, _, _ := c.CAS(ctx, []byte("lock"), client.Absent, []byte("me")) // create-if-absent
```

The client finds the leader, retries with backoff and never double-applies a write.

## 🛠 More ways to run it

- **mTLS:** `cluster/certs/gen.sh && TLS=1 cluster/run.sh`
- **Docker:** `docker compose -f cluster/compose.yaml up --build` (untested, help welcome)
- **Read modes:** `--read-mode readindex|lease|log`, plus `get --mode stale`
- **Ops:** `/livez`, `/readyz`, `/status`, `/metrics`, `/debug/pprof` on `:7201`
- **Engine:** `--engine v2` swaps the in-memory engine for an LSM (experimental; default `v1`)
- **Guides:** [quickstart](docs/guides/quickstart.md) · [clustering](docs/guides/clustering.md) · [ctl](docs/guides/ctl.md) · [operations](docs/guides/operations.md) · [testing](docs/guides/testing.md) · [benchmarks](docs/guides/benchmarks.md)

## 🚧 Limits (honest ones)

One Raft group (no sharding). The default engine keeps data in memory with checkpoints, so it has to fit in RAM; the LSM engine is not yet sweep-tested. No append pipelining yet. Scans page without a snapshot.

## 🤝 Contribute

Pick an issue from [docs/ISSUES.md](docs/ISSUES.md) (many are `good first issue`) and read [CONTRIBUTING.md](CONTRIBUTING.md). Found a sim failure? Attach the `schedule.json`: that file *is* the bug report.

Design: [DESIGN.md](docs/DESIGN.md) · Architecture: [overview.md](docs/architecture/overview.md) · Demo script: [DEMO.md](DEMO.md) · Credits: [ACKNOWLEDGEMENTS.md](ACKNOWLEDGEMENTS.md) · License: MIT

# Benchmarks

## What exists today

### seedkvctl bench

A built-in concurrent load generator for smoke tests and regression sniffing. It is **not** a published benchmark suite and should not be compared across machines without context.

```bash
make bench
# same as:
./bin/seedkvctl bench --ops 10000 --conc 32
```

Full flag surface:

```bash
./bin/seedkvctl bench \
  --ops 10000 \
  --conc 16 \
  --mix 50r50w \
  --keys 1000 \
  --value-size 100
```

- **`--mix`** — read/write percentage as `NNrNNw` (must sum to 100), e.g. `95r5w`.
- Keys are `bench/000123` style; missing keys on read are ignored.
- Output includes ops/s and p50/p99/p99.9 latency in milliseconds. Text mode prints a reminder that this is smoke-only.

Run against a live cluster (`cluster/run.sh` or your own nodes). Tune `--endpoints` if needed.

### Simulator scale receipts

Sweeps measure correctness under faults, not throughput. They still record how much work the simulator did. Published numbers come from checked-in JSON (no hand-waved figures):

| File | What it reports |
|------|-----------------|
| [`results/sweep-3k.json`](../../results/sweep-3k.json) | 6000 runs (seeds 0–2999 × 3- and 5-node), ~49.9 virtual hours, 4.7M client ops, 60s wall |
| [`results/bugs.json`](../../results/bugs.json) | Bug-hunt wall time and seeds tried per planted bug |

Quote any aggregate from those files, not from memory.

## What is not built yet

Tracked in [`docs/ISSUES.md`](../../docs/ISSUES.md):

- **YCSB module (`bench/`)** — separate `go.mod`, go-ycsb binding, workloads A/B/C/F at multiple concurrencies. Not in the tree yet.
- **Evaluation scripts (`scripts/eval.sh`, failover timing, read-mode comparison, plotting)** — intended to write `results/<name>.json` on Linux. Not shipped.

Until those land, do not claim YCSB or cross-platform benchmark numbers in docs or talks. Use `seedkvctl bench` for local smoke only.

## Suggested workflow (today)

1. Start a cluster: `cluster/run.sh` or your deployment.
2. Warm up with a small bench:

```bash
./bin/seedkvctl bench --ops 1000 --conc 4 --mix 50r50w
```

3. Run your target mix; save stdout if you are comparing code changes on the **same** machine:

```bash
./bin/seedkvctl bench --ops 50000 --conc 32 --mix 95r5w 2>&1 | tee results/smoke-bench.txt
```

4. For storage-engine experiments, restart nodes with `--engine v2` (experimental) and repeat. Compare only relative to an earlier run on identical hardware; v2 is still evolving.

## Read-mode baseline

For comparing read paths, set server `--read-mode log|readindex|lease` on all voters (or `READ_MODE=…` in `run.sh`), then rerun the same `bench` command. Interpret deltas cautiously until the formal eval scripts exist.

## Profiling under load

While `bench` runs, capture CPU from the leader's admin port:

```bash
go tool pprof -http=:0 'http://127.0.0.1:7201/debug/pprof/profile?seconds=30'
```

See [operations.md](operations.md) for other admin endpoints.
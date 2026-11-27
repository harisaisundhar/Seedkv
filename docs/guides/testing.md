# Testing

## make targets

```bash
make test    # vet + go test -short ./...
make race    # -race -short
make lint    # gofmt + staticcheck
make sim     # sweep -> results/sweep-$(SEEDS).json
make bugs    # corpus hunt -> results/bugs.*
```

## seedkv-sim

Build: `make build`.

```bash
./bin/seedkv-sim run --seed 0x1f --nodes 3 [--time 20s] [--trace] [--bug B04] [--needs Crash] [--engine v2]
./bin/seedkv-sim sweep --seeds 1000 --from 0 --nodes 3,5 --parallel 8 [--fixed] [--engine v2] > results/sweep.json
./bin/seedkv-sim replay artifacts/bugs/B04/0x5/min.json [--trace] [--timeline]
./bin/seedkv-sim minimize artifacts/bugs/B04/0x5/schedule.json
./bin/seedkv-sim view artifacts/bugs/B04/0x5 [--html out.html]
./bin/seedkv-sim bugs [--only B04] [--budget 2000] [--minutes 10] [--parallel 8]
./bin/seedkv-sim version
```

`bugs` needs an unmutated binary. `hunt` is for mutant builds only (invoked by `bugs`). Non-zero exit on violations or high `lin_unchecked`.

Artifacts per failure: `schedule.json`, `min.json`, `failure.txt`, `timeline.txt`, optional `porcupine.html`, `trace.jsonl` under `--out` (default `artifacts/`).

## results/

- [`results/bugs.md`](../../results/bugs.md) — hunt table (also `results/bugs.json`).
- [`results/sweep-3k.json`](../../results/sweep-3k.json) — example sweep receipt (6000 runs, 1 STORM at `0x428`).

Copy the `replay:` line from stderr after a failure.

## Build tags `bug_bNN`

```bash
go build -tags bug_b04 -o bin/sim-b04 ./cmd/seedkv-sim
./bin/seedkv-sim run --bug B04 --seed 0x5   # rebuilds mutant if needed
```

See `internal/bugs/`, `docs/BUGS.md`.

## Custom `sim.Process` (sketch)

```go
type node struct{}

func (n *node) Start(env sim.Env) error { return nil }
func (n *node) Tick()                   {}
func (n *node) Deliver(from sim.NodeID, msg sim.Message) {}

// msg.String() must be deterministic. Use env.FS(), env.Send(), env.Rand() only.
// Call env.Fail(err) on unrecoverable storage errors.
```

Optional: `sim.Checker` (`AfterEvent`, `AtEnd`), `sim.Abstract` for coverage. Wire via `sim.Factory` like `internal/simnode`.

## Determinism

One seed fixes faults and all `env.Rand()` draws. Virtual time only; no wall clock inside processes. `replay`/`minimize` must reproduce checker + trace hash. Parallelism is across seeds (`sweep --parallel`), not inside one run.
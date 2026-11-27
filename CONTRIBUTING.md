# Contributing to seedkv

Thanks for helping. Open work is tracked in GitHub issues; [docs/ISSUES.md](docs/ISSUES.md) is the seed list, grouped by area and labeled `good first issue` where it fits.

## Build and test

```bash
make build            # bin/seedkv, bin/seedkvctl, bin/seedkv-sim
make test             # vet + short tests
make race
make sim SEEDS=1000   # simulator sweep on the unmutated build; must report 0 violations
make bugs             # plant each corpus bug and check the simulator finds it
cluster/run.sh        # 3 local nodes
```

Go 1.27. `make proto` needs `protoc`, `protoc-gen-go` and `protoc-gen-go-grpc`.

## A simulator failure

Every failure prints one line:

```
FAIL seed=0x1f checker=LIN t=12.4s replay: seedkv-sim replay artifacts/n3/0x1f/schedule.json
```

Attach the `schedule.json` (or `min.json` after `seedkv-sim minimize`) to the issue. That file reproduces the run exactly. `seedkv-sim view <dir>` renders an HTML timeline.

## Determinism rules (code under `internal/raft`, `internal/kv`, `internal/engine`, `internal/replica`, `sim`, `check`)

- No goroutines, no `time.Now`, no global `math/rand`. Time and randomness come from the environment.
- Never range over a map where the order reaches output, messages or state. Sort keys first.
- All file access goes through `vfs.FS`, so the simulator can crash, tear and corrupt it.
- `seedkv-sim run --seed N` twice must print the same trace hash.

## Adding a bug to the corpus

1. Add `internal/bugs/bNN_on.go` (`//go:build bug_bNN`, `const BNN = true`) and the matching `_off.go`.
2. Guard the mutation with `if bugs.BNN { ... }` at the one place it belongs.
3. Add the row (ID, name, source, expected checker, the swarm classes it needs) to the corpus in `internal/bugs/bugs.go`.
4. `seedkv-sim bugs --only BNN` must find it, and the control run must stay clean.

## Style

`gofmt`, `go vet`, `staticcheck`. Comments state constraints the code can't show. Commits follow Conventional Commits.

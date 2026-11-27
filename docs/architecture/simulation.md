# Simulation

The simulator replaces the operating system: a virtual clock, a network, crashable disks, and a schedule of faults. Production code under `internal/` and `vfs/` never sees real time or goroutines in the hot path; it reads time and randomness from [`sim.Env`](../../sim/sim.go#L30).

```mermaid
flowchart LR
  sched["Schedule: seed, options, tokens"] --> world["World.run"]
  world --> heap["event heap (at, seq)"]
  heap --> tick["Tick / Deliver / Fault"]
  tick --> proc["simnode.Node / Client"]
  proc --> vfs["sim/disk.FS"]
  tick --> check["Ghost + Lin checkers"]
  world --> trace["trace hash + optional timeline"]
```

## Event loop

[`World`](../../sim/world.go#L76) owns a min-heap of [`event`](../../sim/world.go#L32) values ordered by virtual time `at`, then insertion `seq`, so tie-breaking is deterministic. Kinds include node ticks, message delivery, fault tokens, crash restarts, the liveness phase boundary, and shutdown. [`Run`](../../sim/sim.go#L191) draws a [`Schedule`](../../sim/schedule.go#L65) from the seed; [`Replay`](../../sim/sim.go#L196) runs that schedule byte-for-byte.

## Network

[`World.send`](../../sim/world.go#L286) enqueues delivery events with drawn delay, loss, and duplication ([`NetOptions`](../../sim/sim.go#L98)). Partitions, one-way cuts, partial links, and clogging come from [`FaultToken`](../../sim/schedule.go#L38) kinds. A node can read [`Env.Now`](../../sim/world.go#L481) with per-node drift and optional clock jumps when lease-read hunts need them.

## Crashable disk

Each node gets [`sim/disk.FS`](../../sim/disk/fs.go#L48): sector-aligned writes, torn tails, sticky `Sync` failure, crash on power loss, EIO and misdirect arms from tokens, and probabilistic bit flips under `wal/` and `ckpt/` ([`flipPrefixes`](../../sim/schedule.go#L87)). The same [`vfs.FS`](../../vfs/vfs.go#L15) interface backs the real [`osfs`](../../vfs/osfs/osfs.go) implementation.

## Swarm and tokens

[`SwarmMask`](../../sim/swarm.go#L10) turns fault classes on per seed (loss, delay, crash, torn writes, membership, snapshot pressure, and others). [`Generate`](../../sim/schedule.go#L90) also draws process [`Flags`](../../sim/sim.go#L89): PreVote, CheckQuorum, lease reads, engine version, short sessions. Tokens name a time, a kind, a node, and arguments (crash duration, partition peers, EIO nth write, and so on).

## Buggify

[`sim.Buggify`](../../sim/buggify.go#L6) is a cooperative fault hook: the first call per site in a run may arm it; later calls at an armed site fire with fixed probability. The replica passes a callback for sites like early checkpointing. Outside the simulator it is always false.

## Checkers

[`check.Ghost`](../../check/ghost.go#L47) tracks ES, LM, LC, SMS, CM, DUR, and EO from node callbacks. [`check.Lin`](../../check/lin.go#L86) records client history and runs Porcupine at the end for LIN; LIVE requires every client op to finish in the liveness phase ([`enterLiveness`](../../sim/world.go#L422)). The world enforces STORM ([`maxEvents`](../../sim/world.go#L26)) and BOOT ([`failStop`](../../sim/world.go#L238)) without a planted fault.

## Minimize, replay, determinism

[`Minimize`](../../sim/minimize.go#L14) ddmin-shrinks tokens, then drops swarm classes, then shortens the fault phase. Every test is a full `Replay`, never a re-draw from the seed. Two runs of `seedkv-sim run --seed N` must yield the same trace hash ([`CONTRIBUTING.md`](../../CONTRIBUTING.md#determinism-rules-code-under-internalraft-internalkv-internalengine-internalreplica-sim-check)). No `time.Now`, no background goroutines in consensus paths; sort map keys before they affect output.
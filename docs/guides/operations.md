# Operations

## Admin HTTP (`--admin-addr`, default `:7201`)

| Path | Purpose |
|------|---------|
| `/livez` | Process up |
| `/readyz` | Store + leader checks; `503` on failure; `?noleader` skips leader |
| `/status` | JSON cluster view |
| `/metrics` | Prometheus |
| `/debug/pprof/*` | Go profiles (admin port only, not gRPC) |

```bash
curl -s 127.0.0.1:7201/readyz
curl -s 127.0.0.1:7201/status | jq .
go tool pprof -http=:0 'http://127.0.0.1:7201/debug/pprof/profile?seconds=30'
```

No TLS on admin. Containers: `./bin/seedkv healthcheck http://127.0.0.1:7201/readyz`.

## Data layout (`--data-dir`)

```
hardstate.0, hardstate.1
wal/*.seg                 # Raft log segments
ckpt/*.ckpt               # checkpoints (v1 engine)
```

With `--engine v2`: add `CURRENT`, `MANIFEST-*`, `sst/*.sst` (experimental LSM).

## Checkpoints and compaction

Checkpoints every `--snapshot-entries` (default `10000`) applied entries. The logstore drops whole `wal/` segments below the compaction index after a durable checkpoint. Snapshots install through the engine `Restore`.

## Engines and reads

| Flag | Meaning |
|------|---------|
| `--engine v1` | Default: memory + checkpoints (RAM-sized data) |
| `--engine v2` | Experimental LSM; same flag on every node |

```bash
--read-mode readindex|lease|log
--lease-drift-ppm 500
```

`seedkvctl get --mode stale|lease` overrides per read.

## Fail-stop and recovery

Storage or fsync errors stop the replica (`storage failed; stopping (fail-stop)`). Mid-log corruption (`logstore.ErrCorrupt`) refuses startup; torn log tails are truncated on open.

Recovery:

1. Wipe `--data-dir`.
2. Start with `--join` and current `--initial-cluster` peers.
3. `./bin/seedkvctl member replace <id> <peer-addr>` (or remove, add, promote).

## Shutdown

`SIGINT`/`SIGTERM`: drain gRPC, shutdown admin (1s), close replica. `cluster/run.sh` traps Ctrl-C. Config removal exits with `ErrRemoved` and tells you to wipe data before reuse.

```bash
--log-level debug|info|warn|error
--log-format text|json
```
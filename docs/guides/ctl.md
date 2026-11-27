# seedkvctl

```bash
./bin/seedkvctl [flags] <command>
```

Globals: `--endpoints` (default `127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003`, env `SEEDKV_ENDPOINTS`), `-o text|json`, `--timeout 10s`, `--tls-ca` + `--tls-cert` + `--tls-key` for mTLS.

## KV

```bash
./bin/seedkvctl put <key> <value>
./bin/seedkvctl get <key> [--mode linearizable|stale|lease]
./bin/seedkvctl del <key>
./bin/seedkvctl cas <key> <expect|--absent> <new>
./bin/seedkvctl scan <start> [<end>] [--limit N]
```

`get` exit 3 if missing. `cas` exit 4 on compare failure.

## Cluster and members

```bash
./bin/seedkvctl cluster status
./bin/seedkvctl member list
./bin/seedkvctl member add <id> <peer-addr>
./bin/seedkvctl member promote <id>
./bin/seedkvctl member remove <id>
./bin/seedkvctl member replace <id> <peer-addr>
```

`status` prints one row per endpoint (role, term, leader, commit, applied, checkpoint, error). `replace` prints wipe/rejoin steps on stderr.

## bench

Smoke load (not YCSB):

```bash
./bin/seedkvctl bench --ops 10000 --conc 16 --mix 50r50w --keys 1000 --value-size 100
```

`--mix` is `NNrNNw` (e.g. `95r5w`). Keys are `bench/000123`. See [benchmarks.md](benchmarks.md).

## version

```bash
./bin/seedkvctl version
```
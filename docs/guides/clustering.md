# Clustering

One Raft group; same flags on every node except `--id`, addresses, and `--data-dir`.

## Bootstrap

Peers must agree on `--initial-cluster=id=peer-addr,...` (peer addresses only):

```bash
./bin/seedkv --id 1 --data-dir ./data/1 \
  --client-addr 127.0.0.1:7001 --peer-addr 127.0.0.1:7101 --admin-addr 127.0.0.1:7201 \
  --initial-cluster 1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103
```

`cluster/run.sh` is the same layout for three nodes. Without `--join`, the map must include this node's id as a voter.

## Join and membership

New node (empty dir, `--join`, member list to contact):

```bash
./bin/seedkv --id 4 --data-dir ./data/4 --join \
  --client-addr 127.0.0.1:7004 --peer-addr 127.0.0.1:7104 --admin-addr 127.0.0.1:7204 \
  --initial-cluster 1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103
```

Then:

```bash
./bin/seedkvctl member add 4 127.0.0.1:7104
./bin/seedkvctl member promote 4
./bin/seedkvctl member list
./bin/seedkvctl member remove 3
./bin/seedkvctl member replace 3 127.0.0.1:7103
```

`add` always starts as a **learner**; `promote` retries until caught up. `replace` removes, expects a wiped data dir and `--join` restart, then re-adds and promotes.

Removed nodes exit with a log to wipe `--data-dir` before reusing the id.

## mTLS

```bash
cluster/certs/gen.sh
TLS=1 cluster/run.sh
```

Client:

```bash
./bin/seedkvctl --tls-ca cluster/certs/out/ca.pem \
  --tls-cert cluster/certs/out/client.pem --tls-key cluster/certs/out/client-key.pem cluster status
```

Each node needs `--tls-ca`, `--tls-cert`, `--tls-key`. Peer and client gRPC use mTLS; admin HTTP stays plain. Certs are for local testing only.

## Read modes

Match on all voters:

```bash
--read-mode readindex   # default
--read-mode lease       # --lease-drift-ppm default 500
--read-mode log
```

Or `READ_MODE=lease cluster/run.sh`.

## Docker (untested)

```bash
docker compose -f cluster/compose.yaml up --build
```

Not regularly tested; use `cluster/run.sh` first. Host clients: `127.0.0.1:7001–7003`.
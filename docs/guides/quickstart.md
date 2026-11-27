# Quickstart

Build a 3-node cluster, use `seedkvctl`, call Go `client`, stop. Requires Go 1.27.

## Build and start

```bash
make build
cluster/run.sh
```

| Node | Client | Admin |
|------|--------|-------|
| 1–3 | 127.0.0.1:7001–7003 | http://127.0.0.1:7201–7203 |

Data under `./tmp/cluster`. `KEEP=1 cluster/run.sh` restarts without wiping. Ctrl-C stops all nodes.

## seedkvctl

Second terminal:

```bash
./bin/seedkvctl put hello world
./bin/seedkvctl get hello
./bin/seedkvctl scan "" --limit 10
./bin/seedkvctl cas hello world hi
./bin/seedkvctl del hello
./bin/seedkvctl cluster status
```

`-o json` on any command. `get` exits 3 if missing; `cas` exits 4 on mismatch.

Kill the leader PID from `run.sh`, then `./bin/seedkvctl put still alive` to watch failover.

## Go client

```go
c, _ := client.New(client.Config{
    Endpoints: []string{"127.0.0.1:7001", "127.0.0.1:7002", "127.0.0.1:7003"},
})
defer c.Close()
ctx := context.Background()

c.Put(ctx, []byte("greeting"), []byte("hello"))
v, _ := c.Get(ctx, []byte("greeting"))
it := c.Scan(ctx, []byte(""), nil)
for it.Next() { _ = it.Item() }
c.CAS(ctx, []byte("k"), client.Absent, []byte("v"))
```

Writes are exactly-once; the client follows leader redirects.

## Docker (untested)

```bash
docker compose -f cluster/compose.yaml up --build
```

Prefer `cluster/run.sh` for local dev. See [clustering.md](clustering.md), [ctl.md](ctl.md), [operations.md](operations.md).
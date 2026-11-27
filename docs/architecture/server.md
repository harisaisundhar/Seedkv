# Server and client

[`internal/server`](../../internal/server/server.go#L38) wraps one [`replica`](../../internal/replica/replica.go) behind gRPC and HTTP.admin. It is a driver like [`simnode.Node`](../../internal/simnode/node.go#L16): tick, step inbound Raft traffic, propose client ops, send outbound messages after each drain.

```mermaid
flowchart TB
  clients["client / grpcurl"] --> kvg["KV + Session + Cluster gRPC"]
  peers["peer nodes"] --> raftg["Raft bidi stream"]
  kvg --> loop["single loop goroutine"]
  raftg --> loop
  loop --> rep["replica: Tick/Step/Propose/drain"]
  loop --> tr["transport.send"]
  admin["HTTP admin"] --> status["Status snapshot"]
```

## gRPC services

[`grpc.go`](../../internal/server/grpc.go) implements KV (Get, Put, Delete, CAS, Scan), Session (`Register`), and Cluster (status, member add/promote/remove). Errors map from [`kv.Result`](../../internal/kv/kv.go#L31) codes. Non-leader writes return gRPC `FailedPrecondition` with a leader-address trailer the client follows.

## Loop goroutine

Only [`loop`](../../internal/server/server.go#L276) mutates the replica. A ticker drives `Tick`; peer messages arrive on `recvc`; client writes on `propc`; linearizable reads on `readc`. Storage errors publish fail-stop state and stop the process. Removed members exit once the applied config drops them.

## Batching

[`queued`](../../internal/server/server.go#L315) coalesces up to [`maxBatch`](../../internal/server/server.go#L31) inbound Raft messages before one drain so one fsync covers a burst. [`propose`](../../internal/server/server.go#L330) batches up to 256 client proposals per turn ([`ProposeBatch`](../../internal/replica/replica.go#L225)), except configuration changes, which run alone. Each batch shares one leader-time stamp for session TTL.

## Peer streams

[`transport`](../../internal/server/transport.go#L37) maintains one bidi gRPC stream per peer address map entry. Outbound Raft messages enqueue after drain; inbound messages decode to [`raft.Message`](../../internal/raft/raft.go#L67) and feed the loop. Address updates follow membership changes in cluster status.

## Admin HTTP

[`adminHandler`](../../internal/server/admin.go#L15) serves `/livez`, `/readyz`, `/status` (JSON snapshot), Prometheus `/metrics`, and `/debug/pprof` on `--admin-addr` only. [`readyz`](../../internal/server/admin.go#L38) checks node readiness, optional leader presence, and store health.

## TLS

[`Config.ServerTLS`](../../internal/server/config.go#L51) secures client and peer listeners; [`PeerTLS`](../../internal/server/config.go#L54) secures outbound peer dials. Nil means plaintext. The cluster compose scripts generate certs under `cluster/certs/`.

## Client library

Package [`client`](../../client/client.go#L1) dials multiple endpoints, tracks the last known leader, retries with backoff, and reuses session sequence numbers for exactly-once writes. [`ReadMode`](../../client/client.go#L36) selects linearizable, lease, or stale reads. Stale reads may hit any replica via gRPC without a Raft round. `seedkvctl` is a thin CLI over the same API.
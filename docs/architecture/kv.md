# KV state machine

[`internal/kv`](../../internal/kv/kv.go#L52) turns committed Raft entries into engine batches. User keys must not start with `0x00`; reserved prefixes hold sessions, membership, and a replicated logical clock.

```mermaid
flowchart LR
  entry["Raft Entry.Data"] --> decode["Command decode"]
  decode --> sess{"ClientID != 0?"}
  sess -->|yes| dedup["session seq dedup"]
  sess -->|no| exec["exec: Put/Delete/CAS"]
  dedup --> exec
  exec --> batch["engine.Batch"]
  batch --> eng["engine.Apply(index)"]
```

## Commands

[`Kind`](../../internal/kv/codec.go#L10) covers Register, Put, Delete, CAS, and Noop. [`Command`](../../internal/kv/codec.go#L29) carries key, value, CAS expect/version fields, and [`LeaderTimeUnixMs`](../../internal/kv/codec.go#L36) stamped by the leader before propose so session expiry is identical on every replica. [`Encode`](../../internal/kv/codec.go#L74) / [`Decode`](../../internal/kv/codec.go#L96) enforce size limits ([`MaxKey`](../../internal/kv/codec.go#L21), [`MaxValue`](../../internal/kv/codec.go#L22)).

## Sessions and exactly-once

Clients [`Register`](../../internal/kv/kv.go#L163) to obtain a `client_id`. Each write carries a monotonic `seq`. [`Apply`](../../internal/kv/kv.go#L147) looks up the session: unknown or expired sessions get `ErrSessionExpired`; a duplicate `seq` returns the cached result without re-running the mutation ([`B11`](../../internal/kv/kv.go#L183) guards the bug corpus case); a lower `seq` is `ErrStale`. Periodic [`expire`](../../internal/kv/kv.go#L225) deletes idle sessions using replicated clock state, not local wall time.

## Versions

Put and successful CAS attach the Raft log index as the key version ([`exec`](../../internal/kv/kv.go#L201)). Delete tombstones the key at that index. [`Get`](../../internal/kv/kv.go#L69) returns the live value and version. Conf-change entries update member keys or mark indexes without user data.

## CAS

CAS succeeds when the key is absent and `ExpectAbsent` is set, or when the value and optional [`ExpectVersion`](../../internal/kv/codec.go#L35) match. Failure returns `ErrPrecondition` with the current value and version. The Go client uses nil `Absent` for “key must not exist” ([`client.Absent`](../../client/client.go#L52)).

## Scans

[`StateMachine.Scan`](../../internal/kv/kv.go#L84) walks the engine in key order with an optional end bound and limit, skipping tombstones. The gRPC Scan API streams pages with a continuation key. Internal scans support session expiry and membership listing ([`Members`](../../internal/kv/kv.go#L105)).

## Apply path

Membership changes and no-ops [`Mark`](../../internal/kv/kv.go#L132) the index. Normal commands build a batch (clock tick, optional session update, data ops) and call [`eng.Apply`](../../internal/kv/kv.go#L166) once per index. The replica records per-index outcomes for write waiters and simulator ghost events.

## Errors

[`ErrCode`](../../internal/kv/kv.go#L16) covers bad commands, stale or expired sessions, precondition failures, and oversize payloads. Results serialize into the log for exactly-once replay; gRPC layers map them to status codes ([`resultErr`](../../internal/server/grpc.go#L52)).
# Storage

Durability sits behind [`vfs.FS`](../../vfs/vfs.go#L15). The Raft log is the write-ahead log for consensus; engine v1 checkpoints are skiplist snapshots; engine v2 adds SSTs and a manifest while still using the Raft log as its WAL.

```mermaid
flowchart TB
  rep["replica.drain"] --> log["logstore: segments + hard state"]
  rep --> eng["engine v1 or v2"]
  log --> vfs["vfs.FS"]
  eng --> vfs
  log --> wal["wal/*.seg framed records"]
  eng --> ckpt["ckpt/*.ckpt (v1 format)"]
  eng --> lsm["lsm/: SSTs + MANIFEST (v2)"]
```

## vfs

[`vfs.FS`](../../vfs/vfs.go#L15) is a minimal Pebble-shaped API: create, open, rename, directory sync. [`File.Sync`](../../vfs/vfs.go#L34) is sticky: after the first failure every later Sync fails. [`DurableRename`](../../vfs/vfs.go#L63) and [`WriteFileDurable`](../../vfs/vfs.go#L83) match Postgres-style atomic replace. Helpers live in package `vfs`; implementations are [`osfs`](../../vfs/osfs/osfs.go) on the server and [`sim/disk`](../../sim/disk/fs.go#L48) in simulation.

## logstore

[`logstore.Open`](../../internal/logstore/logstore.go#L70) recovers [`wal/`](../../internal/logstore/format.go#L43) segment files with a fixed header and length-prefixed records ([`encodeRecord`](../../internal/logstore/format.go#L66)). Hard state lives in dual rotating slots ([`writeSlot`](../../internal/logstore/logstore.go#L126)). [`recover`](../../internal/logstore/logstore.go#L158) walks segments: a bad record on the last segment with no well-formed record after it is a torn tail and is truncated; a bad record with valid bytes following is corruption ([`validAfter`](../../internal/logstore/logstore.go#L277)). Snapshot metadata in `logmeta` bounds the log; [`ApplySnapshot`](../../internal/logstore/logstore.go#L546) and [`Compact`](../../internal/logstore/logstore.go#L563) drop prefix segments.

## Engine v1

[`engine.OpenV1`](../../internal/engine/engine.go#L83) keeps user data in an in-memory [`skiplist`](../../internal/engine/skiplist.go). [`Apply`](../../internal/engine/engine.go#L139) runs a batch at a Raft index. [`Checkpoint`](../../internal/engine/engine.go#L192) writes a verifiable snapshot file under `ckpt/` and retains the newest N references. Open replays the last checkpoint, then the replica catches the log up from `applied+1`.

## Engine v2 (LSM)

[`engine.OpenLSM`](../../internal/engine/lsm.go#L70) builds memtables on a skiplist, flushes immutable tables to sorted SSTs with block indexes and bloom filters ([`lsm_sst.go`](../../internal/engine/lsm_sst.go), [`lsm_block.go`](../../internal/engine/lsm_block.go)), and compacts across [`lsmLevels`](../../internal/engine/lsm.go#L26) with [`Step`](../../internal/engine/lsm.go#L243). A [`manifest`](../../internal/engine/lsm_manifest.go#L8) append log records file adds and deletes; torn final records are ignored, bad records with trailing bytes are corruption. A block cache speeds SST reads.

## FlushedIndex rule

The Raft log remains the LSM's WAL. [`FlushedIndex`](../../internal/engine/lsm.go#L128) is the highest applied index whose mutations are covered by a durable SST flush recorded in the manifest. [`maybeCheckpoint`](../../internal/replica/replica.go#L439) refuses to compact the Raft log past `applied` until `FlushedIndex >= applied`, so a crash never leaves committed KV state only in the memtable. Snapshots still use the v1 checkpoint encoding so install paths stay shared ([`Restore`](../../internal/engine/lsm.go#L295)).

## Failure modes

A sticky `Sync` on WAL or SST aborts the replica driver; the server fails stop rather than acknowledging past that point. Misdirected or torn checkpoint bytes are detected by [`engine.Verify`](../../internal/engine/engine.go#L245) before a snapshot ships to followers. Simulator bit-flip and EIO tokens exercise the same paths without separate code.

[`replica.drain`](../../internal/replica/replica.go#L294) is the only production path that appends, fsyncs, applies, and optionally checkpoints in one turn. Both engines implement [`engine.DB`](../../internal/engine/engine.go#L258) (`Apply`, `Checkpoint`, `FlushedIndex`, `Restore`).
# Bugs

## The planted-bug corpus

17 bugs from the literature (`internal/bugs/bugs.go`), each behind a build tag. `make bugs` hunts each one in the simulator and writes [`results/bugs.md`](../results/bugs.md) and `results/bugs.json`: whether it was found, after how many seeds and how much virtual time, the minimized token count, the checker that caught it, 3-of-3 replays, and an unmutated control run. Bugs the hunt misses are open issues ([ISSUES.md](ISSUES.md)).

Last hunt: 9 of 17 found cleanly (B03, B04, B08, B11, B12, B13, B14, B16, B17). B01, B05 and B06 show as found, but their control run is DIRTY: the unmutated build hits the same STORM (see ISSUES). Missed: B02, B07, B09, B10, B15.

Two LSM bugs, B18 (SST and `FlushedIndex` in separate manifest edits) and B19 (compaction deletes inputs before the manifest sync), are in the corpus but not yet hunted: they need `--engine v2` in the hunt.

Directed raft tests cover several corpus bugs independently of the simulator:

| Bug | Directed test |
|---|---|
| B01 Figure 8 commit | `TestStaleMatchDoesNotCommitOldTerm` |
| B02 vote not durable before reply | `TestVoteIsInTheSameReadyAsTheResponse` |
| B05 lease safety | `TestLeaseNeedsFreshAcks`, `TestVotesIgnoredInLeaseAndAtBoot` |
| B06 no PreVote | `TestPreVoteKeepsAPartitionedNodesTerm` |
| B07 no CheckQuorum | `TestCheckQuorumStepsDownAnIsolatedLeader` |
| B08 late append truncates | `TestLateAppendDoesNotTruncate` |
| B09 stale reply lowers match | `TestStaleReplyDoesNotLowerMatch` |
| B10 follower commit bound | `TestFollowerCommitBoundedByLastNew` |
| B14 stale snapshot | `TestStaleSnapshotIgnored` |
| B15 membership gate | `TestConfChangeGates` |

## Real bugs found in seedkv itself

Found by the simulator, the cluster smoke test or review, and fixed:

- **Two clients shared one session.** Proposal outcomes were matched by bytes only; two Register commands are identical, so a client whose Register was overwritten by another leader's was told it got that session. Outcomes now also match the term. Found as a LIVE hang on seed 0x6fd.
- **One fsync per peer message.** The server drained the replica after every incoming message. Queued messages are now stepped together; leader fsyncs per write fell from 0.98 to 0.38 and mixed throughput roughly doubled on a laptop.
- **Restarted peers reconnected slowly.** gRPC's default reconnect backoff grows toward 120 s; peers now use 100 ms to 1 s.
- **The leader reported a stale match for itself** in `member list`.
- **A checkpoint was trusted without reading it back**; it is now verified before the log is compacted.
- **A node failed to boot without an injected fault** (caught by BOOT) and **a client stopped retrying after a timeout** (caught by LIVE); both fixed in earlier rounds.
- **A removed voter campaigned forever** with PreVote and CheckQuorum off. Worked around in the simulator, open in ISSUES.

Earlier prototype (dkv) loopholes, fixed before the rewrite: shared session ids across processes, compaction before advance, empty snapshots from a restarted leader, in-place log rewrites, configuration lost on compaction, a malformed command wedging the log, a 16-bit key length overflow, a handler data race, ignored storage errors, and a Docker user that could not write its volume.

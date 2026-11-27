# Issues

Filed on GitHub as 16 issues. Each one is a checklist, so the longer list that used to live here is the body of the issue it names. Open ones: https://github.com/harisaisundhar/Seedkv/issues

| | Issue | What it covers |
|---|---|---|
| [#1](https://github.com/harisaisundhar/Seedkv/issues/1) | STORM on the unmutated build blocks the 10k sweep | Seeds `0x428` and `0x2e7`. Do this first. |
| [#2](https://github.com/harisaisundhar/Seedkv/issues/2) | Reject below match is resent forever, and a removed voter campaigns forever | The two raft bugs the sweep currently hides. |
| [#3](https://github.com/harisaisundhar/Seedkv/issues/3) | Bug hunt gaps | B02, B07, B09, B10, B15 missed. B01, B05, B06 are false finds. B18 and B19 not hunted. |
| [#4](https://github.com/harisaisundhar/Seedkv/issues/4) | Checker gaps | Session uniqueness, DUR quorum, hard-state bit flips, expired-session retry. |
| [#5](https://github.com/harisaisundhar/Seedkv/issues/5) | Tests are thin | Determinism lint, fuzz, pinned regressions, unit tests, raft coverage, engine model tests. |
| [#6](https://github.com/harisaisundhar/Seedkv/issues/6) | Docker, compose and GitHub workflows have never run | Goreleaser itself has run locally for v0.1.0. |
| [#7](https://github.com/harisaisundhar/Seedkv/issues/7) | No append pipelining, and catch-up takes about 3s | |
| [#8](https://github.com/harisaisundhar/Seedkv/issues/8) | mTLS does not check the caller, and the admin port is open | |
| [#9](https://github.com/harisaisundhar/Seedkv/issues/9) | Client and server polish | TLS errors, `localhost` hangs, role logs, checkpoint on shutdown, directory fsync, `bench --sessions`, scan snapshots. |
| [#10](https://github.com/harisaisundhar/Seedkv/issues/10) | No benchmark numbers yet | YCSB binding and the eval scripts. |
| [#11](https://github.com/harisaisundhar/Seedkv/issues/11) | RESEARCH.md, and a trace-viewer screenshot | The demo GIF is already in the repo. |
| [#12](https://github.com/harisaisundhar/Seedkv/issues/12) | LSM v2 never compacts, and it is not the default | `Step` is never called. Close, restore, `FlushedIndex`, scans, the v2 sweep, then v0.2.0. |
| [#13](https://github.com/harisaisundhar/Seedkv/issues/13) | Leader transfer | |
| [#14](https://github.com/harisaisundhar/Seedkv/issues/14) | Chunked snapshots | |
| [#15](https://github.com/harisaisundhar/Seedkv/issues/15) | v0.3.0 ecosystem | Public sim kit, etcd-raft adapter, Maelstrom `lin-kv`. |
| [#16](https://github.com/harisaisundhar/Seedkv/issues/16) | Stretch | TLA+ traces, ambiguous-tail recovery, point-in-time restore, multi-Raft, an etcd comparison. |

Status as of 2026-11-27, v0.1.0.

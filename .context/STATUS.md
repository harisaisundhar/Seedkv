# Status — 2026-11-27

One local commit on `main`, tagged `v0.1.0`. Not on GitHub yet.

## Git

- Author and committer: Harisai `<harisaisundhar@gmail.com>`. No other identity.
- `origin` is `git@github-personal:harisaisundhar/Seedkv.git`. The `github-personal`
  host in `~/.ssh/config` is github.com with `~/.ssh/id_ed25519_personal`.
- This repo's `core.sshCommand` forces that key and `IdentitiesOnly`, so a plain
  push does not offer the work key.
- License: MIT. Module path stays `github.com/harisaisundhar/seedkv` (GitHub
  treats the `Seedkv` repo name as the same).

Push it yourself, from `~/Projects/dkv`:

```bash
git push -u origin main --follow-tags
```

Same thing spelled out:

```bash
GIT_SSH_COMMAND='ssh -i ~/.ssh/id_ed25519_personal -o IdentitiesOnly=yes' \
  git push git@github-personal:harisaisundhar/Seedkv.git main --follow-tags
```

A push from this machine is blocked by the local git hook. Run it in your own terminal.

## After it is on GitHub

1. `gh auth login -h github.com` as harisaisundhar (the `gh` here is signed in to the work host only).
2. File the issues in `docs/ISSUES.md`. Each `###` heading is one issue; the next line is `Labels:`.

## Where the code is

| Area | State |
|---|---|
| Phases 0–8 (M1) | Built. `make` targets, server, client, `seedkvctl`, sim, checkers, bug corpus, docs, guides, demo GIF, goreleaser config. |
| Release | `v0.1.0` tag. `goreleaser release --skip=publish,docker` succeeded locally (`dist/`, gitignored). `./dist/seedkv_darwin_arm64_v8.0/seedkv --version` prints `seedkv 0.1.0`. Docker image not built (no Docker here). |
| Engine v2 | `--engine v2` on the server and `seedkv-sim run`/`sweep`. Default stays `v1`. |
| Sweep | `results/sweep-3k.json`: 6000 runs, 1 STORM (seed `0x428`). |
| Bug hunt | `results/bugs.md`: 9 clean finds. B01, B05, B06 are false finds (same STORM). B18 and B19 are in the corpus and not hunted. |

## Pick up here

In order, from `docs/ISSUES.md`:

1. STORM on the unmutated build (`0x428`, `0x2e7`). Blocks the 10k sweep and makes bug-hunt numbers noisy.
2. The replica never calls `engine.Step`, so v2 compaction never runs. Also `Replica.Close` does not close the engine.
3. `make sim SEEDS=1000` with `--engine v2`, then the 10k sweep.
4. Hunt B18 and B19 with `--engine v2`.
5. File the GitHub issues once `gh` is logged in to github.com.

Do not flip the default engine to v2, and do not start the ecosystem work (phase 10), until the sweep is clean.

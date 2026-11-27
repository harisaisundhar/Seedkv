| ID | Bug | Source | Found | Seeds to find | Virtual time | Min tokens | Caught by | Expected | Replays | Control |
|---|---|---|---|---|---|---|---|---|---|---|
| B01 | Commit a previous term's entry by counting replicas | Raft §5.4.2, Figure 8 | yes | 744 | 6h11m53s | 16 | STORM | SMS, LIN | 3/3 | DIRTY: the minimized schedule fails without the bug: STORM |
| B02 | Vote or term not durable before the vote reply | Raft Figure 2 | no | — (2000 tried) | 16h40m0s | — | — | ES |  | clean (500 seeds) |
| B03 | AppendEntries acked before the entries are durable | Raft Figure 2 | yes | 23 | 11m25s | 3 | STORM | DUR, SMS | 3/3 | clean (23 seeds) |
| B04 | ReadIndex served without confirming leadership | Ongaro thesis §6.4 | yes | 6 | 3m0s | 1 | LIN | LIN | 3/3 | clean (6 seeds) |
| B05 | Lease read with CheckQuorum off | Ongaro thesis §6.4.1; raft-rs#141 | yes | 744 | 6h11m53s | 16 | STORM | LIN | 3/3 | DIRTY: the minimized schedule fails without the bug: STORM |
| B06 | No PreVote: a rejoining node bumps the term | Ongaro thesis ch. 9 | yes | 744 | 6h11m53s | 16 | STORM | LIVE | 3/3 | DIRTY: the minimized schedule fails without the bug: STORM |
| B07 | No CheckQuorum: an isolated leader never steps down | Cloudflare, Nov 2020 | no | — (2000 tried) | 16h40m0s | — | — | LIVE, LIN |  | clean (500 seeds) |
| B08 | A late append truncates without a real conflict | Raft Figure 2, AppendEntries rule 3 | yes | 1 | 14s | 0 | STORM | LM, SMS, DUR | 3/3 | clean (1 seeds) |
| B09 | A stale reply moves match backwards | SandTable (RaftOS) | no | — (2000 tried) | 16h40m0s | — | — | SMS |  | clean (500 seeds) |
| B10 | Follower commit not bounded by the last new entry | Raft Figure 2, AppendEntries rule 5 | no | — (2000 tried) | 16h40m0s | — | — | SMS |  | clean (500 seeds) |
| B11 | No session dedup: a retry applies twice | Ongaro thesis §6.3 | yes | 1 | 2s | 0 | EO | EO, LIN | 3/3 | clean (1 seeds) |
| B12 | Mid-log corruption truncated as a torn tail | Alagappan et al., FAST'18 | yes | 52 | 25m35s | 2 | STORM | DUR, SMS | 3/3 | clean (52 seeds) |
| B13 | No directory fsync after rename or create | Pillai et al., OSDI'14 | yes | 1 | 25s | 1 | STORM | DUR | 3/3 | clean (1 seeds) |
| B14 | A snapshot older than the commit index is installed | etcd-io/raft#108 | yes | 1 | 15s | 0 | CM | SMS, CM | 3/3 | clean (1 seeds) |
| B15 | Membership change before a current-term commit | Ongaro, raft-dev 2015 | no | — (2000 tried) | 16h40m0s | — | — | ES, SMS |  | clean (500 seeds) |
| B16 | fsync error retried and treated as success | fsyncgate (PostgreSQL, 2018) | yes | 133 | 1h6m30s | 7 | STORM | DUR | 3/3 | clean (133 seeds) |
| B17 | Torn record accepted: length trusted, CRC skipped | LevelDB log format; etcd isTornEntry | yes | 6 | 2m41s | 4 | SMS | DUR, SMS | 3/3 | clean (6 seeds) |

12 of 17 flagged; 9 are clean finds. B01, B05 and B06 are false finds: their minimized schedule storms without the bug (the open STORM issue). B18 and B19 (LSM) are not hunted yet.

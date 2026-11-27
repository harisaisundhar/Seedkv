# 10-minute demo: a planted bug, found, shrunk and explained

Uses B04 (ReadIndex served without confirming leadership, Ongaro thesis §6.4): the last hunt found it at seed 0x5 after 6 seeds, minimized to 1 fault token. The plan called for B01, but the hunt does not find Figure 8 (see docs/DESIGN.md, review notes).

1. **Plant and hunt.**
   ```bash
   make build
   ./bin/seedkv-sim bugs --only B04 --results ""
   ```
   It builds `bin/sim-b04` with `-tags bug_b04`, runs seeds until one fails, and prints
   `FAIL seed=0x.. checker=LIN bug=B04 seeds=.. min_tokens=.. replays=3/3 replay: seedkv-sim replay artifacts/bugs/B04/<seed>/min.json`.

2. **Replay it exactly.** Same seed, same trace hash, every time:
   ```bash
   ./bin/sim-b04 replay artifacts/bugs/B04/<seed>/min.json --timeline
   ```

3. **Read the minimized schedule.** A few fault tokens remain, typically a partition that isolates the old leader. The timeline shows the old leader answering a read after a new leader committed a newer write.

4. **Open the views.**
   ```bash
   ./bin/sim-b04 view artifacts/bugs/B04/<seed>
   open artifacts/bugs/B04/<seed>/trace.html artifacts/bugs/B04/<seed>/porcupine.html
   ```
   The trace shows lanes per node and client, message arrows, the partition band and the failure point. Porcupine shows the non-linearizable read.

5. **Remove the tag.** The same schedule passes on the unmutated build:
   ```bash
   ./bin/seedkv-sim replay artifacts/bugs/B04/<seed>/min.json
   ```

6. **Close on the fault model and Limitations** in README.md, and the open issues in docs/ISSUES.md.

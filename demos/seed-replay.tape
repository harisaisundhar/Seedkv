Output demos/seed-replay.gif
Set Width 1200
Set Height 700
Set FontSize 16
Hide
Type "make build" Enter
Sleep 5s
Type "clear" Enter
Show
Type "# Plant B04 (ReadIndex without a leadership check) and hunt it" Enter
Type "./bin/seedkv-sim bugs --only B04 --results ''" Enter
Wait+Screen /FAIL seed=/
Sleep 2s
Type "# Replay the minimized schedule on the bug build: same seed, same failure" Enter
Type "./bin/sim-b04 replay artifacts/bugs/B04/0x5/min.json" Enter
Wait+Screen /not linearizable/
Sleep 2s
Type "# Same schedule on the clean build: passes" Enter
Type "./bin/seedkv-sim replay artifacts/bugs/B04/0x5/min.json" Enter
Sleep 4s

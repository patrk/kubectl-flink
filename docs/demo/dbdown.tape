Output docs/demo/out/dbdown.gif
Require kubectl
Set Height 1100
Source docs/demo/look.tape
Source docs/demo/env.tape

# The database goes down; two and a half minutes pass off screen, and the screen says so. The end brings it back.
Hide
Type "kubectl -n shop scale deploy/inventory --replicas=1 >/dev/null; kubectl -n shop set env deploy/inventory LATENCY_MS=20 >/dev/null; clear" Enter
Sleep 30s
Show
Sleep 600ms
Type "# the inventory database the checkout pipeline asks goes down" Sleep 600ms Enter
Type "kubectl -n shop scale deploy/inventory --replicas=0" Sleep 500ms Enter
Sleep 2s
Hide
Sleep 150s
Type "clear" Enter
Show
Type "# a few minutes later: every restart resets the job's state, but not its failures" Sleep 700ms Enter
Type "kubectl flink-triage ls -n shop" Sleep 500ms Enter
Sleep 4s
Type "kubectl flink-triage why shop/checkout | head -14" Sleep 500ms Enter
Sleep 8s
Hide
Type "kubectl -n shop scale deploy/inventory --replicas=1 >/dev/null; clear" Enter
Sleep 2s

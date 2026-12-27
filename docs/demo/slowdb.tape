Output docs/demo/out/slowdb.gif
Require kubectl
Set Height 1500
Source docs/demo/look.tape
Source docs/demo/env.tape

# Starts from a healthy job: the latency is reset and its rates settle off screen. The database then slows down;
# two minutes pass off screen while Flink's one-minute rates catch up, and the screen says so. The end puts the
# latency back.
Hide
Type "kubectl -n shop set env deploy/inventory LATENCY_MS=20 >/dev/null; clear" Enter
Sleep 90s
Show
Sleep 600ms
Type "# a checkout pipeline asks an inventory database for the stock of every order" Sleep 600ms Enter
Type "kubectl flink-triage graph shop/checkout" Sleep 500ms Enter
Sleep 5s
Ctrl+L Sleep 300ms
Type "# the database gets slow: from 20 ms to 500 ms a request" Sleep 600ms Enter
Type "kubectl -n shop set env deploy/inventory LATENCY_MS=500" Sleep 500ms Enter
Sleep 2s
Hide
Sleep 150s
Type "clear" Enter
Show
Type "# two minutes later. The job still runs, so its status looks fine; why also reads its metrics" Sleep 700ms Enter
Type "kubectl flink-triage why shop/checkout | head -16" Sleep 500ms Enter
Sleep 8s
Type "kubectl flink-triage graph shop/checkout | sed -n 20,26p" Sleep 500ms Enter
Sleep 6s
Hide
Type "kubectl -n shop set env deploy/inventory LATENCY_MS=20 >/dev/null; clear" Enter
Sleep 2s

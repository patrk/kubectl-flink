Output docs/demo/out/hotkey.gif
Require kubectl
Set Height 1000
Source docs/demo/look.tape
Source docs/demo/env.tape

Sleep 600ms
Type "# a clickstream job falls behind its input" Sleep 600ms Enter
Type "kubectl flink-triage why shop/clicks | head -16" Sleep 500ms Enter
Sleep 8s
Type "kubectl flink-triage graph shop/clicks | sed -n 4,9p" Sleep 500ms Enter
Sleep 6s

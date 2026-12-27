# A short portrait overview, readable on a phone: about 67 columns in 4:5, so the TUI's narrow layout is what is
# shown. MP4 for players that autoplay video muted; the typed comments carry the story without sound. Needs
# make demo flood: the example jobs among 2,000 more.
Output docs/demo/out/highlights.mp4
Output docs/demo/out/highlights.gif
Require kubectl
Set FontFamily "MesloLGS NF"
Set FontSize 24
Set LineHeight 1.2
Set Width 1080
Set Height 1350
Set Padding 24
Set Margin 32
Set MarginFill "#0d1117"
Set WindowBar Colorful
Set WindowBarSize 44
Set BorderRadius 16
Set Theme "Catppuccin Mocha"
Set TypingSpeed 50ms
Set CursorBlink false
Set Framerate 30
Source docs/demo/env.tape

Sleep 700ms
Type "# 2,011 Flink jobs in 45 namespaces: 11 run here," Sleep 300ms Enter
Type "# 2,000 carry statuses copied from real jobs" Sleep 900ms Enter
Type "kubectl flink-triage top -A" Sleep 500ms Enter
Sleep 4.5s
Type "q" Sleep 400ms
Ctrl+L Sleep 300ms
Type "# a clickstream job falls behind; why?" Sleep 600ms Enter
Type "kubectl flink-triage top -n shop" Sleep 500ms Enter
Sleep 2.5s
Type@120ms "/clicks" Sleep 400ms Enter Sleep 600ms
Enter Sleep 8s
Type "2" Sleep 5s
Escape Sleep 300ms
Type "q" Sleep 400ms
Ctrl+L Sleep 300ms
Type "# health of 2,000 jobs: 0.15 s" Sleep 300ms Enter
Type "# one job by its business ID: 24 ms" Sleep 300ms Enter
Type "# why, with the evidence: one command" Sleep 600ms Enter
Type "# github.com/patrk/kubectl-flink" Sleep 3s

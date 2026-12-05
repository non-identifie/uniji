Set Shell "bash"
Set Width 1200
Set Height 700
Set FontSize 16
Set Padding 24
Set Framerate 20
Set TypingSpeed 45ms

Hide
Type "export PS1='$ ' HOME=$UNIJI_DEMO_HOME XDG_CONFIG_HOME=$UNIJI_DEMO_HOME/.config UNIJI_INSTANCE=demo"
Enter
Type "cd $UNIJI_DEMO_HOME && clear"
Enter
Type "uniji --server demo"
Enter
Wait+Screen@30s /\^N new/
Ctrl+N
Sleep 1s
Enter
Wait+Screen@30s /Write a prompt/
Show

Sleep 1s
Ctrl+O
Sleep 1s

Type "Add a CSV export to the report command"
Sleep 600ms
Enter
Sleep 10s

Tab
Sleep 1s
Enter
Sleep 14s

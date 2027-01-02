# Regenerate from the repository root with VHS (https://github.com/charmbracelet/vhs):
#   vhs docs/demo/quickstart.tape
# It needs the tool installed (pip install rawseal) and writes docs/demo/quickstart.gif.
Output docs/demo/quickstart.gif

Set Shell "bash"
Set FontSize 15
Set Width 1280
Set Height 600
Set Padding 20
Set Framerate 12
Set TypingSpeed 35ms
Set Theme "Builtin Dark"

Hide
Type "export PS1='$ ' && clear"
Enter
Show

Hide
Type "DEMO_DIR=$(mktemp -d) && clear"
Enter
Show
Type 'python examples/record_feed.py --store "$DEMO_DIR"'
Enter
Sleep 1s
Type 'rawseal seal --store "$DEMO_DIR" --level 3 --window-log 20'
Enter
Sleep 1s
Type 'rawseal manifest --store "$DEMO_DIR" --day 2026-01-15 --required-stream control --strict'
Enter
Sleep 1s
Type 'rawseal verify --store "$DEMO_DIR" --strict'
Enter
Sleep 2s
Type "# Change one byte in one sealed file"
Enter
Type 'printf x | dd of="$DEMO_DIR/raw/telemetry/sensor-a/2026-01-15/01.jsonl.zst" bs=1 seek=40 conv=notrunc status=none'
Enter
Sleep 1s
Type 'rawseal verify --store "$DEMO_DIR" --strict; echo "exit status $?"'
Enter
Sleep 7s

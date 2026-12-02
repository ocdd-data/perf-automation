#!/bin/bash
# One-time setup of the report dispatcher on a Mac. Run it from a clone of the repo:
#   bash dispatcher/install_mac.sh
# It copies this folder to ~/report-dispatcher, checks the token is in the Keychain,
# and loads the launchd job that runs a tick every 10 minutes. Safe to run again.
set -euo pipefail

SOURCE="$(cd "$(dirname "$0")" && pwd)"
TARGET="$HOME/report-dispatcher"
LABEL="com.tada.report-dispatcher"
PLIST="$HOME/Library/LaunchAgents/$LABEL.plist"

if ! /usr/bin/python3 -c 'import sys; sys.exit(sys.version_info < (3, 8))' 2>/dev/null; then
  echo "Needs Python 3.8 or later at /usr/bin/python3. Run: xcode-select --install" >&2
  exit 1
fi

if ! security find-generic-password -s tada-report-dispatcher -w >/dev/null 2>&1; then
  echo "No token in the Keychain yet. Add it (it will prompt for the token), then run this again:"
  echo "  security add-generic-password -s tada-report-dispatcher -a \"\$USER\" -w"
  exit 1
fi

mkdir -p "$TARGET" "$HOME/Library/LaunchAgents"
cp "$SOURCE/dispatch.py" "$SOURCE/run_tick.sh" "$TARGET/"
chmod +x "$TARGET/run_tick.sh"
sed "s#REPLACE_WITH_PATH#$TARGET#g" "$SOURCE/$LABEL.plist" > "$PLIST"

launchctl unload "$PLIST" 2>/dev/null || true
launchctl load "$PLIST"

sleep 2
echo "Installed in $TARGET. Log: $TARGET/dispatch.log"
tail -n 3 "$TARGET/dispatch.log" 2>/dev/null || true
echo
/usr/bin/python3 "$TARGET/dispatch.py" list
echo
echo "Keep the Mac from sleeping (System Settings > Energy > Prevent automatic sleeping),"
echo "or reports due while it sleeps start when it wakes, or by GitHub's own timer if that is sooner."

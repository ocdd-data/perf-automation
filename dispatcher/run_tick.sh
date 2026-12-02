#!/bin/bash
# macOS wrapper for launchd: reads the GitHub token from the login Keychain so it
# never sits in a plist or a file, then runs one dispatcher tick.
set -euo pipefail
cd "$(dirname "$0")"
GH_DISPATCH_TOKEN="$(security find-generic-password -s tada-report-dispatcher -w)"
export GH_DISPATCH_TOKEN
exec /usr/bin/python3 dispatch.py tick

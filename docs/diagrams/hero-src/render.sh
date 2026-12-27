#!/usr/bin/env bash
# Re-render the README hero (animated and still) into docs/diagrams/.
set -euo pipefail
cd "$(dirname "$0")"
WORK="${WORK:-$(mktemp -d)}"
HF="npx --yes hyperframes@0.8.125"
$HF lint .
$HF render . --format png-sequence --fps 30 -o "$WORK/frames"
python3 encode.py "$WORK/frames" ..
echo "PNG frames kept in $WORK"

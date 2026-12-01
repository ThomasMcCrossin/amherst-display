#!/usr/bin/env bash
set -euo pipefail
umask 077
here="$(cd "$(dirname "$0")" && pwd)"
state="${BOARD_OVERNIGHT_STATE:-$HOME/.local/state/watch-rams/overnight-storylines}"
mkdir -p "$state"
exec flock -n -E 75 -o "$state/overnight.lock" "${BOARD_NODE:-node}" "$here/overnight/run.mjs" "$@"

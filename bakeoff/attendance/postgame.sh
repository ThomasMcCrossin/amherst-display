#!/usr/bin/env bash
# Called by the overnight home-final event, never by the minute board refresh.
set -euo pipefail
[[ $# == 1 && $1 =~ ^[0-9]+$ ]] || { echo 'usage: postgame.sh GAME_ID' >&2; exit 2; }
umask 077
state=${ATTENDANCE_GRAPH_STATE:-$HOME/.local/state/watch-rams/attendance-graph}
if [[ -z ${HOCKEYTECH_API_KEY:-} ]]; then
  HOCKEYTECH_API_KEY=$( . "$HOME/.local/state/watch-rams/amherst-highlights.env"; printf '%s' "$HOCKEYTECH_API_KEY" )
  export HOCKEYTECH_API_KEY
fi
mkdir -p "$state"
exec timeout --kill-after=5s 7m flock -n -E 75 -o "$state/update.lock" "${BOARD_NODE:-node}" "$(dirname "$0")/update.mjs" "$state" "$1"

#!/usr/bin/env bash
# Deploy amherst-display onto an isolated standalone runtime clone under
# ~/.local/share/amherst-display/runtime and render its systemd user units
# (curlys-brain-kb#903 Packet 12, amherst-display#46).
#
# The runtime clone is NOT a git worktree of ~/amherst-display and does not
# share its node_modules or dirty working tree. --dry-run only prints rendered
# units. --install-units writes regular unit files (never symlinks), saves
# preimage backups, and reloads the user manager; it NEVER starts, stops,
# enables, or restarts live services.
set -euo pipefail

default_runtime="$HOME/.local/share/amherst-display/runtime"
runtime="${AMHERST_DISPLAY_RUNTIME:-$default_runtime}"
origin="${AMHERST_DISPLAY_ORIGIN:-git@github.com:ThomasMcCrossin/amherst-display.git}"
branch="${AMHERST_DISPLAY_EXPECTED_BRANCH:-main}"
control="${AMHERST_DISPLAY_CONTROL_ROOT:-$HOME/amherst-display}"
worktrees="${AMHERST_DISPLAY_WORKTREES_ROOT:-$HOME/worktrees}"
orca_workspaces="${AMHERST_DISPLAY_ORCA_WORKSPACES_ROOT:-$HOME/orca/workspaces}"
preimage_dir="${AMHERST_DISPLAY_PREIMAGE_DIR:-$HOME/.local/state/amherst-display/runtime-preimages}"

release=""
skip_npm=false
unit_dir=""
install_units=false
do_deploy=false
print_units=false
show_status=false

UNITS=(
  game-board-http.service
  game-board-refresh.service
  game-board-refresh.timer
  game-board-overnight.service
  game-board-overnight.timer
  amherst-live-observations.service
)

usage() {
  cat <<'EOF'
Usage: install_runtime.sh [--dry-run] [--status] [--unit-dir DIR]
       [--deploy --release OID] [--skip-npm] [--install-units]

--dry-run        Print all rendered systemd user units without changing files.
--status         Read-only check of the isolated runtime clone and user units.
--deploy         Clone or update the isolated standalone clone at
                 ~/.local/share/amherst-display/runtime to the approved --release
                 OID on origin/main, install Node dependencies via `npm ci`
                 (unless --skip-npm), atomically write .git/amherst-display-release,
                 and run checkout_guard.sh. Holds an exclusive flock across the
                 entire mutation. Refuses dirty, detached, diverged, or linked
                 checkouts.
--skip-npm       Skip `npm ci` during --deploy (for tests or offline verification).
--unit-dir DIR   Write all rendered regular unit files into DIR (never touches
                 systemd).
--install-units  Verify checkout_guard.sh on the runtime clone, save preimage
                 backups of any existing user units, write regular unit files into
                 ~/.config/systemd/user, and run `systemctl --user daemon-reload`.
                 Does NOT enable, start, stop, or restart any unit.
EOF
}

resolve_path() {
  local target="$1"
  local resolved
  resolved="$(readlink -f "$target" 2>/dev/null || true)"
  if [[ -n "$resolved" ]]; then
    printf '%s\n' "$resolved"
  else
    printf '%s\n' "$target"
  fi
}

refuse() {
  printf 'wrong_checkout unit=amherst-display-runtime path=%s expected=%s detail=%s\n' \
    "$(resolve_path "$runtime")" "${release:-unset}" "$1" >&2
  exit 1
}

unit_runtime_spec() {
  if [[ "$(resolve_path "$runtime")" == "$(resolve_path "$default_runtime")" ]]; then
    printf '%s' '%h/.local/share/amherst-display/runtime'
  else
    printf '%s' "$(resolve_path "$runtime")"
  fi
}

game_board_http_service() {
  local rt
  rt="$(unit_runtime_spec)"
  cat <<EOF
[Unit]
Description=Game TV MHL board (hybrid) on the canteen LAN for the Pi 4 (amherst-display#20)
After=network-online.target

[Service]
WorkingDirectory=${rt}
ExecStartPre=${rt}/ops/runtime/checkout_guard.sh game-board-http.service
ExecStart=/usr/bin/python3 ${rt}/bakeoff/serve.py 8810 0.0.0.0 %h/.local/share/watch-rams/game-board
Restart=always
RestartSec=5

[Install]
WantedBy=default.target
EOF
}

game_board_refresh_service() {
  local rt
  rt="$(unit_runtime_spec)"
  cat <<EOF
[Unit]
Description=Refresh Game TV MHL board data (scorebar every run, rest every 20 min)

[Service]
Type=oneshot
WorkingDirectory=${rt}
Environment=PATH=%h/.local/bin:/usr/local/bin:/usr/bin:/bin
ExecStartPre=${rt}/ops/runtime/checkout_guard.sh game-board-refresh.service
ExecStart=${rt}/bakeoff/game-board-refresh.sh
TimeoutStartSec=240
Nice=10
EOF
}

game_board_refresh_timer() {
  cat <<'EOF'
[Unit]
Description=Game TV MHL board data refresh, every minute

[Timer]
OnBootSec=1min
OnUnitInactiveSec=60s
AccuracySec=5s

[Install]
WantedBy=timers.target
EOF
}

game_board_overnight_service() {
  local rt
  rt="$(unit_runtime_spec)"
  cat <<EOF
[Unit]
Description=Review and publish Ramblers Game TV storylines after an official final
After=game-board-http.service game-board-refresh.service canteen-screen-watch-tunnel.service

[Service]
Type=oneshot
WorkingDirectory=${rt}
Environment=PATH=%h/.local/bin:/usr/local/bin:/usr/bin:/bin
Environment=BOARD_BROWSER=/usr/bin/google-chrome
EnvironmentFile=-%h/.config/watch-rams/game-board-overnight.env
ExecStartPre=${rt}/ops/runtime/checkout_guard.sh game-board-overnight.service
ExecStart=${rt}/bakeoff/overnight-storylines.sh
# A home final includes the attendance hook, one high-effort non-OpenAI Pi generation call and
# one high-effort first-party Antigravity review (10 min each), the 1920x1080 render and the kiosk
# proof; leave room for a long review plus a reused-receipt retry.
TimeoutStartSec=60min
Nice=10
SuccessExitStatus=75
Restart=on-abnormal
RestartSec=5s
EOF
}

game_board_overnight_timer() {
  cat <<'EOF'
[Unit]
Description=Check for a new official Ramblers final during the Halifax overnight window

[Timer]
OnCalendar=*-*-* 01..05:30:00 America/Halifax
OnBootSec=2min
Persistent=true
Unit=game-board-overnight.service

[Install]
WantedBy=timers.target
EOF
}

amherst_live_observations_service() {
  local rt
  rt="$(unit_runtime_spec)"
  cat <<EOF
# HockeyTech live-observations poller (moved from clarencehub 2026-09-28; isolated per #903 Packet 12).
# Feeds canteen-ops canteen-hockey-shadow (menu, food-prep timing, intermission planning).
[Unit]
Description=Central-plan game-only Amherst HockeyTech observations
After=network-online.target
Wants=network-online.target
StartLimitIntervalSec=300
StartLimitBurst=5

[Service]
Type=simple
WorkingDirectory=${rt}
EnvironmentFile=%h/.config/amherst-display/hockeytech-live.env
ExecStartPre=${rt}/ops/runtime/checkout_guard.sh amherst-live-observations.service
ExecStart=/usr/bin/python3 ${rt}/scripts/live_game_monitor.py --enabled --max-polls 1000000 --instance-key clarencehub-amherst-mhl --storage-root %h/.local/state/my-web-scrapers/amherst-live-observations
Restart=always
RestartSec=10
TimeoutStopSec=35
UMask=0077
NoNewPrivileges=true
Environment=PYTHONUNBUFFERED=1

[Install]
WantedBy=default.target
EOF
}

render_unit() {
  case "$1" in
    game-board-http.service) game_board_http_service ;;
    game-board-refresh.service) game_board_refresh_service ;;
    game-board-refresh.timer) game_board_refresh_timer ;;
    game-board-overnight.service) game_board_overnight_service ;;
    game-board-overnight.timer) game_board_overnight_timer ;;
    amherst-live-observations.service) amherst_live_observations_service ;;
    *) echo "error: unknown unit $1" >&2; exit 2 ;;
  esac
}

print_all_units() {
  local unit
  for unit in "${UNITS[@]}"; do
    printf '# === %s ===\n' "$unit"
    render_unit "$unit"
    printf '\n'
  done
}

write_units() {
  local dest="$1"
  local backup="${2:-false}"
  local stamp unit target tmp
  mkdir -p "$dest"
  if [[ "$backup" == true ]]; then
    stamp="$(date -u +%Y%m%dT%H%M%SZ)"
    mkdir -p "$preimage_dir"
    # Back up every existing unit before modifying any live file so a partial
    # backup failure never leaves a mixed set of units behind.
    for unit in "${UNITS[@]}"; do
      target="$dest/$unit"
      if [[ -e "$target" ]]; then
        cp -L "$target" "$preimage_dir/${unit}.${stamp}" \
          || { printf 'error: preimage backup failed for %s\n' "$unit" >&2; exit 1; }
      elif [[ -L "$target" ]]; then
        printf '%s\n' "$(readlink "$target")" > "$preimage_dir/${unit}.${stamp}.dangling-symlink" \
          || { printf 'error: preimage backup failed for dangling symlink %s\n' "$unit" >&2; exit 1; }
      fi
    done
  fi
  for unit in "${UNITS[@]}"; do
    target="$dest/$unit"
    if [[ -L "$target" ]]; then
      rm -f "$target"
    fi
    tmp="$(mktemp "$dest/.${unit}.XXXXXX")"
    render_unit "$unit" > "$tmp"
    chmod 0644 "$tmp"
    mv -f "$tmp" "$target"
  done
}

assert_separate_runtime() {
  local root control_path worktrees_path orca_path
  root="$(resolve_path "$runtime")"
  control_path="$(resolve_path "$control")"
  worktrees_path="$(resolve_path "$worktrees")"
  orca_path="$(resolve_path "$orca_workspaces")"
  if [[ "$root" == "$control_path" || "$root" == "$control_path"/* ]]; then
    refuse "control_checkout"
  fi
  if [[ "$root" == "$worktrees_path" || "$root" == "$worktrees_path"/* ]]; then
    refuse "task_worktree"
  fi
  if [[ "$root" == "$orca_path" || "$root" == "$orca_path"/* ]]; then
    refuse "orca_workspace"
  fi
}

hold_deploy_lock() {
  local root lock
  root="$(resolve_path "$runtime")"
  lock="${AMHERST_DISPLAY_DEPLOY_LOCK:-$(dirname "$root")/.amherst-display-deploy.lock}"
  mkdir -p "$(dirname "$lock")"
  exec 8>>"$lock"
  flock -x 8
}

write_release_pin() {
  local oid="${1:-$release}"
  local pin_path="$runtime/.git/amherst-display-release"
  local tmp
  tmp="$(mktemp "$runtime/.git/amherst-display-release.XXXXXX")"
  printf '%s\n' "$oid" > "$tmp"
  mv -f "$tmp" "$pin_path"
}

rollback_head=""
rollback_prev_pin=""
rollback_moved_head=false
rollback_pin_written=false
rollback_npm_attempted=false
rollback_deploy_succeeded=false
rollback_npm_cmd=(npm ci --no-audit --no-fund)

rollback_on_exit() {
  local rc=$?
  if [[ "$rollback_deploy_succeeded" == true ]]; then
    return "$rc"
  fi
  if [[ "$rollback_moved_head" == true || "$rollback_pin_written" == true ]]; then
    local rollback_ok=true current_head="" current_pin=""
    if [[ "$rollback_moved_head" == true ]]; then
      if ! git -C "$runtime" checkout -q -B "$branch" "$rollback_head"; then
        rollback_ok=false
      fi
    fi
    if [[ -n "$rollback_prev_pin" ]]; then
      if ! write_release_pin "$rollback_prev_pin"; then
        rollback_ok=false
      fi
    else
      if ! rm -f "$runtime/.git/amherst-display-release"; then
        rollback_ok=false
      fi
    fi
    current_head="$(git -C "$runtime" rev-parse HEAD 2>/dev/null || true)"
    current_pin="$(tr -d '[:space:]' < "$runtime/.git/amherst-display-release" 2>/dev/null || true)"
    if [[ "$rollback_ok" != true || "$current_head" != "$rollback_head" || "$current_pin" != "$rollback_prev_pin" ]]; then
      printf 'ERROR: deploy rollback left runtime inconsistent (HEAD=%s expected=%s pin=%s expected_pin=%s). Re-run: bash ops/runtime/install_runtime.sh --deploy --release %s\n' \
        "${current_head:-unknown}" "$rollback_head" "${current_pin:-unset}" "${rollback_prev_pin:-unset}" "$rollback_head" >&2
      return "$rc"
    fi
    if [[ "$rollback_moved_head" == true ]]; then
      printf 'rolled back runtime HEAD to %s\n' "$rollback_head" >&2
    fi
  fi
  if [[ "$rollback_npm_attempted" == true && "$skip_npm" != true ]]; then
    if [[ "$rollback_moved_head" == true ]]; then
      if ! (cd "$runtime" && "${rollback_npm_cmd[@]}"); then
        printf 'WARNING: dependency tree could not be restored after rollback; re-run once npm is healthy: bash ops/runtime/install_runtime.sh --deploy --release %s\n' "$rollback_head" >&2
      fi
    else
      printf 'WARNING: dependency tree may be incomplete after failed install; re-run once npm is healthy: bash ops/runtime/install_runtime.sh --deploy --release %s\n' "$rollback_head" >&2
    fi
  fi
  return "$rc"
}

deploy_clone() {
  local fetched git_dir common actual_origin
  rollback_head=""
  rollback_prev_pin=""
  rollback_moved_head=false
  rollback_pin_written=false
  rollback_npm_attempted=false
  rollback_deploy_succeeded=false
  rollback_npm_cmd=(npm ci --no-audit --no-fund)
  if [[ -n "${AMHERST_DISPLAY_NPM_CMD:-}" ]]; then
    # Allow tests to inject a deterministic npm check/failure command.
    read -r -a rollback_npm_cmd <<< "$AMHERST_DISPLAY_NPM_CMD"
  fi
  assert_separate_runtime
  if [[ ! "$release" =~ ^[0-9a-fA-F]{7,64}$ ]]; then
    echo 'error: --release must be the approved commit SHA' >&2
    exit 2
  fi
  hold_deploy_lock

  if [[ ! -d "$runtime/.git" && ! -f "$runtime/.git" ]]; then
    if [[ -e "$runtime" ]]; then
      refuse "runtime_path_occupied"
    fi
    mkdir -p "$(dirname "$runtime")"
    git clone --origin origin --branch "$branch" "$origin" "$runtime"
  fi
  if [[ -f "$runtime/.git" ]]; then
    refuse "linked_worktree"
  fi

  git_dir="$(git -C "$runtime" rev-parse --absolute-git-dir)"
  common="$(git -C "$runtime" rev-parse --git-common-dir)"
  if [[ "$common" != /* ]]; then
    common="$(cd "$runtime/$common" && pwd -P)"
  fi
  if [[ "$git_dir" != "$common" || "$(resolve_path "$common")" != "$(resolve_path "$runtime")/.git" ]]; then
    refuse "shared_git_dir"
  fi

  actual_origin="$(git -C "$runtime" remote get-url origin 2>/dev/null || true)"
  if [[ "$actual_origin" != "$origin" && "$(resolve_path "$actual_origin")" != "$(resolve_path "$origin")" ]]; then
    refuse "wrong_origin"
  fi
  if [[ "$(git -C "$runtime" rev-parse --abbrev-ref HEAD)" != "$branch" ]]; then
    refuse "wrong_branch"
  fi
  if [[ -n "$(git -C "$runtime" status --porcelain --untracked-files=normal)" ]]; then
    refuse "dirty_tree"
  fi

  if [[ -f "$runtime/.git/amherst-display-release" ]]; then
    rollback_prev_pin="$(tr -d '[:space:]' < "$runtime/.git/amherst-display-release")"
  fi

  git -C "$runtime" fetch origin "$branch"
  fetched="$(git -C "$runtime" rev-parse FETCH_HEAD)"
  # Canonicalize before checkout so short/uppercase SHAs are resolved up front.
  if ! release="$(git -C "$runtime" rev-parse --verify "${release}^{commit}" 2>/dev/null)"; then
    refuse "unapproved_oid"
  fi
  if ! git -C "$runtime" merge-base --is-ancestor "$release" "$fetched"; then
    refuse "unapproved_oid"
  fi

  rollback_head="$(git -C "$runtime" rev-parse HEAD)"
  trap 'rollback_on_exit' EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM

  if [[ "$rollback_head" == "$release" ]]; then
    :
  elif git -C "$runtime" merge-base --is-ancestor "$rollback_head" "$release"; then
    git -C "$runtime" merge --ff-only "$release"
    rollback_moved_head=true
  elif git -C "$runtime" merge-base --is-ancestor "$rollback_head" "$fetched"; then
    # Clean history behind/at fetched tip: allow selecting an older approved OID
    # for rollback without discarding diverged local commits.
    git -C "$runtime" checkout -B "$branch" "$release"
    rollback_moved_head=true
  else
    refuse "diverged"
  fi

  if [[ "$(git -C "$runtime" rev-parse HEAD)" != "$release" ]]; then
    refuse "unapproved_oid"
  fi
  if [[ -n "$(git -C "$runtime" status --porcelain --untracked-files=normal)" ]]; then
    refuse "dirty_tree"
  fi

  if [[ "$skip_npm" != true ]]; then
    rollback_npm_attempted=true
    if ! (cd "$runtime" && "${rollback_npm_cmd[@]}"); then
      echo "error: dependency install failed for release ${release}" >&2
      exit 1
    fi
  fi

  write_release_pin "$release"
  rollback_pin_written=true

  # Verify under the same exclusive lock so a concurrent deploy cannot race
  # between pin write, guard verification, and receipt output.
  AMHERST_DISPLAY_RUNTIME="$runtime" \
    AMHERST_DISPLAY_EXPECTED_BRANCH="$branch" \
    AMHERST_DISPLAY_CONTROL_ROOT="$control" \
    AMHERST_DISPLAY_WORKTREES_ROOT="$worktrees" \
    AMHERST_DISPLAY_ORCA_WORKSPACES_ROOT="$orca_workspaces" \
    "$runtime/ops/runtime/checkout_guard.sh" --lock-held deploy-verify
  rollback_deploy_succeeded=true
  trap - EXIT INT TERM
  printf 'deployed runtime=%s release=%s\n' "$(resolve_path "$runtime")" "$release"

  flock -u 8
  exec 8>&-
}

print_status() {
  local systemd_dir="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
  local unit target pin head
  printf 'runtime_path: %s\n' "$runtime"
  if [[ -d "$runtime/.git" ]]; then
    head="$(git -C "$runtime" rev-parse HEAD 2>/dev/null || printf 'unknown')"
    pin="$(cat "$runtime/.git/amherst-display-release" 2>/dev/null || printf 'unset')"
    printf 'runtime_head: %s\n' "$head"
    printf 'runtime_pin:  %s\n' "$pin"
    if AMHERST_DISPLAY_RUNTIME="$runtime" \
      AMHERST_DISPLAY_EXPECTED_BRANCH="$branch" \
      AMHERST_DISPLAY_CONTROL_ROOT="$control" \
      AMHERST_DISPLAY_WORKTREES_ROOT="$worktrees" \
      AMHERST_DISPLAY_ORCA_WORKSPACES_ROOT="$orca_workspaces" \
      "$runtime/ops/runtime/checkout_guard.sh" status-check 2>/dev/null; then
      printf 'checkout_guard: PASS\n'
    else
      printf 'checkout_guard: FAIL\n'
    fi
  else
    printf 'runtime_clone: absent\n'
  fi
  for unit in "${UNITS[@]}"; do
    target="$systemd_dir/$unit"
    if [[ ! -e "$target" && ! -L "$target" ]]; then
      printf 'unit %s: absent\n' "$unit"
    elif [[ -L "$target" ]]; then
      printf 'unit %s: symlink -> %s\n' "$unit" "$(readlink "$target")"
    elif grep -qE '(%h|/home/[^/]+)/amherst-display' "$target"; then
      printf 'unit %s: references control checkout ~/amherst-display\n' "$unit"
    else
      printf 'unit %s: isolated regular file\n' "$unit"
    fi
  done
}

while (($# > 0)); do
  case "$1" in
    --dry-run) print_units=true; shift ;;
    --status) show_status=true; shift ;;
    --deploy) do_deploy=true; shift ;;
    --release) release="${2:-}"; shift 2 ;;
    --skip-npm) skip_npm=true; shift ;;
    --unit-dir) unit_dir="${2:-}"; shift 2 ;;
    --install-units) install_units=true; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "error: unknown option $1" >&2; usage >&2; exit 2 ;;
  esac
done

if [[ "$do_deploy" == true && -z "$release" ]]; then
  echo 'error: --deploy requires --release OID' >&2
  exit 2
fi
if [[ "$do_deploy" != true && "$install_units" != true && -z "$unit_dir" && "$show_status" != true ]]; then
  print_units=true
fi

if [[ "$do_deploy" == true ]]; then
  deploy_clone
fi
if [[ "$print_units" == true ]]; then
  print_all_units
fi
if [[ -n "$unit_dir" ]]; then
  write_units "$unit_dir" false
fi
if [[ "$install_units" == true ]]; then
  if [[ ! -x "$runtime/ops/runtime/checkout_guard.sh" ]]; then
    refuse "missing_runtime_guard"
  fi
  AMHERST_DISPLAY_RUNTIME="$runtime" \
    AMHERST_DISPLAY_EXPECTED_BRANCH="$branch" \
    AMHERST_DISPLAY_CONTROL_ROOT="$control" \
    AMHERST_DISPLAY_WORKTREES_ROOT="$worktrees" \
    AMHERST_DISPLAY_ORCA_WORKSPACES_ROOT="$orca_workspaces" \
    "$runtime/ops/runtime/checkout_guard.sh" install-units
  write_units "${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user" true
  systemctl --user daemon-reload
fi
if [[ "$show_status" == true ]]; then
  print_status
fi

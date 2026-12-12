#!/usr/bin/env bash
# Verify that an amherst-display systemd unit is running from the isolated,
# clean, release-pinned runtime clone (~/.local/share/amherst-display/runtime),
# never from ~/amherst-display or a task worktree (curlys-brain-kb#903 Packet 12).
set -euo pipefail

lock_held=false
if [[ "${1:-}" == "--lock-held" ]]; then
  lock_held=true
  shift
fi
unit="${1:-amherst-display}"
script_runtime="$(cd "$(dirname "$0")/../.." && pwd -P)"
runtime="${AMHERST_DISPLAY_RUNTIME:-$script_runtime}"
branch="${AMHERST_DISPLAY_EXPECTED_BRANCH:-main}"
control="${AMHERST_DISPLAY_CONTROL_ROOT:-$HOME/amherst-display}"
worktrees="${AMHERST_DISPLAY_WORKTREES_ROOT:-$HOME/worktrees}"
orca_workspaces="${AMHERST_DISPLAY_ORCA_WORKSPACES_ROOT:-$HOME/orca/workspaces}"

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

root="$(resolve_path "$runtime")"
expected="unset"

refuse() {
  printf 'wrong_checkout unit=%s path=%s expected=%s detail=%s\n' \
    "$unit" "$root" "$expected" "$1" >&2
  exit 1
}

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

if [[ -f "$root/.git" ]]; then
  refuse "linked_worktree"
fi
if [[ ! -d "$root/.git" ]]; then
  refuse "missing_git_dir"
fi

lock="${AMHERST_DISPLAY_DEPLOY_LOCK:-$(dirname "$root")/.amherst-display-deploy.lock}"
if [[ "$lock_held" != true && -d "$(dirname "$lock")" && -w "$(dirname "$lock")" ]]; then
  exec 8>>"$lock"
  flock -s 8
fi

git_dir="$(git -C "$root" rev-parse --absolute-git-dir 2>/dev/null || true)"
common="$(git -C "$root" rev-parse --git-common-dir 2>/dev/null || true)"
if [[ -n "$common" && "$common" != /* ]]; then
  common="$(cd "$root/$common" && pwd -P)"
fi
if [[ -z "$git_dir" || "$git_dir" != "$common" || "$(resolve_path "$common")" != "$root/.git" ]]; then
  refuse "shared_git_dir"
fi

actual_branch="$(git -C "$root" rev-parse --abbrev-ref HEAD 2>/dev/null || true)"
if [[ "$actual_branch" != "$branch" ]]; then
  refuse "wrong_branch"
fi

if [[ -n "$(git -C "$root" status --porcelain --untracked-files=normal 2>/dev/null || printf 'status_error')" ]]; then
  refuse "dirty_tree"
fi

pin_file="$root/.git/amherst-display-release"
if [[ ! -f "$pin_file" ]]; then
  refuse "missing_release_pin"
fi
expected="$(tr -d '[:space:]' < "$pin_file")"
if [[ ! "$expected" =~ ^[0-9a-fA-F]{40}$ ]]; then
  refuse "invalid_release_pin"
fi

head="$(git -C "$root" rev-parse HEAD 2>/dev/null || true)"
if [[ "$head" != "$expected" ]]; then
  refuse "pin_mismatch"
fi

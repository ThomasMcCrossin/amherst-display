# Runtime isolation for `amherst-display` (`curlys-brain-kb#903` Packet 12)

On `cubuntucanteen`, the four user systemd units backed by `amherst-display` move off the interactive control checkout (`~/amherst-display`) onto a clean, release-pinned standalone clone at:

```text
~/.local/share/amherst-display/runtime
```

This keeps live Game TV and HockeyTech observation services independent of agent/operator checkouts, worktrees, or ad-hoc local edits.

## What moves and what stays put

| Surface | Path | Notes |
|---|---|---|
| Standalone runtime clone | `~/.local/share/amherst-display/runtime` | Real `.git` clone of `origin/main`, pinned at `.git/amherst-display-release`, with its own `node_modules/`. Never a linked worktree of `~/amherst-display`. |
| Deployed Game TV board files | `~/.local/share/watch-rams/game-board` | Unchanged; served by `game-board-http.service` and refreshed by `game-board-refresh.service`. |
| Live observations archive | `~/.local/state/my-web-scrapers/amherst-live-observations` | Unchanged; `journal.sqlite3`, writer lease, and poll envelopes stay in place. |
| Overnight storylines state | `~/.local/state/watch-rams/overnight-storylines` | Unchanged. |
| Environment / credentials | `~/.config/amherst-display/hockeytech-live.env`, `~/.config/watch-rams/game-board-overnight.env`, `~/.local/state/watch-rams/amherst-highlights.env` | Unchanged; already outside `~/amherst-display`. |
| Unit preimages (rollback) | `~/.local/state/amherst-display/runtime-preimages/` | Timestamped copies written before `--install-units` overwrites `~/.config/systemd/user/`. |

### Isolated user systemd units

Rendered as regular files (zero symlinks) by `ops/runtime/install_runtime.sh`:

- `game-board-http.service`
- `game-board-refresh.service` + `game-board-refresh.timer`
- `game-board-overnight.service` + `game-board-overnight.timer`
- `amherst-live-observations.service`

Every service unit runs `ExecStartPre=%h/.local/share/amherst-display/runtime/ops/runtime/checkout_guard.sh <unit>` before starting. The guard refuses to run if the checkout is `~/amherst-display`, inside `~/worktrees` or `~/orca/workspaces`, a linked worktree, off `main`, dirty, or mismatched against `.git/amherst-display-release`. Gitignored runtime caches (`bakeoff/data/board.json`, `bakeoff/data/insights.json`, `bakeoff/data/raw/`, `node_modules/`) do not mark the tree dirty.

## Tooling

```bash
# Inspect rendered units (read-only)
bash ops/runtime/install_runtime.sh --dry-run

# Inspect current host isolation state (read-only)
bash ops/runtime/install_runtime.sh --status

# Deploy an approved origin/main commit into ~/.local/share/amherst-display/runtime
bash ops/runtime/install_runtime.sh --deploy --release <40-char-sha>

# Install regular unit files into ~/.config/systemd/user and daemon-reload (does NOT restart units)
bash ops/runtime/install_runtime.sh --install-units
```

## Post-game / post-`watch-rams#170` cutover procedure

Perform cutover **only** outside live game windows (never after 18:00 AST on a game night) and after any active `watch-rams#170` `ms-s1` remote renders finish syncing from `~/amherst-display`:

1. **Confirm no active remote renders or live game:**
   - Check `watch-rams#170` has no active `ms-s1` containers syncing `~/amherst-display`.
   - Confirm no Rams game is in progress or imminent.
2. **Deploy the isolated runtime clone at the approved `origin/main` SHA:**
   ```bash
   git -C ~/amherst-display fetch origin
   SHA="$(git -C ~/amherst-display rev-parse origin/main)"
   bash ops/runtime/install_runtime.sh --deploy --release "$SHA"
   ```
   Verify `node --test ~/.local/share/amherst-display/runtime/tests/browser-stable-chrome.test.mjs` passes from the isolated clone.
3. **Install the isolated user systemd units (writes preimages + `daemon-reload`):**
   ```bash
   bash ops/runtime/install_runtime.sh --install-units
   ```
4. **Cut over live services cleanly:**
   ```bash
   systemctl --user restart game-board-http.service amherst-live-observations.service
   systemctl --user start game-board-refresh.service
   ```
   (`game-board-refresh.timer` and `game-board-overnight.timer` stay enabled and pick up the reloaded units on their next tick.)
5. **Verify readback:**
   ```bash
   bash ~/.local/share/amherst-display/runtime/ops/runtime/install_runtime.sh --status
   systemctl --user is-active game-board-http.service amherst-live-observations.service game-board-refresh.timer game-board-overnight.timer
   curl -fsS http://127.0.0.1:8810/data/board.json | head -c 200
   ```
   Confirm zero references to `~/amherst-display` remain in `~/.config/systemd/user/{game-board-*,amherst-live-observations}.*`.
6. **Reconcile the control checkout `~/amherst-display`:**
   Because the live `overlays/render.mjs` edit (sha256 `35cd4312…`, preserved on `cleanup/renderer-checkpoint-20261108`) is now reconciled in `origin/main` (issue #46), once all four services are verified running from `~/.local/share/amherst-display/runtime`:
   ```bash
   # Verify live overlays/render.mjs still matches the reconciled checkpoint before clearing dirty state:
   sha256sum ~/amherst-display/overlays/render.mjs
   # Expected: 35cd4312e5e4a7444b09a1b54607f9c5124cceedd07703ea7c61a07ce0086613
   git -C ~/amherst-display checkout -- overlays/render.mjs
   git -C ~/amherst-display pull --ff-only origin main
   ```
7. **Audit (do not delete) shared `~/.cache/ms-playwright`:**
   `~/.cache/ms-playwright` is a host-wide shared cache referenced by other repos as well (issue #46 noted `1194`, `1243`, and `1248` builds). Verify only during cutover; leave any cache pruning to a separate, explicitly audited cross-repo cleanup.

## Rollback

- **Code rollback within isolated runtime** (also use this to restore `node_modules` if a failed `npm ci` rolled back `HEAD` while npm/network was down):
  ```bash
  bash ~/.local/share/amherst-display/runtime/ops/runtime/install_runtime.sh --deploy --release <previous-approved-sha>
  systemctl --user restart game-board-http.service amherst-live-observations.service
  ```
- **Unit rollback to pre-cutover `~/amherst-display` units:**
  Copy the timestamped backups from `~/.local/state/amherst-display/runtime-preimages/*.<timestamp>` back to `~/.config/systemd/user/`, run `systemctl --user daemon-reload`, and restart `game-board-http.service` and `amherst-live-observations.service`.

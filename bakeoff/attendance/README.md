# The home crowd — Game TV still

A 1920×1080 PNG, not a web app on the Pi. The overnight runner calls `bash bakeoff/attendance/postgame.sh GAME_ID` on a new official home final, and again while a recent home final’s accepted bar is still unknown but the fresh HockeyTech snapshot reports the crowd, **only if `BOARD_ATTENDANCE_HOOK=1`**. No timer or feed polling is added. Road games and unfinished games produce no frame. Requires the repo's Node 22 + Playwright, the configured Chrome (`BOARD_BROWSER` or the Playwright Chromium install), host first-party Antigravity CLI (`agy`) signed in with `gemini-helium-high`, and the existing HockeyTech environment binding. `BOARD_NODE` is supported for the service PATH.

On each event the builder joins the configured season schedule to the final home game sheets by game/team/season/date. Playoff IDs belong in `config/hockeytech.json` when the league assigns them. `data.json` retains the game ID, opponent, local date, schedule and sheet counts. The sheet’s final team `stats.goals` must agree with the schedule’s `home_goal_count` / `visiting_goal_count`; missing, tied or conflicting scores block publication. These totals include OT and shootout decisions (unlike summing scoring plays). Each row retains both totals and Amherst’s W/L, even when its crowd is unknown. Every bar gets a green W or red L; a missing bar gets neither. Every game keeps a date and opponent label through a full season (alternating two compact label rows once the season exceeds 13 games). Either official count can fill an absent one; two different positive counts block publication. Zero/blank means unknown, never an empty rink. Reported crowds determine the mean and high; ties credit the first date. The latest is always the latest home final, even if unreported. The gold line requires three consecutive known counts. The footer compares disjoint three-game averages only if both windows are complete.

## Preview before first activation

```bash
export ATTENDANCE_GRAPH_STATE="$HOME/.local/state/watch-rams/attendance-graph/proof"
bash bakeoff/attendance/postgame.sh 5122  # use a completed Amherst home game ID
node bakeoff/attendance/preview.mjs "$ATTENDANCE_GRAPH_STATE/current" "$ATTENDANCE_GRAPH_STATE/pages"
share-page --repo amherst-display "$ATTENDANCE_GRAPH_STATE/pages/attendance.html"
```

The first frame is the exact reviewed PNG; 18- and 28-game fixtures are explicitly synthetic. The proof state is not a rotation source. Run focused checks with `flock -n -E 75 -o ~/.local/state/curlys-agent-stack/focused-test.lock node --test tests/attendance.test.mjs`.

## Late official crowds

HockeyTech sometimes posts a home crowd hours after the final. The overnight runner therefore does not treat the first accepted frame as final: on every settled tick it compares each recent home final, newest first, against the accepted `current/data.json`. A game whose accepted bar is still `null` (or absent) while the fresh official snapshot now reports a positive count re-runs `postgame.sh`, and that single run rebuilds the whole graph. A game whose accepted bar already carries the official count is skipped without starting the hook. Every recent home row gets its turn: an ineligible or failed newest row never blocks an older row's late crowd. A row that reports `ineligible` or fails the vision gate (`'FAIL' !== 'PASS'`) records the official count it refused, and that identical count is not bought again; a corrected or newly posted count (or an explicit replay) is. Transient failures such as timeouts still retry. A tick where nothing changed starts no hook and buys no review. A missing `home-finals/<game-id>.json` for an already-accepted home final is backfilled with `backfilled: true` so the record and the graph stay in step. A truncated `home-finals/<id>-attendance.json` receipt cannot wedge a row: it is ignored on an unchanged tick and repaired when the crowd appears.

## Approval, publication and recovery

**Do not enable from the preview or the PR.** After Tom approves the design, run the hook once for the newest home final with `ATTENDANCE_GRAPH_STATE` unset. Set `BOARD_ATTENDANCE_HOOK=1` in the overnight unit's environment file and register this single line in the existing watch-rams `rotation/slides.txt` (under `~/.local/state/watch-rams`):

```
~/.local/state/watch-rams/attendance-graph/current/frame.png always Ramblers home attendance
```

Rotation sync admits it as a normal 20-second approved still and copies by PNG hash. Confirm the expected slide hash in the Pi's rotation config, and inspect it on the actual Game TV from 10–20 ft. No screen mode change is needed.

`runs/<event>-*/` holds the JSON, PNG, Antigravity stream trace and receipt. Chrome checks the rendered text bounds; a headless first-party Antigravity CLI call (`agy --model gemini-helium-high --effort high --mode plan`, never `--agent`) reads the **original PNG** via `@frame.png` plus metrics. The gate requires the frame digest to match the reviewed file, a receipt naming the init model `gemini-helium-high` (launched with `--effort high`) with `SUCCESS`, a recorded `read_file` of the exact frame path, an unchanged working directory with no mutating tools, a structured verdict and visual observations. A PASS must also transcribe every colored outcome glyph and blank slot from the image in order, matching the official home scores. A single `current` symlink promotes PNG + data together after PASS. Identical accepted bytes and review policy skip repeat inference; a correction to the same game can be rerun explicitly. On a visual FAIL, inspect `receipt.json` for the exact defects; acquisition, render or telemetry errors also leave `current` unchanged. The overnight runner records hook process/timeout failures in `home-finals/<id>-attendance.json`. Re-run the hook after fixing the defect; a busy hook exits 75.

Rollback: disable the hook and remove **only** the attendance slide line to withdraw it on the next rotation sync. To restore an older reviewed version, with the updater stopped, atomically replace `current` with a relative symlink to its prior PASS directory (`ln -s runs/<prior> .restore && mv -Tf .restore current` in the state root). Keep the old receipts. Never put a stress fixture in rotation.

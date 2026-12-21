# Winning percentage — Game TV still

A 1920×1080 PNG, not a web app on the Pi. It shows Amherst’s cumulative winning percentage (`Win % = W ÷ GP`) through every completed official Ramblers game of the configured season, home and away. The overnight runner calls `bash bakeoff/win_pct/postgame.sh GAME_ID` for every official Ramblers final — home or away — when `BOARD_WIN_PCT_HOOK=1`. No timer or feed polling is added; unfinished or non-Amherst games produce no frame. Requires the repo’s Node 22 + Playwright, the configured Chrome (`BOARD_BROWSER` or the Playwright Chromium install), host Pi CLI with an authenticated active `opencode-go/gemini-4-argon` vision route, and the existing HockeyTech environment binding. `BOARD_NODE` is supported for the service PATH.

## Data and math contract

On each event the builder joins the configured season schedule to every completed Amherst game sheet (home and away) by game/team/season/date. Playoff IDs belong in `config/hockeytech.json` when the league assigns them. The sheet’s final team `stats.goals` must agree with the schedule’s `home_goal_count` / `visiting_goal_count`; missing, tied or conflicting scores block publication. These totals include OT and shootout decisions (unlike summing scoring plays). Overtime and shootout markers from the schedule are cross-checked against the game sheet status/periods; any conflict fails closed.

`data.json` retains the game ID, season ID, opponent, city, local date, final score, result (`W`/`L`/`OTL`/`SOL`), decision (`REG`/`OT`/`SO`) and cumulative stats for each game. The graphic itself must show **zero internal HockeyTech game IDs** anywhere on screen (watch-rams#283); it displays only the season, dates, opponents, records, splits and aggregate/derived facts.

- Win % = `W ÷ GP` (regulation/OT/SO wins count as wins; an OTL or SOL is a loss in Win %).
- PTS% is shown only for standings context: `pts = 2×W + OTL + SOL`, `PTS% = pts ÷ (2×GP)`.
- Record is always formatted `W-L-OTL-SOL`.
- Amplifiers on the frame: current Win %, record and PTS, GP, last 5 record/results and trailing streak, Home vs Road splits, the `.500` reference line, cumulative curve, latest-game callout, and deterministic x-axis milestone ticks (`G1`, …) that never overlap, clip or truncate from 1 to 52+ games.

Each run keeps its JSON, PNG, wire metadata and `receipt.json` under `runs/<event>-*/`. A no-tools Pi call gets the **original PNG bytes** plus a clean summary payload with internal `id`/`seasonId` fields stripped. The gate requires the frame digest on the request, `opencode-go/gemini-4-argon` at `high` reasoning (zero xai/grok-4.7 routes), only the standard/default tier (`null` or `default`) reported on request **and** provider completion, a structured verdict and visual observations, and on PASS the exact hero Win %, record and GP transcribed from the frame plus confirmation that no internal game IDs appear. A single `current` symlink promotes PNG + data together after PASS. Identical accepted bytes and review policy skip repeat inference; a correction to the same game can be rerun explicitly. On a visual FAIL, inspect `receipt.json` for the exact defects; acquisition, render or telemetry errors also leave `current` unchanged. Re-run the hook after fixing the defect; a busy hook exits 75.

## Preview before activation

```bash
export WIN_PCT_GRAPH_STATE="$HOME/.local/state/watch-rams/win-pct-graph/proof"
bash bakeoff/win_pct/postgame.sh 5122  # use a completed Amherst game ID (home or away)
node bakeoff/win_pct/preview.mjs "$WIN_PCT_GRAPH_STATE/current" "$WIN_PCT_GRAPH_STATE/pages"
share-page --status needs_tom --issue ThomasMcCrossin/amherst-display#88 "$WIN_PCT_GRAPH_STATE/pages/win-pct.html"
```

The first frame is the exact reviewed official PNG; 1-, 15-, 30- and 52-game fixtures are explicitly synthetic scaling proofs. The proof state is not a rotation source. `preview.mjs` verifies that `receipt.json` is `PASS` and matches the SHA-256 of `data.json` and `frame.png` before rendering. Never put a stress fixture in rotation.

## Approval, publication and recovery

**Do not enable from the preview or the PR.** After Tom approves the design, run the hook once for the newest Ramblers final with `WIN_PCT_GRAPH_STATE` unset. Set `BOARD_WIN_PCT_HOOK=1` in the overnight unit’s environment file and register this single line in the existing watch-rams `rotation/slides.txt` (under `~/.local/state/watch-rams`), honoring watch-rams#110:

```
~/.local/state/watch-rams/win-pct-graph/current/frame.png always max-age=14d Ramblers winning percentage
```

Rotation sync admits it as a normal approved still and copies by PNG hash. Confirm the expected slide hash in the Pi’s rotation config, and inspect it on the actual Game TV from 10–20 ft. No screen mode change is needed.

Rollback: disable `BOARD_WIN_PCT_HOOK` and remove **only** the winning-percentage slide line to withdraw it on the next rotation sync. To restore an older reviewed version, with the updater stopped, atomically replace `current` with a relative symlink to its prior PASS directory (`ln -s runs/<prior> .restore && mv -Tf .restore current` in the state root). Keep the old receipts.

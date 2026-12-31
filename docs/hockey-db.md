# Hockey database runbook (amherst-display#97)

## What it is, and who may write and read

One SQLite file of Cumberland-area hockey: games, teams, players, events, rink-board clock readings and video
pointers. It is rebuilt from saved copies of other projects' files. It is not edited by hand.

- **Writes:** only `python3 -m hockey_db`, one writer at a time. A second writer is refused, not queued.
- **Reads:** local readers on `cubuntucanteen`, through the contracts below. Open the file read-only
  (`hockey_db.build.read_only`) and take names only from the `shown_*` views.
- Other projects' files are only ever read, and only by `collect`.

The table layout is `hockey_db/schema.sql`.

## Folders and environment variables

The private folder is `~/.local/state/amherst-display/hockey-db`:

| Path | What it holds |
|---|---|
| `sources/` | the saved source files, including decisions. **The only thing that needs backing up** |
| `hockey.sqlite` | the database, rebuilt from `sources/` |
| `exports/` | files written for readers |
| `last-run.json` | what the last nightly run did |

Nothing is deleted from `sources/`, so a file its owner later removes stays in the database.

| Variable | Moves | Default |
|---|---|---|
| `HOCKEY_DB_ROOT` | the private folder | `~/.local/state/amherst-display/hockey-db` |
| `HOCKEY_DB_KB` | the minor hockey knowledge base file | `~/.local/share/amherst-display/minor-hockey-kb/kb.sqlite` |
| `HOCKEY_DB_GRAYJAY_DIR` | GrayJay `schedule/` and `results/` | `~/.local/share/curlys-runtimes/my-web-scrapers/output/grayjay` |
| `HOCKEY_DB_GRAYJAY_SNAPSHOT` | newest GrayJay snapshot | `~/.local/share/watch-rams/localgame/grayjay-snapshot.json` |
| `HOCKEY_DB_BLUENOSE_DIR` | Bluenose state files | `~/.local/state/watch-rams` |
| `HOCKEY_DB_MHL_DIR` | MHL cache snapshots | `~/.local/state/watch-rams/mhl-cache/snapshots` |
| `HOCKEY_DB_MHL_STANDINGS` | MHL league table: the Game TV board's `board.json` | `~/.local/share/watch-rams/game-board/data/board.json` |
| `HOCKEY_DB_READINGS` | rink-board readings | `~/.local/state/canteen-scoresight/verify.jsonl` |
| `HOCKEY_DB_RAMS_DIR` | recordings and clips | `/mnt/rams-archive/watch-rams` |
| `HOCKEY_DB_BACKUP_ENV` | backup settings file | `~/.config/tmc/hockey-db-backup.env` |

Set `HOCKEY_DB_ROOT` to try things without touching the live files.

## Commands

Run from the repository (or runtime clone) folder. `python3 -m hockey_db --help` lists all of them.

| Command | Does |
|---|---|
| `run [--no-backup]` | the nightly job: collect, rebuild, export, back up |
| `collect [SOURCE ...]` | copy other projects' files into `sources/` |
| `rebuild [--allow-fewer]` | rebuild the database and swap it in |
| `verify` | rebuild twice elsewhere and compare with the live file |
| `export` | write the reader files |
| `seed-har FILE` | save GrayJay replies from a browser capture, once |
| `matchup GAME_ID`, `next-games` | ask the database about games |
| `missing-logos [--venue NAME] [--days N] [--assets-root DIR] [--now TS]` | clubs with upcoming minor games missing a logo (also recorded as `logos.missing` in `last-run.json` without failing the run) |
| `minor-facts [--game ID]` | team-level positive pregame facts for minor hockey (#34; zero player names) |
| `mhl-board [--team NAME]` | MHL board snapshot (standings, next matchup, recent games, leaders) (#20) |
| `decide ...` | record a decision (below) |
| `backup init \| push \| drill \| restore DIR` | the encrypted copy (below) |

Each prints one line of JSON and exits non-zero unless the status is `ok`. Errors give a kind and a line number,
never the text, because it can quote a name.

In the nightly job, a source that fails keeps its saved files and the others still run. The backup runs even
when the rebuild fails.

## How a rebuild swaps

A rebuild writes a new file beside the live one, checks it (integrity, foreign keys, at least one game, and not
far fewer games than the live file), then replaces the live file in one step. If anything fails, the live file
stays as it was. The file is never written in place, so readers need no locks: open it again to see a new build.

Use `rebuild --allow-fewer` only after finding out why there are fewer games. The same `sources/` always builds
the same bytes.

## Decisions

Two players are never joined by name, and two listings are never treated as one game by guess. A person records it:

```
python3 -m hockey_db decide same-game --source SOURCE --id ID --game SOURCE:ID --by WHO
python3 -m hockey_db decide same-person --keep SOURCE:ID --same-as SOURCE:ID --by WHO
python3 -m hockey_db decide stream --status found|none_found|refused|unknown (--club SLUG | --venue NAME | --game SOURCE:ID) [--url URL] [--platform youtube|facebook|livebarn|hudl|club_site|other] [--kind live|recorded|channel] [--access public|login|paywall] [--confidence confirmed|likely|possible] [--note TEXT] --by WHO
```

A `found` stream also needs `--url`. The next rebuild applies the decision. Decisions are lines in
`sources/decisions/`, oldest first, so they are backed up with everything else. Never put a person's name in
`--note`.

## Backup

`backup push` copies `sources/` with `restic` over SSH to `clarencehub`, encrypted before it leaves this computer.
`clarencehub` only stores files and needs no `restic`. Old snapshots are thinned by the retention set in
`hockey_db/backup.py`.

Settings are in `~/.config/tmc/hockey-db-backup.env`:

```
RESTIC_REPOSITORY=sftp:clarencehub:/absolute/path/on/clarencehub
RESTIC_PASSWORD_FILE=/home/canteenhub/.config/tmc/hockey-db-backup.key
```

The password file must have mode 0600 and must not be inside `sources/`. `ssh clarencehub` must work without a
password prompt.

### The key

Make it once:

```
umask 077
python3 -c 'import secrets; print(secrets.token_urlsafe(32))' > ~/.config/tmc/hockey-db-backup.key
```

**Keep a second copy somewhere other than `cubuntucanteen`**, such as a password manager. Without the key the
copy cannot be read, and losing this computer would lose both. Never put it in git, an issue or a chat.

### Proving it restores

`backup drill` restores the latest snapshot into a temporary folder beside the live one, compares every file,
rebuilds the database twice from the copy and once from the live files, reads back all stored data, and removes
the folder. It reports counts only. Files added or changed since the snapshot count as different, so run it
right after `backup push`, while nothing is collecting.

### Restoring after a lost computer

1. On the new computer, install `restic`, and set up SSH so `ssh clarencehub` works.
2. Get the repository code (first install, below, or any checkout).
3. Put the saved key back in its file (mode 0600) and write the settings file above.
4. `python3 -m hockey_db backup restore ~/hockey-db-restore` (a new or empty folder outside the private folder).
5. Move the restored files into place:
   `install -d -m 700 ~/.local/state/amherst-display/hockey-db && mv ~/hockey-db-restore ~/.local/state/amherst-display/hockey-db/sources`
6. `python3 -m hockey_db rebuild`, then `python3 -m hockey_db export`.

If `sources/` already exists, compare before replacing anything.

## First install

Do these in order, on `cubuntucanteen`. `SHA` is the approved commit on `main`.

1. Update the runtime clone:
   `ops/runtime/install_runtime.sh --deploy --release SHA --skip-npm`.
   This starts and restarts no unit. The clone is shared with the Game TV board, so its units run the new
   release from their next start. If `package-lock.json` changed since the current release, leave out
   `--skip-npm`.
2. Set up the backup: make the key, save its second copy, write the settings file, then
   `python3 -m hockey_db backup init` from `~/.local/share/amherst-display/runtime`.
3. Copy the two unit files:
   `install -m 644 ~/.local/share/amherst-display/runtime/ops/systemd/hockey-db.{service,timer} ~/.config/systemd/user/`
4. `systemctl --user daemon-reload`
5. First run by hand: `systemctl --user start hockey-db.service`, then read `last-run.json` and run `backup drill`.
6. `systemctl --user enable --now hockey-db.timer`

### Rollback

```
systemctl --user disable --now hockey-db.timer
rm ~/.config/systemd/user/hockey-db.{service,timer}
systemctl --user daemon-reload
```

Readers only ever read the database, so nothing else needs undoing. The private folder and the backup stay.

## Reader contract: game times file

`exports/game-times.json`, schema `hockey_game_times/v1`, for `canteen-ops`. Rewritten whole after each rebuild. It
names games and teams, never people. All times are Unix seconds.

| Field | Meaning |
|---|---|
| `as_of` | When the newest source file in the database was captured. An old value means the file is stale |
| `games[]` | Every known Amherst Stadium game, played or not, in start order |
| `game`, `league`, `class`, `home`, `away`, `venue`, `starts_at`, `status`, `home_score`, `away_score` | From the schedule. `game` never changes, even if the game moves to another day. `status` is `scheduled`, `live`, `final`, `postponed` or `cancelled`; a game GrayJay took off its schedule is `cancelled`. `starts_at` is `null` when no time is set |
| `board` | When it really happened, from the rink board, or `null` if the board did not show all three periods. Always `null` for U7 and U9 |

Inside `board`, in order: `pre` (45 minutes before the first puck), `p1`, `int1`, `p2`, `int2`, `p3`, `end`, `post`
(30 minutes after the end). Play is `p1` to `int1`, `p2` to `int2` and `p3` to `end`. Breaks are `int1` to `p2` and
`int2` to `p3`. Back-to-back games split the gap between them, so no moment belongs to two games.

## Reader contract: matchup card

For Game TV. From the repository folder:

```
python3 -m hockey_db next-games [--venue NAME] [--limit N]
python3 -m hockey_db matchup GAME_ID
```

`next-games` gives the ids. `matchup` gives a card, schema `hockey_matchup/v1`, under `matchup`. Python code can call
`queries.matchup(build.read_only(path), game_id)` instead. A card never names a player.

| Field | Meaning |
|---|---|
| `game` | The game itself |
| `home`, `away` | Team id and name, colours, logo, `record`, `last_five` results, newest first, and `streak`, the length of the current win and unbeaten runs (a forfeit ends one) |
| `record.from` | `league table`: the league's own table. `our games`: counted from the games we hold, when no table is saved or it is behind them. That can be fewer than were played, so say so or leave it out |
| `record.as_of` | When that table was saved, or when the last counted game started |
| `brand_from` | Set when the colours and logo are borrowed from another team of the same club |
| `logo_path` | Relative to the `assets/` folder beside the minor hockey knowledge base file |
| `last_meeting`, `season_series` | How the two have done against each other this season, at any rink. Teams in `last_meeting` are ids |

A missing colour, logo or record is `null`. Only games before this one count, so a card for a past game shows what was
known then.

## Reader contract: minor hockey facts (#34)

`exports/minor-facts.json`, schema `hockey_minor_facts_feed/v1` (and CLI `python3 -m hockey_db minor-facts [--game GAME_ID]`),
rewritten on each `export` / `run`. Emits grounded, positive-only team facts for upcoming Amherst Stadium minor-hockey games
(rematch / season series, team record with explicit `"league table"` vs `"our games"` provenance, win/unbeaten streaks >= 2,
scoring pace >= 3.0 GPG over >= 3 GP). Winless records are left out. A forfeit ends a streak. Exhibitions count in neither
the series nor the last meeting. Teams are named by club and division, not by the source's team name, and `team` is an
opaque id. A minor hockey league table more than 7 days old is not used. Never queries `people`, `rosters`, `appearances`, or `event_people` — zero player names
or IDs can appear.

Each game object also includes additive fields:

- `video`: list of `{platform, url, kind, access, confidence, evidence, checked_at}` from `stream_leads` (matching game,
  or game-unscoped club/venue; newest decision per URL wins so a later `none_found`/`refused` withdraws an older URL, and
  `evidence` is structured metadata rather than free-text notes), plus `video_checked_at` (`null` if never checked or only
  `unknown`, Unix seconds otherwise). An empty list with a non-null `video_checked_at` means the game was checked and no
  video was found.
- `league`: `{name, standings_as_of, standings}` with team-level standings rows
  `{team, name, rank, gp, w, l, t, otl, pts, gf, ga, primary, secondary, logo_path}` for the game's source and league
  (within the 7-day staleness window; empty `standings` and `standings_as_of: null` otherwise). Team IDs are opaque hashes
  and names are club + division only.
- `goals`: for `status == "final"` games, `[{period, clock, clock_s, clock_dir, clock_kind, elapsed_s, side}]` sorted by
  period and elapsed time (`clock_kind` is `"remaining"` when `clock_dir == "down"`, `"elapsed"` when `"up"`), with no
  scorer or assist names. Empty list for non-final games.

## Reader contract: MHL board data (#20)

`exports/mhl-board.json`, schema `hockey_mhl_board/v1` (and CLI `python3 -m hockey_db mhl-board [--team NAME]`),
rewritten on each `export` / `run`. Provides the focus team's record and form, full MHL standings (from the Game TV board's
`board.json`), `next_game` matchup card, upcoming schedule, recent finals with period scores/shots/clip counts, and
`team_leaders` read strictly through `shown_appearances` (never raw `people`, no birthdates or exact ages). A goalie's
`gp` counts games they played in.

### MHL league table

`collect` takes it from the board file, dated by when the board fetched it, so it adds no request. A file with a bad
row, fewer than 12 teams, or older than the saved copy or 36 hours is reported as a failed `mhl` feed, and the saved
copy stays. `standings_status` gives its `state` (`current`, `stale` or `missing`), `as_of` and `age_s`. A table older
than 36 hours is left out: `standings` is empty and records fall back to `our games`. `state` and `age_s` are as of the
export, so a reader checks `as_of` against `stale_after_s` itself.

## Privacy rules

- The database and `sources/` hold children's names. They stay in the private folder (owner only) and in the
  encrypted copy. Never put them in git, an issue, a log or a chat.
- Anything that shows a name reads `shown_event_people`, `shown_appearances` or `shown_rosters`, which leave out teams whose names
  are hidden. Never read `people.name` for display.
- Commands print counts and ids, not names. Error text never quotes a row.
- Tests and examples use invented names.

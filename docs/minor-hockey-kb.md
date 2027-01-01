# Minor hockey knowledge base

`amherst-display` owns this library, its identity catalog format and its
SQLite projection. Existing CCMHA schedule publishing stays in
`amherst-display/scripts/publish_ccmha.py`. The Bluenose fetcher and live Game TV
director stay in `watch-rams/ops/pi-tv/bluenose/`. The KB consumes saved or
configured HTTPS feeds. Its scope stops before production storage, collection
scheduling, director integration, live camera collection and logo acquisition.
Saved boxscores and ScoreSight observations can be imported offline.

## Run the offline example

From the repository root, use Python 3.10+ with a timezone database and choose a
private working directory for the database. The example uses a disposable file
in the current directory. The test catalog and results are illustrative, and
their feed shapes follow the two producers.

```sh
python -m minor_hockey_kb --db example.sqlite catalog tests/fixtures/minor_hockey_kb/catalog.json
python -m minor_hockey_kb --db example.sqlite ingest tests/fixtures/minor_hockey_kb/bluenose.json \
  --format bluenose --source ccmhatournaments.grayjayleagues.com --season 2026-27
python -m minor_hockey_kb --db example.sqlite ingest tests/fixtures/minor_hockey_kb/grayjay.json \
  --format grayjay --source league.example --season 2026-27 --captured-at 2026-12-05T19:00:00Z
python -m minor_hockey_kb --db example.sqlite lookup 'Cumberland U13AA Ramblers' \
  --season 2026-27 --division U13-AA
python -m minor_hockey_kb --db example.sqlite roster CCMHA --season 2026-27
python -m minor_hockey_kb --db example.sqlite games --season 2026-27
python -m minor_hockey_kb --db example.sqlite h2h cumberland truro --season 2026-27 --organizations
python -m minor_hockey_kb --db example.sqlite logo --team cumberland-u13-aa-2026
```

The same commands are available through the `KnowledgeBase` Python library.
H2H with team IDs uses exactly those season teams. H2H with organization slugs
aggregates all inter-organization results for the selected season. OT and SO
wins/losses are subsets of the win/loss totals. A tied final counts as a tie.
The record tallies confirmed finals and reports disputed games separately.

## Catalog and source identity

Load the curated 2026–27 seed with:

```sh
python -m minor_hockey_kb --db season.sqlite catalog minor_hockey_kb/catalog/2026-27.json
python -m minor_hockey_kb --db season.sqlite ingest ccmha_games.json \
  --format ccmha --source ccmha --season 2026-27
```

The seed covers the 21 squads and nine divisions in the Dec 1 CCMHA
schedule ([3897145](https://github.com/ThomasMcCrossin/amherst-display/blob/3897145d00d5e151945918ba97b3520ec79eaebc/ccmha_games.json)).
`minor_hockey_kb/catalog/2026-27.json` is the curated seed only: at runtime,
`brand-seed` and KB imports auto-create additional GrayJay and Bluenose
organizations and teams (`<org>-<division>-gj<id>` or `bn<id>`) as new
schedules and tournaments appear.
Cumberland's association name and overlapping division names are corroborated
by the [Bluenose producer](https://github.com/ThomasMcCrossin/watch-rams/blob/f565e653da36b935d39e553c9a63a03462e4fbee/ops/pi-tv/bluenose/grayjay_bluenose.mjs).
Opponent organizations use the club labels supported by the schedule, with
squad numbers, levels and colours retained in team names or divisions. The
Cumberland crest is the checked-in CCMHA asset referenced by the CCMHA
display. The root `teams.json` is the MHL catalog, including similarly named
junior clubs. The seed contains one verified minor-hockey logo and leaves
other assets and unverified external IDs unset.

Use a stable organization slug with a name, aliases, region and optional
`logo_url` / `logo_path`. Give each squad a stable, globally unique team ID for
its season, division, and organization. Keep separate IDs for squads sharing a
division, and preserve qualifiers such as squad numbers. Catalog loads upsert
display fields and add aliases and source links. A team ID retains its
original season, division and organization. Source team IDs are scoped by
workspace and season. See the [fixture catalog](../tests/fixtures/minor_hockey_kb/catalog.json)
for the JSON format.

Team imports resolve by known source ID or an unambiguous exact alias in the
selected season and division. Normalization handles case, punctuation, accents
and the matching age/tier token. With an unambiguous match, a game or tournament
standings row can bind a new source ID. Unknown or ambiguous rows are reported
for catalog curation. Fuzzy lookup is opt-in and intended for people reviewing
identity candidates. Add a curated alias or source team link for a confirmed
match, then collect a fresh snapshot to project the corrected rows. The
original capture keeps its own timestamp and diagnostics.

Logo resolution tries the team's in-root cached file, the team's HTTPS URL,
then the organization's cached file or URL. It returns the asset and
source URL when available, or `null`. The KB neither downloads nor validates
image quality. Validate image content, record provenance, and maintain the cache
before wiring assets into a consumer. Keep raw snapshots and the SQLite file
private. Raw payloads may carry fields beyond scores and team names.

## SQLite upgrades

The first writable open upgrades unversioned, v1 and v2 databases in place to
`PRAGMA user_version = 3`. The v2 migration adds the player and ScoreSight
tables; v3 adds `brands` (see Brands). Each runs in a transaction and
preserves the existing captures and schedule tables. Reopening a current
database skips the migrations. Writable commands such
as `catalog` trigger the upgrade. A detail import into a legacy file
commits the upgrade with the validated capture. Read-only export can
still use a v1 file, with empty optional detail fields when requested.
`schema_version` in snapshot JSON describes the consumer contract and stays
at 1.

Use SQLite's backup API to take a consistent backup before upgrading an
operational file. To undo a database upgrade, stop its writers and restore
that backup. Any captures added after the backup need to be retained
separately for replay. A Git revert only rolls back code.

## Saved game details and player queries

Import the schedule first and take the canonical game ID from `games`. Pass
the exact schedule season and identify the producing workspace with
`--source`. Both detail import commands archive the original bytes with a
timezone-aware capture timestamp, from `--captured-at` or the payload's
`captured_at`, and an optional `--source-url`. A validation error rolls back
the entire detail capture. Details follow the game's schedule observation
through reschedules and verified links. Imports use an explicit provider
claim or a unique claim from the import source when available. If the
provider has no schedule observation, the recorded provider ID follows its
verified link. A line with an explicit provider ID is excluded when its
claim or verified link no longer resolves to a game for the same teams.
Imports without a provider ID or a unique source claim attach to the
earliest observation of the selected game.

```sh
python -m minor_hockey_kb --db example.sqlite ingest-boxscore \
  tests/fixtures/minor_hockey_kb/boxscore-grayjay.json \
  --format grayjay --source league.example --season 2026-27 --game "$game_id"
python -m minor_hockey_kb --db example.sqlite scoring-leaders \
  --team cumberland-u13-aa-2026 --season 2026-27 --limit 5
python -m minor_hockey_kb --db example.sqlite player-totals 71 --source league.example --season 2026-27
python -m minor_hockey_kb --db example.sqlite player-streaks 71 --source league.example --season 2026-27
```

The saved boxscore contracts are:

| Format | Fields |
| --- | --- |
| `grayjay` | `players` array at the root or in a `data` object. Each row has `player_id`, a source `team_id` mapped by schedule import or catalog, and `name` or `first_name` / `last_name`. An optional `game_id` must match the game's source claim or verified catalog link. See [example](../tests/fixtures/minor_hockey_kb/boxscore-grayjay.json). |
| `hockeytech` | Saved game summary at the root or under `gameSummary` with `homeTeam` and `visitingTeam`. Supply the captured HockeyTech `game_id` at the root and their canonical KB IDs as `home_team` and `away_team`. The game ID must match a schedule claim or verified catalog link for the source. Each team has `skaters` and/or `goalies` with `info` (provider `id` or `playerId`, `firstName`, `lastName`) and `stats` (including camel-case `penaltyMinutes` and `goalsAgainst`). See [example](../tests/fixtures/minor_hockey_kb/boxscore-hockeytech.json). |
| `normalized` | Root `players` array with `id` (external player ID), `name` and `team` (canonical KB team ID) per row. |

Normalized and GrayJay stat fields are `goals`, `assists`, `points`, `pim`
(or `penalty_minutes`), and optional goalie `saves`, `goals_against` and
`decision` (`W`, `L`, `T`, `OTL`, `SOL`). Goals, assists and PIM default
to zero. Points are computed from goals plus assists and any supplied points
must agree. Repeat imports leave one projected line per player and game.
Newer captures replace included lines in full. Omitted players keep their
existing lines. At equal capture timestamps, the later imported capture
takes precedence.

A player is identified by the external ID within a source workspace across
seasons. Keep the same source name for the same player-ID namespace. Distinct
workspaces can have distinct player entries for the same person. Use the KB
ID from the leaders query or the producer ID with `--source` for player
queries. Omitting the totals season gives career totals across recorded
seasons for that identity. Totals and streaks count recorded appearances in
confirmed finals. A zero-stat appearance breaks its matching streak. Games
without a player line are outside the streak calculation. Leaders include
positive-point scorers for the selected season team, ordered by points,
goals, normalized name and KB ID.

## Saved ScoreSight observations

```sh
python -m minor_hockey_kb --db example.sqlite ingest-scoresight \
  tests/fixtures/minor_hockey_kb/scoresight.json \
  --source amherst-camera --season 2026-27 --game "$game_id"
python -m minor_hockey_kb --db example.sqlite export --season 2026-27 --leaders-limit 5 --scoresight-limit 10
```

The [saved ScoreSight adapter input](../tests/fixtures/minor_hockey_kb/scoresight.json)
has a root `snapshot` with `status` (`live` or `final`), an `events`
array, or both. Event rows have a stable source `id` and `kind` (`goal` or
`penalty`). A clock snapshot uses its `id` when supplied and its observation
timestamp otherwise. `observed_at` defaults to the capture timestamp and
records when the observation was made. The same source, game, kind and ID
updates from the newest capture. Rows may include an observed positive
`period` and a `clock` object with `seconds` (an integer or `MM:SS`) and
`basis` (`remaining` or `elapsed`). A known clock requires a known period.
A missing clock stays unknown, and zero stays zero. Events may identify a
canonical `team`. Score pairs require root `home_team` to establish
orientation. Camera observations leave schedule results and standings intact.

The default export and sync snapshot keep the original shape.
`--leaders-limit` adds a `scoring_leaders` map of teams with scorers.
`--scoresight-limit` adds a season-wide `scoresight_events` array, newest
observation first. Both limits are positive integers. Keep player names,
raw captures and these opt-in detail snapshots private unless the destination
has been approved for that data. These adapters work on saved files. Live
camera qualification and director integration remain separate work.

## Sync a configured feed

Run `sync` on 64-bit Linux with a local SQLite database. Load the catalog
first and set the endpoint to the HTTPS JSON URL for the configured GrayJay,
CCMHA or Bluenose feed.

```sh
python -m minor_hockey_kb --db season.sqlite sync \
  --format ccmha --source ccmha --season 2026-27 --url "$CCMHA_FEED_URL" \
  --snapshot board.json --asset-root .
python -m minor_hockey_kb --db season.sqlite validate-logos --season 2026-27 --asset-root .
```

`sync` keeps validators by workspace, season, format and URL. It uses
`If-None-Match` and `If-Modified-Since` when available. An HTTP 304 or a
200 with the same SHA-256 as the last accepted response writes neither
SQLite nor the snapshot, even if the response supplies new validators.
The exact accepted bytes and their digest live in the SQLite capture archive.
The payload timestamp takes precedence when present. Otherwise the command
uses the time the response was received. A matching, valid offline capture
can be reused while retaining its original provenance. The catalog uses
SQLite's default rollback journal. With WAL mode, sync reads a clean,
checkpointed database. If WAL sidecars are present, sync returns a retry
error before HTTP or SQLite recovery. Checkpoint the WAL and close other
SQLite connections before retrying.

The default request deadline is 15 seconds and the default response cap is
8 MiB. Use `--timeout` (seconds) and `--max-bytes` to override them.
The HTTPS client connects directly to validated public addresses, verifies
the certificate against the configured host and rejects redirects.
Use a trusted feed endpoint and keep the SQLite file and raw captures private.

Any fetch, payload, row, or logo validation error preserves the prior
database and snapshot. Snapshot syncs validate all referenced local logo
paths against the asset root and check the syntax of external HTTPS URLs.
`validate-logos` performs the same checks on an existing season. It makes
no network requests. Check image quality and provenance before publication.

The JSON receipt reports `fetched` for a fully received 200 response,
`not_modified` for a 304, and `unchanged_sha` for duplicate bytes.
`games_upserted` counts new observations and `reconciled` counts games
in the season projection computed for a committed import. Both counts
are zero for no-ops. Errors include available row or logo references and
exit with status 2.

With `--snapshot`, the command stages the export beside its destination
before committing SQLite and replaces the destination atomically afterward.
If publication fails after the commit or the process is interrupted in
that interval, the previous snapshot remains available. Verify logos
and regenerate the snapshot using `export` into a sibling temporary file,
then rename it over the destination. A later HTTP 304 or matching SHA
still performs zero writes.

## Feed formats and reconciliation

| Format | Input | Rules |
| --- | --- | --- |
| `grayjay` | Successful `{"status":"success","data":[...]}` response from GrayJay games endpoint | Team B is home and team A away. `game_locked` 0 means scheduled, 1 means final and 2 means live. Prefer epoch seconds, then an unambiguous venue-local date/time. |
| `bluenose` | `grayjay_bluenose.mjs` output with `tournament`, `divisions` and `games` | Use labeled sides. Read division standings for source team IDs and retain the tournament name. |
| `ccmha` | `ccmha_games.json` output from `scripts/publish_ccmha.py` | Schedule only, with the labeled sides. The exported file has no source game IDs. |

Supply a stable workspace name for `--source`, and a consistent season label.
Use the same workspace name for raw and Bluenose views of the same GrayJay
workspace. Supply `--captured-at` with an explicit UTC offset if the payload
has no `fetched_at` or `generated_at`. Use `--source-url` to save the capture
endpoint when known. The Bluenose tournament URL is captured by default.
Supported formats can carry an explicit `decision` field of `REG`, `OT` or
`SO` on a final. Source shapes that omit it retain an unknown decision.

The database saves exact input bytes, SHA-256, source, capture time, and
diagnostics in `captures`. It stores normalized source claims separately in
`game_observations`. Importing the same bytes with the same capture identity
returns the saved report. A malformed payload envelope fails before it is
stored. A malformed row is recorded in the report while other valid rows
commit in the same transaction. The CLI exits 2 when an import reports row
errors, including partial success.

Within a workspace, the same source game ID and matchup identify one game
across captures and formats, including date and start-time changes. A source
game ID cannot change its season-scoped matchup. A legacy source ID
associated with different matchups stays disputed and out of scoring.
For distinct workspaces, catalog a verified ID link after checking the source records:

```json
{
  "game_links": [{
    "id": "confirmed-opener",
    "season": "2026-27",
    "teams": ["cumberland-u13-aa-2026", "truro-u13-aa-2026"],
    "sources": {"league.example": 911, "ccmhatournaments.grayjayleagues.com": 4001}
  }]
}
```

These illustrative IDs come from the offline fixtures. Each link binds one
game ID per workspace and two existing teams in the same season and division.
Conflicting links or known matchups reject the whole catalog load. Linking
works on already-ingested claims and keeps the original captures. The linked
game keeps its projected ID across later time changes. The newest schedule
claim governs start and venue even when an older final supplies the result.
The game sources identify both the result capture and the schedule capture.

For reports without verified linkage, the fallback uses identical UTC
puck-drop time and unordered canonical teams. Evidence of multiple games
for the matchup on the same Atlantic calendar day disables the fallback.
Separate verified groups and distinct IDs from the same workspace also block
automatic merging. Unverified time or date changes remain separate, including
CCMHA schedule rows without source IDs. When an unlinked doubleheader
report might duplicate another report for that day, it is marked disputed
and excluded from scoring until the IDs are verified. Previously observed
slots and source game IDs remain evidence even when the reports move to
different dates. Linked finals and distinct IDs reported by the same workspace can
still count independently.

A final takes precedence within a source. A newer final can correct an older
final. At equal capture timestamps within a source, the raw GrayJay claim
has priority, followed by the most recently imported claim. Disagreeing
final scores or explicit decisions across sources mark the game as
`conflict` and exclude it from played-game totals.

## Board snapshot

```sh
python -m minor_hockey_kb --db season.sqlite export --season 2026-27 > board.json
```

The CLI opens an existing database read-only and prints deterministic JSON
for one season. `schema_version` identifies the format. `organizations` is
keyed by organization slug and `teams` by season team ID. Each team carries
its division, organization and season record. The sparse `head_to_head`
matrix is keyed by team ID then opponent ID and has a row for every team.
Entries cover confirmed finals and disputed games. The record uses the same
W/L/T, OT/SO, goal and conflict counters as `h2h`. OT and SO outcomes are
included in W/L. `logos` groups available entries by organization and team.
A consumer can use the team's organization for fallback and resolve a
relative `asset_path` against its asset root or use the recorded
`source_url`. Validate assets and the snapshot in the consumer before
publication. The snapshot excludes raw payloads and player data.

## Pregame storyline candidates

```sh
python -m minor_hockey_kb --db season.sqlite storylines --season 2026-27 \
  --game "$upcoming_game_id" --as-of 2026-12-09T20:00:00Z
```

Use a scheduled game's canonical ID from `games`. This read-only command
prints a version 1 JSON envelope with `season`, `game_id`, `as_of_utc`, and
ranked `candidates`. The default as-of is the current UTC time and the
default `--limit` is 8. Use a fixed as-of and the same KB for repeatable
output. The command needs a matching database revision when rerun for a
past as-of time. It refuses an as-of before any schedule or boxscore capture
in the season because the current projection can supersede old stats.

Candidates have a stable `id`, `angle`, `headline`, nullable `team_id` and
`player_id`, `notability_score`, `revision_utc`, `expires_at_utc`, and
`source_refs`. A game observation reference identifies its row by
`capture` and `external_id`. A player stat reference identifies its
projected row by `fixture` and `player_id` and pins its `capture`.
Game and player references include the projected `game_id`, source
workspace, and capture time. Division references identify the catalog
team row and its immutable season and division. `revision_utc` is the newest cited capture. Map
`expires_at_utc` to `expiresAt` where the consumer uses camel case.

A candidate expires at the earliest of puck drop, 24 hours after the query,
or evidence expiry. The target schedule must be under 7 days old.
Rematch history uses a 120-day window and form uses a 21-day window for
both games and captures. An even season series requires a complete
verified record of the matchup in the KB and renders as `W–W` (or `W–W–T` when
ties exist). Extra-time and close-game
angles use the most recent confirmed meetings. An unresolved fixture or a shared puck-drop slot interrupts form. Scoring runs can be scoped to home ice, opponents in the catalogued
division, or the same tournament workspace, URL and name. Unknown event
membership interrupts a tournament run. Point streaks
require verified lines in consecutive team games. Goalie cards cite
historical saves and can credit saves in a team shutout. A boxscore can
report saves for multiple goalies in the same game.

The highest-ranked angle wins for each subject, and each angle appears
once. Game-only angles share one subject. Scores rank angles and the size
of the verified achievement breaks ties. Headlines come from fixed
positive templates. Player names and raw payloads stay out of candidate
JSON. Keep player candidates in the review pipeline until the destination
is approved for youth player data. ScoreSight remains observational and
supplies no claims for these cards.

Python callers can use `storylines.query(kb, ...)` and
`storylines.validate(kb, payload, ...)` with the same season, game ID and
limit. The validator rebuilds the entire slate from the KB at the
envelope's as-of and raises `InputError` for tampered text, citations,
timestamps, duplicates or expired cards. The optional validator
`as_of_utc` is the time at which to check expiry and defaults to now.

## Brands

`brands` holds one row per subject (`subject_kind` is `organization` or `team`;
`subject` is the organization slug or team id): `logo_path` (relative to an asset
root), `logo_source_url`, `primary`/`secondary`/`accent` (`#RRGGBB`, nullable),
`wordmark`, `short_name`, `home_rink`, `colours_from` (`logo` or `manual`),
`logo_clusters` (JSON `[[hex, pct], ...]`) and `provenance` (JSON
`{source, captured_at, note}`). A team brand overrides its organization's brand
field by field; the organization's catalog `logo_path` is the last logo fallback.

Colours extracted from a logo (`brand-extract`) ignore transparent pixels,
cluster the rest (10 median-cut clusters), skip near-white, near-black and grey
clusters, and take the most prominent hue as `primary` and the most prominent
cluster at least 30 degrees away as `secondary` (null for one-colour logos).
White and grey stay in `logo_clusters`; an all-neutral logo gets a null `primary`. `brand-extract` fills only brands whose
`colours_from` is `logo` or unset and that have no `primary` yet; `--redo`
recomputes those too. `brand-set` writes colours by hand and marks
`colours_from = manual` for colours; extraction and re-seeding never overwrite a manual
colour set or manual short name or wordmark.

```sh
DB=~/.local/share/amherst-display/minor-hockey-kb/kb.sqlite
python -m minor_hockey_kb --db $DB catalog minor_hockey_kb/catalog/2026-27.json
python -m minor_hockey_kb --db $DB brand-seed --asset-root "$(dirname $DB)/assets"
python -m minor_hockey_kb --db $DB brand-set --kind team --subject cumberland-u18-a-2026 --primary '#5A4594'
python -m minor_hockey_kb --db $DB brand-export --source ccmha.grayjayleagues.com \
  --out "$(dirname $DB)/brands-ccmha.json"
```

`brand-seed` is offline and repeatable. It reads the saved Bluenose
`teams.json` (source `ccmhatournaments.grayjayleagues.com`, with its `logos/`)
and the GrayJay schedule cache `schedule-cache.json` (source
`ccmha.grayjayleagues.com`, logos `<image id>.png`; the logo URL
`https://<host>/img/<image id>` is recorded, never fetched), season 2026-27.
Defaults point at `~/.local/share/watch-rams/`; override with
`--bluenose-teams`, `--ccmha-cache` and `--ccmha-logos`. Each GrayJay team is
bound through `external_teams` using the catalog's matching: an exact alias in
the same division reuses the curated team; otherwise a team is created under the
organization whose alias matches the leading words of its name or association
(else a new organization), with id `<org>-<division>-gj<id>` (`bn` for
Bluenose). Logo files are copied to `<asset root>/logos/<host>/<file>.png`
outside Git, and `logo_path` is relative to that root. Bluenose colours are kept
as `colours_from = logo`, provenance source `bluenose-teams.json`; logos without
colours are extracted at the end of the seed.

`brand-export --source <host> --out brands.json` writes the only contract with
watch-rams Game TV:

```json
{"generated_at": "...", "source": "ccmha.grayjayleagues.com",
 "teams": {"9574": {"name": "...", "short_name": "...", "wordmark": "...",
   "primary": "#RRGGBB", "secondary": null, "accent": null,
   "logo": "logos/ccmha.grayjayleagues.com/45844.png", "logo_source_url": "...",
   "home_rink": null, "colours_from": "logo",
   "provenance": {"source": "...", "captured_at": "...", "note": "..."}}}}
```

Keys are GrayJay team ids; every team bound to that source for one season appears
(`--season`, default the newest; the file also records `season`), written via a
temporary file and `os.replace`, with null
fields where nothing is known. `logo` is relative to the asset root, and `logo` and
`logo_source_url` always come from the same brand layer. Seeds never clear a stored
value with an empty one, and when a row has manual fields the seed's provenance is
stored under `provenance.seed` beside the manual note.

## Verification

```sh
flock -n -E 75 -o ~/.local/state/curlys-agent-stack/focused-test.lock \
  python -m pytest -q tests/test_minor_hockey_kb.py tests/test_minor_hockey_kb_sync.py \
    tests/test_minor_hockey_kb_game_details.py tests/test_minor_hockey_kb_storylines.py \
    tests/test_minor_hockey_kb_brands.py
```

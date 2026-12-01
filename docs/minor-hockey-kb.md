# Minor hockey knowledge base

`amherst-display` owns this offline library, its identity catalog format and its
SQLite projection. Existing CCMHA schedule publishing stays in
`amherst-display/scripts/ccmha.mjs`. The Bluenose fetcher and live Game TV
director stay in `watch-rams/ops/pi-tv/bluenose/`. The KB consumes saved
snapshots. The #34 foundation stops before production storage, collection
scheduling, director integration, ScoreSight observations, player stats and
logo acquisition.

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

## Feed formats and reconciliation

| Format | Input | Rules |
| --- | --- | --- |
| `grayjay` | Successful `{"status":"success","data":[...]}` response from GrayJay games endpoint | Team B is home and team A away. `game_locked` 0 means scheduled, 1 means final and 2 means live. Prefer epoch seconds, then an unambiguous venue-local date/time. |
| `bluenose` | `grayjay_bluenose.mjs` output with `tournament`, `divisions` and `games` | Use labeled sides. Read division standings for source team IDs and retain the tournament name. |
| `ccmha` | `ccmha_games.json` output from `scripts/ccmha.mjs` | Schedule only, with the labeled sides. The exported file has no source game IDs. |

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

Two sources describe the same game when season, UTC puck-drop time, and
unordered canonical team IDs agree. Different source IDs and home/away
ordering can still describe one game. With a stable source game ID, a newer
schedule can replace an older schedule, and a newer final can correct an
older final. At equal capture timestamps, prefer the raw GrayJay claim and
then the most recently imported claim. A scheduled or live claim cannot erase
a final. If independent
sources report different final scores or decisions, the projection marks the
game as `conflict` and omits it from the record totals. Each capture and
observation remains available for audit even after the game projection changes.

Exact start matching keeps same-day rematches distinct. Cross-source start
changes, cancelled games, and changing schedules without stable source IDs
need a future reconciliation policy. A match with precision differences or a
reschedule published at two different times can appear as two games. This
foundation does not infer a merge from similar names or start times.

## Verification

```sh
flock -n -E 75 -o ~/.local/state/curlys-agent-stack/focused-test.lock \
  python -m pytest -q tests/test_minor_hockey_kb.py
```

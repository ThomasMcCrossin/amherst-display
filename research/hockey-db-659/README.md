# Hockey database: proof (my-web-scrapers#659, 2026-12-22)

Dated evidence for a design, not a running system. Nothing here is deployed and nothing writes to production.

| File | What it is |
|---|---|
| `schema.sql` | The recommended database (candidate B) |
| `load.py` | Builds it from files already saved on `cubuntucanteen` |
| `prove.py` | One real query or action per matrix cell, against B and the two stores we already have |
| `results.json` | What each cell returned. Players appear as numbers |

Run `./run.sh` on `cubuntucanteen`. The database holds children's names, so it is written to
`~/.local/state/my-web-scrapers/hockey-db-659/` and never to git. No GrayJay request is made. The order
counts come from one read-only query on the canteen database.

Candidates: **A** is `minor_hockey_kb` as it stands, **B** is `schema.sql`, **C** is the `watch-rams` moment store.

## Rules the proof settled

1. **A game keeps its source's id for life.** `minor_hockey_kb` works a game's id out from its date, so moving the game changes it.
2. **GrayJay's clock counts down, the MHL's counts up.** Both are stored as given and as seconds into the period.
3. **GrayJay's period length is not reliable.** Its season setting is empty; the length comes from the rink board or goalie minutes.
4. **The board supplies the real time of everything.** `clock_runs` maps game clock to real time, stops included. That is what places a goal in a video from one clock reading.
5. **A clip knows its own game and clock.** If GrayJay corrects or deletes the goal, the clip is matched again or waits, kept, without a goal.
6. **A recording can hold several games**, and `stream_leads` remembers clubs where no stream was found.
7. **Two ids become one person only by a recorded decision**, never by a matching name.
8. **The database is rebuilt from the saved files in seconds, then swapped in.** What a person decides (`decisions.jsonl`) is one of those files.
9. **Overtime has its own length.** When it is unknown, times in overtime stay empty rather than wrong.
10. **Readers use the `shown_*` views.** They drop every name on a team GrayJay hides, including its goalie on the other team's goals.

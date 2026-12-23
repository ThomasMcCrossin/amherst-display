"""The rink board: what the scoreboard showed during each game, read every 10 seconds by canteen-ops' ScoreSight.

A saved reading is ``[at, period, home, away, clock_s, running]``. ``home`` and ``away`` are the board's two
sides (HOME and GUEST); ``clock_s`` counts down.
"""

from __future__ import annotations

import collections
import json
import re

from hockey_db.archive import Archive
from hockey_db.clocks import instant, into_period, num, seconds
from hockey_db.config import Origins
from hockey_db.store import Db

HOLD = 3                              # readings, 10 s apart, before a new score counts
EARLY_S, LATE_S = 3600, 12_600           # readings this far from the scheduled start are another game's
PRESETS = (600, 720, 900, 1200)       # the period lengths a board is set to
MHL_SEASON = re.compile(r"^\d{4}-\d{4}:")   # ScoreSight names an MHL game '2026-2027:5163'
GAME_ID = re.compile(r"[a-z]+:[A-Za-z0-9_.-]+")


# --- collect -------------------------------------------------------------

def collect(archive: Archive, origins: Origins) -> dict:
    """Add the log's in-game readings to one saved file per game. Saved readings are never dropped."""
    if not origins.readings.is_file():
        return {"failed": "no readings log"}
    games, bad = _scan(origins.readings)
    added = 0
    for game in sorted(games):
        name = f"board/{game.replace(':', '-')}.json"
        saved = {row[0]: row for row in archive.read_json(name, {"readings": []})["readings"]}
        merged = saved | games[game]
        added += len(merged) - len(saved)
        archive.put_json(name, {"game": game, "readings": [merged[at] for at in sorted(merged)]})
    return {"games": len(games), "new_readings": added, "bad_lines": bad}


def _scan(log) -> tuple[dict, int]:
    """The log's readings as {game: {at: reading}}, and how many lines could not be read."""
    games, bad = collections.defaultdict(dict), 0
    with log.open("rb") as lines:
        for line in lines:
            if b'"game": null' in line and b'"gj"' not in line:    # no game on: most of the log, not worth parsing
                continue
            try:
                found = _reading(json.loads(line))
            except (ValueError, TypeError, KeyError, AttributeError, OverflowError):
                bad += line.endswith(b"\n")      # a last line still being written is normal
                continue
            if found:
                game, row = found
                games[game][row[0]] = row
    return games, bad


def _reading(record: dict) -> tuple[str, list] | None:
    """The game and reading in one log record, or None when it is not from a game."""
    board, listing = record.get("ss") or {}, record.get("gj") or {}
    named = (record.get("accuracy") or {}).get("game")
    named = named.get("id") if isinstance(named, dict) else named
    if named:
        game = MHL_SEASON.sub("mhl:", str(named).replace("grayjay:", "ccmha:"))
    elif listing.get("id"):
        game = f"ccmhat:{listing['id']}"
    else:
        return None
    if board.get("clock") is None or not board.get("period"):
        return None
    if not GAME_ID.fullmatch(game):
        raise ValueError("not a game id")
    return game, [instant(record["at"]), int(board["period"]), num(board.get("home")), num(board.get("away")),
                  seconds(board["clock"]), int(bool(board.get("running")))]


# --- reading the board ---------------------------------------------------

def one_game(rows: list) -> list:
    """The readings of one game, cut wherever the board is cleared: back to period 1, 0-0, and it stays there.

    A game that runs late leaves its last readings under the next one, so the part whose clock ran longest is
    kept. An idle board can stand at 0-0 for hours, so standing time does not count."""
    parts, start = [], 0
    begun = False
    held = 0
    for i, (_, period, home, away, _, _) in enumerate(rows):
        clear = period == 1 and home == 0 and away == 0
        begun = begun or period > 1 or bool(home and away is not None)
        held = held + 1 if clear and begun else 0
        if held == HOLD:
            parts.append(rows[start:i - HOLD + 1])
            start, begun, held = i - HOLD + 1, False, 0
    parts.append(rows[start:])
    return max(parts, key=_clock_ran)                # the first one on a tie


def _clock_ran(rows: list) -> int:
    """Seconds of real time in which the clock went down."""
    return sum(b[0] - a[0] for a, b in zip(rows, rows[1:]) if a[1] == b[1] and b[4] < a[4] and b[0] - a[0] <= 30)


def board_goals(rows: list) -> list[tuple[str, list]]:
    """Score changes that held, as (side, first reading that showed it).

    One-reading flickers and impossible jumps (a 7 read as a 1) are ignored."""
    goals, score = [], (0, 0)
    candidate, first, count = None, None, 0
    for row in rows:
        now = (row[2], row[3])
        if now == score:
            candidate = None
        if None in now or now == score:
            continue
        count = count + 1 if candidate and candidate[2:4] == row[2:4] else 1
        candidate = row
        if count == 1:
            first = row
        if count >= HOLD and _change(goals, score, now, first):
            score = now
    return goals


def _change(goals: list, score: tuple, now: tuple, first: list) -> bool:
    """Apply a held score to ``goals``. False when the board cannot have meant it."""
    home, away = now[0] - score[0], now[1] - score[1]
    if min(home, away) >= 0 and home + away <= 2:
        goals += [("home", first)] * home + [("away", first)] * away
        return True
    taken_back = (home + away == -1 and goals and first[0] - goals[-1][1][0] < 300
                  and goals[-1][0] == ("home" if home else "away"))
    if taken_back:
        goals.pop()                                  # the scorekeeper took it back
    return bool(taken_back)


def runs(rows: list) -> list[list]:
    """Stretches in which the clock ran or stood: [period, running, at0, at1, clock0, clock1]."""
    out = []
    for at, period, _, _, clock, _ in rows:
        last = out[-1] if out else None
        if last and last[0] == period and at - last[3] <= 30:
            gone, fell = at - last[3], last[5] - clock
            moving = abs(gone - fell) <= 3 and fell > 0
            if moving or fell == 0:
                if last[1] is None or last[1] == int(moving):
                    last[1], last[3], last[5] = int(moving), at, clock
                else:
                    out.append([period, int(moving), last[3], at, last[5], clock])
                continue
        out.append([period, None, at, at, clock, clock])
    return [run for run in out if run[1] is not None]


# --- load ----------------------------------------------------------------

def load(b: Db, archive: Archive) -> None:
    """Clock runs, score changes and, where nobody published them, goals for every saved game we know."""
    games = {}                                                   # in the order of each game's first file
    for path in archive.files("board/*.json"):
        saved = archive.read_json(archive.name(path))
        game, rows = saved["game"], saved["readings"]
        game = b.elsewhere(*game.split(":", 1)) or game          # a person may have said two listings are one game
        if not rows or b.one("SELECT 1 FROM games WHERE id = ?", game) is None:
            continue
        b.read(archive, path, "board", "readings", captured_at=rows[-1][0])
        merged = games.setdefault(game, {})
        for row in rows:
            merged.setdefault(row[0], row)
    for game, merged in games.items():
        start = b.one("SELECT starts_at FROM games WHERE id = ?", game)
        rows = [merged[at] for at in sorted(merged) if start is None or -EARLY_S <= at - start <= LATE_S]
        if rows:
            _load_game(b, game, one_game(rows))


def _load_game(b: Db, game: str, rows: list) -> None:
    period_s = _period_length(b, game, rows)
    ot_s = b.one("SELECT ot_s FROM games WHERE id = ?", game)
    _time_events(b, game, period_s, ot_s)
    for n, (period, running, at0, at1, clock0, clock1) in enumerate(runs(rows)):
        b.put("clock_runs", ("game", "seq"), game=game, seq=n, period=period, running=running,
              at_start=at0, at_end=at1, clock_start=clock0, clock_end=clock1)
    _sightings(b, game, board_goals(rows), period_s, ot_s)
    for period in sorted({row[1] for row in rows if row[1] <= 3}):
        b.put("periods", ("game", "period"), game=game, period=period)


def _period_length(b: Db, game: str, rows: list) -> int | None:
    """The known length, or else whatever preset the stopped board stood at most often."""
    known = b.one("SELECT period_s FROM games WHERE id = ?", game)
    if known:
        return known
    stood = collections.Counter(row[4] for row in rows if row[4] in PRESETS and not row[5])
    if not stood:
        return None
    period_s = stood.most_common(1)[0][0]
    b.db.execute("UPDATE games SET period_s = ?, period_s_from = 'rink board' WHERE id = ?", (period_s, game))
    return period_s


def _time_events(b: Db, game: str, period_s: int | None, ot_s: int | None) -> None:
    """Fill in elapsed time for published events that had to wait for the period length."""
    waiting = b.db.execute("SELECT id, period, clock_s FROM events "
                           "WHERE game = ? AND clock_dir = 'down' AND elapsed_s IS NULL ORDER BY id", (game,)).fetchall()
    for event in waiting:
        b.db.execute("UPDATE events SET elapsed_s = ? WHERE id = ?",
                     (into_period(event["period"], event["clock_s"], period_s, ot_s), event["id"]))


def _published_goals(b: Db, game: str, period_s: int | None) -> list[dict]:
    """Where the board's clock should have stood for each published goal, whichever way that source counts."""
    if not period_s:
        return []
    found = b.db.execute("SELECT id, team, period, clock_s, clock_dir FROM events WHERE game = ? AND kind = 'goal' "
                         "AND period <= 3 AND clock_s IS NOT NULL AND clock_dir IS NOT NULL "
                         "ORDER BY period, elapsed_s, rowid", (game,))
    return [dict(id=e["id"], team=e["team"], period=e["period"],
                 clock=e["clock_s"] if e["clock_dir"] == "down" else period_s - e["clock_s"]) for e in found]


def _swapped(goals: list, final) -> bool:
    """The tournament sometimes put the listed home team on the GUEST side of the board."""
    home_score, away_score = final
    if home_score is None:
        return False
    seen = collections.Counter(side for side, _ in goals)
    as_listed = abs(seen["home"] - home_score) + abs(seen["away"] - away_score)
    crossed = abs(seen["home"] - away_score) + abs(seen["away"] - home_score)
    return crossed < as_listed


def _sightings(b: Db, game: str, goals: list, period_s: int | None, ot_s: int | None) -> None:
    """Record each score change, matched to a published goal or, if there are none at all, as the goal itself."""
    teams = dict(zip(("home", "away"), b.db.execute("SELECT home, away FROM games WHERE id = ?", (game,)).fetchone()))
    official = _published_goals(b, game, period_s)
    published = b.one("SELECT COUNT(*) FROM events WHERE game = ? AND kind = 'goal'", game)
    swap = _swapped(goals, b.db.execute("SELECT home_score, away_score FROM games WHERE id = ?", (game,)).fetchone())
    nth = collections.Counter()
    for side, (at, period, _, _, clock, _) in goals:
        if swap:
            side = "away" if side == "home" else "home"
        nth[side] += 1
        fits = [e for e in official
                if e["team"] == teams[side] and e["period"] == period and abs(e["clock"] - clock) <= 60]
        best = min(fits, key=lambda e: abs(e["clock"] - clock), default=None)
        if best:
            official.remove(best)
        event = best["id"] if best else None
        elapsed = into_period(period, clock, period_s, ot_s)
        if not published:                            # nobody published this goal's details: the board is the record
            event = f"{game}:goal:board-{side}-{nth[side]}"
            b.put("events", ("id",), id=event, game=game, kind="goal", team=teams[side], period=period, clock_s=clock,
                  clock_dir="down", elapsed_s=elapsed, source="board")
            b.db.execute("UPDATE games SET detail = 'board' WHERE id = ?", (game,))
        b.put("sightings", game=game, side=side, nth=nth[side], at=at, period=period, clock_s=clock,
              elapsed_s=elapsed, event=event)

"""The game times file canteen-ops reads: when each rink game's periods and breaks really happened.

It holds games and team names only. No person's name or id is ever read here.
"""

from __future__ import annotations

import re
import time
from pathlib import Path

from hockey_db import facts, mhl_board
from hockey_db.archive import Archive

BEFORE_S = 2700   # people arrive 45 minutes before puck drop
AFTER_S = 1800    # and have left 30 minutes after the end
SHORT_GAME = re.compile(r"\bU ?[79](?!\d)", re.IGNORECASE)   # U7 and U9 play another format, not three periods


def write(database: Path, folder: Path) -> dict:
    """Write folder/game-times.json for the Amherst Stadium games and the games the board showed."""
    from hockey_db.build import read_only
    db = read_only(database)
    try:
        as_of = db.execute("SELECT MAX(captured_at) FROM source_files").fetchone()[0]
        games = db.execute("""
            SELECT g.id, g.league, g.class, h.name AS home, a.name AS away, g.venue, g.starts_at, g.status,
                   g.home_score, g.away_score, g.period_s
            FROM games g JOIN teams h ON h.id = g.home JOIN teams a ON a.id = g.away
            WHERE instr(lower(g.venue), 'amherst stadium') OR EXISTS (SELECT 1 FROM clock_runs c WHERE c.game = g.id)
            ORDER BY g.starts_at, g.id""").fetchall()
        boards = windows(db, games)
    finally:
        db.close()
    keys = ("league", "class", "home", "away", "venue", "starts_at", "status", "home_score", "away_score")
    listed = [{"game": g["id"], **{k: g[k] for k in keys}, "board": boards.get(g["id"])} for g in games]
    Archive(folder).put_json("game-times.json", {"schema": "hockey_game_times/v1", "as_of": as_of, "games": listed})
    return {"games": len(listed), "with_board_times": len(boards)}


def write_feeds(database: Path, folder: Path, now: int | None = None) -> dict:
    """Write all reader exports: game-times.json, minor-facts.json (#34) and mhl-board.json (#20).

    Each is built and written on its own, so one that fails leaves only its own last file in place."""
    at = int(time.time()) if now is None else now

    def read(question):
        from hockey_db.build import read_only
        db = read_only(database)
        try:
            return question(db)
        finally:
            db.close()

    def minor() -> dict:
        feed = read(lambda db: facts.upcoming_facts(db, at))
        Archive(folder).put_json("minor-facts.json", feed)
        return {"minor_facts_games": len(feed["games"])}

    def mhl() -> dict:
        board = read(lambda db: mhl_board.snapshot(db, at))
        Archive(folder).put_json("mhl-board.json", board)
        return {"mhl_standings": len(board["standings"]), "mhl_recent": len(board["recent"])}

    counts = {}
    for name, feed in (("game_times", lambda: write(database, folder)), ("minor_facts", minor), ("mhl_board", mhl)):
        try:
            counts |= feed()
        except Exception as error:   # the kind only: its text can quote a name
            counts[name] = {"failed": type(error).__name__}
    return counts


def windows(db, games) -> dict[str, dict]:
    """Each game's board window by game id. Windows never overlap; a game that cannot fit has none."""
    found = []
    for game in games:
        if not SHORT_GAME.search(game["league"]):
            window = one_window(db, game["id"], game["period_s"])
            if window:
                found.append((window["p1"], game["id"], window))
    found.sort(key=lambda entry: entry[:2])

    # Two games cannot be on the ice at once. When the board says they were, neither time can be trusted.
    clashing, latest = set(), None
    for _, game, window in found:
        if latest and window["p1"] < latest[1]["end"]:
            clashing |= {game, latest[0]}
        if not latest or window["end"] > latest[1]["end"]:
            latest = (game, window)
    kept = [(game, window) for _, game, window in found if game not in clashing]

    for (_, first), (_, second) in zip(kept, kept[1:]):   # back-to-back games split the gap between them
        if first["post"] > second["pre"]:
            first["post"] = second["pre"] = (first["end"] + second["p1"]) // 2
    return dict(kept)


def one_window(db, game: str, period_s: int | None) -> dict | None:
    """Real start and end of the three periods, from the board's running clock."""
    if not period_s:
        return None
    periods = [_played(db, game, period, period_s) for period in (1, 2, 3)]
    if None in periods:
        return None
    (p1, int1), (p2, int2), (p3, end) = periods
    overtime = db.execute("SELECT MAX(at_end) FROM clock_runs WHERE game = ? AND period > 3 AND running = 1 "
                          "AND at_start >= ?", (game, end)).fetchone()[0]
    end = max(end, overtime or end)
    times = {"pre": p1 - BEFORE_S, "p1": p1, "int1": int1, "p2": p2, "int2": int2, "p3": p3, "end": end,
             "post": end + AFTER_S}
    in_order = list(times.values())
    return times if in_order == sorted(in_order) else None


def _played(db, game: str, period: int, period_s: int) -> tuple[int, int] | None:
    """When a period was played. Its clock can also run for a warm-up or a break set to the same length.

    Each time the clock is put back to full, a new stretch begins. Play stops the clock and a break does not, so
    the period is the stretch that took longest in real time, and the later one when they are about equal."""
    stretches, clock = [], None
    for run in db.execute("""SELECT at_start, at_end, clock_start, clock_end FROM clock_runs
                             WHERE game = ? AND period = ? AND running = 1 AND clock_start <= ?
                               AND clock_start - clock_end >= 10 ORDER BY seq""", (game, period, period_s)):
        full = run["clock_start"] >= period_s - 90
        if full and (not stretches or run["clock_start"] > clock + 30):
            stretches.append((run["at_start"], run["at_end"]))
        elif stretches:
            stretches[-1] = (stretches[-1][0], run["at_end"])
        clock = run["clock_end"]
    if not stretches:
        return None
    longest = max(end - start for start, end in stretches)
    return [s for s in stretches if s[1] - s[0] >= 0.95 * longest][-1]

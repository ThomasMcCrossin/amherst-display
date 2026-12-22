"""The tournament site (Bluenose): games, goals and standings from watch-rams' state files. No penalties there."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

from hockey_db.clocks import HALIFAX, into_period, utc


def collect(archive, origins) -> dict:
    """Copy every state file as it is. Nothing is saved if any one of them is not a state file."""
    found = []
    for path in sorted(Path(origins.bluenose).glob("bluenose-state-*.json")):
        data = path.read_bytes()
        try:
            good = isinstance(json.loads(data)["games"], list)
        except (ValueError, KeyError, TypeError):
            good = False
        if not good:
            raise ValueError("a bluenose state file cannot be read or has no games list")
        found.append((path.name, data))
    saved = sum(archive.put(f"bluenose/{name}", data) for name, data in found)
    return {"files": len(found), "saved": saved}


def load(db, archive) -> None:
    """Write the state files in name order, so a later file's goals replace an earlier one's."""
    for path in archive.files("bluenose/bluenose-state-*.json"):
        state = db.read(archive, path, "ccmhat", "bluenose-state")
        season = _season(state["games"])
        if season:
            _games(db, state, season)
            _standings(db, state, season)


def _season(games) -> str | None:
    start = next((g["start_ts"] for g in games if g.get("start_ts")), None)
    if start is None:
        return None
    day = datetime.fromtimestamp(int(start), HALIFAX)
    first = day.year if day.month >= 8 else day.year - 1
    return f"{first}-{(first + 1) % 100:02d}"


def _games(db, state, season) -> None:
    for g in state["games"]:
        if not g["home_id"] or not g["away_id"] or g["home_id"] == g["away_id"] or db.elsewhere("ccmhat", g["id"]):
            continue
        game = f"ccmhat:{g['id']}"
        final = g["status"] == "final" and g["home_score"] is not None and g["away_score"] is not None
        db.put("games", ("id",), id=game, season=season, league=f"Bluenose {g['division']}",
               **{"class": "tournament"}, stage=g["subseason"],
               starts_at=int(g["start_ts"]) if g["start_ts"] else None, venue=g["venue"],
               home=db.team("ccmhat", season, g["home_id"], g["home"], g["division"]),
               away=db.team("ccmhat", season, g["away_id"], g["away"], g["division"]),
               status="final" if final else "scheduled",
               home_score=g["home_score"] if final else None, away_score=g["away_score"] if final else None)
        db.ref("ccmhat", g["id"], game)
        goals = state.get("goals", {}).get(str(g["id"]))
        if goals:
            _goals(db, game, season, goals)


def _goals(db, game, season, goals) -> None:
    db.db.execute("DELETE FROM events WHERE game = ? AND source = 'ccmhat'", (game,))
    period_s, ot_s = db.db.execute("SELECT period_s, ot_s FROM games WHERE id = ?", (game,)).fetchone()
    for x in goals:
        event = f"{game}:goal:{x['id']}"
        clock = x["min"] * 60 + x["sec"]
        db.put("events", ("id",), id=event, game=game, kind="goal",
               team=db.team("ccmhat", season, x["team_id"]) if x["team_id"] else None, period=x["period"],
               clock_s=clock, clock_dir="down", elapsed_s=into_period(x["period"], clock, period_s, ot_s),
               source="ccmhat", entered_at=utc(x["created"]) if x["created"] else None, empty_net=int(x["en"]),
               strength="PP" if x["pp"] else "SH" if x["sh"] else "EV")
        _goal_people(db, event, x)
    db.db.execute("UPDATE games SET detail = 'official' WHERE id = ?", (game,))


def _goal_people(db, event, goal) -> None:
    """The feed drops blank ids and blank names separately, so a name is used only when the two lists line up."""
    ids = [ref for ref in goal["player_ids"] if ref]
    named = [who for who in (goal["scorer"], *goal["assists"]) if who]
    roles = ("scorer", "assist1", "assist2")
    if len(ids) == len(named):
        names = [f"{who.get('first') or ''} {who.get('last') or ''}".strip() for who in named]
    else:
        names = [None] * len(ids)
        if goal["scorer"] and len(ids) < len(named):
            return   # an id is missing and nothing says whose: the first one left may be an assist's
    if not goal["scorer"] and len(ids) < len(roles):   # three ids fill all three places
        roles = roles[1:]
    for role, ref, name in zip(roles, ids, names):
        db.cast(event, role, db.person("grayjay", ref, name))


def _standings(db, state, season) -> None:
    if not state.get("standings_fetched_at"):
        return
    at = int(state["standings_fetched_at"])
    for division in state.get("divisions", []):
        for s in division["standings"]:
            db.put("standings", ("source", "league", "team", "as_of"), source="ccmhat", league=division["name"],
                   team=db.team("ccmhat", season, s["team_id"], s["team"]), as_of=at,
                   **{k: s[k] for k in ("gp", "w", "l", "t", "otl", "pts", "gf", "ga")})

"""The MHL: watch-rams' HockeyTech cache snapshots, the Game TV board's league table, and last season's box scores."""

from __future__ import annotations

import collections
import json
import re
import time
from datetime import datetime
from pathlib import Path

from hockey_db.clocks import HALIFAX, halifax, num, seconds
from hockey_db.queries import AHEAD_S, TABLE_STALE_S

KINDS = ("schedule", "scorebar", "game-summary")
BOXES = "games-2025-26-rerun/Games/*/data/game_metadata.json"
DIVISION = "Junior A"
LISTS = {"schedule": "game_id", "scorebar": "ID"}   # the rows of each listing and the key naming the game
TABLE_SCHEMA = "hockey_mhl_standings/v1"
TABLE_FILE = "mhl/standings-mhl.json"
MHL_TEAMS = 12   # a table with fewer is not the whole league
NUMBERS = ("gp", "w", "l", "otl", "sol", "pts", "gf", "ga")


# --- collect ------------------------------------------------------------------

def collect(archive, origins) -> dict:
    """Copy the snapshots, then the old box scores.

    A listing keeps every game it has ever shown, and a final game summary is not replaced by an unfinished one."""
    counts = {"saved": 0, "unchanged": 0, "kept": 0, "skipped": 0, "box": 0}
    for kind in KINDS:
        for path in sorted(Path(origins.mhl_cache).glob(f"{kind}-mhl-*.json")):
            data = path.read_bytes()
            new = _snapshot(kind, data)
            name = f"mhl/{path.name}"
            old = archive.folder / name
            if new is None:
                counts["skipped"] += 1
            elif kind in LISTS:
                saved = archive.put_json(name, _merged(kind, data, old.read_bytes() if old.exists() else None))
                counts["saved" if saved else "unchanged"] += 1
            elif old.exists() and _would_lose(_snapshot(kind, old.read_bytes()), new):
                counts["kept"] += 1
            else:
                counts["saved" if archive.put(name, data) else "unchanged"] += 1
    if (board := getattr(origins, "mhl_standings", None)) is not None:
        counts["standings"] = _collect_table(archive, Path(board))
    rams = Path(origins.rams_archive)
    if not rams.is_dir():
        return counts | {"rams_archive": "not mounted"}
    boxes = {}
    for path in sorted(rams.glob(BOXES)):
        data = path.read_bytes()
        try:
            game = int(json.loads(data)["box_score"]["_amherst_display"]["game_id"])
        except (ValueError, KeyError, TypeError):
            counts["skipped"] += 1
            continue
        boxes[game] = data
    for game, data in sorted(boxes.items()):
        counts["box"] += archive.put(f"mhl/box-2025-26/{game}.json", data)
    return counts


def _collect_table(archive, board):
    """Keep the board's league table, unless it is bad: then the saved copy stays and the feed counts as failed."""
    if not board.is_file():
        return {"failed": "the standings file is not there"}
    try:
        table = _from_board(json.loads(board.read_bytes()))
        as_of = _checked(table)
    except Exception as error:   # any shape at all can be in another project's file
        return {"failed": f"bad standings file ({type(error).__name__})"}
    if not -AHEAD_S <= time.time() - as_of <= TABLE_STALE_S:
        return {"failed": "the league table is too old or dated ahead"}
    try:
        saved = _checked(archive.read_json(TABLE_FILE))
    except Exception:
        saved = None   # nothing saved, or nothing worth keeping
    if saved is not None and as_of < saved <= time.time() + AHEAD_S:   # a copy dated ahead blocks nothing
        return {"failed": "older than the saved copy"}
    return 1 if archive.put_json(TABLE_FILE, table) else 0


def _from_board(board) -> dict:
    """The league table in the Game TV board's board.json, dated by when the board fetched it, not rebuilt it."""
    rows = [{"team_id": row["team_id"], "team": row["team"], "division": division["name"],
             "division_rank": row["rank"], **{k: row[k] for k in NUMBERS}}
            for division in board["standings"]["divisions"] for row in division["rows"]]
    return {"schema": TABLE_SCHEMA, "generated_at": board["source_fetched_at"]["teams_overall"],
            "season": board["season"], "rows": rows}


def _checked(table) -> int:
    """When the table was fetched. Raises unless every row of a whole league is there and well formed."""
    years = re.fullmatch(r"(\d{4})-(\d{2})", table["season"])
    if table["schema"] != TABLE_SCHEMA or not years or (int(years[1]) + 1) % 100 != int(years[2]):
        raise ValueError("not a league table")
    fetched = datetime.fromisoformat(table["generated_at"].replace("Z", "+00:00"))
    if fetched.tzinfo is None:
        raise ValueError("a time with no zone")
    rows = table["rows"]
    for row in rows:
        for key in ("team_id", "division_rank", *NUMBERS):
            if type(row[key]) is not int or not 0 <= row[key] <= 10_000:
                raise ValueError("not a count")
        for key in ("team", "division"):
            if not row[key].strip() or not row[key].isprintable():
                raise ValueError("not a name")
    if len(rows) < MHL_TEAMS or any(len({row[key] for row in rows}) != len(rows) for key in ("team_id", "team")):
        raise ValueError("not a whole league")
    return int(fetched.timestamp())


def _snapshot(kind, data):
    """The snapshot's content, or None when it is not the kind of reply its name says."""
    try:
        payload = json.loads(data)["payload"]
        if kind == "game-summary":
            payload["details"]["id"]
            return payload
        rows = payload["SiteKit"][kind.capitalize()]
        for row in rows:
            row[LISTS[kind]], row.get
        return rows
    except (ValueError, KeyError, TypeError, AttributeError):
        return None


def _fetched_at(document) -> int:
    return int(document.get("meta", {}).get("fetched_at") or 0)


def _merged(kind, data, saved) -> dict:
    """The new listing, plus the saved rows it no longer lists. Each row says when it was last fetched.

    The scorebar only covers a few days, so a game leaving it means nothing. An unplayed game that leaves the
    schedule is off."""
    document = json.loads(data)
    rows = document["payload"]["SiteKit"][kind.capitalize()]
    for row in rows:
        row["_fetched_at"] = _fetched_at(document)
    if saved is not None and _snapshot(kind, saved) is not None:
        old = json.loads(saved)
        listed = {str(row[LISTS[kind]]) for row in rows}
        whole = kind == "schedule" and bool(rows)
        for row in old["payload"]["SiteKit"][kind.capitalize()]:
            if str(row[LISTS[kind]]) in listed:
                continue
            kept = {**row, "_fetched_at": row.get("_fetched_at", _fetched_at(old))}
            if whole and row.get("final") != "1" and not row.get("_gone"):
                kept |= {"_gone": True, "_fetched_at": _fetched_at(document)}
            rows.append(kept)
    return document


def _would_lose(old, new) -> bool:
    return old is not None and _is_final(old) and not _is_final(new)


def _is_final(summary) -> bool:
    details = summary["details"]
    return str(details.get("final")) == "1" or "Final" in str(details.get("status"))


# --- load ---------------------------------------------------------------------

def load(db, archive) -> None:
    """Games from the schedules and scorebar, then detail from the game summaries and the old box scores."""
    listed = []
    for kind, convert in (("schedule", _from_schedule), ("scorebar", _from_scorebar)):
        for path in archive.files(f"mhl/{kind}-mhl-*.json"):
            document = _read(db, archive, path, kind)
            listed += [convert(x) | {"fetched_at": x.get("_fetched_at", _fetched_at(document))}
                       for x in document["payload"]["SiteKit"][kind.capitalize()]]
    # The newest facts win whatever file holds them, but an old 'not played' must never undo a final.
    listed.sort(key=lambda row: (row["final"], row["fetched_at"]))
    for row in listed:
        _listing(db, row)
    for path in archive.files("mhl/game-summary-mhl-*.json"):
        _summary(db, _read(db, archive, path, "game-summary")["payload"])
    for path in archive.files("mhl/box-2025-26/*.json"):
        _box(db, db.read(archive, path, "mhl", "box-2025-26"))
    for path in archive.files(TABLE_FILE):
        _standings(db, archive, path)


def _read(db, archive, path, kind):
    return db.read(archive, path, "mhl", kind, _fetched_at(json.loads(path.read_bytes())) or None)


def _season(day) -> str:
    first = day.year if day.month >= 8 else day.year - 1
    return f"{first}-{(first + 1) % 100:02d}"


def _from_schedule(x) -> dict:
    notes = str(x.get("schedule_notes") or "").lower()
    playoff = any(word in notes for word in ("playoff", "best of", "semi-final", "quarter-final"))
    final = x["final"] == "1"
    return {"ref": x["game_id"], "start": x["GameDateISO8601"], "home": (x["home_team"], x["home_team_name"]),
            "away": (x["visiting_team"], x["visiting_team_name"]), "final": final,
            "home_score": x["home_goal_count"], "away_score": x["visiting_goal_count"], "venue": x["venue_name"],
            "attendance": x["attendance"], "class": "playoff" if playoff else "regular", "gone": x.get("_gone"),
            "decision": ("SO" if x["shootout"] == "1" else "OT" if x["overtime"] != "0" else "REG")
            if final and x["venue_name"] else None}


def _from_scorebar(x) -> dict:
    final = x["GameStatus"] == "4"
    return {"ref": x["ID"], "start": x["GameDateISO8601"], "home": (x["HomeID"], x["HomeLongName"]),
            "away": (x["VisitorID"], x["VisitorLongName"]), "final": final,
            "home_score": x["HomeGoals"], "away_score": x["VisitorGoals"], "venue": None, "attendance": None,
            "class": None, "decision": _decision(x.get("GameStatusStringLong")) if final else None}


def _decision(status) -> str | None:
    """'Final', 'Final SO', 'Final 1st OT' or 'Final OT1'; anything else says nothing."""
    match = re.fullmatch(r"Final(?: (SO)| (OT[1-9]?|[1-9](?:st|nd|rd|th) OT))?", str(status))
    if match is None:
        return None
    return "SO" if match[1] else "OT" if match[2] else "REG"


def _listing(db, row) -> None:
    ref, (home, home_name), (away, away_name) = row["ref"], row["home"], row["away"]
    if not num(home) or not num(away) or home == away or db.elsewhere("mhl", ref):
        return   # a playoff game whose teams are not yet known is listed with team 0
    game = f"mhl:{ref}"
    start = datetime.fromisoformat(row["start"])
    season = _season(start.astimezone(HALIFAX))
    final = row["final"]
    known = db.one("SELECT class FROM games WHERE id = ?", game)
    db.put("games", ("id",), id=game, season=season, league="MHL", **{"class": row["class"] or known or "regular"},
           starts_at=int(start.timestamp()), venue=row["venue"],
           home=db.team("mhl", season, home, home_name, DIVISION),
           away=db.team("mhl", season, away, away_name, DIVISION),
           status="final" if final else "cancelled" if row.get("gone") else "scheduled",
           home_score=num(row["home_score"]) if final else None, away_score=num(row["away_score"]) if final else None,
           decision=row["decision"], period_s=1200, period_s_from="league", attendance=num(row["attendance"]) or None)
    db.ref("mhl", ref, game)


def _summary(db, p) -> None:
    ref = p["details"]["id"]
    game = f"mhl:{ref}"
    season = db.one("SELECT season FROM games WHERE id = ?", game)
    if season is None or db.elsewhere("mhl", ref):
        return   # no schedule or scorebar lists it, or a person said it is another game

    def team(info):
        return db.team("mhl", season, info["id"], info.get("name") or info["city"], DIVISION)

    # 'Final', 'Final OT1', 'Final SO'; the schedule calls a shootout overtime
    status = p["details"]["status"]
    decision = "SO" if "SO" in status.split() else "OT" if " OT" in status or len(p["periods"]) > 3 else "REG"
    final = _is_final(p)
    db.db.execute("UPDATE games SET detail = 'official', attendance = COALESCE(?, attendance),"
                  " decision = COALESCE(?, decision) WHERE id = ?",
                  (num(p["details"]["attendance"]) or None, decision if final else None, game))
    if final:   # the schedule can still say 'unofficial'
        db.db.execute("UPDATE games SET status = 'final', home_score = COALESCE(home_score, ?),"
                      " away_score = COALESCE(away_score, ?) WHERE id = ?",
                      (p["homeTeam"]["stats"]["goals"], p["visitingTeam"]["stats"]["goals"], game))
    for n, period in enumerate(p["periods"], 1):
        s = period["stats"]
        db.put("periods", ("game", "period"), game=game, period=n,
               home_goals=int(s["homeGoals"]), away_goals=int(s["visitingGoals"]),
               home_shots=int(s["homeShots"]), away_shots=int(s["visitingShots"]))
        for g in period["goals"]:
            event, q = f"{game}:goal:{g['game_goal_id']}", g["properties"]
            db.put("events", ("id",), id=event, game=game, kind="goal", team=team(g["team"]), period=n,
                   clock_s=seconds(g["time"]), clock_dir="up", elapsed_s=seconds(g["time"]), source="mhl",
                   empty_net=int(q["isEmptyNet"]),
                   strength="PP" if q["isPowerPlay"] == "1" else "SH" if q["isShortHanded"] == "1" else "EV")
            for role, who in zip(("scorer", "assist1", "assist2"), [g["scoredBy"], *g["assists"]]):
                db.cast(event, role, _person(db, who))
        for x in period["penalties"]:
            event = f"{game}:penalty:{x['game_penalty_id']}"
            db.put("events", ("id",), id=event, game=game, kind="penalty", team=team(x["againstTeam"]), period=n,
                   clock_s=seconds(x["time"]), clock_dir="up", elapsed_s=seconds(x["time"]), source="mhl",
                   minutes=x["minutes"], infraction=x["description"], strength="PP" if x["isPowerPlay"] else None)
            for role, who in (("penalized", x["takenBy"]), ("served_by", x["servedBy"])):
                db.cast(event, role, _person(db, who))
    for side in (p["homeTeam"], p["visitingTeam"]):
        for row in side["skaters"] + side["goalies"]:
            s, net = row["stats"], "goalsAgainst" in row["stats"]
            person = _person(db, row["info"])
            if person is None:
                continue
            db.put("appearances", ("game", "person"), game=game, person=person, team=team(side["info"]),
                   number=num(row["info"]["jerseyNumber"]), position=row["info"]["position"],
                   goals=s["goals"], assists=s["assists"], pim=s["penaltyMinutes"],
                   goals_against=s["goalsAgainst"] if net else None, saves=s["saves"] if net else None,
                   seconds=seconds(s["timeOnIce"]) if net and s.get("timeOnIce") else None)


def _person(db, who) -> int | None:
    if not who or not who.get("id"):
        return None
    return db.person("mhl", who["id"], f"{who['firstName']} {who['lastName']}".strip())


def _box(db, value) -> None:
    """A saved playoff box score. It names teams, not their ids, and does not say which side a player was on."""
    info, box = value["game_info"], value["box_score"]["_amherst_display"]
    summary = value["box_score"]["SiteKit"]["Gamesummary"]
    ref = box["game_id"]
    game = f"mhl:{ref}"
    if db.elsewhere("mhl", ref):
        return
    known = db.db.execute("SELECT home, away, detail FROM games WHERE id = ?", (game,)).fetchone()
    if known and known["detail"] == "official":
        return   # the league's own game summary is already in; these goals would be counted twice
    day = datetime.fromisoformat(info["date"])
    season = _season(day)
    names = (info["home_team"], info["away_team"])
    if known:
        ids = dict(zip(names, (known["home"], known["away"])))
    else:
        ids = {name: db.team("mhl", season, name, name, DIVISION) for name in names}
    score = collections.Counter(g["team"] for g in summary["goals"])
    db.put("games", ("id",), id=game, season=season, league="MHL", **{"class": "playoff"},
           starts_at=None if known else halifax(info["date"], "19:00:00"), home=ids[names[0]], away=ids[names[1]],
           status="final", home_score=score[names[0]], away_score=score[names[1]],
           period_s=1200, period_s_from="league", detail="official")
    db.ref("mhl", ref, game)
    for n, g in enumerate(summary["goals"], 1):   # no power-play flag here, and scorers have no id
        db.put("events", ("id",), id=f"{game}:goal:{n}", game=game, kind="goal", team=ids[g["team"]],
               period=int(g["period"]), clock_s=seconds(g["time"]), clock_dir="up", elapsed_s=seconds(g["time"]),
               source="mhl")
    for key, s in box["player_stats"].items():
        player = key.removeprefix("mhl-")
        db.put("appearances", ("game", "person"), game=game, person=db.person("mhl", player, f"#{player}"),
               position=s["position"], goals=s.get("goals", 0), assists=s.get("assists", 0),
               pim=s.get("penalty_minutes", 0), goals_against=num(s.get("goals_against")), saves=num(s.get("saves")))


def _standings(db, archive, path) -> None:
    """The saved league table. A bad copy is passed over, so it can never stop a rebuild."""
    try:
        as_of = _checked(json.loads(path.read_bytes()))
    except Exception:
        return
    table = db.read(archive, path, "mhl", "standings", as_of)
    season = table["season"]
    for row in table["rows"]:
        team = db.team("mhl", season, row["team_id"], row["team"], DIVISION)
        db.put("standings", ("source", "league", "team", "as_of"),
               source="mhl", league="MHL", team=team, as_of=as_of, gp=row["gp"], w=row["w"], l=row["l"], t=0,
               otl=row["otl"] + row["sol"], pts=row["pts"], gf=row["gf"], ga=row["ga"],
               division=row["division"], division_rank=row["division_rank"])

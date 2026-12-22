"""The MHL: watch-rams' HockeyTech cache snapshots, and last season's playoff box scores."""

from __future__ import annotations

import collections
import json
from datetime import datetime
from pathlib import Path

from hockey_db.clocks import HALIFAX, halifax, num, seconds

KINDS = ("schedule", "scorebar", "game-summary")
BOXES = "games-2025-26-rerun/Games/*/data/game_metadata.json"
DIVISION = "Junior A"


# --- collect ------------------------------------------------------------------

def collect(archive, origins) -> dict:
    """Copy the snapshots, keeping a fuller saved copy over an emptier new one, then the old box scores."""
    counts = {"saved": 0, "unchanged": 0, "kept": 0, "skipped": 0, "box": 0}
    for kind in KINDS:
        for path in sorted(Path(origins.mhl_cache).glob(f"{kind}-mhl-*.json")):
            data = path.read_bytes()
            new = _snapshot(kind, data)
            name = f"mhl/{path.name}"
            old = archive.folder / name
            if new is None:
                counts["skipped"] += 1
            elif old.exists() and _would_lose(kind, _snapshot(kind, old.read_bytes()), new):
                counts["kept"] += 1
            else:
                counts["saved" if archive.put(name, data) else "unchanged"] += 1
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


def _snapshot(kind, data):
    """The snapshot's content, or None when it is not the kind of reply its name says."""
    try:
        payload = json.loads(data)["payload"]
        if kind == "game-summary":
            payload["details"]["id"]
            return payload
        return payload["SiteKit"][kind.capitalize()]
    except (ValueError, KeyError, TypeError):
        return None


def _would_lose(kind, old, new) -> bool:
    if old is None:
        return False
    if kind == "schedule":
        return bool(old) and not new
    if kind == "game-summary":
        return _is_final(old) and not _is_final(new)
    return False


def _is_final(summary) -> bool:
    details = summary["details"]
    return str(details.get("final")) == "1" or "Final" in str(details.get("status"))


# --- load ---------------------------------------------------------------------

def load(db, archive) -> None:
    """Games from the schedules and scorebar, then detail from the game summaries and the old box scores."""
    listed = []
    for path in archive.files("mhl/schedule-mhl-*.json"):
        listed += [_from_schedule(x) for x in _read(db, archive, path, "schedule")["SiteKit"]["Schedule"]]
    for path in archive.files("mhl/scorebar-mhl-*.json"):
        listed += [_from_scorebar(x) for x in _read(db, archive, path, "scorebar")["SiteKit"]["Scorebar"]]
    listed.sort(key=lambda row: row["final"])   # an old listing still saying 'not played' must not undo a final
    for row in listed:
        _listing(db, row)
    for path in archive.files("mhl/game-summary-mhl-*.json"):
        _summary(db, _read(db, archive, path, "game-summary"))
    for path in archive.files("mhl/box-2025-26/*.json"):
        _box(db, db.read(archive, path, "mhl", "box-2025-26"))


def _read(db, archive, path, kind):
    fetched = json.loads(path.read_bytes()).get("meta", {}).get("fetched_at")
    return db.read(archive, path, "mhl", kind, int(fetched) if fetched else None)["payload"]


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
            "attendance": x["attendance"], "class": "playoff" if playoff else "regular",
            "decision": ("SO" if x["shootout"] == "1" else "OT" if x["overtime"] != "0" else "REG")
            if final and x["venue_name"] else None}


def _from_scorebar(x) -> dict:
    return {"ref": x["ID"], "start": x["GameDateISO8601"], "home": (x["HomeID"], x["HomeLongName"]),
            "away": (x["VisitorID"], x["VisitorLongName"]), "final": x["GameStatus"] == "4",
            "home_score": x["HomeGoals"], "away_score": x["VisitorGoals"], "venue": None, "attendance": None,
            "class": None, "decision": None}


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
           status="final" if final else "scheduled",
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

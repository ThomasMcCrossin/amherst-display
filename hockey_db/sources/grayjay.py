"""The GrayJay league site (ccmha.grayjayleagues.com): schedule snapshots, results runs and a one-off browser capture.

People ids are source 'grayjay' (the tournament site shares them); teams and games are source 'ccmha'.
"""

from __future__ import annotations

import base64
import json
import re
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit

from hockey_db.archive import Archive
from hockey_db.clocks import HALIFAX, halifax, instant, into_period, num, seconds, utc
from hockey_db.store import UNKNOWN, Db

SCHEDULE_SCHEMA = "grayjay_snapshot/v1"
RESULTS_SCHEMA = "grayjay_results/v1"
SCHEDULE_KEEP = ("schema", "captured_at", "captured_at_epoch", "window_start", "window_end", "complete", "games")
SITE = "ccmha.grayjayleagues.com"
MAIN_FEED = "grayjay_ccmha_main"   # the league's own schedule; other feeds reuse its game ids
PERIOD_LENGTHS = (600, 720, 900, 1200)

# The seed's replies, in the order they are applied: games before anything that hangs on them.
SEED_PATHS = (
    ("schedule", r"/api/games/(?:past|upcoming)(?:/.*)?"),
    ("game", r"/api/games/(\d+)/?"),
    ("results", r"/api/games/results(?:/.*)?"),
    ("goals", r"/api/games/goals/(\d+)/?"),
    ("penalties", r"/api/games/penalties/(\d+)/?"),
    ("stats", r"/api/games/goals/stats/(\d+)/(\d+)/?"),
    ("roster", r"/api/season/roster/(\d+)/?"),
    ("standings", r"/api/league/standings/?"),
)


# --- collect ------------------------------------------------------------------

def _document(data: bytes, schema: str) -> dict | None:
    """The file's content, or None when it is not a whole file of this schema."""
    try:
        value = json.loads(data)
        if value["schema"] != schema:
            return None
        int(value["captured_at_epoch"])
    except (ValueError, KeyError, TypeError):
        return None
    return value


def collect(archive: Archive, origins) -> dict:
    """Copy new schedule captures and results runs into the archive. Returns counts only."""
    done = {"schedules": 0, "results": 0, "raw": 0, "unreadable": 0}
    snapshots = [*sorted(origins.grayjay_schedule.glob("*/snapshot.json")), origins.grayjay_snapshot]
    for path in snapshots:
        if not path.is_file():
            continue
        value = _document(path.read_bytes(), SCHEDULE_SCHEMA)
        if value is None:
            done["unreadable"] += 1
            continue
        name = f"grayjay/schedule/{int(value['captured_at_epoch'])}.json"
        # A capture never changes, so the first copy of it stands.
        if not (archive.folder / name).exists():
            done["schedules"] += archive.put_json(name, {k: value[k] for k in SCHEDULE_KEEP if k in value})
    for run in sorted(origins.grayjay_results.glob("*/*")):
        where = f"grayjay/results/{run.parent.name}/{run.name}"
        results = run / "results.json"
        if results.is_file():
            data = results.read_bytes()
            if _document(data, RESULTS_SCHEMA) is None:
                done["unreadable"] += 1
            else:
                done["results"] += archive.put(f"{where}/results.json", data)
        for raw in sorted(run.glob("raw/*")):
            if raw.is_file():
                done["raw"] += archive.put(f"{where}/raw/{raw.name}", raw.read_bytes())
    if done["unreadable"]:
        done["failed"] = "some GrayJay files could not be read"
    return done


# --- games --------------------------------------------------------------------

def _season(day: str) -> str:
    year, month = int(day[:4]), int(day[5:7])
    first = year if month >= 8 else year - 1
    return f"{first}-{(first + 1) % 100:02d}"


def _hidden(row: dict, key: str = "team_sys_admin_hide_team") -> bool:
    return str(row.get(key)) == "1"


def _known(db: Db, game: str) -> dict:
    row = db.db.execute("SELECT * FROM games WHERE id = ?", (game,)).fetchone()
    return dict(row) if row else {}


def _put_game(db: Db, game: str, **facts) -> None:
    """Newer facts over older ones; a missing one erases nothing. The whole row is checked, so it is merged first."""
    merged = {**_known(db, game), **{k: v for k, v in facts.items() if v is not None}}
    merged.pop("id", None)
    merged.setdefault("league", UNKNOWN)
    merged.setdefault("class", "unknown")
    db.put("games", ("id",), id=game, **{k: v for k, v in merged.items() if v is not None and k != "detail"})


def _schedule_game(db: Db, x: dict) -> None:
    """One row of a schedule or game page. team_a is away, team_b is home."""
    if not all(x.get(k) for k in ("game_id", "team_a_id", "team_b_id", "game_date")):
        return
    if db.elsewhere("ccmha", x["game_id"]):
        return
    game = f"ccmha:{x['game_id']}"
    known = _known(db, game)
    season = known.get("season") or _season(x["game_date"])
    away, home = (db.team("ccmha", season, x[f"team_{s}_id"], x.get(f"team_{s}_name") or UNKNOWN,
                          x.get("league_name") or UNKNOWN, hide=_hidden(x, f"team_{s}_team_sys_admin_hide_team"))
                  for s in "ab")
    if away == home:
        return
    kind = (x.get("subseason_name") or "").lower()
    kind = "regular" if "regular" in kind else "playoff" if "playoff" in kind else "exhibition" if kind else None
    locked = str(x.get("game_locked")) == "1"
    forfeit = locked and bool(num(x.get("game_forfeit")))
    scored = x.get("goals_a") not in (None, "") and x.get("goals_b") not in (None, "")
    final = locked and (scored or forfeit)
    tba = num(x.get("game_date_tba")) == 1   # its '00:00:00' is a placeholder
    start = None if tba else x.get("game_start_time")
    _put_game(db, game, season=season, league=x.get("league_name"), **{"class": kind},
              starts_at=halifax(x["game_date"], start) if start else None,
              venue=x.get("venue_name"), home=home, away=away,
              status="final" if final else known.get("status", "scheduled"),
              home_score=num(x["goals_b"]) if final and scored else None,
              away_score=num(x["goals_a"]) if final and scored else None,
              decision="FORFEIT" if forfeit else None)
    if tba:
        db.db.execute("UPDATE games SET starts_at = NULL WHERE id = ?", (game,))
    if final and scored and x.get("game_forfeit") is not None and not forfeit:
        _withdraw_forfeit(db, game)
    db.ref("ccmha", x["game_id"], game)


def _withdraw_forfeit(db: Db, game: str) -> None:
    """A later final says it was played after all. Only for a game that has its score."""
    db.db.execute("UPDATE games SET decision = NULL WHERE id = ? AND decision = 'FORFEIT'", (game,))


def _header(rows: list[dict]) -> dict:
    """A results-list pair of team rows in the shape the results file uses for a game."""
    away, home = sorted(rows, key=lambda row: int(row["team_order"]))
    teams = []
    for side, row in (("away", away), ("home", home)):
        score = row.get("team_score")
        periods = {k: num(row.get(f"period_{k}_goals")) or 0 for k in ("1", "2", "3", "ot", "so")}
        teams.append({"side": side, "team_id": row.get("team_id"), "name": row.get("team_name"),
                      "score": num(row.get("total_goals") if score is None else score), "periods": periods})
    return {"game_id": away["game_id"], "date": away["game_date"], "start_time": away.get("game_start_time"),
            "league": away.get("league_name"), "teams": teams, "rows": rows,
            "forfeit": any(num(row.get("game_forfeit")) for row in (away, home))}


def _final_game(db: Db, entry: dict) -> str | None:
    """The score, line score and decision of a final. Returns the game, or None when it is not loaded."""
    if db.elsewhere("ccmha", entry["game_id"]):
        return None
    game = f"ccmha:{entry['game_id']}"
    known = _known(db, game)
    season = known.get("season") or _season(entry["date"])
    hidden = [str(row.get("team_id")) for row in entry.get("rows") or [] if _hidden(row)]
    sides, teams = {}, {}
    for t in entry["teams"]:
        # An outside team can be a bare name with no id.
        ref = t.get("team_id") or (f"name:{t['name'].casefold()}" if t.get("name") else None)
        sides[t["side"]] = t
        if t.get("team_id") is None and known:
            teams[t["side"]] = known[t["side"]]
        elif ref is not None:
            teams[t["side"]] = db.team("ccmha", season, ref, t.get("name") or UNKNOWN, entry.get("league") or UNKNOWN,
                                       hide=str(ref) in hidden)
    if len(teams) != 2 or teams["home"] == teams["away"]:
        return None
    home, away = sides["home"], sides["away"]
    scored = home.get("score") is not None and away.get("score") is not None
    forfeit = bool(entry.get("forfeit"))
    final = scored or forfeit
    start = entry.get("start_time")
    _put_game(db, game, season=season, league=entry.get("league"),
              starts_at=halifax(entry["date"], start) if start else None, home=teams["home"], away=teams["away"],
              status="final" if final else known.get("status", "scheduled"),
              home_score=home["score"] if scored else None, away_score=away["score"] if scored else None,
              decision="FORFEIT" if forfeit else None)
    db.ref("ccmha", entry["game_id"], game)
    if scored and not forfeit:
        _withdraw_forfeit(db, game)
    if final:
        _line_score(db, game, home, away, forfeit)
    return game


def _line_score(db: Db, game: str, home: dict, away: dict, forfeit: bool) -> None:
    h, a = home.get("periods") or {}, away.get("periods") or {}
    goals = {k: (num(h.get(k)) or 0, num(a.get(k)) or 0) for k in ("1", "2", "3", "ot", "so")}
    # All zeros beside a score that is not 0-0 means the periods were never entered.
    has = bool(h and a) and (any(map(any, goals.values()))
                             or (not forfeit and home.get("score") == 0 and away.get("score") == 0))
    decision = "FORFEIT" if forfeit else None
    if has and not forfeit:
        decision = "SO" if any(goals["so"]) else "OT" if any(goals["ot"]) else "REG"
    if decision is None:
        return
    db.db.execute("UPDATE games SET decision = ? WHERE id = ?", (decision, game))
    db.db.execute("DELETE FROM periods WHERE game = ?", (game,))
    if has:
        for period, key in enumerate(("1", "2", "3", "ot"), 1):
            if period <= 3 or any(goals[key]):
                db.put("periods", ("game", "period"), game=game, period=period,
                       home_goals=goals[key][0], away_goals=goals[key][1])


# --- events and people --------------------------------------------------------

def _person(db: Db, row: dict, ref_key: str, prefix: str | None) -> int | None:
    """Nobody when the id is blank, as it is for a hidden team, or 0."""
    ref = row.get(ref_key)
    if ref in (None, "", 0, "0"):
        return None
    name = " ".join(str(row.get(f"{prefix}{part}_name") or "") for part in ("first", "last")).strip() if prefix else ""
    return db.person("grayjay", ref, name or None)


def _team(db: Db, season: str, row: dict, key: str) -> str | None:
    if row.get(key) in (None, ""):
        return None
    return db.team("ccmha", season, row[key], hide=_hidden(row))


def _events(db: Db, game: str, kind: str, rows: list[dict]) -> None:
    """All of a game's goals, or all its penalties: they replace what an earlier file gave."""
    season = _known(db, game)["season"]
    db.db.execute("DELETE FROM events WHERE game = ? AND kind = ? AND source = 'ccmha'", (game, kind))
    for row in rows:
        prefix = f"game_{kind}_"
        team = _team(db, season, row, f"{prefix}team_id")
        period = num(row.get(f"{prefix}period"))
        if num(row.get(f"{prefix}disabled")) or (kind == "goal" and num(row.get("game_goal_shoot_out"))):
            continue
        if period is None:
            continue
        event = f"{game}:{kind}:{row[f'{prefix}id']}"
        created = row.get(f"{prefix}created")
        facts = {"id": event, "game": game, "kind": kind, "team": team, "period": period, "clock_dir": "down",
                 "source": "ccmha", "entered_at": utc(created) if created else None}
        if kind == "goal":
            minute, second = num(row.get("game_goal_time_min")), num(row.get("game_goal_time_sec"))
            facts |= {"clock_s": None if minute is None else minute * 60 + (second or 0),
                      "empty_net": num(row.get("game_goal_empty_net")),
                      "strength": "PP" if num(row.get("game_goal_power_play"))
                      else "SH" if num(row.get("game_goal_short_handed")) else "EV"}
        else:
            facts |= {"clock_s": seconds(row.get("game_penalty_time") or None),
                      "minutes": num(row.get("game_penalty_minutes")), "infraction": row.get("penalty_name")}
        db.put("events", ("id",), **facts)
        if kind == "goal":
            db.cast(event, "scorer", _person(db, row, "game_goal_player_id", "goal_player_"))
            db.cast(event, "assist1", _person(db, row, "game_goal_assist_1_id", "goal_assist_1_player_"))
            db.cast(event, "assist2", _person(db, row, "game_goal_assist_2_id", "goal_assist_2_player_"))
            goalie = _person(db, row, "game_goal_goalie_id", None)
            if team:
                db.cast(event, "goalie", goalie, db.other_team(game, team))
        else:
            db.cast(event, "penalized", _person(db, row, "game_penalty_player_id", "goal_player_"))
            db.cast(event, "served_by", _person(db, row, "game_penalty_served_by_id", "served_by_player_"))
    if kind == "goal":
        db.db.execute("UPDATE games SET detail = 'official' WHERE id = ?", (game,))


def _appearances(db: Db, game: str, teams: list, players: list[dict], goalies: list[dict]) -> None:
    """The game sheets of ``teams``, each replacing what was read of that team before."""
    season = _known(db, game)["season"]
    for ref in teams:
        db.db.execute("DELETE FROM appearances WHERE game = ? AND team = ?",
                      (game, db.team("ccmha", season, ref)))
    sheet: dict[tuple, dict] = {}
    for row in players:
        sheet[(str(row.get("team_id")), str(row.get("player_id")))] = {"player": row, "goalie": None}
    for row in goalies:
        key = (str(row.get("team_id")), str(row.get("player_id")))
        sheet.setdefault(key, {"player": None, "goalie": None})["goalie"] = row
    for found in sheet.values():
        player, goalie = found["player"], found["goalie"]
        row = player or goalie
        person = _person(db, row, "player_id", "player_" if player else "goal_player_")
        if person is None:
            continue
        minutes = goalie.get("minutes_played") if goalie else None
        db.put("appearances", ("game", "person"), game=game, person=person, team=_team(db, season, row, "team_id"),
               number=num(row.get("team_season_player_number" if player else "goal_player_number")),
               position=row.get("position_short_name"), goals=num(row.get("goals")) or 0,
               assists=num(row.get("assists")) or 0, pim=num(row.get("pims")) or 0,
               goals_against=num(goalie.get("goals_against")) if goalie else None,
               seconds=None if minutes in (None, "") else int(float(minutes) * 60))


# --- standings and rosters ----------------------------------------------------

def _standings(db: Db, league: str, as_of: int, rows: list[dict]) -> None:
    season = _season(datetime.fromtimestamp(as_of, HALIFAX).date().isoformat())
    for s in rows:
        team = db.team("ccmha", season, s["team_id"], s.get("team_name") or UNKNOWN,
                       UNKNOWN if league == "unknown" else league, hide=_hidden(s))
        n = {k: num(s.get(k)) or 0 for k in ("gp", "w", "l", "t", "otw", "otl", "sow", "sol", "pts", "gf", "ga")}
        db.put("standings", ("source", "league", "team", "as_of"), source="ccmha", league=league, team=team,
               as_of=as_of, gp=n["gp"], w=n["w"] + n["otw"] + n["sow"], l=n["l"], t=n["t"],
               otl=n["otl"] + n["sol"], pts=n["pts"], gf=n["gf"], ga=n["ga"])


def _roster(db: Db, league: str, as_of: int, rows: list[dict]) -> None:
    season = _season(datetime.fromtimestamp(as_of, HALIFAX).date().isoformat())
    for p in rows:
        if p.get("team_id") in (None, ""):
            continue
        team = db.team("ccmha", season, p["team_id"], p.get("team_name") or UNKNOWN,
                       UNKNOWN if league == "unknown" else league, hide=_hidden(p))
        person = _person(db, p, "player_id", "player_")
        if person is not None:
            db.put("rosters", ("team", "person", "as_of"), team=team, person=person,
                   number=num(p.get("team_season_player_number")), position=p.get("position_name"), as_of=as_of)


def _league_of(db: Db, at: int, rows: list[dict]) -> str:
    """A captured roster or standings reply names no league: the games already loaded for its teams do."""
    season = _season(datetime.fromtimestamp(at, HALIFAX).date().isoformat())
    for row in rows:
        league = db.one(
            "SELECT g.league FROM external_teams x JOIN games g ON x.team IN (g.home, g.away) "
            "WHERE x.source = 'ccmha' AND x.season = ? AND x.external_id = ? AND g.league <> ? "
            "ORDER BY g.starts_at, g.id LIMIT 1", season, str(row.get("team_id")), UNKNOWN)
        if league:
            return league
    return "unknown"


# --- load ---------------------------------------------------------------------

def _listed(db: Db, rows: list[dict]) -> set[str]:
    """The games these schedule rows stand for."""
    return {db.elsewhere("ccmha", x["game_id"]) or f"ccmha:{x['game_id']}" for x in rows if x.get("game_id")}


def _load_schedule(db: Db, data: dict, seen: dict) -> None:
    rows = [row for row in data["games"] if row.get("feed") in (None, MAIN_FEED)]
    for row in rows:
        _schedule_game(db, row)
    if (data.get("complete") or {}).get(MAIN_FEED):
        # A whole read of its window: what earlier files listed no longer counts.
        seen["window"] = (data["window_start"], data["window_end"])
        seen["listed"] = _listed(db, rows)
    else:
        seen["listed"] |= _listed(db, rows)


def _load_results(db: Db, data: dict, seen: dict) -> None:
    pending = (data.get("pending") or {}).get("finals") or []   # listed with a score, details not read yet
    seen["finals"] |= {f"ccmha:{entry['game_id']}" for entry in [*pending, *data["finals"]]}
    for entry in pending:
        _final_game(db, entry)
    for entry in data["finals"]:
        game = _final_game(db, entry)
        if game is None:
            continue
        seen["touched"][game] = True
        for part, kind in (("goals", "goal"), ("penalties", "penalty")):
            if entry.get(part) is not None:
                _events(db, game, kind, entry[part])
        teams = [part.removeprefix("stats-") for part in entry["read"] if part.startswith("stats-")]
        if teams:
            _appearances(db, game, teams, entry.get("players") or [], entry.get("goalies") or [])
    for table in data.get("standings") or []:
        _standings(db, table["league"], instant(table["as_of"]), table["rows"])
    for roster in data.get("rosters") or []:
        _roster(db, roster["league"], instant(roster["as_of"]), roster["rows"])


def _seed_reply(reply: dict) -> tuple[int, str, tuple] | None:
    """Where this reply comes in the seed, what it is and the ids in its path."""
    path = urlsplit(reply["path"]).path
    for order, (kind, pattern) in enumerate(SEED_PATHS):
        match = re.fullmatch(pattern, path)
        if match:
            return order, kind, match.groups()
    return None


def _load_seed(db: Db, data: dict, seen: dict) -> None:
    touched = seen["touched"]
    latest = {reply["path"]: reply for reply in data["replies"]}
    found = [(*_seed_reply(reply), reply) for reply in latest.values() if _seed_reply(reply)]
    for _, kind, ids, reply in sorted(found, key=lambda item: item[0]):
        body, at = reply["data"], reply["at"]
        if kind == "schedule":
            found_rows = body.get("games") or body.get("games_and_events") or []
            for row in found_rows:
                _schedule_game(db, row)
            seen["listed"] |= _listed(db, found_rows)
        elif kind == "game":
            _schedule_game(db, body)
            seen["listed"] |= _listed(db, [body])
            if _known(db, f"ccmha:{ids[0]}"):
                touched[f"ccmha:{ids[0]}"] = True
        elif kind == "results":
            for rows in body["results"]:
                if all(str(row.get("game_locked", 1)) == "1" for row in rows):
                    header = _header(rows)
                    seen["finals"].add(f"ccmha:{header['game_id']}")
                    game = _final_game(db, header)
                    if game:
                        touched[game] = True
        elif kind == "roster":
            _roster(db, _league_of(db, at, body), at, body)
        elif kind == "standings":
            _standings(db, _league_of(db, at, body["standings"]), at, body["standings"])
        else:
            game = f"ccmha:{ids[0]}"
            if not _known(db, game) or db.elsewhere("ccmha", ids[0]):
                continue
            touched[game] = True
            if kind == "stats":
                players, goalies = ([{**row, "team_id": int(ids[1])} for row in body[key]]
                                    for key in ("players", "goalies"))
                _appearances(db, game, [ids[1]], players, goalies)
            else:
                _events(db, game, "goal" if kind == "goals" else "penalty", body)


def _finish(db: Db, games: list[str]) -> None:
    """What needs every file first: the period length, event times and a scoreless overtime's line."""
    for game in games:
        known = _known(db, game)
        overtime = db.one("SELECT COUNT(*) FROM events WHERE game = ? AND period > 3", game)
        if overtime and db.one("SELECT COUNT(*) FROM periods WHERE game = ?", game):
            db.db.execute("INSERT INTO periods (game, period, home_goals, away_goals) VALUES (?, 4, 0, 0) "
                          "ON CONFLICT DO NOTHING", (game,))
        if known["decision"] == "REG" or (known["decision"] is None and not overtime):
            most = db.one("SELECT MAX(s) FROM (SELECT SUM(seconds) AS s FROM appearances "
                          "WHERE game = ? AND seconds IS NOT NULL GROUP BY team)", game)
            if most and most / 3 in PERIOD_LENGTHS:
                db.db.execute("UPDATE games SET period_s = ?, period_s_from = 'goalie minutes / 3' WHERE id = ?",
                              (most // 3, game))
        period_s, ot_s = db.db.execute("SELECT period_s, ot_s FROM games WHERE id = ?", (game,)).fetchone()
        for event in db.db.execute("SELECT id, period, clock_s FROM events WHERE game = ? AND source = 'ccmha' "
                                   "ORDER BY id", (game,)).fetchall():
            db.db.execute("UPDATE events SET elapsed_s = ? WHERE id = ?",
                          (into_period(event["period"], event["clock_s"], period_s, ot_s), event["id"]))


def _cancel_gone(db: Db, seen: dict) -> None:
    """A scheduled game the newest whole read of its date no longer lists is off, unless seen again since.

    The window's end is the first day it does not cover, as the scraper writes it."""
    if not seen["window"]:
        return
    first, after = seen["window"]
    for row in db.db.execute("SELECT id, starts_at FROM games WHERE id LIKE 'ccmha:%' AND status = 'scheduled' "
                             "AND starts_at IS NOT NULL ORDER BY id").fetchall():
        day = datetime.fromtimestamp(row["starts_at"], HALIFAX).date().isoformat()
        if first <= day < after and row["id"] not in seen["listed"] and row["id"] not in seen["finals"]:
            db.db.execute("UPDATE games SET status = 'cancelled' WHERE id = ?", (row["id"],))


def load(db: Db, archive: Archive) -> None:
    """Every saved file, oldest capture first, so the newest facts win."""
    loaders = (("seed", "grayjay/seed/*.json", _load_seed),
               ("schedule", "grayjay/schedule/*.json", _load_schedule),
               ("results", "grayjay/results/*/*/results.json", _load_results))
    files = []
    for kind, pattern, loader in loaders:
        for path in archive.files(pattern):
            at = int(json.loads(path.read_bytes())["captured_at_epoch"])
            files.append((at, archive.name(path), path, kind, loader))
    seen = {"touched": {}, "window": None, "listed": set(), "finals": set()}
    for at, _, path, kind, loader in sorted(files, key=lambda item: item[:2]):
        loader(db, db.read(archive, path, "ccmha", kind, at), seen)
    _finish(db, sorted(seen["touched"]))
    _cancel_gone(db, seen)


# --- the one-off seed ---------------------------------------------------------

def _har_replies(har: dict) -> tuple[int, list[dict]]:
    """Only the path, time and data of GrayJay's success answers: a capture also holds cookies."""
    entries = har["log"]["entries"]
    replies = []
    for entry in entries:
        url = urlsplit(entry["request"]["url"])
        path = url.path + (f"?{url.query}" if url.query else "")
        if url.hostname != SITE or not _seed_reply({"path": path}):
            continue
        content = entry["response"]["content"]
        text = content.get("text") or ""
        try:
            if content.get("encoding") == "base64":
                text = base64.b64decode(text).decode()
            answer = json.loads(text)
        except ValueError:
            continue
        if isinstance(answer, dict) and answer.get("status") == "success" and "data" in answer:
            replies.append({"path": path, "at": instant(entry["startedDateTime"]), "data": answer["data"]})
    return instant(entries[0]["startedDateTime"]), replies


def seed_har(args, root: Path, archive: Archive) -> dict:
    """Save the GrayJay replies of one browser capture into the archive."""
    from hockey_db.build import only_writer

    at, replies = _har_replies(json.loads(Path(args.file).read_bytes()))
    if not replies:
        return {"status": "failed", "reason": "no GrayJay replies in the capture"}
    with only_writer(root):
        archive.put_json(f"grayjay/seed/{at}.json", {"captured_at_epoch": at, "replies": replies})
    return {"status": "ok", "replies": len(replies)}


def add_commands(commands) -> None:
    command = commands.add_parser("seed-har", help="save GrayJay's replies from a browser capture (.har), once")
    command.add_argument("file", metavar="FILE")
    command.set_defaults(run=seed_har)

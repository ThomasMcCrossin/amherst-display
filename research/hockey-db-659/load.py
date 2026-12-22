"""Build the disposable candidate-B database from files already saved on cubuntucanteen (my-web-scrapers#659).

The first run reads two recordings of several GB to checksum them (about 3 minutes); later runs take seconds.
Reads only. No network. The output holds real names: it stays in the private work folder, never in git.
"""
import collections
import glob
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

HOME = Path.home()
WORK = Path(os.environ.get("HOCKEY_PROOF_DIR", HOME / ".local/state/my-web-scrapers/hockey-db-659"))
HAR = HOME / ".local/state/canteen-ops/382/grayjay-dump-20261215/ccmha.grayjayleagues.com.har"
BLUENOSE = WORK / "bluenose-state-20261029.json"
READINGS = HOME / ".local/state/canteen-scoresight/verify.jsonl"
MHL = HOME / ".local/state/watch-rams/mhl-cache/snapshots"
RAMS = Path("/mnt/rams-archive/watch-rams")
KB = WORK / "kb-copy.sqlite"
SNAPSHOT = HOME / ".local/share/watch-rams/localgame/grayjay-snapshot.json"
HALIFAX = ZoneInfo("America/Halifax")
CUMBERLAND = "Cumberland"


def halifax(day, clock):
    return int(datetime.fromisoformat(f"{day}T{clock}").replace(tzinfo=HALIFAX).timestamp())


def utc(text):
    return int(datetime.fromisoformat(text).replace(tzinfo=timezone.utc).timestamp())


def seconds(clock):
    """'14:09' or, under a minute, '37.2'."""
    if clock is None:
        return None
    parts = str(clock).split(":")
    return int(parts[0]) * 60 + int(parts[1]) if len(parts) == 2 else int(float(parts[0]))


def into_period(period, clock, period_s, ot_s):
    """Seconds since the period began, from a clock that counts down. Overtime has its own length."""
    length = period_s if period <= 3 else ot_s
    return length - clock if length and clock is not None and clock <= length else None


def num(value):
    return None if value in (None, "") else int(float(value))


class Db:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.aliases = {}
        self.db.executescript((Path(__file__).parent / "schema.sql").read_text())

    def put(self, table, key=(), **row):
        cols = ", ".join(f'"{c}"' for c in row)
        update = [c for c in row if c not in key]
        clause = ""
        if key:
            clause = f" ON CONFLICT ({', '.join(key)}) DO " + (
                "UPDATE SET " + ", ".join(f'"{c}" = COALESCE(excluded."{c}", "{c}")' for c in update) if update else "NOTHING")
        return self.db.execute(f"INSERT INTO {table} ({cols}) VALUES ({', '.join('?' * len(row))}){clause}", tuple(row.values())).lastrowid

    def one(self, sql, *args):
        row = self.db.execute(sql, args).fetchone()
        return row[0] if row else None

    def file(self, source, kind, path, captured_at=None):
        data = Path(path).read_bytes()
        self.put("source_files", ("source", "kind", "sha256"), source=source, kind=kind, path=str(path),
                 sha256=hashlib.sha256(data).hexdigest(), captured_at=captured_at)
        return json.loads(data)

    def team(self, source, season, ref, name, division, hide=0):
        found = self.one("SELECT team FROM external_teams WHERE source = ? AND season = ? AND external_id = ?", source, season, str(ref))
        if found is None:
            found = f"{source}-{season}-{ref}"
            club = self.club(name)
            if club is None:
                club = found
                self.put("organizations", ("slug",), slug=club, name=name)
            self.put("teams", ("id",), id=found, season=season, division=division, organization=club, name=name)
            self.put("external_teams", ("source", "season", "external_id"), source=source, season=season, external_id=str(ref), team=found)
        if hide:
            self.db.execute("UPDATE teams SET hide_names = 1 WHERE id = ?", (found,))
        return found

    def club(self, name):
        """The club whose known alias starts this team's name, once an age group such as 'U13C' is dropped."""
        words = re.sub(r"\bu ?\d+ ?(aaa|aa|a|b|c|d)?\b", " ", name.casefold()).split()
        for n in range(len(words), 0, -1):
            if " ".join(words[:n]) in self.aliases:
                return self.aliases[" ".join(words[:n])]
        return None

    def person(self, source, ref, name):
        found = self.one("SELECT person FROM person_ids WHERE source = ? AND external_id = ?", source, str(ref))
        if found is None:
            found = self.put("people", name=name)
            self.put("person_ids", source=source, external_id=str(ref), person=found)
        elif name and not name.startswith("#"):
            self.db.execute("UPDATE people SET name = ? WHERE id = ?", (name, found))
        return found

    def cast(self, event, role, person, team=None):
        """team is the player's own; by default the team the event belongs to."""
        if person:
            self.put("event_people", ("event", "role"), event=event, role=role, person=person,
                     team=team or self.one("SELECT team FROM events WHERE id = ?", event))

    def other(self, game, team):
        return self.one("SELECT CASE WHEN home = ? THEN away ELSE home END FROM games WHERE id = ?", team, game)

    def elsewhere(self, source, ref):
        """The game a person said this source's listing really is, if it is not its own."""
        game = self.one("SELECT game FROM game_refs WHERE source = ? AND external_id = ?", source, str(ref))
        return game if game and game != f"{source}:{ref}" else None


def full(row, prefix):
    return " ".join(str(row.get(f"{prefix}{part}_name") or "") for part in ("first", "last")).strip()


# ---------------------------------------------------------------- teams and brands the KB already holds
def kb(b):
    src = sqlite3.connect(f"file:{KB}?mode=ro", uri=True)
    source = {"ccmha.grayjayleagues.com": "ccmha", "ccmhatournaments.grayjayleagues.com": "ccmhat"}
    for slug, name in src.execute("SELECT slug, name FROM organizations"):
        b.put("organizations", ("slug",), slug=slug, name=name)
    b.aliases = {alias: slug for slug, alias in src.execute("SELECT organization, alias FROM organization_aliases")}
    for row in src.execute("SELECT id, season, division, organization, name FROM teams"):
        b.put("teams", ("id",), **dict(zip(("id", "season", "division", "organization", "name"), row)))
    for host, season, ref, team in src.execute("SELECT * FROM external_teams"):
        b.put("external_teams", ("source", "season", "external_id"), source=source[host], season=season, external_id=ref, team=team)
    for row in src.execute('SELECT subject, short_name, "primary", "secondary", logo_path FROM brands WHERE subject_kind = "team"'):
        b.put("brands", ("team",), **dict(zip(("team", "short_name", "primary", "secondary", "logo_path"), row)))


# ---------------------------------------------------------------- GrayJay, league site
def grayjay_game(b, x, season=None):
    if not x.get("game_id") or not x.get("team_a_id") or not x.get("team_b_id") or not x.get("game_date"):
        return
    if b.elsewhere("ccmha", x["game_id"]):
        return
    year, month = int(x["game_date"][:4]), int(x["game_date"][5:7])
    first = year if month >= 8 else year - 1
    season = f"{first}-{(first + 1) % 100:02d}"
    hide = [int(x.get(f"team_{s}_team_sys_admin_hide_team") or 0) for s in "ab"]
    away, home = (b.team("ccmha", season, x[f"team_{s}_id"], x[f"team_{s}_name"], x["league_name"], h) for s, h in zip("ab", hide))
    kind = (x.get("subseason_name") or "").lower()
    final = str(x["game_locked"]) == "1" and x["goals_a"] is not None and x["goals_b"] is not None
    b.put("games", ("id",), id=f"ccmha:{x['game_id']}", season=season, league=x["league_name"],
          **{"class": "regular" if "regular" in kind else "playoff" if "playoff" in kind else "exhibition" if kind else "unknown"},
          starts_at=halifax(x["game_date"], x["game_start_time"]) if x["game_start_time"] else None, venue=x["venue_name"],
          home=home, away=away, status="final" if final else "scheduled",
          home_score=num(x["goals_b"]) if final else None, away_score=num(x["goals_a"]) if final else None)
    b.put("game_refs", ("source", "external_id"), source="ccmha", external_id=str(x["game_id"]), game=f"ccmha:{x['game_id']}")


def grayjay_events(b, game, goals, penalties):
    season = b.one("SELECT season FROM games WHERE id = ?", game)
    period_s, ot_s = b.db.execute("SELECT period_s, ot_s FROM games WHERE id = ?", (game,)).fetchone()
    for g in goals:
        clock = int(g["game_goal_time_min"]) * 60 + int(g["game_goal_time_sec"])
        event = f"{game}:goal:{g['game_goal_id']}"
        b.put("events", ("id",), id=event, game=game, kind="goal", team=b.team("ccmha", season, g["game_goal_team_id"], "?", "?"),
              period=g["game_goal_period"], clock_s=clock, clock_dir="down", elapsed_s=into_period(g["game_goal_period"], clock, period_s, ot_s),
              source="ccmha", entered_at=utc(g["game_goal_created"]), empty_net=g["game_goal_empty_net"],
              strength="PP" if g["game_goal_power_play"] else "SH" if g["game_goal_short_handed"] else "EV")
        for role, key, name in (("scorer", "game_goal_player_id", "goal_player_"), ("assist1", "game_goal_assist_1_id", "goal_assist_1_player_"),
                                ("assist2", "game_goal_assist_2_id", "goal_assist_2_player_"), ("goalie", "game_goal_goalie_id", None)):
            if g[key]:
                b.cast(event, role, b.person("grayjay", g[key], full(g, name) if name else f"#{g[key]}"),
                       b.other(game, b.one("SELECT team FROM events WHERE id = ?", event)) if role == "goalie" else None)
    for p in penalties:
        clock = seconds(p["game_penalty_time"])
        event = f"{game}:penalty:{p['game_penalty_id']}"
        b.put("events", ("id",), id=event, game=game, kind="penalty", team=b.team("ccmha", season, p["game_penalty_team_id"], "?", "?"),
              period=p["game_penalty_period"], clock_s=clock, clock_dir="down", elapsed_s=into_period(p["game_penalty_period"], clock, period_s, ot_s),
              source="ccmha", entered_at=utc(p["game_penalty_created"]), minutes=p["game_penalty_minutes"], infraction=p["penalty_name"])
        b.cast(event, "penalized", b.person("grayjay", p["game_penalty_player_id"], full(p, "goal_player_")))
        b.cast(event, "served_by", b.person("grayjay", p["game_penalty_served_by_id"], full(p, "served_by_player_")) if p["game_penalty_served_by_id"] else None)


def grayjay(b, har):
    entries = har["log"]["entries"]
    replies = {}
    for e in entries:
        path = e["request"]["url"].split("grayjayleagues.com", 1)[-1]
        text = e["response"]["content"].get("text") or ""
        reply = json.loads(text) if path.startswith("/api/") and text.startswith("{") else None
        if reply and "data" in reply:
            replies[path] = (reply["data"], int(datetime.fromisoformat(e["startedDateTime"].replace("Z", "+00:00")).timestamp()))
    snapshot = b.file("ccmha", "snapshot", SNAPSHOT)
    for x in snapshot["games"]:
        grayjay_game(b, x)
    for path, (data, _) in replies.items():
        if re.match(r"/api/games/(past|upcoming)/", path):
            for x in data.get("games") or data.get("games_and_events") or []:
                grayjay_game(b, x)
    for path, (data, _) in replies.items():
        if path.startswith("/api/games/results/"):
            for away, home in data["results"]:
                game = f"ccmha:{away['game_id']}"
                teams = [b.team("ccmha", "2026-27", t["team_id"], t["team_name"], t["league_name"]) for t in (home, away)]
                known = b.one("SELECT class FROM games WHERE id = ?", game)
                b.put("games", ("id",), id=game, season="2026-27", league=away["league_name"], **{"class": known or "unknown"},
                      starts_at=halifax(away["game_date"], away["game_start_time"]), home=teams[0], away=teams[1], status="final",
                      home_score=int(home["total_goals"]), away_score=int(away["total_goals"]), decision="FORFEIT" if int(away["game_forfeit"] or 0) else None)
                b.put("game_refs", ("source", "external_id"), source="ccmha", external_id=str(away["game_id"]), game=game)
                for period, key in enumerate(("1", "2", "3", "ot"), 1):
                    h, a = (int(t[f"period_{key}_goals"]) for t in (home, away))
                    if period <= 3 or h + a:
                        b.put("periods", ("game", "period"), game=game, period=period, home_goals=h, away_goals=a)
    detail, _ = replies["/api/games/141139"]
    grayjay_game(b, detail)
    minutes = {float(g["minutes_played"]) for t in (3044, 3048) for g in replies[f"/api/games/goals/stats/141139/{t}"][0]["goalies"]}
    b.db.execute("UPDATE games SET period_s = ?, period_s_from = 'goalie minutes / 3', detail = 'official' WHERE id = 'ccmha:141139'", (int(minutes.pop() * 20),))
    grayjay_events(b, "ccmha:141139", replies["/api/games/goals/141139"][0], replies["/api/games/penalties/141139"][0])
    for t in (3044, 3048):
        data = replies[f"/api/games/goals/stats/141139/{t}"][0]
        team = b.team("ccmha", "2026-27", t, "?", "?")
        nets = {g["player_id"]: g for g in data["goalies"]}
        for p in data["players"]:
            g = nets.get(p["player_id"], {})
            b.put("appearances", ("game", "person"), game="ccmha:141139", person=b.person("grayjay", p["player_id"], full(p, "player_")), team=team,
                  number=p["team_season_player_number"], position=p["position_short_name"], goals=p["goals"], assists=p["assists"], pim=int(p["pims"]),
                  goals_against=num(g.get("goals_against")), seconds=int(float(g["minutes_played"]) * 60) if g else None)
    roster, at = replies["/api/season/roster/3961"]
    for p in roster:
        b.put("rosters", ("team", "person", "as_of"), team=b.team("ccmha", "2026-27", p["team_id"], p["team_name"], "U11-C", p["team_sys_admin_hide_team"]),
              person=b.person("grayjay", p["player_id"], full(p, "player_")), number=p["team_season_player_number"], position=p["position_name"], as_of=at)
    table, at = replies["/api/league/standings/?season_id=3961&subseason_id=22069"]
    for s in table["standings"]:
        b.put("standings", ("source", "league", "team", "as_of"), source="ccmha", league="U11-C", team=b.team("ccmha", "2026-27", s["team_id"], s["team_name"], "U11-C"),
              as_of=at, gp=s["gp"], w=s["w"] + s["otw"] + s["sow"], l=s["l"], t=s["t"], otl=s["otl"] + s["sol"], pts=s["pts"], gf=s["gf"], ga=s["ga"])


# ---------------------------------------------------------------- GrayJay, tournament site (Bluenose)
def bluenose(b):
    d = b.file("ccmhat", "bluenose-state", BLUENOSE)
    season = "2026-27"
    names = {}
    for g in d["games"]:
        if not g["home_id"] or not g["away_id"] or b.elsewhere("ccmhat", g["id"]):
            continue
        game = f"ccmhat:{g['id']}"
        final = g["status"] == "final" and g["home_score"] is not None
        b.put("games", ("id",), id=game, season=season, league=f"Bluenose {g['division']}", **{"class": "tournament"}, stage=g["subseason"], starts_at=int(g["start_ts"]), venue=g["venue"],
              home=b.team("ccmhat", season, g["home_id"], g["home"], g["division"]), away=b.team("ccmhat", season, g["away_id"], g["away"], g["division"]),
              status="final" if final else "scheduled", home_score=g["home_score"] if final else None, away_score=g["away_score"] if final else None)
        b.put("game_refs", ("source", "external_id"), source="ccmhat", external_id=str(g["id"]), game=game)
        for x in d["goals"].get(str(g["id"])) or []:
            event = f"{game}:goal:{x['id']}"
            b.put("events", ("id",), id=event, game=game, kind="goal", team=b.team("ccmhat", season, x["team_id"], "?", "?"), period=x["period"],
                  clock_s=x["min"] * 60 + x["sec"], clock_dir="down", source="ccmhat", entered_at=utc(x["created"]), empty_net=int(x["en"]),
                  strength="PP" if x["pp"] else "SH" if x["sh"] else "EV")
            people = [x["scorer"], *x["assists"]]
            for role, ref, who in zip(("scorer", "assist1", "assist2"), x["player_ids"], people):
                name = f"{who.get('first') or ''} {who.get('last') or ''}".strip()
                b.cast(event, role, b.person("grayjay", ref, name or f"#{ref}"))
        if d["goals"].get(str(g["id"])):
            b.db.execute("UPDATE games SET detail = 'official' WHERE id = ?", (game,))
    at = int(d["standings_fetched_at"])
    for division in d["divisions"]:
        for s in division["standings"]:
            b.put("standings", ("source", "league", "team", "as_of"), source="ccmhat", league=division["name"], team=b.team("ccmhat", season, s["team_id"], s["team"], "?"),
                  as_of=at, **{k: s[k] for k in ("gp", "w", "l", "t", "otl", "pts", "gf", "ga")})


# ---------------------------------------------------------------- MHL
def mhl(b):
    def team(info, season):
        return b.team("mhl", season, info["id"], info.get("name") or info["city"], "Junior A")
    schedule = b.file("mhl", "schedule", next(MHL.glob("schedule-mhl-46-*")))["payload"]["SiteKit"]["Schedule"]
    rows = [(x["game_id"], x["GameDateISO8601"], x["home_team"], x["home_team_name"], x["visiting_team"], x["visiting_team_name"],
             x["final"] == "1", x["home_goal_count"], x["visiting_goal_count"], x["overtime"], x["shootout"], x["venue_name"], x["attendance"]) for x in schedule]
    for f in MHL.glob("scorebar-mhl-*"):
        for x in b.file("mhl", "scorebar", f)["payload"]["SiteKit"]["Scorebar"]:
            rows.append((x["ID"], x["GameDateISO8601"], x["HomeID"], x["HomeLongName"], x["VisitorID"], x["VisitorLongName"], x["GameStatus"] == "4",
                         x["HomeGoals"], x["VisitorGoals"], "0", "0", None, None))
    for ref, start, hid, hname, aid, aname, final, hs, as_, ot, so, venue, crowd in rows:
        b.put("games", ("id",), id=f"mhl:{ref}", season="2026-27", league="MHL", **{"class": "regular"}, starts_at=int(datetime.fromisoformat(start).timestamp()),
              venue=venue, home=b.team("mhl", "2026-27", hid, hname, "Junior A"), away=b.team("mhl", "2026-27", aid, aname, "Junior A"),
              status="final" if final else "scheduled", home_score=int(hs) if final else None, away_score=int(as_) if final else None,
              decision=("SO" if so == "1" else "OT" if ot != "0" else "REG") if final and venue else None, period_s=1200, period_s_from="league", attendance=num(crowd) or None)
        b.put("game_refs", ("source", "external_id"), source="mhl", external_id=str(ref), game=f"mhl:{ref}")
    for f in sorted(MHL.glob("game-summary-mhl-*")):
        p = b.file("mhl", "game-summary", f)["payload"]
        game = f"mhl:{p['details']['id']}"
        sides = {"home": p["homeTeam"], "away": p["visitingTeam"]}
        status = p["details"]["status"]             # 'Final', 'Final OT1', 'Final SO'; the schedule calls a shootout overtime
        decision = "SO" if "SO" in status.split() else "OT" if " OT" in status or len(p["periods"]) > 3 else "REG"
        b.db.execute("UPDATE games SET detail = 'official', attendance = ?, decision = ? WHERE id = ?", (num(p["details"]["attendance"]), decision, game))
        if str(p["details"]["final"]) == "1" or "Final" in status:     # the schedule can still say 'unofficial'
            b.db.execute("UPDATE games SET status = 'final', home_score = COALESCE(home_score, ?), away_score = COALESCE(away_score, ?) WHERE id = ?",
                         (p["homeTeam"]["stats"]["goals"], p["visitingTeam"]["stats"]["goals"], game))
        for n, period in enumerate(p["periods"], 1):
            s = period["stats"]
            b.put("periods", ("game", "period"), game=game, period=n, home_goals=int(s["homeGoals"]), away_goals=int(s["visitingGoals"]),
                  home_shots=int(s["homeShots"]), away_shots=int(s["visitingShots"]))
            for g in period["goals"]:
                event, q = f"{game}:goal:{g['game_goal_id']}", g["properties"]
                b.put("events", ("id",), id=event, game=game, kind="goal", team=team(g["team"], "2026-27"), period=n, clock_s=seconds(g["time"]), clock_dir="up",
                      elapsed_s=seconds(g["time"]), source="mhl", empty_net=int(q["isEmptyNet"]),
                      strength="PP" if q["isPowerPlay"] == "1" else "SH" if q["isShortHanded"] == "1" else "EV")
                for role, who in zip(("scorer", "assist1", "assist2"), [g["scoredBy"], *g["assists"]]):
                    b.cast(event, role, b.person("mhl", who["id"], f"{who['firstName']} {who['lastName']}"))
            for x in period["penalties"]:
                event = f"{game}:penalty:{x['game_penalty_id']}"
                b.put("events", ("id",), id=event, game=game, kind="penalty", team=team(x["againstTeam"], "2026-27"), period=n, clock_s=seconds(x["time"]), clock_dir="up",
                      elapsed_s=seconds(x["time"]), source="mhl", minutes=x["minutes"], infraction=x["description"], strength="PP" if x["isPowerPlay"] else None)
                for role, who in (("penalized", x["takenBy"]), ("served_by", x["servedBy"])):
                    if who and who.get("id"):
                        b.cast(event, role, b.person("mhl", who["id"], f"{who['firstName']} {who['lastName']}"))
        for side in sides.values():
            for row in side["skaters"] + side["goalies"]:
                i, s = row["info"], row["stats"]
                net = "goalsAgainst" in s
                b.put("appearances", ("game", "person"), game=game, person=b.person("mhl", i["id"], f"{i['firstName']} {i['lastName']}"), team=team(side["info"], "2026-27"),
                      number=num(i["jerseyNumber"]), position=i["position"], goals=s["goals"], assists=s["assists"], pim=s["penaltyMinutes"],
                      goals_against=s["goalsAgainst"] if net else None, saves=s["saves"] if net else None, seconds=seconds(s.get("timeOnIce")) if net and s.get("timeOnIce") else None)
    # Last season's playoff box scores, saved for the highlight re-run. Skaters carry the same ids as this season.
    for f in sorted(RAMS.glob("games-2025-26-rerun/Games/*/data/game_metadata.json")):
        box = b.file("mhl", "box-2025-26", f)["box_score"]["_amherst_display"]
        info = json.loads(f.read_text())["game_info"]
        summary = json.loads(f.read_text())["box_score"]["SiteKit"]["Gamesummary"]
        game = f"mhl:{box['game_id']}"
        ids = {n: b.team("mhl", "2025-26", n, n, "Junior A") for n in (info["home_team"], info["away_team"])}
        score = collections.Counter(g["team"] for g in summary["goals"])
        b.put("games", ("id",), id=game, season="2025-26", league="MHL", **{"class": "playoff"}, starts_at=halifax(info["date"], "19:00:00"), home=ids[info["home_team"]],
              away=ids[info["away_team"]], status="final", home_score=score[info["home_team"]], away_score=score[info["away_team"]], period_s=1200, period_s_from="league", detail="official")
        for n, g in enumerate(summary["goals"], 1):
            b.put("events", ("id",), id=f"{game}:goal:{n}", game=game, kind="goal", team=ids[g["team"]], period=g["period"], clock_s=seconds(g["time"]), clock_dir="up",
                  elapsed_s=seconds(g["time"]), source="mhl")   # the file has no power-play flag, and names scorers without an id
        for ref, s in box["player_stats"].items():
            # This file does not say which team a player was on, so the team stays NULL.
            person = b.person("mhl", ref.removeprefix("mhl-"), f"#{ref}")
            b.put("appearances", ("game", "person"), game=game, person=person, position=s["position"],
                  goals=s.get("goals", 0), assists=s.get("assists", 0), pim=s.get("penalty_minutes", 0),
                  goals_against=num(s.get("goals_against")), saves=num(s.get("saves")))


# ---------------------------------------------------------------- the rink board
def readings():
    """In-game readings per game, from the ScoreSight log; cached because the log is 240 MB."""
    cache = WORK / "readings.json"
    if not cache.exists():
        out = collections.defaultdict(list)
        for line in READINGS.open():
            if '"game": null' in line and '"gj"' not in line:
                continue
            r = json.loads(line)
            s, g = r.get("ss") or {}, r.get("gj") or {}
            named = (r.get("accuracy") or {}).get("game")
            named = named.get("id") if isinstance(named, dict) else named
            game = str(named).replace("grayjay:", "ccmha:").replace("2026-2027:", "mhl:") if named else f"ccmhat:{g['id']}" if g.get("id") else None
            if game and s.get("clock") is not None and s.get("period"):
                out[game].append((int(datetime.fromisoformat(r["at"]).timestamp()), s["period"], s.get("home"), s.get("away"), seconds(s["clock"]), int(bool(s.get("running")))))
        cache.write_text(json.dumps(out))
    return json.loads(cache.read_text())


HOLD = 3  # readings, 10 s apart, before a new score counts


def one_game(rows):
    """Stop where the board is cleared for the next game: back to period 1, 0-0, and it stays there."""
    begun = held = 0
    for i, row in enumerate(rows):
        clear = row[1] == 1 and row[2] == 0 and row[3] == 0
        begun |= row[1] > 1 or bool(row[2] and row[3] is not None)
        held = held + 1 if clear and begun else 0
        if held == HOLD:
            return rows[:i - HOLD + 1]
    return rows


def board_goals(rows):
    """Score changes that held. One-reading flickers and impossible jumps (a 7 read as a 1) are ignored."""
    goals, score, candidate, count = [], (0, 0), None, 0
    for row in rows:
        now = (row[2], row[3])
        if None in now or now == score:
            candidate = None if now == score else candidate
            continue
        candidate, count = (row, count + 1) if candidate and candidate[2:4] == row[2:4] else (row, 1)
        if count == 1:
            first = row
        if count < HOLD:
            continue
        step = (now[0] - score[0], now[1] - score[1])
        if min(step) >= 0 and sum(step) <= 2:
            goals += [("home", first)] * step[0] + [("away", first)] * step[1]
            score = now
        elif sum(step) == -1 and goals and first[0] - goals[-1][1][0] < 300 and goals[-1][0] == ("home" if step[0] else "away"):
            goals.pop()                             # the scorekeeper took it back
            score = now
    return goals


def runs(rows):
    out = []
    for at, period, _, _, clock, _ in rows:
        last = out[-1] if out else None
        if last and last[0] == period and at - last[3] <= 30:
            gone, fell = at - last[3], last[5] - clock
            moving = abs(gone - fell) <= 3 and fell > 0
            if (moving or fell == 0) and (last[1] is None or last[1] == int(moving)):
                last[1], last[3], last[5] = int(moving), at, clock
                continue
            if moving or fell == 0:
                out.append([period, int(moving), last[3], at, last[5], clock])
                continue
        out.append([period, None, at, at, clock, clock])
    return [r for r in out if r[1] is not None]


def board(b):
    for game, rows in readings().items():
        home, away, status = (b.db.execute("SELECT home, away, status FROM games WHERE id = ?", (game,)).fetchone() or (None, None, None))
        if home is None:
            continue
        rows = one_game(rows)
        b.db.execute("DELETE FROM sightings WHERE game = ?", (game,))
        b.db.execute("DELETE FROM clock_runs WHERE game = ?", (game,))
        b.db.execute("DELETE FROM events WHERE game = ? AND source = 'board'", (game,))
        # The period length is whatever preset the board stood at most often.
        stood = collections.Counter(r[4] for r in rows if r[4] in (600, 720, 900, 1200) and not r[5])
        known = b.one("SELECT period_s FROM games WHERE id = ?", game)
        period_s = known or (stood.most_common(1)[0][0] if stood else None)
        if not known and period_s:
            b.db.execute("UPDATE games SET period_s = ?, period_s_from = 'rink board' WHERE id = ?", (period_s, game))
        ot_s = b.one("SELECT ot_s FROM games WHERE id = ?", game)
        for e in b.db.execute("SELECT id, period, clock_s FROM events WHERE game = ? AND clock_dir = 'down' AND elapsed_s IS NULL", (game,)).fetchall():
            b.db.execute("UPDATE events SET elapsed_s = ? WHERE id = ?", (into_period(e["period"], e["clock_s"], period_s, ot_s), e["id"]))
        for n, (period, running, at0, at1, c0, c1) in enumerate(runs(rows)):
            b.put("clock_runs", ("game", "seq"), game=game, seq=n, period=period, running=running, at_start=at0, at_end=at1, clock_start=c0, clock_end=c1)
        # Where the board's clock should have stood for each published goal, whichever way that source counts.
        official = [dict(id=e["id"], team=e["team"], period=e["period"], clock=e["clock_s"] if e["clock_dir"] == "down" else period_s - e["clock_s"])
                    for e in b.db.execute("SELECT * FROM events WHERE game = ? AND kind = 'goal' AND period <= 3", (game,))] if period_s else []
        published = b.one("SELECT COUNT(*) FROM events WHERE game = ? AND kind = 'goal'", game)
        goals = board_goals(rows)
        final = b.db.execute("SELECT home_score, away_score FROM games WHERE id = ?", (game,)).fetchone()
        seen = collections.Counter(side for side, _ in goals)
        # The tournament sometimes put the listed home team on the GUEST side of the board.
        swap = final[0] is not None and (seen["home"], seen["away"]) != tuple(final) and abs(seen["home"] - final[1]) + abs(seen["away"] - final[0]) < abs(seen["home"] - final[0]) + abs(seen["away"] - final[1])
        nth = collections.Counter()
        for side, r in goals:
            side = {"home": "away", "away": "home"}[side] if swap else side
            nth[side] += 1
            team = home if side == "home" else away
            fits = [e for e in official if e["team"] == team and e["period"] == r[1] and abs(e["clock"] - r[4]) <= 60]
            best = min(fits, key=lambda e: abs(e["clock"] - r[4]), default=None)
            if best:
                official.remove(best)
            event = best["id"] if best else None
            elapsed = into_period(r[1], r[4], period_s, ot_s)
            if not published:                        # nobody published this goal's details: the board is the record
                event = f"{game}:goal:board-{side}-{nth[side]}"
                b.put("events", ("id",), id=event, game=game, kind="goal", team=team, period=r[1], clock_s=r[4], clock_dir="down", elapsed_s=elapsed, source="board")
                b.db.execute("UPDATE games SET detail = 'board' WHERE id = ?", (game,))
            b.put("sightings", game=game, side=side, nth=nth[side], at=r[0], period=r[1], clock_s=r[4], elapsed_s=elapsed, event=event)
        for period in sorted({r[1] for r in rows if r[1] <= 3}):
            b.put("periods", ("game", "period"), game=game, period=period)


# ---------------------------------------------------------------- video
def sha(path):
    cache = WORK / "sha256.json"
    known = json.loads(cache.read_text()) if cache.exists() else {}
    key = f"{path}|{os.path.getsize(path)}"
    if key not in known:
        known[key] = subprocess.run(["sha256sum", "--", str(path)], check=True, capture_output=True, text=True).stdout.split()[0]
        cache.write_text(json.dumps(known))
    return known[key]


def probe(path):
    return float(subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", str(path)], check=True, capture_output=True, text=True).stdout)


def rambler_clips(b):
    folders = [(RAMS / "highlights/2026-12-10/games/2026-12-10_Pictou County Weeks Crushers_vs_Amherst Ramblers", None),
               (RAMS / "highlights/2026-12-12/games/2026-12-12_Truro Bearcats_vs_Amherst Ramblers", None)]
    folders += [(f.parent.parent, json.loads(f.read_text())["box_score"]["_amherst_display"]["game_id"]) for f in sorted(RAMS.glob("games-2025-26-rerun/Games/*/data/game_metadata.json"))]
    for folder, ref in folders:
        source = folder / "source/watch_rams_source.json"
        source = json.loads(source.read_text()) if source.exists() else {}
        game = f"mhl:{ref or source['game_id']}"
        video = source.get("watch_rams_video_path")
        kept = bool(video) and os.path.exists(video)
        media = sha(video) if kept else f"lost:{game}"
        b.put("media", ("id",), id=media, origin="flo", path=video or str(folder / "source"), bytes=os.path.getsize(video) if kept else None,
              duration_s=probe(video) if kept else None, added_at=int(os.path.getmtime(folder / "data/clips_manifest.json")), state="kept" if kept else "deleted")
        for c in json.loads((folder / "data/clips_manifest.json").read_text())["clips"]:
            if c["type"] != "goal":
                continue
            at, cut = seconds(c["time"]), folder / c["path"]
            goal = b.db.execute("""SELECT e.id, e.elapsed_s FROM events e JOIN teams t ON t.id = e.team WHERE e.game = ? AND e.kind = 'goal' AND e.period = ? AND t.name = ? AND ABS(e.elapsed_s - ?) <= 30
                                   ORDER BY ABS(e.elapsed_s - ?) LIMIT 1""", (game, c["period"], c["team"], at, at)).fetchone()
            b.put("clips", ("id",), id=f"{game}:{c['period']}:{at}:{media[:12]}", game=game, period=c["period"], elapsed_s=at, event=goal["id"] if goal else None,
                  reason=None if goal else "no goal within 30 s for that team", media=media, state="ready", start_s=max(0, c["video_time"] - c["before_seconds"]),
                  end_s=c["video_time"] + c["after_seconds"], moment_s=c["video_time"], path=str(cut), sha256=sha(cut), bytes=os.path.getsize(cut))
        log = folder / "data/event_matching_log.json"
        if log.exists():
            for e in json.loads(log.read_text())["entries"]:
                v, ev = (e["match_result"] or {}).get("video_time"), e["event"]
                if v:
                    b.put("media_anchors", ("media", "offset_s"), media=media, offset_s=v, game=game, period=ev["period"], elapsed_s=ev["time_elapsed_seconds"], method="scorebug clock")
    for event, game, period, at in b.db.execute("""SELECT e.id, e.game, e.period, e.elapsed_s FROM events e JOIN games g ON g.id = e.game WHERE g.league = 'MHL' AND e.kind = 'goal'
            AND NOT EXISTS (SELECT 1 FROM clips c WHERE c.event = e.id)""").fetchall():
        b.put("clips", ("id",), id=f"{event}:none", game=game, period=period, elapsed_s=at, event=event, state="missing", reason="no goal clip manifest imported for this game")


def decisions(b, path, after=False):
    """What people decided, one JSON object a line. Same-game rows are read before the games, the rest after."""
    if not path or not Path(path).exists():
        return
    for line in Path(path).read_text().splitlines():
        x = json.loads(line)
        if x["what"] == "same_game" and not after:
            b.db.execute("PRAGMA defer_foreign_keys = ON")
            b.put("game_refs", ("source", "external_id"), source=x["source"], external_id=x["id"], game=x["game"])
        elif x["what"] == "same_person" and after:
            keep, drop = (b.one("SELECT person FROM person_ids WHERE source = ? AND external_id = ?", *x[k]) for k in ("keep", "same_as"))
            for table in ("event_people", "appearances", "rosters", "person_ids"):
                b.db.execute(f"UPDATE {table} SET person = ? WHERE person = ?", (keep, drop))
            b.db.execute("UPDATE person_ids SET confirmed_by = ? WHERE source = ? AND external_id = ?", (x["by"], *x["same_as"]))
            b.db.execute("DELETE FROM people WHERE id = ?", (drop,))
        elif x["what"] == "stream" and after:
            b.put("stream_leads", organization=x.get("club"), venue=x.get("venue"), url=x.get("url"), status=x["status"], checked_at=x["checked_at"], note=x.get("note"))


def late_video(b):
    """Stand-in for a kids' stream found days later: rink-board recordings, tied to the game by one clock reading each."""
    path = WORK / "video/20261219T142439.mkv"
    b.put("stream_leads", ("id",), id=1, organization="cumberland", venue="Amherst Stadium", status="unknown", checked_at=1797979000, note="stand-in: scoreboard camera, not a stream of play")
    media = sha(path)
    b.put("media", ("id",), id=media, origin="late stream (stand-in)", lead=1, path=str(path), bytes=os.path.getsize(path), duration_s=probe(path), added_at=1797979000, state="kept")
    game = "ccmha:138997"
    period_s = b.one("SELECT period_s FROM games WHERE id = ?", game)
    # A person paused the video at 1100 s and read 'period 3, 12:46' off the board.
    b.put("media_anchors", ("media", "offset_s"), media=media, offset_s=1100.0, game=game, period=3, elapsed_s=period_s - 766, method="read by eye")


def build(path, decided=None):
    Path(path).unlink(missing_ok=True)
    b = Db(path)
    with b.db:
        kb(b)
        decisions(b, decided)
        grayjay(b, b.file("ccmha", "har", HAR))
        bluenose(b)
        mhl(b)
        board(b)
        rambler_clips(b)
        late_video(b)
        decisions(b, decided, after=True)
    problems = b.db.execute("PRAGMA foreign_key_check").fetchall()
    assert not problems, problems[:3]
    return b


if __name__ == "__main__":
    os.umask(0o077)
    b = build(WORK / "hockey.sqlite")
    for (t,) in b.db.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY rowid").fetchall():
        print(t, b.one(f'SELECT COUNT(*) FROM "{t}"'))

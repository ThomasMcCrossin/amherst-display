"""Read-only MHL board snapshot from the Cumberland hockey database (amherst-display#20).

Never queries the raw ``people`` table directly: player names are read strictly through
``shown_appearances`` so teams with ``hide_names = 1`` never expose names, and no
birthdates or exact ages are emitted.
"""

from __future__ import annotations

import sqlite3
import time

from hockey_db import queries

SCHEMA = "hockey_mhl_board/v1"
DEFAULT_TEAM = "Amherst Ramblers"


def snapshot(
    db: sqlite3.Connection,
    now: int,
    team_name: str = DEFAULT_TEAM,
    recent_limit: int = 8,
    upcoming_limit: int = 8,
) -> dict:
    """Self-contained MHL board data built from the single-writer hockey database."""
    as_of = db.execute("SELECT MAX(captured_at) FROM source_files").fetchone()[0]
    season = _latest_season(db)
    if season is None:
        return {
            "schema": SCHEMA,
            "as_of": as_of,
            "season": None,
            "team": None,
            "standings": [],
            "standings_status": {"state": "missing", "as_of": None, "age_s": None,
                                 "stale_after_s": queries.TABLE_STALE_S},
            "next_game": None,
            "upcoming": [],
            "recent": [],
            "team_leaders": {"skaters": [], "goalies": []},
        }

    focus = _resolve_team(db, season, team_name)
    focus_id = focus["id"] if focus else None
    standings = _standings(db, season, focus_id)
    if not standings:
        fetched, state = None, "missing"
    else:
        oldest = min(row["as_of"] for row in standings)
        newest = max(row["as_of"] for row in standings)
        too_old = now - oldest > queries.TABLE_STALE_S
        too_ahead = now - newest < -queries.AHEAD_S
        if too_old:
            fetched, state = oldest, "stale"
        elif too_ahead:
            fetched, state = newest, "stale"
        else:
            fetched, state = oldest, "current"
    status = {"state": state, "as_of": fetched, "age_s": None if fetched is None else max(now - fetched, 0),
              "stale_after_s": queries.TABLE_STALE_S}
    if state == "stale":
        standings = []   # never shown as current

    if focus is None:
        return {
            "schema": SCHEMA,
            "as_of": as_of,
            "season": season,
            "team": None,
            "standings": standings,
            "standings_status": status,
            "next_game": None,
            "upcoming": [],
            "recent": [],
            "team_leaders": {"skaters": [], "goalies": []},
        }

    team_info = _team_block(db, season, focus, standings)
    upcoming = _upcoming(db, season, focus_id, now, upcoming_limit)
    next_game = queries.matchup(db, upcoming[0]["id"], now) if upcoming else None
    recent = _recent(db, season, focus_id, recent_limit)
    leaders = _team_leaders(db, season, focus_id)

    return {
        "schema": SCHEMA,
        "as_of": as_of,
        "season": season,
        "team": team_info,
        "standings": standings,
        "standings_status": status,
        "next_game": next_game,
        "upcoming": upcoming,
        "recent": recent,
        "team_leaders": leaders,
    }


def _latest_season(db: sqlite3.Connection) -> str | None:
    row = db.execute("""
        SELECT season FROM (
            SELECT season FROM games WHERE league = 'MHL'
            UNION
            SELECT t.season FROM standings s JOIN teams t ON t.id = s.team WHERE s.league = 'MHL'
        )
        ORDER BY season DESC LIMIT 1""").fetchone()
    return row[0] if row else None


def _resolve_team(db: sqlite3.Connection, season: str, team_name: str) -> sqlite3.Row | None:
    return db.execute("""
        SELECT t.id, t.name, t.organization, t.season
        FROM teams t
        WHERE t.season = ? AND lower(t.name) = lower(?)
          AND (
              EXISTS (SELECT 1 FROM games g WHERE g.league = 'MHL' AND g.season = t.season AND (g.home = t.id OR g.away = t.id))
              OR EXISTS (SELECT 1 FROM standings s WHERE s.league = 'MHL' AND s.team = t.id)
          )
        ORDER BY t.id LIMIT 1""", (season, team_name)).fetchone()


def _standings(db: sqlite3.Connection, season: str, focus_id: str | None) -> list[dict]:
    rows = db.execute("""
        SELECT s.team, t.name, s.division, s.division_rank, s.gp, s.w, s.l, s.t, s.otl, s.pts, s.gf, s.ga, s.as_of
        FROM standings s
        JOIN teams t ON t.id = s.team
        WHERE s.source = 'mhl' AND s.league = 'MHL' AND t.season = ?
          AND s.as_of = (
              SELECT MAX(s2.as_of) FROM standings s2
              WHERE s2.source = 'mhl' AND s2.league = 'MHL' AND s2.team = s.team
          )""", (season,)).fetchall()
    entries = [
        {
            "team": r["team"],
            "name": r["name"],
            "division": r["division"],
            "division_rank": r["division_rank"],
            "gp": r["gp"],
            "w": r["w"],
            "l": r["l"],
            "t": r["t"],
            "otl": r["otl"],
            "pts": r["pts"],
            "gf": r["gf"],
            "ga": r["ga"],
            "diff": r["gf"] - r["ga"],
            "as_of": r["as_of"],
            "is_focus": r["team"] == focus_id,
        }
        for r in rows
    ]
    entries.sort(key=lambda r: (
        r["division"] or "",
        r["division_rank"] is None,
        r["division_rank"] or 0,
        -r["pts"],
        -r["w"],
        -r["diff"],
        -r["gf"],
        r["name"],
    ))
    by_div: dict[str, list[dict]] = {}
    for entry in entries:
        by_div.setdefault(entry["division"] or "", []).append(entry)
    for div_entries in by_div.values():
        use_source_rank = (
            all(e["division_rank"] is not None for e in div_entries)
            and len({e["division_rank"] for e in div_entries}) == len(div_entries)
        )
        for idx, entry in enumerate(div_entries, 1):
            entry["rank"] = entry["division_rank"] if use_source_rank else idx
    return entries


def _team_block(db: sqlite3.Connection, season: str, focus: sqlite3.Row, standings: list[dict]) -> dict:
    team_id = focus["id"]
    finals = db.execute("""
        SELECT id, league, class, starts_at, home, away, home_score, away_score, decision
        FROM games
        WHERE status = 'final' AND home_score IS NOT NULL AND league = 'MHL' AND season = ?
          AND (home = ? OR away = ?)
        ORDER BY starts_at DESC, id DESC""", (season, team_id, team_id)).fetchall()
    played = [f for f in finals if f["class"] != "exhibition"]
    last_five = [queries._result(f, team_id) for f in played[:5]]

    regular = [f for f in played if f["class"] == "regular"]
    table = next((row for row in standings if row["team"] == team_id), None)
    behind = table is not None and table["gp"] < len(regular)
    if table is not None and not behind:
        record = {
            **{k: table[k] for k in queries.TABLE},
            "from": "league table",
            "as_of": table["as_of"],
        }
    elif regular:
        record = dict.fromkeys(queries.TABLE, 0) | {"pts": None, "from": "our games", "as_of": regular[0]["starts_at"]}
        for f in regular:
            res = queries._result(f, team_id)
            if res == "L" and f["decision"] in ("OT", "SO"):
                res = "OTL"
            record["gp"] += 1
            record[res.lower()] += 1
            at_home = f["home"] == team_id
            record["gf"] += f["home_score" if at_home else "away_score"]
            record["ga"] += f["away_score" if at_home else "home_score"]
    else:
        record = None

    return {
        "id": team_id,
        "name": focus["name"],
        **queries._brand(db, team_id, focus),
        "record": record,
        "last_five": last_five,
    }


def _upcoming(db: sqlite3.Connection, season: str, team_id: str, now: int, limit: int) -> list[dict]:
    rows = db.execute("""
        SELECT g.id, g.starts_at, g.venue, g.home, h.name AS home_name, g.away, a.name AS away_name
        FROM games g
        JOIN teams h ON h.id = g.home
        JOIN teams a ON a.id = g.away
        WHERE g.league = 'MHL' AND g.season = ? AND g.status = 'scheduled'
          AND (g.home = ? OR g.away = ?)
          AND g.starts_at >= ?
        ORDER BY g.starts_at, g.id
        LIMIT ?""", (season, team_id, team_id, now - queries.STILL_ON_S, max(limit, 0))).fetchall()
    return [
        {
            "id": r["id"],
            "starts_at": r["starts_at"],
            "venue": r["venue"],
            "home": r["home"],
            "home_name": r["home_name"],
            "away": r["away"],
            "away_name": r["away_name"],
            "is_home": r["home"] == team_id,
        }
        for r in rows
    ]


def _recent(db: sqlite3.Connection, season: str, team_id: str, limit: int) -> list[dict]:
    rows = db.execute("""
        SELECT g.id, g.starts_at, g.venue, g.home, h.name AS home_name, g.away, a.name AS away_name,
               g.home_score, g.away_score, g.decision, g.attendance
        FROM games g
        JOIN teams h ON h.id = g.home
        JOIN teams a ON a.id = g.away
        WHERE g.league = 'MHL' AND g.season = ? AND g.status = 'final' AND g.home_score IS NOT NULL
          AND (g.home = ? OR g.away = ?)
        ORDER BY g.starts_at DESC, g.id DESC
        LIMIT ?""", (season, team_id, team_id, max(limit, 0))).fetchall()
    out = []
    for r in rows:
        periods = [
            {
                "period": p["period"],
                "home_goals": p["home_goals"],
                "away_goals": p["away_goals"],
                "home_shots": p["home_shots"],
                "away_shots": p["away_shots"],
            }
            for p in db.execute("""
                SELECT period, home_goals, away_goals, home_shots, away_shots
                FROM periods WHERE game = ? ORDER BY period""", (r["id"],))
        ]
        clip_count = db.execute("""
            SELECT COUNT(*) FROM clips WHERE game = ? AND state IN ('ready', 'located')""", (r["id"],)).fetchone()[0]
        out.append({
            "id": r["id"],
            "starts_at": r["starts_at"],
            "venue": r["venue"],
            "home": r["home"],
            "home_name": r["home_name"],
            "away": r["away"],
            "away_name": r["away_name"],
            "is_home": r["home"] == team_id,
            "home_score": r["home_score"],
            "away_score": r["away_score"],
            "decision": r["decision"],
            "attendance": r["attendance"],
            "periods": periods,
            "clip_count": clip_count,
        })
    return out


def _team_leaders(db: sqlite3.Connection, season: str, team_id: str) -> dict:
    # Strictly reads shown_appearances so hidden teams (hide_names=1) produce name IS NULL.
    skater_rows = db.execute("""
        SELECT sa.person, sa.name, MAX(sa.number) AS number, MAX(sa.position) AS position,
               COUNT(*) AS gp, SUM(sa.goals) AS goals, SUM(sa.assists) AS assists,
               SUM(sa.goals + sa.assists) AS pts, SUM(sa.pim) AS pim
        FROM shown_appearances sa
        JOIN games g ON g.id = sa.game
        WHERE g.league = 'MHL' AND g.season = ? AND g.class = 'regular' AND g.status = 'final'
          AND sa.team = ? AND sa.name IS NOT NULL
          AND sa.saves IS NULL AND sa.goals_against IS NULL
          AND UPPER(COALESCE(sa.position, '')) <> 'G'
        GROUP BY sa.person, sa.name
        ORDER BY pts DESC, goals DESC, assists DESC, sa.name ASC
        LIMIT 5""", (season, team_id)).fetchall()
    skaters = [
        {
            "name": r["name"],
            "number": r["number"],
            "position": r["position"],
            "gp": r["gp"],
            "goals": r["goals"],
            "assists": r["assists"],
            "pts": r["pts"],
            "pim": r["pim"],
        }
        for r in skater_rows
    ]

    goalie_rows = db.execute("""
        SELECT sa.person, sa.name, MAX(sa.number) AS number,
               SUM(CASE WHEN COALESCE(sa.seconds, 0) > 0 OR COALESCE(sa.saves, 0) > 0 OR COALESCE(sa.goals_against, 0) > 0
                        THEN 1 ELSE 0 END) AS gp,
               SUM(COALESCE(sa.saves, 0)) AS saves,
               SUM(COALESCE(sa.goals_against, 0)) AS goals_against,
               SUM(COALESCE(sa.seconds, 0)) AS seconds
        FROM shown_appearances sa
        JOIN games g ON g.id = sa.game
        WHERE g.league = 'MHL' AND g.season = ? AND g.class = 'regular' AND g.status = 'final'
          AND sa.team = ? AND sa.name IS NOT NULL
          AND (sa.saves IS NOT NULL OR sa.goals_against IS NOT NULL OR UPPER(COALESCE(sa.position, '')) = 'G')
        GROUP BY sa.person, sa.name
        HAVING SUM(CASE WHEN COALESCE(sa.seconds, 0) > 0 OR COALESCE(sa.saves, 0) > 0 OR COALESCE(sa.goals_against, 0) > 0
                        THEN 1 ELSE 0 END) > 0
        ORDER BY saves DESC, goals_against ASC, sa.name ASC
        LIMIT 3""", (season, team_id)).fetchall()
    goalies = []
    for r in goalie_rows:
        shots = r["saves"] + r["goals_against"]
        sv_pct = round(r["saves"] / shots, 3) if shots > 0 else None
        gaa = round((r["goals_against"] * 3600) / r["seconds"], 2) if r["seconds"] > 0 else None
        goalies.append({
            "name": r["name"],
            "number": r["number"],
            "gp": r["gp"],
            "saves": r["saves"],
            "goals_against": r["goals_against"],
            "seconds": r["seconds"],
            "sv_pct": sv_pct,
            "gaa": gaa,
        })
    return {"skaters": skaters, "goalies": goalies}


def _mhl_board_command(args, root, archive) -> dict:
    now = int(time.time())
    board = queries._ask(
        root,
        lambda db: snapshot(db, now, team_name=args.team, recent_limit=args.recent, upcoming_limit=args.upcoming),
    )
    return {"status": "ok", "board": board}


def add_commands(commands) -> None:
    """MHL Game TV board data as a command line subcommand."""
    command = commands.add_parser("mhl-board", help="MHL board snapshot from the hockey database")
    command.add_argument("--team", default=DEFAULT_TEAM)
    command.add_argument("--recent", type=int, default=8)
    command.add_argument("--upcoming", type=int, default=8)
    command.set_defaults(run=_mhl_board_command)

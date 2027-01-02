"""Read-only questions for Game TV. Each takes an open connection (hockey_db.build.read_only).

Nothing here reads a person, so no answer can name one.
"""

from __future__ import annotations

import hashlib
import re
import sqlite3
import time
from pathlib import Path

from hockey_db.logo_cleanup import ALLOWED_FORMATS, MAX_ASPECT, MIN_LOGO_LONG_SIDE, MIN_SIDE

AUTO_TEAM_ID_RE = re.compile(r"-(?:gj|bn)\d+$")
# Kept for older auto-created organization slugs; new KB writers put the tag on the team id.
AUTO_ORG_SLUG_RE = AUTO_TEAM_ID_RE

STADIUM = "Amherst Stadium"
STILL_ON_S = 3 * 3600   # a game that started this recently may still be on the ice
TABLE = ("gp", "w", "l", "t", "otl", "pts", "gf", "ga")
TABLE_STALE_S = 36 * 3600   # the MHL table is fetched all day; one this old is not current
MINOR_STALE_S = 7 * 86400   # minor hockey tables are read less often; older ones can be from a past tournament
AHEAD_S = 600               # how far a fetch time may run ahead of this clock


def matchup(db: sqlite3.Connection, game_id: str, now: int | None = None) -> dict | None:
    """The card for one game: both teams' colours, records and form, and how they have done against each other.

    Only games before this one count. None when there is no such game."""
    game = db.execute("""SELECT id, season, league, class, stage, starts_at, venue, status, home_score, away_score,
                         home, away FROM games WHERE id = ?""", (game_id,)).fetchone()
    if not game:
        return None
    home, away = game["home"], game["away"]
    before = game["starts_at"] if game["starts_at"] is not None else 2**62   # no time yet: still to come
    now = int(time.time()) if now is None else now
    # Newest first. A forfeit ends a streak; one with no score has no winner to count anywhere else.
    results = db.execute("""
        SELECT id, league, class, starts_at, home, away, home_score, away_score, decision FROM games
        WHERE status = 'final' AND season = ? AND starts_at < ? AND (home IN (?, ?) OR away IN (?, ?))
        ORDER BY starts_at DESC, id DESC""", (game["season"], before, home, away, home, away)).fetchall()
    finals = [f for f in results if f["home_score"] is not None]
    meetings = [f for f in finals if {f["home"], f["away"]} == {home, away} and f["class"] != "exhibition"]
    series = [_result(f, home) for f in meetings]
    last = meetings[0] if meetings else None
    home_side = _side(db, game, home, before, now, results)
    away_side = _side(db, game, away, before, now, results)
    series_proven = _series_proven(db, game, home_side, away_side, results, before)
    keys = ("id", "league", "class", "stage", "starts_at", "venue", "status", "home_score", "away_score")
    return {
        "schema": "hockey_matchup/v1",
        "as_of": db.execute("SELECT MAX(captured_at) FROM source_files").fetchone()[0],
        "game": {k: game[k] for k in keys},
        "home": home_side,
        "away": away_side,
        "last_meeting": None if not last else {
            "game": last["id"], "starts_at": last["starts_at"], "home_team": last["home"],
            "away_team": last["away"], "home_score": last["home_score"], "away_score": last["away_score"]},
        "season_series": {"games": len(series), "home_wins": series.count("W"), "away_wins": series.count("L"),
                          "ties": series.count("T")},
        "series_proven": series_proven,
        "first_meeting": series_proven and not meetings,
    }


def _series_proven(db: sqlite3.Connection, game: sqlite3.Row, home_side: dict, away_side: dict,
                   results: list, before: int) -> bool:
    """True when a current league table accounts for every league game of one team and no other meeting sits unaccounted."""
    if game["class"] in ("tournament", "playoff"):
        return False
    home, away = game["home"], game["away"]
    earlier = db.execute("""
        SELECT 1 FROM games
        WHERE season = ? AND id != ?
          AND ((home = ? AND away = ?) OR (home = ? AND away = ?))
          AND status IN ('final', 'scheduled', 'live')
          AND (starts_at < ? OR starts_at IS NULL)
          AND NOT (
              status = 'final'
              AND home_score IS NOT NULL
              AND away_score IS NOT NULL
              AND starts_at IS NOT NULL
              AND starts_at < ?
              AND league = ?
              AND COALESCE(class, '') NOT IN ('exhibition', 'playoff', 'tournament')
          )
        LIMIT 1""", (game["season"], game["id"], home, away, away, home, before, before, game["league"])).fetchone()
    if earlier:
        return False
    return any(_proves_all_league_games(game, side["record"], results, side["team"]) for side in (home_side, away_side))


def _proves_all_league_games(game: sqlite3.Row, record: dict | None, results: list, team: str) -> bool:
    if not record or record["from"] != "league table" or record["gp"] <= 0:
        return False
    held = [f for f in results if team in (f["home"], f["away"]) and f["home_score"] is not None
            and f["league"] == game["league"] and f["class"] not in ("exhibition", "playoff", "tournament")]
    return len(held) == record["gp"] and all(f["starts_at"] + STILL_ON_S <= record["as_of"] for f in held)


def _result(final: sqlite3.Row, team: str) -> str:
    ours, theirs = final["home_score"], final["away_score"]
    if final["away"] == team:
        ours, theirs = theirs, ours
    return "W" if ours > theirs else "L" if ours < theirs else "T"


def _run(results: list, team: str, counts: str) -> int:
    """How many of the newest games in a row ended one of these ways."""
    run = 0
    for final in results:
        if final["decision"] == "FORFEIT" or _result(final, team) not in counts:
            break
        run += 1
    return run


def _streak(results: list, team: str) -> dict:
    unbeaten = _run(results, team, "WT")
    return {"wins": _run(results, team, "W"), "unbeaten": unbeaten,
            "wins_in_unbeaten": sum(_result(f, team) == "W" for f in results[:unbeaten])}


def _side(db, game, team: str, before: int, now: int, results: list) -> dict:
    row = db.execute("SELECT name, organization, season FROM teams WHERE id = ?", (team,)).fetchone()
    every = [f for f in results if team in (f["home"], f["away"]) and f["class"] != "exhibition"]
    played = [f for f in every if f["home_score"] is not None]
    return {"team": team, "name": row["name"], **_brand(db, team, row),
            "record": _record(db, game, team, before, now, played),
            "last_five": [_result(f, team) for f in played[:5]],
            "streak": _streak(every, team)}


def _brand(db, team: str, row: sqlite3.Row | dict) -> dict:
    """The team's own brand, with missing colours or logo filled from the same club's other team that season."""
    own = db.execute('SELECT short_name, "primary", secondary, logo_path FROM brands WHERE team = ?',
                     (team,)).fetchone()
    empty = {"short_name": None, "primary": None, "secondary": None, "logo_path": None}
    brand = {**(dict(own) if own else empty), "brand_from": None}
    org, season = row["organization"], row["season"]
    if brand["primary"] is None:
        colour_peer = db.execute(
            """SELECT b.team AS brand_from, b."primary", b.secondary
               FROM brands b JOIN teams t ON t.id = b.team
               WHERE t.organization = ? AND t.season = ? AND b.team != ?
                 AND b."primary" IS NOT NULL ORDER BY b.team LIMIT 1""",
            (org, season, team),
        ).fetchone()
        if colour_peer:
            brand["primary"] = colour_peer["primary"]
            if brand["secondary"] is None and colour_peer["secondary"] is not None:
                brand["secondary"] = colour_peer["secondary"]
            brand["brand_from"] = colour_peer["brand_from"]
    if brand["logo_path"] is None:
        logo_peer = db.execute(
            """SELECT b.team AS brand_from, b.secondary, b.logo_path
               FROM brands b JOIN teams t ON t.id = b.team
               WHERE t.organization = ? AND t.season = ? AND b.team != ?
                 AND b.logo_path IS NOT NULL ORDER BY b.team LIMIT 1""",
            (org, season, team),
        ).fetchone()
        if logo_peer:
            brand["logo_path"] = logo_peer["logo_path"]
            if brand["secondary"] is None and logo_peer["secondary"] is not None:
                brand["secondary"] = logo_peer["secondary"]
            if brand["brand_from"] is None:
                brand["brand_from"] = logo_peer["brand_from"]
    return brand


def _record(db, game: sqlite3.Row, team: str, before: int, now: int, played: list) -> dict | None:
    """The league's own table if one was saved before the game, else a count of the finals we hold."""
    # One team plays on both GrayJay sites, so the table has to come from the game's own site. The tournament
    # site names a game's league 'Bluenose <division>' and its table just '<division>'.
    league, source = game["league"], game["id"].split(":", 1)[0]
    # An old table is left out. A past game is judged at its own start, not today.
    oldest = min(before, now) - (TABLE_STALE_S if league == "MHL" else MINOR_STALE_S)
    table = db.execute("""SELECT gp, w, l, t, otl, pts, gf, ga, as_of FROM standings
                          WHERE team = ? AND source = ? AND league IN (?, ?) AND as_of < ? AND as_of BETWEEN ? AND ?
                          ORDER BY as_of DESC LIMIT 1""",
                       (team, source, league, league.removeprefix("Bluenose "), before, oldest, now + AHEAD_S)).fetchone()
    counted = [f for f in played if f["league"] == league and f["class"] != "playoff"]   # a record is the season's
    behind = table and table["gp"] < sum(f["class"] == "regular" for f in counted)   # saved before the newest games
    if table and not behind:
        return {**{k: table[k] for k in TABLE}, "from": "league table", "as_of": table["as_of"]}
    if not counted:
        return None
    record = dict.fromkeys(TABLE, 0) | {"pts": None}
    for final in counted:
        result = _result(final, team)
        if result == "L" and league == "MHL" and final["decision"] in ("OT", "SO"):
            result = "OTL"
        record["gp"] += 1
        record[result.lower()] += 1
        at_home = final["home"] == team
        record["gf"] += final["home_score" if at_home else "away_score"]
        record["ga"] += final["away_score" if at_home else "home_score"]
    return {**record, "from": "our games", "as_of": counted[0]["starts_at"]}


def next_games(db: sqlite3.Connection, now: int, venue: str = STADIUM, limit: int = 5) -> list[dict]:
    """The next scheduled games at a rink, soonest first, counting one that started in the last three hours."""
    found = db.execute("""
        SELECT g.id AS game, g.starts_at, g.league, h.name AS home, a.name AS away
        FROM games g JOIN teams h ON h.id = g.home JOIN teams a ON a.id = g.away
        WHERE g.status = 'scheduled' AND g.starts_at >= ? AND instr(lower(g.venue), lower(?))
        ORDER BY g.starts_at, g.id LIMIT ?""", (now - STILL_ON_S, venue, max(limit, 0))).fetchall()
    return [dict(row) for row in found]


def _logo_dimensions(path: Path) -> tuple[int, int] | None:
    try:
        from PIL import Image
    except ImportError:
        return None
    try:
        with Image.open(path, formats=ALLOWED_FORMATS) as img:
            return img.size
    except (OSError, ValueError, SyntaxError, Image.DecompressionBombError):
        return None


def _is_auto_team_id(team_id: str | None) -> bool:
    return bool(team_id and AUTO_TEAM_ID_RE.search(str(team_id)))


def _is_auto_org_slug(org_slug: str | None) -> bool:
    return ":" in str(org_slug or "") or bool(AUTO_ORG_SLUG_RE.search(str(org_slug or "")))


def _safe_org_name(raw_name: str | None, org_slug: str, is_own_org: bool, *,
                   auto_created: bool = False) -> str | None:
    """Return a safe club label for diagnostics, hiding auto-created or surname-bearing names."""
    if auto_created or is_own_org or _is_auto_org_slug(org_slug):
        return None
    cleaned = re.sub(r"\(.*?\)", " ", (raw_name or "").split(" - ")[0])
    cleaned = " ".join(cleaned.split())
    return cleaned or None


def _opaque_id(prefix: str, value: str) -> str:
    return f"{prefix}-" + hashlib.sha256(value.encode()).hexdigest()[:12]


def _safe_org_ref(org_slug: str, *, opaque: bool = False) -> str:
    """A diagnostic organization identifier; auto-created slugs become an opaque hash."""
    return _opaque_id("org", org_slug) if opaque else org_slug


def missing_logos(db: sqlite3.Connection, now: int, *, assets_root: Path | None = None,
                  venue: str = STADIUM, days: int = 14) -> list[dict]:
    """Clubs with scheduled minor games at a rink missing a logo path, logo file, or resolution."""
    games = db.execute("""
        SELECT g.id, g.starts_at,
               g.home, ht.name AS home_name, ht.organization AS home_org, ht.season AS home_season,
               ho.name AS home_org_name,
               EXISTS (SELECT 1 FROM teams t2 WHERE t2.id = ht.organization) AS home_org_is_team,
               g.away, at.name AS away_name, at.organization AS away_org, at.season AS away_season,
               ao.name AS away_org_name,
               EXISTS (SELECT 1 FROM teams t2 WHERE t2.id = at.organization) AS away_org_is_team
        FROM games g
        JOIN teams ht ON ht.id = g.home JOIN organizations ho ON ho.slug = ht.organization
        JOIN teams at ON at.id = g.away JOIN organizations ao ON ao.slug = at.organization
        WHERE g.status = 'scheduled' AND g.league != 'MHL'
          AND g.starts_at >= ? AND g.starts_at <= ?
          AND instr(lower(g.venue), lower(?))
        ORDER BY g.starts_at, g.id""", (now - STILL_ON_S, now + days * 86400, venue)).fetchall()
    org_team_ids: dict[str, list[str]] = {}
    org_team_names: dict[str, set[str]] = {}
    for row in db.execute("""
        SELECT t.id, t.organization, t.name,
               EXISTS (
                   SELECT 1 FROM external_teams e
                   WHERE e.team = t.id
                     AND t.id = e.source || '-' || e.season || '-' || e.external_id
               ) AS is_source_team
        FROM teams t
    """):
        org_team_names.setdefault(row["organization"], set()).add(row["name"])
        if not row["is_source_team"]:
            org_team_ids.setdefault(row["organization"], []).append(row["id"])
    # Only treat an org as auto-created when ALL of its knowledge-base teams carry -gj/-bn suffixes;
    # exclude source-created team ids (f"{source}-{season}-{ref}") so an unmapped source team
    # attached via alias cannot unmask an auto-created org, while curated clubs stay identifiable.
    auto_team_orgs: set[str] = {
        org_slug for org_slug, tids in org_team_ids.items()
        if tids and all(_is_auto_team_id(tid) for tid in tids)
    }
    root_resolved = Path(assets_root).resolve() if assets_root is not None else None
    found: dict[str, dict] = {}
    for g in games:
        for side in ("home", "away"):
            team_id = g[side]
            org = g[f"{side}_org"]
            brand = _brand(db, team_id, {"organization": org, "season": g[f"{side}_season"]})
            logo_path = brand["logo_path"]
            dims: tuple[int, int] | None = None
            if not logo_path:
                reason, reported_path = "no_logo_path", None
            elif root_resolved is not None:
                candidate = (root_resolved / logo_path).resolve()
                if not candidate.is_relative_to(root_resolved) or not candidate.is_file():
                    reason, reported_path = "file_missing", logo_path
                else:
                    dims = _logo_dimensions(candidate)
                    if dims is not None:
                        w, h = dims
                        if min(w, h) < MIN_SIDE:
                            reason, reported_path = "too_small", logo_path
                        elif max(w, h) / min(w, h) > MAX_ASPECT:
                            reason, reported_path = "bad_aspect", logo_path
                        elif max(w, h) < MIN_LOGO_LONG_SIDE:
                            reason, reported_path = "low_resolution", logo_path
                        else:
                            continue
                    else:
                        continue
            else:
                continue
            auto_created = org in auto_team_orgs or _is_auto_org_slug(org)
            is_own_org = (
                bool(g[f"{side}_org_is_team"])
                or org == team_id
                or g[f"{side}_org_name"] == g[f"{side}_name"]
                or g[f"{side}_org_name"] in org_team_names.get(org, set())
            )
            reported_name = _safe_org_name(g[f"{side}_org_name"], org, is_own_org,
                                           auto_created=auto_created)
            entry = found.get(org)
            if entry is None:
                record = {
                    "organization": _safe_org_ref(org, opaque=auto_created),
                    "name": reported_name,
                    "games": {g["id"]},
                    "next_starts_at": g["starts_at"],
                    "logo_path": reported_path,
                    "reason": reason,
                }
                if dims is not None and reason in ("too_small", "bad_aspect", "low_resolution"):
                    record["width"], record["height"] = dims
                found[org] = record
            else:
                entry["games"].add(g["id"])
                if reported_name is None:
                    entry["name"] = None
    result = [{**entry, "games": len(entry["games"])} for entry in found.values()]
    result.sort(key=lambda item: (item["next_starts_at"], item["organization"]))
    return result


def _ask(root, question):
    from hockey_db.build import read_only
    db = read_only(root / "hockey.sqlite")
    try:
        return question(db)
    finally:
        db.close()


def _matchup_command(args, root, archive) -> dict:
    card = _ask(root, lambda db: matchup(db, args.game_id))
    return {"status": "ok", "matchup": card} if card else {"status": "refused", "reason": "no such game"}


def _next_command(args, root, archive) -> dict:
    now = int(time.time())
    return {"status": "ok", "games": _ask(root, lambda db: next_games(db, now, args.venue, args.limit))}


def _missing_logos_command(args, root, archive) -> dict:
    from hockey_db import config
    now = int(time.time()) if args.now is None else args.now
    assets_root = args.assets_root if args.assets_root is not None else config.Origins.from_env().kb.parent / "assets"
    missing = _ask(root, lambda db: missing_logos(db, now, assets_root=assets_root,
                                                  venue=args.venue, days=args.days))
    return {"status": "ok", "venue": args.venue, "days": args.days, "missing_logos": missing}


def add_commands(commands) -> None:
    """The query questions as command line commands."""
    command = commands.add_parser("matchup", help="the matchup card for one game")
    command.add_argument("game_id", metavar="GAME_ID")
    command.set_defaults(run=_matchup_command)
    command = commands.add_parser("next-games", help="the next games at a rink")
    command.add_argument("--venue", default=STADIUM)
    command.add_argument("--limit", type=int, default=5)
    command.set_defaults(run=_next_command)
    command = commands.add_parser("missing-logos", help="clubs with upcoming minor games missing a logo")
    command.add_argument("--venue", default=STADIUM)
    command.add_argument("--days", type=int, default=14)
    command.add_argument("--assets-root", type=Path, default=None)
    command.add_argument("--now", type=int, default=None)
    command.set_defaults(run=_missing_logos_command)

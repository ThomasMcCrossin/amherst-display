"""Read-only pregame facts for minor hockey. Each takes an open connection (hockey_db.build.read_only).

Strict privacy rule: children play in minor hockey. Nothing here queries people, person_ids,
rosters, appearances, event_people, or shown_* views. Only games, teams, brands, standings,
organizations, events (period, clock, and team only), stream_leads and source_files are read. Teams are called by club and division, never by the source's
team name, which can carry a person's surname.
"""

from __future__ import annotations

from datetime import datetime
import hashlib
import re
import sqlite3
import time
from urllib.parse import urlparse

from hockey_db import queries
from hockey_db.clocks import HALIFAX
from hockey_db.store import UNKNOWN

SCHEMA_GAME = "hockey_minor_facts/v1"
SCHEMA_FEED = "hockey_minor_facts_feed/v1"
MIN_STREAK = 2
MIN_SCORING_GP = 3
MIN_SCORING_GPG = 3.0
MIN_DEFENSE_GP = 3
MAX_DEFENSE_GAPG = 2.5
MIN_STANDING_TEAMS = 4
MAX_TOP_RANK = 2


def game_facts(db: sqlite3.Connection, game_id: str, *, now: int | None = None) -> dict | None:
    """Grounded, team-level, positive-only pregame facts for one game, or None if not found."""
    card = queries.matchup(db, game_id, now=now)
    if card is None:
        return None
    game = card["game"]
    home, away = card["home"], card["away"]
    home_raw, away_raw = home["team"], away["team"]
    home_org, away_org = (
        db.execute("SELECT organization FROM teams WHERE id = ?", (team,)).fetchone()[0]
        for team in (home_raw, away_raw)
    )
    valid_until = game["starts_at"]
    facts: list[dict] = []

    game_raw = db.execute("SELECT season FROM games WHERE id = ?", (game_id,)).fetchone()
    game_season = game_raw["season"] if game_raw else None
    league = _league_standings(db, game, now=now)
    standings_names = {row["team"]: row["name"] for row in league["standings"]}
    home["name"], away["name"] = _label(db, home_raw), _label(db, away_raw)
    home["name"] = standings_names.get(_opaque(home_raw), home["name"])
    away["name"] = standings_names.get(_opaque(away_raw), away["name"])
    if home["name"] == away["name"]:
        away["name"] += " (visitors)"
    for side in (home, away):   # a source's short name can end ' - Surname' too
        side["short_name"] = side["short_name"] and side["short_name"].split(" - ")[0]
    goals = _game_goals(db, game_id, game["status"], home_raw, away_raw)

    series_fact = _season_series_fact(game_id, card, valid_until)
    if series_fact is not None:
        facts.append(series_fact)

    for side_key, team, raw_team in (("home", home, home_raw), ("away", away, away_raw)):
        record_fact = _team_record_fact(game_id, side_key, team, valid_until)
        if record_fact is not None:
            facts.append(record_fact)

        standing_fact = _top_standing_fact(game_id, side_key, team, _opaque(raw_team), league, valid_until)
        if standing_fact is not None:
            facts.append(standing_fact)

        streak_fact = _streak_fact(game_id, side_key, team, card["as_of"], valid_until)
        if streak_fact is not None:
            facts.append(streak_fact)

        pace_fact = _scoring_pace_fact(game_id, side_key, team, valid_until)
        if pace_fact is not None:
            facts.append(pace_fact)

        defense_fact = _defensive_pace_fact(game_id, side_key, team, valid_until)
        if defense_fact is not None:
            facts.append(defense_fact)

        shutout_fact = _team_shutouts_fact(
            db, game_id, side_key, team, raw_team, game_season, game["league"], valid_until,
        )
        if shutout_fact is not None:
            facts.append(shutout_fact)

    video, video_checked_at = _video_leads(db, game_id, home_org, away_org, game["venue"])

    for side in (home, away):   # a source's team id can be built from its name
        side["team"], side["brand_from"] = _opaque(side["team"]), _opaque(side["brand_from"])

    return {
        "schema": SCHEMA_GAME,
        "as_of": card["as_of"],
        "game": game,
        "home": home,
        "away": away,
        "facts": facts,
        "video": video,
        "video_checked_at": video_checked_at,
        "league": league,
        "goals": goals,
    }


def upcoming_facts(db: sqlite3.Connection, now: int, venue: str = queries.STADIUM, limit: int = 10) -> dict:
    """Pregame facts for upcoming scheduled minor-hockey games (excluding MHL) at a rink."""
    rows = db.execute("""
        SELECT id FROM games
        WHERE status = 'scheduled'
          AND upper(league) <> 'MHL'
          AND starts_at >= ?
          AND instr(lower(venue), lower(?))
        ORDER BY starts_at, id
        LIMIT ?""", (now - queries.STILL_ON_S, venue, max(limit, 0))).fetchall()
    games = [card for row in rows if (card := game_facts(db, row["id"], now=now)) is not None]
    as_of = db.execute("SELECT MAX(captured_at) FROM source_files").fetchone()[0]
    return {
        "schema": SCHEMA_FEED,
        "as_of": as_of,
        "venue": venue,
        "games": games,
    }


def _label(db: sqlite3.Connection, team: str) -> str:
    """'Club Division'. A club we do not know is named after its team, so anything after a dash is dropped."""
    club, division = db.execute("""SELECT o.name, t.division FROM teams t JOIN organizations o
                                   ON o.slug = t.organization WHERE t.id = ?""", (team,)).fetchone()
    club = re.sub(r"\(.*?\)|\bminor hockey association\b|\bu ?\d+ ?(aaa|aa|a|b|c|d)?\b", " ", club.split(" - ")[0],
                  flags=re.IGNORECASE)
    return " ".join([*club.split(), *([] if division == UNKNOWN else [division])])


def _opaque(team: str | None) -> str | None:
    return team and "team-" + hashlib.sha256(team.encode()).hexdigest()[:12]


def _host_matches(host: str, domains: tuple[str, ...]) -> bool:
    return any(host == domain or host.endswith("." + domain) for domain in domains)


def _infer_platform(url: str) -> str:
    try:
        host = (urlparse(url).hostname or "").lower()
    except ValueError:
        return "other"
    if _host_matches(host, ("youtube.com", "youtu.be")):
        return "youtube"
    if _host_matches(host, ("facebook.com", "fb.watch")):
        return "facebook"
    if _host_matches(host, ("livebarn.com",)):
        return "livebarn"
    if _host_matches(host, ("hudl.com",)):
        return "hudl"
    return "other"


def _infer_access(platform: str) -> str:
    return "paywall" if platform in ("livebarn", "hudl") else "public"


def _lead_scope(row: sqlite3.Row, game_id: str) -> tuple[str, str]:
    if row["game"] == game_id:
        return ("game", row["game"])
    if row["organization"] is not None:
        return ("club", row["organization"])
    return ("venue", (row["venue"] or "").lower())


def _video_leads(db: sqlite3.Connection, game_id: str, home_org: str, away_org: str,
                 venue: str | None) -> tuple[list[dict], int | None]:
    """Team-, venue-, or game-level video leads from stream_leads (no person tables or free-text notes emitted)."""
    rows = db.execute("""
        SELECT id, game, organization, venue, url, platform, kind, access, confidence, status, checked_at
        FROM stream_leads
        WHERE game = ?
           OR (game IS NULL
               AND (organization IS NOT NULL OR venue IS NOT NULL)
               AND (organization IS NULL OR organization IN (?, ?))
               AND (venue IS NULL OR (venue != '' AND ? IS NOT NULL AND instr(lower(?), lower(venue)) > 0)))
        ORDER BY checked_at DESC, id DESC""", (game_id, home_org, away_org, venue, venue)).fetchall()
    if not rows:
        return [], None
    checked_rows = [row for row in rows if row["status"] != "unknown"]
    checked_at = max((row["checked_at"] for row in checked_rows), default=None)

    # Newest row wins per URL (so a later none_found/refused withdraws an older found URL),
    # and a newer scope-wide none_found/refused (url IS NULL) clears older found URLs in that same scope.
    url_decided: set[str] = set()
    cleared_scopes: set[tuple[str, str]] = set()
    scope_rank = {"game": 0, "club": 1, "venue": 2}
    kept: list[tuple[int, int, int, dict]] = []
    for row in checked_rows:
        scope = _lead_scope(row, game_id)
        url = row["url"]
        if not url:
            if row["status"] in ("none_found", "refused"):
                cleared_scopes.add(scope)
            continue
        if url in url_decided:
            continue
        if row["status"] != "found":
            url_decided.add(url)
            continue
        if scope in cleared_scopes:
            continue
        url_decided.add(url)
        platform = row["platform"] or _infer_platform(url)
        kind = row["kind"] or ("recorded" if row["game"] else "channel")
        access = row["access"] or _infer_access(platform)
        confidence = row["confidence"] or "possible"
        kept.append((
            scope_rank[scope[0]],
            -row["checked_at"],
            -row["id"],
            {
                "platform": platform,
                "url": url,
                "kind": kind,
                "access": access,
                "confidence": confidence,
                "evidence": f"{scope[0]} lead ({platform}, {kind}, {access}, {confidence})",
                "checked_at": row["checked_at"],
            },
        ))
    kept.sort(key=lambda item: item[:3])
    return [item[3] for item in kept], checked_at


def _standing_key(row) -> tuple[int, int, int, int]:
    """Ranking values that decide position; team name is never a tie-breaker."""
    return (row["pts"], row["w"], row["gf"] - row["ga"], row["gf"])


def _competition_rank(row, standings: list[dict]) -> int:
    """Standard competition rank: 1 + the number of rows ranked strictly higher."""
    key = _standing_key(row)
    return 1 + sum(1 for other in standings if _standing_key(other) > key)


def _league_standings(db: sqlite3.Connection, game: dict, *, now: int | None = None) -> dict:
    """Latest current team-level standings table for the game's source and league."""
    league = game["league"]
    source = game["id"].split(":", 1)[0]
    before = game["starts_at"] if game["starts_at"] is not None else 2**62
    at = int(time.time()) if now is None else now
    oldest = min(before, at) - (queries.TABLE_STALE_S if league == "MHL" else queries.MINOR_STALE_S)
    as_of = db.execute("""
        SELECT MAX(as_of) FROM standings
        WHERE source = ? AND league IN (?, ?) AND as_of < ? AND as_of BETWEEN ? AND ?""",
        (source, league, league.removeprefix("Bluenose "), before, oldest, at + queries.AHEAD_S)).fetchone()[0]
    if as_of is None:
        return {"name": league, "standings_as_of": None, "standings": []}
    rows = db.execute("""
        SELECT s.team, s.gp, s.w, s.l, s.t, s.otl, s.pts, s.gf, s.ga, s.division_rank,
               t.organization, t.season
        FROM standings s JOIN teams t ON t.id = s.team
        WHERE s.source = ? AND s.league IN (?, ?) AND s.as_of = ?""",
        (source, league, league.removeprefix("Bluenose "), as_of)).fetchall()
    items = []
    for row in rows:
        name = _label(db, row["team"])
        brand = queries._brand(db, row["team"], {"organization": row["organization"], "season": row["season"]})
        items.append((row, name, brand))
    # Disambiguate duplicate club + division labels deterministically by team id.
    label_counts: dict[str, int] = {}
    for _, name, _ in items:
        label_counts[name] = label_counts.get(name, 0) + 1
    if any(count > 1 for count in label_counts.values()):
        squad_index: dict[str, int] = {}
        seen_for_label: dict[str, int] = {}
        for row, name, _ in sorted(items, key=lambda item: item[0]["team"]):
            if label_counts[name] > 1:
                idx = seen_for_label.get(name, 0) + 1
                seen_for_label[name] = idx
                squad_index[row["team"]] = idx
        items = [
            (row, f"{name} (Squad {squad_index[row['team']]})" if row["team"] in squad_index else name, brand)
            for row, name, brand in items
        ]
    use_source_rank = (
        bool(items)
        and all(item[0]["division_rank"] is not None for item in items)
        and len({item[0]["division_rank"] for item in items}) == len(items)
    )
    if use_source_rank:
        items.sort(key=lambda item: (item[0]["division_rank"], item[1]))
    else:
        items.sort(key=lambda item: (-item[0]["pts"], -item[0]["w"], -(item[0]["gf"] - item[0]["ga"]),
                                     -item[0]["gf"], item[1]))
    standings = []
    for row, name, brand in items:
        entry = {
            "team": _opaque(row["team"]),
            "name": name,
            "rank": row["division_rank"] if use_source_rank else 0,
            "gp": row["gp"],
            "w": row["w"],
            "l": row["l"],
            "t": row["t"],
            "otl": row["otl"],
            "pts": row["pts"],
            "gf": row["gf"],
            "ga": row["ga"],
            "primary": brand["primary"],
            "secondary": brand["secondary"],
            "logo_path": brand["logo_path"],
        }
        standings.append(entry)
    if not use_source_rank:
        for entry in standings:
            entry["rank"] = _competition_rank(entry, standings)
    return {"name": league, "standings_as_of": as_of, "standings": standings}


def _clock_text(clock_s: int | None) -> str | None:
    if clock_s is None:
        return None
    return f"{clock_s // 60}:{clock_s % 60:02d}"


def _game_goals(db: sqlite3.Connection, game_id: str, status: str, home_raw: str, away_raw: str) -> list[dict]:
    """Period, clock, and scoring side for goals in a finished game. Never reads event_people."""
    if status != "final":
        return []
    rows = db.execute("""
        SELECT period, clock_s, clock_dir, elapsed_s, team
        FROM events
        WHERE game = ? AND kind = 'goal'
        ORDER BY period,
                 elapsed_s IS NULL,
                 elapsed_s,
                 clock_s IS NULL,
                 CASE clock_dir WHEN 'down' THEN -clock_s ELSE clock_s END,
                 id""", (game_id,)).fetchall()
    goals = []
    for row in rows:
        side = "home" if row["team"] == home_raw else "away" if row["team"] == away_raw else None
        clock_dir = row["clock_dir"]
        clock_kind = "remaining" if clock_dir == "down" else "elapsed" if clock_dir == "up" else None
        goals.append({
            "period": row["period"],
            "clock": _clock_text(row["clock_s"]),
            "clock_s": row["clock_s"],
            "clock_dir": clock_dir,
            "clock_kind": clock_kind,
            "elapsed_s": row["elapsed_s"],
            "side": side,
        })
    return goals


def _short_date(ts: int) -> str:
    dt = datetime.fromtimestamp(ts, HALIFAX)
    return f"{dt.strftime('%b')} {dt.day}"


def _record_text(record: dict) -> str:
    base = f"{record['w']}-{record['l']}-{record['t']}"
    return f"{base}-{record['otl']}" if record["otl"] else base


def _tracked_label(gp: int) -> str:
    return f"through {gp} tracked {'game' if gp == 1 else 'games'}"


def _series_text(first: int, second: int, ties: int) -> str:
    return f"{first}-{second}-{ties}" if ties else f"{first}-{second}"


def _season_series_fact(game_id: str, card: dict, valid_until: int | None) -> dict | None:
    series = card["season_series"]
    games = series["games"]
    if games < 1:
        return None
    home, away = card["home"], card["away"]
    home_name, away_name = home["name"], away["name"]
    hw, aw, ties = series["home_wins"], series["away_wins"], series["ties"]

    if games == 1:
        if hw == 1:
            headline = f"Rematch: {home_name} won first meeting"
            stat_value = _series_text(hw, aw, ties)
        elif aw == 1:
            headline = f"Rematch: {away_name} won first meeting"
            stat_value = _series_text(aw, hw, ties)
        else:
            headline = "Rematch after opening tie"
            stat_value = _series_text(hw, aw, ties)
    elif hw > aw:
        stat_value = _series_text(hw, aw, ties)
        headline = f"{home_name} lead season series {stat_value}"
    elif aw > hw:
        stat_value = _series_text(aw, hw, ties)
        headline = f"{away_name} lead season series {stat_value}"
    else:
        stat_value = _series_text(hw, aw, ties)
        headline = f"Season series tied {stat_value}"

    series_summary = _series_text(hw, aw, ties)
    parts = [f"Meeting #{games + 1} this season ({home_name} {series_summary} vs {away_name})."]

    last = card["last_meeting"]
    evidence: dict = {
        "as_of": last["starts_at"] if (last and last["starts_at"] is not None) else card["as_of"],
        "games_counted": games,
    }
    if last is not None:
        names = {home["team"]: home_name, away["team"]: away_name}
        lh_name = names.get(last["home_team"], last["home_team"])
        la_name = names.get(last["away_team"], last["away_team"])
        hs, as_ = last["home_score"], last["away_score"]
        if as_ > hs:
            score_text = f"{la_name} {as_}, {lh_name} {hs}"
        else:
            score_text = f"{lh_name} {hs}, {la_name} {as_}"
        date_text = f" ({_short_date(last['starts_at'])})" if last["starts_at"] is not None else ""
        parts.append(f"Last meeting: {score_text}{date_text}.")
        evidence["last_meeting_game"] = last["game"]

    return {
        "id": f"{game_id}:season-series",
        "topic": "season-series",
        "side": "matchup",
        "headline": headline,
        "detail": " ".join(parts),
        "stat": {"value": stat_value, "label": "season series"},
        "valid_until": valid_until,
        "evidence": evidence,
    }


def _team_record_fact(game_id: str, side: str, team: dict, valid_until: int | None) -> dict | None:
    record = team["record"]
    # Positive/non-losing records only: suppress winless (w == 0) and losing (w < l + otl) records.
    if record is None or record["w"] <= 0 or record["w"] < (record["l"] + record["otl"]):
        return None
    rec = _record_text(record)
    gp = record["gp"]
    source = record["from"]
    if source == "league table":
        pts = f", {record['pts']} pts" if record["pts"] is not None else ""
        headline = f"{team['name']} enter at {rec}"
        detail = f"{team['name']} hold a {rec} record ({gp} GP{pts}) in the league table."
        label = "league table"
    else:
        tracked = _tracked_label(gp)
        headline = f"{team['name']} {rec} ({tracked})"
        detail = f"{team['name']} are {rec} {tracked} (from our games; partial count)."
        label = tracked

    return {
        "id": f"{game_id}:{side}:team-record",
        "topic": "team-record",
        "side": side,
        "headline": headline,
        "detail": detail,
        "stat": {"value": rec, "label": label},
        "valid_until": valid_until,
        "evidence": {
            "as_of": record["as_of"],
            "record_from": source,
            "games_counted": gp,
        },
    }


def _defensive_pace_fact(game_id: str, side: str, team: dict, valid_until: int | None) -> dict | None:
    record = team["record"]
    if record is None or record["gp"] < MIN_DEFENSE_GP:
        return None
    gp, ga = record["gp"], record["ga"]
    gapg = ga / gp
    if gapg > MAX_DEFENSE_GAPG:
        return None
    gapg_str = f"{gapg:.1f}"
    source = record["from"]
    if source == "league table":
        scope = f"across {gp} games (league table)"
    else:
        scope = f"{_tracked_label(gp)} (our games)"
    return {
        "id": f"{game_id}:{side}:defensive-pace",
        "topic": "defensive-pace",
        "side": side,
        "headline": f"{team['name']} allowing {gapg_str} goals per game",
        "detail": f"{team['name']} have allowed {ga} goals {scope} ({gapg_str} goals/game).",
        "stat": {"value": gapg_str, "label": "goals against/game"},
        "valid_until": valid_until,
        "evidence": {
            "as_of": record["as_of"],
            "record_from": source,
            "games_counted": gp,
        },
    }


def _top_standing_fact(
    game_id: str, side: str, team: dict, opaque_team: str | None, league: dict, valid_until: int | None,
) -> dict | None:
    standings = league["standings"]
    as_of = league["standings_as_of"]
    if as_of is None or len(standings) < MIN_STANDING_TEAMS or opaque_team is None:
        return None
    entry = next((row for row in standings if row["team"] == opaque_team), None)
    if entry is None or entry["gp"] <= 0 or entry["w"] <= 0:
        return None
    rank = _competition_rank(entry, standings)
    if rank > MAX_TOP_RANK:
        return None
    key = _standing_key(entry)
    tied_count = sum(1 for row in standings if _standing_key(row) == key)
    if tied_count > 2:
        return None
    tied = tied_count == 2
    team_count = len(standings)
    ordinal = "1st" if rank == 1 else "2nd"
    if tied:
        ordinal = f"tied for {ordinal}"
    pts = f"{entry['pts']} pts"
    return {
        "id": f"{game_id}:{side}:top-standing",
        "topic": "top-standing",
        "side": side,
        "headline": f"{team['name']} sit {ordinal} in {league['name']}",
        "detail": f"{team['name']} are {ordinal} of {team_count} teams in {league['name']} ({pts}, league table).",
        "stat": {"value": ordinal, "label": f"of {team_count} teams"},
        "valid_until": valid_until,
        "evidence": {
            "as_of": as_of,
            "record_from": "league table",
            "games_counted": entry["gp"],
            "teams_in_table": team_count,
            "rank": rank,
            "tied": tied,
        },
    }


def _team_shutouts_fact(
    db: sqlite3.Connection,
    game_id: str,
    side: str,
    team: dict,
    raw_team: str,
    season: str | None,
    league: str,
    valid_until: int | None,
) -> dict | None:
    if season is None:
        return None
    before = valid_until if valid_until is not None else 2**62
    rows = db.execute("""
        SELECT id, starts_at
        FROM games
        WHERE status = 'final'
          AND home_score IS NOT NULL
          AND COALESCE(decision, '') <> 'FORFEIT'
          AND class <> 'exhibition'
          AND season = ?
          AND league = ?
          AND starts_at < ?
          AND ((home = ? AND away_score = 0) OR (away = ? AND home_score = 0))
        ORDER BY starts_at DESC, id DESC""", (season, league, before, raw_team, raw_team)).fetchall()
    if not rows:
        return None
    count = len(rows)
    noun = "shutout" if count == 1 else "shutouts"
    game_word = "game" if count == 1 else "games"
    return {
        "id": f"{game_id}:{side}:team-shutouts",
        "topic": "team-shutouts",
        "side": side,
        "headline": f"{team['name']} have {count} team {noun}",
        "detail": f"{team['name']} have held opponents scoreless in {count} tracked {game_word} (from our games).",
        "stat": {"value": str(count), "label": f"team {noun}"},
        "valid_until": valid_until,
        "evidence": {
            "as_of": rows[0]["starts_at"],
            "record_from": "our games",
            "games_counted": count,
            "latest_shutout_game": rows[0]["id"],
        },
    }


def _wins_ties(team: dict) -> str:
    """The wins and ties inside an unbeaten run of any length."""
    wins, unbeaten = team["streak"]["wins_in_unbeaten"], team["streak"]["unbeaten"]
    return f"{wins}W-{unbeaten - wins}T"


def _a(number: int) -> str:
    return "an" if number in (8, 11, 18) or 80 <= number < 90 else "a"


def _streak_fact(game_id: str, side: str, team: dict, card_as_of: int | None, valid_until: int | None) -> dict | None:
    win_streak, unbeaten = team["streak"]["wins"], team["streak"]["unbeaten"]

    record = team["record"]
    as_of = record["as_of"] if (record and record["from"] == "our games") else card_as_of

    if win_streak >= MIN_STREAK:
        if unbeaten > win_streak:
            detail = (f"{team['name']} have won {win_streak} straight and are unbeaten in {unbeaten} "
                      f"({_wins_ties(team)}) in tracked games.")
        else:
            detail = f"{team['name']} have won {win_streak} straight tracked games."
        return {
            "id": f"{game_id}:{side}:hot-streak",
            "topic": "hot-streak",
            "side": side,
            "headline": f"{team['name']} on {_a(win_streak)} {win_streak}-game win streak",
            "detail": detail,
            "stat": {"value": f"{win_streak}W", "label": "win streak"},
            "valid_until": valid_until,
            "evidence": {
                "as_of": as_of,
                "record_from": "our games",
                "games_counted": win_streak,
            },
        }

    if unbeaten >= MIN_STREAK:
        return {
            "id": f"{game_id}:{side}:unbeaten-run",
            "topic": "unbeaten-run",
            "side": side,
            "headline": f"{team['name']} on {_a(unbeaten)} {unbeaten}-game unbeaten run",
            "detail": f"{team['name']} are unbeaten in their last {unbeaten} tracked games ({_wins_ties(team)}).",
            "stat": {"value": str(unbeaten), "label": "unbeaten run"},
            "valid_until": valid_until,
            "evidence": {
                "as_of": as_of,
                "record_from": "our games",
                "games_counted": unbeaten,
            },
        }

    return None


def _scoring_pace_fact(game_id: str, side: str, team: dict, valid_until: int | None) -> dict | None:
    record = team["record"]
    if record is None or record["gp"] < MIN_SCORING_GP:
        return None
    gp, gf = record["gp"], record["gf"]
    gpg = gf / gp
    if gpg < MIN_SCORING_GPG:
        return None
    gpg_str = f"{gpg:.1f}"
    source = record["from"]
    if source == "league table":
        scope = f"across {gp} games (league table)"
    else:
        scope = f"{_tracked_label(gp)} (our games)"
    return {
        "id": f"{game_id}:{side}:scoring-pace",
        "topic": "scoring-pace",
        "side": side,
        "headline": f"{team['name']} averaging {gpg_str} goals per game",
        "detail": f"{team['name']} have scored {gf} goals {scope} ({gpg_str} goals/game).",
        "stat": {"value": gpg_str, "label": "goals/game"},
        "valid_until": valid_until,
        "evidence": {
            "as_of": record["as_of"],
            "record_from": source,
            "games_counted": gp,
        },
    }


def _minor_facts_command(args, root, archive) -> dict:
    if args.game is not None:
        card = queries._ask(root, lambda db: game_facts(db, args.game))
        return {"status": "ok", "facts": card} if card else {"status": "refused", "reason": "no such game"}
    now = int(time.time())
    feed = queries._ask(root, lambda db: upcoming_facts(db, now, args.venue, args.limit))
    return {"status": "ok", **feed}


def add_commands(commands) -> None:
    """Minor-hockey pregame facts as a command line subcommand."""
    command = commands.add_parser("minor-facts", help="positive pregame facts for minor hockey games")
    command.add_argument("--game", metavar="GAME_ID")
    command.add_argument("--venue", default=queries.STADIUM)
    command.add_argument("--limit", type=int, default=10)
    command.set_defaults(run=_minor_facts_command)

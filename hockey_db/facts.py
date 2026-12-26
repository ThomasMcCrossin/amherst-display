"""Read-only pregame facts for minor hockey. Each takes an open connection (hockey_db.build.read_only).

Strict privacy rule: children play in minor hockey. Nothing here queries people, person_ids,
rosters, appearances, event_people, or shown_* views. Only games, teams, brands, standings,
organizations and source_files are read. Teams are called by club and division, never by the source's
team name, which can carry a person's surname.
"""

from __future__ import annotations

from datetime import datetime
import hashlib
import re
import sqlite3
import time

from hockey_db import queries
from hockey_db.clocks import HALIFAX
from hockey_db.store import UNKNOWN

SCHEMA_GAME = "hockey_minor_facts/v1"
SCHEMA_FEED = "hockey_minor_facts_feed/v1"
MIN_STREAK = 2
MIN_SCORING_GP = 3
MIN_SCORING_GPG = 3.0


def game_facts(db: sqlite3.Connection, game_id: str) -> dict | None:
    """Grounded, team-level, positive-only pregame facts for one game, or None if not found."""
    card = queries.matchup(db, game_id)
    if card is None:
        return None
    game = card["game"]
    home, away = card["home"], card["away"]
    home["name"], away["name"] = _label(db, home["team"]), _label(db, away["team"])
    if home["name"] == away["name"]:
        away["name"] += " (visitors)"
    for side in (home, away):   # a source's short name can end ' - Surname' too
        side["short_name"] = side["short_name"] and side["short_name"].split(" - ")[0]
    valid_until = game["starts_at"]
    facts: list[dict] = []

    series_fact = _season_series_fact(game_id, card, valid_until)
    if series_fact is not None:
        facts.append(series_fact)

    for side_key, team in (("home", home), ("away", away)):
        record_fact = _team_record_fact(game_id, side_key, team, valid_until)
        if record_fact is not None:
            facts.append(record_fact)

        streak_fact = _streak_fact(game_id, side_key, team, card["as_of"], valid_until)
        if streak_fact is not None:
            facts.append(streak_fact)

        pace_fact = _scoring_pace_fact(game_id, side_key, team, valid_until)
        if pace_fact is not None:
            facts.append(pace_fact)

    for side in (home, away):   # a source's team id can be built from its name
        side["team"], side["brand_from"] = _opaque(side["team"]), _opaque(side["brand_from"])

    return {
        "schema": SCHEMA_GAME,
        "as_of": card["as_of"],
        "game": game,
        "home": home,
        "away": away,
        "facts": facts,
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
    games = [card for row in rows if (card := game_facts(db, row["id"])) is not None]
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
    if record is None or not record["w"]:   # positive only: a winless record is not a fact to show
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

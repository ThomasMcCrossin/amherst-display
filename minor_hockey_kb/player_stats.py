"""Normalize saved boxscore player lines and query recorded appearances."""

from collections import Counter, defaultdict

from . import game_details, reconcile
from .model import InputError, external_id, normalized, object_row, object_rows, required_text

FORMATS = ("grayjay", "hockeytech", "normalized")
STATS = ("goals", "assists", "points", "pim", "saves", "goals_against")
DECISIONS = {"W": "wins", "L": "losses", "T": "ties", "OTL": "ot_losses", "SOL": "so_losses"}


def _name(row, first, last):
    return " ".join(required_text(row[k], k) for k in (first, last) if row.get(k))


def boxscore_ref(payload, format):
    if format == "hockeytech":
        return f'id:{external_id(payload.get("game_id"))}'
    if format == "grayjay":
        game_id = game_details.body(payload, "data").get("game_id")
        if game_id is not None:
            return f"id:{external_id(game_id)}"
    return None


def _boxscore_rows(db, payload, format, source, season, game):
    if format == "normalized":
        yield from (object_row(row) for row in object_rows(payload.get("players"), "players"))
    elif format == "grayjay":
        data = game_details.body(payload, "data")
        for value in object_rows(data.get("players"), "players"):
            row = object_row(value)
            team_id = external_id(row.get("team_id"))
            team = db.execute("""
                SELECT team FROM external_teams WHERE source = ? AND season = ? AND external_id = ?
            """, (source, season, team_id)).fetchone()
            if team is None:
                raise InputError(f"unknown GrayJay team ID {team_id!r}")
            yield dict(row, id=row.get("player_id"), team=team["team"],
                       name=row.get("name") or _name(row, "first_name", "last_name"))
    else:
        summary = game_details.body(payload, "gameSummary")
        sides = tuple(required_text(payload.get(key), key) for key in ("home_team", "away_team"))
        if set(sides) != {game["home"], game["away"]}:
            raise InputError("HockeyTech home_team and away_team must identify both game teams")
        for side, team in zip(("homeTeam", "visitingTeam"), sides):
            group = object_row(summary.get(side))
            for category in ("skaters", "goalies"):
                for value in object_rows(group.get(category, []), category):
                    row = object_row(value)
                    info, stats = object_row(row.get("info")), object_row(row.get("stats"))
                    yield dict(id=info.get("id", info.get("playerId")), team=team,
                               name=_name(info, "firstName", "lastName"), goals=stats.get("goals", 0),
                               assists=stats.get("assists", 0), points=stats.get("points"),
                               pim=stats.get("penaltyMinutes", 0), saves=stats.get("saves"),
                               goals_against=stats.get("goalsAgainst"), decision=stats.get("decision"))


def _stats(row):
    count = game_details.count
    goals = count(row.get("goals", 0), "goals")
    assists = count(row.get("assists", 0), "assists")
    points = count(goals + assists, "points")
    supplied = count(row.get("points"), "points", optional=True)
    if supplied is not None and supplied != points:
        raise InputError("points must equal goals plus assists")
    decision = row.get("decision")
    if decision is not None:
        decision = required_text(decision, "goalie decision").upper()
        if decision not in DECISIONS:
            raise InputError("goalie decision must be W, L, T, OTL or SOL")
    return (goals, assists, points,
            count(row.get("pim", row.get("penalty_minutes", 0)), "pim"),
            count(row.get("saves"), "saves", optional=True),
            count(row.get("goals_against"), "goals_against", optional=True), decision)


def save_boxscore(db, payload, format, source, season, game, anchor, capture, *, provider_ref):
    fixture = (reconcile.identity("provider-fixture", season, provider_ref) if provider_ref is not None
               else reconcile.identity("anchored-fixture", *anchor))
    seen = set()
    for row in _boxscore_rows(db, payload, format, source, season, game):
        ref = external_id(row.get("id"))
        name = required_text(row.get("name"), "player name")
        team = required_text(row.get("team"), "team ID")
        if team not in (game["home"], game["away"]):
            raise InputError(f"team {team!r} did not play in this game")
        if ref in seen:
            raise InputError(f"duplicate player ID {ref!r} in boxscore")
        seen.add(ref)
        player = reconcile.identity("player", source, ref)
        stats = _stats(row)
        db.execute("""
            INSERT INTO players VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (id) DO UPDATE SET name = excluded.name, capture = excluded.capture
            WHERE (SELECT captured_at FROM captures WHERE id = excluded.capture) >=
                  (SELECT captured_at FROM captures WHERE id = players.capture)
        """, (player, source, ref, name, capture))
        db.execute("""
            INSERT INTO player_game_stats VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (fixture, player) DO UPDATE SET
                anchor_capture = excluded.anchor_capture, anchor_ref = excluded.anchor_ref,
                team = excluded.team,
                capture = excluded.capture, goals = excluded.goals,
                assists = excluded.assists, points = excluded.points, pim = excluded.pim,
                saves = excluded.saves, goals_against = excluded.goals_against, decision = excluded.decision
            WHERE (SELECT captured_at FROM captures WHERE id = excluded.capture) >=
                  (SELECT captured_at FROM captures WHERE id = player_game_stats.capture)
        """, (fixture, *anchor, player, provider_ref, team, capture, *stats))
    return len(seen)


def player_lines(db, games, season, *, player=None):
    lines = {}
    for game, row in game_details.current_rows(db, games, season, "player_game_stats", player=player):
        if game["status"] == "final":
            key = game["id"], row["player"]
            lines.setdefault(key, dict(row, game=game["id"], start=game["start"]))
    return sorted(lines.values(), key=lambda line: (line["start"], line["game"]))


def _totals(lines):
    totals = {stat: sum(line[stat] or 0 for line in lines) for stat in STATS}
    decisions = Counter(line["decision"] for line in lines)
    totals.update({label: decisions[key] for key, label in DECISIONS.items()})
    return dict(totals, games=len(lines))


def player_totals(lines, player):
    return dict(_totals(lines), **player)


def _ranked_teams(db, lines, limit):
    groups = defaultdict(list)
    for line in lines:
        groups[line["team"], line["player"]].append(line)
    names = dict(db.execute("SELECT id, name FROM players"))
    teams = defaultdict(list)
    for (team, player), group in groups.items():
        if any(line["points"] for line in group):
            teams[team].append(dict(_totals(group), id=player, name=names[player]))
    return {
        team: sorted(rows, key=lambda r: (
            -r["points"], -r["goals"], normalized(r["name"]), r["id"],
        ))[:limit]
        for team, rows in teams.items()
    }


def leaders(db, games, season, team, limit):
    limit = game_details.checked_limit(limit)
    if db.execute("SELECT 1 FROM teams WHERE id = ? AND season = ?", (team, season)).fetchone() is None:
        raise InputError(f"unknown team {team!r} for season {season!r}")
    lines = [line for line in player_lines(db, games, season) if line["team"] == team]
    return _ranked_teams(db, lines, limit).get(team, []) if lines else []


def board_leaders(db, games, season, limit):
    limit = game_details.checked_limit(limit)
    lines = player_lines(db, games, season)
    return _ranked_teams(db, lines, limit) if lines else {}


def streaks(lines):
    result = {}
    for stat in ("goals", "assists", "points"):
        current = longest = 0
        for line in lines:
            current = current + 1 if line[stat] else 0
            longest = max(current, longest)
        result[stat] = {"current": current, "longest": longest}
    return result

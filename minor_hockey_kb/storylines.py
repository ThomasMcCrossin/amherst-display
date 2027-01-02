"""Build review candidates for a scheduled minor-hockey game from local KB evidence."""

import json
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from itertools import takewhile

from . import player_stats
from .game_details import checked_limit
from .model import InputError, required_text, timestamp
from .reconcile import identity

SCHEDULE_AGE = timedelta(days=7)
HISTORY_AGE = timedelta(days=120)
FORM_AGE = timedelta(days=21)
CARD_AGE = timedelta(hours=24)


def _iso(value):
    return value.isoformat(timespec="microseconds")


def _date(value):
    return datetime.fromisoformat(value)


def _sides(game, team):
    return (game["home_score"], game["away_score"]) if team == game["home"] else (
        game["away_score"], game["home_score"],
    )


def _observations(db, season):
    return {
        (row["capture"], row["external_id"]): row
        for row in db.execute("""
            SELECT o.capture, o.external_id, o.status, o.tournament, c.source, c.source_url,
                c.format, c.captured_at
            FROM game_observations AS o JOIN captures AS c ON c.id = o.capture
            WHERE c.season = ?
        """, (season,))
    }


def _game_refs(game, observations, *, schedule_only=False):
    schedules = [observations[s["schedule_capture"], s["external_id"]] for s in game["sources"]]
    # Same ordering as reconcile.schedule_order, applied to the archived schedule observations.
    schedule = max(schedules, key=lambda row: (
        row["captured_at"], row["format"] == "grayjay", row["source"], row["external_id"],
    ))
    rows = [schedule]
    if not schedule_only:
        rows.extend(observations[s["capture"], s["external_id"]] for s in game["sources"])
    refs = {
        (row["capture"], row["external_id"]): {
            "table": "game_observations", "game_id": game["id"], "capture": row["capture"],
            "external_id": row["external_id"], "source": row["source"], "captured_at_utc": row["captured_at"],
        }
        for row in rows
    }
    event = None
    if schedule["tournament"] and schedule["source_url"]:
        event = schedule["source"], schedule["source_url"], schedule["tournament"]
    return list(refs.values()), event


def _stat_ref(line):
    return {
        "table": "player_game_stats", "game_id": line["game"], "fixture": line["fixture"],
        "player_id": line["player"], "capture": line["capture"], "source": line["detail_source"],
        "captured_at_utc": line["captured_at"],
    }


def _verified_line(game, line, team):
    # A detail row needs a provider claim/link, or an anchor from its own native schedule source.
    if line["team"] != team or not (
        line["provider_ref"] or (line["detail_source"] == line["anchor_source"] and
                                 line["anchor_ref"].startswith("id:"))
    ):
        return False
    scored, conceded = _sides(game, team)
    return line["points"] <= scored and (line["goals_against"] is None or line["goals_against"] <= conceded)


def _through(games, predicate):
    return list(takewhile(predicate, games))


def _options(target, history, lines, recent, events, divisions):
    """Yield scoped facts and their evidence, with copy from fixed positive templates."""
    home, away = target["home"], target["away"]
    matchup = {home, away}
    meetings = [game for game in history if {game["home"], game["away"]} == matchup]
    # An intervening unresolved or stale fixture breaks the known series.
    series = _through(meetings, lambda game: recent(game, HISTORY_AGE))
    wins = sum(_sides(game, home)[0] > _sides(game, home)[1] for game in series)
    losses = sum(_sides(game, home)[0] < _sides(game, home)[1] for game in series)
    ties = sum(_sides(game, home)[0] == _sides(game, home)[1] for game in series)
    if len(series) == len(meetings) and wins == losses and wins > 0:
        record = f"{wins}–{wins}–{ties}" if ties else f"{wins}–{wins}"
        yield ("series_split", None, None, 90, f"Season series tied at {record}",
               series, [], HISTORY_AGE)
    if series and series[0]["decision"] in ("OT", "SO"):
        decider = {"OT": "overtime", "SO": "a shootout"}[series[0]["decision"]]
        yield ("extra_time_rematch", None, None, 85, f"Last meeting decided in {decider}",
               series[:1], [], HISTORY_AGE)
    close = _through(series, lambda game: abs(game["home_score"] - game["away_score"]) <= 1)
    if len(close) >= 2:
        yield ("close_rematch", None, None, 75, f"Last {len(close)} meetings separated by one goal or fewer",
               close, [], HISTORY_AGE)

    for team in sorted(matchup):
        played = [game for game in history if team in (game["home"], game["away"])]
        form = _through(played, lambda game: recent(game, FORM_AGE))
        unbeaten = _through(form, lambda game: _sides(game, team)[0] >= _sides(game, team)[1])
        if len(unbeaten) >= 3 and any(_sides(game, team)[0] > _sides(game, team)[1] for game in unbeaten):
            yield ("unbeaten_run", team, None, 80, f"Unbeaten in {len(unbeaten)} straight games",
                   unbeaten, [], FORM_AGE)
        defense = _through(form, lambda game: _sides(game, team)[1] <= 1)
        if len(defense) >= 3:
            yield ("defensive_run", team, None, 74, f"Held opponents to one goal or fewer in {len(defense)} straight games",
                   defense, [], FORM_AGE)
        event = events[target["id"]]
        # An unknown event does not prove a game belongs outside the tournament run.
        tournament_games = [g for g in played if events[g["id"]] in (None, event)] if event else []
        for scope, score, games, label in (
            ("tournament", 82, tournament_games, "tournament games"),
            ("division", 71, [g for g in played if divisions[g["home"]] == divisions[g["away"]]],
             f"games against {divisions[team]} opponents"),
            ("home", 72, [g for g in played if g["home"] == team] if team == home else [], "home games"),
        ):
            burst = _through(games, lambda game: (
                recent(game, FORM_AGE) and _sides(game, team)[0] >= 4 and
                (scope != "tournament" or events[game["id"]] == event)
            ))
            if len(burst) >= 2:
                yield (f"{scope}_scoring", team, None, score,
                       f"Four or more goals in {len(burst)} straight {label}", burst, [], FORM_AGE)
        if not form:
            continue
        latest = form[0]
        for player, line in sorted(lines[latest["id"]].items()):
            if not _verified_line(latest, line, team):
                continue
            if line["goals"] >= 3:
                label = "A hat trick" if line["goals"] == 3 else f'{line["goals"]} goals'
                yield ("hat_trick", team, player, 92, f"{label} in the last game", [latest], [line], FORM_AGE)
            saves = line["saves"] or 0
            if saves and line["goals_against"] == 0 and _sides(latest, team)[1] == 0:
                yield ("shutout_saves", team, player, 91, f"{saves} saves in a team shutout",
                       [latest], [line], FORM_AGE)
            elif saves >= 25 and line["goals_against"] is not None:
                yield ("goalie_saves", team, player, 73, f"{saves} saves in the last game",
                       [latest], [line], FORM_AGE)
            streak = []
            for game in form:
                stat = lines[game["id"]].get(player)
                if stat is None or not stat["points"] or not _verified_line(game, stat, team):
                    break
                streak.append(stat)
            if len(streak) >= 3:
                yield ("point_streak", team, player, 88, f"Points in {len(streak)} straight games",
                       form[:len(streak)], streak, FORM_AGE)


def _build_storylines(db, games, *, season, game_id, as_of, limit):
    target = next((game for game in games if game["id"] == game_id), None)
    if target is None:
        raise InputError(f"unknown game {game_id!r} in season {season!r}")

    candidates = []
    result = dict(schema_version=1, season=season, game_id=game_id, as_of_utc=_iso(as_of), candidates=candidates)
    start = _date(target["start"])
    if target["status"] != "scheduled" or start <= as_of:
        return result

    observations = _observations(db, season)
    target_refs, target_event = _game_refs(target, observations, schedule_only=True)
    schedule_date = _date(target_refs[0]["captured_at_utc"])
    if not as_of - SCHEDULE_AGE < schedule_date <= as_of:
        return result

    matchup = {target["home"], target["away"]}
    relevant = [game for game in reversed(games) if matchup.intersection((game["home"], game["away"]))]
    slots = Counter((team, game["start"]) for game in games for team in (game["home"], game["away"]))

    def unambiguous_slot(game):
        return all(slots[team, game["start"]] == 1 for team in (game["home"], game["away"]))

    if not unambiguous_slot(target):
        return result
    history = [game for game in relevant if _date(game["start"]) <= as_of]
    events, refs = {game_id: target_event}, {}
    for game in history:
        refs[game["id"]], events[game["id"]] = _game_refs(game, observations)

    def recent(game, age):
        when = _date(game["start"])
        if game["status"] != "final" or when <= as_of - age or not unambiguous_slot(game):
            return False
        for ref in refs[game["id"]]:
            observation = observations[ref["capture"], ref["external_id"]]
            captured = _date(ref["captured_at_utc"])
            if not as_of - age < captured <= as_of or (observation["status"] == "final" and captured <= when):
                return False
        return True

    lines = defaultdict(dict)
    for line in player_stats.player_lines(db, history, season):
        lines[line["game"]][line["player"]] = line
    divisions = dict(db.execute("SELECT id, division FROM teams WHERE season = ?", (season,)))

    ranked = []
    for angle, team, player, score, headline, evidence, stats, age in _options(
        target, history, lines, recent, events, divisions,
    ):
        stat_refs = [_stat_ref(line) for line in stats]
        dates = [_date(ref["captured_at_utc"]) for ref in stat_refs]
        if any(not as_of - age < date <= as_of or date <= _date(line["start"])
               for date, line in zip(dates, stats)):
            continue
        game_refs = [ref for game in evidence for ref in refs[game["id"]]]
        evidence_dates = dates + [_date(ref["captured_at_utc"]) for ref in game_refs]
        expires = min(start, schedule_date + SCHEDULE_AGE, as_of + CARD_AGE,
                      min(evidence_dates + [_date(game["start"]) for game in evidence]) + age)
        strength = len(evidence)
        if angle in ("hat_trick", "shutout_saves", "goalie_saves"):
            strength = stats[0]["goals" if angle == "hat_trick" else "saves"]
        team_refs = []
        if angle == "division_scoring":
            teams = {key for game in evidence for key in (game["home"], game["away"])}
            team_refs = [dict(table="teams", team_id=key, season=season, division=divisions[key])
                         for key in sorted(teams)]
        candidate = {
            "id": identity("storyline", game_id, angle, team, player),
            "angle": angle, "team_id": team, "player_id": player, "headline": headline,
            "source_refs": target_refs + game_refs + stat_refs + team_refs,
            "revision_utc": _iso(max([schedule_date, *evidence_dates])),
            "expires_at_utc": _iso(expires), "notability_score": score,
        }
        ranked.append((-score, -strength, candidate["id"], candidate))

    angles, subjects = set(), set()
    for _, _, _, candidate in sorted(ranked, key=lambda item: item[:3]):
        angle = candidate["angle"]
        subject = ("player", candidate["player_id"]) if candidate["player_id"] else ("team", candidate["team_id"])
        if angle in angles or subject in subjects:
            continue
        angles.add(angle)
        subjects.add(subject)
        candidates.append(candidate)
        if len(candidates) == limit:
            break
    return result


def query(kb, *, season, game_id, as_of_utc=None, limit=8):
    season = required_text(season, "season")
    game_id = required_text(game_id, "canonical game ID")
    as_of = datetime.now(timezone.utc) if as_of_utc is None else _date(timestamp(as_of_utc))
    limit = checked_limit(limit)
    with kb.db:
        kb.db.execute("BEGIN")
        # Historical player revisions can be overwritten in the projection.
        newer = kb.db.execute("""
            SELECT 1 FROM captures WHERE season = ? AND captured_at > ? AND format NOT LIKE 'scoresight:%'
            LIMIT 1
        """, (season, _iso(as_of))).fetchone()
        if newer is not None:
            raise InputError("as-of precedes a capture in this season; use a matching KB revision")
        return _build_storylines(kb.db, kb.games(season=season), season=season, game_id=game_id,
                                as_of=as_of, limit=limit)


def validate(kb, payload, *, season, game_id, as_of_utc=None, limit=8):
    """Reject edited copy/evidence and candidates expired at the validation time."""
    if not isinstance(payload, dict):
        raise InputError("storyline payload must be a JSON object")
    checked_at = datetime.now(timezone.utc) if as_of_utc is None else _date(timestamp(as_of_utc))
    generated_at = _date(timestamp(payload.get("as_of_utc")))
    if generated_at > checked_at:
        raise InputError("storyline payload was generated in the future")
    expected = query(kb, season=season, game_id=game_id, as_of_utc=_iso(generated_at), limit=limit)
    try:
        actual = json.dumps(payload, sort_keys=True, allow_nan=False)
    except (TypeError, ValueError) as err:
        raise InputError("storyline payload must be JSON") from err
    if actual != json.dumps(expected, sort_keys=True):
        raise InputError("storyline payload does not match verified candidates for this KB revision and as-of")
    if any(_date(candidate["expires_at_utc"]) <= checked_at for candidate in expected["candidates"]):
        raise InputError("storyline payload contains expired candidates")

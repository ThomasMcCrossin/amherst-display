"""Normalize saved ScoreSight snapshots while retaining the observed clock basis."""

import re

from . import game_details
from .model import InputError, external_id, object_row, object_rows, required_text, timestamp


def _clock(row):
    period = game_details.count(row.get("period"), "period", optional=True)
    if period == 0:
        raise InputError("period must be positive")
    clock = row.get("clock")
    if clock is None:
        return period, None, None
    clock = object_row(clock)
    basis = clock.get("basis")
    if period is None or basis not in ("remaining", "elapsed"):
        raise InputError("a clock requires a period and a remaining or elapsed basis")
    value = clock.get("seconds")
    if isinstance(value, str) and (parts := re.fullmatch(r"([0-9]{1,7}):([0-5][0-9])", value)):
        value = int(parts[1]) * 60 + int(parts[2])
    return period, game_details.count(value, "clock seconds"), basis


def save_events(db, payload, game, anchor, capture, captured_at, source):
    snapshot = payload.get("snapshot")
    rows = [] if snapshot is None else [(object_row(snapshot), "clock")]
    for value in object_rows(payload.get("events", []), "events"):
        row = object_row(value)
        kind = row.get("kind")
        if kind not in ("goal", "penalty"):
            raise InputError("event kind must be goal or penalty")
        rows.append((row, kind))
    if not rows:
        raise InputError("ScoreSight capture requires a snapshot or events")
    seen = set()
    for row, kind in rows:
        observed = timestamp(row.get("observed_at", captured_at))
        event_id = observed if kind == "clock" and "id" not in row else external_id(row.get("id"))
        if (kind, event_id) in seen:
            raise InputError(f"duplicate ScoreSight {kind} ID {event_id!r}")
        seen.add((kind, event_id))
        status = row.get("status")
        team = row.get("team")
        if kind == "clock":
            if status not in ("live", "final") or team is not None:
                raise InputError("clock snapshot requires live/final status and no event team")
        elif status is not None or (team is not None and team not in (game["home"], game["away"])):
            raise InputError("goal/penalty requires a game team or no team, and no snapshot status")
        home_score = game_details.count(row.get("home_score"), "home score", optional=True)
        away_score = game_details.count(row.get("away_score"), "away score", optional=True)
        if (home_score is None) != (away_score is None):
            raise InputError("home and away scores must be supplied together")
        if home_score is not None:
            home = required_text(payload.get("home_team"), "ScoreSight home team")
            if home not in (game["home"], game["away"]):
                raise InputError(f"ScoreSight home team {home!r} did not play in this game")
            # Keep score orientation independent of the current preferred schedule source.
            score_team = home
        else:
            score_team = None
        db.execute("""
            INSERT INTO scoresight_events VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (anchor_capture, anchor_ref, source, kind, event_id) DO UPDATE SET
                capture = excluded.capture, observed_at = excluded.observed_at, period = excluded.period,
                clock_seconds = excluded.clock_seconds, clock_basis = excluded.clock_basis, status = excluded.status,
                team = excluded.team, home_score = excluded.home_score, away_score = excluded.away_score,
                score_home_team = excluded.score_home_team
            WHERE (SELECT captured_at FROM captures WHERE id = excluded.capture) >=
                  (SELECT captured_at FROM captures WHERE id = scoresight_events.capture)
        """, (*anchor, capture, source,
              kind, event_id, observed, *_clock(row), status, team, home_score, away_score, score_team))
    return len(seen)


def recent_events(db, games, season, limit):
    limit = game_details.checked_limit(limit)
    events = {}
    for game, row in game_details.current_rows(db, games, season, "scoresight_events"):
        key = game["id"], row["source"], row["kind"], row["event_id"]
        if key in events:
            continue
        event = {field: row[field] for field in (
            "source", "kind", "event_id", "observed_at", "period", "clock_seconds",
            "clock_basis", "status", "team", "home_score", "away_score",
        )}
        if row["score_home_team"] is not None and row["score_home_team"] != game["home"]:
            event["home_score"], event["away_score"] = event["away_score"], event["home_score"]
        events[key] = dict(event, game=game["id"])
    return sorted(events.values(), key=lambda e: (
        e["observed_at"], e["game"], e["source"], e["kind"], e["event_id"],
    ), reverse=True)[:limit]

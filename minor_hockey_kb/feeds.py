"""Convert saved GrayJay and display payloads to common feed rows."""

from dataclasses import dataclass
from datetime import datetime, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .model import InputError, external_id, object_row, object_rows, required_text, timestamp


@dataclass(frozen=True)
class TeamRef:
    name: str | None
    id: str | None = None


@dataclass(frozen=True)
class GameRow:
    id: str | None
    division: str
    start: str
    home: TeamRef
    away: TeamRef
    status: str
    home_score: int | None
    away_score: int | None
    decision: str | None
    venue: str | None


def score(value):
    if isinstance(value, str) and value.isascii() and value.isdecimal() and len(value) <= 18:
        value = int(value)
    if type(value) is not int or not 0 <= value < 10**18:
        raise InputError("final requires two non-negative integer scores")
    return value


def team_ref(name, id_=None):
    id_ = external_id(id_) if id_ is not None else None
    if name is not None:
        name = required_text(name, "team name")
    if name is None and id_ is None:
        raise InputError("team name or source team ID is required")
    return TeamRef(name, id_)


def grayjay_start(row):
    epoch = row.get("game_start_timestamp")
    try:
        if epoch is not None and type(epoch) in (int, float, str):
            return timestamp(datetime.fromtimestamp(float(epoch), timezone.utc).isoformat())
        if epoch is not None:
            raise ValueError
        local = datetime.fromisoformat(f'{row["game_date"]}T{row["game_start_time"]}')
        zone = ZoneInfo(row.get("venue_tz") or "America/Halifax")
        early = local.replace(tzinfo=zone, fold=0)
        late = local.replace(tzinfo=zone, fold=1)
        if local.tzinfo is None and early.utcoffset() == late.utcoffset():
            return timestamp(early.isoformat())
    except (KeyError, ValueError, OverflowError, OSError, TypeError, ZoneInfoNotFoundError):
        pass
    raise InputError("invalid GrayJay start or ambiguous venue wall time")


def game_row(row, format_):
    row = object_row(row)
    if format_ == "grayjay":
        if str(row.get("game_date_tba")) == "1":
            raise InputError("start time is TBA")
        status = {"0": "scheduled", "1": "final", "2": "live"}.get(str(row.get("game_locked", 0)))
        home = team_ref(row.get("team_b_name"), row.get("team_b_id"))
        away = team_ref(row.get("team_a_name"), row.get("team_a_id"))
        scores = tuple(
            row.get(f"goals_{side}") if row.get(f"goals_{side}") is not None
            else row.get(f"game_team_{side}_score")
            for side in ("b", "a")
        )
        ref = external_id(row.get("game_id"))
        division, start, venue = row.get("league_name"), grayjay_start(row), row.get("venue_name")
    elif format_ == "bluenose":
        if row.get("tba") is True:
            raise InputError("start time is TBA")
        status = row.get("status")
        home, away = team_ref(row.get("home")), team_ref(row.get("away"))
        scores = row.get("home_score"), row.get("away_score")
        ref = external_id(row.get("id"))
        division, start, venue = row.get("division"), timestamp(row.get("start")), row.get("venue")
    else:
        status, ref, scores = "scheduled", None, (None, None)
        home, away = team_ref(row.get("home_team")), team_ref(row.get("away_team"))
        division, start, venue = row.get("league"), timestamp(row.get("start")), row.get("location")

    if status not in ("scheduled", "live", "final"):
        raise InputError("unrecognized game status")
    decision = None
    if status == "final":
        scores = tuple(score(value) for value in scores)
        marker = row.get("decision")
        if marker is not None:
            decision = required_text(marker, "decision").upper()
            if decision not in ("REG", "OT", "SO"):
                raise InputError("decision must be REG, OT or SO")
            if scores[0] == scores[1] and decision in ("OT", "SO"):
                raise InputError("an OT or SO decision requires a winner")
    else:
        scores = None, None
    if venue is not None:
        venue = required_text(venue, "venue")
    return GameRow(ref, division, start, home, away, status, *scores, decision, venue)


def unpack(payload, format_):
    payload = object_row(payload)
    if format_ == "grayjay":
        if payload.get("status") != "success":
            raise InputError("GrayJay response must have success status")
        return object_rows(payload.get("data"), "GrayJay data"), [], None
    if format_ == "bluenose":
        tournament = object_row(payload.get("tournament"))
        name = required_text(tournament.get("name"), "tournament name")
        divisions = object_rows(payload.get("divisions"), "divisions")
        return object_rows(payload.get("games"), "games"), divisions, name
    if format_ == "ccmha":
        return object_rows(payload.get("games"), "games"), [], None
    raise InputError(f"unsupported format {format_!r}")

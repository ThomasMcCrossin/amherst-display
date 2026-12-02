"""Link verified source game IDs and project independent reports conservatively."""

import hashlib
import json
from collections import defaultdict
from datetime import datetime
from itertools import combinations
from zoneinfo import ZoneInfo

from .model import InputError, external_id, object_row, object_rows, required_text, slug


def identity(*parts):
    value = json.dumps(parts, separators=(",", ":"))
    return hashlib.sha256(value.encode()).hexdigest()


def claims_for_ref(db, season, source, ref):
    return {
        (row["team_one"], row["team_two"])
        for row in db.execute("""
            SELECT DISTINCT g.team_one, g.team_two
            FROM game_observations AS o JOIN captures AS c ON c.id = o.capture
            JOIN games AS g ON g.id = o.game
            WHERE c.season = ? AND c.source = ? AND o.external_id = ?
        """, (season, source, ref))
    }


def load_links(db, rows):
    for value in object_rows(rows, "game_links"):
        row = object_row(value)
        season, link = required_text(row.get("season"), "season"), slug(row.get("id"))
        teams = tuple(sorted(slug(team) for team in object_rows(row.get("teams"), "linked teams")))
        if len(teams) != 2 or teams[0] == teams[1]:
            raise InputError("game link requires two distinct teams")
        same_division = db.execute("""
            SELECT 1 FROM teams WHERE season = ? AND id IN (?, ?)
            GROUP BY division HAVING COUNT(*) = 2
        """, (season, *teams)).fetchone()
        if same_division is None:
            raise InputError("linked teams must exist in the same season and division")

        existing = db.execute(
            "SELECT team_one, team_two FROM game_links WHERE season = ? AND id = ?", (season, link),
        ).fetchone()
        if existing is not None and tuple(existing) != teams:
            raise InputError(f"game link {link!r} cannot change teams")
        db.execute("INSERT OR IGNORE INTO game_links VALUES (?, ?, ?, ?)", (season, link, *teams))

        sources = object_row(row.get("sources"))
        if len(sources) < 2:
            raise InputError("game link requires IDs from at least two sources")
        seen = set()
        for value, id_ in sources.items():
            source = required_text(value, "source")
            if source in seen:
                raise InputError(f"duplicate game link source {source!r}")
            seen.add(source)
            ref = f"id:{external_id(id_)}"
            if claims_for_ref(db, season, source, ref) - {teams}:
                raise InputError(f"source game {source}/{ref} conflicts with linked teams")
            db.execute("INSERT OR IGNORE INTO source_game_links VALUES (?, ?, ?, ?)", (season, source, ref, link))
            bound = db.execute("""
                SELECT link FROM source_game_links WHERE season = ? AND source = ? AND external_id = ?
            """, (season, source, ref)).fetchone()
            if bound is None or bound["link"] != link:
                raise InputError(f"source game {source}/{ref} conflicts with an existing link")


def validate_claim(db, season, source, ref, teams):
    existing = claims_for_ref(db, season, source, ref)
    linked = db.execute("""
        SELECT g.team_one, g.team_two FROM source_game_links AS s
        JOIN game_links AS g ON g.season = s.season AND g.id = s.link
        WHERE s.season = ? AND s.source = ? AND s.external_id = ?
    """, (season, source, ref)).fetchone()
    if existing - {teams} or (linked is not None and tuple(linked) != teams):
        raise InputError(f"source game {source}/{ref} conflicts with its established matchup")


def game_groups(rows, season):
    linked = defaultdict(list)
    units = []
    for row in rows:
        if row["link"] is None or row["matchups"] > 1:
            units.append([row])
        else:
            linked[row["link"]].append(row)
    units.extend(linked.values())

    zone = ZoneInfo("America/Halifax")
    by_slot, observed_slots, by_matchup_day = defaultdict(list), defaultdict(list), defaultdict(list)
    displayed_slots = []
    native_sources = [
        {row["source"] for row in unit if row["external_id"].startswith("id:")}
        for unit in units
    ]
    daily_ids = defaultdict(set)
    identified_starts, anonymous_starts = defaultdict(set), defaultdict(set)

    def slot_key(start, matchup):
        return start, datetime.fromisoformat(start).astimezone(zone).date(), matchup

    for index, unit in enumerate(units):
        latest = max(unit, key=schedule_order)
        matchup = (latest["team_one"], latest["team_two"])
        displayed = slot_key(latest["scheduled_start"], matchup)
        displayed_slots.append(displayed)
        by_slot[displayed].append(index)
        slots = set()
        for row in unit:
            native = row["external_id"].startswith("id:")
            for start in row["historical_starts"].split(","):
                slot = slot_key(start, matchup)
                slots.add(slot)
                scope = (slot[1], matchup, row["source"])
                if native:
                    daily_ids[scope].add(row["external_id"])
                    identified_starts[scope].add(start)
                else:
                    anonymous_starts[scope].add(start)
        for slot in slots:
            observed_slots[slot].append(index)
        for day in {slot[1] for slot in slots}:
            by_matchup_day[(day, matchup)].append(index)

    # Keep distinct IDs as evidence even after either game moves. An ID-less
    # report at a known start is consistent with another view of that game.
    ambiguous = {
        (scope[0], scope[1])
        for scope in daily_ids.keys() | anonymous_starts.keys()
        if len(daily_ids[scope]) + len(anonymous_starts[scope] - identified_starts[scope]) > 1
    }

    # Display dates are irrelevant to existing doubts about game identity.
    def possible_duplicates(members):
        return (
            (left, right) for left, right in combinations(members, 2)
            if native_sources[left].isdisjoint(native_sources[right])
        )

    reused_ids = {index for index, unit in enumerate(units) if unit[0]["matchups"] > 1}
    blocked = reused_ids | {
        member for scope in ambiguous
        for pair in possible_duplicates(by_matchup_day[scope])
        for member in pair
    }
    for members in observed_slots.values():
        for left, right in possible_duplicates(members):
            if displayed_slots[left] != displayed_slots[right]:
                blocked.update((left, right))

    for (start, _, matchup), candidates in by_slot.items():
        anchors = sum(units[index][0]["link"] is not None for index in candidates)
        claims = [row for index in candidates for row in units[index]]
        sources = [row["source"] for row in claims if row["external_id"].startswith("id:")]
        can_merge = (
            anchors <= 1 and blocked.isdisjoint(candidates) and len(sources) == len(set(sources))
        )
        slot_id = identity(season, start, *matchup)
        if can_merge:
            link = next((row["link"] for row in claims if row["link"] is not None), None)
            yield identity("linked", season, link) if link is not None else slot_id, claims, False
            continue

        disputed = {member for pair in possible_duplicates(candidates) for member in pair}
        for index in candidates:
            unit = units[index]
            row = unit[0]
            link = row["link"]
            if index in reused_ids:
                key = identity("source-conflict", season, row["source"], row["external_id"], *matchup)
                yield key, unit, True
            elif link is not None:
                yield identity("linked", season, link), unit, False
            else:
                key = slot_id if len(candidates) == 1 else identity(
                    "source", season, slot_id, row["source"], row["external_id"],
                )
                yield key, unit, index in blocked or index in disputed


def schedule_order(row):
    return row["schedule_captured_at"], row["schedule_format"] == "grayjay", row["source"], row["external_id"]

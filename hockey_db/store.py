"""The open database during a build, and the few ways sources write to it."""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from pathlib import Path

from hockey_db.archive import Archive

SCHEMA = Path(__file__).with_name("schema.sql")
UNKNOWN = "?"   # a team or division a source mentions by id before any file has named it


class Db:
    def __init__(self, path: Path | str) -> None:
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.aliases: dict[str, str] = {}   # a club's known name, casefolded -> its slug
        self.db.executescript(SCHEMA.read_text())

    # --- rows ----------------------------------------------------------------

    def put(self, table: str, key: tuple[str, ...] = (), **row) -> int:
        """Insert, or with ``key`` update the row that has it. A null never erases what is known."""
        columns = ", ".join(f'"{c}"' for c in row)
        clause = ""
        if key:
            changes = ", ".join(f'"{c}" = COALESCE(excluded."{c}", "{c}")' for c in row if c not in key)
            clause = f" ON CONFLICT ({', '.join(key)}) DO " + (f"UPDATE SET {changes}" if changes else "NOTHING")
        return self.db.execute(f"INSERT INTO {table} ({columns}) VALUES ({', '.join('?' * len(row))}){clause}",
                               tuple(row.values())).lastrowid

    def one(self, sql: str, *args):
        row = self.db.execute(sql, args).fetchone()
        return row[0] if row else None

    def read(self, archive: Archive, path: Path, source: str, kind: str, captured_at: int | None = None):
        """One saved JSON file, and a source_files row that says it was used."""
        data = path.read_bytes()
        value = json.loads(data)
        self.put("source_files", ("path",), source=source, kind=kind, path=archive.name(path),
                 sha256=hashlib.sha256(data).hexdigest(), captured_at=captured_at)
        return value

    # --- teams and clubs -----------------------------------------------------

    def team(self, source: str, season: str, ref, name: str = UNKNOWN, division: str = UNKNOWN, *, hide=False) -> str:
        """The team a source calls ``ref``: the known one, or a new one with the club its name begins with."""
        ref = str(ref)
        found = self.one("SELECT team FROM external_teams WHERE source = ? AND season = ? AND external_id = ?",
                         source, season, ref)
        if found is None:
            found = f"{source}-{season}-{ref}"
            self.put("teams", ("id",), id=found, season=season, division=division, name=name,
                     organization=self._club_or_own(found, name))
            self.put("external_teams", source=source, season=season, external_id=ref, team=found)
        elif name != UNKNOWN and self.one("SELECT name FROM teams WHERE id = ?", found) == UNKNOWN:
            self.db.execute("UPDATE teams SET name = ?, organization = ? WHERE id = ?",
                            (name, self._club_or_own(found, name), found))
        if division != UNKNOWN:
            self.db.execute("UPDATE teams SET division = ? WHERE id = ? AND division = ?", (division, found, UNKNOWN))
        if hide:
            self.db.execute("UPDATE teams SET hide_names = 1 WHERE id = ?", (found,))
        return found

    def _club_or_own(self, team: str, name: str) -> str:
        club = self.club(name)
        if club is None:
            club = team
            self.put("organizations", ("slug",), slug=club, name=name)
            if name != UNKNOWN:
                self.db.execute("UPDATE organizations SET name = ? WHERE slug = ?", (name, club))
        return club

    def club(self, name: str) -> str | None:
        """The club whose known alias starts this team's name, once an age group such as 'U13C' is dropped."""
        words = re.sub(r"\bu ?\d+ ?(aaa|aa|a|b|c|d)?\b", " ", name.casefold()).split()
        for n in range(len(words), 0, -1):
            if " ".join(words[:n]) in self.aliases:
                return self.aliases[" ".join(words[:n])]
        return None

    # --- people --------------------------------------------------------------

    def person(self, source: str, ref, name: str | None) -> int:
        """The person with this id at this source. Two ids become one person only by a recorded decision."""
        found = self.one("SELECT person FROM person_ids WHERE source = ? AND external_id = ?", source, str(ref))
        if found is None:
            found = self.put("people", name=name or f"#{ref}")
            self.put("person_ids", source=source, external_id=str(ref), person=found)
        elif name and not name.startswith("#"):
            self.db.execute("UPDATE people SET name = ? WHERE id = ?", (name, found))
        return found

    def cast(self, event: str, role: str, person: int | None, team: str | None = None) -> None:
        """Who did what. ``team`` is the player's own; by default the team the event belongs to."""
        if person:
            self.put("event_people", ("event", "role"), event=event, role=role, person=person,
                     team=team or self.one("SELECT team FROM events WHERE id = ?", event))

    # --- games ---------------------------------------------------------------

    def ref(self, source: str, ref, game: str) -> None:
        """This source's listing is this game. A person's same-game decision, read first, is not replaced."""
        self.db.execute("INSERT INTO game_refs (source, external_id, game) VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
                        (source, str(ref), game))

    def elsewhere(self, source: str, ref) -> str | None:
        """The game a person said this source's listing really is, if it is not its own."""
        game = self.one("SELECT game FROM game_refs WHERE source = ? AND external_id = ?", source, str(ref))
        return game if game and game != f"{source}:{ref}" else None

    def other_team(self, game: str, team: str) -> str | None:
        return self.one("SELECT CASE WHEN home = ? THEN away ELSE home END FROM games WHERE id = ?", team, game)

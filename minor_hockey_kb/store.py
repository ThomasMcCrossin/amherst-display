"""SQLite-backed offline imports and the public knowledge base queries."""

import hashlib
import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path

from . import catalog, feeds, reconcile, snapshot
from .model import InputError, division_key, normalized, object_row, object_rows
from .model import required_text, timestamp


def _invalid_json_constant(value):
    raise InputError(f"{value} is not valid JSON")


class KnowledgeBase:
    def __init__(self, path, *, read_only=False, initialize=True, immutable=False):
        if read_only or not initialize:
            mode = "ro" if read_only else "rw"
            uri = Path(path).resolve().as_uri() + f"?mode={mode}"
            if read_only and immutable:
                uri += "&immutable=1"
            self.db = sqlite3.connect(uri, uri=True)
        else:
            self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        try:
            if not read_only:
                self.db.execute("PRAGMA foreign_keys = ON")
                if initialize:
                    self.db.executescript(self._schema())
        except Exception:
            self.db.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.db.close()

    @staticmethod
    def _schema():
        return Path(__file__).with_name("schema.sql").read_text()

    @contextmanager
    def _write(self, *, initialize=False):
        # Serialize identity resolution with the writes it relies on.
        with self.db:
            if initialize:
                self.db.executescript("BEGIN IMMEDIATE;\n" + self._schema())
            else:
                self.db.execute("BEGIN IMMEDIATE")
            yield

    @contextmanager
    def _row(self):
        self.db.execute("SAVEPOINT feed_row")
        try:
            yield
        except InputError:
            self.db.execute("ROLLBACK TO feed_row")
            raise
        finally:
            self.db.execute("RELEASE feed_row")

    def import_catalog(self, payload):
        with self._write():
            catalog.load_catalog(self.db, payload)
            reconcile.load_links(self.db, payload.get("game_links", []))

    def ingest(self, raw, *, format, source, season, captured_at=None, source_url=None):
        with self._write():
            return self._ingest(raw, format=format, source=source, season=season,
                                captured_at=captured_at, source_url=source_url)

    def _ingest(self, raw, *, format, source, season, captured_at=None, source_url=None, fetched_at=None):
        source, season = required_text(source, "source"), required_text(season, "season")
        payload = json.loads(raw, parse_constant=_invalid_json_constant if fetched_at is not None else None)
        games, divisions, tournament = feeds.unpack(payload, format)
        if captured_at is None:
            if fetched_at is None:
                captured_at = payload.get("fetched_at") or payload.get("generated_at")
            else:
                captured_at = next((payload[field] for field in ("fetched_at", "generated_at")
                                    if payload.get(field) is not None), fetched_at)
        captured_at = timestamp(captured_at)
        if source_url is None and format == "bluenose":
            source_url = payload["tournament"].get("url")
        if source_url is not None:
            source_url = required_text(source_url, "source URL")
        digest = hashlib.sha256(raw).hexdigest()
        existing = self.db.execute("""
            SELECT report, source_url FROM captures
            WHERE source = ? AND season = ? AND format = ? AND captured_at = ? AND digest = ?
        """, (source, season, format, captured_at, digest)).fetchone()
        if existing is not None:
            # Sync tracks its endpoint separately and can adopt an immutable offline capture.
            if fetched_at is None and existing["source_url"] != source_url:
                raise InputError("capture already recorded with a different source URL")
            return dict(json.loads(existing["report"]), replayed=True)
        capture = self.db.execute("""
            INSERT INTO captures (source, season, format, captured_at, source_url, digest, payload, report)
            VALUES (?, ?, ?, ?, ?, ?, ?, '{}')
        """, (source, season, format, captured_at, source_url, digest, raw)).lastrowid
        errors = []
        teams = self._import_standings(divisions, source, season, errors)
        seen = set()
        for index, row in enumerate(games):
            try:
                with self._row():
                    game = feeds.game_row(row, format)
                    key = self._add_game(capture, tournament, source, season, game, seen)
                    seen.add(key)
            except InputError as err:
                errors.append({"row": f"games[{index}]", "error": str(err)})
        report = {"capture": capture, "games": len(seen), "teams": teams, "errors": errors}
        self.db.execute("UPDATE captures SET report = ? WHERE id = ?", (json.dumps(report), capture))
        return dict(report, replayed=False)

    def _import_standings(self, divisions, source, season, errors):
        teams = set()
        for i, row in enumerate(divisions):
            try:
                row = object_row(row)
                division = division_key(row.get("name"))
                standings = object_rows(row.get("standings"), "standings")
            except InputError as err:
                errors.append({"row": f"divisions[{i}]", "error": str(err)})
                continue
            for j, entry in enumerate(standings):
                try:
                    with self._row():
                        entry = object_row(entry)
                        ref = feeds.team_ref(entry.get("team"), entry.get("team_id"))
                        teams.add(catalog.resolve_team(self.db, source, season, division, ref))
                except InputError as err:
                    errors.append({"row": f"divisions[{i}].standings[{j}]", "error": str(err)})
        return len(teams)

    def _add_game(self, capture, tournament, source, season, game, seen):
        division = division_key(game.division)
        home = catalog.resolve_team(self.db, source, season, division, game.home)
        away = catalog.resolve_team(self.db, source, season, division, game.away)
        if home == away:
            raise InputError("a game requires two distinct teams")
        teams = tuple(sorted((home, away)))
        game_id = reconcile.identity(season, game.start, *teams)
        ref = f"id:{game.id}" if game.id is not None else f"start:{game_id}"
        if ref in seen:
            raise InputError(f"duplicate game key {ref!r} in capture")
        if game.id is not None:
            reconcile.validate_claim(self.db, season, source, ref, teams)
        self.db.execute("INSERT OR IGNORE INTO games VALUES (?, ?, ?, ?, ?)", (game_id, season, game.start, *teams))
        self.db.execute("""
            INSERT INTO game_observations VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (capture, ref, game_id, tournament, game.venue, home, away,
              game.status, game.home_score, game.away_score, game.decision))
        return ref

    def lookup_team(self, name, *, season, division, fuzzy=False):
        return catalog.search_teams(self.db, name, season, division, fuzzy)

    def organization_roster(self, name, *, season):
        orgs = self.db.execute(
            "SELECT organization FROM organization_aliases WHERE alias = ? ORDER BY organization",
            (normalized(required_text(name, "organization")),),
        ).fetchall()
        if len(orgs) != 1:
            raise InputError(f"unknown or ambiguous organization {name!r}")
        return [dict(row) for row in self.db.execute("""
            SELECT id, name, division FROM teams
            WHERE organization = ? AND season = ? ORDER BY division, id
        """, (orgs[0]["organization"], season))]

    def logo(self, *, team=None, organization=None, asset_root=None):
        if (team is None) == (organization is None):
            raise InputError("choose one team ID or organization slug")
        if team is not None:
            row = self.db.execute(
                "SELECT organization, logo_url, logo_path FROM teams WHERE id = ?", (team,),
            ).fetchone()
            if row is None:
                raise InputError(f"unknown team {team!r}")
            asset = self._logo_asset(row, asset_root)
            if asset:
                return dict(asset, team=team)
            organization = row["organization"]
        row = self.db.execute(
            "SELECT logo_url, logo_path FROM organizations WHERE slug = ?", (organization,),
        ).fetchone()
        if row is None:
            raise InputError(f"unknown organization {organization!r}")
        asset = self._logo_asset(row, asset_root)
        return dict(asset, organization=organization) if asset else None

    @staticmethod
    def _logo_asset(row, asset_root):
        if row["logo_path"] and asset_root is not None:
            root = Path(asset_root).resolve()
            path = (root / row["logo_path"]).resolve()
            if path.is_relative_to(root) and path.is_file():
                return {"asset": str(path), "source_url": row["logo_url"]}
        if row["logo_url"]:
            return {"asset": row["logo_url"], "source_url": row["logo_url"]}
        return None

    def games(self, *, season):
        # Phase 1 databases can also be read directly by the snapshot exporter.
        links = self.db.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'source_game_links'",
        ).fetchone()
        rows = self.db.execute("""
            WITH observations AS (
                SELECT g.start, g.team_one, g.team_two, o.home, o.away, o.status, o.home_score, o.away_score,
                    o.decision, o.tournament, o.venue, c.source, c.source_url, c.captured_at, c.format,
                    c.id AS capture, o.external_id, {link_column}
                FROM games AS g JOIN game_observations AS o ON o.game = g.id
                JOIN captures AS c ON c.id = o.capture {link_join}
                WHERE g.season = ?
            ), historical_slots AS (
                SELECT source, external_id, team_one, team_two, GROUP_CONCAT(DISTINCT start) AS starts,
                    COUNT(*) OVER (PARTITION BY source, external_id) AS matchups
                FROM observations GROUP BY source, external_id, team_one, team_two
            ), ranked AS (
                SELECT observations.*,
                    FIRST_VALUE(start) OVER schedule AS scheduled_start,
                    FIRST_VALUE(venue) OVER schedule AS scheduled_venue,
                    FIRST_VALUE(captured_at) OVER schedule AS schedule_captured_at,
                    FIRST_VALUE(format) OVER schedule AS schedule_format,
                    FIRST_VALUE(capture) OVER schedule AS schedule_capture,
                    ROW_NUMBER() OVER result AS rank
                FROM observations
                WINDOW
                    claim AS (PARTITION BY source, external_id, team_one, team_two),
                    schedule AS (claim ORDER BY captured_at DESC, (format = 'grayjay') DESC, capture DESC),
                    result AS (claim ORDER BY (status = 'final') DESC, captured_at DESC,
                        (format = 'grayjay') DESC, capture DESC)
            )
            SELECT ranked.*, historical_slots.starts AS historical_starts, historical_slots.matchups
            FROM ranked JOIN historical_slots USING (source, external_id, team_one, team_two)
            WHERE rank = 1
        """.format(
            link_column="l.link" if links else "NULL AS link",
            link_join="""LEFT JOIN source_game_links AS l ON l.season = c.season
                AND l.source = c.source AND l.external_id = o.external_id""" if links else "",
        ), (season,))
        projected = [
            self._project_game(key, group, disputed) for key, group, disputed in reconcile.game_groups(rows, season)
        ]
        return sorted(projected, key=lambda game: (game["start"], game["id"]))

    @staticmethod
    def _project_game(key, rows, disputed):
        rows = sorted(rows, key=lambda row: (
            row["status"] == "final", row["captured_at"], row["format"] == "grayjay", row["source"], row["external_id"],
        ), reverse=True)
        first = rows[0]
        latest = max(rows, key=reconcile.schedule_order)
        scores, decisions = set(), set()
        for row in rows:
            if row["status"] == "final":
                pair = row["home_score"], row["away_score"]
                scores.add(pair if row["home"] == first["home"] else pair[::-1])
                if row["decision"] is not None:
                    decisions.add(row["decision"])
        conflict = disputed or len(scores) > 1 or len(decisions) > 1
        home_score, away_score = next(iter(scores)) if scores and not conflict else (None, None)
        game = {field: first[field] for field in ("home", "away", "status")}
        game.update(
            id=key, start=latest["scheduled_start"], venue=latest["scheduled_venue"],
            status="conflict" if conflict else first["status"],
            home_score=home_score, away_score=away_score,
            decision=next(iter(decisions)) if decisions and not conflict else None,
            sources=[
                {field: row[field] for field in
                 ("source", "source_url", "format", "capture", "schedule_capture", "external_id", "tournament")}
                for row in rows
            ],
        )
        return game

    def head_to_head(self, first, second, *, season, organizations=False):
        entities = []
        for key in (first, second):
            if organizations:
                if self.db.execute("SELECT 1 FROM organizations WHERE slug = ?", (key,)).fetchone() is None:
                    raise InputError(f"unknown organization {key!r}")
                rows = self.db.execute("SELECT id FROM teams WHERE season = ? AND organization = ?", (season, key))
            else:
                rows = self.db.execute("SELECT id FROM teams WHERE season = ? AND id = ?", (season, key))
            entities.append({row["id"] for row in rows})
            if not organizations and not entities[-1]:
                raise InputError(f"unknown team {key!r} for season {season!r}")
        if first == second:
            raise InputError("head-to-head requires distinct opponents")
        left, right = entities
        result = snapshot.record()
        for game in self.games(season=season):
            home, away = game["home"], game["away"]
            if home in left and away in right:
                snapshot.tally(result, game, home=True)
            elif away in left and home in right:
                snapshot.tally(result, game, home=False)
        return result

    def export(self, *, season):
        season = required_text(season, "season")
        with self.db:
            self.db.execute("BEGIN")
            return snapshot.build_snapshot(self.db, season, self.games(season=season))

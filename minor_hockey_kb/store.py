"""SQLite-backed offline imports and the public knowledge base queries."""

import hashlib
import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path

from . import catalog, feeds, game_details, player_stats, reconcile, scoresight, snapshot
from .model import InputError, division_key, external_id, normalized, object_row, object_rows
from .model import required_text, timestamp


def _invalid_json_constant(value):
    raise InputError(f"{value} is not valid JSON")


SCHEMA_VERSION = 3
# (first version that no longer needs the file, file); schema.sql is idempotent and also covers v1.
MIGRATIONS = ((2, "schema.sql"), (2, "migration_v2.sql"), (3, "migration_v3.sql"))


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
                if initialize and self._schema_version() != SCHEMA_VERSION:
                    with self._write(initialize=True):
                        pass
            self._schema_version()
        except Exception:
            self.db.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.db.close()

    def _schema_version(self):
        version = self.db.execute("PRAGMA user_version").fetchone()[0]
        if version > SCHEMA_VERSION:
            raise InputError(f"unsupported SQLite schema version {version}")
        return version

    @contextmanager
    def _write(self, *, initialize=False):
        # Serialize identity resolution and migrations with the writes they rely on.
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            if initialize and self._schema_version() < SCHEMA_VERSION:
                # executescript implicitly commits before running DDL.
                version = self._schema_version()
                for target, filename in MIGRATIONS:
                    if version >= target:
                        continue
                    statement = ""
                    for line in Path(__file__).with_name(filename).read_text().splitlines(keepends=True):
                        statement += line
                        if sqlite3.complete_statement(statement):
                            self.db.execute(statement)
                            statement = ""
                    if statement.strip():
                        raise RuntimeError(f"incomplete SQLite statement in {filename}")
                self.db.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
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
        capture, replay = self._capture(raw, source, season, format, captured_at, source_url,
                                        allow_different_url=fetched_at is not None)
        if replay is not None:
            return replay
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

    def _capture(self, raw, source, season, format, captured_at, source_url, *,
                 allow_different_url=False, prior_formats=()):
        digest = hashlib.sha256(raw).hexdigest()
        formats = (format, *prior_formats)
        slots = ", ".join("?" for _ in formats)
        existing = self.db.execute(f"""
            SELECT id, report, source_url FROM captures
            WHERE source = ? AND season = ? AND format IN ({slots}) AND captured_at = ? AND digest = ?
            ORDER BY id DESC LIMIT 1
        """, (source, season, *formats, captured_at, digest)).fetchone()
        if existing is not None:
            # Sync tracks its endpoint separately and can adopt an immutable offline capture.
            if not allow_different_url and existing["source_url"] != source_url:
                raise InputError("capture already recorded with a different source URL")
            return existing["id"], dict(json.loads(existing["report"]), replayed=True)
        capture = self.db.execute("""
            INSERT INTO captures (source, season, format, captured_at, source_url, digest, payload, report)
            VALUES (?, ?, ?, ?, ?, ?, ?, '{}')
        """, (source, season, format, captured_at, source_url, digest, raw)).lastrowid
        return capture, None

    def ingest_boxscore(self, raw, *, format, source, season, game, captured_at=None, source_url=None):
        if format not in player_stats.FORMATS:
            raise InputError(f"unsupported boxscore format {format!r}")
        return self._ingest_details(raw, f"boxscore:{format}", source, season, game, captured_at, source_url)

    def ingest_scoresight(self, raw, *, source, season, game, captured_at=None, source_url=None):
        return self._ingest_details(raw, "scoresight", source, season, game, captured_at, source_url)

    def _ingest_details(self, raw, format, source, season, game_id, captured_at, source_url):
        source, season = required_text(source, "source"), required_text(season, "season")
        game_id = required_text(game_id, "canonical game ID")
        payload = object_row(json.loads(raw, parse_constant=_invalid_json_constant))
        captured_at = timestamp(payload.get("captured_at") if captured_at is None else captured_at)
        if source_url is not None:
            source_url = required_text(source_url, "source URL")
        with self._write(initialize=True):
            game = next((game for game in self.games(season=season) if game["id"] == game_id), None)
            if game is None or game["status"] == "conflict":
                raise InputError(f"unknown or disputed game {game_id!r} in season {season!r}")
            boxscore_format = format.removeprefix("boxscore:")
            ref = player_stats.boxscore_ref(payload, boxscore_format)
            anchors = game_details.game_anchors(self.db, season, game, source=source, ref=ref)
            # Scope identical bytes by game. After reconciliation, recognize a
            # replay against any claim that previously held the same capture.
            if ref is None:
                capture_format, *prior_formats = [f"{format}:anchor:{key}:{key_ref}" for key, key_ref in anchors]
            else:
                provider_fixture = game_details.provider_fixture(season, ref, game)
                capture_format, prior_formats = f"{format}:provider:{provider_fixture}", ()
            capture, replay = self._capture(
                raw, source, season, capture_format, captured_at, source_url, prior_formats=prior_formats,
            )
            anchor = anchors[0]
            if replay is not None:
                return dict(replay, game=game_id)
            if format == "scoresight":
                count = scoresight.save_events(self.db, payload, game, anchor, capture, captured_at, source)
            else:
                count = player_stats.save_boxscore(
                    self.db, payload, boxscore_format, source, season, game, anchor, capture, provider_ref=ref,
                )
            report = {"capture": capture, "rows": count}
            self.db.execute("UPDATE captures SET report = ? WHERE id = ?", (json.dumps(report), capture))
            return dict(report, game=game_id, replayed=False)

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

    def scoring_leaders(self, *, season, team, limit=10):
        with self.db:
            self.db.execute("BEGIN")
            return player_stats.leaders(self.db, self.games(season=season), season, team, limit)

    def player_totals(self, player, *, season=None, source=None):
        with self.db:
            self.db.execute("BEGIN")
            person = self._player(player, source)
            return player_stats.player_totals(self._player_lines(person["id"], season), person)

    def player_streaks(self, player, *, season, source=None):
        with self.db:
            self.db.execute("BEGIN")
            person = self._player(player, source)
            return player_stats.streaks(self._player_lines(person["id"], season))

    def _player(self, player, source):
        row = None
        if self._schema_version() >= 2:
            if source is None:
                row = self.db.execute("""
                    SELECT id, name, source, external_id FROM players WHERE id = ?
                """, (player,)).fetchone()
            else:
                row = self.db.execute("""
                    SELECT id, name, source, external_id FROM players WHERE source = ? AND external_id = ?
                """, (required_text(source, "source"), external_id(player))).fetchone()
        if row is None:
            raise InputError(f"unknown player {player!r}")
        return dict(row)

    def _player_lines(self, player, season):
        seasons = [season] if season is not None else [
            row[0] for row in self.db.execute("""
                SELECT DISTINCT c.season FROM player_game_stats AS s
                JOIN captures AS c ON c.id = s.capture WHERE s.player = ? ORDER BY c.season
            """, (player,))
        ]
        return [
            line for year in seasons for line in
            player_stats.player_lines(self.db, self.games(season=year), year, player=player)
        ]

    def export(self, *, season, leaders_limit=None, scoresight_limit=None):
        season = required_text(season, "season")
        with self.db:
            self.db.execute("BEGIN")
            games = self.games(season=season)
            board = snapshot.build_snapshot(self.db, season, games)
            if leaders_limit is not None:
                board["scoring_leaders"] = player_stats.board_leaders(self.db, games, season, leaders_limit)
            if scoresight_limit is not None:
                board["scoresight_events"] = scoresight.recent_events(self.db, games, season, scoresight_limit)
            return board

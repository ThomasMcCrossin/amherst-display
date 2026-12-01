"""Curated identities and conservative source team matching."""

from difflib import SequenceMatcher
from pathlib import Path
from urllib.parse import urlsplit

from .model import InputError, division_key, external_id, normalized, object_row, object_rows
from .model import required_text, slug, team_alias


def logo_fields(row):
    url, path = row.get("logo_url"), row.get("logo_path")
    if url is not None:
        url = required_text(url, "logo URL")
        try:
            parsed = urlsplit(url)
            valid = parsed.scheme == "https" and parsed.hostname and parsed.username is None
        except ValueError:
            valid = False
        if not valid or any(c.isspace() or ord(c) < 32 for c in url):
            raise InputError("logo URL must be HTTPS without credentials")
    if path is not None:
        path = required_text(path, "logo path")
        if Path(path).is_absolute() or ".." in Path(path).parts:
            raise InputError("logo path must be relative to the asset root")
    return url, path


def bind_team(db, source, season, id_, team):
    db.execute("INSERT OR IGNORE INTO external_teams VALUES (?, ?, ?, ?)", (source, season, id_, team))
    existing = db.execute(
        "SELECT team FROM external_teams WHERE source = ? AND season = ? AND external_id = ?",
        (source, season, id_),
    ).fetchone()
    if existing["team"] != team:
        raise InputError(f"source team {id_!r} is already linked to {existing['team']!r}")


def load_catalog(db, payload):
    payload = object_row(payload)
    for row in object_rows(payload.get("organizations", []), "organizations"):
        row = object_row(row)
        key, name = slug(row.get("slug")), required_text(row.get("name"), "organization name")
        region = row.get("region")
        if region is not None:
            region = required_text(region, "region")
        db.execute("""
            INSERT INTO organizations VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (slug) DO UPDATE SET name = excluded.name, region = excluded.region,
                logo_url = excluded.logo_url, logo_path = excluded.logo_path
        """, (key, name, region, *logo_fields(row)))
        aliases = object_rows(row.get("aliases", []), "aliases")
        for alias in [key, name, *aliases]:
            value = normalized(required_text(alias, "organization alias"))
            if not value:
                raise InputError("organization alias must contain letters or numbers")
            db.execute("INSERT OR IGNORE INTO organization_aliases VALUES (?, ?)", (key, value))

    for row in object_rows(payload.get("teams", []), "teams"):
        row = object_row(row)
        key, name = slug(row.get("id")), required_text(row.get("name"), "team name")
        season = required_text(row.get("season"), "season")
        division, org = division_key(row.get("division")), slug(row.get("organization"))
        identity = (season, division, org)
        existing = db.execute(
            "SELECT season, division, organization FROM teams WHERE id = ?", (key,),
        ).fetchone()
        if existing is not None and tuple(existing) != identity:
            raise InputError(f"team {key!r} cannot change season, division or organization")
        if db.execute("SELECT 1 FROM organizations WHERE slug = ?", (org,)).fetchone() is None:
            raise InputError(f"unknown organization {org!r}")
        db.execute("""
            INSERT INTO teams VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (id) DO UPDATE SET name = excluded.name,
                logo_url = excluded.logo_url, logo_path = excluded.logo_path
        """, (key, *identity, name, *logo_fields(row)))
        aliases = object_rows(row.get("aliases", []), "aliases")
        for alias in [name, *aliases]:
            db.execute("INSERT OR IGNORE INTO team_aliases VALUES (?, ?)", (key, team_alias(alias, division)))
        for source, ids in object_row(row.get("external_ids", {})).items():
            for id_ in object_rows(ids, "external team IDs"):
                bind_team(db, required_text(source, "source"), season, external_id(id_), key)


def exact_teams(db, alias, season, division):
    return [
        row["id"] for row in db.execute("""
            SELECT t.id FROM teams AS t JOIN team_aliases AS a ON a.team = t.id
            WHERE t.season = ? AND t.division = ? AND a.alias = ? ORDER BY t.id
        """, (season, division, alias))
    ]


def resolve_team(db, source, season, division, ref):
    alias = team_alias(ref.name, division) if ref.name is not None else None
    matches = exact_teams(db, alias, season, division) if alias else []
    linked = db.execute("""
        SELECT t.id, t.division FROM external_teams AS e JOIN teams AS t ON t.id = e.team
        WHERE e.source = ? AND e.season = ? AND e.external_id = ?
    """, (source, season, ref.id)).fetchone()
    if linked is not None:
        team = linked["id"]
        if linked["division"] != division or (matches and team not in matches):
            raise InputError(f"source team {ref.id!r} conflicts with {ref.name!r} in {division}")
        return team
    if len(matches) != 1:
        problem = "ambiguous" if matches else "unknown"
        raise InputError(f"{problem} team {ref.name!r} (source ID {ref.id!r}) in {division}")
    team = matches[0]
    if ref.id is not None:
        bind_team(db, source, season, ref.id, team)
    return team


def search_teams(db, name, season, division, fuzzy):
    division = division_key(division)
    key = team_alias(name, division)
    rows = db.execute("""
        SELECT t.id, t.name, t.organization, a.alias
        FROM teams AS t JOIN team_aliases AS a ON a.team = t.id
        WHERE t.season = ? AND t.division = ?
    """, (season, division))
    best = {}
    for row in rows:
        similarity = 1.0 if row["alias"] == key else SequenceMatcher(None, key, row["alias"]).ratio()
        if similarity >= (0.75 if fuzzy else 1.0):
            previous = best.get(row["id"])
            if previous is None or similarity > previous["similarity"]:
                best[row["id"]] = dict(
                    id=row["id"], name=row["name"], organization=row["organization"], similarity=similarity,
                )
    results = sorted(best.values(), key=lambda row: (-row["similarity"], row["id"]))
    exact = [row for row in results if row["similarity"] == 1.0]
    return exact or results

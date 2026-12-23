"""Clubs, teams and team colours already curated in minor_hockey_kb."""

from __future__ import annotations

import contextlib
import sqlite3
from pathlib import Path

NAME = "kb/teams.json"
HOSTS = {"ccmha.grayjayleagues.com": "ccmha", "ccmhatournaments.grayjayleagues.com": "ccmhat"}

QUERIES = {
    "organizations": "SELECT slug, name FROM organizations ORDER BY slug",
    "aliases": "SELECT alias, organization FROM organization_aliases ORDER BY alias, organization",
    "teams": "SELECT id, season, division, organization, name FROM teams ORDER BY id",
    "external_teams": "SELECT source, season, external_id, team FROM external_teams ORDER BY source, season, external_id",
    "brands": 'SELECT subject, short_name, "primary", "secondary", logo_path FROM brands'
              " WHERE subject_kind = 'team' ORDER BY subject",
}


def collect(archive, origins) -> dict:
    """Copy the knowledge base's teams into one JSON file. The knowledge base is opened read-only."""
    uri = Path(origins.kb).resolve().as_uri() + "?mode=ro"
    with contextlib.closing(sqlite3.connect(uri, uri=True)) as source:
        value = {key: [list(row) for row in source.execute(sql)] for key, sql in QUERIES.items()}
    before = len(archive.read_json(NAME, {"teams": []})["teams"])
    if len(value["teams"]) * 2 < before:   # an emptied or half-rebuilt knowledge base: keep the saved copy
        raise ValueError(f"the knowledge base has {len(value['teams'])} teams, the saved copy {before}")
    return {"saved": int(archive.put_json(NAME, value)), "teams": len(value["teams"])}


def load(db, archive) -> None:
    """Write the saved clubs, teams and colours, and remember each club's known names."""
    for path in archive.files(NAME):
        value = db.read(archive, path, "kb", "teams")
        for slug, name in value["organizations"]:
            db.put("organizations", ("slug",), slug=slug, name=name)
        db.aliases = {alias.casefold(): slug for alias, slug in value["aliases"]}
        teams = set()
        for row in value["teams"]:
            db.put("teams", ("id",), **dict(zip(("id", "season", "division", "organization", "name"), row)))
            teams.add(row[0])
        for host, season, ref, team in value["external_teams"]:
            if host in HOSTS:
                db.put("external_teams", ("source", "season", "external_id"),
                       source=HOSTS[host], season=season, external_id=ref, team=team)
        for row in value["brands"]:
            if row[0] in teams:   # a brand has no foreign key in the knowledge base
                db.put("brands", ("team",),
                       **dict(zip(("team", "short_name", "primary", "secondary", "logo_path"), row)))

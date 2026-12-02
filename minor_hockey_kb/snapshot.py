"""Shared results accounting and the season board snapshot."""

from pathlib import Path

from .fetch import https_url
from .model import InputError


def record():
    return dict(played=0, wins=0, losses=0, ties=0, ot_wins=0, ot_losses=0, so_wins=0, so_losses=0,
                goals_for=0, goals_against=0, conflicting_games=0)


def tally(result, game, *, home):
    if game["status"] == "conflict":
        result["conflicting_games"] += 1
    if game["status"] != "final":
        return
    gf, ga = game["home_score"], game["away_score"]
    if not home:
        gf, ga = ga, gf
    outcome = "wins" if gf > ga else "losses" if gf < ga else "ties"
    result["played"] += 1
    result["goals_for"] += gf
    result["goals_against"] += ga
    result[outcome] += 1
    if game["decision"] in ("OT", "SO"):
        result[f'{game["decision"].lower()}_{outcome}'] += 1


def build_snapshot(db, season, games):
    organizations = {}
    teams = {}
    logos = {"organizations": {}, "teams": {}}
    for row in db.execute("""
        SELECT slug, name, region, logo_path, logo_url FROM organizations AS o
        WHERE EXISTS (SELECT 1 FROM teams AS t WHERE t.organization = o.slug AND t.season = ?)
        ORDER BY slug
    """, (season,)):
        organizations[row["slug"]] = {"name": row["name"], "region": row["region"], "aliases": []}
        add_logo(logos["organizations"], row["slug"], row)
    for row in db.execute("""
        SELECT a.organization, a.alias FROM organization_aliases AS a
        WHERE EXISTS (SELECT 1 FROM teams AS t WHERE t.organization = a.organization AND t.season = ?)
        ORDER BY a.organization, a.alias
    """, (season,)):
        organizations[row["organization"]]["aliases"].append(row["alias"])
    for row in db.execute("""
        SELECT id, name, division, organization, logo_path, logo_url FROM teams WHERE season = ? ORDER BY id
    """, (season,)):
        teams[row["id"]] = {field: row[field] for field in ("name", "division", "organization")}
        teams[row["id"]]["record"] = record()
        add_logo(logos["teams"], row["id"], row)

    matrix = {team: {} for team in teams}
    for game in games:
        if game["status"] not in ("final", "conflict"):
            continue
        home, away = game["home"], game["away"]
        for team, opponent in ((home, away), (away, home)):
            tally(teams[team]["record"], game, home=team == home)
            if opponent not in matrix[team]:
                matrix[team][opponent] = record()
            tally(matrix[team][opponent], game, home=team == home)
    return {
        "schema_version": 1, "season": season, "organizations": organizations, "teams": teams,
        "head_to_head": matrix, "logos": logos,
    }


def add_logo(manifest, key, row):
    if row["logo_path"] or row["logo_url"]:
        manifest[key] = {"asset_path": row["logo_path"], "source_url": row["logo_url"]}


def validate_logos(manifest, asset_root):
    """Return a diagnostic for each broken path or URL without fetching images."""
    root = Path(asset_root).resolve()
    errors = []
    for group, entries in manifest.items():
        for entity, entry in entries.items():
            for field, value in entry.items():
                if value is None:
                    continue
                try:
                    if field == "source_url":
                        https_url(value)
                    else:
                        relative = Path(value)
                        resolved = (root / relative).resolve()
                        if relative.is_absolute() or ".." in relative.parts or not resolved.is_relative_to(root):
                            raise InputError("asset path must stay within the asset root")
                        if not resolved.is_file():
                            raise InputError("asset file is missing")
                except (ValueError, OSError, RuntimeError) as err:
                    errors.append({"row": f"logos.{group}.{entity}.{field}", "error": str(err)})
    return errors

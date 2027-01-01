"""Clubs, teams and team colours already curated in minor_hockey_kb."""

from __future__ import annotations

import contextlib
import hashlib
import json
import re
import sqlite3
from pathlib import Path

from hockey_db.logo_cleanup import clean_logo
from hockey_db.queries import _is_auto_org_slug, _is_auto_team_id, _opaque_id, _safe_org_name, _safe_org_ref

NAME = "kb/teams.json"
AUTO_LOGOS = "kb/auto_logos.json"
HOSTS = {"ccmha.grayjayleagues.com": "ccmha", "ccmhatournaments.grayjayleagues.com": "ccmhat"}

BRAND_FIELDS = ("short_name", "primary", "secondary", "logo_path")
LOGO_URL_RE = re.compile(r"https?://[^/]+/img/(\d+)$")
DIGITS_RE = re.compile(r"^\d+$")
LOGO_EXTS = ("png", "jpg", "jpeg", "webp")

QUERIES = {
    "organizations": "SELECT slug, name FROM organizations ORDER BY slug",
    "aliases": "SELECT alias, organization FROM organization_aliases ORDER BY alias, organization",
    "teams": "SELECT id, season, division, organization, name FROM teams ORDER BY id",
    "external_teams": "SELECT source, season, external_id, team FROM external_teams ORDER BY source, season, external_id",
    "brands": 'SELECT subject, short_name, "primary", "secondary", logo_path FROM brands'
              " WHERE subject_kind = 'team' ORDER BY subject",
    "org_brands": 'SELECT subject, short_name, "primary", "secondary", logo_path FROM brands'
                  " WHERE subject_kind = 'organization' ORDER BY subject",
}


def _extract_image_id(url: str | None) -> str | None:
    if not isinstance(url, str):
        return None
    match = LOGO_URL_RE.match(url.strip())
    return match.group(1) if match else None


def _is_temporary(provenance: str | None) -> bool:
    if not provenance:
        return False
    try:
        parsed = json.loads(provenance)
    except (ValueError, TypeError):
        return False
    return isinstance(parsed, dict) and bool(parsed.get("temporary_logo"))


def _auto_team_key(team_id: str, *, opaque_org: bool = False) -> str:
    return _opaque_id("team", team_id) if (opaque_org or _is_auto_team_id(team_id)) else team_id


def _has_valid_logo(assets_root: Path, logo_path: str | None) -> bool:
    if not logo_path:
        return False
    root_resolved = assets_root.resolve()
    candidate = (root_resolved / logo_path).resolve()
    return candidate.is_relative_to(root_resolved) and candidate.is_file()


def _snapshot_image_ids(origins, external_teams: list[list]) -> dict[str, str]:
    snapshot_path = getattr(origins, "grayjay_snapshot", None)
    if not snapshot_path:
        return {}
    path = Path(snapshot_path)
    if not path.is_file():
        return {}
    try:
        snap = json.loads(path.read_text())
    except (OSError, ValueError, TypeError):
        return {}
    ext_to_team = {
        str(ref): team
        for host, _season, ref, team in external_teams
        if host == "ccmha.grayjayleagues.com"
    }
    found: dict[str, str] = {}
    for game in snap.get("games", []) if isinstance(snap, dict) else []:
        if not isinstance(game, dict):
            continue
        for side in ("a", "b"):
            ext_id = game.get(f"team_{side}_id")
            img_id = game.get(f"team_{side}_logo_image_id")
            if ext_id is None or img_id is None:
                continue
            img_str = str(img_id).strip()
            team_id = ext_to_team.get(str(ext_id))
            if team_id and DIGITS_RE.match(img_str) and team_id not in found:
                found[team_id] = img_str
    return found


def _collect_auto_logos(archive, origins, value: dict, brand_meta: dict[tuple[str, str], tuple[str | None, str | None, bool]]) -> tuple[int, list[dict], list[dict], list[dict]]:
    prev = archive.read_json(AUTO_LOGOS)
    logos_dir_raw = getattr(origins, "localgame_logos", None)
    logos_dir = Path(logos_dir_raw) if logos_dir_raw and Path(logos_dir_raw).is_dir() else None
    if logos_dir is None and not isinstance(prev, dict):
        return 0, [], [], []
    assets_root = Path(origins.kb).resolve().parent / "assets"
    org_names = {slug: name for slug, name in value["organizations"]}
    team_names_by_org: dict[str, set[str]] = {}
    team_ids_by_org: dict[str, list[str]] = {}
    for team_id, _season, _division, org_slug, team_name in value["teams"]:
        team_names_by_org.setdefault(org_slug, set()).add(team_name)
        team_ids_by_org.setdefault(org_slug, []).append(team_id)
    # Only treat an org as auto-created when ALL of its teams are auto-created (-gj/-bn).
    # Curated clubs also accumulate -gj/-bn teams via place_team and must remain identifiable.
    auto_team_orgs: set[str] = {
        org_slug for org_slug, tids in team_ids_by_org.items()
        if tids and all(_is_auto_team_id(tid) for tid in tids)
    }

    def team_key(team_id: str, org_slug: str) -> str:
        return _auto_team_key(team_id, opaque_org=org_slug in auto_team_orgs or _is_auto_org_slug(org_slug))

    def org_ref(org_slug: str) -> str:
        opaque = org_slug in auto_team_orgs or _is_auto_org_slug(org_slug)
        return _safe_org_ref(org_slug, opaque=opaque)

    def org_label(org_slug: str) -> str | None:
        raw_name = org_names.get(org_slug, org_slug)
        auto = org_slug in auto_team_orgs or _is_auto_org_slug(org_slug)
        own_named = raw_name in team_names_by_org.get(org_slug, set())
        return _safe_org_name(raw_name, org_slug, own_named, auto_created=auto or own_named)

    org_brands = {row[0]: dict(zip(BRAND_FIELDS, row[1:])) for row in value.get("org_brands", [])}
    team_brands = {row[0]: dict(zip(BRAND_FIELDS, row[1:])) for row in value["brands"]}
    snap_ids = _snapshot_image_ids(origins, value["external_teams"])

    prev_teams: dict[str, dict] = {}
    prev_ok: dict[str, dict] = {}
    if isinstance(prev, dict):
        raw_teams = prev.get("teams")
        if isinstance(raw_teams, dict):
            prev_teams = {k: v for k, v in raw_teams.items() if isinstance(v, dict)}
            for entry in prev_teams.values():
                if entry.get("image_id") and entry.get("src_sha256"):
                    prev_ok[str(entry["image_id"])] = entry

    org_has_valid = {
        slug: _has_valid_logo(assets_root, (org_brands.get(slug) or {}).get("logo_path"))
        for slug in org_names
    }
    auto_teams: dict[str, dict] = {}
    org_auto_logos: dict[str, dict] = {}
    picked_up: list[dict] = []
    doubtful: list[dict] = []
    skipped_raw: list[dict] = []
    team_has_valid: dict[str, bool] = {}
    seen_picked: set[tuple[str, str]] = set()
    seen_doubtful: set[tuple[str, str]] = set()
    run_results: dict[str, dict] = {}

    def keep_prev(team_id: str, org_slug: str, is_temp: bool, broken_logo: bool, current_stem: str | None) -> bool:
        prev_entry = prev_teams.get(team_key(team_id, org_slug)) or prev_teams.get(team_id)
        if not prev_entry:
            return False
        prev_logo_path = prev_entry.get("logo_path")
        if not _has_valid_logo(assets_root, prev_logo_path):
            return False
        prev_img_id = str(prev_entry.get("image_id") or "")
        if is_temp and current_stem is not None and prev_img_id == current_stem:
            return False
        entry = dict(prev_entry)
        if is_temp:
            entry["replaces_temporary"] = True
        else:
            entry.pop("replaces_temporary", None)
        if broken_logo:
            entry["replaces_missing"] = True
        else:
            entry.pop("replaces_missing", None)
        auto_teams[team_key(team_id, org_slug)] = entry
        if prev_img_id and (org_slug, prev_img_id) not in seen_picked:
            seen_picked.add((org_slug, prev_img_id))
            picked_up.append({
                "organization": org_ref(org_slug),
                "name": org_label(org_slug),
                "image_id": prev_img_id,
                "logo_path": prev_logo_path,
                "mode": entry.get("mode", "kept"),
            })
        if not is_temp and not org_has_valid.get(org_slug) and org_ref(org_slug) not in org_auto_logos:
            org_auto_logos[org_ref(org_slug)] = {
                "image_id": prev_img_id,
                "logo_path": prev_logo_path,
                "primary": entry.get("primary"),
                "secondary": entry.get("secondary"),
            }
        return True

    for row in sorted(value["teams"], key=lambda r: r[0]):
        team_id, _season, _division, org_slug, _team_name = row
        team_brand = team_brands.get(team_id) or {}
        org_brand = org_brands.get(org_slug) or {}
        team_logo_path = team_brand.get("logo_path")
        org_logo_path = org_brand.get("logo_path")
        current_logo = team_logo_path if team_logo_path is not None else org_logo_path

        team_raw_url, team_img_id, team_is_temp = brand_meta.get(("team", team_id), (None, None, False))
        org_raw_url, org_img_id, org_is_temp = brand_meta.get(("organization", org_slug), (None, None, False))
        is_temp = team_is_temp or (team_logo_path is None and org_is_temp)
        image_id = team_img_id or snap_ids.get(team_id) or org_img_id

        has_valid = _has_valid_logo(assets_root, current_logo)
        team_has_valid[team_id] = has_valid
        broken_logo = bool(current_logo) and not has_valid
        current_stem = Path(current_logo).stem if current_logo else None

        # Hand-picked, valid, non-temporary KB logos are never overwritten or retained as auto.
        if has_valid and not is_temp:
            continue

        needs_temp_replace = is_temp and image_id is not None and image_id != current_stem
        if has_valid and not needs_temp_replace:
            keep_prev(team_id, org_slug, is_temp, broken_logo, current_stem)
            continue
        if not image_id or not DIGITS_RE.match(image_id):
            if not keep_prev(team_id, org_slug, is_temp, broken_logo, current_stem):
                raw_url = team_raw_url if team_raw_url is not None else org_raw_url
                has_raw_url = isinstance(raw_url, str) and bool(raw_url.strip())
                skipped_raw.append({
                    "_team_id": team_id,
                    "organization": org_slug,
                    "name": org_names.get(org_slug, org_slug),
                    "image_id": None,
                    "reason": "invalid_image_id" if (image_id or has_raw_url) else "missing_image_id",
                })
            continue

        src = (
            next((logos_dir / f"{image_id}.{ext}" for ext in LOGO_EXTS
                  if (logos_dir / f"{image_id}.{ext}").is_file()), None)
            if logos_dir is not None else None
        )
        if src is None:
            if not keep_prev(team_id, org_slug, is_temp, broken_logo, current_stem):
                skipped_raw.append({
                    "_team_id": team_id,
                    "organization": org_slug,
                    "name": org_names.get(org_slug, org_slug),
                    "image_id": image_id,
                    "reason": "missing_local_file",
                })
            continue

        src_sha256 = hashlib.sha256(src.read_bytes()).hexdigest()
        rel = f"logos/ccmha.grayjayleagues.com/{image_id}.png"
        dest = assets_root / rel
        if image_id in run_results:
            res = run_results[image_id]
        else:
            cached = prev_ok.get(image_id)
            if cached and cached.get("src_sha256") == src_sha256 and dest.is_file():
                res = {
                    "ok": True,
                    "mode": cached["mode"],
                    "primary": cached.get("primary"),
                    "secondary": cached.get("secondary"),
                }
            else:
                res = clean_logo(src, dest)
            run_results[image_id] = res

        if res.get("ok"):
            entry = {
                "image_id": image_id,
                "logo_path": rel,
                "primary": res.get("primary"),
                "secondary": res.get("secondary"),
                "mode": res["mode"],
                "src_sha256": src_sha256,
            }
            if is_temp:
                entry["replaces_temporary"] = True
            if broken_logo:
                entry["replaces_missing"] = True
            auto_teams[team_key(team_id, org_slug)] = entry
            if (org_slug, image_id) not in seen_picked:
                seen_picked.add((org_slug, image_id))
                picked_up.append({
                    "organization": org_ref(org_slug),
                    "name": org_label(org_slug),
                    "image_id": image_id,
                    "logo_path": rel,
                    "mode": res["mode"],
                })
            if not is_temp and not org_has_valid.get(org_slug) and org_ref(org_slug) not in org_auto_logos:
                org_auto_logos[org_ref(org_slug)] = {
                    "image_id": image_id,
                    "logo_path": rel,
                    "primary": res.get("primary"),
                    "secondary": res.get("secondary"),
                }
        else:
            if (org_slug, image_id) not in seen_doubtful:
                seen_doubtful.add((org_slug, image_id))
                doubtful.append({
                    "organization": org_ref(org_slug),
                    "name": org_label(org_slug),
                    "image_id": image_id,
                    "reason": res["reason"],
                })

    skipped: list[dict] = []
    seen_skipped: set[tuple[str, str | None, str]] = set()
    for item in skipped_raw:
        team_id = item.pop("_team_id")
        org_slug = item["organization"]
        # Do not report a team or club as skipped if it already holds a valid logo path.
        if (org_has_valid.get(org_slug) or org_ref(org_slug) in org_auto_logos
                or team_has_valid.get(team_id) or team_key(team_id, org_slug) in auto_teams):
            continue
        key = (org_slug, item["image_id"], item["reason"])
        if key not in seen_skipped:
            seen_skipped.add(key)
            skipped.append({**item, "organization": org_ref(org_slug), "name": org_label(org_slug)})

    if auto_teams or org_auto_logos or doubtful or skipped or prev is not None:
        saved = int(archive.put_json(AUTO_LOGOS, {
            "teams": auto_teams,
            "orgs": org_auto_logos,
            "picked_up": picked_up,
            "doubtful": doubtful,
            "skipped": skipped,
        }))
        return saved, picked_up, doubtful, skipped
    return 0, picked_up, doubtful, skipped


def collect(archive, origins) -> dict:
    """Copy the knowledge base's teams into one JSON file. The knowledge base is opened read-only."""
    uri = Path(origins.kb).resolve().as_uri() + "?mode=ro"
    with contextlib.closing(sqlite3.connect(uri, uri=True)) as source:
        value = {key: [list(row) for row in source.execute(sql)] for key, sql in QUERIES.items()}
        brand_meta = {
            (kind, subject): (url, _extract_image_id(url), _is_temporary(prov))
            for kind, subject, url, prov in source.execute(
                "SELECT subject_kind, subject, logo_source_url, provenance FROM brands"
            )
        }
    before = len(archive.read_json(NAME, {"teams": []})["teams"])
    if len(value["teams"]) * 2 < before:   # an emptied or half-rebuilt knowledge base: keep the saved copy
        raise ValueError(f"the knowledge base has {len(value['teams'])} teams, the saved copy {before}")
    saved = int(archive.put_json(NAME, value))
    auto_saved, picked_up, doubtful, skipped = _collect_auto_logos(archive, origins, value, brand_meta)
    saved += auto_saved
    result = {"saved": saved, "teams": len(value["teams"])}
    if picked_up or doubtful:
        result["logos_picked_up"] = len(picked_up)
        result["logos_doubtful"] = len(doubtful)
    if skipped:
        result["logos_skipped"] = len(skipped)
    return result


def load(db, archive) -> None:
    """Write the saved clubs, teams and colours, and remember each club's known names."""
    teams: dict[str, str] = {}
    team_ids_by_org: dict[str, list[str]] = {}
    for path in archive.files(NAME):
        value = db.read(archive, path, "kb", "teams")
        for row in value["teams"]:
            team_ids_by_org.setdefault(row[3], []).append(row[0])
        for slug, name in value["organizations"]:
            db.put("organizations", ("slug",), slug=slug, name=name)
        db.aliases = {alias.casefold(): slug for alias, slug in value["aliases"]}
        for row in value["teams"]:
            db.put("teams", ("id",), **dict(zip(("id", "season", "division", "organization", "name"), row)))
            teams[row[0]] = row[3]
        for host, season, ref, team in value["external_teams"]:
            if host in HOSTS:
                db.put("external_teams", ("source", "season", "external_id"),
                       source=HOSTS[host], season=season, external_id=ref, team=team)
        org_brands = {
            row[0]: dict(zip(BRAND_FIELDS, row[1:]))
            for row in value.get("org_brands", [])
        }
        team_brands = {
            row[0]: dict(zip(BRAND_FIELDS, row[1:]))
            for row in value["brands"]
            if row[0] in teams   # a brand has no foreign key in the knowledge base
        }
        for team_id in sorted(teams):
            org_brand = org_brands.get(teams[team_id])
            own_brand = team_brands.get(team_id)
            if not org_brand and not own_brand:
                continue
            fields = {
                key: (own_brand[key] if own_brand and own_brand[key] is not None
                      else org_brand[key] if org_brand else None)
                for key in BRAND_FIELDS
            }
            db.put("brands", ("team",), team=team_id, **fields)

    auto_org_slugs: set[str] = {
        org_slug for org_slug, tids in team_ids_by_org.items()
        if tids and all(_is_auto_team_id(tid) for tid in tids)
    }
    for auto_path in archive.files(AUTO_LOGOS):
        auto = db.read(archive, auto_path, "kb", "auto_logos")
        auto_teams = auto.get("teams", {})
        auto_orgs = auto.get("orgs", {})
        for team_id in sorted(teams):
            org_slug = teams[team_id]
            opaque_org = org_slug in auto_org_slugs or _is_auto_org_slug(org_slug)
            org_auto_key = _safe_org_ref(org_slug, opaque=opaque_org)
            org_auto = auto_orgs.get(org_auto_key, auto_orgs.get(org_slug))
            team_auto = auto_teams.get(
                _auto_team_key(team_id, opaque_org=opaque_org),
                auto_teams.get(_auto_team_key(team_id), auto_teams.get(team_id)),
            )
            if not org_auto and not team_auto:
                continue
            existing = db.db.execute(
                'SELECT short_name, "primary", secondary, logo_path FROM brands WHERE team = ?',
                (team_id,),
            ).fetchone()
            fields = dict(existing) if existing else dict.fromkeys(BRAND_FIELDS)
            replace_logo = False
            replace_colours = False
            # Apply team_auto BEFORE org_auto so a team's own logo always wins over a peer's.
            if team_auto:
                replaces_temp = bool(team_auto.get("replaces_temporary"))
                replaces_missing = bool(team_auto.get("replaces_missing"))
                replaces = replaces_temp or replaces_missing
                if not fields["logo_path"] or replaces:
                    fields["logo_path"] = team_auto.get("logo_path")
                    replace_logo = replaces
                    if replaces_temp and team_auto.get("primary") is not None:
                        fields["primary"] = team_auto["primary"]
                        fields["secondary"] = team_auto.get("secondary")
                        replace_colours = True
                    else:
                        if not fields["primary"] and team_auto.get("primary") is not None:
                            fields["primary"] = team_auto["primary"]
                        if not fields["secondary"] and team_auto.get("secondary") is not None:
                            fields["secondary"] = team_auto["secondary"]
            if org_auto and not fields["logo_path"]:
                fields["logo_path"] = org_auto.get("logo_path")
                if not fields["primary"] and org_auto.get("primary") is not None:
                    fields["primary"] = org_auto["primary"]
                if not fields["secondary"] and org_auto.get("secondary") is not None:
                    fields["secondary"] = org_auto["secondary"]
            if existing and (replace_colours or replace_logo):
                db.db.execute(
                    'UPDATE brands SET "primary" = ?, secondary = ?, logo_path = ? WHERE team = ?',
                    (fields["primary"], fields["secondary"], fields["logo_path"], team_id),
                )
            elif any(fields[k] is not None for k in BRAND_FIELDS):
                db.put("brands", ("team",), team=team_id, **fields)

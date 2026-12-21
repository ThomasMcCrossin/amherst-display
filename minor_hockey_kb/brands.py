"""Team and organization branding: logos, colours, and the export Game TV reads.

A brand row describes one subject (an organization or a season team). Resolving a
team layers its own brand over its organization's brand field by field. Colours
that were set by hand (colours_from = 'manual') are never replaced by extraction
or by a re-seed.
"""

import colorsys
import json
import re
import shutil
from datetime import datetime, timezone
from pathlib import Path

from . import catalog
from .model import InputError, division_key, normalized, required_text, slug, team_alias

HEX = re.compile(r"#[0-9A-Fa-f]{6}")
KINDS = ("organization", "team")
TEXT = ("logo_path", "logo_source_url", "wordmark", "short_name", "home_rink")
COLOURS = ("primary", "secondary", "accent")
COLOUR_GROUP = ("primary", "secondary", "accent", "colours_from", "logo_clusters")
COLUMNS = ("logo_path", "logo_source_url", "primary", "secondary", "accent", "wordmark",
           "short_name", "home_rink", "colours_from", "logo_clusters", "provenance")
NEUTRAL_SATURATION = 0.25
DISTINCT_HUE_DEGREES = 30


def colour(value, field="colour"):
    if value is None:
        return None
    if not isinstance(value, str) or not HEX.fullmatch(value.strip()):
        raise InputError(f"{field} must be a #RRGGBB hex colour")
    return value.strip().upper()


# --- extraction -------------------------------------------------------------------------

def _hsv(hex_colour):
    r, g, b = (int(hex_colour[i:i + 2], 16) / 255 for i in (1, 3, 5))
    return colorsys.rgb_to_hsv(r, g, b)


def _neutral(hex_colour):
    _, s, v = _hsv(hex_colour)
    return s < NEUTRAL_SATURATION or v < 0.15 or (v > 0.92 and s < 0.35)


def _hue_gap(a, b):
    gap = abs(_hsv(a)[0] - _hsv(b)[0]) * 360
    return min(gap, 360 - gap)


def extract_colours(path, clusters=10):
    """Cluster a logo's opaque pixels and pick its two most prominent distinct brand hues.

    Transparent pixels are ignored; white, black and grey clusters stay in logo_clusters
    but never become primary or secondary while a saturated colour exists.
    """
    from PIL import Image

    # Captured logos are stored as .png whatever they really are, so accept the common web formats.
    image = Image.open(path, formats=("PNG", "JPEG", "WEBP")).convert("RGBA")
    image.thumbnail((256, 256))
    pixels = [p[:3] for p in image.getdata() if p[3] >= 128]
    if not pixels:
        return None
    flat = Image.new("RGB", (len(pixels), 1))
    flat.putdata(pixels)
    quantized = flat.quantize(colors=clusters, method=Image.Quantize.MEDIANCUT)
    palette = quantized.getpalette()
    found = sorted(quantized.getcolors(), reverse=True)
    total = sum(count for count, _ in found)
    ranked = [["#%02X%02X%02X" % tuple(palette[3 * i:3 * i + 3]), round(100 * count / total, 1)]
              for count, i in found]

    colourful = [(h, share) for h, share in ranked if not _neutral(h)]
    groups = []  # [lead hex, summed share]; clusters arrive most prominent first
    for hex_colour, share in colourful:
        for group in groups:
            if _hue_gap(group[0], hex_colour) < DISTINCT_HUE_DEGREES:
                group[1] += share
                break
        else:
            groups.append([hex_colour, share])
    groups.sort(key=lambda g: -g[1])
    if groups:
        primary = groups[0][0]
        # Second brand colour: the most prominent cluster of a clearly different hue, else none.
        secondary = next((h for h, _ in colourful if _hue_gap(primary, h) >= DISTINCT_HUE_DEGREES), None)
    else:
        primary = secondary = None  # an all white/black/grey logo has no brand colour to pick
    return {"primary": primary, "secondary": secondary, "logo_clusters": ranked}


# --- storage ----------------------------------------------------------------------------

def _check_subject(db, kind, subject):
    if kind not in KINDS:
        raise InputError(f"subject kind must be one of {KINDS}")
    table, column = ("organizations", "slug") if kind == "organization" else ("teams", "id")
    if db.execute(f"SELECT 1 FROM {table} WHERE {column} = ?", (subject,)).fetchone() is None:
        raise InputError(f"unknown {kind} {subject!r}")


def get_brand(db, kind, subject):
    row = db.execute("SELECT * FROM brands WHERE subject_kind = ? AND subject = ?", (kind, subject)).fetchone()
    return dict(row) if row else None


def upsert_brand(db, kind, subject, *, manual=False, **fields):
    """Insert or merge a brand; fields left out keep their stored value.

    A stored manual colour set (primary, secondary, accent, colours_from, logo_clusters)
    is kept unless the caller itself passes colours_from='manual'. Hand-set text fields
    (provenance.manual_fields) are kept too, and a seed's provenance is then stored under
    provenance.seed so the manual note and date stay. manual=True is for `brand-set` only.
    """
    unknown = set(fields) - set(COLUMNS)
    if unknown:
        raise InputError(f"unknown brand fields: {sorted(unknown)}")
    _check_subject(db, kind, subject)
    for name in COLOURS:
        if name in fields:
            fields[name] = colour(fields[name], name)
    if fields.get("colours_from") not in (None, "logo", "manual"):
        raise InputError("colours_from must be 'logo' or 'manual'")
    for name in ("logo_clusters", "provenance"):
        if name in fields and not isinstance(fields[name], (str, type(None))):
            fields[name] = json.dumps(fields[name], sort_keys=True)
    row = get_brand(db, kind, subject) or dict.fromkeys(COLUMNS)
    stored = json.loads(row["provenance"] or "{}")
    kept = [] if manual else stored.get("manual_fields", [])
    for name in kept:  # hand-set text survives every seed and extraction
        fields.pop(name, None)
    if kept and fields.get("provenance"):
        incoming = json.loads(fields["provenance"])
        incoming.pop("manual_fields", None)
        incoming.pop("seed", None)
        fields["provenance"] = json.dumps({**stored, "seed": incoming}, sort_keys=True)
    if row["colours_from"] == "manual" and fields.get("colours_from") != "manual":
        for name in COLOUR_GROUP:
            fields.pop(name, None)
    row.update(fields)
    db.execute(f"""
        INSERT INTO brands (subject_kind, subject, {", ".join(f'"{c}"' for c in COLUMNS)})
        VALUES (?, ?, {", ".join("?" for _ in COLUMNS)})
        ON CONFLICT (subject_kind, subject) DO UPDATE SET
            {", ".join(f'"{c}" = excluded."{c}"' for c in COLUMNS)}
    """, (kind, subject, *(row[c] for c in COLUMNS)))


def set_manual(db, kind, subject, *, primary=None, secondary=None, accent=None,
               short_name=None, wordmark=None, note=None):
    """Set colours and/or short_name and wordmark by hand; seeds and extraction never overwrite them."""
    text = {"short_name": short_name, "wordmark": wordmark}
    text = {k: required_text(v, k) for k, v in text.items() if v is not None}
    colours = {k: v for k, v in (("primary", primary), ("secondary", secondary), ("accent", accent))
               if v is not None}
    if not (colours or text):
        raise InputError("give at least one colour, --short-name or --wordmark")
    _check_subject(db, kind, subject)
    existing = get_brand(db, kind, subject) or {}
    provenance = json.loads(existing.get("provenance") or "{}")
    if colours:
        provenance.update(source="manual", captured_at=_now())
    provenance["manual_fields"] = sorted(set(provenance.get("manual_fields", [])) | set(text))
    if note is not None:
        provenance["note"] = note
    extra = {"colours_from": "manual", **colours} if colours else {}
    upsert_brand(db, kind, subject, manual=True, provenance=json.dumps(provenance, sort_keys=True),
                 **text, **extra)


def extract_brands(db, asset_root, *, redo=False):
    """Fill colours from logo files for brands whose colours come from the logo (or are unset)."""
    report = {"extracted": [], "no_brand_colour": [], "no_logo_file": [], "kept_manual": 0}
    for row in db.execute("SELECT * FROM brands ORDER BY subject_kind, subject").fetchall():
        key = (row["subject_kind"], row["subject"])
        if row["colours_from"] == "manual":
            report["kept_manual"] += 1
            continue
        if row["primary"] is not None and not redo:
            continue
        path = Path(asset_root) / row["logo_path"] if row["logo_path"] else None
        if path is None or not path.is_file():
            report["no_logo_file"].append("/".join(key))
            continue
        try:
            found = extract_colours(path)
        except OSError as err:
            raise InputError(f"cannot read logo {path}: {err}") from err
        if found is None:
            report["no_logo_file"].append("/".join(key))
            continue
        provenance = json.loads(row["provenance"] or "{}")
        extra = {}
        if not provenance.get("manual_fields"):
            provenance["extracted_at"] = _now()
            extra["provenance"] = provenance
        upsert_brand(db, *key, colours_from="logo", **extra, **found)
        report["extracted" if found["primary"] else "no_brand_colour"].append("/".join(key))
    return report


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# --- seeding from saved GrayJay data ----------------------------------------------------

def _org_for(db, *texts):
    """Longest leading-words match of any text against organization aliases (unique only)."""
    for text in texts:
        if not text:
            continue
        words = normalized(text).split()
        for size in range(len(words), 0, -1):
            rows = db.execute("SELECT DISTINCT organization FROM organization_aliases WHERE alias = ?",
                              (" ".join(words[:size]),)).fetchall()
            if len(rows) == 1:
                return rows[0][0]
    return None


def place_team(db, *, source, season, ext_id, name, division, association, tag):
    """Return (team id, how). Reuse the catalog's identity rules; create a team only when nothing matches.

    how is 'linked' (already bound), 'catalog' (exact alias match in the division) or 'created'.
    New teams hang off the best matching organization, or a new one slugged from the
    association (else the team name), and get id <org>-<division>-<tag><external id>.
    """
    linked = db.execute("SELECT team FROM external_teams WHERE source = ? AND season = ? AND external_id = ?",
                        (source, season, ext_id)).fetchone()
    if linked:
        return linked["team"], "linked"
    matches = catalog.exact_teams(db, team_alias(name, division), season, division)
    if len(matches) == 1:
        catalog.bind_team(db, source, season, ext_id, matches[0])
        return matches[0], "catalog"
    org = _org_for(db, association, name)
    payload = {"organizations": [], "teams": []}
    if org is None:
        org = slug(association or name)
        payload["organizations"].append({"slug": org, "name": (association or name).strip()})
    team = f"{org}-{division.lower()}-{tag}{ext_id}"
    payload["teams"].append({"id": team, "season": season, "division": division, "organization": org,
                             "name": name, "external_ids": {source: [ext_id]}})
    catalog.load_catalog(db, payload)
    return team, "created"


def _present(fields):
    """A seed never clears a stored value: drop fields the source left empty."""
    return {k: v for k, v in fields.items() if v is not None}


def _copy_logo(src, asset_root, relative):
    src = Path(src)
    dest = Path(asset_root) / relative
    if not src.is_file():
        return relative if dest.is_file() else None  # keep an asset copied by an earlier seed
    dest.parent.mkdir(parents=True, exist_ok=True)
    if not dest.is_file() or dest.read_bytes() != src.read_bytes():
        shutil.copyfile(src, dest)
    return relative


def seed_bluenose(db, teams_json, asset_root, *, source="ccmhatournaments.grayjayleagues.com",
                  season="2026-27"):
    """Seed brands from the saved Bluenose tournament team list and its logos directory."""
    teams_json = Path(teams_json)
    data = json.loads(teams_json.read_text())
    captured = datetime.fromtimestamp(teams_json.stat().st_mtime, timezone.utc).isoformat(timespec="seconds")
    report = {"source": source, "teams": 0, "linked": 0, "catalog": 0, "created": 0, "logos": 0, "skipped": []}
    for row in sorted(data["teams"], key=lambda r: len(r["display_name"])):
        ext_id = str(row["grayjay_team_id"])
        try:
            division = division_key(row["divisions"][0])
            team, how = place_team(db, source=source, season=season, ext_id=ext_id,
                                   name=row["display_name"], division=division,
                                   association=row.get("home_association"), tag="bn")
        except (InputError, KeyError, IndexError) as err:
            report["skipped"].append({"id": ext_id, "error": str(err)})
            continue
        report["teams"] += 1
        report[how] += 1
        logo = row.get("logo") or {}
        relative = _copy_logo(teams_json.parent / (logo.get("file") or ""), asset_root,
                              f"logos/{source}/{ext_id}.png")
        report["logos"] += relative is not None
        fields = _present(dict(logo_path=relative, logo_source_url=logo.get("source_url"),
                               short_name=row.get("ticker_short_name") or row.get("grayjay_short_name"),
                               wordmark=row.get("ticker_short_name") or row.get("grayjay_short_name")))
        colours = row.get("colours") or {}
        if colours.get("primary"):
            fields.update(primary=colours["primary"], secondary=colours.get("secondary"),
                          colours_from="logo", logo_clusters=colours.get("logo_clusters"))
        fields["provenance"] = {"source": "bluenose-teams.json", "captured_at": captured,
                                "note": colours.get("source")}
        upsert_brand(db, "team", team, **fields)
    return report


def seed_ccmha(db, cache_json, logos_dir, asset_root, *, source="ccmha.grayjayleagues.com", season="2026-27"):
    """Seed brands from the saved Amherst Stadium schedule cache (GrayJay main workspace)."""
    cache = json.loads(Path(cache_json).read_text())
    captured = datetime.fromtimestamp(cache["fetched_at"], timezone.utc).isoformat(timespec="seconds")
    seen = {}
    report = {"source": source, "teams": 0, "linked": 0, "catalog": 0, "created": 0, "logos": 0, "skipped": []}
    for game in cache["raw"]:
        if not isinstance(game, dict):  # the cache can hold odd rows; one bad row never aborts the seed
            continue
        league = game.get("league_short_name") or game.get("league_name")
        try:
            division = division_key(league)
        except InputError:
            division = None
        for side in "ab":
            ext_id = game.get(f"team_{side}_id")
            name = game.get(f"team_{side}_name")
            if ext_id is None or not isinstance(name, str) or not name.strip():
                continue
            row = dict(name=name.strip(), short=(game.get(f"team_{side}_short_name") or "").strip() or None,
                       image=game.get(f"team_{side}_logo_image_id"), division=division, league=league)
            kept = seen.get(str(ext_id))
            if kept is None or (kept["division"] is None and division is not None):
                seen[str(ext_id)] = row  # first valid division wins over an earlier invalid one
    for ext_id, row in sorted(seen.items(), key=lambda kv: len(kv[1]["name"])):
        if row["division"] is None:
            report["skipped"].append({"id": ext_id, "error": f"no usable division in {row['league']!r}"})
            continue
        try:
            team, how = place_team(db, source=source, season=season, ext_id=ext_id, name=row["name"],
                                   division=row["division"], association=None, tag="gj")
        except InputError as err:
            report["skipped"].append({"id": ext_id, "error": str(err)})
            continue
        report["teams"] += 1
        report[how] += 1
        relative = url = None
        if row["image"] is not None:
            url = f"https://{source}/img/{row['image']}"
            relative = _copy_logo(Path(logos_dir) / f"{row['image']}.png", asset_root,
                                  f"logos/{source}/{row['image']}.png")
            report["logos"] += relative is not None
        fields = _present(dict(logo_path=relative, logo_source_url=url, short_name=row["short"],
                               wordmark=row["short"] or row["name"]))
        fields["colours_from"] = "logo"
        existing = get_brand(db, "team", team)
        if existing is None or existing["primary"] is None:  # else keep the provenance of the colours
            fields["provenance"] = {"source": "schedule-cache.json", "captured_at": captured,
                                    "note": f"GrayJay workspace 226, image {row['image']}"}
        upsert_brand(db, "team", team, **fields)
    return report


# --- export -----------------------------------------------------------------------------

def resolve_brand(db, team):
    """Team brand over organization brand, field by field; org logo_path is the last logo fallback."""
    row = db.execute("SELECT t.name, t.organization, o.logo_path AS org_logo, o.logo_url AS org_logo_url FROM teams t "
                     "JOIN organizations o ON o.slug = t.organization WHERE t.id = ?", (team,)).fetchone()
    layers = [get_brand(db, "team", team), get_brand(db, "organization", row["organization"])]
    layers = [layer for layer in layers if layer]

    def pick(field):
        return next((layer[field] for layer in layers if layer[field] is not None), None)

    # A logo file and its source URL always come from the same layer (team first, then organization);
    # the organization's catalog logo is the fallback only when no brand layer has logo data.
    logo_layer = next((l for l in layers if l["logo_path"] is not None or l["logo_source_url"] is not None), None)
    if logo_layer is not None:
        logo, logo_url = logo_layer["logo_path"], logo_layer["logo_source_url"]
    else:
        logo, logo_url = row["org_logo"], row["org_logo_url"]
    own = layers[0] if layers else {}
    colour_layer = next((layer for layer in layers if layer["primary"] is not None), {})
    return {
        "name": row["name"], "short_name": pick("short_name"), "wordmark": pick("wordmark"),
        "primary": pick("primary"), "secondary": pick("secondary"), "accent": pick("accent"),
        "logo": logo, "logo_source_url": logo_url,
        "home_rink": pick("home_rink"), "colours_from": colour_layer.get("colours_from"),
        "provenance": json.loads(own["provenance"]) if own and own.get("provenance") else None,
    }


def export_brands(db, source, season=None):
    """The Game TV contract: every team the GrayJay source knows, keyed by its GrayJay team id.

    GrayJay ids repeat across seasons, so one season is exported: the newest the source has
    unless a season is named.
    """
    source = required_text(source, "source")
    if season is None:
        season = db.execute("SELECT max(season) FROM external_teams WHERE source = ?", (source,)).fetchone()[0]
    rows = db.execute("""
        SELECT e.external_id, e.team FROM external_teams e JOIN teams t ON t.id = e.team
        WHERE e.source = ? AND e.season = ? ORDER BY e.external_id
    """, (source, season)).fetchall()
    return {"generated_at": _now(), "source": source, "season": season,
            "teams": {row["external_id"]: resolve_brand(db, row["team"]) for row in rows}}

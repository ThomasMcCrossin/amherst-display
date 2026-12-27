import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest
from PIL import Image, ImageDraw

from hockey_db.archive import Archive
from hockey_db.sources import kb
from hockey_db.store import Db

SCHEMA = Path(__file__).resolve().parents[1] / "minor_hockey_kb"


def make_kb(path):
    db = sqlite3.connect(path)
    for name in ("schema.sql", "migration_v2.sql", "migration_v3.sql"):
        db.executescript((SCHEMA / name).read_text())
    db.execute("INSERT INTO organizations (slug, name) VALUES ('cumberland', 'Cumberland County')")
    db.execute("INSERT INTO organization_aliases VALUES ('cumberland', 'cumberland')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('c-u13', '2026-27', 'U13-AA', 'cumberland', 'Cumberland Ramblers')")
    db.execute("INSERT INTO external_teams VALUES ('ccmha.grayjayleagues.com', '2026-27', '101', 'c-u13')")
    db.execute("INSERT INTO external_teams VALUES ('other.example', '2026-27', '5', 'c-u13')")
    db.execute("""INSERT INTO brands (subject_kind, subject, "primary", short_name)"""
               " VALUES ('team', 'c-u13', '#AA0000', 'Ramblers')")
    db.commit()
    db.close()


def test_collect_and_load(tmp_path):
    make_kb(tmp_path / "kb.sqlite")
    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(kb=tmp_path / "kb.sqlite")
    assert kb.collect(archive, origins) == {"saved": 1, "teams": 1}
    assert kb.collect(archive, origins) == {"saved": 0, "teams": 1}

    db = Db(tmp_path / "x.sqlite")
    kb.load(db, archive)
    assert [tuple(r) for r in db.db.execute("SELECT source, external_id, team FROM external_teams")] == [
        ("ccmha", "101", "c-u13")]
    assert [tuple(r) for r in db.db.execute('SELECT team, short_name, "primary" FROM brands')] == [
        ("c-u13", "Ramblers", "#AA0000")]
    assert db.club("Cumberland U13 AA Blades") == "cumberland"


def test_nothing_saved_loads_nothing(tmp_path):
    db = Db(tmp_path / "x.sqlite")
    kb.load(db, Archive(tmp_path / "sources"))
    assert db.one("SELECT COUNT(*) FROM teams") == 0


def test_an_emptied_knowledge_base_keeps_the_saved_copy(tmp_path):
    make_kb(tmp_path / "kb.sqlite")
    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(kb=tmp_path / "kb.sqlite")
    kb.collect(archive, origins)
    with sqlite3.connect(tmp_path / "kb.sqlite") as source:
        source.execute("DELETE FROM teams")
    with pytest.raises(ValueError, match="has 0 teams, the saved copy 1"):
        kb.collect(archive, origins)
    db = Db(tmp_path / "x.sqlite")
    kb.load(db, archive)
    assert db.one("SELECT COUNT(*) FROM teams") == 1


def test_org_brands_layered_under_team_brands_and_copied_for_unbranded_teams(tmp_path):
    path = tmp_path / "kb.sqlite"
    db = sqlite3.connect(path)
    for name in ("schema.sql", "migration_v2.sql", "migration_v3.sql"):
        db.executescript((SCHEMA / name).read_text())
    db.execute("INSERT INTO organizations (slug, name) VALUES ('northside', 'Northside Minor')")
    db.execute("INSERT INTO organizations (slug, name) VALUES ('southside', 'Southside Minor')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('n-u11', '2026-27', 'U11-C', 'northside', 'Northside U11')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('n-u13', '2026-27', 'U13-AA', 'northside', 'Northside U13')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('s-u11', '2026-27', 'U11-C', 'southside', 'Southside U11')")
    db.execute("""INSERT INTO brands (subject_kind, subject, short_name, "primary", secondary, logo_path)"""
               " VALUES ('organization', 'northside', 'NS', '#112233', '#445566', 'logos/northside.png')")
    db.execute("""INSERT INTO brands (subject_kind, subject, short_name, "primary")"""
               " VALUES ('team', 'n-u13', 'NS13', '#AA0000')")
    db.commit()
    db.close()

    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(kb=path)
    assert kb.collect(archive, origins) == {"saved": 1, "teams": 3}

    out = Db(tmp_path / "x.sqlite")
    kb.load(out, archive)
    rows = {r[0]: r[1:] for r in out.db.execute(
        'SELECT team, short_name, "primary", secondary, logo_path FROM brands ORDER BY team')}
    assert rows == {
        "n-u11": ("NS", "#112233", "#445566", "logos/northside.png"),
        "n-u13": ("NS13", "#AA0000", "#445566", "logos/northside.png"),
    }


def test_legacy_saved_kb_without_org_brands_loads_cleanly(tmp_path):
    archive = Archive(tmp_path / "sources")
    archive.put_json(kb.NAME, {
        "organizations": [["westside", "Westside Club"]],
        "aliases": [["westside", "westside"]],
        "teams": [["w-u11", "2026-27", "U11-C", "westside", "Westside U11"]],
        "external_teams": [["ccmha.grayjayleagues.com", "2026-27", "202", "w-u11"]],
        "brands": [["w-u11", "WS", "#001122", None, "logos/west.png"]],
    })
    out = Db(tmp_path / "x.sqlite")
    kb.load(out, archive)
    assert [tuple(r) for r in out.db.execute(
        'SELECT team, short_name, "primary", secondary, logo_path FROM brands')] == [
        ("w-u11", "WS", "#001122", None, "logos/west.png")]


def _new_kb(path):
    db = sqlite3.connect(path)
    for name in ("schema.sql", "migration_v2.sql", "migration_v3.sql"):
        db.executescript((SCHEMA / name).read_text())
    return db


def _write_white_bg_emblem(path, *, primary=(200, 30, 30), secondary=(20, 80, 180), fmt="JPEG"):
    img = Image.new("RGB", (100, 100), (255, 255, 255))
    draw = ImageDraw.Draw(img)
    draw.ellipse((12, 12, 88, 88), fill=(15, 20, 30), outline=(10, 10, 10), width=4)
    draw.pieslice((20, 20, 80, 80), start=180, end=360, fill=primary)
    draw.pieslice((20, 20, 80, 80), start=0, end=180, fill=secondary)
    draw.ellipse((40, 40, 60, 60), fill=(255, 255, 255))
    if fmt == "JPEG":
        img.save(path, format="JPEG", quality=92)
    else:
        img.save(path, format="PNG")


def test_collect_picks_up_new_logo_applies_to_org_peers_and_is_idempotent(tmp_path):
    kb_path = tmp_path / "kb.sqlite"
    logos_dir = tmp_path / "localgame_logos"
    logos_dir.mkdir()
    _write_white_bg_emblem(logos_dir / "555.jpg", fmt="JPEG")

    db = _new_kb(kb_path)
    db.execute("INSERT INTO organizations (slug, name) VALUES ('eastside', 'Eastside Minor')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('e-u11', '2026-27', 'U11-C', 'eastside', 'Eastside SecretAlpha')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('e-u13', '2026-27', 'U13-AA', 'eastside', 'Eastside SecretBeta')")
    db.execute("INSERT INTO brands (subject_kind, subject, logo_source_url, short_name)"
               " VALUES ('team', 'e-u11', 'https://ccmha.grayjayleagues.com/img/555', 'ES11')")
    db.commit()
    db.close()

    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(kb=kb_path, localgame_logos=logos_dir, grayjay_snapshot=None)

    first = kb.collect(archive, origins)
    assert first == {"saved": 2, "teams": 2, "logos_picked_up": 1, "logos_doubtful": 0}

    # kb/teams.json keeps Slice 1 schema (no provenance or logo_source_url).
    teams_json = json.dumps(archive.read_json(kb.NAME))
    assert "logo_source_url" not in teams_json
    assert "provenance" not in teams_json

    dest = tmp_path / "assets/logos/ccmha.grayjayleagues.com/555.png"
    assert dest.is_file()
    cleaned = Image.open(dest).convert("RGBA")
    assert cleaned.getpixel((0, 0))[3] == 0
    assert cleaned.getpixel((50, 50))[3] == 255

    auto = archive.read_json(kb.AUTO_LOGOS)
    assert auto["picked_up"] == [{
        "organization": "eastside", "name": "Eastside Minor", "image_id": "555",
        "logo_path": "logos/ccmha.grayjayleagues.com/555.png", "mode": "white_removed",
    }]
    assert "SecretAlpha" not in json.dumps(auto)
    assert "SecretBeta" not in json.dumps(auto)

    # Idempotent second run.
    assert kb.collect(archive, origins) == {"saved": 0, "teams": 2, "logos_picked_up": 1, "logos_doubtful": 0}

    out = Db(tmp_path / "x.sqlite")
    kb.load(out, archive)
    rows = {r[0]: dict(zip(("short_name", "primary", "secondary", "logo_path"), r[1:]))
            for r in out.db.execute('SELECT team, short_name, "primary", secondary, logo_path FROM brands')}
    assert rows["e-u11"]["short_name"] == "ES11"
    assert rows["e-u11"]["logo_path"] == "logos/ccmha.grayjayleagues.com/555.png"
    assert rows["e-u11"]["primary"] is not None
    assert rows["e-u11"]["secondary"] is not None
    assert rows["e-u13"]["logo_path"] == "logos/ccmha.grayjayleagues.com/555.png"
    assert rows["e-u13"]["primary"] == rows["e-u11"]["primary"]


def test_collect_replaces_temporary_logo_when_own_image_arrives(tmp_path):
    kb_path = tmp_path / "kb.sqlite"
    assets_logos = tmp_path / "assets/logos/ccmha.grayjayleagues.com"
    assets_logos.mkdir(parents=True)
    temp_logo = assets_logos / "999.png"
    temp_logo.write_bytes(b"old-temp-logo")

    logos_dir = tmp_path / "localgame_logos"
    logos_dir.mkdir()
    _write_white_bg_emblem(logos_dir / "777.png", primary=(20, 160, 60), secondary=(220, 180, 20), fmt="PNG")

    db = _new_kb(kb_path)
    db.execute("INSERT INTO organizations (slug, name) VALUES ('midtown', 'Midtown Minor')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('m-u13', '2026-27', 'U13-A', 'midtown', 'Midtown One')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('m-u15', '2026-27', 'U15-A', 'midtown', 'Midtown Two')")
    db.execute("""INSERT INTO brands (subject_kind, subject, short_name, "primary", secondary,
                  logo_path, logo_source_url, provenance)
                  VALUES ('team', 'm-u13', 'MT13', '#111111', '#222222',
                          'logos/ccmha.grayjayleagues.com/999.png',
                          'https://ccmha.grayjayleagues.com/img/777',
                          '{"temporary_logo": true}')""")
    db.commit()
    db.close()

    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(kb=kb_path, localgame_logos=logos_dir, grayjay_snapshot=None)
    res = kb.collect(archive, origins)
    assert res["logos_picked_up"] == 1
    assert res["logos_doubtful"] == 0
    assert (assets_logos / "777.png").is_file()

    out = Db(tmp_path / "x.sqlite")
    kb.load(out, archive)
    rows = {r[0]: dict(zip(("short_name", "primary", "secondary", "logo_path"), r[1:]))
            for r in out.db.execute('SELECT team, short_name, "primary", secondary, logo_path FROM brands')}
    assert rows["m-u13"]["short_name"] == "MT13"
    assert rows["m-u13"]["logo_path"] == "logos/ccmha.grayjayleagues.com/777.png"
    assert rows["m-u13"]["primary"] != "#111111"
    assert rows["m-u13"]["secondary"] != "#222222"
    # Temporary override must not leak onto org peers.
    assert "m-u15" not in rows


def test_collect_records_doubtful_logo_and_keeps_shield(tmp_path):
    kb_path = tmp_path / "kb.sqlite"
    logos_dir = tmp_path / "localgame_logos"
    logos_dir.mkdir()
    bad = Image.new("RGB", (80, 80), (20, 60, 140))
    ImageDraw.Draw(bad).ellipse((20, 20, 60, 60), fill=(255, 255, 255))
    bad.save(logos_dir / "888.png", format="PNG")

    db = _new_kb(kb_path)
    db.execute("INSERT INTO organizations (slug, name) VALUES ('westbay', 'Westbay Minor')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('w-u11', '2026-27', 'U11-B', 'westbay', 'Westbay HiddenName')")
    db.execute("INSERT INTO brands (subject_kind, subject, logo_source_url, short_name)"
               " VALUES ('team', 'w-u11', 'https://ccmha.grayjayleagues.com/img/888', 'WB')")
    db.commit()
    db.close()

    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(kb=kb_path, localgame_logos=logos_dir, grayjay_snapshot=None)
    res = kb.collect(archive, origins)
    assert res == {"saved": 2, "teams": 1, "logos_picked_up": 0, "logos_doubtful": 1}
    assert not (tmp_path / "assets/logos/ccmha.grayjayleagues.com/888.png").exists()

    auto = archive.read_json(kb.AUTO_LOGOS)
    assert auto["doubtful"] == [{
        "organization": "westbay", "name": "Westbay Minor", "image_id": "888",
        "reason": "non_uniform_background",
    }]
    assert "HiddenName" not in json.dumps(auto)

    out = Db(tmp_path / "x.sqlite")
    kb.load(out, archive)
    row = out.db.execute("SELECT logo_path FROM brands WHERE team = 'w-u11'").fetchone()
    assert row[0] is None


def test_collect_uses_grayjay_snapshot_image_id_when_logo_source_url_unset(tmp_path):
    kb_path = tmp_path / "kb.sqlite"
    logos_dir = tmp_path / "localgame_logos"
    logos_dir.mkdir()
    _write_white_bg_emblem(logos_dir / "4321.webp", fmt="PNG")
    # Save as actual WEBP
    Image.open(logos_dir / "4321.webp").save(logos_dir / "4321.webp", format="WEBP", quality=92)

    snap_path = tmp_path / "grayjay-snapshot.json"
    snap_path.write_text(json.dumps({
        "schema": "grayjay_snapshot/v1",
        "games": [{
            "team_a_id": 301,
            "team_a_logo_image_id": 4321,
            "team_b_id": 302,
            "team_b_logo_image_id": None,
        }],
    }))

    db = _new_kb(kb_path)
    db.execute("INSERT INTO organizations (slug, name) VALUES ('harbour', 'Harbour Minor')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('h-u11', '2026-27', 'U11-C', 'harbour', 'Harbour Team')")
    db.execute("INSERT INTO external_teams VALUES ('ccmha.grayjayleagues.com', '2026-27', '301', 'h-u11')")
    db.commit()
    db.close()

    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(kb=kb_path, localgame_logos=logos_dir, grayjay_snapshot=snap_path)
    res = kb.collect(archive, origins)
    assert res == {"saved": 2, "teams": 1, "logos_picked_up": 1, "logos_doubtful": 0}
    assert (tmp_path / "assets/logos/ccmha.grayjayleagues.com/4321.png").is_file()

    out = Db(tmp_path / "x.sqlite")
    kb.load(out, archive)
    row = out.db.execute("SELECT logo_path, \"primary\" FROM brands WHERE team = 'h-u11'").fetchone()
    assert row[0] == "logos/ccmha.grayjayleagues.com/4321.png"
    assert row[1] is not None

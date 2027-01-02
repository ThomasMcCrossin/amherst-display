import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest
from PIL import Image, ImageDraw

from hockey_db.archive import Archive
from hockey_db.sources import kb
from hockey_db.store import Db
from minor_hockey_kb.brands import place_team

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
    db.row_factory = sqlite3.Row
    for name in ("schema.sql", "migration_v2.sql", "migration_v3.sql"):
        db.executescript((SCHEMA / name).read_text())
    return db


def _place_auto_team(db, *, ext_id, name="Northport - Zzsurname", division="U13-A",
                     association=None, tag="gj"):
    team, how = place_team(db, source="ccmha.grayjayleagues.com", season="2026-27",
                           ext_id=ext_id, name=name, division=division,
                           association=association, tag=tag)
    assert how == "created"
    return team


def _write_white_bg_emblem(path, *, primary=(200, 30, 30), secondary=(20, 80, 180), fmt="JPEG"):
    img = Image.new("RGB", (320, 320), (255, 255, 255))
    draw = ImageDraw.Draw(img)
    draw.ellipse((40, 40, 280, 280), fill=(15, 20, 30), outline=(10, 10, 10), width=10)
    draw.pieslice((64, 64, 256, 256), start=180, end=360, fill=primary)
    draw.pieslice((64, 64, 256, 256), start=0, end=180, fill=secondary)
    draw.ellipse((128, 128, 192, 192), fill=(255, 255, 255))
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
    assert cleaned.getpixel((160, 160))[3] == 255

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
    bad = Image.new("RGB", (320, 320), (20, 60, 140))
    ImageDraw.Draw(bad).ellipse((80, 80, 240, 240), fill=(255, 255, 255))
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


def test_two_teams_in_same_club_each_keep_their_own_auto_logo(tmp_path):
    kb_path = tmp_path / "kb.sqlite"
    logos_dir = tmp_path / "localgame_logos"
    logos_dir.mkdir()
    _write_white_bg_emblem(logos_dir / "555.png", primary=(210, 25, 25), secondary=(180, 15, 15), fmt="PNG")
    _write_white_bg_emblem(logos_dir / "666.png", primary=(20, 70, 210), secondary=(15, 50, 175), fmt="PNG")

    db = _new_kb(kb_path)
    db.execute("INSERT INTO organizations (slug, name) VALUES ('ridge', 'Ridge Minor')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('r-u11', '2026-27', 'U11-C', 'ridge', 'Ridge U11')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('r-u13', '2026-27', 'U13-AA', 'ridge', 'Ridge U13')")
    db.execute("INSERT INTO brands (subject_kind, subject, logo_source_url)"
               " VALUES ('team', 'r-u11', 'https://ccmha.grayjayleagues.com/img/555')")
    db.execute("INSERT INTO brands (subject_kind, subject, logo_source_url)"
               " VALUES ('team', 'r-u13', 'https://ccmha.grayjayleagues.com/img/666')")
    db.commit()
    db.close()

    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(kb=kb_path, localgame_logos=logos_dir, grayjay_snapshot=None)
    res = kb.collect(archive, origins)
    assert res["logos_picked_up"] == 2

    out = Db(tmp_path / "x.sqlite")
    kb.load(out, archive)
    rows = {r[0]: dict(zip(("logo_path", "primary"), r[1:]))
            for r in out.db.execute('SELECT team, logo_path, "primary" FROM brands')}
    assert rows["r-u11"]["logo_path"] == "logos/ccmha.grayjayleagues.com/555.png"
    assert rows["r-u13"]["logo_path"] == "logos/ccmha.grayjayleagues.com/666.png"
    assert rows["r-u11"]["primary"] != rows["r-u13"]["primary"]
    # Verify red channel dominates u11 primary and blue channel dominates u13 primary.
    p11, p13 = rows["r-u11"]["primary"], rows["r-u13"]["primary"]
    assert int(p11[1:3], 16) > int(p11[5:7], 16)
    assert int(p13[5:7], 16) > int(p13[1:3], 16)


def test_collect_keeps_previous_auto_logo_when_source_or_snapshot_disappears(tmp_path):
    kb_path = tmp_path / "kb.sqlite"
    logos_dir = tmp_path / "localgame_logos"
    logos_dir.mkdir()
    src_file = logos_dir / "555.png"
    _write_white_bg_emblem(src_file, primary=(200, 30, 30), secondary=(20, 80, 180), fmt="PNG")
    snap_path = tmp_path / "grayjay-snapshot.json"
    snap_path.write_text(json.dumps({
        "games": [{"team_a_id": 401, "team_a_logo_image_id": 555, "team_b_id": 402, "team_b_logo_image_id": None}],
    }))

    db = _new_kb(kb_path)
    db.execute("INSERT INTO organizations (slug, name) VALUES ('valley', 'Valley Minor')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('v-u11', '2026-27', 'U11-C', 'valley', 'Valley U11')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('v-u13', '2026-27', 'U13-A', 'valley', 'Valley U13')")
    db.execute("INSERT INTO external_teams VALUES ('ccmha.grayjayleagues.com', '2026-27', '401', 'v-u11')")
    db.commit()
    db.close()

    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(kb=kb_path, localgame_logos=logos_dir, grayjay_snapshot=snap_path)
    assert kb.collect(archive, origins)["logos_picked_up"] == 1
    dest = tmp_path / "assets/logos/ccmha.grayjayleagues.com/555.png"
    assert dest.is_file()

    # Delete source image AND drop image_id from snapshot; cleaned PNG stays on disk.
    src_file.unlink()
    snap_path.write_text(json.dumps({"games": []}))
    kb.collect(archive, origins)
    auto = archive.read_json(kb.AUTO_LOGOS)
    assert "v-u11" in auto["teams"]
    assert auto["orgs"]["valley"]["logo_path"] == "logos/ccmha.grayjayleagues.com/555.png"

    out = Db(tmp_path / "x.sqlite")
    kb.load(out, archive)
    rows = {r[0]: r[1] for r in out.db.execute("SELECT team, logo_path FROM brands")}
    assert rows["v-u11"] == "logos/ccmha.grayjayleagues.com/555.png"
    assert rows["v-u13"] == "logos/ccmha.grayjayleagues.com/555.png"

    # Once cleaned PNG is deleted from disk, entry is removed.
    dest.unlink()
    kb.collect(archive, origins)
    auto_after_del = archive.read_json(kb.AUTO_LOGOS)
    assert auto_after_del["teams"] == {}
    assert auto_after_del["orgs"] == {}


def test_collect_removes_previous_auto_logo_once_kb_holds_valid_logo(tmp_path):
    kb_path = tmp_path / "kb.sqlite"
    logos_dir = tmp_path / "localgame_logos"
    logos_dir.mkdir()
    _write_white_bg_emblem(logos_dir / "555.png", fmt="PNG")
    curated = tmp_path / "assets/logos/curated.png"
    curated.parent.mkdir(parents=True, exist_ok=True)
    curated.write_bytes(b"curated-png")

    db = _new_kb(kb_path)
    db.execute("INSERT INTO organizations (slug, name) VALUES ('basin', 'Basin Minor')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('b-u11', '2026-27', 'U11-C', 'basin', 'Basin U11')")
    db.execute("INSERT INTO brands (subject_kind, subject, logo_source_url)"
               " VALUES ('team', 'b-u11', 'https://ccmha.grayjayleagues.com/img/555')")
    db.commit()
    db.close()

    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(kb=kb_path, localgame_logos=logos_dir, grayjay_snapshot=None)
    assert kb.collect(archive, origins)["logos_picked_up"] == 1
    assert "b-u11" in archive.read_json(kb.AUTO_LOGOS)["teams"]

    # Curate a valid non-temporary logo in KB; auto entry must be removed.
    db = sqlite3.connect(kb_path)
    db.execute("UPDATE brands SET logo_path = 'logos/curated.png' WHERE subject = 'b-u11'")
    db.commit()
    db.close()
    (logos_dir / "555.png").unlink()
    kb.collect(archive, origins)
    auto = archive.read_json(kb.AUTO_LOGOS)
    assert auto["teams"] == {}
    assert auto["orgs"] == {}


def test_broken_kb_logo_path_is_repaired_by_auto_logo(tmp_path):
    kb_path = tmp_path / "kb.sqlite"
    logos_dir = tmp_path / "localgame_logos"
    logos_dir.mkdir()
    _write_white_bg_emblem(logos_dir / "555.png", fmt="PNG")

    db = _new_kb(kb_path)
    db.execute("INSERT INTO organizations (slug, name) VALUES ('cove', 'Cove Minor')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('c-u11', '2026-27', 'U11-C', 'cove', 'Cove U11')")
    db.execute("""INSERT INTO brands (subject_kind, subject, short_name, "primary", logo_path, logo_source_url)
                  VALUES ('team', 'c-u11', 'CV', '#223344', 'logos/gone.png',
                          'https://ccmha.grayjayleagues.com/img/555')""")
    db.commit()
    db.close()

    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(kb=kb_path, localgame_logos=logos_dir, grayjay_snapshot=None)
    assert kb.collect(archive, origins)["logos_picked_up"] == 1
    entry = archive.read_json(kb.AUTO_LOGOS)["teams"]["c-u11"]
    assert entry["replaces_missing"] is True

    out = Db(tmp_path / "x.sqlite")
    kb.load(out, archive)
    row = out.db.execute('SELECT short_name, "primary", logo_path FROM brands WHERE team = ?', ("c-u11",)).fetchone()
    assert tuple(row) == ("CV", "#223344", "logos/ccmha.grayjayleagues.com/555.png")


def test_hand_picked_valid_non_temporary_kb_logo_is_never_overwritten(tmp_path):
    kb_path = tmp_path / "kb.sqlite"
    hand_picked = tmp_path / "assets/logos/hand.png"
    hand_picked.parent.mkdir(parents=True, exist_ok=True)
    hand_picked.write_bytes(b"hand-picked")

    logos_dir = tmp_path / "localgame_logos"
    logos_dir.mkdir()
    _write_white_bg_emblem(logos_dir / "555.png", fmt="PNG")

    db = _new_kb(kb_path)
    db.execute("INSERT INTO organizations (slug, name) VALUES ('bay', 'Bay Minor')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('bay-u11', '2026-27', 'U11-C', 'bay', 'Bay U11')")
    db.execute("""INSERT INTO brands (subject_kind, subject, short_name, "primary", logo_path, logo_source_url)
                  VALUES ('team', 'bay-u11', 'BY', '#123456', 'logos/hand.png',
                          'https://ccmha.grayjayleagues.com/img/555')""")
    db.commit()
    db.close()

    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(kb=kb_path, localgame_logos=logos_dir, grayjay_snapshot=None)
    res = kb.collect(archive, origins)
    assert res == {"saved": 1, "teams": 1}
    assert archive.read_json(kb.AUTO_LOGOS) is None
    assert not (tmp_path / "assets/logos/ccmha.grayjayleagues.com/555.png").exists()

    out = Db(tmp_path / "x.sqlite")
    kb.load(out, archive)
    row = out.db.execute('SELECT "primary", logo_path FROM brands WHERE team = ?', ("bay-u11",)).fetchone()
    assert tuple(row) == ("#123456", "logos/hand.png")


def test_collect_reports_skipped_logo_candidates_for_diagnostics(tmp_path):
    kb_path = tmp_path / "kb.sqlite"
    logos_dir = tmp_path / "localgame_logos"
    logos_dir.mkdir()

    db = _new_kb(kb_path)
    db.execute("INSERT INTO organizations (slug, name) VALUES ('northport', 'Northport Minor')")
    db.execute("INSERT INTO organizations (slug, name) VALUES ('southport', 'Southport Minor')")
    db.execute("INSERT INTO organizations (slug, name) VALUES ('eastport', 'Eastport Minor')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('n-u13', '2026-27', 'U13-A', 'northport', 'Northport SecretOne')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('s-u13', '2026-27', 'U13-A', 'southport', 'Southport SecretTwo')")
    db.execute("INSERT INTO teams (id, season, division, organization, name)"
               " VALUES ('e-u13', '2026-27', 'U13-A', 'eastport', 'Eastport SecretThree')")
    db.execute("INSERT INTO brands (subject_kind, subject, logo_source_url)"
               " VALUES ('team', 's-u13', 'https://ccmha.grayjayleagues.com/img/not-a-number')")
    db.execute("INSERT INTO brands (subject_kind, subject, logo_source_url)"
               " VALUES ('team', 'e-u13', 'https://ccmha.grayjayleagues.com/img/98765')")
    db.commit()
    db.close()

    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(kb=kb_path, localgame_logos=logos_dir, grayjay_snapshot=None)
    res = kb.collect(archive, origins)
    assert res == {"saved": 2, "teams": 3, "logos_skipped": 3}

    auto = archive.read_json(kb.AUTO_LOGOS)
    assert auto["skipped"] == [
        {"organization": "eastport", "name": "Eastport Minor", "image_id": "98765", "reason": "missing_local_file"},
        {"organization": "northport", "name": "Northport Minor", "image_id": None, "reason": "missing_image_id"},
        {"organization": "southport", "name": "Southport Minor", "image_id": None, "reason": "invalid_image_id"},
    ]
    dumped = json.dumps(auto)
    assert "SecretOne" not in dumped
    assert "SecretTwo" not in dumped
    assert "SecretThree" not in dumped
    assert "not-a-number" not in dumped


def test_missing_logos_aligns_dimension_checks_and_sanitizes_org_names(tmp_path):
    from hockey_db import queries

    assets = tmp_path / "assets"
    (assets / "logos").mkdir(parents=True)
    Image.new("RGBA", (20, 20), (10, 20, 30, 255)).save(assets / "logos/small.png", format="PNG")
    Image.new("RGBA", (400, 40), (10, 20, 30, 255)).save(assets / "logos/wide.png", format="PNG")
    Image.new("RGBA", (320, 320), (10, 20, 30, 255)).save(assets / "logos/good.png", format="PNG")

    now = 2_000_000
    kb_path = tmp_path / "kb.sqlite"
    source = _new_kb(kb_path)
    auto_one = _place_auto_team(source, ext_id="1001")
    auto_two = _place_auto_team(source, ext_id="1002", name="Northport Valley - Yycousin",
                                division="U15-A", association="Northport - Zzsurname")
    org_slug = source.execute("SELECT organization FROM teams WHERE id = ?", (auto_one,)).fetchone()[0]
    assert source.execute("SELECT organization FROM teams WHERE id = ?", (auto_two,)).fetchone()[0] == org_slug
    source.commit()
    source.close()

    archive = Archive(tmp_path / "sources")
    kb.collect(archive, SimpleNamespace(kb=kb_path, localgame_logos=None, grayjay_snapshot=None))

    b = Db(tmp_path / "hockey.sqlite")
    kb.load(b, archive)
    for slug, name in (
        ("smallclub", "Small Club - CoachSurname"),
        ("wideclub", "Wide Club (ManagerName)"),
        ("goodclub", "Good Club"),
    ):
        b.put("organizations", slug=slug, name=name)
        b.put("teams", id=f"{slug}-t", season="2026-27", division="U13-A", organization=slug, name=f"{slug} Team")
    b.put("brands", team="smallclub-t", logo_path="logos/small.png")
    b.put("brands", team="wideclub-t", logo_path="logos/wide.png")
    b.put("brands", team="goodclub-t", logo_path="logos/good.png")
    b.put("games", id="g1", season="2026-27", league="U13-A", **{"class": "regular"},
          starts_at=now + 86400, venue="Amherst Stadium", home="smallclub-t", away="wideclub-t",
          status="scheduled", period_s=600)
    b.put("games", id="g2", season="2026-27", league="U13-A", **{"class": "regular"},
          starts_at=now + 2 * 86400, venue="Amherst Stadium", home=auto_one, away="goodclub-t",
          status="scheduled", period_s=600)
    b.put("games", id="g3", season="2026-27", league="U13-A", **{"class": "regular"},
          starts_at=now + 2 * 86400, venue="Amherst Stadium", home=auto_two, away="goodclub-t",
          status="scheduled", period_s=600)
    b.db.commit()

    got = queries._ask(tmp_path, lambda db: queries.missing_logos(db, now, assets_root=assets))
    assert got == [
        {
            "organization": "smallclub",
            "name": "Small Club",
            "games": 1,
            "next_starts_at": now + 86400,
            "logo_path": "logos/small.png",
            "reason": "too_small",
            "width": 20,
            "height": 20,
        },
        {
            "organization": "wideclub",
            "name": "Wide Club",
            "games": 1,
            "next_starts_at": now + 86400,
            "logo_path": "logos/wide.png",
            "reason": "bad_aspect",
            "width": 400,
            "height": 40,
        },
        {
            "organization": queries._safe_org_ref(org_slug, opaque=True),
            "name": None,
            "games": 2,
            "next_starts_at": now + 2 * 86400,
            "logo_path": None,
            "reason": "no_logo_path",
        },
    ]
    dumped = json.dumps(got)
    assert "CoachSurname" not in dumped
    assert "ManagerName" not in dumped
    assert "Northport" not in dumped
    assert "Zzsurname" not in dumped
    assert "Yycousin" not in dumped


@pytest.mark.parametrize("two_teams", [False, True])
def test_auto_created_org_logo_diagnostics_hide_raw_club_names(tmp_path, two_teams):
    kb_path = tmp_path / "kb.sqlite"
    logos_dir = tmp_path / "localgame_logos"
    logos_dir.mkdir()
    source = _new_kb(kb_path)
    _place_auto_team(source, ext_id="1001")
    if two_teams:
        _place_auto_team(source, ext_id="1002", name="Northport Valley - Yycousin",
                         division="U15-A", association="Northport - Zzsurname")
    source.commit()
    source.close()

    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(kb=kb_path, localgame_logos=logos_dir, grayjay_snapshot=None)
    res = kb.collect(archive, origins)
    assert res["logos_skipped"] == 1
    auto = archive.read_json(kb.AUTO_LOGOS)
    [skipped] = auto["skipped"]
    assert skipped["name"] is None
    assert skipped["organization"].startswith("org-")
    assert skipped["image_id"] is None
    assert skipped["reason"] == "missing_image_id"
    assert auto["teams"] == {}
    assert auto["orgs"] == {}
    dumped = json.dumps(auto)
    assert "Northport" not in dumped
    assert "Zzsurname" not in dumped
    assert "Yycousin" not in dumped


def test_auto_created_org_picked_up_and_doubtful_hide_raw_names(tmp_path):
    kb_path = tmp_path / "kb.sqlite"
    logos_dir = tmp_path / "localgame_logos"
    logos_dir.mkdir()
    _write_white_bg_emblem(logos_dir / "555.png", fmt="PNG")
    bad = Image.new("RGB", (320, 320), (20, 60, 140))
    ImageDraw.Draw(bad).ellipse((80, 80, 240, 240), fill=(255, 255, 255))
    bad.save(logos_dir / "888.png", format="PNG")

    source = _new_kb(kb_path)
    team_ok = _place_auto_team(source, ext_id="1001")
    team_bad = _place_auto_team(source, ext_id="1002", name="Southport - Yycousin", division="U15-A")
    for team, image, short in ((team_ok, "555", "OK"), (team_bad, "888", "BAD")):
        source.execute(
            "INSERT INTO brands (subject_kind, subject, logo_source_url, short_name)"
            " VALUES ('team', ?, ?, ?)",
            (team, f"https://ccmha.grayjayleagues.com/img/{image}", short),
        )
    source.commit()
    source.close()

    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(kb=kb_path, localgame_logos=logos_dir, grayjay_snapshot=None)
    res = kb.collect(archive, origins)
    assert res["logos_picked_up"] == 1
    assert res["logos_doubtful"] == 1
    auto = archive.read_json(kb.AUTO_LOGOS)
    assert auto["picked_up"][0]["name"] is None
    assert auto["picked_up"][0]["organization"].startswith("org-")
    assert auto["doubtful"][0]["name"] is None
    assert auto["doubtful"][0]["organization"].startswith("org-")
    dumped = json.dumps(auto)
    assert "Northport" not in dumped
    assert "Southport" not in dumped
    assert "Zzsurname" not in dumped
    assert "Yycousin" not in dumped

    out = Db(tmp_path / "x.sqlite")
    kb.load(out, archive)
    rows = {r[0]: r[1] for r in out.db.execute("SELECT team, logo_path FROM brands")}
    assert rows[team_ok] == "logos/ccmha.grayjayleagues.com/555.png"
    assert rows[team_bad] is None


def test_org_level_logo_url_is_resolved_not_reported_invalid(tmp_path):
    kb_path = tmp_path / "kb.sqlite"
    logos_dir = tmp_path / "localgame_logos"
    logos_dir.mkdir()
    _write_white_bg_emblem(logos_dir / "555.jpg", fmt="JPEG")

    source = _new_kb(kb_path)
    source.execute("INSERT INTO organizations (slug, name) VALUES ('eastside', 'Eastside Minor')")
    source.execute("INSERT INTO teams (id, season, division, organization, name)"
                   " VALUES ('e-u11', '2026-27', 'U11-C', 'eastside', 'Eastside Alpha')")
    source.execute("INSERT INTO brands (subject_kind, subject, logo_source_url, short_name)"
                   " VALUES ('organization', 'eastside', 'https://ccmha.grayjayleagues.com/img/555', 'ES')")
    source.commit()
    source.close()

    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(kb=kb_path, localgame_logos=logos_dir, grayjay_snapshot=None)
    res = kb.collect(archive, origins)
    assert res == {"saved": 2, "teams": 1, "logos_picked_up": 1, "logos_doubtful": 0}
    auto = archive.read_json(kb.AUTO_LOGOS)
    assert auto["skipped"] == []
    assert auto["picked_up"] == [{
        "organization": "eastside", "name": "Eastside Minor", "image_id": "555",
        "logo_path": "logos/ccmha.grayjayleagues.com/555.png", "mode": "white_removed",
    }]
    assert (tmp_path / "assets/logos/ccmha.grayjayleagues.com/555.png").is_file()


def test_skipped_logo_diagnostics_exclude_team_with_valid_logo_path(tmp_path):
    kb_path = tmp_path / "kb.sqlite"
    logos_dir = tmp_path / "localgame_logos"
    logos_dir.mkdir()
    temp_logo = tmp_path / "assets/logos/ccmha.grayjayleagues.com/999.png"
    temp_logo.parent.mkdir(parents=True)
    temp_logo.write_bytes(b"temporary-logo")

    source = _new_kb(kb_path)
    source.execute("INSERT INTO organizations (slug, name) VALUES ('midport', 'Midport Minor')")
    source.execute("INSERT INTO teams (id, season, division, organization, name)"
                   " VALUES ('m-u11', '2026-27', 'U11-C', 'midport', 'Midport Alpha')")
    source.execute("""INSERT INTO brands (subject_kind, subject, short_name, logo_path,
                      logo_source_url, provenance)
                      VALUES ('team', 'm-u11', 'MP', 'logos/ccmha.grayjayleagues.com/999.png',
                              'https://ccmha.grayjayleagues.com/img/777',
                              '{"temporary_logo": true}')""")
    source.commit()
    source.close()

    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(kb=kb_path, localgame_logos=logos_dir, grayjay_snapshot=None)
    res = kb.collect(archive, origins)
    assert "logos_skipped" not in res
    assert archive.read_json(kb.AUTO_LOGOS) is None


def test_curated_club_with_auto_team_remains_identifiable(tmp_path):
    kb_path = tmp_path / "kb.sqlite"
    logos_dir = tmp_path / "localgame_logos"
    logos_dir.mkdir()

    source = _new_kb(kb_path)
    source.execute("INSERT INTO organizations (slug, name) VALUES ('harbor', 'Harbor Minor')")
    source.execute("INSERT INTO teams (id, season, division, organization, name)"
                   " VALUES ('harbor-u11-a-2026', '2026-27', 'U11-A', 'harbor', 'Harbor U11A')")
    source.execute("INSERT INTO teams (id, season, division, organization, name)"
                   " VALUES ('harbor-u13-a-gj777', '2026-27', 'U13-A', 'harbor', 'Harbor U13A')")
    source.commit()
    source.close()

    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(kb=kb_path, localgame_logos=logos_dir, grayjay_snapshot=None)
    res = kb.collect(archive, origins)
    assert res["logos_skipped"] == 1
    auto = archive.read_json(kb.AUTO_LOGOS)
    assert auto["skipped"] == [{
        "organization": "harbor",
        "name": "Harbor Minor",
        "image_id": None,
        "reason": "missing_image_id",
    }]

    db_path = tmp_path / "hockey.sqlite"
    db = Db(db_path)
    kb.load(db, archive)
    now = 1798800000
    db.db.execute(
        "INSERT INTO games (id, season, league, class, starts_at, venue, status, home, away)"
        " VALUES ('g1', '2026-27', 'U13-A', 'regular', ?, 'Amherst Stadium', 'scheduled',"
        "         'harbor-u13-a-gj777', 'harbor-u11-a-2026')",
        (now + 3600,),
    )
    db.db.commit()
    from hockey_db import queries
    missing = queries.missing_logos(db.db, now=now, assets_root=tmp_path / "assets")
    db.db.close()
    assert missing[0]["organization"] == "harbor"
    assert missing[0]["name"] == "Harbor Minor"


def test_source_created_team_cannot_unmask_auto_created_org(tmp_path):
    kb_path = tmp_path / "kb.sqlite"
    logos_dir = tmp_path / "localgame_logos"
    logos_dir.mkdir()

    source = _new_kb(kb_path)
    source.execute("INSERT INTO organizations (slug, name) VALUES ('northport-zzsurname', 'Northport - Zzsurname')")
    source.execute("INSERT INTO teams (id, season, division, organization, name)"
                   " VALUES ('northport-u13-gj999', '2026-27', 'U13-A', 'northport-zzsurname', 'Northport - Zzsurname')")
    source.commit()
    source.close()

    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(kb=kb_path, localgame_logos=logos_dir, grayjay_snapshot=None)
    kb.collect(archive, origins)

    db_path = tmp_path / "hockey.sqlite"
    db = Db(db_path)
    kb.load(db, archive)
    # Attach an unmapped source-created team (ccmha-2026-27-555) to the auto-created org.
    db.put("teams", ("id",), id="ccmha-2026-27-555", season="2026-27", division="U13-A",
           organization="northport-zzsurname", name="Northport Other Squad")
    db.put("external_teams", ("source", "season", "external_id"),
           source="ccmha", season="2026-27", external_id="555", team="ccmha-2026-27-555")
    now = 1798800000
    db.db.execute(
        "INSERT INTO games (id, season, league, class, starts_at, venue, status, home, away)"
        " VALUES ('g1', '2026-27', 'U13-A', 'regular', ?, 'Amherst Stadium', 'scheduled',"
        "         'northport-u13-gj999', 'ccmha-2026-27-555')",
        (now + 3600,),
    )
    db.db.commit()
    from hockey_db import queries
    missing = queries.missing_logos(db.db, now=now, assets_root=tmp_path / "assets")
    db.db.close()
    assert len(missing) == 1
    assert missing[0]["organization"].startswith("org-")
    assert "zzsurname" not in missing[0]["organization"].lower()
    assert missing[0]["name"] is None

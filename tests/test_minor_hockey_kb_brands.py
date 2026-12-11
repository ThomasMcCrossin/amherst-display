import json
import sqlite3
from pathlib import Path

import pytest
from PIL import Image

from minor_hockey_kb import KnowledgeBase, brands
from minor_hockey_kb.__main__ import main
from minor_hockey_kb.model import InputError

FIXTURES = Path(__file__).parent / "fixtures" / "minor_hockey_kb"
CCMHA = "ccmha.grayjayleagues.com"
BLUENOSE = "ccmhatournaments.grayjayleagues.com"
RAMBLERS = "cumberland-u13-aa-2026"


def logo(path, body, background=(255, 255, 255, 255), size=40):
    """A square logo: a coloured block on a background, with a transparent margin."""
    image = Image.new("RGBA", (size, size), (0, 0, 0, 0))
    inner = Image.new("RGBA", (size - 8, size - 8), background)
    image.paste(inner, (4, 4))
    image.paste(Image.new("RGBA", (16, 16), body), (12, 12))
    path.parent.mkdir(parents=True, exist_ok=True)
    image.save(path)


@pytest.fixture
def kb(tmp_path):
    with KnowledgeBase(tmp_path / "kb.sqlite") as store:
        store.import_catalog(json.loads((FIXTURES / "catalog.json").read_bytes()))
        yield store


def write(kb, action):
    with kb._write():
        return action(kb.db)


def test_fresh_and_v2_databases_both_end_at_the_brand_schema(tmp_path):
    fresh = tmp_path / "fresh.sqlite"
    with KnowledgeBase(fresh) as store:
        assert store.db.execute("PRAGMA user_version").fetchone()[0] == 3
        assert store.db.execute("SELECT count(*) FROM brands").fetchone()[0] == 0

    # Rebuild what a v2 database looked like: everything but brands, stamped version 2.
    v2 = tmp_path / "v2.sqlite"
    with KnowledgeBase(fresh) as store:
        store.import_catalog(json.loads((FIXTURES / "catalog.json").read_bytes()))
    with sqlite3.connect(fresh) as db:
        data = list(db.iterdump())
    with sqlite3.connect(v2) as db:
        for line in data:
            if "brands" not in line:
                db.execute(line)
        db.execute("PRAGMA user_version = 2")
    with KnowledgeBase(v2) as store:
        assert store.db.execute("PRAGMA user_version").fetchone()[0] == 3
        assert store.lookup_team("Cumberland Ramblers", season="2026-27", division="U13-AA")
        write(store, lambda db: brands.upsert_brand(db, "team", RAMBLERS, primary="#112233"))
        assert store.db.execute('SELECT "primary" FROM brands').fetchone()[0] == "#112233"


def test_bad_colour_and_unknown_subject_are_rejected(kb):
    with pytest.raises(InputError, match="hex"):
        write(kb, lambda db: brands.upsert_brand(db, "team", RAMBLERS, primary="red"))
    with pytest.raises(InputError, match="unknown team"):
        write(kb, lambda db: brands.upsert_brand(db, "team", "nope", primary="#112233"))


def test_extraction_prefers_a_saturated_brand_colour_over_white_background(tmp_path):
    path = tmp_path / "logo.png"
    logo(path, (200, 30, 40, 255), background=(255, 255, 255, 255))
    found = brands.extract_colours(path)
    red = found["primary"]
    r, g, b = (int(red[i:i + 2], 16) for i in (1, 3, 5))
    assert r > 180 and g < 60 and b < 70
    assert found["secondary"] is None
    assert any(hex_ == "#FFFFFF" for hex_, _ in found["logo_clusters"])  # white seen, never chosen


def test_extraction_picks_two_distinct_hues_and_ignores_transparent_pixels(tmp_path):
    path = tmp_path / "two.png"
    image = Image.new("RGBA", (40, 40), (0, 0, 0, 0))
    image.paste(Image.new("RGBA", (20, 40), (10, 40, 140, 255)), (0, 0))
    image.paste(Image.new("RGBA", (10, 40), (230, 180, 20, 255)), (20, 0))
    image.save(path)
    found = brands.extract_colours(path)
    assert found["primary"].startswith("#0") and found["secondary"].startswith("#E")
    assert all(hex_ != "#000000" for hex_, _ in found["logo_clusters"])


def test_manual_override_survives_extraction_and_reseed(kb, tmp_path):
    root = tmp_path / "assets"
    logo(root / "a.png", (10, 160, 60, 255))
    write(kb, lambda db: brands.upsert_brand(db, "team", RAMBLERS, logo_path="a.png", colours_from="logo"))
    write(kb, lambda db: brands.set_manual(db, "team", RAMBLERS, primary="#ff00aa", accent="#010203"))
    report = write(kb, lambda db: brands.extract_brands(db, root, redo=True))
    assert report["kept_manual"] == 1 and report["extracted"] == []
    write(kb, lambda db: brands.upsert_brand(db, "team", RAMBLERS, primary="#00FF00", colours_from="logo"))
    row = brands.get_brand(kb.db, "team", RAMBLERS)
    assert (row["primary"], row["accent"], row["colours_from"]) == ("#FF00AA", "#010203", "manual")


def test_extraction_fills_logo_brands_and_leaves_existing_colours_unless_redone(kb, tmp_path):
    root = tmp_path / "assets"
    logo(root / "a.png", (10, 160, 60, 255))
    write(kb, lambda db: brands.upsert_brand(db, "team", RAMBLERS, logo_path="a.png"))
    assert write(kb, lambda db: brands.extract_brands(db, root))["extracted"] == [f"team/{RAMBLERS}"]
    row = brands.get_brand(kb.db, "team", RAMBLERS)
    assert row["colours_from"] == "logo" and row["primary"].startswith("#0")
    assert write(kb, lambda db: brands.extract_brands(db, root))["extracted"] == []
    assert write(kb, lambda db: brands.extract_brands(db, root, redo=True))["extracted"] == [f"team/{RAMBLERS}"]


def test_team_brand_overrides_organization_field_by_field(kb):
    write(kb, lambda db: brands.upsert_brand(
        db, "organization", "cumberland", primary="#111111", secondary="#222222",
        short_name="CCMHA", home_rink="Amherst Stadium", logo_path="org.png", colours_from="logo"))
    write(kb, lambda db: brands.upsert_brand(db, "team", RAMBLERS, primary="#AA0000", logo_path="team.png",
                                             colours_from="manual"))
    resolved = brands.resolve_brand(kb.db, RAMBLERS)
    assert resolved["primary"] == "#AA0000"        # team wins
    assert resolved["secondary"] == "#222222"      # org fills the gap
    assert resolved["logo"] == "team.png"
    assert (resolved["short_name"], resolved["home_rink"]) == ("CCMHA", "Amherst Stadium")
    assert resolved["name"] == "Cumberland Ramblers"
    other = brands.resolve_brand(kb.db, "cumberland-u18-a-2026")
    assert (other["primary"], other["logo"]) == ("#111111", "org.png")


def test_org_catalog_logo_is_the_last_logo_fallback(kb):
    assert brands.resolve_brand(kb.db, RAMBLERS)["logo"] == "cumberland.png"


def test_seed_and_export_shape(kb, tmp_path):
    cache_logos, bluenose_dir, root = tmp_path / "logos", tmp_path / "bluenose", tmp_path / "assets"
    logo(cache_logos / "501.png", (200, 30, 40, 255))
    logo(bluenose_dir / "logos" / "15000.png", (10, 20, 30, 255))
    (bluenose_dir / "teams.json").write_bytes((FIXTURES / "brand_bluenose_teams.json").read_bytes())

    def run(db):
        return (brands.seed_bluenose(db, bluenose_dir / "teams.json", root),
                brands.seed_ccmha(db, FIXTURES / "brand_schedule_cache.json", cache_logos, root),
                brands.extract_brands(db, root))

    blue, main_ws, extracted = write(kb, run)
    assert (blue["catalog"], blue["created"]) == (1, 0)
    assert (main_ws["catalog"], main_ws["created"], main_ws["logos"]) == (2, 1, 1)
    assert extracted["extracted"] == ["team/cumberland-u13-aa-2026"]

    out = brands.export_brands(kb.db, CCMHA)
    assert set(out) == {"generated_at", "source", "teams"} and out["source"] == CCMHA
    assert set(out["teams"]) == {"7001", "7002", "7003"}
    ramblers = out["teams"]["7001"]
    assert set(ramblers) == {"name", "short_name", "wordmark", "primary", "secondary", "accent", "logo",
                             "logo_source_url", "home_rink", "colours_from", "provenance"}
    assert ramblers["name"] == "Cumberland Ramblers" and ramblers["logo"] == f"logos/{CCMHA}/501.png"
    assert ramblers["logo_source_url"] == f"https://{CCMHA}/img/501"
    assert ramblers["colours_from"] == "logo" and ramblers["primary"].startswith("#C")
    assert ramblers["provenance"]["source"] == "schedule-cache.json"
    # A GrayJay team with no logo file and no catalog match still exports, colours unset.
    bulldogs = out["teams"]["7003"]
    assert bulldogs["name"] == "Antigonish Bulldogs" and bulldogs["logo"] is None and bulldogs["primary"] is None
    assert bulldogs["logo_source_url"] == f"https://{CCMHA}/img/503"
    # Bluenose seeded colours come through untouched under its own source.
    truro = brands.export_brands(kb.db, BLUENOSE)["teams"]["15000"]
    assert (truro["primary"], truro["secondary"]) == ("#112233", "#AABBCC")
    assert truro["provenance"]["source"] == "bluenose-teams.json"
    json.dumps(out)


def test_seed_is_repeatable_and_cli_round_trip(tmp_path, capsys):
    db, root = tmp_path / "kb.sqlite", tmp_path / "assets"
    logos = tmp_path / "logos"
    logo(logos / "501.png", (200, 30, 40, 255))
    assert main(["--db", str(db), "catalog", str(FIXTURES / "catalog.json")]) == 0
    seed = ["--db", str(db), "brand-seed", "--asset-root", str(root),
            "--bluenose-teams", str(FIXTURES / "brand_bluenose_teams.json"),
            "--ccmha-cache", str(FIXTURES / "brand_schedule_cache.json"), "--ccmha-logos", str(logos)]
    assert main(seed) == 0 and main(seed) == 0
    assert main(["--db", str(db), "brand-set", "--kind", "team", "--subject", RAMBLERS,
                 "--primary", "#123456"]) == 0
    assert main(seed) == 0
    capsys.readouterr()
    out = tmp_path / "out" / "brands.json"
    assert main(["--db", str(db), "brand-export", "--source", CCMHA, "--out", str(out)]) == 0
    exported = json.loads(out.read_text())["teams"]
    assert len(exported) == 3 and exported["7001"]["primary"] == "#123456"
    assert exported["7001"]["colours_from"] == "manual"


def test_manual_short_name_and_wordmark_survive_seed_and_extraction(tmp_path):
    db, root, logos = tmp_path / "kb.sqlite", tmp_path / "assets", tmp_path / "logos"
    logo(logos / "501.png", (200, 30, 40, 255))
    seed = ["--db", str(db), "brand-seed", "--asset-root", str(root),
            "--bluenose-teams", str(FIXTURES / "brand_bluenose_teams.json"),
            "--ccmha-cache", str(FIXTURES / "brand_schedule_cache.json"), "--ccmha-logos", str(logos)]
    assert main(["--db", str(db), "catalog", str(FIXTURES / "catalog.json")]) == 0
    assert main(seed) == 0
    assert main(["--db", str(db), "brand-set", "--kind", "team", "--subject", RAMBLERS,
                 "--short-name", "Ramblers", "--wordmark", "RAMBLERS", "--note", "captain"]) == 0
    assert main(seed) == 0
    assert main(["--db", str(db), "brand-extract", "--asset-root", str(root), "--redo"]) == 0
    with KnowledgeBase(db) as store:
        row = brands.get_brand(store.db, "team", RAMBLERS)
        assert (row["short_name"], row["wordmark"]) == ("Ramblers", "RAMBLERS")
        assert row["colours_from"] == "logo"          # text-only override leaves colours to extraction
        assert json.loads(row["provenance"])["note"] == "captain"
        brand = brands.resolve_brand(store.db, RAMBLERS)
        assert (brand["short_name"], brand["wordmark"]) == ("Ramblers", "RAMBLERS")
        # Other fields still follow the seed.
        assert brand["logo"] == f"logos/{CCMHA}/501.png"

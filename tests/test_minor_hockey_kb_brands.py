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
    assert set(out) == {"generated_at", "source", "season", "teams"} and out["source"] == CCMHA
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


def cache(tmp_path, rows):
    path = tmp_path / "cache.json"
    path.write_text(json.dumps({"fetched_at": 1797000000, "raw": rows}))
    return path


def game(a, name, league="U13-AA", image=None, short=None, **extra):
    return {"team_a_id": a, "team_a_name": name, "team_a_short_name": short,
            "team_a_logo_image_id": image, "league_short_name": league, **extra}


def test_seed_skips_odd_cache_rows_instead_of_aborting(kb, tmp_path):
    rows = [{"game_id": 1, "detail": "per-game detail row"}, "junk", {"team_a_id": 5, "team_a_name": None},
            game(7001, "Cumberland Ramblers", league=None, league_name="U13-AA")]
    del rows[-1]["league_short_name"]
    report = write(kb, lambda db: brands.seed_ccmha(db, cache(tmp_path, rows), tmp_path, tmp_path / "a"))
    assert report["teams"] == 1 and report["skipped"] == []  # league_name stood in for league_short_name


def test_a_valid_division_beats_an_earlier_invalid_one(kb, tmp_path):
    rows = [game(7001, "Cumberland Ramblers", league="Exhibition"), game(7001, "Cumberland Ramblers"),
            game(7009, "Nowhere Nobodies", league="Exhibition")]
    report = write(kb, lambda db: brands.seed_ccmha(db, cache(tmp_path, rows), tmp_path, tmp_path / "a"))
    assert report["teams"] == 1 and report["catalog"] == 1
    assert [row["id"] for row in report["skipped"]] == ["7009"]
    assert set(brands.export_brands(kb.db, CCMHA)["teams"]) == {"7001"}


def test_export_never_pairs_an_org_logo_file_with_a_team_logo_url(kb):
    write(kb, lambda db: brands.upsert_brand(db, "organization", "cumberland", logo_path="org.png",
                                             logo_source_url="https://example.test/org"))
    write(kb, lambda db: brands.upsert_brand(db, "team", RAMBLERS, logo_source_url="https://example.test/team"))
    brand = brands.resolve_brand(kb.db, RAMBLERS)
    assert (brand["logo"], brand["logo_source_url"]) == (None, "https://example.test/team")
    write(kb, lambda db: brands.upsert_brand(db, "team", RAMBLERS, logo_path="team.png"))
    brand = brands.resolve_brand(kb.db, RAMBLERS)
    assert (brand["logo"], brand["logo_source_url"]) == ("team.png", "https://example.test/team")
    other = brands.resolve_brand(kb.db, "cumberland-u18-a-2026")
    assert (other["logo"], other["logo_source_url"]) == ("org.png", "https://example.test/org")


def test_reseed_never_clears_a_stored_logo_or_name(kb, tmp_path):
    logos, root = tmp_path / "logos", tmp_path / "assets"
    logo(logos / "501.png", (200, 30, 40, 255))
    first = cache(tmp_path, [game(7001, "Cumberland Ramblers", image=501, short="Cumberland")])
    write(kb, lambda db: brands.seed_ccmha(db, first, logos, root))
    (logos / "501.png").unlink()  # source file gone, copy under the asset root remains
    second = cache(tmp_path, [game(7001, "Cumberland Ramblers", image=None, short="")])
    write(kb, lambda db: brands.seed_ccmha(db, second, logos, root))
    third = cache(tmp_path, [game(7001, "Cumberland Ramblers", image=501, short=None)])
    write(kb, lambda db: brands.seed_ccmha(db, third, logos, root))
    row = brands.get_brand(kb.db, "team", RAMBLERS)
    assert row["logo_path"] == f"logos/{CCMHA}/501.png" and (root / row["logo_path"]).is_file()
    assert row["short_name"] == "Cumberland" and row["logo_source_url"] == f"https://{CCMHA}/img/501"


def test_export_is_one_season_newest_by_default(kb):
    def add(db):
        db.execute("INSERT INTO teams VALUES ('old-team', '2025-26', 'U13-AA', 'cumberland', 'Old Ramblers', NULL, NULL)")
        db.execute("INSERT INTO external_teams VALUES (?, '2025-26', '7001', 'old-team')", (CCMHA,))
        db.execute("INSERT INTO external_teams VALUES (?, '2026-27', '7001', ?)", (CCMHA, RAMBLERS))
    write(kb, add)
    newest = brands.export_brands(kb.db, CCMHA)
    assert newest["season"] == "2026-27" and newest["teams"]["7001"]["name"] == "Cumberland Ramblers"
    assert brands.export_brands(kb.db, CCMHA, "2025-26")["teams"]["7001"]["name"] == "Old Ramblers"


def test_export_file_is_replaced_whole_and_leaves_no_temporary(tmp_path):
    db, out = tmp_path / "kb.sqlite", tmp_path / "brands.json"
    assert main(["--db", str(db), "catalog", str(FIXTURES / "catalog.json")]) == 0
    out.write_text("previous good file")
    assert main(["--db", str(db), "brand-export", "--source", CCMHA, "--out", str(out)]) == 0
    assert json.loads(out.read_text())["source"] == CCMHA
    assert [p.name for p in tmp_path.iterdir() if p.name.endswith(".tmp")] == []


def test_seed_keeps_manual_provenance_and_records_its_own_beside_it(kb, tmp_path):
    write(kb, lambda db: brands.set_manual(db, "team", RAMBLERS, short_name="Ramblers", note="captain call"))
    manual = json.loads(brands.get_brand(kb.db, "team", RAMBLERS)["provenance"])
    seeded = cache(tmp_path, [game(7001, "Cumberland Ramblers", short="Cumberland")])
    write(kb, lambda db: brands.seed_ccmha(db, seeded, tmp_path, tmp_path / "a"))
    after = json.loads(brands.get_brand(kb.db, "team", RAMBLERS)["provenance"])
    assert {k: after[k] for k in manual} == manual
    assert after["note"] == "captain call" and after["manual_fields"] == ["short_name"]
    assert after["seed"]["source"] == "schedule-cache.json"
    assert brands.resolve_brand(kb.db, RAMBLERS)["short_name"] == "Ramblers"


def test_an_all_neutral_logo_has_no_brand_colour(tmp_path):
    path = tmp_path / "grey.png"
    logo(path, (30, 30, 30, 255), background=(255, 255, 255, 255))
    found = brands.extract_colours(path)
    assert found["primary"] is None and found["secondary"] is None and found["logo_clusters"]

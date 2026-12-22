import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest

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

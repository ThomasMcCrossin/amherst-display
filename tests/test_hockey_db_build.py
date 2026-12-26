"""The rebuild as a whole: made-up files in, one checked file out, and nothing half-done left behind."""

import json
import os
import sqlite3

import pytest

from hockey_db import __main__ as cli
from hockey_db import build
from hockey_db.archive import Archive
from hockey_db.sources import bluenose
from hockey_db.store import Db


def snapshot(at, *games):
    return {"schema": "grayjay_snapshot/v1", "captured_at": "2026-12-20T10:00:00+00:00", "captured_at_epoch": at,
            "window_start": "2026-12-20", "window_end": "2027-01-10", "complete": {}, "games": list(games)}


def game(ref, day="2026-12-27", home=1, away=2):
    return {"game_id": ref, "game_date": day, "game_start_time": "18:00:00", "league_name": "U13-AA",
            "subseason_name": "Regular Season", "venue_name": "Amherst Stadium", "game_locked": 0,
            "goals_a": None, "goals_b": None, "team_a_id": away, "team_b_id": home,
            "team_a_name": f"Visitors {away}", "team_b_name": f"Locals {home}",
            "team_a_team_sys_admin_hide_team": 0, "team_b_team_sys_admin_hide_team": 0}


@pytest.fixture
def root(tmp_path, monkeypatch):
    """A private folder with ten games in it, and no way to reach the real files of this computer."""
    for name in ("KB", "GRAYJAY_DIR", "GRAYJAY_SNAPSHOT", "BLUENOSE_DIR", "MHL_DIR", "READINGS", "RAMS_DIR",
                 "BACKUP_ENV", "MHL_STANDINGS"):
        monkeypatch.setenv(f"HOCKEY_DB_{name}", str(tmp_path / "nowhere" / name))
    monkeypatch.setenv("HOCKEY_DB_ROOT", str(tmp_path / "db"))
    archive = Archive(tmp_path / "db/sources")
    archive.put_json("grayjay/schedule/1797900000.json", snapshot(1797900000, *(game(n) for n in range(1, 11))))
    return tmp_path / "db"


def run(capsys, *argv):
    code = cli.main(list(argv))
    return code, json.loads(capsys.readouterr().out)


def test_two_rebuilds_are_the_same_bytes_wherever_the_files_are(root, tmp_path):
    first = build.rebuild(Archive(root / "sources"), root / "hockey.sqlite")
    (root / "sources").rename(tmp_path / "restored")
    second = build.rebuild(Archive(tmp_path / "restored"), tmp_path / "again.sqlite")
    assert first == second
    assert (root / "hockey.sqlite").read_bytes() == (tmp_path / "again.sqlite").read_bytes()


def test_verify_says_whether_the_live_file_matches_its_sources(root, capsys):
    assert run(capsys, "rebuild")[0] == 0
    code, said = run(capsys, "verify")
    assert (code, said["identical"], said["live_is_the_same"]) == (0, True, True)
    Archive(root / "sources").put_json("grayjay/schedule/1797990000.json", snapshot(1797990000, game(99)))
    assert run(capsys, "verify")[1]["live_is_the_same"] is False
    assert sorted(p.name for p in root.iterdir()) == [".lock", "hockey.sqlite", "sources"]


def test_a_reader_keeps_the_version_it_opened(root):
    archive, live = Archive(root / "sources"), root / "hockey.sqlite"
    build.rebuild(archive, live)
    reader = build.read_only(live)
    assert reader.execute("SELECT COUNT(*) FROM games").fetchone()[0] == 10
    archive.put_json("grayjay/schedule/1797990000.json", snapshot(1797990000, game(11)))
    build.rebuild(archive, live)
    assert reader.execute("SELECT COUNT(*) FROM games").fetchone()[0] == 10
    assert build.tables(live)["games"] == 11


def test_a_rebuild_that_lost_games_is_refused_and_changes_nothing(root, capsys):
    run(capsys, "rebuild")
    before = (root / "hockey.sqlite").read_bytes()
    saved = root / "sources/grayjay/schedule/1797900000.json"
    saved.write_text(json.dumps(snapshot(1797900000, game(1))))
    assert run(capsys, "rebuild") == (1, {"status": "refused", "reason": "the new file has 1 games and the last one 10"})
    assert (root / "hockey.sqlite").read_bytes() == before
    assert not (root / "hockey.sqlite.new").exists()
    assert run(capsys, "rebuild", "--allow-fewer")[0] == 0


def test_a_failed_build_leaves_the_live_file_and_never_quotes_a_row(root, capsys, monkeypatch):
    run(capsys, "rebuild")
    before = (root / "hockey.sqlite").read_bytes()

    def broken(db, archive):
        raise KeyError("Player One")
    monkeypatch.setattr(bluenose, "load", broken)
    code, said = run(capsys, "rebuild")
    assert code == 1 and said["status"] == "failed" and said["reason"].startswith("KeyError at ")
    assert "Player" not in json.dumps(said)
    assert (root / "hockey.sqlite").read_bytes() == before


def test_a_second_writer_is_turned_away(root, capsys):
    with build.only_writer(root):
        assert run(capsys, "rebuild") == (1, {"status": "refused", "reason": "another run is writing"})


def test_the_files_are_readable_by_their_owner_only(root, capsys):
    run(capsys, "rebuild")
    run(capsys, "export")
    for path in [root / "hockey.sqlite", *root.glob("exports/*"), *root.glob("sources/**/*.json")]:
        assert os.stat(path).st_mode & 0o077 == 0, path.name


def test_a_nightly_run_with_a_missing_source_still_rebuilds_and_says_so(root, capsys):
    code, said = run(capsys, "run", "--no-backup")
    assert said["rebuild"]["rows"]["games"] == 10
    assert code == 1 and said["status"] == "partial" and said["failed"] == ["collect"]
    assert json.loads((root / "last-run.json").read_text())["status"] == "partial"


def test_a_null_never_erases_what_is_known(tmp_path):
    db = Db(tmp_path / "x.sqlite")
    db.put("organizations", ("slug",), slug="a", name="Club A")
    db.put("teams", ("id",), id="t", season="2026-27", division="U13", organization="a", name="Team")
    db.put("brands", ("team",), team="t", short_name="T", primary="#112233")
    db.put("brands", ("team",), team="t", short_name="TT", primary=None)
    assert tuple(db.db.execute('SELECT short_name, "primary" FROM brands').fetchone()) == ("TT", "#112233")


def test_a_team_seen_by_id_first_gets_its_name_and_club_later(tmp_path):
    db = Db(tmp_path / "x.sqlite")
    db.put("organizations", ("slug",), slug="northside", name="Northside")
    db.aliases = {"northside": "northside"}
    team = db.team("ccmha", "2026-27", 5)
    assert db.team("ccmha", "2026-27", 5, "Northside U13AA Foxes", "U13-AA") == team
    assert tuple(db.db.execute("SELECT name, division, organization FROM teams").fetchone()) == (
        "Northside U13AA Foxes", "U13-AA", "northside")


def test_the_archive_never_deletes_and_skips_half_written_files(tmp_path):
    archive = Archive(tmp_path / "sources")
    assert archive.put("a/b/1.json", b"1") is True
    assert archive.put("a/b/1.json", b"1") is False
    (tmp_path / "sources/a/b/.new-half").write_text("{")
    assert [archive.name(p) for p in archive.files("a/**/*")] == ["a/b/1.json"]
    assert os.stat(tmp_path / "sources/a/b").st_mode & 0o077 == 0


def test_the_schema_holds_what_the_rules_say(tmp_path):
    db = Db(tmp_path / "x.sqlite")
    db.put("organizations", slug="a", name="Club A")
    for team in ("h", "v"):
        db.put("teams", id=team, season="s", division="d", organization="a", name=team)
    final = dict(id="g", season="s", league="L", home="h", away="v", status="final", **{"class": "regular"})
    with pytest.raises(sqlite3.IntegrityError):
        db.put("games", **final)
    db.put("games", **final, decision="FORFEIT")


def test_a_source_on_a_failing_disk_does_not_stop_the_others(root, tmp_path, capsys, monkeypatch):
    locked = tmp_path / "locked"
    locked.mkdir()
    monkeypatch.setenv("HOCKEY_DB_RAMS_DIR", str(locked))
    locked.chmod(0)
    try:
        said = run(capsys, "run", "--no-backup")[1]
    finally:
        locked.chmod(0o700)
    assert said["collect"]["clips"]["failed"].startswith("PermissionError at ")
    assert said["rebuild"]["rows"]["games"] == 10


def test_a_failed_export_is_not_called_a_failed_rebuild(root, capsys, monkeypatch):
    def broken(database, folder):
        raise OSError("disk full")
    monkeypatch.setattr(cli.export, "write", broken)
    said = run(capsys, "run", "--no-backup")[1]
    assert "sha256" in said["rebuild"] and said["export"]["game_times"] == {"failed": "OSError"}
    assert "export" in said["failed"] and "rebuild" not in said["failed"]


def test_a_source_name_with_a_typo_is_an_error(root):
    with pytest.raises(SystemExit):
        cli.main(["collect", "grayjya"])


def test_a_bad_feed_inside_a_step_fails_the_run(root, capsys, monkeypatch, tmp_path):
    board = tmp_path / "board.json"
    board.write_text("{bad")
    monkeypatch.setenv("HOCKEY_DB_MHL_STANDINGS", str(board))
    monkeypatch.setenv("HOCKEY_DB_MHL_DIR", str(tmp_path))
    code, said = run(capsys, "collect", "mhl")
    assert (code, said["status"], said["failed"]) == (1, "partial", ["collect"])

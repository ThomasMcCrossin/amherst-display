"""Ramblers recordings and clips: collected from tiny fake video files, then loaded into the database."""
import hashlib
import json
import os
import shutil
from dataclasses import fields

import pytest

from hockey_db.archive import Archive
from hockey_db.config import Origins
from hockey_db.sources import clips
from hockey_db.store import Db

VIDEO = b"whole game"
CUT = b"one goal"
SHA = hashlib.sha256(VIDEO).hexdigest()
CUT_SHA = hashlib.sha256(CUT).hexdigest()
FOLDER = "highlights/2026-12-10/games/Visitors vs Home"


@pytest.fixture(autouse=True)
def no_ffprobe(monkeypatch):
    monkeypatch.setattr(clips, "probe", lambda path: 3600.5)


def origins(tmp_path):
    return Origins(**{f.name: tmp_path / "nowhere" / f.name for f in fields(Origins)}
                   | {"rams_archive": tmp_path / "rams"})


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(value if isinstance(value, bytes) else json.dumps(value).encode())


def goal(time, team="Home", **change):
    return {"type": "goal", "period": 1, "time": time, "team": team, "video_time": 100.0, "before_seconds": 8,
            "after_seconds": 4, "path": "clips/g1.mp4"} | change


def game_folder(tmp_path, entries, folder=FOLDER, number=42):
    folder = tmp_path / "rams" / folder
    write(tmp_path / "rams/full.mp4", VIDEO)
    write(folder / "clips/g1.mp4", CUT)
    write(folder / "data/clips_manifest.json", {"clips": entries})
    os.utime(folder / "data/clips_manifest.json", (1000, 1000))
    write(folder / "source/watch_rams_source.json",
          {"game_id": number, "watch_rams_video_path": str(tmp_path / "rams/full.mp4")})
    write(folder / "data/event_matching_log.json", {"entries": [
        {"match_result": {"video_time": 99.0}, "event": {"period": 1, "time_elapsed_seconds": 60}},
        {"match_result": None, "event": {"period": 1, "time_elapsed_seconds": 90}}]})
    return folder


def collect(tmp_path):
    archive = Archive(tmp_path / "state/sources")
    return archive, clips.collect(archive, origins(tmp_path))


def load(tmp_path, archive, name="x.sqlite"):
    b = Db(tmp_path / name)
    b.put("organizations", slug="club", name="Club")
    for team in ("Home", "Visitors"):
        b.put("teams", id=team, season="2026-27", division="Junior A", organization="club", name=team)
    b.put("games", id="mhl:42", season="2026-27", league="MHL", **{"class": "regular"}, home="Home",
          away="Visitors", status="scheduled")
    for ident, at in (("goal-a", 70), ("goal-b", 600)):
        b.put("events", id=ident, game="mhl:42", kind="goal", team="Home", period=1, elapsed_s=at, source="mhl")
    clips.load(b, archive)
    return b


def rows(b, sql):
    return [tuple(r) for r in b.db.execute(sql)]


CLIPS = "SELECT id, event, state, reason, start_s, end_s, moment_s, sha256, bytes FROM clips ORDER BY id"


def test_recording_clips_anchors_and_missing_goals(tmp_path):
    game_folder(tmp_path, [goal("1:00"), {"type": "penalty"}])
    archive, done = collect(tmp_path)
    assert done == {"games": 1, "changed": 1, "no_game_id": 0, "unreadable": 0, "bad_clips": 0}
    b = load(tmp_path, archive)
    assert rows(b, "SELECT id, origin, bytes, duration_s, added_at, state FROM media") == [
        (SHA, "flo", len(VIDEO), 3600.5, 1000, "kept")]
    assert rows(b, CLIPS) == [
        ("goal-b:none", "goal-b", "missing", "no goal clip manifest imported for this game",
         None, None, None, None, None),
        (f"mhl:42:1:60:{SHA[:12]}", "goal-a", "ready", None, 92.0, 104.0, 100.0, CUT_SHA, len(CUT))]
    assert rows(b, "SELECT offset_s, game, period, elapsed_s, method FROM media_anchors") == [
        (99.0, "mhl:42", 1, 60, "scorebug clock")]


def test_wrong_team_is_not_matched_and_a_bad_window_is_clamped(tmp_path):
    game_folder(tmp_path, [goal("1:00", team="Visitors", after_seconds=-2)])
    archive, _ = collect(tmp_path)
    b = load(tmp_path, archive)
    assert rows(b, "SELECT event, state, reason, start_s, end_s, moment_s FROM clips WHERE media IS NOT NULL") == [
        (None, "ready", "no goal within 30 s for that team", 92.0, 98.0, 98.0)]


def test_not_mounted_touches_nothing(tmp_path):
    archive, done = collect(tmp_path)
    assert done == {"rams_archive": "not mounted"}
    (tmp_path / "rams").mkdir()
    assert collect(tmp_path)[1] == {"rams_archive": "not mounted"}
    assert not (tmp_path / "state").exists()


def test_deleted_files_keep_their_checksums(tmp_path):
    folder = game_folder(tmp_path, [goal("1:00")])
    archive, _ = collect(tmp_path)
    (tmp_path / "rams/full.mp4").unlink()
    shutil.rmtree(folder / "clips")
    archive, done = collect(tmp_path)
    assert done["changed"] == 1
    b = load(tmp_path, archive)
    assert rows(b, "SELECT id, bytes, duration_s, added_at, state FROM media") == [
        (SHA, len(VIDEO), 3600.5, 1000, "deleted")]
    assert rows(b, "SELECT id, state, sha256, bytes FROM clips WHERE media IS NOT NULL") == [
        (f"mhl:42:1:60:{SHA[:12]}", "located", CUT_SHA, len(CUT))]
    assert collect(tmp_path)[1]["changed"] == 0


def test_recording_gone_before_it_was_hashed(tmp_path):
    game_folder(tmp_path, [goal("1:00")])
    (tmp_path / "rams/full.mp4").unlink()
    archive, _ = collect(tmp_path)
    b = load(tmp_path, archive)
    assert rows(b, "SELECT id, bytes, duration_s, state FROM media") == [("lost:mhl:42", None, None, "deleted")]


def test_collect_twice_changes_nothing_and_added_at_follows_the_manifest(tmp_path):
    folder = game_folder(tmp_path, [goal("1:00")])
    manifest = folder / "data/clips_manifest.json"
    archive, _ = collect(tmp_path)
    saved = archive.files("clips/*.json")[0]
    before = saved.read_bytes()
    os.utime(manifest, (2000, 2000))
    assert collect(tmp_path)[1]["changed"] == 0
    assert saved.read_bytes() == before
    write(manifest, {"clips": [goal("1:01")]})
    os.utime(manifest, (3000, 3000))
    collect(tmp_path)
    assert json.loads(saved.read_bytes())["added_at"] == 3000
    assert (tmp_path / "state/checksums.json").stat().st_mode & 0o777 == 0o600


def test_rerun_folders_take_the_id_from_the_box_score_and_others_are_counted(tmp_path):
    folder = game_folder(tmp_path, [goal("1:00")], folder="games-2025-26-rerun/Games/Old", number=None)
    write(folder / "data/game_metadata.json", {"box_score": {"_amherst_display": {"game_id": 7}}})
    game_folder(tmp_path, [goal("1:00")], number=None)
    archive, done = collect(tmp_path)
    assert (done["games"], done["no_game_id"]) == (1, 1)
    assert [archive.name(p) for p in archive.files("clips/*.json")] == ["clips/Old-7.json"]
    b = load(tmp_path, archive)      # game 7 is not in the database: nothing of it is loaded
    assert rows(b, "SELECT COUNT(*) FROM media") == [(0,)]

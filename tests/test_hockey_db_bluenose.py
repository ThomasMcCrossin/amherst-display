import json
from types import SimpleNamespace

import pytest

from hockey_db.archive import Archive
from hockey_db.sources import bluenose
from hockey_db.store import Db

START = 1793530800   # 2026-11-01 in Halifax


def state():
    goal = {"id": 7, "team_id": 1, "period": 2, "min": 3, "sec": 5, "created": "2026-11-01 12:00:00", "en": False,
            "pp": True, "sh": False, "scorer": {"first": "Player", "last": "One"}, "assists": [None],
            "player_ids": [11]}
    game = {"id": 500, "home_id": 1, "away_id": 2, "home": "Alpha", "away": "Beta", "division": "U13",
            "status": "final", "home_score": 1, "away_score": 0, "start_ts": START, "venue": "Rink",
            "subseason": "Round Robin"}
    standing = {"team_id": 1, "team": "Alpha", "gp": 1, "w": 1, "l": 0, "t": 0, "otl": 0, "pts": 2, "gf": 1, "ga": 0}
    return {"games": [game], "goals": {"500": [goal]}, "standings_fetched_at": START + 9,
            "divisions": [{"name": "U13", "standings": [standing]}]}


def test_collect_and_load(tmp_path):
    (tmp_path / "in").mkdir()
    (tmp_path / "in/bluenose-state-a.json").write_text(json.dumps(state()))
    archive = Archive(tmp_path / "sources")
    assert bluenose.collect(archive, SimpleNamespace(bluenose=tmp_path / "in")) == {"files": 1, "saved": 1}

    db = Db(tmp_path / "x.sqlite")
    bluenose.load(db, archive)
    assert tuple(db.db.execute("SELECT id, season, class, status, home_score, detail FROM games").fetchone()) == (
        "ccmhat:500", "2026-27", "tournament", "final", 1, "official")
    assert tuple(db.db.execute("SELECT id, clock_s, elapsed_s, strength FROM events").fetchone()) == (
        "ccmhat:500:goal:7", 185, None, "PP")
    assert [tuple(r) for r in db.db.execute("SELECT role, name FROM shown_event_people ORDER BY role")] == [
        ("scorer", "Player One")]
    assert db.one("SELECT pts FROM standings") == 2
    assert db.one("SELECT game FROM game_refs WHERE source = 'ccmhat' AND external_id = '500'") == "ccmhat:500"


def test_a_file_without_games_saves_nothing(tmp_path):
    (tmp_path / "bluenose-state-a.json").write_text(json.dumps(state()))
    (tmp_path / "bluenose-state-b.json").write_text('{"name": "Player One"}')
    archive = Archive(tmp_path / "sources")
    with pytest.raises(ValueError) as error:
        bluenose.collect(archive, SimpleNamespace(bluenose=tmp_path))
    assert "Player" not in str(error.value)
    assert archive.files("bluenose/*") == []


def named(last):
    return {"first": "Player", "last": last}


def people(tmp_path, scorer, assists, ids, **game):
    value = state()
    value["goals"]["500"][0].update(scorer=scorer, assists=assists, player_ids=ids)
    value["games"][0].update(game)
    archive = Archive(tmp_path / "sources")
    archive.put_json("bluenose/bluenose-state-a.json", value)
    db = Db(tmp_path / "x.sqlite")
    bluenose.load(db, archive)
    return db, [tuple(r) for r in db.db.execute("SELECT role, name FROM shown_event_people ORDER BY role")]


@pytest.mark.parametrize("scorer, assists, ids, expected", [
    (None, [named("Two")], [11], []),      # the id can be the unnamed scorer's
    (None, [], [10], []),
    (named("One"), [named("Three")], [10, 11, 12],
     [("assist1", "#11"), ("assist2", "#12"), ("scorer", "#10")]),
    (None, [named("Three")], [10, 11, 12], [("assist1", "#11"), ("assist2", "#12"), ("scorer", "#10")]),
    (named("One"), [named("Two")], [11], []),
])
def test_names_are_never_guessed_when_the_lists_do_not_line_up(tmp_path, scorer, assists, ids, expected):
    assert people(tmp_path, scorer, assists, ids)[1] == expected


def test_a_team_against_itself_is_skipped(tmp_path):
    assert people(tmp_path, None, [], [], away_id=1)[0].one("SELECT COUNT(*) FROM games") == 0

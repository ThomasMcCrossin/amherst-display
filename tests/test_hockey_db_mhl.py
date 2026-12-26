import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from hockey_db.archive import Archive
from hockey_db.sources import mhl
from hockey_db.store import Db


def row(ref, final="1", **more):
    return {"game_id": ref, "GameDateISO8601": "2026-10-02T19:00:00-03:00", "home_team": "1",
            "home_team_name": "Alpha", "visiting_team": "2", "visiting_team_name": "Beta", "final": final,
            "home_goal_count": "2", "visiting_goal_count": "1", "overtime": "1", "shootout": "0",
            "venue_name": "Rink", "attendance": "0", **more}


def schedule(*rows):
    return {"meta": {"fetched_at": 1790000000.5}, "payload": {"SiteKit": {"Schedule": list(rows)}}}


def summary(status="Final SO", final="1"):
    who = {"id": 11, "firstName": "Player", "lastName": "One", "jerseyNumber": "9", "position": "C"}
    alpha, beta = {"id": 1, "name": "Alpha"}, {"id": 2, "name": "Beta"}
    goal = {"game_goal_id": "70", "team": alpha, "time": "4:10", "scoredBy": who, "assists": [],
            "properties": {"isEmptyNet": "0", "isPowerPlay": "0", "isShortHanded": "1"}}
    period = {"stats": {"homeGoals": "1", "visitingGoals": "0", "homeShots": "8", "visitingShots": "3"},
              "goals": [goal], "penalties": []}
    skater = {"info": who, "stats": {"goals": 1, "assists": 0, "penaltyMinutes": 0}}
    return {"meta": {}, "payload": {
        "details": {"id": 100, "status": status, "final": final, "attendance": "321"},
        "homeTeam": {"info": alpha, "stats": {"goals": 2}, "skaters": [skater], "goalies": []},
        "visitingTeam": {"info": beta, "stats": {"goals": 1}, "skaters": [], "goalies": []},
        "periods": [period]}}


BOX = {"game_info": {"date": "2026-03-20", "home_team": "Alpha", "away_team": "Beta"},
       "box_score": {"SiteKit": {"Gamesummary": {"goals": [{"team": "Alpha", "period": 1, "time": "2:00"}]}},
                     "_amherst_display": {"game_id": 90, "player_stats": {"mhl-11": {"position": "C", "goals": 1}}}}}


def write(folder, name, value):
    folder.mkdir(parents=True, exist_ok=True)
    (folder / name).write_text(json.dumps(value))


def test_collect_keeps_the_fuller_copy_and_load_reads_it(tmp_path):
    cache, rams = tmp_path / "cache", tmp_path / "rams"
    write(cache, "schedule-mhl-46-aa.json", schedule(row("100", "0")))
    write(cache, "game-summary-mhl-100-bb.json", summary())
    write(rams / "games-2025-26-rerun/Games/g/data", "game_metadata.json", BOX)
    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(mhl_cache=cache, rams_archive=rams)
    assert mhl.collect(archive, origins) == {"saved": 2, "unchanged": 0, "kept": 0, "skipped": 0, "box": 1}

    write(cache, "schedule-mhl-46-aa.json", schedule())
    write(cache, "game-summary-mhl-100-bb.json", summary("In Progress", "0"))
    origins.rams_archive = tmp_path / "gone"
    assert mhl.collect(archive, origins) == {"saved": 0, "unchanged": 1, "kept": 1, "skipped": 0, "box": 0,
                                            "rams_archive": "not mounted"}

    db = Db(tmp_path / "x.sqlite")
    mhl.load(db, archive)
    games = db.db.execute("SELECT id, season, class, status, home_score, away_score, decision, attendance, ot_s"
                          " FROM games ORDER BY id")
    assert [tuple(r) for r in games] == [
        ("mhl:100", "2026-27", "regular", "final", 2, 1, "SO", 321, None),
        ("mhl:90", "2025-26", "playoff", "final", 1, 0, None, None, None)]
    events = db.db.execute("SELECT id, elapsed_s, strength FROM events ORDER BY id")
    assert [tuple(r) for r in events] == [("mhl:100:goal:70", 250, "SH"), ("mhl:90:goal:1", 120, None)]
    played = db.db.execute("SELECT game, team, name FROM shown_appearances ORDER BY game")
    assert [tuple(r) for r in played] == [("mhl:100", "mhl-2026-27-1", "Player One"), ("mhl:90", None, None)]
    assert db.one("SELECT captured_at FROM source_files WHERE kind = 'schedule'") == 1790000000


def test_a_stale_listing_does_not_undo_a_final_and_notes_mark_playoffs(tmp_path):
    archive = Archive(tmp_path / "sources")
    archive.put_json("mhl/schedule-mhl-46-aa.json", schedule(row("100", schedule_notes="Best of 7")))
    archive.put_json("mhl/schedule-mhl-46-bb.json", schedule(row("100", "0"), row("101", "0", home_team="0")))
    db = Db(tmp_path / "x.sqlite")
    mhl.load(db, archive)
    assert [tuple(r) for r in db.db.execute("SELECT id, class, status, home_score, decision FROM games")] == [
        ("mhl:100", "playoff", "final", 2, "OT")]


def listing(ref, status="4", long="Final", home="3", away="1", start="2026-10-02T19:00:00-03:00"):
    return {"ID": ref, "GameDateISO8601": start, "HomeID": "1", "HomeLongName": "Alpha", "VisitorID": "2",
            "VisitorLongName": "Beta", "GameStatus": status, "GameStatusStringLong": long, "HomeGoals": home,
            "VisitorGoals": away}


def scorebar(at, *rows):
    return {"meta": {"fetched_at": at}, "payload": {"SiteKit": {"Scorebar": list(rows)}}}


def games(tmp_path, archive, columns):
    db = Db(tmp_path / "x.sqlite")
    mhl.load(db, archive)
    return [tuple(r) for r in db.db.execute(f"SELECT {columns} FROM games ORDER BY id")]


def test_games_stay_when_the_scorebar_moves_on(tmp_path):
    cache = tmp_path / "cache"
    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(mhl_cache=cache, rams_archive=tmp_path / "gone")
    write(cache, "scorebar-mhl-aa.json", scorebar(1790000000, listing("100"), listing("101")))
    mhl.collect(archive, origins)
    write(cache, "scorebar-mhl-aa.json", scorebar(1790600000, listing("102")))
    assert mhl.collect(archive, origins)["saved"] == 1
    assert mhl.collect(archive, origins)["unchanged"] == 1
    assert games(tmp_path, archive, "id, status") == [("mhl:100", "final"), ("mhl:101", "final"),
                                                     ("mhl:102", "final")]
    saved = archive.read_json("mhl/scorebar-mhl-aa.json")["payload"]["SiteKit"]["Scorebar"]
    assert [(r["ID"], r["_fetched_at"]) for r in saved] == [
        ("102", 1790600000), ("100", 1790000000), ("101", 1790000000)]


def test_the_newest_listing_wins_whatever_file_it_is_in(tmp_path):
    archive = Archive(tmp_path / "sources")
    old = scorebar(1790000000, listing("100", "1", "7:00 pm", "0", "0", "2026-10-02T19:00:00-03:00"))
    new = schedule(row("100", "0", GameDateISO8601="2026-10-09T19:00:00-03:00"))
    new["meta"]["fetched_at"] = 1790600000
    archive.put_json("mhl/scorebar-mhl-aa.json", old)
    archive.put_json("mhl/schedule-mhl-46-aa.json", new)
    assert games(tmp_path, archive, "starts_at") == [(1791583200,)]


def test_a_scorebar_final_says_how_it_was_decided(tmp_path):
    archive = Archive(tmp_path / "sources")
    archive.put_json("mhl/scorebar-mhl-aa.json", scorebar(
        1790000000, listing("100", long="Final 1st OT"), listing("101", long="Final SO"), listing("102"),
        listing("103", long="Unofficial Final")))
    assert games(tmp_path, archive, "decision") == [("OT",), ("SO",), ("REG",), (None,)]


def test_an_unplayed_game_that_leaves_the_schedule_is_cancelled(tmp_path):
    cache = tmp_path / "cache"
    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(mhl_cache=cache, rams_archive=tmp_path / "gone")
    write(cache, "schedule-mhl-46-aa.json", schedule(row("100"), row("101", "0"), row("102", "0")))
    mhl.collect(archive, origins)
    write(cache, "schedule-mhl-46-aa.json", schedule(row("102", "0")))
    mhl.collect(archive, origins)
    assert mhl.collect(archive, origins)["unchanged"] == 1
    assert games(tmp_path, archive, "id, status") == [("mhl:100", "final"), ("mhl:101", "cancelled"),
                                                     ("mhl:102", "scheduled")]


def ago(hours):
    return (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat(timespec="seconds").replace("+00:00", "Z")


def board(hours=1, edit=None):
    """A Game TV board file: two divisions of six made-up teams."""
    def team(n):
        return {"rank": (n - 1) % 6 + 1, "team": f"Team {n}", "team_id": n, "gp": 30, "w": 12, "l": 15, "otl": 2,
                "sol": 1, "pts": 27, "gf": 100 + n, "ga": 90}

    divisions = [{"name": name, "rows": [team(n) for n in numbers]}
                 for name, numbers in (("South", range(1, 7)), ("North", range(7, 13)))]
    value = {"generated_at": ago(0), "season": "2026-27", "source_fetched_at": {"teams_overall": ago(hours)},
             "standings": {"divisions": divisions}}
    if edit:
        edit(value)
    return value


def collect(tmp_path, value):
    path = tmp_path / "board.json"
    path.write_text(json.dumps(value))
    origins = SimpleNamespace(mhl_cache=tmp_path / "cache", rams_archive=tmp_path / "gone", mhl_standings=path)
    archive = Archive(tmp_path / "sources")
    return archive, mhl.collect(archive, origins)["standings"]


def table(tmp_path, archive):
    path = tmp_path / "x.sqlite"
    path.unlink(missing_ok=True)
    db = Db(path)
    mhl.load(db, archive)
    return [tuple(r) for r in db.db.execute(
        "SELECT team, gp, w, l, otl, pts, division, division_rank FROM standings ORDER BY gf")]


def test_the_board_table_loads_by_team_id_with_divisions(tmp_path):
    value = board()
    archive, got = collect(tmp_path, value)
    assert got == 1
    assert collect(tmp_path, value)[1] == 0
    rows = table(tmp_path, archive)
    assert len(rows) == 12
    assert rows[0] == ("mhl-2026-27-1", 30, 12, 15, 3, 27, "South", 1)
    assert rows[-1] == ("mhl-2026-27-12", 30, 12, 15, 3, 27, "North", 6)


def rows(value):
    return value["standings"]["divisions"][0]["rows"]


def fetched(at):
    return lambda value: value["source_fetched_at"].update(teams_overall=at)


BAD = {
    "a row that is text": lambda v: rows(v).__setitem__(0, "x"),
    "a null row": lambda v: rows(v).__setitem__(0, None),
    "a word for a time": fetched("yesterday"),
    "a number for a time": fetched(1790000000),
    "a time with no zone": fetched("2026-12-26T10:00:00"),
    "a dash for a count": lambda v: rows(v)[0].update(gp="-"),
    "a huge count": lambda v: rows(v)[0].update(gf=10**30),
    "one team": lambda v: v["standings"].update(divisions=[{"name": "South", "rows": rows(v)[:1]}]),
    "no wins or points": lambda v: [rows(v)[0].pop(k) for k in ("w", "pts")],
    "the same team twice": lambda v: rows(v)[1].update(team_id=1),
    "no time": lambda v: v["source_fetched_at"].clear(),
    "years that do not follow": lambda v: v.update(season="2098-13"),
}


@pytest.mark.parametrize("edit", BAD.values(), ids=BAD)
def test_a_bad_table_is_a_failed_feed_and_the_good_copy_stays(tmp_path, edit):
    archive, _ = collect(tmp_path, board(hours=2))
    good = table(tmp_path, archive)
    got = collect(tmp_path, board(edit=edit))[1]
    assert list(got) == ["failed"]
    assert table(tmp_path, archive) == good


@pytest.mark.parametrize("hours, reason", [(5, "older than the saved copy"), (40, "too old"), (-1, "too old")])
def test_a_table_from_the_wrong_time_is_not_saved(tmp_path, hours, reason):
    archive, _ = collect(tmp_path, board(hours=2))
    saved = archive.read_json("mhl/standings-mhl.json")
    assert reason in collect(tmp_path, board(hours=hours))[1]["failed"]
    assert archive.read_json("mhl/standings-mhl.json") == saved


def test_a_missing_or_unreadable_file_is_a_failed_feed(tmp_path):
    origins = SimpleNamespace(mhl_cache=tmp_path, rams_archive=tmp_path / "gone", mhl_standings=tmp_path / "none")
    assert "not there" in mhl.collect(Archive(tmp_path / "sources"), origins)["standings"]["failed"]
    assert list(collect(tmp_path, ["not", "a", "board"])[1]) == ["failed"]


@pytest.mark.parametrize("saved", [b"{", b"[1]", b'{"season": "2026-27", "rows": ["x"]}',
                                   b'{"schema": "hockey_mhl_standings/v1", "season": "2026-27", '
                                   b'"generated_at": "yesterday", "rows": []}'])
def test_a_bad_saved_copy_does_not_stop_a_rebuild_and_is_replaced(tmp_path, saved):
    Archive(tmp_path / "sources").put("mhl/standings-mhl.json", saved)
    assert table(tmp_path, Archive(tmp_path / "sources")) == []
    archive, got = collect(tmp_path, board())
    assert got == 1
    assert len(table(tmp_path, archive)) == 12


def test_a_saved_copy_dated_ahead_does_not_block_a_good_table(tmp_path):
    Archive(tmp_path / "sources").put_json("mhl/standings-mhl.json",
                                           mhl._from_board(board(edit=fetched("2099-01-01T00:00:00Z"))))
    assert collect(tmp_path, board())[1] == 1

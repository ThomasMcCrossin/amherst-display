import json
from types import SimpleNamespace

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
    assert mhl.collect(archive, origins) == {"saved": 0, "unchanged": 0, "kept": 2, "skipped": 0, "box": 0,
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

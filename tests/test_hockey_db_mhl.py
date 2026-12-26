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


def test_mhl_standings_snapshot_loads_and_matches_existing_teams(tmp_path):
    cache = tmp_path / "cache"
    standings_file = tmp_path / "standings_mhl.json"
    write(cache, "schedule-mhl-46-aa.json", schedule(row("100", "0", GameDateISO8601="2026-12-31T19:00:00-04:00")))
    standings_file.write_text(json.dumps({
        "generated_at": "2026-12-26T13:37:35.000Z",
        "season": "2026-27",
        "league": "MHL",
        "rows": [
            {"team": "Alpha", "slug": "alpha", "gp": 30, "w": 18, "l": 9, "otl": 2, "sol": 1, "pts": 39, "gf": 110, "ga": 88},
            {"team": "Beta", "slug": "beta", "gp": 31, "w": 20, "l": 8, "otl": 1, "sol": 2, "pts": 43, "gf": 125, "ga": 90},
            {"team": "Gamma", "slug": "gamma", "gp": 29, "w": 10, "l": 17, "otl": 2, "sol": 0, "pts": 22, "gf": 75, "ga": 105},
        ],
    }))
    archive = Archive(tmp_path / "sources")
    origins = SimpleNamespace(mhl_cache=cache, rams_archive=tmp_path / "gone", mhl_standings=standings_file)
    assert mhl.collect(archive, origins)["standings"] == 1
    assert mhl.collect(archive, origins)["standings"] == 0

    db = Db(tmp_path / "x.sqlite")
    mhl.load(db, archive)
    rows = db.db.execute(
        "SELECT team, gp, w, l, t, otl, pts, gf, ga FROM standings WHERE source = 'mhl' AND league = 'MHL' ORDER BY pts DESC"
    ).fetchall()
    assert [tuple(r) for r in rows] == [
        ("mhl-2026-27-2", 31, 20, 8, 0, 3, 43, 125, 90),
        ("mhl-2026-27-1", 30, 18, 9, 0, 3, 39, 110, 88),
        ("mhl-2026-27-gamma", 29, 10, 17, 0, 2, 22, 75, 105),
    ]

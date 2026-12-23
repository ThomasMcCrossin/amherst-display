"""The GrayJay league site into the hockey database. Every name here is invented."""

import argparse
import contextlib
import json
import sys
import types
from pathlib import Path

import pytest

from hockey_db.archive import Archive
from hockey_db.clocks import halifax
from hockey_db.config import Origins
from hockey_db.sources import grayjay
from hockey_db.store import Db

FIXTURES = Path(__file__).parent / "fixtures/hockey_db"
GAME = "ccmha:500"
NOV8 = 1794132000


def fixture(name):
    return json.loads((FIXTURES / name).read_text())


def results(at=NOV8, **changes):
    """The results file, captured at ``at``, with its one final's fields changed."""
    data = fixture("grayjay_results.json")
    data["captured_at_epoch"] = at
    data["finals"][0].update(changes)
    return data


def unread(at, read=(), **parts):
    """A results file where only ``parts`` were read."""
    nothing = dict.fromkeys(("goals", "penalties", "players", "goalies"))
    data = results(at, **{**nothing, **parts}, read=list(read))
    data["standings"] = data["rosters"] = []
    return data


def load(tmp_path, *files, name="x"):
    archive = Archive(tmp_path / f"{name}-sources")
    for data in files:
        at = data["captured_at_epoch"]
        folder = "schedule" if data["schema"] == "grayjay_snapshot/v1" else f"results/{at}/run"
        archive.put_json(f"grayjay/{folder}/{at}.json" if folder == "schedule" else f"grayjay/{folder}/results.json",
                         data)
    db = Db(tmp_path / f"{name}.sqlite")
    with db.db:
        grayjay.load(db, archive)
    return db


def rows(db, sql, *args):
    return [tuple(row) for row in db.db.execute(sql, args)]


def game(db, columns):
    return rows(db, f"SELECT {columns} FROM games WHERE id = ?", GAME)[0]


def goals(db):
    return rows(db, "SELECT e.period, e.clock_s, e.elapsed_s, e.strength, p.name FROM events e "
                    "JOIN shown_event_people p ON p.event = e.id AND p.role = 'scorer' "
                    "WHERE e.kind = 'goal' ORDER BY e.period, e.clock_s DESC")


def test_a_full_final(tmp_path):
    db = load(tmp_path, fixture("grayjay_snapshot.json"), results())
    assert game(db, "season, league, class, venue, status, home_score, away_score, decision, detail") == (
        "2026-27", "U11-C", "regular", "Test Arena", "final", 2, 1, "REG", "official")
    assert game(db, "starts_at, period_s, period_s_from") == (
        halifax("2026-11-07", "09:15:00"), 720, "goalie minutes / 3")
    assert rows(db, "SELECT period, home_goals, away_goals, home_shots FROM periods ORDER BY period") == [
        (1, 1, 0, None), (2, 0, 1, None), (3, 1, 0, None)]
    # Counting down from 12:00, and the disabled goal is not there.
    assert goals(db) == [(1, 600, 120, "EV", "Player One"), (2, 30, 690, "PP", "Player Four"),
                         (3, 300, 420, "EV", "Player Two")]
    assert rows(db, "SELECT role, name FROM shown_event_people WHERE event = ? ORDER BY role", f"{GAME}:goal:1") == [
        ("assist1", "Player Two"), ("goalie", "Player Five"), ("scorer", "Player One")]
    assert rows(db, "SELECT elapsed_s, minutes, infraction FROM events WHERE kind = 'penalty'") == [(530, 2, "Tripping")]
    assert rows(db, "SELECT name, number, goals, assists, pim, goals_against, saves, seconds FROM shown_appearances "
                    "WHERE name IN ('Player Four', 'Player Five') ORDER BY name") == [
        ("Player Five", 31, 0, 0, 0, 2, None, 2160), ("Player Four", 4, 1, 0, 2, None, None, None)]
    assert rows(db, "SELECT league, gp, w, l, t, otl, pts, as_of FROM standings") == [
        ("U11-C", 5, 3, 1, 0, 1, 7, NOV8)]
    assert rows(db, "SELECT number, position, as_of FROM rosters") == [(7, "Forward", NOV8)]


def test_without_a_period_length_elapsed_stays_empty(tmp_path):
    db = load(tmp_path, results(goalies=[], read=["goals", "penalties", "stats-20", "stats-10"]))
    assert game(db, "period_s, period_s_from") == (None, None)
    assert [(clock, elapsed) for _, clock, elapsed, _, _ in goals(db)] == [(600, None), (30, None), (300, None)]


def test_parts_arrive_over_three_files(tmp_path):
    full = fixture("grayjay_results.json")["finals"][0]
    db = load(tmp_path,
              unread(NOV8, ["goals"], goals=full["goals"]),
              unread(NOV8 + 1, ["penalties"], penalties=full["penalties"]),
              unread(NOV8 + 2, ["stats-20", "stats-10"], players=full["players"], goalies=full["goalies"]))
    assert rows(db, "SELECT kind, COUNT(*) FROM events GROUP BY kind ORDER BY kind") == [("goal", 3), ("penalty", 1)]
    assert rows(db, "SELECT COUNT(*) FROM appearances") == [(5,)]
    assert [g[2] for g in goals(db)] == [120, 690, 420]


def test_a_part_read_again_replaces_the_old_one(tmp_path):
    full = fixture("grayjay_results.json")["finals"][0]
    db = load(tmp_path, results(),
              unread(NOV8 + 1, ["goals", "stats-20"], goals=full["goals"][:1], players=full["players"][:1], goalies=[]))
    assert [g[4] for g in goals(db)] == ["Player One"]
    assert rows(db, "SELECT name FROM shown_appearances ORDER BY name") == [
        ("Player Five",), ("Player Four",), ("Player One",)]
    assert rows(db, "SELECT COUNT(*) FROM events WHERE kind = 'penalty'") == [(1,)]


def test_an_empty_part_means_grayjay_has_none(tmp_path):
    db = load(tmp_path, results(), unread(NOV8 + 1, ["goals", "penalties"], goals=[], penalties=[]))
    assert rows(db, "SELECT COUNT(*) FROM events") == [(0,)]
    assert game(db, "detail") == ("official",)


def test_a_changed_final(tmp_path):
    teams = results()["finals"][0]["teams"]
    teams[0].update(score=2, periods={"1": 0, "2": 1, "3": 0, "ot": 1, "so": 0})
    # The newest capture wins whatever order the files are saved in.
    db = load(tmp_path, unread(NOV8 + 1, teams=teams), results())
    assert game(db, "home_score, away_score, decision") == (2, 2, "OT")
    assert rows(db, "SELECT period, home_goals, away_goals FROM periods ORDER BY period")[-1] == (4, 0, 1)
    assert len(goals(db)) == 3


def test_a_shoot_out_goal_is_not_a_goal_of_play(tmp_path):
    data = results()
    final = data["finals"][0]
    final["teams"][1]["periods"]["so"] = 1
    final["goals"].append({**final["goals"][0], "game_goal_id": 8, "game_goal_period": 4, "game_goal_shoot_out": 1})
    db = load(tmp_path, data)
    assert game(db, "decision") == ("SO",)
    assert len(goals(db)) == 3
    assert rows(db, "SELECT MAX(period) FROM periods") == [(3,)]
    assert game(db, "period_s") == (None,)


def test_a_forfeit_with_no_score(tmp_path):
    data = unread(NOV8, forfeit=True)
    for team in data["finals"][0]["teams"]:
        team.update(score=None, periods={"1": 0, "2": 0, "3": 0, "ot": 0, "so": 0})
    db = load(tmp_path, data)
    assert game(db, "status, home_score, away_score, decision") == ("final", None, None, "FORFEIT")
    assert rows(db, "SELECT COUNT(*) FROM periods") == [(0,)]


def test_a_hidden_team_names_nobody(tmp_path):
    data = results()
    final = data["finals"][0]
    final["rows"][0]["team_sys_admin_hide_team"] = 1
    for row in final["players"] + final["goalies"]:
        if row["team_id"] == 10:
            row.update(player_id=None, player_first_name=None, player_last_name=None,
                       goal_player_first_name=None, goal_player_last_name=None)
    for row in final["goals"]:
        if row["game_goal_team_id"] == 20:
            row["game_goal_goalie_id"] = None
    final["goals"][1].update(game_goal_player_id=None, goal_player_first_name=None, goal_player_last_name=None)
    final["penalties"][0].update(game_penalty_player_id=None, goal_player_first_name=None, goal_player_last_name=None)
    later = unread(NOV8 + 1)   # says nothing about hiding: once hidden, always hidden
    db = load(tmp_path, data, later)
    assert rows(db, "SELECT name, hide_names FROM teams ORDER BY name") == [
        ("Cumberland U11C Ramblers", 0), ("Testville U11C Otters", 1)]
    assert rows(db, "SELECT name FROM people ORDER BY name") == [
        ("Player One",), ("Player Three",), ("Player Two",)]
    assert rows(db, "SELECT COUNT(*) FROM appearances") == [(3,)]
    assert rows(db, "SELECT COUNT(*) FROM events") == [(4,)]


def test_a_game_that_moves_day_keeps_its_id(tmp_path):
    moved = fixture("grayjay_snapshot.json")
    moved["captured_at_epoch"] += 60
    moved["games"][0].update(game_date="2026-11-14", game_start_time="17:00:00")
    db = load(tmp_path, fixture("grayjay_snapshot.json"), moved)
    assert rows(db, "SELECT id, starts_at, status FROM games") == [
        (GAME, halifax("2026-11-14", "17:00:00"), "scheduled")]


def test_a_later_schedule_does_not_undo_a_final(tmp_path):
    later = fixture("grayjay_snapshot.json")
    later["captured_at_epoch"] = NOV8 + 60
    db = load(tmp_path, results(), later)
    assert game(db, "status, home_score, away_score, decision, class") == ("final", 2, 1, "REG", "regular")


def test_a_listing_a_person_moved_is_skipped(tmp_path):
    archive = Archive(tmp_path / "sources")
    archive.put_json("grayjay/results/a/b/results.json", results())
    db = Db(tmp_path / "x.sqlite")
    with db.db:
        db.db.execute("PRAGMA defer_foreign_keys = ON")
        db.put("organizations", slug="o", name="O")
        db.put("teams", id="t1", season="2026-27", division="?", organization="o", name="A")
        db.put("teams", id="t2", season="2026-27", division="?", organization="o", name="B")
        db.put("games", id="kept", season="2026-27", league="L", home="t1", away="t2", status="scheduled",
               **{"class": "unknown"})
        db.ref("ccmha", 500, "kept")
        grayjay.load(db, archive)
    assert rows(db, "SELECT id FROM games") == [("kept",)]
    assert rows(db, "SELECT COUNT(*) FROM events") == [(0,)]


def origins(tmp_path):
    names = ("kb", "grayjay_schedule", "grayjay_snapshot", "grayjay_results", "bluenose", "mhl_cache", "readings",
             "rams_archive")
    return Origins(**{name: tmp_path / "origin" / name for name in names})


def test_collect_copies_once(tmp_path):
    where, archive = origins(tmp_path), Archive(tmp_path / "sources")
    nothing = {"schedules": 0, "results": 0, "raw": 0, "unreadable": 0}
    assert grayjay.collect(archive, where) == nothing
    snapshot = (FIXTURES / "grayjay_snapshot.json").read_bytes()
    for path, data in ((where.grayjay_schedule / "one/snapshot.json", snapshot),
                       (where.grayjay_snapshot, snapshot),
                       (where.grayjay_results / "2026-11-08/a/results.json",
                        (FIXTURES / "grayjay_results.json").read_bytes()),
                       (where.grayjay_results / "2026-11-08/a/raw/goals-500.json", b"{}"),
                       (where.grayjay_results / "2026-11-09/b/results.json", b"{half"),
                       (where.grayjay_results / "2026-11-09/c/results.json", b'{"schema": "other/v1"}')):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    failed = {"unreadable": 2, "failed": "some GrayJay files could not be read"}
    assert grayjay.collect(archive, where) == {"schedules": 1, "results": 1, "raw": 1, **failed}
    assert grayjay.collect(archive, where) == {**nothing, **failed}
    assert [archive.name(p) for p in archive.files("grayjay/**/*")] == [
        "grayjay/results/2026-11-08/a/raw/goals-500.json", "grayjay/results/2026-11-08/a/results.json",
        "grayjay/schedule/1793527200.json"]
    saved = archive.read_json("grayjay/schedule/1793527200.json")
    assert sorted(saved) == ["captured_at", "captured_at_epoch", "complete", "feeds", "games", "schema", "window_end",
                             "window_start"]


def test_loading_twice_gives_the_same_database(tmp_path):
    files = (fixture("grayjay_snapshot.json"), results(), unread(NOV8 + 1))
    first, second = (load(tmp_path, *files, name=name) for name in ("one", "two"))
    assert list(first.db.iterdump()) == list(second.db.iterdump())
    assert rows(first, "SELECT COUNT(*) FROM standings") == [(1,)]


def test_the_seed_from_a_browser_capture(tmp_path, monkeypatch, capsys):
    monkeypatch.setitem(sys.modules, "hockey_db.build",
                        types.SimpleNamespace(only_writer=lambda root: contextlib.nullcontext()))
    parser = argparse.ArgumentParser()
    grayjay.add_commands(parser.add_subparsers())
    args = parser.parse_args(["seed-har", str(FIXTURES / "grayjay_seed.har.json")])
    archive = Archive(tmp_path / "sources")
    assert args.run(args, tmp_path, archive) == {"status": "ok", "replies": 8}
    saved = archive.files("grayjay/seed/*.json")
    assert [archive.name(p) for p in saved] == ["grayjay/seed/1790856000.json"]
    assert "SECRET-COOKIE" not in saved[0].read_text()
    db = Db(tmp_path / "x.sqlite")
    with db.db:
        grayjay.load(db, archive)
    assert rows(db, "SELECT id, league, class, status, home_score, away_score, decision, period_s, detail "
                    "FROM games") == [(GAME, "U11-C", "regular", "final", 2, 1, "REG", 720, "official")]
    assert [g[2] for g in goals(db)] == [120, 690, 420]
    assert rows(db, "SELECT COUNT(*) FROM appearances") == [(5,)]
    assert rows(db, "SELECT league FROM standings") == [("U11-C",)]
    assert rows(db, "SELECT r.number, t.name, t.division FROM rosters r JOIN teams t ON t.id = r.team") == [
        (7, "Cumberland U11C Ramblers", "U11-C")]
    assert capsys.readouterr().out == ""


def test_a_final_still_waiting_to_be_read_has_its_score(tmp_path):
    data = results()
    waiting = {k: v for k, v in data["finals"][0].items() if k in ("game_id", "date", "start_time", "league", "forfeit",
                                                                   "teams", "rows")}
    data |= {"finals": [], "pending": {"finals": [waiting | {"missing": ["goals"]}]}}
    db = load(tmp_path, data)
    assert game(db, "status, home_score, away_score, decision, detail") == ("final", 2, 1, "REG", "none")
    assert rows(db, "SELECT COUNT(*) FROM events") == [(0,)]


def schedule(after=0, **changes):
    """The schedule file, captured ``after`` seconds later, with its one game's fields changed."""
    data = fixture("grayjay_snapshot.json")
    data["captured_at_epoch"] += after
    data["games"][0].update(changes)
    return data


@pytest.mark.parametrize("clock", ["8:00:00", "8:00", "08:00:00"])
def test_an_hour_without_a_leading_zero(tmp_path, clock):
    db = load(tmp_path, schedule(game_start_time=clock))
    assert game(db, "starts_at") == (halifax("2026-11-07", "08:00:00"),)


def test_a_team_cannot_play_itself(tmp_path):
    data = schedule()
    data["games"].append({**data["games"][0], "game_id": 501, "team_a_id": 20})
    db = load(tmp_path, data)
    assert rows(db, "SELECT id FROM games") == [(GAME,)]


def test_another_feeds_rows_are_not_league_games(tmp_path):
    other = schedule(60, feed="grayjay_ccmha_tournament_upcoming", league_name="Cup", game_date="2026-11-08")
    db = load(tmp_path, schedule(feed="grayjay_ccmha_main"), other)
    assert rows(db, "SELECT league, starts_at FROM games") == [("U11-C", halifax("2026-11-07", "09:15:00"))]


@pytest.mark.parametrize("tba", [1, "1", True])
def test_a_time_to_be_announced_is_left_empty(tmp_path, tba):
    later = schedule(60, game_date_tba=tba, game_start_time="00:00:00")
    db = load(tmp_path, schedule(), later)
    assert game(db, "starts_at, status") == (None, "scheduled")


@pytest.mark.parametrize("periods, decision", [(False, None), (True, "REG")])
def test_a_forfeit_later_corrected(tmp_path, periods, decision):
    teams = results()["finals"][0]["teams"]
    if not periods:
        for team in teams:
            team["periods"] = dict.fromkeys(("1", "2", "3", "ot", "so"), 0)
    db = load(tmp_path, unread(NOV8, forfeit=True), unread(NOV8 + 1, forfeit=False, teams=teams))
    assert game(db, "status, home_score, away_score, decision") == ("final", 2, 1, decision)


def whole(after, *refs, complete=True, end="2026-11-15"):
    """A schedule file listing games ``refs`` of 7 November."""
    data = schedule(after)
    data.update(complete={"grayjay_ccmha_main": complete}, window_end=end)
    data["games"] = [{**data["games"][0], "game_id": ref, "feed": "grayjay_ccmha_main"} for ref in refs]
    return data


def status(db):
    return dict(rows(db, "SELECT id, status FROM games"))


def test_a_game_dropped_from_the_schedule_is_cancelled(tmp_path):
    db = load(tmp_path, whole(0, 500, 501), whole(60, 501))
    assert status(db) == {GAME: "cancelled", "ccmha:501": "scheduled"}


@pytest.mark.parametrize("files", [
    (whole(0, 500), whole(60, complete=False)),            # a part read proves nothing
    (whole(0, 500), whole(60, end="2026-11-07")),          # the end day is not covered
    (whole(0, 500), {**whole(60), "window_start": "2026-11-07"}),   # on the day itself it may have begun
    (whole(0, 500), {**whole(60), "feeds": {"grayjay_ccmha_main": {"league_id": 5}}}),   # one league only
    (whole(0, 500), whole(60), whole(120, 500)),           # listed again
    (whole(0, 500), whole(60), whole(120, 500, complete=False)),
])
def test_a_game_not_known_to_be_gone_stays_scheduled(tmp_path, files):
    assert status(load(tmp_path, *files)) == {GAME: "scheduled"}


def test_a_listed_final_is_never_cancelled(tmp_path):
    teams = results()["finals"][0]["teams"]
    for team in teams:
        team.update(score=None)
    db = load(tmp_path, whole(0, 500), unread(NOV8, teams=teams), whole(NOV8, 501))
    assert status(db)[GAME] == "scheduled"


def test_a_cancelled_game_stays_cancelled_once_its_day_has_passed(tmp_path):
    later = {**whole(120, 501), "window_start": "2026-11-09"}
    assert status(load(tmp_path, whole(0, 500, 501), whole(60, 501), later))[GAME] == "cancelled"


def test_midnight_on_the_results_list_is_no_time_at_all(tmp_path):
    db = load(tmp_path, results(start_time="00:00:00"))
    assert game(db, "starts_at, status") == (None, "final")

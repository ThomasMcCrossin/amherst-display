import argparse
import json

import pytest

from hockey_db import mhl_board, queries
from hockey_db.store import Db

NOW = 1_798_500_000
DAY = 86400


@pytest.fixture
def store(tmp_path):
    b = Db(tmp_path / "hockey.sqlite")
    for tid, name in (
        ("mhl-2026-27-1", "Amherst Ramblers"),
        ("mhl-2026-27-2", "Valley Wildcats"),
        ("mhl-2026-27-3", "Truro Bearcats"),
    ):
        b.put("organizations", slug=tid, name=name)
        b.put("teams", id=tid, season="2026-27", division="Junior A", organization=tid, name=name)
    b.put("source_files", source="mhl", kind="schedule", path="mhl/s.json", sha256="0", captured_at=NOW - 60)
    return b


def add_game(b, gid, starts_at, home="mhl-2026-27-1", away="mhl-2026-27-2", score=None, decision=None,
             attendance=None, venue="Amherst Stadium", kind="regular"):
    b.put(
        "games", id=gid, season="2026-27", league="MHL", **{"class": kind},
        starts_at=starts_at, venue=venue, home=home, away=away,
        status="final" if score is not None else "scheduled",
        home_score=score[0] if score is not None else None,
        away_score=score[1] if score is not None else None,
        decision=decision, attendance=attendance, period_s=1200,
    )


def ask(b, tmp_path, **kwargs):
    b.db.commit()
    return queries._ask(tmp_path, lambda db: mhl_board.snapshot(db, NOW, **kwargs))


def test_empty_database_returns_clean_mhl_board_skeleton(tmp_path):
    b = Db(tmp_path / "hockey.sqlite")
    got = ask(b, tmp_path)
    assert got == {
        "schema": "hockey_mhl_board/v1",
        "as_of": None,
        "season": None,
        "team": None,
        "standings": [],
        "standings_status": {"state": "missing", "as_of": None, "age_s": None, "stale_after_s": 36 * 3600},
        "next_game": None,
        "upcoming": [],
        "recent": [],
        "team_leaders": {"skaters": [], "goalies": []},
    }


def test_standings_sorting_recent_periods_clips_and_leaders(store, tmp_path):
    # Standings: Valley 40 pts (19W, +20), Truro 40 pts (19W, +30) -> Truro ahead on diff; Ramblers 30 pts
    store.put("standings", source="mhl", league="MHL", team="mhl-2026-27-2", as_of=NOW - 120,
              gp=28, w=19, l=7, t=0, otl=2, pts=40, gf=110, ga=90)
    store.put("standings", source="mhl", league="MHL", team="mhl-2026-27-3", as_of=NOW - 120,
              gp=28, w=19, l=7, t=0, otl=2, pts=40, gf=120, ga=90)
    store.put("standings", source="mhl", league="MHL", team="mhl-2026-27-1", as_of=NOW - 120,
              gp=28, w=14, l=12, t=0, otl=2, pts=30, gf=95, ga=98)

    add_game(store, "mhl:5100", NOW - 3 * DAY, score=(4, 2), decision="REG", attendance=640)
    add_game(store, "mhl:5101", NOW - DAY, home="mhl-2026-27-3", away="mhl-2026-27-1", score=(3, 4),
             decision="OT", attendance=510, venue="RECC")
    add_game(store, "mhl:5200", NOW + DAY, home="mhl-2026-27-1", away="mhl-2026-27-2")
    add_game(store, "mhl:5201", NOW + 3 * DAY, home="mhl-2026-27-3", away="mhl-2026-27-1", venue="RECC")

    store.put("periods", game="mhl:5100", period=1, home_goals=2, away_goals=1, home_shots=12, away_shots=9)
    store.put("periods", game="mhl:5100", period=2, home_goals=1, away_goals=1, home_shots=10, away_shots=11)
    store.put("periods", game="mhl:5100", period=3, home_goals=1, away_goals=0, home_shots=9, away_shots=8)

    store.put("media", id="m1", origin="flo", path="/tmp/a.mp4", added_at=NOW - 200, state="kept")
    store.put("clips", id="c1", game="mhl:5100", period=1, elapsed_s=100, media="m1", state="ready",
              start_s=10.0, end_s=30.0, moment_s=20.0, path="/tmp/c1.mp4", sha256="abc")
    store.put("clips", id="c2", game="mhl:5100", period=2, elapsed_s=200, media="m1", state="located",
              start_s=40.0, end_s=60.0, moment_s=50.0)
    store.put("clips", id="c3", game="mhl:5100", period=3, elapsed_s=300, state="missing", reason="outage")

    p1 = store.person("mhl", "101", "Skater Alpha")
    p2 = store.person("mhl", "102", "Skater Beta")
    g1 = store.person("mhl", "201", "Goalie Gamma")
    store.put("appearances", game="mhl:5100", person=p1, team="mhl-2026-27-1", number=19, position="C",
              goals=2, assists=1, pim=0)
    store.put("appearances", game="mhl:5101", person=p1, team="mhl-2026-27-1", number=19, position="C",
              goals=1, assists=2, pim=2)
    store.put("appearances", game="mhl:5100", person=p2, team="mhl-2026-27-1", number=7, position="RW",
              goals=1, assists=0, pim=4)
    store.put("appearances", game="mhl:5100", person=g1, team="mhl-2026-27-1", number=30, position="G",
              goals=0, assists=0, pim=0, goals_against=2, saves=26, seconds=3600)

    got = ask(store, tmp_path)
    assert got["schema"] == "hockey_mhl_board/v1"
    assert got["season"] == "2026-27"
    assert [s["team"] for s in got["standings"]] == ["mhl-2026-27-3", "mhl-2026-27-2", "mhl-2026-27-1"]
    assert got["standings"][2]["is_focus"] is True
    assert got["team"]["record"]["from"] == "league table"
    assert got["team"]["record"]["pts"] == 30
    assert got["team"]["last_five"] == ["W", "W"]

    assert got["next_game"]["game"]["id"] == "mhl:5200"
    assert got["next_game"]["away"]["record"]["from"] == "league table"
    assert [u["id"] for u in got["upcoming"]] == ["mhl:5200", "mhl:5201"]
    assert got["upcoming"][0]["is_home"] is True
    assert got["upcoming"][1]["is_home"] is False

    assert [r["id"] for r in got["recent"]] == ["mhl:5101", "mhl:5100"]
    rec_5100 = got["recent"][1]
    assert len(rec_5100["periods"]) == 3
    assert rec_5100["clip_count"] == 2
    assert rec_5100["attendance"] == 640

    assert got["team_leaders"]["skaters"] == [
        {"name": "Skater Alpha", "number": 19, "position": "C", "gp": 2, "goals": 3, "assists": 3, "pts": 6, "pim": 2},
        {"name": "Skater Beta", "number": 7, "position": "RW", "gp": 1, "goals": 1, "assists": 0, "pts": 1, "pim": 4},
    ]
    assert got["team_leaders"]["goalies"] == [
        {"name": "Goalie Gamma", "number": 30, "gp": 1, "saves": 26, "goals_against": 2, "seconds": 3600,
         "sv_pct": 0.929, "gaa": 2.0},
    ]


def test_hidden_team_names_are_excluded_via_shown_appearances(store, tmp_path):
    store.db.execute("UPDATE teams SET hide_names = 1 WHERE id = 'mhl-2026-27-1'")
    add_game(store, "mhl:5100", NOW - DAY, score=(3, 1), decision="REG")
    p = store.person("mhl", "999", "HiddenSkaterSentinel")
    store.put("appearances", game="mhl:5100", person=p, team="mhl-2026-27-1", number=9, position="C",
              goals=3, assists=0, pim=0)
    got = ask(store, tmp_path)
    assert got["team_leaders"] == {"skaters": [], "goalies": []}
    assert "HiddenSkaterSentinel" not in json.dumps(got)


def test_cli_mhl_board_subcommand(store, tmp_path, monkeypatch):
    add_game(store, "mhl:5200", NOW + DAY)
    store.db.commit()
    monkeypatch.setattr(mhl_board.time, "time", lambda: NOW)
    parser = argparse.ArgumentParser()
    mhl_board.add_commands(parser.add_subparsers())
    args = parser.parse_args(["mhl-board", "--team", "Amherst Ramblers", "--recent", "4", "--upcoming", "4"])
    result = args.run(args, tmp_path, None)
    assert result["status"] == "ok"
    assert result["board"]["next_game"]["game"]["id"] == "mhl:5200"


def test_a_goalie_dressed_but_unused_has_not_played(store, tmp_path):
    for n in (1, 2):
        add_game(store, f"mhl:g{n}", NOW - n * DAY, score=(3, 1))
    starter = store.person("mhl", "1", "Starter Sample")
    backup = store.person("mhl", "2", "Backup Sample")
    for gid, person, seconds in (("mhl:g1", starter, 3600), ("mhl:g2", starter, 3600), ("mhl:g1", backup, 0),
                                 ("mhl:g2", backup, None)):
        store.put("appearances", game=gid, person=person, team="mhl-2026-27-1", position="G", goals=0, assists=0,
                  pim=0, saves=20 if seconds else 0, goals_against=1 if seconds else 0, seconds=seconds)
    assert [(g["name"], g["gp"]) for g in ask(store, tmp_path)["team_leaders"]["goalies"]] == [("Starter Sample", 2)]


@pytest.mark.parametrize("hours, state, listed", [(1, "current", 1), (37, "stale", 0), (-24, "stale", 0)])
def test_the_table_says_its_age_and_an_old_one_is_left_out(store, tmp_path, hours, state, listed):
    add_game(store, "mhl:up", NOW + DAY)
    store.put("standings", source="mhl", league="MHL", team="mhl-2026-27-1", as_of=NOW - hours * 3600, gp=30, w=18,
              l=9, t=0, otl=3, pts=39, gf=110, ga=88, division="South", division_rank=2)
    got = ask(store, tmp_path)
    assert got["standings_status"] == {"state": state, "as_of": NOW - hours * 3600, "age_s": max(hours, 0) * 3600,
                                       "stale_after_s": 36 * 3600}
    assert [(r["division"], r["division_rank"]) for r in got["standings"]] == [("South", 2)] * listed
    assert (got["next_game"]["home"]["record"] is None) == (state == "stale")


def test_standings_filter_to_mhl_source_only_and_sort_by_division_rank(store, tmp_path):
    # A non-mhl source row with a newer timestamp must be ignored completely.
    store.put("standings", source="other", league="MHL", team="mhl-2026-27-1", as_of=NOW - 30,
              gp=28, w=25, l=3, t=0, otl=0, pts=50, gf=150, ga=70, division="South", division_rank=1)
    store.put("standings", source="mhl", league="MHL", team="mhl-2026-27-2", as_of=NOW - 120,
              gp=28, w=19, l=7, t=0, otl=2, pts=40, gf=110, ga=90, division="North", division_rank=1)
    store.put("standings", source="mhl", league="MHL", team="mhl-2026-27-3", as_of=NOW - 120,
              gp=28, w=14, l=12, t=0, otl=2, pts=30, gf=95, ga=98, division="South", division_rank=2)
    store.put("standings", source="mhl", league="MHL", team="mhl-2026-27-1", as_of=NOW - 120,
              gp=28, w=15, l=11, t=0, otl=2, pts=32, gf=100, ga=95, division="South", division_rank=1)

    got = ask(store, tmp_path)
    assert [(r["team"], r["division"], r["division_rank"], r["rank"], r["pts"]) for r in got["standings"]] == [
        ("mhl-2026-27-2", "North", 1, 1, 40),
        ("mhl-2026-27-1", "South", 1, 1, 32),
        ("mhl-2026-27-3", "South", 2, 2, 30),
    ]
    assert got["standings_status"]["state"] == "current"
    assert got["standings_status"]["as_of"] == NOW - 120


def test_one_fresh_standings_row_does_not_mask_a_stale_row(store, tmp_path):
    store.put("standings", source="mhl", league="MHL", team="mhl-2026-27-1", as_of=NOW - 120,
              gp=28, w=18, l=8, t=0, otl=2, pts=38, gf=110, ga=88, division="South", division_rank=1)
    store.put("standings", source="mhl", league="MHL", team="mhl-2026-27-2", as_of=NOW - 40 * 3600,
              gp=28, w=16, l=10, t=0, otl=2, pts=34, gf=100, ga=95, division="South", division_rank=2)

    got = ask(store, tmp_path)
    assert got["standings_status"]["state"] == "stale"
    assert got["standings_status"]["as_of"] == NOW - 40 * 3600
    assert got["standings"] == []


def test_goalie_with_saves_and_no_seconds_is_kept_and_position_g_never_skater(store, tmp_path):
    add_game(store, "mhl:g1", NOW - DAY, score=(3, 1))
    g_no_sec = store.person("mhl", "10", "Goalie NoSeconds")
    g_ga_only = store.person("mhl", "11", "Goalie AllowedOnly")
    g_empty = store.person("mhl", "12", "Goalie DressedNull")
    skater = store.person("mhl", "13", "Skater Sample")
    store.put("appearances", game="mhl:g1", person=g_no_sec, team="mhl-2026-27-1", position="G",
              goals=0, assists=0, pim=0, saves=24, goals_against=1, seconds=None)
    store.put("appearances", game="mhl:g1", person=g_ga_only, team="mhl-2026-27-1", position=None,
              goals=0, assists=0, pim=0, saves=0, goals_against=2, seconds=0)
    store.put("appearances", game="mhl:g1", person=g_empty, team="mhl-2026-27-1", position="G",
              goals=0, assists=0, pim=0, saves=None, goals_against=None, seconds=0)
    store.put("appearances", game="mhl:g1", person=skater, team="mhl-2026-27-1", position="C",
              goals=1, assists=1, pim=0)

    leaders = ask(store, tmp_path)["team_leaders"]
    assert [s["name"] for s in leaders["skaters"]] == ["Skater Sample"]
    assert [(g["name"], g["gp"], g["saves"], g["goals_against"], g["gaa"]) for g in leaders["goalies"]] == [
        ("Goalie NoSeconds", 1, 24, 1, None),
        ("Goalie AllowedOnly", 1, 0, 2, None),
    ]

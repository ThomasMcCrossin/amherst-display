import argparse
import json
import stat

import pytest

from hockey_db import export, queries
from hockey_db.store import Db

NOW = 2_000_000
DAY = 86400


@pytest.fixture
def store(tmp_path):
    b = Db(tmp_path / "hockey.sqlite")
    for team in ("hawks", "owls"):
        b.put("organizations", slug=team, name=team.title())
        b.put("teams", id=team, season="2026-27", division="U11-C", organization=team, name=team.title())
    b.put("source_files", source="x", kind="x", path="a.json", sha256="0", captured_at=1_900_000)
    return b


def game(b, id, starts_at, home="hawks", away="owls", score=None, league="U11-C", venue="Amherst Stadium",
         status=None, kind="regular", decision=None):
    b.put("games", id=id, season="2026-27", league=league, **{"class": kind}, starts_at=starts_at, venue=venue,
          home=home, away=away, status=status or ("final" if score else "scheduled"),
          home_score=score[0] if score else None, away_score=score[1] if score else None, decision=decision,
          period_s=600)


def ask(b, tmp_path, question):
    b.db.commit()
    return queries._ask(tmp_path, lambda db: queries.matchup(db, question))


def test_league_table_record_is_preferred_and_later_tables_are_ignored(store, tmp_path):
    game(store, "old", 100_000, score=(9, 0))
    game(store, "ccmha:g", 500_000)
    for as_of, w in ((200_000, 3), (300_000, 4), (600_000, 9)):
        store.put("standings", source="ccmha", league="U11-C", team="hawks", as_of=as_of, gp=6, w=w, l=1, t=1, otl=0,
                  pts=9, gf=20, ga=10)
    got = ask(store, tmp_path, "ccmha:g")
    assert got["home"]["record"] == {"gp": 6, "w": 4, "l": 1, "t": 1, "otl": 0, "pts": 9, "gf": 20, "ga": 10,
                                     "from": "league table", "as_of": 300_000}
    assert got["away"]["record"] == {"gp": 1, "w": 0, "l": 1, "t": 0, "otl": 0, "pts": None, "gf": 0, "ga": 9,
                                     "from": "our games", "as_of": 100_000}
    assert got["as_of"] == 1_900_000
    assert got["schema"] == "hockey_matchup/v1"
    assert got["game"] == {"id": "ccmha:g", "league": "U11-C", "class": "regular", "stage": None, "starts_at": 500_000,
                           "venue": "Amherst Stadium", "status": "scheduled", "home_score": None, "away_score": None}


def test_a_table_from_the_other_site_or_older_than_our_games_is_not_used(store, tmp_path):
    for n in (1, 2):
        game(store, f"ccmha:{n}", n * 100_000, score=(0, 3))
    game(store, "ccmha:g", 500_000)
    row = dict(league="U11-C", team="hawks", w=0, l=0, t=0, otl=0, pts=0, gf=0, ga=0)
    store.put("standings", source="ccmhat", as_of=400_000, gp=0, **row)       # the tournament's empty table
    store.put("standings", source="ccmha", as_of=150_000, gp=1, **row | {"l": 1})   # before the second game
    record = ask(store, tmp_path, "ccmha:g")["home"]["record"]
    assert (record["gp"], record["l"], record["from"]) == (2, 2, "our games")


def test_counted_record_form_series_and_last_meeting_at_the_other_rink(store, tmp_path):
    game(store, "a", 100_000, score=(4, 4))
    game(store, "b", 200_000, score=(1, 3), decision="OT")
    game(store, "c", 250_000, home="owls", away="hawks", score=(2, 5), venue="Far Rink")
    game(store, "x", 260_000, score=(8, 0), kind="exhibition")
    game(store, "f", 270_000, status="final", decision="FORFEIT")
    game(store, "g", 500_000)
    game(store, "later", 600_000, score=(7, 0))
    got = ask(store, tmp_path, "g")
    assert got["home"]["record"] == {"gp": 3, "w": 1, "l": 1, "t": 1, "otl": 0, "pts": None, "gf": 10, "ga": 9,
                                     "from": "our games", "as_of": 250_000}
    assert got["home"]["last_five"] == ["W", "L", "T"]
    assert got["away"]["last_five"] == ["L", "W", "T"]
    assert got["season_series"] == {"games": 3, "home_wins": 1, "away_wins": 1, "ties": 1}
    assert got["last_meeting"] == {"game": "c", "starts_at": 250_000, "home_team": "owls", "away_team": "hawks",
                                   "home_score": 2, "away_score": 5}
    store.db.execute("DELETE FROM games WHERE id = 'x'")
    assert ask(store, tmp_path, "g")["last_meeting"] == {
        "game": "c", "starts_at": 250_000, "home_team": "owls", "away_team": "hawks", "home_score": 2, "away_score": 5}


def test_tournament_game_finds_the_table_saved_under_its_division(store, tmp_path):
    game(store, "ccmhat:g", 500_000, league="Bluenose U11 C")
    store.put("standings", source="ccmhat", league="U11 C", team="hawks", as_of=1, gp=1, w=1, l=0, t=0, otl=0, pts=2,
              gf=3, ga=1)
    record = ask(store, tmp_path, "ccmhat:g")["home"]["record"]
    assert (record["from"], record["pts"]) == ("league table", 2)


@pytest.mark.parametrize("league,l,otl", [("MHL", 0, 1), ("U11-C", 1, 0)])
def test_overtime_loss_is_its_own_column_only_in_the_mhl(store, tmp_path, league, l, otl):
    game(store, "a", 100_000, score=(2, 3), league=league, decision="SO")
    game(store, "g", 500_000, league=league)
    record = ask(store, tmp_path, "g")["home"]["record"]
    assert (record["l"], record["otl"]) == (l, otl)


def test_no_history_brand_fallback_and_no_such_game(store, tmp_path):
    store.put("teams", id="hawks2", season="2026-27", division="U13", organization="hawks", name="Hawks Two")
    store.put("brands", team="hawks2", short_name="HW2", primary="#111111", secondary="#222222", logo_path="h.png")
    store.put("brands", team="owls", short_name="OWL", primary="#333333")
    game(store, "g", 500_000)
    got = ask(store, tmp_path, "g")
    assert got["home"] == {"team": "hawks", "name": "Hawks", "short_name": None, "primary": "#111111",
                           "secondary": "#222222", "logo_path": "h.png", "brand_from": "hawks2", "record": None,
                           "last_five": [], "streak": {"wins": 0, "unbeaten": 0, "wins_in_unbeaten": 0}}
    assert got["away"] == {"team": "owls", "name": "Owls", "short_name": "OWL", "primary": "#333333",
                           "secondary": None, "logo_path": None, "brand_from": None, "record": None, "last_five": [],
                           "streak": {"wins": 0, "unbeaten": 0, "wins_in_unbeaten": 0}}
    assert got["last_meeting"] is None
    assert got["season_series"] == {"games": 0, "home_wins": 0, "away_wins": 0, "ties": 0}
    assert ask(store, tmp_path, "nope") is None


def test_no_person_is_named_in_the_card_or_the_export(store, tmp_path):
    store.db.execute("UPDATE teams SET hide_names = 1 WHERE id = 'hawks'")
    game(store, "a", 100_000, score=(1, 0))
    game(store, "g", 500_000)
    scorer = store.person("grayjay", 1, "Player One")
    goalie = store.person("grayjay", 2, "Player Two")
    store.put("events", id="a:goal:1", game="a", kind="goal", team="hawks", period=1, source="x")
    store.cast("a:goal:1", "scorer", scorer)
    store.cast("a:goal:1", "goalie", goalie, "owls")
    got = ask(store, tmp_path, "g")
    export.write(tmp_path / "hockey.sqlite", tmp_path / "out")
    assert "Player" not in json.dumps(got) + (tmp_path / "out/game-times.json").read_text()


def test_next_games_and_the_commands(store, tmp_path, monkeypatch):
    game(store, "gone", NOW - 4 * 3600)
    game(store, "on", NOW - 3600)
    game(store, "far", NOW + 100, venue="Far Rink")
    game(store, "next", NOW + DAY, venue="AMHERST STADIUM - Ice 1")
    game(store, "done", NOW + 50, score=(1, 0))
    store.db.commit()
    monkeypatch.setattr(queries.time, "time", lambda: NOW)
    parser = argparse.ArgumentParser()
    queries.add_commands(parser.add_subparsers())

    def run(*argv):
        args = parser.parse_args(argv)
        return args.run(args, tmp_path, None)

    row = {"league": "U11-C", "home": "Hawks", "away": "Owls"}
    assert run("next-games") == {"status": "ok", "games": [
        {"game": "on", "starts_at": NOW - 3600, **row}, {"game": "next", "starts_at": NOW + DAY, **row}]}
    assert [g["game"] for g in run("next-games", "--venue", "far", "--limit", "1")["games"]] == ["far"]
    assert run("matchup", "on")["matchup"]["game"]["id"] == "on"
    assert run("matchup", "nope") == {"status": "refused", "reason": "no such game"}


def board(b, id, start, periods=(1, 2, 3)):
    """Each period is 900 s of real time with 600 s breaks, after a warm-up clock that must not count."""
    runs = [(1, start - 600, start - 300, 300, 0)]
    runs += [(p, start + (p - 1) * 1500, start + (p - 1) * 1500 + 900, 600, 0) for p in periods]
    for seq, (period, at0, at1, c0, c1) in enumerate(runs):
        b.put("clock_runs", game=id, seq=seq, period=period, running=1, at_start=at0, at_end=at1, clock_start=c0,
              clock_end=c1)


def times(b, tmp_path):
    b.db.commit()
    result = export.write(tmp_path / "hockey.sqlite", tmp_path / "out")
    return result, json.loads((tmp_path / "out/game-times.json").read_text())


def window(start, end=None, pre=None, post=None):
    end = end or start + 3900
    return {"pre": pre or start - 2700, "p1": start, "int1": start + 900, "p2": start + 1500, "int2": start + 2400,
            "p3": start + 3000, "end": end, "post": post or end + 1800}


def test_export_file_and_one_board_window_with_overtime(store, tmp_path):
    game(store, "g", 100_000, score=(3, 2), venue="Far Rink")
    board(store, "g", 100_000)
    store.put("clock_runs", game="g", seq=9, period=4, running=1, at_start=104_000, at_end=104_200, clock_start=300,
              clock_end=100)
    result, got = times(store, tmp_path)
    assert result == {"games": 1, "with_board_times": 1}
    assert got == {"schema": "hockey_game_times/v1", "as_of": 1_900_000, "games": [{
        "game": "g", "league": "U11-C", "class": "regular", "home": "Hawks", "away": "Owls", "venue": "Far Rink",
        "starts_at": 100_000, "status": "final", "home_score": 3, "away_score": 2,
        "board": window(100_000, end=104_200)}]}
    assert stat.S_IMODE((tmp_path / "out/game-times.json").stat().st_mode) == 0o600


def test_export_write_feeds_writes_minor_facts_and_mhl_board_privately(store, tmp_path):
    store.db.execute("UPDATE teams SET hide_names = 1 WHERE id = 'hawks'")
    game(store, "ccmha:past", NOW - DAY, score=(5, 2))
    game(store, "ccmha:up", NOW + DAY)
    store.put("organizations", slug="mhl-1", name="Amherst Ramblers")
    store.put("organizations", slug="mhl-2", name="Truro Bearcats")
    store.put("teams", id="mhl-2026-27-1", season="2026-27", division="Junior A", organization="mhl-1",
              name="Amherst Ramblers")
    store.put("teams", id="mhl-2026-27-2", season="2026-27", division="Junior A", organization="mhl-2",
              name="Truro Bearcats")
    game(store, "mhl:5200", NOW + DAY, home="mhl-2026-27-1", away="mhl-2026-27-2", league="MHL")
    child = store.person("grayjay", "child-1", "ChildSentinelName")
    store.put("rosters", team="hawks", person=child, number=4, position="F", as_of=NOW - DAY)
    store.db.commit()

    counts = export.write_feeds(tmp_path / "hockey.sqlite", tmp_path / "out", now=NOW)
    assert counts["games"] == 3
    assert counts["minor_facts_games"] == 1
    minor_path = tmp_path / "out/minor-facts.json"
    mhl_path = tmp_path / "out/mhl-board.json"
    assert stat.S_IMODE(minor_path.stat().st_mode) == 0o600
    assert stat.S_IMODE(mhl_path.stat().st_mode) == 0o600
    minor_text = minor_path.read_text()
    assert "ChildSentinelName" not in minor_text
    assert json.loads(minor_text)["schema"] == "hockey_minor_facts_feed/v1"
    mhl_doc = json.loads(mhl_path.read_text())
    assert mhl_doc["schema"] == "hockey_mhl_board/v1"
    assert mhl_doc["next_game"]["game"]["id"] == "mhl:5200"


def test_back_to_back_windows_split_the_gaps(store, tmp_path):
    for n, start in enumerate((100_000, 105_000, 110_000)):
        game(store, f"g{n}", start)
        board(store, f"g{n}", start)
    _, got = times(store, tmp_path)
    first, second = (103_900 + 105_000) // 2, (108_900 + 110_000) // 2
    assert [g["board"] for g in got["games"]] == [
        window(100_000, post=first), window(105_000, pre=first, post=second), window(110_000, pre=second)]


def test_incomplete_short_format_and_clashing_boards_have_no_window(store, tmp_path):
    game(store, "half", 100_000)
    board(store, "half", 100_000, periods=(1, 2))
    game(store, "u9", 200_000, league="U9-B")
    board(store, "u9", 200_000)
    game(store, "u7", 250_000, league="Bluenose U7")
    board(store, "u7", 250_000)
    for id, start in (("same1", 300_000), ("same2", 300_000), ("fine", 304_000)):
        game(store, id, start)
        board(store, id, start)
    game(store, "none", 400_000)
    game(store, "elsewhere", 500_000, venue="Far Rink")
    result, got = times(store, tmp_path)
    assert result == {"games": 7, "with_board_times": 1}
    assert {g["game"]: g["board"] for g in got["games"]} == {
        "half": None, "u9": None, "u7": None, "same1": None, "same2": None, "none": None, "fine": window(304_000)}


def test_a_warm_up_or_break_clock_of_full_length_is_not_the_period(store, tmp_path):
    game(store, "g", 100_000, score=(1, 0))
    store.db.execute("UPDATE games SET period_s = 900")
    clocks = ((1, 100_000, 101_200, 900, 0),
              (2, 101_250, 101_850, 900, 300), (2, 102_000, 102_500, 900, 400), (2, 102_600, 103_300, 400, 0),
              (3, 104_000, 104_600, 900, 300), (3, 104_700, 105_200, 300, 0), (3, 105_300, 106_200, 900, 0))
    for seq, (period, at0, at1, c0, c1) in enumerate(clocks):
        store.put("clock_runs", game="g", seq=seq, period=period, running=1, at_start=at0, at_end=at1, clock_start=c0,
                  clock_end=c1)
    store.db.commit()
    export.write(tmp_path / "hockey.sqlite", tmp_path / "out")
    board = json.loads((tmp_path / "out/game-times.json").read_text())["games"][0]["board"]
    assert [board[k] for k in ("p1", "int1", "p2", "int2", "p3", "end")] == [
        100_000, 101_200, 102_000, 103_300, 104_000, 105_200]


@pytest.mark.parametrize("break_clock,play", [
    ((101_250, 101_400, 900, 750), (102_000, 103_300)),    # put back to full after only 2.5 minutes
    ((101_250, 102_155, 900, 0), (102_200, 103_100)),      # a period without stoppages takes no longer than a break
])
def test_the_period_is_found_after_a_short_or_an_equal_break_clock(store, tmp_path, break_clock, play):
    game(store, "g", 100_000, score=(1, 0))
    store.db.execute("UPDATE games SET period_s = 900")
    clocks = ((1, 100_000, 101_200, 900, 0), (2, *break_clock), (2, *play, 900, 0), (3, 104_000, 105_200, 900, 0))
    for seq, (period, at0, at1, c0, c1) in enumerate(clocks):
        store.put("clock_runs", game="g", seq=seq, period=period, running=1, at_start=at0, at_end=at1, clock_start=c0,
                  clock_end=c1)
    store.db.commit()
    export.write(tmp_path / "hockey.sqlite", tmp_path / "out")
    board = json.loads((tmp_path / "out/game-times.json").read_text())["games"][0]["board"]
    assert (board["p2"], board["int2"]) == play


def test_a_playoff_card_shows_the_season_record(store, tmp_path):
    game(store, "a", 100_000, score=(2, 1), league="MHL")
    game(store, "b", 200_000, score=(0, 1), league="MHL", kind="playoff")
    game(store, "g", 500_000, league="MHL", kind="playoff")
    home = ask(store, tmp_path, "g")["home"]
    assert (home["record"]["w"], home["record"]["l"], home["last_five"]) == (1, 0, ["L", "W"])


def test_one_failed_feed_does_not_hold_back_the_others(store, tmp_path, monkeypatch):
    def broken(db, at):
        raise ValueError("a name")

    monkeypatch.setattr(export.facts, "upcoming_facts", broken)
    game(store, "ccmha:up", NOW + DAY)
    store.db.commit()
    counts = export.write_feeds(tmp_path / "hockey.sqlite", tmp_path / "out", now=NOW)
    assert counts["minor_facts"] == {"failed": "ValueError"}
    assert (tmp_path / "out/game-times.json").exists()
    assert (tmp_path / "out/mhl-board.json").exists()


def _add_teams(store, *teams):
    for team in teams:
        store.put("organizations", slug=team, name=team.title())
        store.put("teams", id=team, season="2026-27", division="U11-C", organization=team, name=team.title())


def _ask_at(b, tmp_path, game_id, now=NOW):
    b.db.commit()
    return queries._ask(tmp_path, lambda db: queries.matchup(db, game_id, now=now))


def _table(store, team, gp, as_of=NOW - DAY, source="ccmha", league="U11-C"):
    store.put("standings", source=source, league=league, team=team, as_of=as_of,
              gp=gp, w=gp, l=0, t=0, otl=0, pts=gp * 2, gf=gp * 3, ga=gp)


@pytest.mark.parametrize("proving_side", ["home", "away"])
def test_first_meeting_proven_when_either_side_matches_table(store, tmp_path, proving_side):
    _add_teams(store, "bears", "foxes")
    proving_team = "hawks" if proving_side == "home" else "owls"
    for idx, opp in enumerate(("bears", "foxes"), start=1):
        game(store, f"ccmha:h{idx}", NOW - (4 - idx) * DAY, home=proving_team, away=opp, score=(3, 1))
    _table(store, proving_team, gp=2, as_of=NOW - DAY)
    game(store, "ccmha:g", NOW)
    got = _ask_at(store, tmp_path, "ccmha:g")
    assert got["schema"] == "hockey_matchup/v1"
    assert got["first_meeting"] is True
    assert got["last_meeting"] is None
    other_side = "away" if proving_side == "home" else "home"
    assert got[other_side]["record"] is None


def test_first_meeting_false_when_held_games_fewer_than_table_gp(store, tmp_path):
    _add_teams(store, "bears")
    game(store, "ccmha:h1", NOW - 2 * DAY, home="hawks", away="bears", score=(4, 1))
    _table(store, "hawks", gp=2, as_of=NOW - DAY)
    game(store, "ccmha:g", NOW)
    assert _ask_at(store, tmp_path, "ccmha:g")["first_meeting"] is False


@pytest.mark.parametrize("case", ["our_games", "no_record", "stale_table", "zero_gp"])
def test_first_meeting_false_without_current_nonzero_league_table(store, tmp_path, case):
    _add_teams(store, "bears")
    if case != "no_record" and case != "zero_gp":
        game(store, "ccmha:h1", NOW - 2 * DAY, home="hawks", away="bears", score=(3, 2))
    if case == "stale_table":
        _table(store, "hawks", gp=1, as_of=NOW - 8 * DAY)
    elif case == "zero_gp":
        _table(store, "hawks", gp=0, as_of=NOW - DAY)
    game(store, "ccmha:g", NOW)
    got = _ask_at(store, tmp_path, "ccmha:g")
    if case == "no_record":
        assert got["home"]["record"] is None
    elif case in ("our_games", "stale_table"):
        assert got["home"]["record"]["from"] == "our games"
    else:
        assert got["home"]["record"]["gp"] == 0
    assert got["first_meeting"] is False


def test_first_meeting_false_when_real_earlier_meeting_exists(store, tmp_path):
    _add_teams(store, "bears")
    game(store, "ccmha:h1", NOW - 3 * DAY, home="hawks", away="bears", score=(3, 1))
    game(store, "ccmha:m1", NOW - 2 * DAY, home="owls", away="hawks", score=(2, 5))
    _table(store, "hawks", gp=2, as_of=NOW - DAY)
    game(store, "ccmha:g", NOW)
    got = _ask_at(store, tmp_path, "ccmha:g")
    assert got["first_meeting"] is False
    assert got["last_meeting"] == {"game": "ccmha:m1", "starts_at": NOW - 2 * DAY,
                                   "home_team": "owls", "away_team": "hawks", "home_score": 2, "away_score": 5}


def test_first_meeting_false_when_post_table_or_in_progress_game_masks_missing_game(store, tmp_path):
    _add_teams(store, "bears", "foxes")
    game(store, "ccmha:pre", NOW - 3 * DAY, home="hawks", away="bears", score=(3, 1))
    _table(store, "hawks", gp=2, as_of=NOW - DAY)
    # Started after the table was saved: cannot be counted in table gp
    game(store, "ccmha:post", NOW - DAY + 100, home="hawks", away="foxes", score=(4, 2))
    game(store, "ccmha:g", NOW)
    got = _ask_at(store, tmp_path, "ccmha:g")
    assert got["home"]["record"]["from"] == "league table"
    assert got["home"]["record"]["gp"] == 2
    assert got["first_meeting"] is False

    # Started 1 hour before the table was saved (still in progress within STILL_ON_S)
    store.db.execute("UPDATE games SET starts_at = ? WHERE id = 'ccmha:post'", (NOW - DAY - 3600,))
    got2 = _ask_at(store, tmp_path, "ccmha:g")
    assert got2["first_meeting"] is False


def test_first_meeting_handles_earlier_scheduled_live_and_cancelled_meetings(store, tmp_path):
    _add_teams(store, "bears", "foxes")
    game(store, "ccmha:h1", NOW - 4 * DAY, home="hawks", away="bears", score=(3, 1))
    game(store, "ccmha:h2", NOW - 3 * DAY, home="hawks", away="foxes", score=(2, 0))
    _table(store, "hawks", gp=2, as_of=NOW - 2 * DAY)

    # Two upcoming meetings: first is True, second is False
    game(store, "ccmha:u1", NOW + 3 * DAY, home="hawks", away="owls", status="scheduled")
    game(store, "ccmha:u2", NOW + 5 * DAY, home="owls", away="hawks", status="scheduled")
    assert _ask_at(store, tmp_path, "ccmha:u1")["first_meeting"] is True
    assert _ask_at(store, tmp_path, "ccmha:u2")["first_meeting"] is False

    # Earlier unrecorded scheduled meeting (played after table was saved, still scheduled) -> False
    game(store, "ccmha:unloaded", NOW - DAY, home="hawks", away="owls", status="scheduled")
    assert _ask_at(store, tmp_path, "ccmha:u1")["first_meeting"] is False

    # Live earlier meeting -> False
    store.db.execute("UPDATE games SET status = 'live' WHERE id = 'ccmha:unloaded'")
    assert _ask_at(store, tmp_path, "ccmha:u1")["first_meeting"] is False

    # Postponed or cancelled earlier meeting does not block first_meeting
    for st in ("postponed", "cancelled"):
        store.db.execute("UPDATE games SET status = ? WHERE id = 'ccmha:unloaded'", (st,))
        assert _ask_at(store, tmp_path, "ccmha:u1")["first_meeting"] is True

    # Undated (TBA) scheduled meeting cannot be ordered -> False
    store.db.execute("UPDATE games SET status = 'scheduled', starts_at = NULL WHERE id = 'ccmha:unloaded'")
    assert _ask_at(store, tmp_path, "ccmha:u1")["first_meeting"] is False

    # Playoff game: regular-season table does not prove no earlier playoff meeting -> False
    store.db.execute("DELETE FROM games WHERE id = 'ccmha:unloaded'")
    game(store, "ccmha:po", NOW + 2 * DAY, home="hawks", away="owls", kind="playoff")
    assert _ask_at(store, tmp_path, "ccmha:po")["first_meeting"] is False


def test_first_meeting_false_for_tournament_game(store, tmp_path):
    _add_teams(store, "bears")
    game(store, "ccmhat:h1", NOW - 2 * DAY, home="hawks", away="bears", score=(3, 1),
         league="Bluenose U11 C", kind="tournament")
    _table(store, "hawks", gp=1, as_of=NOW - DAY, source="ccmhat", league="U11 C")
    game(store, "ccmhat:g", NOW, league="Bluenose U11 C", kind="tournament")
    assert _ask_at(store, tmp_path, "ccmhat:g")["first_meeting"] is False


@pytest.mark.parametrize("kind,decision", [("exhibition", None), ("regular", "FORFEIT")])
def test_first_meeting_false_for_prior_exhibition_or_unscored_forfeit_between_teams(store, tmp_path, kind, decision):
    _add_teams(store, "bears")
    game(store, "ccmha:h1", NOW - 3 * DAY, home="hawks", away="bears", score=(3, 1))
    game(store, "ccmha:prev", NOW - 2 * DAY, home="hawks", away="owls",
         status="final", kind=kind, decision=decision, score=(2, 1) if kind == "exhibition" else None)
    _table(store, "hawks", gp=1, as_of=NOW - DAY)
    game(store, "ccmha:g", NOW)
    got = _ask_at(store, tmp_path, "ccmha:g")
    assert got["last_meeting"] is None
    assert got["first_meeting"] is False


@pytest.mark.parametrize("proving_side", ["home", "away"])
@pytest.mark.parametrize("meeting_count", [1, 2])
@pytest.mark.parametrize("kind", ["regular", "unknown"])
def test_series_proven_true_with_earlier_scored_league_meetings(store, tmp_path, proving_side, meeting_count, kind):
    _add_teams(store, "bears")
    proving_team = "hawks" if proving_side == "home" else "owls"
    other_team = "owls" if proving_side == "home" else "hawks"
    game(store, "ccmha:h1", NOW - 5 * DAY, home=proving_team, away="bears", score=(3, 1), kind=kind)
    for idx in range(meeting_count):
        home, away = (proving_team, other_team) if idx % 2 == 0 else (other_team, proving_team)
        game(store, f"ccmha:m{idx + 1}", NOW - (4 - idx) * DAY, home=home, away=away, score=(2, 1), kind=kind)
    _table(store, proving_team, gp=1 + meeting_count, as_of=NOW - DAY)
    game(store, "ccmha:g", NOW)
    got = _ask_at(store, tmp_path, "ccmha:g")
    assert got["series_proven"] is True
    assert got["first_meeting"] is False
    assert got["season_series"]["games"] == meeting_count
    other_side = "away" if proving_side == "home" else "home"
    assert got[other_side]["record"]["from"] == "our games"


def test_series_proven_false_when_earlier_meeting_exists_and_held_less_than_gp(store, tmp_path):
    game(store, "ccmha:m1", NOW - 2 * DAY, home="hawks", away="owls", score=(4, 1))
    _table(store, "hawks", gp=2, as_of=NOW - DAY)
    game(store, "ccmha:g", NOW)
    got = _ask_at(store, tmp_path, "ccmha:g")
    assert got["series_proven"] is False
    assert got["first_meeting"] is False


@pytest.mark.parametrize("case", ["our_games", "stale_table", "zero_gp"])
def test_series_proven_false_with_earlier_meeting_and_unproven_table(store, tmp_path, case):
    # Use class="unknown" for zero_gp so _record() returns the gp=0 league table instead of falling back as behind
    game(store, "ccmha:m1", NOW - 2 * DAY, home="hawks", away="owls", score=(3, 2),
         kind="unknown" if case == "zero_gp" else "regular")
    if case == "stale_table":
        _table(store, "hawks", gp=1, as_of=NOW - 8 * DAY)
    elif case == "zero_gp":
        _table(store, "hawks", gp=0, as_of=NOW - DAY)
    game(store, "ccmha:g", NOW)
    got = _ask_at(store, tmp_path, "ccmha:g")
    assert got["series_proven"] is False
    assert got["first_meeting"] is False
    if case in ("our_games", "stale_table"):
        assert got["home"]["record"]["from"] == "our games"
    else:
        assert got["home"]["record"]["from"] == "league table"
        assert got["home"]["record"]["gp"] == 0


def test_series_proven_false_when_post_table_or_in_progress_game_masks_missing_game(store, tmp_path):
    _add_teams(store, "bears")
    game(store, "ccmha:m1", NOW - 3 * DAY, home="hawks", away="owls", score=(3, 1))
    _table(store, "hawks", gp=2, as_of=NOW - DAY)
    game(store, "ccmha:post", NOW - DAY + 100, home="hawks", away="bears", score=(4, 2))
    game(store, "ccmha:g", NOW)
    got = _ask_at(store, tmp_path, "ccmha:g")
    assert got["home"]["record"]["from"] == "league table"
    assert got["home"]["record"]["gp"] == 2
    assert got["series_proven"] is False
    assert got["first_meeting"] is False

    # Started 1 hour before table was saved (within STILL_ON_S)
    store.db.execute("UPDATE games SET starts_at = ? WHERE id = 'ccmha:post'", (NOW - DAY - 3600,))
    got2 = _ask_at(store, tmp_path, "ccmha:g")
    assert got2["series_proven"] is False
    assert got2["first_meeting"] is False


@pytest.mark.parametrize("status,starts_at,expected", [
    ("scheduled", NOW - DAY, False),
    ("live", NOW - DAY, False),
    ("scheduled", None, False),
    ("postponed", NOW - DAY, True),
    ("cancelled", NOW - DAY, True),
])
def test_series_proven_with_earlier_non_final_meeting_statuses(store, tmp_path, status, starts_at, expected):
    _add_teams(store, "bears")
    game(store, "ccmha:h1", NOW - 4 * DAY, home="hawks", away="bears", score=(3, 1))
    game(store, "ccmha:m1", NOW - 3 * DAY, home="hawks", away="owls", score=(2, 0))
    game(store, "ccmha:other", starts_at, home="hawks", away="owls", status=status)
    _table(store, "hawks", gp=2, as_of=NOW - 2 * DAY)
    game(store, "ccmha:u1", NOW + 3 * DAY, home="hawks", away="owls", status="scheduled")
    got = _ask_at(store, tmp_path, "ccmha:u1")
    assert got["series_proven"] is expected
    assert got["first_meeting"] is False


@pytest.mark.parametrize("kind,decision,league,score", [
    ("exhibition", None, "U11-C", (2, 1)),
    ("regular", "FORFEIT", "U11-C", None),
    ("playoff", None, "U11-C", (2, 1)),
    ("tournament", None, "U11-C", (2, 1)),
    ("regular", None, "OtherDiv", (2, 1)),
])
def test_series_proven_false_with_unaccounted_prior_meeting_between_teams(
    store, tmp_path, kind, decision, league, score
):
    game(store, "ccmha:m1", NOW - 3 * DAY, home="hawks", away="owls", score=(3, 1))
    game(store, "ccmha:prev", NOW - 2 * DAY, home="hawks", away="owls",
         status="final", kind=kind, decision=decision, league=league, score=score)
    _table(store, "hawks", gp=1, as_of=NOW - DAY)
    game(store, "ccmha:g", NOW)
    got = _ask_at(store, tmp_path, "ccmha:g")
    assert got["series_proven"] is False
    assert got["first_meeting"] is False


@pytest.mark.parametrize("kind,source,league,table_league", [
    ("playoff", "ccmha", "U11-C", "U11-C"),
    ("tournament", "ccmhat", "Bluenose U11 C", "U11 C"),
])
def test_series_proven_false_for_playoff_or_tournament_game(store, tmp_path, kind, source, league, table_league):
    game(store, f"{source}:m1", NOW - 2 * DAY, home="hawks", away="owls", score=(3, 1), league=league, kind=kind)
    _table(store, "hawks", gp=1, as_of=NOW - DAY, source=source, league=table_league)
    game(store, f"{source}:g", NOW, league=league, kind=kind)
    got = _ask_at(store, tmp_path, f"{source}:g")
    assert got["series_proven"] is False
    assert got["first_meeting"] is False


def test_brand_borrows_missing_logo_from_peer_while_keeping_own_primary(store, tmp_path):
    store.put("teams", id="hawks2", season="2026-27", division="U13", organization="hawks", name="Hawks Two")
    store.put("brands", team="hawks", short_name="HW", primary="#AA0000")
    store.put("brands", team="hawks2", short_name="HW2", primary="#111111", secondary="#222222", logo_path="logos/h.png")
    store.put("brands", team="owls", short_name="OWL", primary="#333333")
    game(store, "g", 500_000)
    got = ask(store, tmp_path, "g")
    assert got["home"]["short_name"] == "HW"
    assert got["home"]["primary"] == "#AA0000"
    assert got["home"]["secondary"] == "#222222"
    assert got["home"]["logo_path"] == "logos/h.png"
    assert got["home"]["brand_from"] == "hawks2"
    assert got["away"]["primary"] == "#333333"
    assert got["away"]["logo_path"] is None
    assert got["away"]["brand_from"] is None


def test_missing_logos_filters_groups_checks_files_and_guards_traversal(store, tmp_path):
    assets = tmp_path / "assets"
    (assets / "logos").mkdir(parents=True)
    (assets / "logos/ok.png").write_bytes(b"png")
    outside = tmp_path / "outside.png"
    outside.write_bytes(b"png")

    # Club with valid logo via same-club peer -> excluded
    store.put("organizations", slug="peers", name="Peers Club")
    store.put("teams", id="peers-1", season="2026-27", division="U11-C", organization="peers", name="Peers Alpha")
    store.put("teams", id="peers-2", season="2026-27", division="U13-AA", organization="peers", name="Peers Beta")
    store.put("brands", team="peers-1", primary="#111111")
    store.put("brands", team="peers-2", primary="#222222", logo_path="logos/ok.png")

    # Club with missing file -> file_missing
    store.put("organizations", slug="ghost", name="Ghost Club")
    store.put("teams", id="ghost-1", season="2026-27", division="U11-C", organization="ghost", name="Ghost Team One")
    store.put("brands", team="ghost-1", primary="#444444", logo_path="logos/absent.png")

    # Club with path traversal -> file_missing
    store.put("organizations", slug="escape", name="Escape Club")
    store.put("teams", id="escape-1", season="2026-27", division="U11-C", organization="escape", name="Escape Team One")
    store.put("brands", team="escape-1", logo_path="../outside.png")

    # Club with no logo_path at all -> no_logo_path (hawks has none, owls has none)
    # Club playing only beyond 14 days, MHL, or other venue -> excluded
    store.put("organizations", slug="later", name="Later Club")
    store.put("teams", id="later-1", season="2026-27", division="U11-C", organization="later", name="Later Team")
    store.put("organizations", slug="junior", name="Junior Club")
    store.put("teams", id="junior-1", season="2026-27", division="Junior A", organization="junior", name="Junior Team")
    store.put("organizations", slug="awayrink", name="Awayrink Club")
    store.put("teams", id="awayrink-1", season="2026-27", division="U11-C", organization="awayrink", name="Awayrink Team")

    game(store, "g1", NOW + 2 * DAY, home="hawks", away="peers-1")
    game(store, "g2", NOW + 3 * DAY, home="ghost-1", away="hawks")
    game(store, "g3", NOW + 4 * DAY, home="escape-1", away="peers-1")
    game(store, "g_far", NOW + 15 * DAY, home="later-1", away="peers-1")
    game(store, "g_mhl", NOW + DAY, home="junior-1", away="peers-1", league="MHL")
    game(store, "g_other", NOW + DAY, home="awayrink-1", away="peers-1", venue="Other Rink")
    store.db.commit()

    got = queries._ask(tmp_path, lambda db: queries.missing_logos(db, NOW, assets_root=assets))
    assert got == [
        {"organization": "hawks", "name": None, "games": 2, "next_starts_at": NOW + 2 * DAY,
         "logo_path": None, "reason": "no_logo_path"},
        {"organization": "ghost", "name": "Ghost Club", "games": 1, "next_starts_at": NOW + 3 * DAY,
         "logo_path": "logos/absent.png", "reason": "file_missing"},
        {"organization": "escape", "name": "Escape Club", "games": 1, "next_starts_at": NOW + 4 * DAY,
         "logo_path": "../outside.png", "reason": "file_missing"},
    ]
    dumped = json.dumps(got)
    assert "Ghost Team One" not in dumped
    assert "Escape Team One" not in dumped
    assert "Peers Alpha" not in dumped


def test_missing_logos_hides_unmatched_club_or_own_team_name(store, tmp_path):
    assets = tmp_path / "assets"
    assets.mkdir()
    unmatched = store.team("ccmha", "2026-27", 999, "Unmatched Club U11C RawLabel", "U11-C")
    game(store, "g_unmatched", NOW + DAY, home=unmatched, away="owls")
    store.db.commit()

    got = queries._ask(tmp_path, lambda db: queries.missing_logos(db, NOW, assets_root=assets))
    by_org = {row["organization"]: row for row in got}
    assert by_org[unmatched]["name"] is None
    assert "RawLabel" not in json.dumps(got)


def test_brand_and_missing_logos_skip_colour_only_first_peer_for_later_logo_peer(store, tmp_path):
    from PIL import Image

    assets = tmp_path / "assets"
    (assets / "logos").mkdir(parents=True)
    Image.new("RGBA", (320, 320), (20, 80, 180, 255)).save(assets / "logos/club.png", format="PNG")

    store.put("organizations", slug="multi", name="Multi Club")
    store.put("teams", id="multi-a", season="2026-27", division="U11-C", organization="multi", name="Multi A")
    store.put("teams", id="multi-b", season="2026-27", division="U13-A", organization="multi", name="Multi B")
    store.put("teams", id="multi-c", season="2026-27", division="U15-AA", organization="multi", name="Multi C")
    store.put("brands", team="multi-a", primary="#112233")
    store.put("brands", team="multi-b", primary="#445566", secondary="#778899", logo_path="logos/club.png")
    game(store, "g_multi", NOW + DAY, home="multi-c", away="multi-a")
    store.db.commit()

    card = ask(store, tmp_path, "g_multi")
    assert card["home"]["primary"] == "#112233"
    assert card["home"]["secondary"] == "#778899"
    assert card["home"]["logo_path"] == "logos/club.png"
    assert card["away"]["primary"] == "#112233"
    assert card["away"]["logo_path"] == "logos/club.png"

    missing = queries._ask(tmp_path, lambda db: queries.missing_logos(db, NOW, assets_root=assets))
    assert missing == []


def test_missing_logos_flags_low_resolution_existing_logo(store, tmp_path):
    from PIL import Image

    assets = tmp_path / "assets"
    (assets / "logos").mkdir(parents=True)
    Image.new("RGBA", (50, 50), (200, 30, 30, 255)).save(assets / "logos/tiny.png", format="PNG")
    Image.new("RGBA", (320, 320), (20, 80, 180, 255)).save(assets / "logos/large.png", format="PNG")

    store.put("organizations", slug="tinyclub", name="Tiny Club")
    store.put("teams", id="tiny-1", season="2026-27", division="U11-C", organization="tinyclub", name="Tiny Team")
    store.put("brands", team="tiny-1", logo_path="logos/tiny.png")

    store.put("organizations", slug="bigclub", name="Big Club")
    store.put("teams", id="big-1", season="2026-27", division="U11-C", organization="bigclub", name="Big Team")
    store.put("brands", team="big-1", logo_path="logos/large.png")

    game(store, "g_res", NOW + DAY, home="tiny-1", away="big-1")
    store.db.commit()

    got = queries._ask(tmp_path, lambda db: queries.missing_logos(db, NOW, assets_root=assets))
    assert got == [{
        "organization": "tinyclub",
        "name": "Tiny Club",
        "games": 1,
        "next_starts_at": NOW + DAY,
        "logo_path": "logos/tiny.png",
        "reason": "low_resolution",
        "width": 50,
        "height": 50,
    }]


def test_missing_logos_cli_command(store, tmp_path, monkeypatch):
    assets = tmp_path / "assets"
    assets.mkdir()
    game(store, "g1", NOW + DAY, home="hawks", away="owls")
    store.db.commit()
    monkeypatch.setattr(queries.time, "time", lambda: NOW)
    parser = argparse.ArgumentParser()
    queries.add_commands(parser.add_subparsers())
    args = parser.parse_args(["missing-logos", "--assets-root", str(assets), "--days", "7"])
    out = args.run(args, tmp_path, None)
    assert out["status"] == "ok"
    assert out["venue"] == queries.STADIUM
    assert out["days"] == 7
    assert [row["organization"] for row in out["missing_logos"]] == ["hawks", "owls"]


def test_nightly_records_missing_logos_without_failing_run(tmp_path, monkeypatch, capsys):
    from hockey_db import __main__ as cli
    from hockey_db.archive import Archive

    for name in ("KB", "GRAYJAY_DIR", "GRAYJAY_SNAPSHOT", "BLUENOSE_DIR", "MHL_DIR", "READINGS", "RAMS_DIR",
                 "BACKUP_ENV", "MHL_STANDINGS"):
        monkeypatch.setenv(f"HOCKEY_DB_{name}", str(tmp_path / "nowhere" / name))
    monkeypatch.setenv("HOCKEY_DB_ROOT", str(tmp_path / "db"))
    monkeypatch.setattr(cli, "collect", lambda archive: {"kb": {"saved": 0, "teams": 0}})
    import datetime
    now_ts = int(cli.time.time())
    soon = datetime.datetime.fromtimestamp(now_ts + DAY, datetime.timezone.utc).strftime("%Y-%m-%d")
    Archive(tmp_path / "db/sources").put_json("grayjay/schedule/1797900000.json", {
        "schema": "grayjay_snapshot/v1", "captured_at": "2026-12-20T10:00:00+00:00",
        "captured_at_epoch": 1797900000, "window_start": soon, "window_end": soon, "complete": {},
        "games": [{
            "game_id": 1, "game_date": soon, "game_start_time": "18:00:00", "league_name": "U13-AA",
            "subseason_name": "Regular Season", "venue_name": "Amherst Stadium", "game_locked": 0,
            "goals_a": None, "goals_b": None, "team_a_id": 2, "team_b_id": 1,
            "team_a_name": "Visitors Two", "team_b_name": "Locals One",
            "team_a_team_sys_admin_hide_team": 0, "team_b_team_sys_admin_hide_team": 0,
        }],
    })
    code = cli.main(["run", "--no-backup"])
    out = json.loads(capsys.readouterr().out)
    assert code == 0
    assert out["status"] == "ok"
    assert out["failed"] == []
    assert "logos" in out and "missing" in out["logos"]
    assert len(out["logos"]["missing"]) == 2
    saved = json.loads((tmp_path / "db/last-run.json").read_text())
    assert saved["logos"]["missing"] == out["logos"]["missing"]


def test_nightly_surfaces_auto_logo_picked_up_and_doubtful_without_failing(tmp_path, monkeypatch, capsys):
    import datetime
    from hockey_db import __main__ as cli
    from hockey_db.archive import Archive
    from hockey_db.sources import kb

    for name in ("KB", "GRAYJAY_DIR", "GRAYJAY_SNAPSHOT", "BLUENOSE_DIR", "MHL_DIR", "READINGS", "RAMS_DIR",
                 "BACKUP_ENV", "MHL_STANDINGS", "LOCALGAME_LOGOS"):
        monkeypatch.setenv(f"HOCKEY_DB_{name}", str(tmp_path / "nowhere" / name))
    monkeypatch.setenv("HOCKEY_DB_ROOT", str(tmp_path / "db"))
    monkeypatch.setattr(cli, "collect", lambda archive: {"kb": {"saved": 0, "teams": 0}})
    now_ts = int(cli.time.time())
    soon = datetime.datetime.fromtimestamp(now_ts + DAY, datetime.timezone.utc).strftime("%Y-%m-%d")
    archive = Archive(tmp_path / "db/sources")
    archive.put_json("grayjay/schedule/1797900000.json", {
        "schema": "grayjay_snapshot/v1", "captured_at": "2026-12-20T10:00:00+00:00",
        "captured_at_epoch": 1797900000, "window_start": soon, "window_end": soon, "complete": {},
        "games": [{
            "game_id": 1, "game_date": soon, "game_start_time": "18:00:00", "league_name": "U13-AA",
            "subseason_name": "Regular Season", "venue_name": "Amherst Stadium", "game_locked": 0,
            "goals_a": None, "goals_b": None, "team_a_id": 2, "team_b_id": 1,
            "team_a_name": "Visitors Two", "team_b_name": "Locals One",
            "team_a_team_sys_admin_hide_team": 0, "team_b_team_sys_admin_hide_team": 0,
        }],
    })
    archive.put_json(kb.AUTO_LOGOS, {
        "teams": {},
        "orgs": {},
        "picked_up": [{"organization": "northside", "name": "Northside Minor", "image_id": "1001",
                       "logo_path": "logos/ccmha.grayjayleagues.com/1001.png", "mode": "white_removed"}],
        "doubtful": [{"organization": "southside", "name": "Southside Minor", "image_id": "1002",
                      "reason": "non_uniform_background"}],
    })
    code = cli.main(["run", "--no-backup"])
    out = json.loads(capsys.readouterr().out)
    assert code == 0
    assert out["status"] == "ok"
    assert out["failed"] == []
    assert out["logos"]["picked_up"] == [{
        "organization": "northside", "name": "Northside Minor", "image_id": "1001",
        "logo_path": "logos/ccmha.grayjayleagues.com/1001.png", "mode": "white_removed",
    }]
    assert out["logos"]["doubtful"] == [{
        "organization": "southside", "name": "Southside Minor", "image_id": "1002",
        "reason": "non_uniform_background",
    }]
    saved = json.loads((tmp_path / "db/last-run.json").read_text())
    assert saved["logos"]["picked_up"] == out["logos"]["picked_up"]
    assert saved["logos"]["doubtful"] == out["logos"]["doubtful"]

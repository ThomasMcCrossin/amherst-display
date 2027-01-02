import argparse
import json
import sqlite3
import time

import pytest

from hockey_db import build, export, facts, queries
from hockey_db.store import Db

NOW = 1_763_200_000   # Nov 2025, realistic timestamp for readable dates
DAY = 86400


@pytest.fixture
def store(tmp_path):
    b = Db(tmp_path / "hockey.sqlite")
    for team in ("hawks", "owls", "foxes", "lynx"):
        b.put("organizations", slug=team, name=team.title())
        b.put("teams", id=team, season="2026-27", division="U11-C", organization=team, name=team.title())
    b.put("source_files", source="x", kind="x", path="a.json", sha256="0", captured_at=NOW - 100)
    return b


def game(b, id, starts_at, home="hawks", away="owls", score=None, league="U11-C", venue="Amherst Stadium",
         status=None, kind="regular", decision=None):
    b.put("games", id=id, season="2026-27", league=league, **{"class": kind}, starts_at=starts_at, venue=venue,
          home=home, away=away, status=status or ("final" if score is not None else "scheduled"),
          home_score=score[0] if score is not None else None,
          away_score=score[1] if score is not None else None,
          decision=decision, period_s=600)


def ask_game(b, tmp_path, game_id):
    b.db.commit()
    return queries._ask(tmp_path, lambda db: facts.game_facts(db, game_id))


def ask_upcoming(b, tmp_path, now=NOW, venue=queries.STADIUM, limit=10):
    b.db.commit()
    return queries._ask(tmp_path, lambda db: facts.upcoming_facts(db, now, venue=venue, limit=limit))


def by_topic(card, topic, side=None):
    return [f for f in card["facts"] if f["topic"] == topic and (side is None or f["side"] == side)]


def test_missing_game_and_no_history_returns_empty_facts(store, tmp_path):
    game(store, "ccmha:g", NOW + DAY)
    assert ask_game(store, tmp_path, "nope") is None
    card = ask_game(store, tmp_path, "ccmha:g")
    assert card["schema"] == "hockey_minor_facts/v1"
    assert card["as_of"] == NOW - 100
    assert card["game"]["id"] == "ccmha:g"
    assert card["home"]["team"].startswith("team-") and "hawks" not in card["home"]["team"]
    assert card["away"]["team"] != card["home"]["team"]
    assert card["facts"] == []


def test_season_series_rematch_single_and_multi_meeting(store, tmp_path):
    # First meeting at Owls' rink: Hawks won 5-2
    game(store, "ccmha:m1", NOW - 3 * DAY, home="owls", away="hawks", score=(2, 5), venue="Far Rink")
    game(store, "ccmha:next1", NOW + DAY)

    card1 = ask_game(store, tmp_path, "ccmha:next1")
    series1 = by_topic(card1, "season-series", "matchup")
    assert len(series1) == 1
    fact1 = series1[0]
    assert fact1["id"] == "ccmha:next1:season-series"
    assert "Rematch" in fact1["headline"]
    assert "Hawks" in fact1["headline"]
    assert "Hawks U11-C 5, Owls U11-C 2" in fact1["detail"]
    assert "Nov" in fact1["detail"]
    assert fact1["stat"] == {"value": "1-0", "label": "season series"}
    assert fact1["valid_until"] == NOW + DAY
    assert fact1["evidence"] == {
        "as_of": NOW - 3 * DAY,
        "games_counted": 1,
        "last_meeting_game": "ccmha:m1",
    }

    # Add a second meeting (Owls win 4-1) and a third meeting (3-3 tie) -> tied 1-1-1
    game(store, "ccmha:m2", NOW - 2 * DAY, home="hawks", away="owls", score=(1, 4))
    game(store, "ccmha:m3", NOW - DAY, home="hawks", away="owls", score=(3, 3))
    card2 = ask_game(store, tmp_path, "ccmha:next1")
    fact2 = by_topic(card2, "season-series", "matchup")[0]
    assert "1-1-1" in fact2["headline"]
    assert "Hawks U11-C 3, Owls U11-C 3" in fact2["detail"]
    assert fact2["evidence"]["games_counted"] == 3
    assert fact2["evidence"]["last_meeting_game"] == "ccmha:m3"


def test_team_record_provenance_league_table_vs_our_games(store, tmp_path):
    # Away has 2 tracked games, no league table; Home has a current league table.
    game(store, "ccmha:h1", NOW - 4 * DAY, home="hawks", away="foxes", score=(4, 1))
    game(store, "ccmha:a1", NOW - 3 * DAY, home="owls", away="lynx", score=(2, 1))
    game(store, "ccmha:a2", NOW - 2 * DAY, home="owls", away="foxes", score=(1, 2))
    store.put("standings", source="ccmha", league="U11-C", team="hawks", as_of=NOW - 500,
              gp=6, w=4, l=1, t=1, otl=0, pts=9, gf=20, ga=10)
    game(store, "ccmha:g", NOW + DAY)

    card = ask_game(store, tmp_path, "ccmha:g")
    home_rec = by_topic(card, "team-record", "home")[0]
    away_rec = by_topic(card, "team-record", "away")[0]

    assert home_rec["stat"] == {"value": "4-1-1", "label": "league table"}
    assert "league table" in home_rec["detail"]
    assert "9 pts" in home_rec["detail"]
    assert home_rec["evidence"] == {
        "as_of": NOW - 500,
        "record_from": "league table",
        "games_counted": 6,
    }

    assert away_rec["stat"] == {"value": "1-1-0", "label": "through 2 tracked games"}
    assert "through 2 tracked games" in away_rec["headline"]
    assert "through 2 tracked games" in away_rec["detail"]
    assert "our games" in away_rec["detail"]
    assert away_rec["evidence"] == {
        "as_of": NOW - 2 * DAY,
        "record_from": "our games",
        "games_counted": 2,
    }


def test_single_tracked_game_uses_singular_wording(store, tmp_path):
    game(store, "ccmha:a1", NOW - 2 * DAY, home="hawks", away="foxes", score=(2, 1))
    game(store, "ccmha:g", NOW + DAY)
    card = ask_game(store, tmp_path, "ccmha:g")
    home_rec = by_topic(card, "team-record", "home")[0]
    assert home_rec["stat"]["label"] == "through 1 tracked game"
    assert "through 1 tracked game" in home_rec["detail"]


def test_positive_win_streak_and_unbeaten_run_and_suppressing_losing_streaks(store, tmp_path):
    # Hawks: 3 straight wins (newest first: W, W, W, L)
    game(store, "ccmha:h0", NOW - 5 * DAY, home="hawks", away="foxes", score=(1, 3))
    game(store, "ccmha:h1", NOW - 4 * DAY, home="hawks", away="foxes", score=(4, 2))
    game(store, "ccmha:h2", NOW - 3 * DAY, home="hawks", away="lynx", score=(3, 1))
    game(store, "ccmha:h3", NOW - 2 * DAY, home="hawks", away="foxes", score=(5, 2))

    # Owls: 3-game unbeaten run (newest first: W, T, W, L)
    game(store, "ccmha:a0", NOW - 5 * DAY, home="owls", away="lynx", score=(0, 2))
    game(store, "ccmha:a1", NOW - 4 * DAY, home="owls", away="lynx", score=(2, 1))
    game(store, "ccmha:a2", NOW - 3 * DAY, home="owls", away="foxes", score=(2, 2))
    game(store, "ccmha:a3", NOW - 2 * DAY, home="owls", away="lynx", score=(3, 2))

    # Foxes: 4-game losing streak; Lynx: lost most recent after wins
    game(store, "ccmha:up1", NOW + DAY, home="hawks", away="owls")
    game(store, "ccmha:up2", NOW + 2 * DAY, home="foxes", away="lynx")

    card1 = ask_game(store, tmp_path, "ccmha:up1")
    h_streak = by_topic(card1, "hot-streak", "home")
    assert len(h_streak) == 1
    assert "3-game win streak" in h_streak[0]["headline"]
    assert h_streak[0]["stat"] == {"value": "3W", "label": "win streak"}
    assert h_streak[0]["evidence"]["games_counted"] == 3
    assert by_topic(card1, "unbeaten-run", "home") == []

    a_unbeaten = by_topic(card1, "unbeaten-run", "away")
    assert len(a_unbeaten) == 1
    assert "3-game unbeaten run" in a_unbeaten[0]["headline"]
    assert "2W-1T" in a_unbeaten[0]["detail"]
    assert a_unbeaten[0]["stat"] == {"value": "3", "label": "unbeaten run"}
    assert a_unbeaten[0]["evidence"]["games_counted"] == 3
    assert by_topic(card1, "hot-streak", "away") == []

    # Losing streaks must NEVER produce a streak fact or negative phrasing
    card2 = ask_game(store, tmp_path, "ccmha:up2")
    assert by_topic(card2, "hot-streak") == []
    assert by_topic(card2, "unbeaten-run") == []
    blob = json.dumps(card2["facts"]).lower()
    for banned in ("losing", "loss streak", "slump", "winless", "skid"):
        assert banned not in blob


def test_scoring_pace_thresholds_and_provenance(store, tmp_path):
    # Hawks: exactly 3 GP and 9 GF (3.0 GPG) from tracked games -> emitted
    for idx, goals in enumerate((3, 3, 3), start=1):
        game(store, f"ccmha:h{idx}", NOW - (5 - idx) * DAY, home="hawks", away="foxes", score=(goals, 1))
    # Owls: 3 GP and 8 GF (2.67 GPG) -> suppressed
    for idx, goals in enumerate((3, 3, 2), start=1):
        game(store, f"ccmha:a{idx}", NOW - (5 - idx) * DAY, home="owls", away="lynx", score=(goals, 4))
    # Lynx: 2 GP and 10 GF (5.0 GPG, but gp < 3) -> suppressed
    game(store, "ccmha:g1", NOW + DAY, home="hawks", away="owls")
    game(store, "ccmha:g2", NOW + 2 * DAY, home="lynx", away="foxes")

    card1 = ask_game(store, tmp_path, "ccmha:g1")
    h_pace = by_topic(card1, "scoring-pace", "home")
    assert len(h_pace) == 1
    assert h_pace[0]["stat"] == {"value": "3.0", "label": "goals/game"}
    assert "through 3 tracked games" in h_pace[0]["detail"]
    assert h_pace[0]["evidence"]["record_from"] == "our games"
    assert h_pace[0]["evidence"]["games_counted"] == 3
    assert by_topic(card1, "scoring-pace", "away") == []

    # Standings table for Lynx with 5 GP, 22 GF -> 4.4 GPG from league table
    store.put("standings", source="ccmha", league="U11-C", team="lynx", as_of=NOW - 10,
              gp=5, w=4, l=1, t=0, otl=0, pts=8, gf=22, ga=11)
    card2 = ask_game(store, tmp_path, "ccmha:g2")
    l_pace = by_topic(card2, "scoring-pace", "home")
    assert len(l_pace) == 1
    assert l_pace[0]["stat"] == {"value": "4.4", "label": "goals/game"}
    assert "league table" in l_pace[0]["detail"]
    assert l_pace[0]["evidence"]["record_from"] == "league table"
    assert l_pace[0]["evidence"]["games_counted"] == 5


def test_upcoming_facts_excludes_mhl_and_filters_venue_and_window(store, tmp_path):
    game(store, "ccmha:past", NOW - 4 * 3600)
    game(store, "ccmha:on", NOW - 3600)
    game(store, "mhl:ram1", NOW + 100, league="MHL")
    game(store, "ccmha:done", NOW + 200, score=(2, 1))
    game(store, "ccmha:far", NOW + 300, venue="Far Rink")
    game(store, "ccmhat:next", NOW + DAY, league="Bluenose U11 C", venue="AMHERST STADIUM - Ice 1")

    feed = ask_upcoming(store, tmp_path, now=NOW)
    assert feed["schema"] == "hockey_minor_facts_feed/v1"
    assert feed["as_of"] == NOW - 100
    assert feed["venue"] == queries.STADIUM
    assert [g["game"]["id"] for g in feed["games"]] == ["ccmha:on", "ccmhat:next"]
    assert all(g["schema"] == "hockey_minor_facts/v1" for g in feed["games"])
    assert all(g["game"]["league"] != "MHL" for g in feed["games"])

    limited = ask_upcoming(store, tmp_path, now=NOW, limit=1)
    assert [g["game"]["id"] for g in limited["games"]] == ["ccmha:on"]

    far = ask_upcoming(store, tmp_path, now=NOW, venue="far")
    assert [g["game"]["id"] for g in far["games"]] == ["ccmha:far"]


def test_cli_minor_facts_subcommand(store, tmp_path, monkeypatch):
    game(store, "ccmha:prev", NOW - DAY, score=(4, 2))
    game(store, "ccmha:on", NOW - 1800)
    game(store, "mhl:skip", NOW + 600, league="MHL")
    game(store, "ccmha:far", NOW + 900, venue="Far Rink")
    game(store, "ccmha:later", NOW + DAY)
    store.db.commit()
    monkeypatch.setattr(facts.time, "time", lambda: NOW)

    parser = argparse.ArgumentParser()
    facts.add_commands(parser.add_subparsers())

    def run(*argv):
        args = parser.parse_args(argv)
        return args.run(args, tmp_path, None)

    single = run("minor-facts", "--game", "ccmha:on")
    assert single["status"] == "ok"
    assert single["facts"]["schema"] == "hockey_minor_facts/v1"
    assert single["facts"]["game"]["id"] == "ccmha:on"
    assert by_topic(single["facts"], "season-series", "matchup")

    assert run("minor-facts", "--game", "nope") == {"status": "refused", "reason": "no such game"}

    upcoming = run("minor-facts")
    assert upcoming["status"] == "ok"
    assert upcoming["schema"] == "hockey_minor_facts_feed/v1"
    assert upcoming["venue"] == queries.STADIUM
    assert [g["game"]["id"] for g in upcoming["games"]] == ["ccmha:on", "ccmha:later"]

    far = run("minor-facts", "--venue", "far", "--limit", "1")
    assert far["status"] == "ok"
    assert [g["game"]["id"] for g in far["games"]] == ["ccmha:far"]


def test_strict_privacy_no_person_tables_read_and_no_sentinel_names_emitted(store, tmp_path):
    # Populate both hidden and non-hidden teams with sentinel people across all person-bearing tables.
    store.db.execute("UPDATE teams SET hide_names = 1 WHERE id = 'hawks'")
    store.db.execute("UPDATE teams SET hide_names = 0 WHERE id = 'owls'")

    game(store, "ccmha:m1", NOW - 3 * DAY, score=(5, 2))
    game(store, "ccmha:m2", NOW - 2 * DAY, score=(4, 1))
    game(store, "ccmha:m3", NOW - DAY, score=(6, 0))
    game(store, "ccmha:up", NOW + DAY)

    sentinels = [
        "SentinelSkaterAlpha",
        "SentinelAssistBeta",
        "SentinelGoalieGamma",
        "SentinelRosterDelta",
        "SentinelAppearEpsilon",
    ]
    p1 = store.person("grayjay", "p1", sentinels[0])
    p2 = store.person("grayjay", "p2", sentinels[1])
    p3 = store.person("grayjay", "p3", sentinels[2])
    p4 = store.person("grayjay", "p4", sentinels[3])
    p5 = store.person("grayjay", "p5", sentinels[4])

    store.put("rosters", team="hawks", person=p4, number=9, position="F", as_of=NOW - 4 * DAY)
    store.put("rosters", team="owls", person=p3, number=30, position="G", as_of=NOW - 4 * DAY)
    store.put("appearances", game="ccmha:m1", person=p5, team="owls", number=12, position="D",
              goals=2, assists=1, pim=0)
    store.put("events", id="ccmha:m1:goal:1", game="ccmha:m1", kind="goal", team="hawks", period=1,
              clock_s=240, clock_dir="down", elapsed_s=360, source="grayjay")
    store.cast("ccmha:m1:goal:1", "scorer", p1, "hawks")
    store.cast("ccmha:m1:goal:1", "assist1", p2, "hawks")
    store.cast("ccmha:m1:goal:1", "goalie", p3, "owls")
    store.put("standings", source="ccmha", league="U11-C", team="hawks", as_of=NOW - 200,
              gp=3, w=3, l=0, t=0, otl=0, pts=6, gf=15, ga=3)
    store.put("stream_leads", organization="hawks", url="https://youtube.com/@hawks-test",
              platform="youtube", kind="channel", access="public", confidence="likely",
              status="found", checked_at=NOW - 100, note="public channel")
    store.db.commit()

    forbidden = {
        "people",
        "person_ids",
        "rosters",
        "appearances",
        "event_people",
        "shown_event_people",
        "shown_appearances",
        "shown_rosters",
    }
    touched: set[str] = set()

    def authorizer(action, arg1, arg2, dbname, source):
        if action == sqlite3.SQLITE_READ and arg1 in forbidden:
            touched.add(arg1)
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK

    db = build.read_only(tmp_path / "hockey.sqlite")
    try:
        db.set_authorizer(authorizer)
        card = facts.game_facts(db, "ccmha:up", now=NOW)
        fin = facts.game_facts(db, "ccmha:m1", now=NOW)
        feed = facts.upcoming_facts(db, NOW)
    finally:
        db.close()

    assert touched == set()
    assert card is not None and len(card["facts"]) > 0
    assert fin is not None and len(fin["goals"]) == 1
    assert len(feed["games"]) == 1
    payload = json.dumps(card) + json.dumps(fin) + json.dumps(feed)
    for name in sentinels:
        assert name not in payload


def test_a_long_streak_is_counted_whole(store, tmp_path):
    for n in range(1, 9):
        game(store, f"ccmha:w{n}", NOW - (9 - n) * DAY, away="foxes", score=(5, 2))
    game(store, "ccmha:up", NOW + DAY, away="lynx")
    card = ask_game(store, tmp_path, "ccmha:up")
    [streak] = by_topic(card, "hot-streak", "home")
    assert streak["headline"] == "Hawks U11-C on an 8-game win streak"
    assert streak["stat"]["value"] == "8W"


def test_an_exhibition_counts_in_neither_the_series_nor_the_last_meeting(store, tmp_path):
    game(store, "ccmha:real", NOW - 2 * DAY, score=(4, 1))
    game(store, "ccmha:friendly", NOW - DAY, home="owls", away="hawks", score=(6, 0), kind="exhibition")
    game(store, "ccmha:up", NOW + DAY)
    [series] = by_topic(ask_game(store, tmp_path, "ccmha:up"), "season-series")
    assert series["evidence"]["last_meeting_game"] == "ccmha:real"
    assert "Last meeting: Hawks U11-C 4, Owls U11-C 1" in series["detail"]


def test_a_winless_record_is_not_a_fact(store, tmp_path):
    game(store, "ccmha:past", NOW - DAY, score=(5, 2))
    game(store, "ccmha:up", NOW + DAY)
    card = ask_game(store, tmp_path, "ccmha:up")
    assert by_topic(card, "team-record", "away") == []
    assert len(by_topic(card, "team-record", "home")) == 1


def test_losing_record_suppressed_and_even_record_allowed(store, tmp_path):
    store.put("standings", source="ccmha", league="U11-C", team="hawks", as_of=NOW - 100,
              gp=12, w=1, l=10, t=1, otl=0, pts=3, gf=12, ga=50)
    store.put("standings", source="ccmha", league="U11-C", team="owls", as_of=NOW - 100,
              gp=6, w=2, l=2, t=2, otl=0, pts=6, gf=14, ga=14)
    store.put("standings", source="ccmha", league="U11-C", team="foxes", as_of=NOW - 100,
              gp=5, w=2, l=1, t=0, otl=2, pts=6, gf=12, ga=15)
    game(store, "ccmha:up1", NOW + DAY, home="hawks", away="owls")
    game(store, "ccmha:up2", NOW + 2 * DAY, home="foxes", away="lynx")

    card1 = ask_game(store, tmp_path, "ccmha:up1")
    assert by_topic(card1, "team-record", "home") == []
    away_rec = by_topic(card1, "team-record", "away")
    assert len(away_rec) == 1
    assert away_rec[0]["stat"]["value"] == "2-2-2"

    # w=2, l=1, otl=2 -> w < l + otl, suppressed
    card2 = ask_game(store, tmp_path, "ccmha:up2")
    assert by_topic(card2, "team-record", "home") == []


def test_league_standings_disambiguates_duplicate_labels(store, tmp_path):
    store.put("teams", id="hawks-b", season="2026-27", division="U11-C", organization="hawks",
              name="Hawks - CoachSurname")
    store.put("standings", source="ccmha", league="U11-C", team="hawks", as_of=NOW - 100,
              gp=4, w=3, l=1, t=0, otl=0, pts=6, gf=14, ga=6)
    store.put("standings", source="ccmha", league="U11-C", team="hawks-b", as_of=NOW - 100,
              gp=4, w=2, l=2, t=0, otl=0, pts=4, gf=10, ga=10)
    store.put("standings", source="ccmha", league="U11-C", team="owls", as_of=NOW - 100,
              gp=4, w=1, l=3, t=0, otl=0, pts=2, gf=6, ga=14)
    game(store, "ccmha:dup", NOW + DAY, home="hawks", away="owls")

    league = ask_game(store, tmp_path, "ccmha:dup")["league"]
    names = [row["name"] for row in league["standings"]]
    assert names == ["Hawks U11-C (Squad 1)", "Hawks U11-C (Squad 2)", "Owls U11-C"]
    assert "CoachSurname" not in json.dumps(league)


def test_defensive_pace_top_standing_and_team_shutouts_facts(store, tmp_path):
    # Fresh 4-team standings table: Hawks 1st (2.0 GA/GP), Owls 2nd (2.5 GA/GP), Foxes 3rd, Lynx 4th (3.0 GA/GP)
    store.put("standings", source="ccmha", league="U11-C", team="hawks", as_of=NOW - 100,
              gp=4, w=4, l=0, t=0, otl=0, pts=8, gf=16, ga=8)
    store.put("standings", source="ccmha", league="U11-C", team="owls", as_of=NOW - 100,
              gp=4, w=3, l=1, t=0, otl=0, pts=6, gf=12, ga=10)
    store.put("standings", source="ccmha", league="U11-C", team="foxes", as_of=NOW - 100,
              gp=4, w=1, l=3, t=0, otl=0, pts=2, gf=8, ga=16)
    store.put("standings", source="ccmha", league="U11-C", team="lynx", as_of=NOW - 100,
              gp=4, w=0, l=4, t=0, otl=0, pts=0, gf=4, ga=12)

    # Shutout games: Hawks has 2 valid shutouts + 1 exhibition shutout + 1 forfeit (last two excluded)
    game(store, "ccmha:s1", NOW - 5 * DAY, home="hawks", away="foxes", score=(3, 0))
    game(store, "ccmha:s2", NOW - 4 * DAY, home="lynx", away="hawks", score=(0, 2))
    game(store, "ccmha:sx", NOW - 3 * DAY, home="hawks", away="owls", score=(1, 0), kind="exhibition")
    game(store, "ccmha:sf", NOW - 2 * DAY, home="hawks", away="owls", score=(1, 0), decision="FORFEIT")
    game(store, "ccmha:up", NOW + DAY, home="hawks", away="owls")
    game(store, "ccmha:low", NOW + 2 * DAY, home="foxes", away="lynx")

    card = ask_game(store, tmp_path, "ccmha:up")
    [h_def] = by_topic(card, "defensive-pace", "home")
    assert h_def["stat"] == {"value": "2.0", "label": "goals against/game"}
    assert h_def["evidence"]["record_from"] == "league table"
    [a_def] = by_topic(card, "defensive-pace", "away")
    assert a_def["stat"] == {"value": "2.5", "label": "goals against/game"}

    [h_top] = by_topic(card, "top-standing", "home")
    assert h_top["stat"] == {"value": "1st", "label": "of 4 teams"}
    assert h_top["evidence"]["rank"] == 1
    [a_top] = by_topic(card, "top-standing", "away")
    assert a_top["stat"] == {"value": "2nd", "label": "of 4 teams"}

    [h_so] = by_topic(card, "team-shutouts", "home")
    assert h_so["stat"] == {"value": "2", "label": "team shutouts"}
    assert h_so["evidence"]["games_counted"] == 2
    assert h_so["evidence"]["latest_shutout_game"] == "ccmha:s2"
    assert by_topic(card, "team-shutouts", "away") == []

    # 3rd and 4th place and GA/GP > 2.5 are suppressed
    low_card = ask_game(store, tmp_path, "ccmha:low")
    assert by_topic(low_card, "top-standing") == []
    assert by_topic(low_card, "defensive-pace") == []


def test_top_standing_requires_four_teams_and_fresh_table(store, tmp_path):
    store.put("standings", source="ccmha", league="U11-C", team="hawks", as_of=NOW - 100,
              gp=3, w=3, l=0, t=0, otl=0, pts=6, gf=12, ga=3)
    store.put("standings", source="ccmha", league="U11-C", team="owls", as_of=NOW - 100,
              gp=3, w=2, l=1, t=0, otl=0, pts=4, gf=9, ga=6)
    store.put("standings", source="ccmha", league="U11-C", team="foxes", as_of=NOW - 100,
              gp=3, w=1, l=2, t=0, otl=0, pts=2, gf=6, ga=9)
    game(store, "ccmha:small", NOW + DAY, home="hawks", away="owls")
    assert by_topic(ask_game(store, tmp_path, "ccmha:small"), "top-standing") == []

    # 4th team added, but stale table (8 days old) -> still suppressed
    store.put("standings", source="ccmha", league="U13-C", team="hawks", as_of=NOW - 8 * DAY,
              gp=3, w=3, l=0, t=0, otl=0, pts=6, gf=12, ga=3)
    for t in ("owls", "foxes", "lynx"):
        store.put("standings", source="ccmha", league="U13-C", team=t, as_of=NOW - 8 * DAY,
                  gp=3, w=1, l=2, t=0, otl=0, pts=2, gf=6, ga=9)
    game(store, "ccmha:stale", NOW + DAY, home="hawks", away="owls", league="U13-C")
    store.db.commit()
    stale = queries._ask(tmp_path, lambda db: facts.game_facts(db, "ccmha:stale", now=NOW))
    assert by_topic(stale, "top-standing") == []


def test_top_standing_requires_played_wins_and_reports_ties(store, tmp_path):
    store.put("standings", source="ccmha", league="U11-C", team="hawks", as_of=NOW - 100,
              gp=0, w=0, l=0, t=0, otl=0, pts=0, gf=0, ga=0)
    for t in ("owls", "foxes", "lynx"):
        store.put("standings", source="ccmha", league="U11-C", team=t, as_of=NOW - 100,
                  gp=0, w=0, l=0, t=0, otl=0, pts=0, gf=0, ga=0)
    game(store, "ccmha:zero", NOW + DAY, home="hawks", away="owls")
    card = ask_game(store, tmp_path, "ccmha:zero")
    assert by_topic(card, "top-standing") == []

    store.db.execute("DELETE FROM standings")
    for t in ("hawks", "owls", "foxes", "lynx"):
        store.put("standings", source="ccmha", league="U11-C", team=t, as_of=NOW - 100,
                  gp=3, w=0, l=0, t=3, otl=0, pts=3, gf=3, ga=3)
    game(store, "ccmha:nowins", NOW + 2 * DAY, home="hawks", away="owls")
    card = ask_game(store, tmp_path, "ccmha:nowins")
    assert by_topic(card, "top-standing") == []

    store.db.execute("DELETE FROM standings")
    store.put("standings", source="ccmha", league="U11-C", team="hawks", as_of=NOW - 100,
              gp=4, w=4, l=0, t=0, otl=0, pts=8, gf=16, ga=8)
    store.put("standings", source="ccmha", league="U11-C", team="owls", as_of=NOW - 100,
              gp=4, w=4, l=0, t=0, otl=0, pts=8, gf=16, ga=8)
    store.put("standings", source="ccmha", league="U11-C", team="foxes", as_of=NOW - 100,
              gp=4, w=2, l=2, t=0, otl=0, pts=4, gf=10, ga=10)
    store.put("standings", source="ccmha", league="U11-C", team="lynx", as_of=NOW - 100,
              gp=4, w=0, l=4, t=0, otl=0, pts=0, gf=4, ga=16)
    game(store, "ccmha:tie", NOW + 3 * DAY, home="hawks", away="owls")
    card = ask_game(store, tmp_path, "ccmha:tie")
    [h_top] = by_topic(card, "top-standing", "home")
    [a_top] = by_topic(card, "top-standing", "away")
    assert "tied for 1st" in h_top["headline"]
    assert h_top["stat"]["value"] == "tied for 1st"
    assert h_top["evidence"]["rank"] == 1
    assert h_top["evidence"]["tied"] is True
    assert "tied for 1st" in a_top["headline"]
    ranks = {row["name"]: row["rank"] for row in card["league"]["standings"]}
    assert ranks["Hawks U11-C"] == 1
    assert ranks["Owls U11-C"] == 1
    assert ranks["Foxes U11-C"] == 3

    # Two teams tied for 2nd behind a clear leader.
    store.db.execute("DELETE FROM standings")
    store.put("standings", source="ccmha", league="U11-C", team="foxes", as_of=NOW - 100,
              gp=5, w=5, l=0, t=0, otl=0, pts=10, gf=20, ga=5)
    store.put("standings", source="ccmha", league="U11-C", team="hawks", as_of=NOW - 100,
              gp=4, w=4, l=0, t=0, otl=0, pts=8, gf=16, ga=8)
    store.put("standings", source="ccmha", league="U11-C", team="owls", as_of=NOW - 100,
              gp=4, w=4, l=0, t=0, otl=0, pts=8, gf=16, ga=8)
    store.put("standings", source="ccmha", league="U11-C", team="lynx", as_of=NOW - 100,
              gp=4, w=0, l=4, t=0, otl=0, pts=0, gf=4, ga=16)
    game(store, "ccmha:tie2", NOW + 4 * DAY, home="hawks", away="owls")
    card = ask_game(store, tmp_path, "ccmha:tie2")
    [h_top] = by_topic(card, "top-standing", "home")
    assert "tied for 2nd" in h_top["headline"]
    assert h_top["stat"]["value"] == "tied for 2nd"
    assert h_top["evidence"]["rank"] == 2


def test_duplicate_squad_labels_are_used_in_fact_headlines(store, tmp_path):
    store.put("teams", id="hawks-b", season="2026-27", division="U11-C", organization="hawks",
              name="Hawks - CoachSurname")
    store.put("standings", source="ccmha", league="U11-C", team="hawks", as_of=NOW - 100,
              gp=4, w=3, l=1, t=0, otl=0, pts=6, gf=14, ga=6)
    store.put("standings", source="ccmha", league="U11-C", team="hawks-b", as_of=NOW - 100,
              gp=4, w=2, l=2, t=0, otl=0, pts=4, gf=10, ga=10)
    store.put("standings", source="ccmha", league="U11-C", team="owls", as_of=NOW - 100,
              gp=4, w=1, l=3, t=0, otl=0, pts=2, gf=6, ga=14)
    store.put("standings", source="ccmha", league="U11-C", team="foxes", as_of=NOW - 100,
              gp=4, w=0, l=4, t=0, otl=0, pts=0, gf=4, ga=16)
    game(store, "ccmha:dup", NOW + DAY, home="hawks", away="owls")

    card = ask_game(store, tmp_path, "ccmha:dup")
    names = [row["name"] for row in card["league"]["standings"]]
    assert names == ["Hawks U11-C (Squad 1)", "Hawks U11-C (Squad 2)", "Owls U11-C", "Foxes U11-C"]
    assert card["home"]["name"] == "Hawks U11-C (Squad 1)"
    assert card["away"]["name"] == "Owls U11-C"
    home_facts = [f for f in card["facts"] if f["side"] == "home"]
    assert {f["topic"] for f in home_facts} >= {"team-record", "top-standing", "defensive-pace", "scoring-pace"}
    for fact in home_facts:
        assert "Hawks U11-C (Squad 1)" in fact["headline"]
        assert "Hawks U11-C (Squad 1)" in fact["detail"]
    for fact in card["facts"]:
        if fact["side"] == "away":
            assert "Owls U11-C" in fact["headline"]
            assert "CoachSurname" not in fact["headline"]
    assert "CoachSurname" not in json.dumps(card)


def test_a_forfeit_with_no_score_ends_a_streak(store, tmp_path):
    game(store, "ccmha:a", NOW - 4 * DAY, away="foxes", score=(5, 2))
    game(store, "ccmha:b", NOW - 3 * DAY, away="foxes", score=(5, 2))
    game(store, "ccmha:f", NOW - 2 * DAY, away="foxes", status="final", decision="FORFEIT")
    game(store, "ccmha:c", NOW - DAY, away="foxes", score=(5, 2))
    game(store, "ccmha:up", NOW + DAY)
    card = ask_game(store, tmp_path, "ccmha:up")
    assert by_topic(card, "hot-streak", "home") == []


def test_a_forfeit_with_a_score_ends_a_streak_too(store, tmp_path):
    game(store, "ccmha:a", NOW - 3 * DAY, away="foxes", score=(5, 2))
    game(store, "ccmha:f", NOW - 2 * DAY, away="foxes", score=(1, 0), decision="FORFEIT")
    game(store, "ccmha:c", NOW - DAY, away="foxes", score=(4, 2))
    game(store, "ccmha:up", NOW + DAY)
    assert by_topic(ask_game(store, tmp_path, "ccmha:up"), "hot-streak", "home") == []


def test_display_text_uses_club_and_division_not_the_team_name(store, tmp_path):
    store.db.execute("UPDATE teams SET name = 'Hawks 2 - Testname' WHERE id = 'hawks'")
    store.db.execute("UPDATE organizations SET name = 'Hawks 2 - Testname' WHERE slug = 'hawks'")
    store.put("brands", team="hawks", short_name="Hawks - Testname")
    game(store, "ccmha:past", NOW - DAY, score=(5, 2))
    game(store, "ccmha:up", NOW + DAY)
    card = ask_game(store, tmp_path, "ccmha:up")
    assert card["home"]["name"] == "Hawks 2 U11-C"
    assert card["home"]["short_name"] == "Hawks"
    assert "Testname" not in json.dumps(card)


@pytest.mark.parametrize("days, source", [(6, "league table"), (8, "our games")])
def test_an_old_minor_table_is_not_shown_as_the_record(store, tmp_path, days, source):
    game(store, "ccmha:past", NOW - 10 * DAY, score=(5, 2))
    game(store, "ccmha:up", NOW + DAY)
    store.put("standings", source="ccmha", league="U11-C", team="hawks", as_of=int(time.time()) - days * DAY,
              gp=6, w=4, l=1, t=1, otl=0, pts=9, gf=20, ga=10)
    store.db.execute("UPDATE games SET starts_at = ? WHERE id = 'ccmha:up'", (int(time.time()) + DAY,))
    [record] = by_topic(ask_game(store, tmp_path, "ccmha:up"), "team-record", "home")
    assert record["evidence"]["record_from"] == source


def test_video_leads_unchecked_none_found_and_precedence(store, tmp_path):
    for extra in ("bears", "wolves"):
        store.put("organizations", slug=extra, name=extra.title())
        store.put("teams", id=extra, season="2026-27", division="U11-C", organization=extra, name=extra.title())
    game(store, "ccmha:none", NOW + DAY, home="bears", away="wolves", venue="Other Rink")
    game(store, "ccmha:checked", NOW + DAY, home="foxes", away="lynx", venue="Checked Rink")
    game(store, "ccmha:found", NOW + DAY, home="hawks", away="lynx", venue="Amherst Stadium - Ice 1")

    store.put("stream_leads", venue="Checked Rink", status="none_found", checked_at=NOW - 50,
              note="searched public channels")
    store.put("stream_leads", venue="Amherst Stadium", url="https://watch.livebarn.com/en/venue/test",
              status="found", checked_at=NOW - 40, note="rink camera subscription")
    store.put("stream_leads", organization="hawks", url="https://youtube.com/@hawks-minor",
              platform="youtube", kind="channel", access="public", confidence="likely",
              status="found", checked_at=NOW - 30, note="club youtube channel")
    store.put("stream_leads", game="ccmha:found", url="https://youtube.com/@hawks-minor",
              platform="youtube", kind="recorded", access="public", confidence="confirmed",
              status="found", checked_at=NOW - 20, note="exact game replay")

    unchecked = ask_game(store, tmp_path, "ccmha:none")
    assert unchecked["video"] == []
    assert unchecked["video_checked_at"] is None

    checked = ask_game(store, tmp_path, "ccmha:checked")
    assert checked["video"] == []
    assert checked["video_checked_at"] == NOW - 50

    found = ask_game(store, tmp_path, "ccmha:found")
    assert found["video_checked_at"] == NOW - 20
    assert found["video"] == [
        {
            "platform": "youtube",
            "url": "https://youtube.com/@hawks-minor",
            "kind": "recorded",
            "access": "public",
            "confidence": "confirmed",
            "evidence": "game lead (youtube, recorded, public, confirmed)",
            "checked_at": NOW - 20,
        },
        {
            "platform": "livebarn",
            "url": "https://watch.livebarn.com/en/venue/test",
            "kind": "channel",
            "access": "paywall",
            "confidence": "possible",
            "evidence": "venue lead (livebarn, channel, paywall, possible)",
            "checked_at": NOW - 40,
        },
    ]


def test_video_leads_scoping_unknown_retraction_and_no_free_text_note(store, tmp_path):
    game(store, "ccmha:g1", NOW + DAY, home="hawks", away="owls", venue="Rink A")
    game(store, "ccmha:g2", NOW + DAY, home="hawks", away="foxes", venue="Rink A")
    game(store, "ccmha:g3", NOW + DAY, home="lynx", away="foxes", venue="Rink B")

    # A game+club lead applies ONLY to g1, not g2.
    store.put("stream_leads", game="ccmha:g1", organization="hawks",
              url="https://youtube.com/watch?v=only-g1", platform="youtube",
              kind="recorded", access="public", confidence="confirmed",
              status="found", checked_at=NOW - 50, note="PrivateSurname should never leak")
    # Retract an older found URL with a newer refused row.
    store.put("stream_leads", organization="hawks", url="https://youtube.com/@old-hawks",
              platform="youtube", kind="channel", access="public", confidence="likely",
              status="found", checked_at=NOW - 60, note="old")
    store.put("stream_leads", organization="hawks", url="https://youtube.com/@old-hawks",
              status="refused", checked_at=NOW - 30, note="withdrawn")
    # A scope-wide none_found clears an older found URL in the same club scope.
    store.put("stream_leads", organization="owls", url="https://youtube.com/@old-owls",
              status="found", checked_at=NOW - 80, note="old owls")
    store.put("stream_leads", organization="owls", status="none_found", checked_at=NOW - 20, note="cleared")
    # An unknown lead alone does NOT mark g3 as checked.
    store.put("stream_leads", organization="lynx", status="unknown", checked_at=NOW - 10, note="not checked")
    # A club+venue lead matches only when BOTH club and venue match.
    store.put("stream_leads", organization="hawks", venue="Rink B",
              url="https://youtube.com/watch?v=hawks-at-b", platform="youtube",
              kind="channel", access="public", confidence="likely",
              status="found", checked_at=NOW - 15, note="club at rink b")
    # Clearing club scope must not hide the same URL still active on venue scope.
    store.put("stream_leads", venue="Rink B", url="https://youtube.com/@shared-rink-b",
              platform="youtube", kind="channel", access="public", confidence="likely",
              status="found", checked_at=NOW - 90, note="rink b")
    store.put("stream_leads", organization="lynx", url="https://youtube.com/@shared-rink-b",
              status="found", checked_at=NOW - 70, note="lynx copy")
    store.put("stream_leads", organization="lynx", status="none_found", checked_at=NOW - 5, note="clear lynx")

    g1 = ask_game(store, tmp_path, "ccmha:g1")
    assert [v["url"] for v in g1["video"]] == ["https://youtube.com/watch?v=only-g1"]
    assert "PrivateSurname" not in json.dumps(g1)

    g2 = ask_game(store, tmp_path, "ccmha:g2")
    assert g2["video"] == []
    assert g2["video_checked_at"] == NOW - 30

    g3 = ask_game(store, tmp_path, "ccmha:g3")
    assert [v["url"] for v in g3["video"]] == ["https://youtube.com/@shared-rink-b"]
    assert g3["video_checked_at"] == NOW - 5

    for extra in ("bears", "wolves"):
        store.put("organizations", slug=extra, name=extra.title())
        store.put("teams", id=extra, season="2026-27", division="U11-C", organization=extra, name=extra.title())
    game(store, "ccmha:g4", NOW + DAY, home="bears", away="wolves", venue="Rink C")
    store.put("stream_leads", organization="bears", status="unknown", checked_at=NOW - 10, note="not checked")
    g4 = ask_game(store, tmp_path, "ccmha:g4")
    assert g4["video"] == []
    assert g4["video_checked_at"] is None


def test_league_standings_duplicate_division_ranks_fall_back_to_overall_ranks(store, tmp_path):
    store.put("standings", source="ccmha", league="U11-C", team="hawks", as_of=NOW - 100,
              gp=5, w=4, l=1, t=0, otl=0, pts=8, gf=20, ga=8, division="North", division_rank=1)
    store.put("standings", source="ccmha", league="U11-C", team="owls", as_of=NOW - 100,
              gp=5, w=3, l=2, t=0, otl=0, pts=6, gf=15, ga=10, division="South", division_rank=1)
    game(store, "ccmha:div", NOW + DAY)
    league = ask_game(store, tmp_path, "ccmha:div")["league"]
    assert [(r["name"], r["rank"]) for r in league["standings"]] == [("Hawks U11-C", 1), ("Owls U11-C", 2)]


def test_league_standings_ranked_branded_opaque_and_stale_handling(store, tmp_path):
    store.db.execute("UPDATE teams SET name = 'Hawks - SecretSurname' WHERE id = 'hawks'")
    store.db.execute("UPDATE organizations SET name = 'Hawks - SecretSurname' WHERE slug = 'hawks'")
    store.put("brands", team="hawks", primary="#112233", secondary="#FFFFFF", logo_path="logos/hawks.png")
    store.put("standings", source="ccmha", league="U11-C", team="owls", as_of=NOW - 500,
              gp=5, w=3, l=1, t=1, otl=0, pts=7, gf=18, ga=10)
    store.put("standings", source="ccmha", league="U11-C", team="hawks", as_of=NOW - 500,
              gp=5, w=4, l=1, t=0, otl=0, pts=8, gf=22, ga=9)
    store.put("standings", source="ccmha", league="U11-C", team="foxes", as_of=NOW - 500,
              gp=5, w=3, l=1, t=1, otl=0, pts=7, gf=15, ga=11)
    game(store, "ccmha:up", NOW + DAY)
    game(store, "ccmha:u9", NOW + DAY, league="U9-DEV")
    game(store, "ccmha:old", NOW + DAY, league="U13-C")
    store.put("standings", source="ccmha", league="U13-C", team="hawks", as_of=NOW - 10 * DAY,
              gp=4, w=2, l=2, t=0, otl=0, pts=4, gf=10, ga=10)

    card = ask_game(store, tmp_path, "ccmha:up")
    league = card["league"]
    assert league["name"] == "U11-C"
    assert league["standings_as_of"] == NOW - 500
    assert [r["name"] for r in league["standings"]] == ["Hawks U11-C", "Owls U11-C", "Foxes U11-C"]
    assert [r["rank"] for r in league["standings"]] == [1, 2, 3]
    assert league["standings"][0]["team"].startswith("team-")
    assert league["standings"][0]["primary"] == "#112233"
    assert league["standings"][0]["secondary"] == "#FFFFFF"
    assert league["standings"][0]["logo_path"] == "logos/hawks.png"
    assert "SecretSurname" not in json.dumps(league)

    assert ask_game(store, tmp_path, "ccmha:u9")["league"] == {
        "name": "U9-DEV", "standings_as_of": None, "standings": [],
    }
    store.db.commit()
    stale = queries._ask(tmp_path, lambda db: facts.game_facts(db, "ccmha:old", now=NOW))
    assert stale["league"] == {"name": "U13-C", "standings_as_of": None, "standings": []}


def test_goals_only_on_final_games_with_clock_direction_and_no_names(store, tmp_path):
    game(store, "ccmha:fin", NOW - DAY, home="hawks", away="owls", score=(2, 1))
    game(store, "ccmha:sched", NOW + DAY, home="hawks", away="owls")
    p1 = store.person("grayjay", "g1", "HiddenScorer")
    store.put("events", id="ccmha:fin:goal:2", game="ccmha:fin", kind="goal", team="owls",
              period=2, clock_s=45, clock_dir="up", elapsed_s=45, source="ccmha")
    store.put("events", id="ccmha:fin:goal:1", game="ccmha:fin", kind="goal", team="hawks",
              period=1, clock_s=257, clock_dir="down", elapsed_s=343, source="ccmha")
    store.put("events", id="ccmha:fin:goal:3", game="ccmha:fin", kind="goal", team="hawks",
              period=1, clock_s=500, clock_dir="down", elapsed_s=100, source="ccmha")
    store.cast("ccmha:fin:goal:1", "scorer", p1, "hawks")

    fin = ask_game(store, tmp_path, "ccmha:fin")
    assert fin["goals"] == [
        {"period": 1, "clock": "8:20", "clock_s": 500, "clock_dir": "down", "clock_kind": "remaining",
         "elapsed_s": 100, "side": "home"},
        {"period": 1, "clock": "4:17", "clock_s": 257, "clock_dir": "down", "clock_kind": "remaining",
         "elapsed_s": 343, "side": "home"},
        {"period": 2, "clock": "0:45", "clock_s": 45, "clock_dir": "up", "clock_kind": "elapsed",
         "elapsed_s": 45, "side": "away"},
    ]
    assert "HiddenScorer" not in json.dumps(fin)
    assert ask_game(store, tmp_path, "ccmha:sched")["goals"] == []

    # When period length is unknown (elapsed_s is NULL), goals sort by clock, not text id.
    game(store, "ccmha:nolen", NOW - DAY, home="hawks", away="owls", score=(2, 1))
    store.put("events", id="ccmha:nolen:goal:10", game="ccmha:nolen", kind="goal", team="hawks",
              period=1, clock_s=500, clock_dir="down", elapsed_s=None, source="ccmha")
    store.put("events", id="ccmha:nolen:goal:2", game="ccmha:nolen", kind="goal", team="owls",
              period=1, clock_s=100, clock_dir="down", elapsed_s=None, source="ccmha")
    nolen = ask_game(store, tmp_path, "ccmha:nolen")
    assert [(g["clock"], g["side"]) for g in nolen["goals"]] == [("8:20", "home"), ("1:40", "away")]


def test_export_write_feeds_includes_video_league_and_no_video_game(store, tmp_path):
    game(store, "ccmha:with_video", NOW + 3600, home="hawks", away="owls")
    game(store, "ccmha:no_video", NOW + 7200, home="foxes", away="lynx")
    store.put("stream_leads", organization="hawks", url="https://youtube.com/@hawks-hockey",
              platform="youtube", kind="channel", access="public", confidence="likely",
              status="found", checked_at=NOW - 10, note="public club channel")
    store.put("standings", source="ccmha", league="U11-C", team="hawks", as_of=NOW - 20,
              gp=3, w=2, l=1, t=0, otl=0, pts=4, gf=12, ga=6)
    store.db.commit()

    exports_dir = tmp_path / "exports"
    result = export.write_feeds(tmp_path / "hockey.sqlite", exports_dir, now=NOW)
    assert result["minor_facts_games"] == 2

    feed = json.loads((exports_dir / "minor-facts.json").read_text())
    assert feed["schema"] == "hockey_minor_facts_feed/v1"
    by_id = {g["game"]["id"]: g for g in feed["games"]}
    assert by_id["ccmha:with_video"]["video"][0]["platform"] == "youtube"
    assert by_id["ccmha:with_video"]["video_checked_at"] == NOW - 10
    assert by_id["ccmha:with_video"]["league"]["standings"][0]["rank"] == 1
    assert by_id["ccmha:with_video"]["goals"] == []
    assert by_id["ccmha:no_video"]["video"] == []
    assert by_id["ccmha:no_video"]["video_checked_at"] is None
    assert len(by_id["ccmha:no_video"]["league"]["standings"]) == 1


def test_top_standing_honors_source_division_rank_over_points_order(store, tmp_path):
    # Hawks have fewer points than Owls/Foxes/Lynx, but source division_rank says Hawks are 1st.
    game(store, "ccmha:divrank", NOW + 3600, home="hawks", away="owls")
    for team, div_rank, pts, w in [
        ("hawks", 1, 6, 3),
        ("owls", 2, 10, 5),
        ("foxes", 3, 8, 4),
        ("lynx", 4, 7, 3),
    ]:
        store.put("standings", source="ccmha", league="U11-C", team=team, as_of=NOW - 20,
                  division_rank=div_rank, gp=5, w=w, l=5 - w, t=0, otl=0, pts=pts, gf=15, ga=10)
    store.db.commit()

    payload = ask_game(store, tmp_path, "ccmha:divrank")
    top = [f for f in payload["facts"] if f["topic"] == "top-standing"]
    by_side = {f["side"]: f for f in top}
    assert "1st" in by_side["home"]["headline"]
    assert "2nd" in by_side["away"]["headline"]

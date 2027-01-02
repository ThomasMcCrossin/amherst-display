import json
import sqlite3
import subprocess
import sys
from copy import deepcopy
from pathlib import Path

import pytest

from minor_hockey_kb import KnowledgeBase, storylines
from minor_hockey_kb.model import InputError

from test_minor_hockey_kb import FIXTURES, LEAGUE, RAMBLERS, SEASON, TOURNAMENT, fixture, grayjay, sample_game
from test_minor_hockey_kb_game_details import box, player

AS_OF = "2026-12-09T20:00:00Z"
CHECK_AT = "2026-12-09T22:00:00Z"


def ingest(kb, results, *, captured_at="2026-12-09T19:00:00Z", upcoming=10):
    rows = [
        sample_game(game_id=day, game_date=f"2026-12-{day:02d}", game_locked=1,
                    game_team_a_score=left, game_team_b_score=right, decision=decision)
        for day, left, right, decision in results
    ]
    rows.append(sample_game(game_id=upcoming, game_date=f"2026-12-{upcoming:02d}", game_locked=0))
    report = grayjay(kb, *rows, time=captured_at)
    assert report["errors"] == []
    return {int(game["sources"][0]["external_id"][3:]): game["id"] for game in kb.games(season=SEASON)}


def query(kb, game, as_of=AS_OF, limit=8):
    return storylines.query(kb, season=SEASON, game_id=game, as_of_utc=as_of, limit=limit)


@pytest.fixture
def kb(tmp_path):
    with KnowledgeBase(tmp_path / "hockey.sqlite") as store:
        store.import_catalog(json.loads(fixture("catalog")))
        yield store


@pytest.fixture
def matchup(kb):
    ids = ingest(kb, [(5, 4, 2, "REG"), (6, 3, 1, "REG"), (7, 2, 1, "OT"), (8, 1, 2, "SO")])
    for day in (6, 7, 8):
        box(kb, ids[day], player(goals=1), captured_at=f"2026-12-{day:02d}T20:00:00Z")
    return ids


def test_rematch_selects_single_best_angle_and_cites_exact_rows(kb):
    ids = ingest(kb, [(7, 2, 1, "OT"), (8, 2, 3, "SO")])
    card, = query(kb, ids[10])["candidates"]
    assert (card["angle"], card["headline"], card["notability_score"], card["revision_utc"],
            card["expires_at_utc"]) == (
        "series_split", "Season series tied at 1–1", 90, "2026-12-09T19:00:00.000000+00:00",
        "2026-12-10T16:00:00.000000+00:00",
    )
    assert card["source_refs"] == [
        {"table": "game_observations", "game_id": ids[day], "capture": 1, "external_id": f"id:{day}",
         "source": LEAGUE, "captured_at_utc": "2026-12-09T19:00:00.000000+00:00"}
        for day in (10, 8, 7)
    ]


def test_series_split_includes_ties_in_headline(kb):
    ids = ingest(kb, [(6, 2, 1, "REG"), (7, 2, 2, "REG"), (8, 1, 2, "REG")])
    card, = query(kb, ids[10])["candidates"]
    assert (card["angle"], card["headline"]) == ("series_split", "Season series tied at 1–1–1")


@pytest.mark.parametrize(("decision", "angle", "headline"), [
    ("OT", "extra_time_rematch", "Last meeting decided in overtime"),
    ("SO", "extra_time_rematch", "Last meeting decided in a shootout"),
    ("REG", "close_rematch", "Last 2 meetings separated by one goal or fewer"),
])
def test_extra_time_and_close_rematch(kb, decision, angle, headline):
    ids = ingest(kb, [(7, 2, 1, "REG"), (8, 2, 1, decision)])
    card, = query(kb, ids[10])["candidates"]
    assert (card["angle"], card["headline"]) == (angle, headline)


def test_points_in_consecutive_team_games_and_positive_goalie_fact(kb, matchup):
    payload = query(kb, matchup[10])
    goalie = box(kb, matchup[8], player(id=2, team="truro-u13-aa-2026", saves=26, goals_against=1),
                captured_at="2026-12-09T19:45:00Z")
    cards = query(kb, matchup[10])["candidates"]
    assert [(card["angle"], card["headline"]) for card in cards] == [
        ("point_streak", "Points in 3 straight games"),
        ("extra_time_rematch", "Last meeting decided in a shootout"),
        ("goalie_saves", "26 saves in the last game"),
    ]
    point_card = cards[0]
    player_rows = [ref for ref in point_card["source_refs"] if ref["table"] == "player_game_stats"]
    assert [(ref["game_id"], ref["capture"], ref["source"]) for ref in player_rows] == [
        (matchup[8], 4, LEAGUE), (matchup[7], 3, LEAGUE), (matchup[6], 2, LEAGUE),
    ]
    assert {ref["player_id"] for ref in player_rows} == {point_card["player_id"]}
    assert cards[-1]["source_refs"][-1]["capture"] == goalie["capture"]
    assert cards[-1]["revision_utc"] == "2026-12-09T19:45:00.000000+00:00"
    assert payload["candidates"] == cards[:-1]


def test_hat_trick_shutout_and_team_form_keep_distinct_subjects(kb):
    ids = ingest(kb, [(6, 3, 1, "REG"), (7, 3, 1, "REG"), (8, 4, 0, "REG")])
    box(kb, ids[8], player(id=1, goals=3),
        player(id=2, name="Expected to start in goal", saves=15, goals_against=0),
        player(id=3, saves=6, goals_against=0), captured_at="2026-12-08T20:00:00Z")
    hat, shutout, team = query(kb, ids[10])["candidates"]
    assert (hat["angle"], hat["headline"]) == ("hat_trick", "A hat trick in the last game")
    assert shutout["angle"] == "shutout_saves"
    assert shutout["headline"] == "15 saves in a team shutout"
    assert "Expected to start" not in json.dumps(shutout)
    assert hat["player_id"] != shutout["player_id"]
    assert (team["team_id"], team["player_id"], team["headline"]) == (
        RAMBLERS, None, "Unbeaten in 3 straight games",
    )
    assert query(kb, ids[10], limit=1)["candidates"] == [hat]


def test_unverified_player_stats_and_missing_lines_cannot_extend_streak(kb):
    ids = ingest(kb, [(6, 4, 1, "REG"), (7, 4, 1, "REG"), (8, 2, 0, "REG")])
    box(kb, ids[6], player(goals=1), captured_at="2026-12-06T20:00:00Z")
    box(kb, ids[8], player(goals=1), player(id=2, goals=3), captured_at="2026-12-08T20:00:00Z")
    kb.ingest_boxscore(json.dumps({"players": [player(id=3, saves=99, goals_against=0)]}).encode(),
                       format="normalized", source="unlinked.example", season=SEASON, game=ids[8],
                       captured_at="2026-12-08T21:00:00Z")
    team, = query(kb, ids[10])["candidates"]
    assert (team["angle"], team["headline"]) == ("unbeaten_run", "Unbeaten in 3 straight games")


@pytest.mark.parametrize(("scores", "angle", "headline"), [
    ([(1, 0), (1, 1), (0, 1)], "defensive_run", "Held opponents to one goal or fewer in 3 straight games"),
    ([(4, 4), (5, 5)], "division_scoring", "Four or more goals in 2 straight games against U13-AA opponents"),
])
def test_division_and_defensive_milestones(kb, scores, angle, headline):
    ids = ingest(kb, [(day, a, b, "REG") for day, (a, b) in enumerate(scores, 6)])
    cards = {card["angle"]: card for card in query(kb, ids[10])["candidates"]}
    assert cards[angle]["headline"] == headline
    if angle == "division_scoring":
        assert [ref for ref in cards[angle]["source_refs"] if ref["table"] == "teams"] == [
            {"table": "teams", "team_id": team, "season": SEASON, "division": "U13-AA"}
            for team in (RAMBLERS, "truro-u13-aa-2026")
        ]


@pytest.mark.parametrize("unknown_event", [False, True])
def test_tournament_scoring_requires_matching_event(kb, unknown_event):
    event = json.loads(fixture("bluenose"))
    game = event["games"][0]
    event["games"] = [
        dict(game, id=day, start=f"2026-12-{day:02d}T16:00:00Z", home_score=4, away_score=2)
        for day in (6, 8)
    ] + [dict(game, id=10, start="2026-12-10T16:00:00Z", status="scheduled")]
    report = kb.ingest(json.dumps(event).encode(), format="bluenose", source=TOURNAMENT, season=SEASON,
                       captured_at=AS_OF)
    assert report["errors"] == []
    if unknown_event:
        unknown = grayjay(kb, sample_game(game_id=7, game_date="2026-12-07",
                                         game_team_a_score=2, game_team_b_score=4), time=AS_OF)
        assert unknown["errors"] == []
    target = kb.games(season=SEASON)[-1]["id"]
    cards = query(kb, target)["candidates"]
    if unknown_event:
        assert [(card["angle"], card["headline"]) for card in cards] == [
            ("home_scoring", "Four or more goals in 2 straight home games"),
        ]
        return
    card, = cards
    assert (card["angle"], card["headline"]) == (
        "tournament_scoring", "Four or more goals in 2 straight tournament games",
    )
    other = dict(event, tournament={**event["tournament"], "url": "https://example.test/other"},
                 games=event["games"][-1:])
    kb.ingest(json.dumps(other).encode(), format="bluenose", source=TOURNAMENT, season=SEASON,
              captured_at=CHECK_AT)
    card, = query(kb, target, CHECK_AT)["candidates"]
    assert (card["angle"], card["headline"]) == ("home_scoring", "Four or more goals in 2 straight home games")


@pytest.mark.parametrize("edit", [
    lambda card: card.update(headline="Expected to start in goal"),
    lambda card: card.update(headline="The player struggled to score"),
    lambda card: card.pop("expires_at_utc"),
    lambda card: card.update(revision_utc="2026-12-08T13:00:00Z"),
    lambda card: card["source_refs"][-1].update(capture=99999),
    lambda card: card["source_refs"][-1].update(captured_at_utc="2025-12-08T13:00:00Z"),
])
def test_validator_rejects_edited_tone_or_provenance(kb, matchup, edit):
    payload = query(kb, matchup[10])
    options = dict(season=SEASON, game_id=matchup[10], as_of_utc=CHECK_AT)
    storylines.validate(kb, payload, **options)
    edit(payload["candidates"][-1])
    with pytest.raises(InputError, match="does not match verified"):
        storylines.validate(kb, payload, **options)


def test_validator_rejects_duplicate_expiry_and_superseded_revision(kb, matchup):
    payload = query(kb, matchup[10])
    options = dict(season=SEASON, game_id=matchup[10])
    duplicate = deepcopy(payload)
    duplicate["candidates"].append(duplicate["candidates"][0])
    with pytest.raises(InputError, match="does not match verified"):
        storylines.validate(kb, duplicate, **options, as_of_utc=CHECK_AT)
    with pytest.raises(InputError, match="expired"):
        storylines.validate(kb, payload, **options, as_of_utc="2026-12-10T16:00:00Z")
    box(kb, matchup[8], player(), captured_at=CHECK_AT)
    with pytest.raises(InputError, match="matching KB revision"):
        storylines.validate(kb, payload, **options, as_of_utc=CHECK_AT)
    card, = query(kb, matchup[10], CHECK_AT)["candidates"]
    assert card["angle"] == "extra_time_rematch"


def test_disputed_result_interrupts_the_run_and_withholds_stat_cards(kb):
    ids = ingest(kb, [(6, 2, 1, "REG"), (7, 2, 1, "OT"), (8, 3, 0, "REG")])
    box(kb, ids[8], player(goals=3), captured_at="2026-12-08T20:00:00Z")
    assert [card["angle"] for card in query(kb, ids[10])["candidates"]] == ["hat_trick", "unbeaten_run"]
    report = grayjay(kb, sample_game(game_id=8000, game_date="2026-12-08",
                                    game_team_a_score=2, game_team_b_score=3),
                     source="independent.example", time=AS_OF)
    assert report["errors"] == []
    assert query(kb, ids[10])["candidates"] == []
    assert query(kb, ids[8])["candidates"] == []


def test_simultaneous_fixtures_interrupt_timeline(kb):
    ids = ingest(kb, [(6, 2, 1, "REG"), (7, 2, 1, "REG"), (8, 2, 1, "OT")])
    assert [card["angle"] for card in query(kb, ids[10])["candidates"]] == [
        "extra_time_rematch", "unbeaten_run",
    ]
    grayjay(kb, sample_game(game_id=80, game_date="2026-12-08"), time=AS_OF)
    assert query(kb, ids[10])["candidates"] == []


def test_scoreless_goalie_line_needs_a_confirmed_team_shutout(kb):
    ids = ingest(kb, [(8, 2, 1, "REG")])
    box(kb, ids[8], player(saves=17, goals_against=0), captured_at="2026-12-08T20:00:00Z")
    assert query(kb, ids[10])["candidates"] == []
    box(kb, ids[8], player(saves=30, goals_against=0), captured_at="2026-12-08T21:00:00Z")
    card, = query(kb, ids[10])["candidates"]
    assert (card["angle"], card["headline"]) == ("goalie_saves", "30 saves in the last game")


def test_stale_schedule_and_history_suppress_cards(kb):
    ids = ingest(kb, [(6, 2, 1, "OT"), (7, 1, 2, "SO")], upcoming=30)
    assert query(kb, ids[30])["candidates"][0]["angle"] == "series_split"
    assert query(kb, ids[30], "2026-12-16T19:00:00Z")["candidates"] == []
    fresh = sample_game(game_id=30, game_date="2026-12-30", game_locked=0)
    grayjay(kb, fresh, time="2027-04-09T19:00:00Z")
    postponed = dict(fresh, game_date="2027-04-10")
    grayjay(kb, postponed, time="2027-04-09T19:15:00Z")
    game = kb.games(season=SEASON)[-1]["id"]
    assert query(kb, game, "2027-04-09T20:00:00Z")["candidates"] == []


def test_cli_is_deterministic_and_read_only_with_legacy_schema(tmp_path):
    path = tmp_path / "legacy.sqlite"
    with sqlite3.connect(path) as db:
        db.executescript((FIXTURES / "schema_v1.sql").read_text())
    with KnowledgeBase(path, initialize=False) as old:
        old.import_catalog(json.loads(fixture("catalog")))
        ids = ingest(old, [(7, 1, 0, "OT")])
    before = path.read_bytes()
    command = [sys.executable, "-m", "minor_hockey_kb", "--db", str(path), "storylines",
               "--game", ids[10], "--season", SEASON, "--as-of", AS_OF]
    root = Path(__file__).resolve().parents[1]
    output = subprocess.check_output(command, cwd=root)
    assert output == subprocess.check_output(command, cwd=root)
    result = json.loads(output)
    assert (result["schema_version"], result["season"], result["game_id"], result["as_of_utc"]) == (
        1, SEASON, ids[10], "2026-12-09T20:00:00.000000+00:00",
    )
    card, = result["candidates"]
    assert card["headline"] == "Last meeting decided in overtime"
    assert path.read_bytes() == before

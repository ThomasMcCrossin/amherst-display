import json
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

from minor_hockey_kb import KnowledgeBase
from minor_hockey_kb.model import InputError

FIXTURES = Path(__file__).parent / "fixtures" / "minor_hockey_kb"
SEASON = "2026-27"
RAMBLERS = "cumberland-u13-aa-2026"
BEARCATS = "truro-u13-aa-2026"
LEAGUE = "league.example"
TOURNAMENT = "ccmhatournaments.grayjayleagues.com"


def fixture(name):
    return (FIXTURES / f"{name}.json").read_bytes()


@pytest.fixture
def kb(tmp_path):
    with KnowledgeBase(tmp_path / "hockey.sqlite") as store:
        store.import_catalog(json.loads(fixture("catalog")))
        yield store


def grayjay(kb, *rows, source=LEAGUE, time="2026-12-05T19:00:00Z"):
    return kb.ingest(
        json.dumps({"status": "success", "data": rows}).encode(),
        source=source, format="grayjay", season=SEASON, captured_at=time,
    )


def sample_game(**fields):
    return dict(json.loads(fixture("grayjay"))["data"][0], **fields)


def test_multisource_ingest_keeps_one_game_and_preserves_raw_capture(tmp_path):
    database = tmp_path / "hockey.sqlite"
    with KnowledgeBase(database) as kb:
        kb.import_catalog(json.loads(fixture("catalog")))
        kb.import_catalog(json.loads(fixture("catalog")))
        kb.ingest(fixture("ccmha"), source=LEAGUE, format="ccmha", season=SEASON)
        first = kb.ingest(fixture("bluenose"), source=TOURNAMENT, format="bluenose", season=SEASON)
        raw = fixture("grayjay")
        opts = dict(source=LEAGUE, format="grayjay", season=SEASON, captured_at="2026-12-05T19:00:00Z")
        new = kb.ingest(raw, **opts)
        assert first == {"capture": 2, "games": 1, "teams": 2, "errors": [], "replayed": False}
        assert kb.ingest(raw, **opts) == dict(new, replayed=True)

    with KnowledgeBase(database) as reopened:
        game, = reopened.games(season=SEASON)
        assert (game["start"], game["home"], game["away"], game["home_score"], game["away_score"]) == (
            "2026-12-05T16:00:00.000000+00:00", BEARCATS, RAMBLERS, 3, 4,
        )
        assert [(s["format"], s["tournament"]) for s in game["sources"]] == [
            ("grayjay", None), ("bluenose", "59th Bluenose Invitational"), ("ccmha", None),
        ]
        assert reopened.head_to_head(RAMBLERS, BEARCATS, season=SEASON)["played"] == 1
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT payload FROM captures ORDER BY id").fetchall() == [
            (fixture("ccmha"),), (fixture("bluenose"),), (raw,),
        ]


def test_standings_links_are_scoped_to_the_workspace(kb):
    kb.ingest(fixture("bluenose"), source=TOURNAMENT, format="bluenose", season=SEASON)
    row = sample_game(game_id=4001, team_a_id=301, team_b_id=302, team_a_name=None, team_b_name=None)
    assert grayjay(kb, row, source=TOURNAMENT)["games"] == 1
    assert grayjay(kb, row)["errors"][0]["error"] == "unknown team None (source ID '302') in U13-AA"
    game, = kb.games(season=SEASON)
    assert [row["format"] for row in game["sources"]] == ["grayjay"]


def test_aliases_fuzzy_scope_and_organization_roster(kb):
    assert kb.lookup_team("CCMHA — U13 AA Rámblers", season=SEASON, division="U13AA") == [
        {"id": RAMBLERS, "name": "Cumberland Ramblers", "organization": "cumberland", "similarity": 1.0},
    ]
    assert kb.lookup_team("Truro Bearcat", season=SEASON, division="U13-AA") == []
    assert kb.lookup_team("Truro Bearcat", season=SEASON, division="U13-AA", fuzzy=True)[0]["id"] == BEARCATS
    assert kb.organization_roster("CCMHA", season=SEASON) == [
        {"id": RAMBLERS, "name": "Cumberland Ramblers", "division": "U13-AA"},
        {"id": "cumberland-u18-a-2026", "name": "Cumberland Ramblers", "division": "U18-A"},
    ]
    assert kb.organization_roster("CCMHA", season="2025-26") == []


def test_head_to_head_counts_ties_ot_so_and_organization_history(kb):
    report = grayjay(
        kb,
        sample_game(decision="OT"),
        sample_game(game_id=912, game_start_time="15:00:00", goals_a=0, goals_b=2, decision="SO"),
        sample_game(game_id=913, game_date="2026-12-06", goals_a=3, goals_b=3),
        sample_game(game_id=914, league_name="U18-A", game_date="2026-12-07",
                    team_b_name="Truro Bearcats", team_a_id=201, team_b_id=202, goals_a=1, goals_b=0),
        sample_game(game_id=915, game_date="2026-12-08", game_locked=2, goals_a=3, goals_b=1),
    )
    assert report["errors"] == []
    expected = {
        "played": 3, "wins": 1, "losses": 1, "ties": 1, "ot_wins": 1, "ot_losses": 0,
        "so_wins": 0, "so_losses": 1, "goals_for": 7, "goals_against": 8, "conflicting_games": 0,
    }
    assert kb.head_to_head(RAMBLERS, BEARCATS, season=SEASON) == expected
    assert kb.head_to_head("cumberland", "truro", season=SEASON, organizations=True) == dict(
        expected, played=4, wins=2, goals_for=8,
    )
    reverse = kb.head_to_head(BEARCATS, RAMBLERS, season=SEASON)
    assert (reverse["ot_losses"], reverse["so_wins"], reverse["goals_for"]) == (1, 1, 8)


def test_missing_malformed_and_ambiguous_rows_cannot_bind_or_score(kb):
    kb.import_catalog({"teams": [{
        "id": "truro-second-u13", "season": SEASON, "division": "U13-AA",
        "organization": "truro", "name": "Second Bearcats", "aliases": ["Truro Bearcats"],
    }]})
    report = grayjay(
        kb,
        None,
        sample_game(game_id=1, game_team_a_score=""),
        sample_game(game_id=2, game_date="2026-11-01", game_start_time="01:30:00"),
        sample_game(game_id=3),
        sample_game(game_id=4, team_b_name="Second Bearcats", team_a_id=777, team_a_name="Unknown"),
        sample_game(game_id=5, team_b_name=None),
        sample_game(game_id=6, team_b_name="Second Bearcats"),
        sample_game(game_id=7, team_b_name=None, goals_a=4, goals_b=4, decision="SO"),
        {key: value for key, value in sample_game(game_id=8).items() if key != "game_locked"},
    )
    assert report["games"] == 1
    assert [error["row"] for error in report["errors"]] == [f"games[{i}]" for i in (0, 1, 2, 3, 4, 5, 7, 8)]
    assert [match["id"] for match in kb.lookup_team("Truro Bearcats", season=SEASON, division="U13-AA")] == [
        "truro-second-u13", BEARCATS,
    ]
    game, = kb.games(season=SEASON)
    assert (game["home"], game["home_score"], game["away_score"]) == ("truro-second-u13", 3, 4)


def test_pending_reschedule_corrections_and_source_conflicts(kb):
    assert grayjay(kb, sample_game(game_locked=0), time="2026-12-01T12:00:00Z")["games"] == 1
    assert grayjay(
        kb, sample_game(game_locked=0, game_start_time="14:00:00"), time="2026-12-02T12:00:00Z",
    )["games"] == 1
    assert [(g["status"], g["start"]) for g in kb.games(season=SEASON)] == [
        ("scheduled", "2026-12-05T18:00:00.000000+00:00"),
    ]
    assert grayjay(kb, sample_game(game_start_time="14:00:00"))["games"] == 1
    assert grayjay(
        kb, sample_game(game_start_time="14:00:00", goals_a=5), source="other.example",
    )["games"] == 1
    assert grayjay(
        kb, sample_game(game_start_time="14:00:00", game_locked=2), time="2026-12-05T19:05:00Z",
    )["games"] == 1
    result = kb.head_to_head(RAMBLERS, BEARCATS, season=SEASON)
    assert (result["played"], result["conflicting_games"]) == (0, 1)
    assert grayjay(
        kb, sample_game(game_start_time="14:00:00", goals_a=5), time="2026-12-05T19:10:00Z",
    )["games"] == 1
    result = kb.head_to_head(RAMBLERS, BEARCATS, season=SEASON)
    assert (result["played"], result["conflicting_games"], result["goals_for"]) == (1, 0, 5)


def test_equal_timestamp_keeps_one_claim_per_source_game(kb):
    assert grayjay(kb, sample_game(game_locked=0))["games"] == 1
    assert grayjay(kb, sample_game(game_locked=0, game_start_time="14:00:00"))["games"] == 1
    game, = kb.games(season=SEASON)
    assert (game["start"], game["status"]) == ("2026-12-05T18:00:00.000000+00:00", "scheduled")


def test_logo_resolution_checks_local_file_then_uses_source_or_organization(kb, tmp_path):
    url = "https://example.test/cumberland.png"
    assert kb.logo(team=RAMBLERS, asset_root=tmp_path) == dict(asset=url, source_url=url, organization="cumberland")
    logo = tmp_path / "cumberland.png"
    logo.touch()
    assert kb.logo(team=RAMBLERS, asset_root=tmp_path) == dict(
        asset=str(logo), source_url=url, organization="cumberland",
    )
    truro = "https://example.test/truro-u13.png"
    assert kb.logo(team=BEARCATS, asset_root=tmp_path) == dict(asset=truro, source_url=truro, team=BEARCATS)
    with pytest.raises(InputError, match="relative to the asset root"):
        kb.import_catalog({"organizations": [{"slug": "test", "name": "Test", "logo_path": "../outside.png"}]})


def test_cli_loads_and_queries_on_disk(tmp_path):
    command = [sys.executable, "-m", "minor_hockey_kb", "--db", str(tmp_path / "hockey.sqlite")]
    subprocess.run([*command, "catalog", str(FIXTURES / "catalog.json")], check=True, capture_output=True)
    subprocess.run([
        *command, "ingest", str(FIXTURES / "bluenose.json"), "--format", "bluenose",
        "--source", TOURNAMENT, "--season", SEASON,
    ], check=True, capture_output=True)
    result = subprocess.check_output([*command, "h2h", RAMBLERS, BEARCATS, "--season", SEASON])
    assert (json.loads(result)["played"], json.loads(result)["wins"]) == (1, 1)

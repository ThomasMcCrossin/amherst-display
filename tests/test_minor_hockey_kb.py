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


def link_fixture(first=911, second=4001, **fields):
    return {"game_links": [dict(
        id="confirmed-opener", season=SEASON, teams=[RAMBLERS, BEARCATS],
        sources={LEAGUE: first, TOURNAMENT: second}, **fields,
    )]}


def bluenose(kb, **fields):
    payload = json.loads(fixture("bluenose"))
    payload["games"][0].update(fields)
    return kb.ingest(json.dumps(payload).encode(), source=TOURNAMENT, format="bluenose", season=SEASON)


def test_seed_catalog_loads_twice_with_distinct_local_squads_and_verified_logo(tmp_path):
    root = Path(__file__).resolve().parents[1]
    seed = json.loads((root / "minor_hockey_kb/catalog/2026-27.json").read_bytes())
    database = tmp_path / "seed.sqlite"
    with KnowledgeBase(database) as kb:
        kb.import_catalog(seed)
        first = kb.export(season=SEASON)
        kb.import_catalog(seed)
        assert kb.export(season=SEASON) == first
        assert kb.lookup_team("CCMHA U13 AA Ramblers", season=SEASON, division="U13AA") == [
            {"id": RAMBLERS, "name": "Cumberland Ramblers", "organization": "cumberland", "similarity": 1.0},
        ]
        for squad in ("Leblanc", "Parrell"):
            match, = kb.lookup_team(f"Cumberland Ramblers - {squad}", season=SEASON, division="U9 INT")
            assert match["id"] == f"cumberland-u9-int-{squad.lower()}-2026"
        assert kb.lookup_team("Cumberland Ramblers", season=SEASON, division="U9-INT") == []
        assert kb.lookup_team("SCMHA U11 ELKS WHITE", season=SEASON, division="U11-C")[0]["id"] == (
            "scmha-u11-c-white-2026"
        )
        local_logo = root / "assets/logos/ccmha/cumberland-ramblers.png"
        assert kb.logo(team=RAMBLERS, asset_root=root)["asset"] == str(local_logo)
        assert first["logos"]["organizations"] == {
            "cumberland": {
                "asset_path": "assets/logos/ccmha/cumberland-ramblers.png",
                "source_url": "https://thomasmccrossin.github.io/amherst-display/assets/logos/ccmha/cumberland-ramblers.png",
            },
        }
        assert len(first["organizations"]) == 7 and len(first["teams"]) == 21
        assert len({team["division"] for team in first["teams"].values()}) == 9
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM team_aliases").fetchone() == (28,)
        assert db.execute("SELECT COUNT(*) FROM external_teams").fetchone() == (0,)
        assert db.execute("""
            SELECT COUNT(*) FROM (
                SELECT a.alias, t.division FROM team_aliases AS a JOIN teams AS t ON t.id = a.team
                GROUP BY a.alias, t.division HAVING COUNT(*) > 1
            )
        """).fetchone() == (0,)


def test_explicit_source_links_reconcile_a_date_move_already_on_disk(kb):
    assert bluenose(kb)["errors"] == []
    assert grayjay(kb, sample_game(game_date="2026-12-07", decision="OT"))["errors"] == []
    assert len(kb.games(season=SEASON)) == 2
    kb.import_catalog(link_fixture())
    game, = kb.games(season=SEASON)
    assert (game["start"], game["home"], game["away"], game["home_score"], game["away_score"]) == (
        "2026-12-07T16:00:00.000000+00:00", BEARCATS, RAMBLERS, 3, 4,
    )
    assert [(row["source"], row["external_id"]) for row in game["sources"]] == [
        (LEAGUE, "id:911"), (TOURNAMENT, "id:4001"),
    ]
    kb.import_catalog(link_fixture())
    assert kb.games(season=SEASON) == [game]
    assert grayjay(kb, sample_game(game_date="2026-12-07", game_start_time="13:30:00", decision="OT"),
                   time="2026-12-07T20:00:00Z")["errors"] == []
    moved, = kb.games(season=SEASON)
    assert (moved["id"], moved["start"]) == (game["id"], "2026-12-07T17:30:00.000000+00:00")
    assert kb.head_to_head(RAMBLERS, BEARCATS, season=SEASON)["played"] == 1


def test_verified_link_survives_doubleheader_without_merging_the_other_game(kb):
    kb.import_catalog(link_fixture())
    assert bluenose(kb)["errors"] == []
    assert grayjay(
        kb,
        sample_game(game_start_time="13:00:00"),
        sample_game(game_id=912, goals_a=0, goals_b=2),
    )["errors"] == []
    first, second = kb.games(season=SEASON)
    assert (first["start"], second["start"]) == (
        "2026-12-05T16:00:00.000000+00:00", "2026-12-05T17:00:00.000000+00:00",
    )
    assert [row["external_id"] for row in first["sources"]] == ["id:912"]
    assert [row["external_id"] for row in second["sources"]] == ["id:911", "id:4001"]
    result = kb.head_to_head(RAMBLERS, BEARCATS, season=SEASON)
    assert (result["played"], result["wins"], result["losses"]) == (2, 1, 1)


def test_unverified_cross_source_doubleheader_overlap_does_not_guess(kb):
    assert grayjay(
        kb, sample_game(), sample_game(game_id=912, game_start_time="14:00:00", goals_a=0, goals_b=2),
    )["errors"] == []
    assert bluenose(kb, start="2026-12-05T14:00:00-04:00")["errors"] == []
    games = kb.games(season=SEASON)
    assert {game["sources"][0]["external_id"] for game in games} == {"id:911", "id:912", "id:4001"}
    assert all(len(game["sources"]) == 1 for game in games)


def test_distinct_native_ids_at_same_slot_remain_distinct(kb):
    assert grayjay(kb, sample_game(), sample_game(game_id=912, goals_a=0, goals_b=2))["errors"] == []
    games = kb.games(season=SEASON)
    assert len({game["id"] for game in games}) == 2
    assert {tuple(row["external_id"] for row in game["sources"]) for game in games} == {
        ("id:911",), ("id:912",),
    }


def test_same_workspace_id_joins_raw_and_derived_views_at_different_times(kb):
    assert bluenose(kb, id=911)["errors"] == []
    assert grayjay(
        kb, sample_game(game_date="2026-12-07", team_a_id=301, team_b_id=302), source=TOURNAMENT,
    )["errors"] == []
    game, = kb.games(season=SEASON)
    assert (game["start"], game["home_score"], game["away_score"]) == (
        "2026-12-07T16:00:00.000000+00:00", 3, 4,
    )


def test_links_reject_conflicts_and_report_disputed_finals(kb):
    kb.import_catalog(link_fixture())
    duplicate = link_fixture()
    duplicate["game_links"][0]["id"] = "another-game"
    with pytest.raises(InputError, match="conflicts with an existing link"):
        kb.import_catalog(duplicate)
    with pytest.raises(InputError, match="at least two sources"):
        incomplete = link_fixture()
        incomplete["game_links"][0]["sources"] = {LEAGUE: 911}
        kb.import_catalog(incomplete)
    assert grayjay(kb, sample_game())["errors"] == []
    assert bluenose(kb, start="2026-12-07T16:00:00Z", home_score=5)["errors"] == []
    game, = kb.games(season=SEASON)
    assert (game["status"], game["home_score"], game["away_score"]) == ("conflict", None, None)
    result = kb.head_to_head(RAMBLERS, BEARCATS, season=SEASON)
    assert (result["played"], result["conflicting_games"]) == (0, 1)
    bad = grayjay(kb, sample_game(
        league_name="U18-A", team_b_name="Truro Bearcats", team_a_id=201, team_b_id=202,
    ))
    assert bad["games"] == 0
    assert "conflicts with its established matchup" in bad["errors"][0]["error"]


def test_catalog_cannot_link_an_existing_id_to_wrong_matchup(kb):
    assert grayjay(kb, sample_game())["errors"] == []
    wrong = link_fixture()
    wrong["game_links"][0]["teams"] = ["cumberland-u18-a-2026", "truro-u18-a-2026"]
    with pytest.raises(InputError, match="conflicts with linked teams"):
        kb.import_catalog(wrong)
    assert bluenose(kb, start="2026-12-07T16:00:00Z")["errors"] == []
    assert len(kb.games(season=SEASON)) == 2


def test_cli_export_is_read_only_and_counts_each_confirmed_game_once(tmp_path):
    database = tmp_path / "hockey.sqlite"
    command = [sys.executable, "-m", "minor_hockey_kb", "--db", str(database), "export", "--season", SEASON]
    missing = subprocess.run(command, capture_output=True)
    assert missing.returncode == 2
    assert b"unable to open database" in missing.stderr
    assert not database.exists()

    with KnowledgeBase(database) as kb:
        kb.import_catalog(json.loads(fixture("catalog")))
        kb.import_catalog(link_fixture())
        assert bluenose(kb, start="2026-12-04T16:00:00Z")["errors"] == []
        assert grayjay(
            kb,
            sample_game(decision="OT"),
            sample_game(game_id=912, game_date="2026-12-06", goals_a=0, goals_b=2, decision="SO"),
            sample_game(game_id=913, game_date="2026-12-07", goals_a=3, goals_b=3),
            sample_game(game_id=914, game_date="2026-12-08", game_locked=0),
            sample_game(game_id=915, game_date="2026-12-09"),
        )["errors"] == []
        assert grayjay(
            kb, sample_game(game_id=1000, game_date="2026-12-09", goals_a=5), source="other.example",
        )["errors"] == []

    before = database.read_bytes()
    output = subprocess.check_output(command)
    assert subprocess.check_output(command) == output
    assert database.read_bytes() == before
    result = json.loads(output)
    assert result["schema_version"] == 1 and result["season"] == SEASON
    assert result["organizations"]["cumberland"] == {
        "name": "Cumberland County Minor Hockey Association", "region": "Nova Scotia",
        "aliases": ["ccmha", "cumberland", "cumberland county minor hockey association"],
    }
    expected = dict(played=3, wins=1, losses=1, ties=1, ot_wins=1, ot_losses=0, so_wins=0, so_losses=1,
                    goals_for=7, goals_against=8, conflicting_games=1)
    assert result["teams"][RAMBLERS]["record"] == expected
    assert result["head_to_head"][RAMBLERS] == {BEARCATS: expected}
    assert result["head_to_head"][BEARCATS][RAMBLERS] == dict(
        expected, ot_wins=0, ot_losses=1, so_wins=1, so_losses=0, goals_for=8, goals_against=7,
    )
    assert result["head_to_head"]["cumberland-u18-a-2026"] == {}
    assert result["teams"]["cumberland-u18-a-2026"]["record"]["played"] == 0
    assert result["logos"]["teams"][BEARCATS] == {
        "asset_path": None, "source_url": "https://example.test/truro-u13.png",
    }


def test_phase_one_database_exports_before_link_tables_are_installed(tmp_path):
    database = tmp_path / "phase-one.sqlite"
    with sqlite3.connect(database) as db:
        db.executescript((FIXTURES / "schema_v1.sql").read_text())
    with KnowledgeBase(database, initialize=False) as kb:
        kb.import_catalog(json.loads(fixture("catalog")))
        assert bluenose(kb)["errors"] == []
        report = grayjay(kb, sample_game(game_date="2026-12-07", decision="OT"))
        assert report["errors"] == []
    with sqlite3.connect(database) as db:
        db.executescript("DROP TABLE source_game_links; DROP TABLE game_links;")
    before = database.read_bytes()
    with KnowledgeBase(database, read_only=True) as kb:
        assert kb.export(season=SEASON)["head_to_head"][RAMBLERS][BEARCATS]["played"] == 2
    assert database.read_bytes() == before
    with KnowledgeBase(database) as kb:
        kb.import_catalog(link_fixture())
        assert kb.export(season=SEASON)["head_to_head"][RAMBLERS][BEARCATS]["played"] == 1


def test_colliding_slot_cannot_join_an_already_linked_source_with_a_different_id(kb):
    kb.import_catalog(link_fixture())
    assert bluenose(kb)["errors"] == []
    assert grayjay(kb, sample_game(game_date="2026-12-07"))["errors"] == []
    assert bluenose(kb, id=4002, start="2026-12-07T16:00:00Z", home_score=2, away_score=3)["errors"] == []
    assert {frozenset(row["external_id"] for row in game["sources"]) for game in kb.games(season=SEASON)} == {
        frozenset(("id:911", "id:4001")), frozenset(("id:4002",)),
    }


def test_two_feeds_reporting_each_game_of_unlinked_doubleheader_do_not_double_count(kb):
    assert grayjay(
        kb, sample_game(), sample_game(game_id=912, game_start_time="14:00:00", goals_a=0, goals_b=2),
    )["errors"] == []
    assert bluenose(kb)["errors"] == []
    assert bluenose(kb, id=4002, start="2026-12-05T14:00:00-04:00", home_score=0, away_score=2)["errors"] == []
    games = kb.games(season=SEASON)
    assert len(games) == 4
    assert {game["status"] for game in games} == {"conflict"}
    record = kb.export(season=SEASON)["teams"][RAMBLERS]["record"]
    assert (record["played"], record["wins"], record["losses"]) == (0, 0, 0)

    links = link_fixture()
    second = link_fixture(912, 4002)["game_links"][0]
    links["game_links"].append(dict(second, id="confirmed-rematch"))
    kb.import_catalog(links)
    result = kb.head_to_head(RAMBLERS, BEARCATS, season=SEASON)
    assert (result["played"], result["wins"], result["losses"], result["conflicting_games"]) == (2, 1, 1, 0)


def test_newer_schedule_update_preserves_an_older_final(kb):
    first = grayjay(kb, sample_game(decision="OT"))
    correction = grayjay(
        kb, sample_game(game_date="2026-12-07", venue_name="Springhill", game_locked=0),
        time="2026-12-07T16:00:00Z",
    )
    assert correction["errors"] == []
    game, = kb.games(season=SEASON)
    assert (game["start"], game["venue"], game["status"], game["home_score"], game["away_score"], game["decision"]) == (
        "2026-12-07T16:00:00.000000+00:00", "Springhill", "final", 3, 4, "OT",
    )
    claim, = game["sources"]
    assert (claim["capture"], claim["schedule_capture"]) == (first["capture"], correction["capture"])


def test_verified_move_keeps_stale_doubleheader_report_disputed(kb):
    third = "third.example"
    links = link_fixture()
    second = link_fixture()["game_links"][0]
    links["game_links"].append(dict(second, id="confirmed-rematch", sources={TOURNAMENT: 4002, third: 9002}))
    kb.import_catalog(links)
    assert bluenose(kb)["errors"] == []
    assert bluenose(kb, id=4002, start="2026-12-05T14:00:00-04:00", home_score=0, away_score=2)["errors"] == []
    assert grayjay(kb, sample_game(game_date="2026-12-06"))["errors"] == []
    assert grayjay(
        kb, sample_game(game_id=9001),
        sample_game(game_id=9002, game_start_time="14:00:00", goals_a=0, goals_b=2), source=third,
    )["errors"] == []
    games = kb.games(season=SEASON)
    assert [(game["start"], game["status"], {row["external_id"] for row in game["sources"]}) for game in games] == [
        ("2026-12-05T16:00:00.000000+00:00", "conflict", {"id:9001"}),
        ("2026-12-05T18:00:00.000000+00:00", "final", {"id:4002", "id:9002"}),
        ("2026-12-06T16:00:00.000000+00:00", "final", {"id:911", "id:4001"}),
    ]
    record = kb.export(season=SEASON)["teams"][RAMBLERS]["record"]
    assert (record["played"], record["wins"], record["losses"], record["conflicting_games"]) == (2, 1, 1, 1)
    assert bluenose(kb, start="2026-12-06T16:00:00Z")["errors"] == []
    assert kb.games(season=SEASON)[0]["status"] == "conflict"
    assert kb.export(season=SEASON)["teams"][RAMBLERS]["record"] == record


def test_moved_game_keeps_original_days_distinct_source_ids_as_doubleheader_evidence(kb):
    kb.import_catalog(link_fixture())
    assert bluenose(kb)["errors"] == []
    assert grayjay(
        kb, sample_game(), sample_game(game_id=912, game_start_time="14:00:00"),
    )["errors"] == []
    assert grayjay(
        kb, sample_game(game_id=801, game_start_time="14:00:00"), source="third.example",
    )["errors"] == []
    assert [game["status"] for game in kb.games(season=SEASON)] == ["final", "conflict", "conflict"]

    assert grayjay(kb, sample_game(game_date="2026-12-06"), time="2026-12-06T20:00:00Z")["errors"] == []
    assert bluenose(kb, start="2026-12-06T16:00:00Z")["errors"] == []
    assert [game["status"] for game in kb.games(season=SEASON)] == ["conflict", "conflict", "final"]


def test_disputed_doubleheader_reports_stay_disputed_after_both_move(kb):
    assert grayjay(kb, sample_game(), sample_game(game_id=912, game_start_time="14:00:00"))["errors"] == []
    assert bluenose(kb)["errors"] == []
    assert {game["status"] for game in kb.games(season=SEASON)} == {"conflict"}
    assert grayjay(kb, sample_game(game_date="2026-12-06"), time="2026-12-06T20:00:00Z")["errors"] == []
    assert bluenose(kb, start="2026-12-07T16:00:00Z")["errors"] == []
    games = kb.games(season=SEASON)
    assert [game["start"] for game in games] == [
        "2026-12-05T18:00:00.000000+00:00",
        "2026-12-06T16:00:00.000000+00:00",
        "2026-12-07T16:00:00.000000+00:00",
    ]
    assert {game["status"] for game in games} == {"conflict"}
    assert kb.export(season=SEASON)["teams"][RAMBLERS]["record"]["played"] == 0


def test_cli_export_excludes_legacy_source_id_reused_for_different_matchups(tmp_path):
    database = tmp_path / "legacy.sqlite"
    with sqlite3.connect(database) as db:
        db.executescript((FIXTURES / "schema_v1.sql").read_text())
    with KnowledgeBase(database, initialize=False) as kb:
        kb.import_catalog(json.loads(fixture("catalog")))
        assert grayjay(
            kb, sample_game(), sample_game(game_id=913, game_start_time="14:00:00"),
            sample_game(game_id=914, league_name="U18-A", team_b_name="Truro Bearcats",
                        team_a_id=201, team_b_id=202),
        )["errors"] == []
    # Phase 1 accepted the same source ID for different teams across captures.
    # Reconstruct that schema and data without weakening the current importer.
    with sqlite3.connect(database) as db:
        db.executescript("""
            DROP TABLE source_game_links;
            DROP TABLE game_links;
            DROP INDEX observations_source_ref;
            INSERT INTO captures
                (source, season, format, captured_at, source_url, digest, payload, report)
            SELECT source, season, format, '2026-12-08T00:00:00.000000+00:00',
                source_url, digest, payload, report FROM captures WHERE id = 1;
            UPDATE game_observations SET capture = 2, external_id = 'id:911' WHERE external_id = 'id:914';
        """)
    original = database.read_bytes()
    output = subprocess.check_output([
        sys.executable, "-m", "minor_hockey_kb", "--db", str(database), "export", "--season", SEASON,
    ])
    assert database.read_bytes() == original
    teams = json.loads(output)["teams"]
    assert (teams[RAMBLERS]["record"]["played"], teams[RAMBLERS]["record"]["conflicting_games"]) == (1, 1)
    older_team = teams["cumberland-u18-a-2026"]["record"]
    assert (older_team["played"], older_team["conflicting_games"]) == (0, 1)

    with KnowledgeBase(database) as kb:
        assert grayjay(
            kb, sample_game(game_id=800, game_start_time="13:00:00"), source="third.example",
        )["errors"] == []
        record = kb.export(season=SEASON)["teams"][RAMBLERS]["record"]
    assert (record["played"], record["conflicting_games"]) == (0, 3)

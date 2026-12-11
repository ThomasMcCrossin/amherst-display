import json
import sqlite3

import pytest

from minor_hockey_kb import KnowledgeBase
from minor_hockey_kb.__main__ import main
from minor_hockey_kb.model import InputError

from test_minor_hockey_kb import BEARCATS, FIXTURES, LEAGUE, RAMBLERS, SEASON, fixture, grayjay, sample_game

CAPTURED = "2026-12-05T20:00:00Z"


def seeded(kb):
    kb.import_catalog(json.loads(fixture("catalog")))
    grayjay(kb, sample_game())
    return kb.games(season=SEASON)[0]["id"]


def box(kb, game, *players, season=SEASON, captured_at=CAPTURED):
    return kb.ingest_boxscore(
        json.dumps({"players": players}).encode(), format="normalized", source=LEAGUE,
        season=season, game=game, captured_at=captured_at,
    )


def player(id=1, name="Alex Example", *, team=RAMBLERS, **stats):
    return dict(id=id, name=name, team=team, **stats)


@pytest.mark.parametrize("version", [0, 1])
def test_upgrade_preserves_real_v1_data_and_keeps_legacy_export_read_only(tmp_path, version):
    path = tmp_path / "legacy.sqlite"
    with sqlite3.connect(path) as db:
        db.executescript((FIXTURES / "schema_v1.sql").read_text())
        db.execute(f"PRAGMA user_version = {version}")
    with KnowledgeBase(path, initialize=False) as old:
        game = seeded(old)
        before = old.export(season=SEASON)
        data = list(old.db.iterdump())
    original = path.read_bytes()
    with KnowledgeBase(path, read_only=True) as old:
        assert old.export(season=SEASON, leaders_limit=3, scoresight_limit=5) == {
            **before, "scoring_leaders": {}, "scoresight_events": [],
        }
    assert path.read_bytes() == original

    with KnowledgeBase(path) as kb:
        assert kb.db.execute("PRAGMA user_version").fetchone()[0] == 3
        assert set(data) <= set(kb.db.iterdump())
        assert kb.export(season=SEASON) == before
        assert kb.db.execute("PRAGMA foreign_key_check").fetchall() == []
    migrated = path.read_bytes()
    with KnowledgeBase(path) as kb:
        assert kb.games(season=SEASON)[0]["id"] == game
    assert path.read_bytes() == migrated

    with KnowledgeBase(path) as kb:
        assert box(kb, game, player(goals=1))["rows"] == 1
        leader, = kb.scoring_leaders(season=SEASON, team=RAMBLERS)
        assert (leader["name"], leader["games"], leader["points"]) == ("Alex Example", 1, 1)


def test_detail_write_migrates_legacy_schema_only_with_a_valid_capture(tmp_path):
    path = tmp_path / "deferred.sqlite"
    with sqlite3.connect(path) as db:
        db.executescript((FIXTURES / "schema_v1.sql").read_text())
    with KnowledgeBase(path, initialize=False) as kb:
        game = seeded(kb)
        before = path.read_bytes()
        with pytest.raises(InputError, match="points must equal"):
            box(kb, game, player(goals=1, points=7))
        assert path.read_bytes() == before
        assert kb.db.execute("PRAGMA user_version").fetchone()[0] == 0
        assert box(kb, game, player(goals=1))["rows"] == 1
        assert kb.db.execute("PRAGMA user_version").fetchone()[0] == 3
        assert kb.player_totals(1, source=LEAGUE)["goals"] == 1


def test_failed_migration_and_unknown_future_version_leave_database_untouched(tmp_path):
    path = tmp_path / "failed.sqlite"
    with sqlite3.connect(path) as db:
        db.executescript((FIXTURES / "schema_v1.sql").read_text())
        db.execute("CREATE TABLE scoresight_events (stray_column INTEGER)")
        db.execute("PRAGMA user_version = 1")
    before = path.read_bytes()
    with pytest.raises(sqlite3.OperationalError, match="scoresight_events already exists"):
        KnowledgeBase(path)
    assert path.read_bytes() == before
    with sqlite3.connect(path) as db:
        db.execute("PRAGMA user_version = 4")
    before = path.read_bytes()
    with pytest.raises(InputError, match="unsupported SQLite schema version 4"):
        KnowledgeBase(path)
    assert path.read_bytes() == before


def test_source_adapters_keep_workspace_identity_and_goalie_decisions(tmp_path):
    with KnowledgeBase(tmp_path / "kb.sqlite") as kb:
        game = seeded(kb)
        grayjay_capture = kb.ingest_boxscore(
            fixture("boxscore-grayjay"), format="grayjay", source=LEAGUE, season=SEASON, game=game,
        )
        assert grayjay_capture == {"capture": 2, "rows": 2, "game": game, "replayed": False}
        grayjay(kb, sample_game(game_id=912, game_date="2026-12-07"))
        other_game = kb.games(season=SEASON)[-1]["id"]
        catalog = json.loads(fixture("catalog"))
        catalog["game_links"] = [{
            "id": "fixture-with-hockeytech", "season": SEASON, "teams": [RAMBLERS, BEARCATS],
            "sources": {LEAGUE: 911, "hockeytech.example": 193},
        }]
        kb.import_catalog(catalog)
        linked_game = kb.games(season=SEASON)[0]["id"]
        with pytest.raises(InputError, match="does not match"):
            kb.ingest_boxscore(fixture("boxscore-hockeytech"), format="hockeytech",
                               source="hockeytech.example", season=SEASON, game=other_game)
        hockeytech_options = dict(format="hockeytech", source="hockeytech.example", season=SEASON)
        saved = kb.ingest_boxscore(fixture("boxscore-hockeytech"), game=linked_game, **hockeytech_options)
        left, = kb.scoring_leaders(season=SEASON, team=RAMBLERS)
        right, = kb.scoring_leaders(season=SEASON, team=BEARCATS)
        assert (left["name"], left["points"], left["pim"]) == ("Alex Example", 3, 2)
        assert (right["name"], right["points"], right["pim"]) == ("Casey Example", 3, 4)
        assert left["id"] != right["id"]  # The same external ID in different workspaces.
        totals = {
            row["name"]: kb.player_totals(row["id"])
            for row in kb.db.execute("SELECT id, name FROM players")
        }
        assert {name: (t["games"], t["saves"], t["goals_against"], t["wins"], t["losses"])
                for name, t in totals.items()} == {
            "Alex Example": (1, 0, 0, 0, 0), "Casey Example": (1, 0, 0, 0, 0),
            "Jordan Example": (1, 24, 4, 0, 1), "Morgan Example": (1, 26, 3, 1, 0),
        }
        assert kb.player_totals(72, season=SEASON, source="hockeytech.example")["saves"] == 26
        bad = json.loads(fixture("boxscore-grayjay"))
        bad["data"]["game_id"] = 999
        with pytest.raises(InputError, match="does not match"):
            kb.ingest_boxscore(json.dumps(bad).encode(), format="grayjay", source=LEAGUE,
                               season=SEASON, game=linked_game)
        assert kb.db.execute("SELECT payload FROM captures WHERE id = 2").fetchone()[0] == fixture("boxscore-grayjay")

        # Reassign the provider's verified fixture. Its line must drop out
        # until the replacement link exists, and a replay must still be a no-op.
        with kb.db:
            kb.db.execute("DELETE FROM source_game_links WHERE link = 'fixture-with-hockeytech'")
        assert kb.player_totals(72, source="hockeytech.example")["games"] == 0
        catalog["game_links"][0].update(id="fixture-corrected", sources={LEAGUE: 912, "hockeytech.example": 193})
        kb.import_catalog(catalog)
        moved = kb.games(season=SEASON)[-1]["id"]
        assert kb.player_totals(72, source="hockeytech.example")["saves"] == 26
        assert kb.ingest_boxscore(fixture("boxscore-hockeytech"), game=moved, **hockeytech_options) == dict(
            saved, game=moved, replayed=True,
        )
        catalog["game_links"][0].update(id="replacement", sources={LEAGUE: 911, "hockeytech.example": 194})
        kb.import_catalog(catalog)
        earlier = kb.games(season=SEASON)[0]["id"]
        second_boxscore = json.loads(fixture("boxscore-hockeytech"))
        second_boxscore["game_id"] = 194
        kb.ingest_boxscore(json.dumps(second_boxscore).encode(), game=earlier, **hockeytech_options)
        goalie = kb.player_totals(72, source="hockeytech.example")
        assert (goalie["games"], goalie["saves"]) == (2, 52)


def test_replay_corrections_ties_and_streaks(tmp_path):
    with KnowledgeBase(tmp_path / "kb.sqlite") as kb:
        game = seeded(kb)
        rows = (
            player(1, "Zoë Example", goals=2),
            player(2, "Anna Example", goals=2),
            player(3, "Bryn Example", goals=1, assists=1),
            player(4, "Away Example", team=BEARCATS, goals=3),
            player(5, "No Points", pim=2),
        )
        first = box(kb, game, *rows)
        assert box(kb, game, *rows) == dict(first, replayed=True)
        assert box(kb, game, *rows, captured_at="2026-12-05T21:00:00Z")["replayed"] is False
        assert [(l["name"], l["points"], l["games"]) for l in kb.scoring_leaders(season=SEASON, team=RAMBLERS)] == [
            ("Anna Example", 2, 1), ("Zoë Example", 2, 1), ("Bryn Example", 2, 1),
        ]
        person = kb.scoring_leaders(season=SEASON, team=RAMBLERS, limit=1)[0]["id"]
        box(kb, game, player(2, "Anna Example", goals=1), captured_at="2026-12-05T22:00:00Z")
        box(kb, game, player(2, "Stale Name", goals=5), captured_at="2026-12-05T19:00:00Z")
        for day, goals, assists in ((6, 1, 0), (7, 0, 0), (8, 0, 1)):
            grayjay(kb, sample_game(game_id=910 + day, game_date=f"2026-12-0{day}"))
            new_game = kb.games(season=SEASON)[-1]["id"]
            box(kb, new_game, player(2, "Anna Example", goals=goals, assists=assists))
        grayjay(kb, sample_game(game_id=930, game_date="2026-12-09", game_locked="0",
                                game_team_a_score=None, game_team_b_score=None))
        upcoming = kb.games(season=SEASON)[-1]["id"]
        assert kb.games(season=SEASON)[-1]["status"] == "scheduled"
        box(kb, upcoming, player(2, "Anna Example", goals=20))

        catalog = json.loads(fixture("catalog"))
        next_season = "2027-28"
        for team in catalog["teams"]:
            team["id"] += "-next"
            team["season"] = next_season
        kb.import_catalog(catalog)
        kb.ingest(fixture("grayjay"), source=LEAGUE, format="grayjay", season=next_season, captured_at=CAPTURED)
        next_game = kb.games(season=next_season)[0]["id"]
        box(kb, next_game, player(2, "Anna Example", team=RAMBLERS + "-next", goals=3), season=next_season)

        assert kb.player_totals(person, season=SEASON) == {
            "id": person, "name": "Anna Example", "source": LEAGUE, "external_id": "2",
            "games": 4, "goals": 2, "assists": 1, "points": 3, "pim": 0, "saves": 0,
            "goals_against": 0, "wins": 0, "losses": 0, "ties": 0, "ot_losses": 0, "so_losses": 0,
        }
        career = kb.player_totals(person)
        assert (career["games"], career["goals"], career["points"]) == (5, 5, 6)
        assert kb.player_streaks(person, season=SEASON) == {
            "goals": {"current": 0, "longest": 2},
            "assists": {"current": 1, "longest": 1},
            "points": {"current": 1, "longest": 2},
        }


@pytest.mark.parametrize("bad", [
    player(1), player(2, points=9), player(2, team="other-team"), player(2, goals=True),
    player(2, goals=2_147_483_647, assists=1),
])
def test_bad_player_rolls_back_entire_boxscore(tmp_path, bad):
    with KnowledgeBase(tmp_path / "kb.sqlite") as kb:
        game = seeded(kb)
        with pytest.raises(InputError):
            box(kb, game, player(goals=1), bad)
        assert kb.scoring_leaders(season=SEASON, team=RAMBLERS) == []
        assert kb.db.execute("SELECT count(*) FROM captures").fetchone()[0] == 1


def test_scoresight_period_basis_final_and_additive_export(tmp_path):
    with KnowledgeBase(tmp_path / "kb.sqlite") as kb:
        game = seeded(kb)
        old = kb.export(season=SEASON)

        def ingest(payload):
            return kb.ingest_scoresight(payload, season=SEASON, source="stadium-camera", game=game)

        raw = fixture("scoresight")
        report = ingest(raw)
        assert report == {"capture": 2, "rows": 3, "game": game, "replayed": False}
        assert ingest(raw) == dict(report, replayed=True)
        final = {
            "captured_at": "2026-12-05T18:00:00Z", "home_team": BEARCATS,
            "snapshot": {"status": "final", "period": 3, "clock": {"seconds": 0, "basis": "remaining"},
                         "home_score": 8, "away_score": 9},
            "events": [{"kind": "goal", "id": "goal-9", "observed_at": "2026-12-05T17:07:00Z",
                        "period": 2, "clock": {"seconds": 249, "basis": "elapsed"}, "team": BEARCATS}],
        }
        assert ingest(json.dumps(final).encode())["rows"] == 2
        assert kb.export(season=SEASON) == old
        events = kb.export(season=SEASON, scoresight_limit=4)["scoresight_events"]
        assert [(e["kind"], e["status"], e["period"], e["clock_seconds"], e["clock_basis"]) for e in events] == [
            ("clock", "final", 3, 0, "remaining"), ("clock", "live", 2, 249, "remaining"),
            ("penalty", None, 2, None, None), ("goal", None, 2, 249, "elapsed"),
        ]
        assert {event["game"] for event in events} == {game}
        assert events[0]["source"] == "stadium-camera"
        assert (events[0]["home_score"], events[0]["away_score"]) == (8, 9)
        assert (events[1]["home_score"], events[1]["away_score"], events[-1]["team"]) == (1, 2, BEARCATS)
        assert kb.export(season=SEASON, scoresight_limit=1)["scoresight_events"] == [events[0]]

        for invalid in (
            {"period": 0, "clock": {"seconds": "04:09", "basis": "remaining"}},
            {"clock": {"seconds": 4, "basis": "unknown"}},
            {"period": 1, "clock": {"seconds": "04:60", "basis": "elapsed"}},
        ):
            bad = json.loads(raw)
            bad["events"][0].update(invalid)
            with pytest.raises(InputError):
                ingest(json.dumps(bad).encode())
        assert kb.export(season=SEASON, scoresight_limit=4)["scoresight_events"] == events
        with pytest.raises(InputError, match="unknown or disputed game"):
            kb.ingest_scoresight(raw, season=SEASON, source="camera", game="no-such-game")


def test_details_follow_reschedule_and_verified_link(tmp_path):
    with KnowledgeBase(tmp_path / "kb.sqlite") as kb:
        original = seeded(kb)
        box(kb, original, player(goals=2))
        capture = kb.ingest_scoresight(fixture("scoresight"), season=SEASON, source="stadium-camera", game=original)
        grayjay(kb, sample_game(game_date="2026-12-06"), time="2026-12-06T19:00:00Z")
        rescheduled, = kb.games(season=SEASON)
        assert rescheduled["id"] != original
        assert box(kb, rescheduled["id"], player(goals=2))["replayed"] is True

        grayjay(kb, sample_game(game_id=801, game_date="2026-12-08"), source="other.example",
                time="2026-12-08T19:00:00Z")
        other = kb.games(season=SEASON)[-1]["id"]
        later_box = box(kb, other, player(goals=3), captured_at="2026-12-08T20:00:00Z")
        later_camera = kb.ingest_scoresight(
            fixture("scoresight"), season=SEASON, source="other-camera", game=other,
        )
        catalog = json.loads(fixture("catalog"))
        catalog["game_links"] = [{
            "id": "verified", "season": SEASON, "teams": [RAMBLERS, BEARCATS],
            "sources": {LEAGUE: 911, "other.example": 801},
        }]
        kb.import_catalog(catalog)
        linked, = kb.games(season=SEASON)
        assert linked["id"] not in (other, rescheduled["id"])
        leader, = kb.scoring_leaders(season=SEASON, team=RAMBLERS)
        assert (leader["games"], leader["goals"]) == (1, 3)
        assert box(kb, linked["id"], player(goals=3), captured_at="2026-12-08T20:00:00Z") == dict(
            later_box, game=linked["id"], replayed=True,
        )
        assert kb.ingest_scoresight(
            fixture("scoresight"), season=SEASON, source="other-camera", game=linked["id"],
        ) == dict(later_camera, game=linked["id"], replayed=True)
        assert kb.ingest_scoresight(
            fixture("scoresight"), season=SEASON, source="stadium-camera", game=linked["id"],
        ) == dict(capture, game=linked["id"], replayed=True)
        assert {e["game"] for e in kb.export(season=SEASON, scoresight_limit=10)["scoresight_events"]} == {linked["id"]}


def test_boxscores_follow_their_source_claim_if_link_is_removed(tmp_path):
    with KnowledgeBase(tmp_path / "kb.sqlite") as kb:
        first = seeded(kb)
        second_source = "other.example"
        grayjay(kb, sample_game(game_id=801, game_date="2026-12-08"), source=second_source,
                time="2026-12-08T19:00:00Z")
        second = kb.games(season=SEASON)[-1]["id"]
        catalog = json.loads(fixture("catalog"))
        catalog["game_links"] = [{
            "id": "verified", "season": SEASON, "teams": [RAMBLERS, BEARCATS],
            "sources": {LEAGUE: 911, second_source: 801},
        }]
        kb.import_catalog(catalog)
        linked, = kb.games(season=SEASON)
        payload = json.loads(fixture("boxscore-grayjay"))
        payload["data"]["game_id"] = 801
        raw = json.dumps(payload).encode()
        options = dict(format="grayjay", source=second_source, season=SEASON)
        original = kb.ingest_boxscore(raw, game=linked["id"], **options)
        normalized = json.dumps({"players": [player(73, "Normalized Player", goals=2)]}).encode()
        normalized_options = dict(options, format="normalized", captured_at=CAPTURED)
        original_normalized = kb.ingest_boxscore(normalized, game=linked["id"], **normalized_options)

        # Catalog loading is additive. Emulate an operator removing a bad link
        # in this disposable database so the two source claims separate again.
        with kb.db:
            kb.db.execute("DELETE FROM source_game_links WHERE link = 'verified'")
        assert [game["id"] for game in kb.games(season=SEASON)] == [first, second]
        with pytest.raises(InputError, match="does not match"):
            kb.ingest_boxscore(raw, game=first, **options)
        assert kb.ingest_boxscore(raw, game=second, **options) == dict(original, game=second, replayed=True)
        assert kb.ingest_boxscore(normalized, game=second, **normalized_options) == dict(
            original_normalized, game=second, replayed=True,
        )
        assert kb.player_totals(71, source=second_source)["games"] == 1
        assert kb.player_totals(73, source=second_source)["games"] == 1


def test_cli_offline_ingest_leaders_totals_streaks_and_snapshot(tmp_path, capsys):
    path = tmp_path / "kb.sqlite"
    with KnowledgeBase(path) as kb:
        game = seeded(kb)

    def cli(*args):
        assert main(["--db", str(path), *args]) == 0
        return json.loads(capsys.readouterr().out)

    fixed = ("--season", SEASON, "--game", game)
    report = cli("ingest-boxscore", str(FIXTURES / "boxscore-grayjay.json"),
                 "--format", "grayjay", "--source", LEAGUE, *fixed)
    assert (report["game"], report["rows"]) == (game, 2)
    assert cli("ingest-scoresight", str(FIXTURES / "scoresight.json"), "--source", "camera", *fixed)["rows"] == 3
    before = path.read_bytes()
    leader, = cli("scoring-leaders", "--team", RAMBLERS, "--season", SEASON)
    assert leader["name"] == "Alex Example"
    assert cli("player-totals", leader["id"])["points"] == 3
    assert cli("player-totals", "72", "--source", LEAGUE)["saves"] == 24
    assert cli("player-streaks", leader["id"], "--season", SEASON)["points"] == {"current": 1, "longest": 1}
    default = cli("export", "--season", SEASON)
    extended = cli("export", "--season", SEASON, "--leaders-limit", "1", "--scoresight-limit", "1")
    assert extended.pop("scoring_leaders") == {RAMBLERS: [leader]}
    assert [e["game"] for e in extended.pop("scoresight_events")] == [game]
    assert extended == default
    assert path.read_bytes() == before

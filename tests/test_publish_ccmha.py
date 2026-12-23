"""Minor hockey games file, built from a saved snapshot and pushed to a throwaway repository."""

import importlib.util
import json
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location(
    "publish_ccmha", Path(__file__).resolve().parents[1] / "scripts/publish_ccmha.py")
ccmha = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ccmha)

NOW = datetime(2027, 1, 2, 11, 20, tzinfo=timezone.utc)
OLD = json.dumps({"generated_at": "2027-01-01T06:30:00.000Z", "timezone": "America/Halifax", "games": []}) + "\n"


def game(day="2027-01-02", clock="12:00:00", **changes):
    return {"feed": "grayjay_ccmha_main", "league_name": "U15-AA ", "team_a_name": " Visitors", "team_b_name": "Hosts",
            "venue_name": "Amherst Stadium", "day": day, "starts_at": f"{day}T{clock}-04:00",
            "ends_at": f"{day}T13:30:00-04:00", **changes}


def snapshot(*games, **changes):
    return {"schema": "grayjay_snapshot/v1", "captured_at": "2027-01-02T06:12:00-04:00", "window_end": "2027-01-23",
            "complete": {"grayjay_ccmha_main": True}, "games": list(games), **changes}


def test_file_shape_with_the_second_listed_team_at_home():
    assert ccmha.build(snapshot(game()), NOW) == {
        "generated_at": "2027-01-02T10:12:00.000Z", "timezone": "America/Halifax",
        "games": [{"league": "U15-AA", "home_team": "Hosts", "away_team": "Visitors",
                   "start": "2027-01-02T12:00:00-04:00", "end": "2027-01-02T13:30:00-04:00",
                   "location": "Amherst Stadium", "source": "ccmha"}]}


def test_only_stadium_games_with_a_time_in_the_next_week_in_start_order():
    built = ccmha.build(snapshot(
        game("2027-01-09", league_name="last day"), game("2027-01-10", league_name="too late"),
        game("2027-01-01", league_name="yesterday"), game(league_name="elsewhere", venue_name="Springhill"),
        game(league_name="no time", starts_at=None), game(league_name="no team", team_b_name=None),
        game(league_name="tournament", feed="grayjay_ccmhatournaments_main"),
        game(clock="07:45:00", league_name="first")), NOW)
    assert [g["league"] for g in built["games"]] == ["first", "last day"]


def test_the_day_is_the_halifax_day():
    late = datetime(2027, 1, 3, 2, 0, tzinfo=timezone.utc)  # still January 2 in Halifax
    assert len(ccmha.build(snapshot(game()), late)["games"]) == 1


@pytest.mark.parametrize("changes", [
    {"schema": "grayjay_snapshot/v2"}, {"complete": {"grayjay_ccmha_main": False}}, {"complete": {}},
    {"captured_at": "2026-12-31T18:00:00-04:00"}, {"window_end": "2027-01-09"}])
def test_a_bad_or_old_snapshot_is_refused(changes):
    with pytest.raises(ccmha.Refused):
        ccmha.build(snapshot(game(), **changes), NOW)


def git(folder, *args):
    return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args],
                          cwd=folder, check=True, text=True, stdout=subprocess.PIPE).stdout


@pytest.fixture
def origin(tmp_path):
    bare, work = tmp_path / "origin.git", tmp_path / "work"
    git(tmp_path, "init", "-q", "--bare", "--initial-branch=main", str(bare))
    git(bare, "config", "uploadpack.allowFilter", "true")
    git(tmp_path, "init", "-q", "--initial-branch=main", str(work))
    (work / "ccmha_games.json").write_text(OLD)
    (work / "assets").mkdir()
    (work / "assets/logo.txt").write_text("logo")
    git(work, "add", ".")
    git(work, "commit", "-qm", "start")
    git(work, "remote", "add", "origin", f"file://{bare}")
    git(work, "push", "-q", "origin", "main")
    return bare


def test_publishes_one_file_once(origin):
    payload = ccmha.build(snapshot(game()), NOW)
    assert ccmha.publish(payload, f"file://{origin}") == "published"
    assert json.loads(git(origin, "show", "main:ccmha_games.json")) == payload
    assert git(origin, "diff", "--name-only", "main~1", "main").split() == ["ccmha_games.json"]
    assert "[skip ci]" in git(origin, "log", "-1", "--format=%s", "main")
    assert ccmha.publish(payload, f"file://{origin}") == "unchanged"
    assert git(origin, "rev-list", "--count", "main").strip() == "2"


def test_newer_file_online_is_kept(origin):
    old = ccmha.build(snapshot(game(), captured_at="2026-12-31T20:00:00-04:00"), NOW - timedelta(days=1))
    assert ccmha.publish(old, f"file://{origin}") == "newer_online"
    assert git(origin, "show", "main:ccmha_games.json") == OLD


def test_another_push_in_between_is_kept(origin, tmp_path, monkeypatch):
    work, real, raced = tmp_path / "work", ccmha._git, []

    def race(folder, *args, **kwargs):
        if args[0] == "push" and not raced:
            raced.append(True)
            (work / "other.txt").write_text("other")
            git(work, "add", ".")
            git(work, "commit", "-qm", "other")
            git(work, "push", "-q", "origin", "main")
        return real(folder, *args, **kwargs)

    monkeypatch.setattr(ccmha, "_git", race)
    assert ccmha.publish(ccmha.build(snapshot(game()), NOW), f"file://{origin}") == "published"
    assert git(origin, "show", "main:other.txt") == "other"
    assert json.loads(git(origin, "show", "main:ccmha_games.json"))["games"]

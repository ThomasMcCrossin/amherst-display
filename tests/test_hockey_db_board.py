"""Rink board readings: collected from a synthetic ScoreSight log, then loaded into the database."""
import json
from dataclasses import fields
from datetime import datetime, timezone

from hockey_db.archive import Archive
from hockey_db.config import Origins
from hockey_db.sources import board
from hockey_db.store import Db

T0 = 1_797_000_000


def origins(tmp_path):
    return Origins(**{f.name: tmp_path / "nowhere" / f.name for f in fields(Origins)}
                   | {"readings": tmp_path / "verify.jsonl"})


def line(step, home, away, clock, period=1, running=False, game="grayjay:1"):
    """One log line, ``step`` readings of 10 s after the start."""
    at = datetime.fromtimestamp(T0 + 10 * step, tz=timezone.utc).isoformat()
    ss = {"period": period, "home": home, "away": away, "clock": clock, "running": running}
    return json.dumps({"at": at, "ss": ss, "gj": None, "accuracy": {"game": game}}) + "\n"


def game_log(scores, game="grayjay:1", period=1):
    """The board standing at 15:00, then one reading per score with the clock running."""
    lines = [line(0, 0, 0, "15:00", game=game, period=period), line(1, 0, 0, "15:00", game=game, period=period)]
    for n, (home, away) in enumerate(scores):
        left = 890 - 10 * n
        lines.append(line(n + 2, home, away, f"{left // 60}:{left % 60:02d}", period, True, game))
    return "".join(lines)


def database(tmp_path, final=(None, None), game="ccmha:1"):
    b = Db(tmp_path / "x.sqlite")
    b.put("organizations", slug="club", name="Club")
    for team in ("home", "away"):
        b.put("teams", id=team, season="2026-27", division="U11", organization="club", name=team)
    b.put("games", id=game, season="2026-27", league="U11", **{"class": "regular"}, home="home", away="away",
          status="scheduled" if final[0] is None else "final", home_score=final[0], away_score=final[1])
    return b


def official(b, ident, team, clock, direction="down", game="ccmha:1"):
    b.put("events", id=ident, game=game, kind="goal", team=team, period=1, clock_s=clock, clock_dir=direction,
          source="ccmha")


def rows(b, sql):
    return [tuple(r) for r in b.db.execute(sql)]


def collect(tmp_path, text):
    (tmp_path / "verify.jsonl").write_text(text)
    archive = Archive(tmp_path / "sources")
    return archive, board.collect(archive, origins(tmp_path))


def load(tmp_path, scores, final=(None, None), events=()):
    archive, _ = collect(tmp_path, game_log(scores))
    b = database(tmp_path, final)
    for event in events:
        official(b, *event)
    board.load(b, archive)
    return b


SIGHTINGS = "SELECT side, nth, at - 1797000000, clock_s, elapsed_s, event FROM sightings ORDER BY at, side, nth"


def test_board_only_game_makes_goals_clock_runs_and_periods(tmp_path):
    b = load(tmp_path, [(0, 0), (1, 0), (1, 0), (1, 0)])
    assert rows(b, SIGHTINGS) == [("home", 1, 30, 880, 20, "ccmha:1:goal:board-home-1")]
    assert rows(b, "SELECT id, team, clock_s, clock_dir, elapsed_s, source FROM events") == [
        ("ccmha:1:goal:board-home-1", "home", 880, "down", 20, "board")]
    assert rows(b, "SELECT period_s, period_s_from, detail FROM games") == [(900, "rink board", "board")]
    assert rows(b, "SELECT running, at_start - 1797000000, at_end - 1797000000, clock_start, clock_end "
                   "FROM clock_runs ORDER BY seq") == [(0, 0, 10, 900, 900), (1, 10, 50, 900, 860)]
    assert rows(b, "SELECT game, period FROM periods") == [("ccmha:1", 1)]
    assert rows(b, "SELECT path, captured_at - 1797000000 FROM source_files") == [("board/ccmha-1.json", 50)]


def test_one_reading_flicker_is_ignored(tmp_path):
    b = load(tmp_path, [(0, 0), (1, 0), (0, 0), (0, 0), (0, 1), (0, 0)])
    assert rows(b, SIGHTINGS) == []


def test_seven_read_as_one_is_ignored(tmp_path):
    climb = [(n, 0) for n in range(1, 8) for _ in range(3)]
    b = load(tmp_path, climb + [(1, 0)] * 4 + [(7, 0)] * 3)
    assert rows(b, "SELECT side, COUNT(*) FROM sightings GROUP BY side") == [("home", 7)]


def test_goal_taken_back_is_removed(tmp_path):
    b = load(tmp_path, [(1, 0)] * 3 + [(2, 0)] * 3 + [(1, 0)] * 3)
    assert rows(b, "SELECT side, nth FROM sightings") == [("home", 1)]


def test_teams_on_the_wrong_side_of_the_board_are_swapped(tmp_path):
    b = load(tmp_path, [(1, 0)] * 3 + [(2, 0)] * 3, final=(0, 2))
    assert rows(b, "SELECT side, nth FROM sightings ORDER BY nth") == [("away", 1), ("away", 2)]
    assert rows(b, "SELECT DISTINCT team FROM events") == [("away",)]


def test_published_goals_are_matched_not_duplicated(tmp_path):
    # Seen at 14:50 and 14:20. One source counts down, the other up; the third goal is over 60 s away.
    events = [("down", "home", 892), ("up", "away", 45, "up"), ("far", "home", 500)]
    b = load(tmp_path, [(1, 0)] * 3 + [(1, 1)] * 3 + [(2, 1)] * 3, final=(2, 1), events=events)
    assert [(r[0], r[1], r[-1]) for r in rows(b, SIGHTINGS)] == [
        ("home", 1, "down"), ("away", 1, "up"), ("home", 2, None)]
    assert rows(b, "SELECT id, elapsed_s FROM events ORDER BY id") == [("down", 8), ("far", 400), ("up", None)]
    assert rows(b, "SELECT detail FROM games") == [("none",)]


def test_unknown_period_length_leaves_times_empty(tmp_path):
    archive, _ = collect(tmp_path, "".join(line(n, 1, 0, f"8:{50 - 10 * n}", running=True) for n in range(3)))
    b = database(tmp_path)
    official(b, "up", "home", 100, "up")
    board.load(b, archive)
    assert rows(b, "SELECT side, elapsed_s, event FROM sightings") == [("home", None, None)]
    assert rows(b, "SELECT period_s FROM games") == [(None,)]


def test_board_cleared_for_the_next_game_is_cut_off(tmp_path):
    b = load(tmp_path, [(1, 0)] * 8 + [(0, 0)] * 3 + [(0, 1)] * 3)   # the game outlasts what follows it
    assert rows(b, "SELECT side, nth FROM sightings") == [("home", 1)]


def test_bad_lines_are_counted_and_a_half_written_last_line_is_not(tmp_path):
    idle = '{"at": "x", "ss": {}, "accuracy": {"game": null}}\n'
    text = idle + "not json\n" + line(0, 0, 0, "15:00") + line(1, 0, 0, "bad") + line(2, 0, 0, "15:00")[:40]
    _, done = collect(tmp_path, text)
    assert done == {"games": 1, "new_readings": 1, "bad_lines": 2}


def test_game_ids_from_each_kind_of_listing(tmp_path):
    listed = json.loads(line(1, 0, 0, "37.2", game=None)) | {"gj": {"id": 7}}
    text = line(0, 0, 0, "20:00", game="2026-2027:42") + json.dumps(listed) + "\n"
    archive, _ = collect(tmp_path, text)
    assert [archive.read_json(archive.name(p)) for p in archive.files("board/*.json")] == [
        {"game": "ccmhat:7", "readings": [[T0 + 10, 1, 0, 0, 37, 0]]},
        {"game": "mhl:42", "readings": [[T0, 1, 0, 0, 1200, 0]]}]


def test_readings_survive_log_rotation_and_a_second_collect_changes_nothing(tmp_path):
    archive, _ = collect(tmp_path, line(0, 0, 0, "15:00") + line(1, 0, 0, "14:50"))
    archive, done = collect(tmp_path, line(1, 0, 0, "14:50") + line(2, 0, 0, "14:40"))
    assert done["new_readings"] == 1
    saved = (tmp_path / "sources/board/ccmha-1.json").read_bytes()
    assert [r[0] - T0 for r in json.loads(saved)["readings"]] == [0, 10, 20]
    assert board.collect(archive, origins(tmp_path))["new_readings"] == 0
    assert (tmp_path / "sources/board/ccmha-1.json").read_bytes() == saved


def test_missing_log_and_unknown_game(tmp_path):
    assert board.collect(Archive(tmp_path / "sources"), origins(tmp_path)) == {"failed": "no readings log"}
    archive, _ = collect(tmp_path, game_log([(1, 0)] * 3, game="grayjay:999"))
    b = database(tmp_path)
    board.load(b, archive)
    assert rows(b, "SELECT COUNT(*) FROM source_files") == [(0,)]


def test_readings_follow_a_listing_that_a_person_said_is_another_game(tmp_path):
    archive, _ = collect(tmp_path, game_log([(1, 0)] * 3, game="grayjay:77"))
    b = database(tmp_path)
    b.ref("ccmha", 77, "ccmha:1")
    board.load(b, archive)
    assert [r[-1] for r in rows(b, SIGHTINGS)] == ["ccmha:1:goal:board-home-1"]


def test_next_seasons_junior_games_are_known_too(tmp_path):
    archive, said = collect(tmp_path, game_log([(1, 0)] * 3, game="2027-2028:5900"))
    assert said["bad_lines"] == 0 and [archive.name(p) for p in archive.files("board/*")] == ["board/mhl-5900.json"]


def test_the_end_of_a_late_game_filed_under_the_next_one_is_dropped(tmp_path):
    late = "".join(line(n, 2, 0, "0:30", period=3) for n in range(4))
    cleared = "".join(line(n, 0, 0, "15:00") for n in range(4, 8))
    played = "".join(line(n, 0, 1, f"13:{59 - n:02d}", running=True) for n in range(8, 14))
    archive, _ = collect(tmp_path, late + cleared + played)
    b = database(tmp_path)
    board.load(b, archive)
    assert rows(b, "SELECT side, nth, period FROM sightings") == [("away", 1, 1)]
    assert rows(b, "SELECT DISTINCT period FROM clock_runs") == [(1,)]


def test_both_listings_of_a_joined_game_are_read(tmp_path):
    first = "".join(line(n, 1 if n else 0, 0, "15:00") for n in range(4))
    second = "".join(line(n, 1, 1, "15:00", game="grayjay:77") for n in range(4, 7))
    archive, _ = collect(tmp_path, first + second)
    b = database(tmp_path)
    b.ref("ccmha", 77, "ccmha:1")
    board.load(b, archive)
    assert rows(b, "SELECT side, nth FROM sightings ORDER BY at") == [("home", 1), ("away", 1)]
    assert rows(b, "SELECT path FROM source_files ORDER BY path") == [
        ("board/ccmha-1.json",), ("board/ccmha-77.json",)]


def test_an_idle_board_after_the_game_does_not_replace_it(tmp_path):
    idle = "".join(line(40 + n, 0, 0, "15:00") for n in range(200))
    archive, _ = collect(tmp_path, game_log([(1, 0)] * 6 + [(1, 1)] * 6) + idle)
    b = database(tmp_path)
    board.load(b, archive)
    assert [r[0] for r in rows(b, SIGHTINGS)] == ["home", "away"]


def test_readings_hours_after_the_scheduled_start_are_another_games(tmp_path):
    later = "".join(line(1500 + n, 0, 1, f"{(890 - 10 * n) // 60}:{(890 - 10 * n) % 60:02d}", running=True)
                    for n in range(30))
    archive, _ = collect(tmp_path, game_log([(1, 0)] * 4) + later)
    b = database(tmp_path)
    b.db.execute("UPDATE games SET starts_at = ?", (T0,))
    board.load(b, archive)
    assert [r[:2] for r in rows(b, SIGHTINGS)] == [("home", 1)]

import argparse
import contextlib
import json
import sys
from types import SimpleNamespace

import pytest

from hockey_db.archive import Archive
from hockey_db.sources import decisions
from hockey_db.store import Db


def game(db, ref):
    for team in ("a", "b"):
        db.team("mhl", "2026-27", team, team)
    db.put("games", ("id",), id=f"mhl:{ref}", season="2026-27", league="MHL", **{"class": "regular"},
           home="mhl-2026-27-a", away="mhl-2026-27-b", status="scheduled")
    db.ref("mhl", ref, f"mhl:{ref}")


def played(db, ref, person):
    db.put("appearances", game=f"mhl:{ref}", person=person, goals=0, assists=0, pim=0)


def lines(tmp_path, *rows):
    archive = Archive(tmp_path / "sources")
    for row in rows:
        decisions.append(archive, row)
    return archive


SAME_PERSON = {"what": "same_person", "keep": ["mhl", "1"], "same_as": ["grayjay", "2"], "by": "tester", "at": 1}


def test_same_game_is_read_before_the_games(tmp_path):
    archive = lines(tmp_path, {"what": "same_game", "source": "ccmha", "id": "5", "game": "mhl:1"})
    db = Db(tmp_path / "x.sqlite")
    with db.db:
        decisions.load_games(db, archive)
        assert db.elsewhere("ccmha", "5") == "mhl:1"
        game(db, "1")
        decisions.load(db, archive)
    assert db.one("SELECT game FROM game_refs WHERE source = 'ccmha'") == "mhl:1"


def test_same_game_naming_no_game_is_an_error(tmp_path):
    archive = lines(tmp_path, {"what": "same_game", "source": "ccmha", "id": "5", "game": "mhl:9"})
    db = Db(tmp_path / "x.sqlite")
    with pytest.raises(ValueError, match="a same-game decision names a game that is not in the data"):
        with db.db:
            decisions.load_games(db, archive)
            decisions.load(db, archive)


def test_same_person_joins_and_ignores_unknown_or_repeated(tmp_path):
    unknown = {**SAME_PERSON, "same_as": ["grayjay", "404"]}
    archive = lines(tmp_path, unknown, SAME_PERSON, SAME_PERSON)
    db = Db(tmp_path / "x.sqlite")
    game(db, "1")
    keep, drop = db.person("mhl", "1", "Player One"), db.person("grayjay", "2", "Player One")
    played(db, "1", drop)
    decisions.load(db, archive)
    assert [tuple(r) for r in db.db.execute("SELECT id, name FROM people")] == [(keep, "Player One")]
    assert db.one("SELECT person FROM appearances") == keep
    assert db.one("SELECT confirmed_by FROM person_ids WHERE source = 'grayjay'") == "tester"


def test_two_who_played_one_game_are_not_one_person(tmp_path):
    archive = lines(tmp_path, SAME_PERSON)
    db = Db(tmp_path / "x.sqlite")
    game(db, "1")
    for source, ref in (("mhl", "1"), ("grayjay", "2")):
        played(db, "1", db.person(source, ref, "Player One"))
    with pytest.raises(ValueError) as error:
        decisions.load(db, archive)
    assert str(error.value).endswith("mhl:1 and grayjay:2")
    assert "Player" not in str(error.value)


def decide(monkeypatch, tmp_path, *argv):
    fake = SimpleNamespace(only_writer=lambda root: contextlib.nullcontext())
    monkeypatch.setitem(sys.modules, "hockey_db.build", fake)
    parser = argparse.ArgumentParser()
    decisions.add_commands(parser.add_subparsers(dest="command"))
    args = parser.parse_args(["decide", *argv, "--by", "tester"])
    return args.run(args, tmp_path, Archive(tmp_path / "sources"))


def test_decide_checks_the_live_database_then_appends(monkeypatch, tmp_path):
    db = Db(tmp_path / "hockey.sqlite")
    with db.db:
        game(db, "1")
        game(db, "2")
        for source, ref in (("mhl", "1"), ("grayjay", "2")):
            played(db, "1", db.person(source, ref, "Player One"))
    db.db.close()

    def run(*argv):
        return decide(monkeypatch, tmp_path, *argv)

    assert run("same-game", "--source", "mhl", "--id", "2", "--game", "mhl:9")["status"] == "refused"
    assert run("same-person", "--keep", "mhl:1", "--same-as", "grayjay:2")["status"] == "refused"
    assert run("stream", "--status", "found", "--venue", "Rink")["status"] == "refused"
    assert run("stream", "--status", "unknown", "--club", "nowhere")["status"] == "refused"
    assert run("same-game", "--source", "mhl", "--id", "2", "--game", "mhl:1") == {"status": "ok", "line": 1}
    assert run("stream", "--status", "none_found", "--venue", "Rink") == {"status": "ok", "line": 2}

    first, second = [json.loads(x) for x in (tmp_path / "sources" / decisions.NAME).read_text().splitlines()]
    assert (first["what"], first["source"], first["id"], first["game"], first["by"]) == (
        "same_game", "mhl", "2", "mhl:1", "tester")
    db = Db(tmp_path / "x.sqlite")
    game(db, "1")
    decisions.load(db, Archive(tmp_path / "sources"))
    lead = db.db.execute("SELECT venue, status, checked_at FROM stream_leads").fetchone()
    assert tuple(lead) == ("Rink", "none_found", second["checked_at"])

"""What a person decided: same game, same player, where the stream is. One JSON object a line, oldest first."""

from __future__ import annotations

import argparse
import contextlib
import json
import sqlite3
import time
from pathlib import Path
from urllib.parse import urlparse

NAME = "decisions/decisions.jsonl"
STATUSES = ("found", "none_found", "refused", "unknown")
PLATFORMS = ("youtube", "facebook", "livebarn", "hudl", "club_site", "other")
VIDEO_KINDS = ("live", "recorded", "channel")
VIDEO_ACCESS = ("public", "login", "paywall")
VIDEO_CONFIDENCE = ("confirmed", "likely", "possible")
SHARED_GAME = "SELECT 1 FROM appearances a JOIN appearances b USING (game) WHERE a.person = ? AND b.person = ?"
PERSON = "SELECT person FROM person_ids WHERE source = ? AND external_id = ?"


def read(archive) -> list[dict]:
    """Every decision, in the order it was made."""
    rows = []
    for path in archive.files(NAME):
        for n, line in enumerate(path.read_text(encoding="utf-8").split("\n"), 1):
            if line.strip():
                try:
                    rows.append(json.loads(line))
                except ValueError:
                    raise ValueError(f"decisions line {n} is not valid JSON") from None
    return rows


def append(archive, row: dict) -> int:
    """Add one decision and return its line number."""
    path = archive.folder / NAME
    old = path.read_bytes() if path.exists() else b""
    if old and not old.endswith(b"\n"):
        old += b"\n"
    data = old + (json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n").encode()
    archive.put(NAME, data)
    return data.count(b"\n")


def same_games(rows: list[dict]) -> dict[tuple[str, str], str]:
    """The game each moved listing really is: its last decision, followed on through later moves.

    A listing last decided to be its own game is left out. A loop raises ValueError."""
    last = {(x["source"], x["id"]): x["game"] for x in rows if x["what"] == "same_game"}
    moved = {}
    for (source, ref), game in last.items():
        own = f"{source}:{ref}"
        if game == own:
            continue
        passed = {own}
        while True:
            if game in passed:
                raise ValueError("same-game decisions go round in a loop")
            passed.add(game)
            onward = last.get(tuple(game.split(":", 1)), game)
            if onward == game:
                break
            game = onward
        moved[(source, ref)] = game
    return moved


def load_games(db, archive) -> None:
    """Same-game choices, written before the games so that each source skips the listing."""
    for (source, ref), game in same_games(read(archive)).items():
        # The game is not there yet. The pragma only holds inside a transaction.
        if not db.db.in_transaction:
            db.db.execute("BEGIN")
        db.db.execute("PRAGMA defer_foreign_keys = ON")
        db.put("game_refs", ("source", "external_id"), source=source, external_id=ref, game=game)


def load(db, archive) -> None:
    """Same-person choices and stream leads, once every source is in."""
    rows = read(archive)
    moved = same_games(rows)
    for game in moved.values():
        if db.one("SELECT 1 FROM games WHERE id = ?", game) is None:
            raise ValueError("a same-game decision names a game that is not in the data")
    for x in rows:
        if x["what"] == "same_person":
            _same_person(db, x)
        elif x["what"] == "stream":
            if x.get("club") and db.one("SELECT 1 FROM organizations WHERE slug = ?", x["club"]) is None:
                raise ValueError("a stream decision names a club that is not in the data")
            game_id = x.get("game")
            if game_id:
                if ":" in game_id:
                    game_id = moved.get(tuple(game_id.split(":", 1)), game_id)
                if db.one("SELECT 1 FROM games WHERE id = ?", game_id) is None:
                    raise ValueError("a stream decision names a game that is not in the data")
            db.put("stream_leads", organization=x.get("club"), venue=x.get("venue"), game=game_id,
                   url=x.get("url"), platform=x.get("platform"), kind=x.get("kind"),
                   access=x.get("access"), confidence=x.get("confidence"),
                   status=x["status"], checked_at=x["checked_at"], note=x.get("note"))


def _same_person(db, x) -> None:
    keep, drop = (db.one(PERSON, *x[key]) for key in ("keep", "same_as"))
    if keep is None or drop is None or keep == drop:
        return
    if db.one(SHARED_GAME, keep, drop):
        ids = " and ".join(":".join(x[key]) for key in ("keep", "same_as"))
        raise ValueError(f"a same-person decision joins two ids that both played in one game: {ids}")
    for table in ("event_people", "appearances", "rosters", "person_ids"):
        db.db.execute(f"UPDATE OR IGNORE {table} SET person = ? WHERE person = ?", (keep, drop))
    db.db.execute("DELETE FROM rosters WHERE person = ?", (drop,))   # only rows the kept person already has
    db.db.execute("UPDATE person_ids SET confirmed_by = ? WHERE source = ? AND external_id = ?",
                  (x["by"], *x["same_as"]))
    db.db.execute("DELETE FROM people WHERE id = ?", (drop,))


# --- the decide command -------------------------------------------------------

def add_commands(commands) -> None:
    """Add ``decide same-game | same-person | stream`` to the command line."""
    decide = commands.add_parser("decide", help="record what a person decided; the next rebuild applies it")
    kinds = decide.add_subparsers(dest="decision", required=True)

    game = kinds.add_parser("same-game", help="one source's listing is really this game")
    game.add_argument("--source", required=True)
    game.add_argument("--id", required=True, help="the source's id for its listing")
    game.add_argument("--game", required=True, help="the game it really is, '<source>:<id>'")

    person = kinds.add_parser("same-person", help="two source ids are one player")
    person.add_argument("--keep", required=True, type=_source_id, metavar="SOURCE:ID")
    person.add_argument("--same-as", required=True, type=_source_id, metavar="SOURCE:ID")

    stream = kinds.add_parser("stream", help="who has a stream of a club's, venue's, or game's video")
    stream.add_argument("--status", required=True, choices=STATUSES)
    stream.add_argument("--club", help="the club's slug")
    stream.add_argument("--venue")
    stream.add_argument("--game", help="specific game id, '<source>:<id>'")
    stream.add_argument("--url")
    stream.add_argument("--platform", choices=PLATFORMS)
    stream.add_argument("--kind", choices=VIDEO_KINDS)
    stream.add_argument("--access", choices=VIDEO_ACCESS)
    stream.add_argument("--confidence", choices=VIDEO_CONFIDENCE)
    stream.add_argument("--note", help="about the stream only: never write a person's name here")

    for command, make in ((game, _game_row), (person, _person_row), (stream, _stream_row)):
        command.add_argument("--by", required=True, help="who decided")
        command.set_defaults(run=_runner(make))


def _source_id(text: str) -> list[str]:
    source, _, ref = text.partition(":")
    if not source or not ref:
        raise argparse.ArgumentTypeError("write it as SOURCE:ID")
    return [source, ref]


def _runner(make):
    def run(args, root: Path, archive) -> dict:
        from hockey_db.build import only_writer   # build imports this module

        with only_writer(root):
            database = root / "hockey.sqlite"
            uri = database.resolve().as_uri() + "?mode=ro"
            with contextlib.closing(sqlite3.connect(uri, uri=True)) if database.exists() \
                    else contextlib.nullcontext() as live:
                row, problem = make(args, live)
            if not problem and row["what"] == "same_game":
                try:
                    same_games([*read(archive), row])
                except ValueError:
                    problem = "this would send same-game decisions round in a loop"
            if problem:
                return {"status": "refused", "reason": problem}
            row |= {"by": args.by, "at": int(time.time())}
            if row["what"] == "stream":
                row["checked_at"] = row["at"]
            return {"status": "ok", "line": append(archive, row)}

    return run


def _has(live, sql: str, *values) -> bool:
    """True when there is no database yet to check against."""
    return live is None or live.execute(sql, values).fetchone() is not None


def _game_row(args, live):
    row = {"what": "same_game", "source": args.source, "id": args.id, "game": args.game}
    if live is None:
        return row, "there is no database to check against: rebuild first"
    if not _has(live, "SELECT 1 FROM game_refs WHERE source = ? AND external_id = ?", args.source, args.id):
        return row, "that source has no listing with this id"
    # A listing's own id is allowed: it takes an earlier choice back.
    if args.game != f"{args.source}:{args.id}" and not _has(live, "SELECT 1 FROM games WHERE id = ?", args.game):
        return row, "there is no game with this id"
    return row, None


def _person_row(args, live):
    row = {"what": "same_person", "keep": args.keep, "same_as": args.same_as}
    if not (_has(live, PERSON, *args.keep) and _has(live, PERSON, *args.same_as)):
        return row, "one of the ids is not in the data"
    if live is not None:
        keep, drop = (live.execute(PERSON, ref).fetchone()[0] for ref in (args.keep, args.same_as))
        if keep != drop and live.execute(SHARED_GAME, (keep, drop)).fetchone():
            return row, "both ids played in the same game, so they are two people"
    return row, None


def _valid_http_url(url: str) -> bool:
    try:
        parsed = urlparse(url)
    except ValueError:
        return False
    return parsed.scheme in ("http", "https") and bool(parsed.hostname)


def _stream_row(args, live):
    fields = ("club", "venue", "game", "url", "platform", "kind", "access", "confidence", "note")
    given = {key: getattr(args, key) for key in fields if getattr(args, key)}
    row = {"what": "stream", **given, "status": args.status}
    if not (args.club or args.venue or args.game):
        return row, "give --club, --venue, or --game"
    if args.status == "found" and not args.url:
        return row, "a found stream needs --url"
    if args.url and not _valid_http_url(args.url):
        return row, "stream url must be a valid http or https URL"
    if args.club and not _has(live, "SELECT 1 FROM organizations WHERE slug = ?", args.club):
        return row, "there is no club with this slug"
    if args.game and not _has(live, "SELECT 1 FROM games WHERE id = ?", args.game):
        return row, "there is no game with this id"
    return row, None

"""Rebuild the database from the archive into a new file, check it, and swap it in whole."""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import os
import sqlite3
import tempfile
from pathlib import Path

from hockey_db.archive import Archive
from hockey_db.sources import bluenose, board, clips, decisions, grayjay, kb, mhl
from hockey_db.store import Db

KEEP = 0.9   # a rebuild with fewer games than this share of the last one is refused


class Refused(Exception):
    """The live file was left as it was. The text never quotes a row."""


@contextlib.contextmanager
def only_writer(root: Path):
    """A second writer is turned away, not queued."""
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (root / ".lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Refused("another run is writing") from None
        yield


def load_all(archive: Archive, path: Path) -> None:
    """The order matters: a person's same-game choices before the games, official goals before the board's,
    goals before their clips, and same-person choices once everyone is in."""
    b = Db(path)
    try:
        with b.db:
            kb.load(b, archive)
            decisions.load_games(b, archive)
            grayjay.load(b, archive)
            bluenose.load(b, archive)
            mhl.load(b, archive)
            board.load(b, archive)
            clips.load(b, archive)
            decisions.load(b, archive)
        b.db.execute("VACUUM")
    finally:
        b.db.close()


def checksum(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def read_only(path: Path) -> sqlite3.Connection:
    """How a reader opens the file. It is replaced whole and never written in place, so no locks are needed."""
    db = sqlite3.connect(f"file:{path}?mode=ro&immutable=1", uri=True)
    db.row_factory = sqlite3.Row
    return db


def tables(path: Path) -> dict[str, int]:
    db = read_only(path)
    try:
        names = [r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")]
        return {name: db.execute(f'SELECT COUNT(*) FROM "{name}"').fetchone()[0] for name in names}
    finally:
        db.close()


def check(path: Path, last: Path | None) -> None:
    db = read_only(path)
    try:
        if db.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
            raise Refused("the new file fails its integrity check")
        if db.execute("PRAGMA foreign_key_check").fetchone():
            raise Refused("the new file has a row that points nowhere")
    finally:
        db.close()
    games = tables(path)["games"]
    if not games:
        raise Refused("the new file has no games")
    if last and last.exists():
        before = tables(last)["games"]
        if games < before * KEEP:
            raise Refused(f"the new file has {games} games and the last one {before}")


def rebuild(archive: Archive, target: Path, *, allow_fewer: bool = False) -> str:
    """Build beside ``target``, then replace it. On any failure ``target`` stays as it was. Returns the checksum."""
    new = target.with_name(target.name + ".new")
    old_mask = os.umask(0o077)
    try:
        new.unlink(missing_ok=True)
        load_all(archive, new)
        check(new, None if allow_fewer else target)
        with new.open("rb") as file:
            os.fsync(file.fileno())
        os.replace(new, target)
    finally:
        os.umask(old_mask)
        for leftover in (new, new.with_name(new.name + "-journal")):
            leftover.unlink(missing_ok=True)
    return checksum(target)


def verify(archive: Archive, live: Path) -> dict:
    """Two rebuilds from the same files must be the same file, and so must the live one if nothing was added since."""
    with tempfile.TemporaryDirectory(prefix="hockey-db-verify-", dir=live.parent) as folder:
        sums = []
        for n in (1, 2):
            path = Path(folder) / f"{n}.sqlite"
            load_all(archive, path)
            sums.append(checksum(path))
    same = sums[0] == sums[1]
    return {"status": "ok" if same else "failed", "identical": same, "sha256": sums[0],
            "live_is_the_same": live.exists() and checksum(live) == sums[0]}

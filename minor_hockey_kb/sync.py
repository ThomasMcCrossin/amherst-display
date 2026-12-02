"""Import a changed feed atomically, then publish an optional board snapshot."""

import fcntl
import hashlib
import json
import math
import os
import sqlite3
import struct
import tempfile
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
from pathlib import Path

from . import fetch, snapshot
from .model import InputError, required_text
from .store import KnowledgeBase

# First byte of SQLite's shared-lock range in the standard Unix VFS.
SQLITE_SHARED_FIRST = 0x40000002


class InvalidRows(InputError):
    def __init__(self, errors):
        self.errors = errors


@contextmanager
def _sync_lock(db):
    # Serialize syncs through snapshot publication without creating a lockfile.
    with db.open("rb") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as err:
            raise InputError("another feed sync is running for this database") from err
        yield lock


def _sidecars(db):
    return tuple(db.with_name(db.name + suffix) for suffix in ("-wal", "-shm", "-journal"))


def _file_version(stat):
    return stat.st_ino, stat.st_dev, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


@contextmanager
def _sqlite_read_lock(file):
    # SQLite final-close cleanup needs an exclusive lock across this range.
    # An open-file-description lock also conflicts with SQLite connections in this process.
    def apply(lock_type):
        request = struct.pack("@hhqqi4x", lock_type, os.SEEK_SET, SQLITE_SHARED_FIRST, 1, 0)
        fcntl.fcntl(file, fcntl.F_OFD_SETLK, request)

    try:
        apply(fcntl.F_RDLCK)
    except BlockingIOError as err:
        raise InputError("SQLite is exclusively locked. Retry sync") from err
    try:
        yield
    finally:
        apply(fcntl.F_UNLCK)


@contextmanager
def _sync_reader(db, lock, key):
    wal, shm, _ = _sidecars(db)
    with ExitStack() as stack:
        with _sqlite_read_lock(lock):
            before = _file_version(os.fstat(lock.fileno()))
            header = lock.read(20)
            if not header.startswith(b"SQLite format 3\x00"):
                raise InputError("initialize the SQLite database with the catalog command first")

            # A read-only connection can create sidecars for a clean WAL database.
            # Use the checkpointed main file while no WAL state is present.
            wal_mode = header[18:20] == b"\x02\x02"
            has_wal, has_shm = wal.exists(), shm.exists()
            immutable = wal_mode and not has_wal and not has_shm
            if wal_mode and has_wal != has_shm:
                raise InputError("incomplete SQLite WAL sidecars. Open the database normally to recover, then retry sync")
            reader = stack.enter_context(KnowledgeBase(db, read_only=True, immutable=immutable))
            prior = _prior_capture(reader, key)
            if immutable and (_file_version(db.stat()) != before or wal.exists() or shm.exists()):
                raise InputError("SQLite changed during the conditional state lookup. Retry sync")
        yield prior


def sync_feed(db, *, url, format, source, season, timeout=fetch.DEFAULT_TIMEOUT,
              max_bytes=fetch.DEFAULT_MAX_BYTES, output=None, asset_root=Path(".")):
    receipt = dict(fetched=False, not_modified=False, unchanged_sha=False,
                   games_upserted=0, reconciled=0, errors=[])
    staged = None
    try:
        fetch.https_url(url)
        source, season = required_text(source, "source"), required_text(season, "season")
        if not math.isfinite(timeout) or timeout <= 0 or not 1 <= max_bytes < 1_000_000_000:
            raise InputError("timeout must be positive and finite. Size limit must be positive and below 1 GB")
        db = db.resolve()
        if output is not None:
            output = _snapshot_path(db, output)
        key = source, season, format, url
        with _sync_lock(db) as lock, _sync_reader(db, lock, key) as prior:
            headers = {
                header: prior[column] for header, column in
                (("If-None-Match", "etag"), ("If-Modified-Since", "last_modified"))
                if prior and prior[column] is not None
            }
            response = fetch.fetch(url, headers=headers, timeout=timeout, max_bytes=max_bytes)
            if response.body is None:
                receipt["not_modified"] = True
                return receipt
            receipt["fetched"] = True
            if prior and prior["digest"] == hashlib.sha256(response.body).hexdigest():
                receipt["unchanged_sha"] = True
                return receipt

            # Keep the reader open while the writer closes so a rejected import does
            # not checkpoint an existing WAL. Disable spill before the transaction.
            with KnowledgeBase(db, initialize=False) as kb:
                kb.db.execute("PRAGMA cache_spill = OFF")
                with kb._write(initialize=True):
                    report = kb._ingest(response.body, format=format, source=source, season=season,
                                        source_url=url, fetched_at=datetime.now(timezone.utc).isoformat())
                    if report["errors"]:
                        raise InvalidRows(report["errors"])
                    games = kb.games(season=season)
                    if output is not None:
                        board = snapshot.build_snapshot(kb.db, season, games)
                        errors = snapshot.validate_logos(board["logos"], asset_root)
                        if errors:
                            raise InvalidRows(errors)
                        staged = _stage_snapshot(output, board)
                    kb.db.execute("""
                        INSERT INTO feed_sync (source, season, format, url, capture, etag, last_modified)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT (source, season, format, url) DO UPDATE SET
                            capture = excluded.capture, etag = excluded.etag, last_modified = excluded.last_modified
                    """, (*key, report["capture"], response.etag, response.last_modified))
            receipt.update(capture=report["capture"], games_upserted=0 if report["replayed"] else report["games"],
                           reconciled=len(games))
            if staged is not None:
                try:
                    staged.replace(output)
                except OSError as err:
                    raise InputError(f"database committed but snapshot publication failed: {err}") from err
                receipt["snapshot_written"] = True
    except InvalidRows as err:
        receipt["errors"] = err.errors
    except (OSError, ValueError, sqlite3.Error, RuntimeError, OverflowError) as err:
        receipt["errors"] = [{"error": str(err)}]
    finally:
        if staged is not None:
            try:
                staged.unlink(missing_ok=True)
            except OSError as err:
                receipt["errors"].append({"error": f"could not remove staged snapshot: {err}"})
    return receipt


def _prior_capture(kb, key):
    if kb.db.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'feed_sync'").fetchone():
        return kb.db.execute("""
            SELECT c.digest, f.etag, f.last_modified FROM feed_sync AS f JOIN captures AS c ON c.id = f.capture
            WHERE f.source = ? AND f.season = ? AND f.format = ? AND f.url = ?
        """, key).fetchone()
    return None


def _snapshot_path(db, output):
    output = output.resolve()
    db_files = (db, *_sidecars(db))
    for db_file in db_files:
        if output == db_file or (output.exists() and db_file.exists() and output.samefile(db_file)):
            raise InputError("snapshot path overlaps the SQLite database or its sidecars")
    if output.exists() and not output.is_file():
        raise InputError("snapshot output must be a regular file")
    return output


def _stage_snapshot(output, board):
    staged = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=output.parent,
                                         prefix=".kb-snapshot-", delete=False) as handle:
            staged = Path(handle.name)
            json.dump(board, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
    except BaseException:
        if staged is not None:
            staged.unlink(missing_ok=True)
        raise
    return staged

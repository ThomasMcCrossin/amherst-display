"""The encrypted copy of the saved source files on another computer (restic over sftp), and proof it restores.

Only the archive is copied: the database is rebuilt from it. restic's own output is never printed, because
it names files.
"""

from __future__ import annotations

import json
import os
import stat
import subprocess
import tempfile
import time
from pathlib import Path

from hockey_db import clocks, config
from hockey_db.archive import Archive

HOST = "hockey-db"   # fixed, so another computer can restore and prune the same snapshots
TAG = "sources"
PUSH_TIMEOUT = 20 * 60
DRILL_STEP_TIMEOUT = 20 * 60


def _refused(reason: str) -> Exception:
    from hockey_db.build import Refused   # imported late: __main__ imports this module and build together

    return Refused(reason)


def _settings(archive_folder: Path) -> dict[str, str]:
    """The environment restic runs with, from the settings file (KEY=VALUE lines, never run by a shell)."""
    path = Path(os.environ.get("HOCKEY_DB_BACKUP_ENV") or "~/.config/tmc/hockey-db-backup.env").expanduser()
    if not path.is_file():
        raise _refused("there is no backup settings file")
    values = {}
    for line in path.read_text().splitlines():
        key, found, value = line.strip().partition("=")
        if found and not key.startswith("#"):
            values[key.strip()] = value.strip().strip("\"'")
    repository, password = values.get("RESTIC_REPOSITORY"), values.get("RESTIC_PASSWORD_FILE")
    if not repository or not password:
        raise _refused("the backup settings need RESTIC_REPOSITORY and RESTIC_PASSWORD_FILE")
    password_path = Path(password).expanduser().resolve()
    if not password_path.is_file():
        raise _refused("the backup password file is missing")
    if stat.S_IMODE(password_path.stat().st_mode) != 0o600:
        raise _refused("the backup password file must have mode 0600")
    if password_path.is_relative_to(Path(archive_folder).resolve()):
        raise _refused("the backup password file is inside the archive it protects")
    env = {name: os.environ[name] for name in ("HOME", "PATH", "SSH_AUTH_SOCK", "TMPDIR", "XDG_CACHE_HOME")
           if name in os.environ}
    return env | {"RESTIC_REPOSITORY": repository, "RESTIC_PASSWORD_FILE": str(password_path)}


def _run(env: dict[str, str], verb: str, *args: str, timeout: float, cwd: Path | None = None) -> str:
    try:
        done = subprocess.run(["restic", verb, *args], env=env, cwd=cwd, stdin=subprocess.DEVNULL,
                              capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        raise RuntimeError(f"restic {verb} timed out") from None
    if done.returncode:
        raise RuntimeError(f"restic {verb} exit {done.returncode}")
    return done.stdout


def _exists(env: dict[str, str]) -> bool:
    try:
        _run(env, "cat", "config", timeout=120)
    except RuntimeError:
        return False   # restic init itself refuses an existing repository, so a network fault cannot overwrite one
    return True


def init(archive: Archive) -> dict:
    env = _settings(archive.folder)
    if _exists(env):
        raise _refused("the backup repository already exists")
    _run(env, "init", timeout=300)
    return {"status": "ok"}


def push(archive: Archive) -> dict:
    """One snapshot of the archive, then drop old snapshots. Both share one time limit."""
    env = _settings(archive.folder)
    if not archive.files("**/*"):
        raise _refused("the archive is empty, so nothing was pushed")
    deadline = time.monotonic() + PUSH_TIMEOUT

    def step(verb: str, *args: str, cwd: Path | None = None) -> str:
        return _run(env, verb, *args, cwd=cwd, timeout=max(1.0, deadline - time.monotonic()))

    step("unlock")   # removes only stale locks, such as one left by a run that was killed
    # cwd and "." make the snapshot hold the archive's own layout, so a restore does not depend on where it was.
    output = step("backup", ".", "--host", HOST, "--tag", TAG, "--exclude", ".new-*", "--json", cwd=archive.folder)
    lines = [json.loads(line) for line in output.splitlines() if line.startswith("{")]
    summary = next((line for line in lines if line.get("message_type") == "summary"), None)
    if summary is None:
        raise RuntimeError("restic backup gave no summary")
    step("forget", "--tag", TAG, "--host", HOST, "--group-by", "host,tags",
         "--keep-daily", "14", "--keep-weekly", "8", "--keep-monthly", "12", "--prune")
    return {"snapshot": summary["snapshot_id"], "files": summary["total_files_processed"],
            "bytes_added": summary["data_added"]}


def _latest(env: dict[str, str]) -> tuple[str, int]:
    """The newest snapshot's id and when it was taken."""
    found = json.loads(_run(env, "snapshots", "--host", HOST, "--tag", TAG, "--json", timeout=300) or "null")
    if not found:
        raise _refused("there is no snapshot yet")
    newest = max(found, key=lambda snapshot: clocks.instant(snapshot["time"]))
    return newest["id"], clocks.instant(newest["time"])


def _restore(env: dict[str, str], snapshot: str, target: Path) -> None:
    target.mkdir(mode=0o700, parents=True, exist_ok=True)
    _run(env, "restore", snapshot, "--target", str(target), timeout=DRILL_STEP_TIMEOUT)


def restore(target: Path) -> dict:
    """The latest snapshot into an empty or new folder outside the live one. Nothing live is touched."""
    target = Path(target).expanduser().resolve()
    root = config.root().resolve()
    if target.is_relative_to(root):
        raise _refused("restore somewhere outside the live folder")
    if target.exists() and (not target.is_dir() or any(target.iterdir())):
        raise _refused("the restore folder must be new or empty")
    env = _settings(root / "sources")
    snapshot, _ = _latest(env)
    _restore(env, snapshot, target)
    return {"status": "ok", "snapshot": snapshot, "files": len(Archive(target).files("**/*"))}


def _sums(archive: Archive) -> dict[str, str]:
    from hockey_db.build import checksum

    return {archive.name(path): checksum(path) for path in archive.files("**/*")}


def _rebuild(archive: Archive, path: Path) -> str:
    from hockey_db.build import checksum, load_all

    load_all(archive, path)
    return checksum(path)


def drill(live_archive: Archive, live_database: Path) -> dict:
    """Restore the latest snapshot, compare it with the live files and rebuild from it, then delete the copy.

    Files added or changed since the snapshot count as different, so run this right after a push.
    """
    env = _settings(live_archive.folder)
    snapshot, taken = _latest(env)
    # Beside the live folder, not inside it; mkdtemp makes it 0700 and it holds names until removed.
    state = Path(live_database).parent.parent
    with tempfile.TemporaryDirectory(prefix="hockey-db-drill-", dir=state) as folder:
        work = Path(folder)
        restored = Archive(work / "restored")
        _restore(env, snapshot, restored.folder)
        copy, live = _sums(restored), _sums(live_archive)
        different = sum(copy.get(name) != live.get(name) for name in sorted(copy.keys() | live.keys()))
        first = _rebuild(restored, work / "1.sqlite")
        second = _rebuild(restored, work / "2.sqlite")
        equals_live = first == _rebuild(live_archive, work / "live.sqlite")
        try:
            _run(env, "check", "--read-data", timeout=DRILL_STEP_TIMEOUT)
            sound = True
        except RuntimeError:
            sound = False
    good = sound and not different and first == second and equals_live
    return {"status": "ok" if good else "failed", "snapshot": snapshot,
            "snapshot_age_h": round((time.time() - taken) / 3600, 1), "files": len(copy), "different": different,
            "sha256": first, "equals_live_rebuild": equals_live}


def add_commands(commands) -> None:
    """``backup init|push|drill|restore DIR``; each sets ``run(args, root, archive) -> dict``."""
    backup = commands.add_parser("backup", help="the encrypted copy on another computer")
    actions = backup.add_subparsers(dest="backup_command", required=True)
    command = actions.add_parser("init", help="create the repository, once")
    command.set_defaults(run=lambda args, root, archive: init(archive))
    command = actions.add_parser("push", help="copy the source files now")
    command.set_defaults(run=_push_command)
    command = actions.add_parser("drill", help="restore to a temporary folder and prove it matches")
    command.set_defaults(run=_drill_command)
    command = actions.add_parser("restore", help="restore the latest copy into a new folder")
    command.add_argument("directory", metavar="DIR")
    command.set_defaults(run=lambda args, root, archive: restore(Path(args.directory)))


def _push_command(args, root: Path, archive: Archive) -> dict:
    from hockey_db.build import only_writer

    with only_writer(root):
        return push(archive)


def _drill_command(args, root: Path, archive: Archive) -> dict:
    from hockey_db.build import only_writer

    with only_writer(root):   # a collect in the middle would look like a bad copy
        return drill(archive, root / "hockey.sqlite")

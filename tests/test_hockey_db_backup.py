"""The encrypted copy, against a restic repository in a local folder. The rebuild is stood in for."""

import argparse
import hashlib
import shutil
import sys
import types

import pytest

import hockey_db
from hockey_db import backup
from hockey_db.archive import Archive

pytestmark = pytest.mark.skipif(shutil.which("restic") is None, reason="restic is not installed")


class Refused(Exception):
    pass


@pytest.fixture(autouse=True)
def build(monkeypatch):
    """A rebuild that is just the archive's names and bytes, so only the copy is under test."""
    def checksum(path):
        return hashlib.sha256(path.read_bytes()).hexdigest()

    def load_all(archive, path):
        path.write_bytes(b"".join(archive.name(p).encode() + p.read_bytes() for p in archive.files("**/*")))

    fake = types.ModuleType("hockey_db.build")
    fake.Refused, fake.checksum, fake.load_all = Refused, checksum, load_all
    fake.only_writer = lambda root: __import__("contextlib").nullcontext()
    monkeypatch.setitem(sys.modules, "hockey_db.build", fake)
    monkeypatch.setattr(hockey_db, "build", fake, raising=False)


@pytest.fixture
def password(tmp_path, monkeypatch):
    key = tmp_path / "key"
    key.write_text("test-only-password\n")
    key.chmod(0o600)
    settings = tmp_path / "backup.env"
    settings.write_text(f"# test\nRESTIC_REPOSITORY={tmp_path / 'repo'}\nRESTIC_PASSWORD_FILE={key}\n")
    monkeypatch.setenv("HOCKEY_DB_BACKUP_ENV", str(settings))
    monkeypatch.setenv("HOCKEY_DB_ROOT", str(tmp_path / "state/hockey-db"))
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "cache"))
    return key


@pytest.fixture
def archive(tmp_path, password):
    archive = Archive(tmp_path / "state/hockey-db/sources")
    archive.put("kb/games.json", b'{"name": "Player One"}\n')
    archive.put("decisions.jsonl", b"{}\n")
    backup.init(archive)
    return archive


def contents(folder):
    return {p.relative_to(folder).as_posix(): p.read_bytes() for p in folder.rglob("*") if p.is_file()}


def test_push_then_restore_gives_the_same_files(tmp_path, archive):
    (archive.folder / ".new-half").write_bytes(b"half written")
    pushed = backup.push(archive)
    assert set(pushed) == {"snapshot", "files", "bytes_added"}
    assert pushed["files"] == 2 and pushed["bytes_added"] > 0

    restored = backup.restore(tmp_path / "back")

    assert restored == {"status": "ok", "snapshot": pushed["snapshot"], "files": 2}
    assert contents(tmp_path / "back") == {"kb/games.json": b'{"name": "Player One"}\n', "decisions.jsonl": b"{}\n"}


def test_a_second_push_of_the_same_files_adds_almost_nothing(archive):
    first = backup.push(archive)
    second = backup.push(archive)
    assert second["snapshot"] != first["snapshot"]
    assert second["files"] == 2 and second["bytes_added"] < 2048


def test_an_empty_archive_is_not_pushed(tmp_path, archive):
    backup.push(archive)
    for path in archive.files("**/*"):
        path.unlink()
    with pytest.raises(Refused, match="^the archive is empty, so nothing was pushed$"):
        backup.push(archive)
    assert backup.restore(tmp_path / "back")["files"] == 2


def test_drill_passes_then_counts_a_changed_file(tmp_path, archive):
    database = archive.folder.parent / "hockey.sqlite"
    pushed = backup.push(archive)

    good = backup.drill(archive, database)
    archive.put("kb/games.json", b'{"name": "Player Two"}\n')
    bad = backup.drill(archive, database)

    assert (good["status"], good["snapshot"], good["files"], good["different"]) == ("ok", pushed["snapshot"], 2, 0)
    assert good["equals_live_rebuild"] is True and good["snapshot_age_h"] == 0.0 and len(good["sha256"]) == 64
    assert (bad["status"], bad["files"], bad["different"], bad["equals_live_rebuild"]) == ("failed", 2, 1, False)
    assert "games.json" not in str(bad)
    assert list((tmp_path / "state").glob("hockey-db-drill-*")) == []


def test_a_password_file_others_can_read_is_refused(password, archive):
    password.chmod(0o644)
    with pytest.raises(Refused, match="^the backup password file must have mode 0600$"):
        backup.push(archive)


def test_a_password_file_inside_the_archive_is_refused(tmp_path, password, archive):
    inside = archive.folder / "key"
    inside.write_text("test-only-password\n")
    inside.chmod(0o600)
    (tmp_path / "backup.env").write_text(f"RESTIC_REPOSITORY={tmp_path / 'repo'}\nRESTIC_PASSWORD_FILE={inside}\n")
    with pytest.raises(Refused, match="inside the archive"):
        backup.push(archive)


def test_restore_refuses_the_live_folder_and_a_used_one(tmp_path, archive):
    backup.push(archive)
    with pytest.raises(Refused, match="outside the live folder"):
        backup.restore(archive.folder.parent / "back")
    with pytest.raises(Refused, match="new or empty"):
        backup.restore(tmp_path / "repo")


def test_the_commands_refuse_a_second_init_and_push(tmp_path, archive):
    parser = argparse.ArgumentParser()
    backup.add_commands(parser.add_subparsers(dest="command"))
    root = archive.folder.parent

    args = parser.parse_args(["backup", "push"])
    assert args.run(args, root, archive)["files"] == 2
    args = parser.parse_args(["backup", "init"])
    with pytest.raises(Refused, match="already exists"):
        args.run(args, root, archive)


def test_a_failing_restic_is_reported_without_its_output(tmp_path, password, archive):
    password.write_text("wrong\n")
    with pytest.raises(RuntimeError, match=r"^restic unlock exit \d+$"):
        backup.push(archive)

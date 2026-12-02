import hashlib
import http.client
import io
import json
import socket
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from minor_hockey_kb import fetch
from minor_hockey_kb.__main__ import main

FIXTURES = Path(__file__).parent / "fixtures" / "minor_hockey_kb"
URL = "https://league.example/api/games?division=all"
MODIFIED = "Sat, 05 Dec 2026 19:00:00 GMT"
CONDITIONS = {"If-None-Match": '"v1"', "If-Modified-Since": MODIFIED}
NO_CHANGES = {"fetched": False, "not_modified": False, "unchanged_sha": False,
              "games_upserted": 0, "reconciled": 0, "errors": []}


class Wire:
    """Inject raw HTTP responses while exercising the production HTTP parser."""

    def __init__(self):
        self.requests = []
        self.responses = []

    def open(self, host, port, deadline):
        self.endpoint = host, port, deadline - time.monotonic()
        self.sock = self
        return self

    def connect(self):
        pass

    def shutdown(self, how):
        pass

    def reply(self, status, body=b"", **headers):
        if "Transfer-Encoding" not in headers:
            headers.setdefault("Content-Length", str(len(body)))
        fields = "".join(f"{name}: {value}\r\n" for name, value in headers.items())
        self.responses.append(f"HTTP/1.1 {status} Test\r\n{fields}\r\n".encode() + body)

    def request(self, method, target, headers):
        self.requests.append((method, target, headers))

    def getresponse(self):
        response = fetch._BoundedResponse(self)
        response.begin()
        return response

    def makefile(self, *args):
        return io.BytesIO(self.responses.pop(0))

    def close(self):
        pass


@pytest.fixture
def wire(monkeypatch):
    transport = Wire()
    monkeypatch.setattr(fetch, "_connection", transport.open)
    return transport


@pytest.fixture
def kb_files(tmp_path, capsys):
    db = tmp_path / "hockey.sqlite"
    board = tmp_path / "board.json"
    (tmp_path / "cumberland.png").write_bytes(b"logo fixture")
    assert main(["--db", str(db), "catalog", str(FIXTURES / "catalog.json")]) == 0
    capsys.readouterr()
    return db, board


def sync(kb_files, capsys, *, url=URL, format="grayjay", extra=()):
    db, board = kb_files
    code = main(["--db", str(db), "sync", "--url", url, "--source", "league.example",
                 "--format", format, "--season", "2026-27", "--asset-root", str(board.parent),
                 "--snapshot", str(board), *extra])
    return code, json.loads(capsys.readouterr().out)


def fingerprint(files):
    return [(path.read_bytes(), path.stat().st_mtime_ns, path.stat().st_ino) for path in files]


def test_changed_feed_archives_exact_bytes_and_exports_results(kb_files, capsys, wire):
    raw = (FIXTURES / "grayjay.json").read_bytes()
    wire.reply(200, raw, ETag='"v1"', **{"Last-Modified": MODIFIED})
    assert sync(kb_files, capsys, extra=("--timeout", "3")) == (
        0, dict(NO_CHANGES, fetched=True, games_upserted=1, reconciled=1, capture=1, snapshot_written=True),
    )
    assert wire.endpoint[:2] == ("league.example", 443)
    assert 0 < wire.endpoint[2] <= 3
    assert wire.requests[0][:2] == ("GET", "/api/games?division=all")
    assert not wire.requests[0][2].keys() & CONDITIONS.keys()
    db, board = kb_files
    with sqlite3.connect(db) as connection:
        assert connection.execute("SELECT source_url, payload, digest FROM captures").fetchall() == [
            (URL, raw, hashlib.sha256(raw).hexdigest()),
        ]
    snapshot = json.loads(board.read_bytes())
    record = snapshot["teams"]["cumberland-u13-aa-2026"]["record"]
    assert (record["wins"], record["goals_for"], record["goals_against"]) == (1, 4, 3)

    updated = json.loads(raw)
    updated["data"][0]["game_team_b_score"] = "5"
    changed = json.dumps(updated).encode()
    wire.reply(200, changed, ETag='"v2"')
    assert sync(kb_files, capsys)[1] == dict(
        NO_CHANGES, fetched=True, games_upserted=1, reconciled=1, capture=2, snapshot_written=True,
    )
    with sqlite3.connect(db) as connection:
        assert connection.execute("SELECT payload FROM captures ORDER BY id").fetchall() == [(raw,), (changed,)]
    assert json.loads(board.read_bytes())["teams"]["cumberland-u13-aa-2026"]["record"]["losses"] == 1
    wire.reply(304)
    assert sync(kb_files, capsys) == (0, dict(NO_CHANGES, not_modified=True))
    assert wire.requests[-1][2]["If-None-Match"] == '"v2"'
    assert "If-Modified-Since" not in wire.requests[-1][2]


@pytest.mark.parametrize("format", ["ccmha", "bluenose"])
def test_other_feed_formats_use_same_sync_entry_point(kb_files, capsys, wire, format):
    wire.reply(200, (FIXTURES / f"{format}.json").read_bytes())
    code, receipt = sync(kb_files, capsys, format=format)
    assert code == 0
    assert receipt["games_upserted"] == receipt["reconciled"] == 1


def test_304_and_identical_digest_are_zero_write(kb_files, capsys, wire):
    raw = (FIXTURES / "grayjay.json").read_bytes()
    wire.reply(200, raw, ETag='"v1"', **{"Last-Modified": MODIFIED})
    assert sync(kb_files, capsys)[0] == 0
    before = fingerprint(kb_files)

    wire.reply(304)
    assert sync(kb_files, capsys) == (0, dict(NO_CHANGES, not_modified=True))
    assert fingerprint(kb_files) == before
    wire.reply(200, raw, ETag='"different-validator"')
    assert sync(kb_files, capsys) == (0, dict(NO_CHANGES, fetched=True, unchanged_sha=True))
    assert fingerprint(kb_files) == before
    for _, _, headers in wire.requests[1:]:
        assert {name: headers[name] for name in CONDITIONS} == CONDITIONS


@pytest.mark.parametrize(("status", "body", "headers", "extra", "message"), [
    (500, b"", {}, (), "HTTP 500"),
    (302, b"", {"Location": "https://127.0.0.1/"}, (), "HTTP 302"),
    (200, b"{", {"ETag": '"broken"'}, (), "Expecting property name"),
    (200, b'{"status":"success","data":{}}', {}, (), "GrayJay data must be an array"),
    (200, b'{"status":"success","data":[],"value":NaN}', {}, (), "NaN is not valid JSON"),
    (200, b'{"status":"success","data":[],"fetched_at":0}', {}, (), "timestamp must be ISO 8601"),
    (200, b"abcd", {}, ("--max-bytes", "3"), "response size limit"),
    (200, b"4\r\nabcd\r\n0\r\n\r\n", {"Transfer-Encoding": "chunked"}, ("--max-bytes", "3"), "response size limit"),
    (200, b"abc", {"Content-Length": "4"}, (), "did not match Content-Length"),
    (200, b"-1\r\nabcdef", {"Transfer-Encoding": "chunked"}, ("--max-bytes", "3"), "invalid feed chunk size"),
])
def test_bad_response_keeps_last_good_state(kb_files, capsys, wire, status, body, headers, extra, message):
    raw = (FIXTURES / "grayjay.json").read_bytes()
    wire.reply(200, raw, ETag='"v1"')
    assert sync(kb_files, capsys)[0] == 0
    before = fingerprint(kb_files)
    wire.reply(status, body, **headers)
    code, receipt = sync(kb_files, capsys, extra=extra)
    assert code == 2
    assert receipt["games_upserted"] == receipt["reconciled"] == 0
    assert message in receipt["errors"][0]["error"]
    assert fingerprint(kb_files) == before
    wire.reply(304)
    assert sync(kb_files, capsys) == (0, dict(NO_CHANGES, not_modified=True))
    assert wire.requests[-1][2]["If-None-Match"] == '"v1"'


def test_a_bad_row_rolls_back_valid_rows_and_legacy_schema_upgrade(kb_files, capsys, wire):
    db, board = kb_files
    with sqlite3.connect(db) as connection:
        connection.execute("DROP TABLE feed_sync")
        connection.execute("DROP TABLE source_game_links")
        connection.execute("DROP TABLE game_links")
    board.write_text("last good")
    before = fingerprint(kb_files)
    payload = json.loads((FIXTURES / "grayjay.json").read_bytes())
    payload["data"].append({"game_id": 912})
    wire.reply(200, json.dumps(payload).encode())
    code, receipt = sync(kb_files, capsys)
    assert code == 2
    assert receipt["errors"] == [{"row": "games[1]", "error": "team name or source team ID is required"}]
    assert fingerprint(kb_files) == before

    payload["data"].pop()
    wire.reply(200, json.dumps(payload).encode())
    assert sync(kb_files, capsys)[0] == 0
    with sqlite3.connect(db) as connection:
        assert connection.execute("SELECT count(*) FROM captures").fetchone() == (1,)


@pytest.mark.parametrize("url", [
    "file:///tmp/feed.json", "http://league.example/games", "https://127.0.0.1/games",
    "https://[::1]/games", "https://user:pass@league.example/games",
    "https://league.example:invalid/games", "https://127.0.0.1.nip.io.localhost/games",
])
def test_unsafe_urls_are_rejected_before_transport(kb_files, capsys, wire, url):
    code, receipt = sync(kb_files, capsys, url=url)
    assert code == 2
    assert receipt["errors"]
    assert wire.requests == []
    assert not kb_files[1].exists()


def test_mixed_dns_results_and_unsolicited_304_are_rejected(kb_files, capsys, monkeypatch):
    def address(ip):
        return socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", (ip, 443)

    monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **k: [address("8.8.8.8"), address("127.0.0.1")])
    code, receipt = sync(kb_files, capsys)
    assert code == 2
    assert receipt["errors"] == [{"error": "feed DNS must resolve exclusively to public addresses"}]

    transport = Wire()
    transport.reply(304)
    monkeypatch.setattr(fetch, "_connection", transport.open)
    code, receipt = sync(kb_files, capsys)
    assert code == 2
    assert receipt["errors"] == [{"error": "feed returned HTTP 304 without a conditional request"}]
    assert not kb_files[1].exists()


def test_logo_validation_checks_all_references_without_network(kb_files, capsys, monkeypatch):
    db, board = kb_files

    def unexpected_dns(*args, **kwargs):
        pytest.fail("logo validation must not query DNS")

    monkeypatch.setattr(socket, "getaddrinfo", unexpected_dns)
    args = ["--db", str(db), "validate-logos", "--season", "2026-27", "--asset-root", str(board.parent)]
    assert main(args) == 0
    assert json.loads(capsys.readouterr().out) == {"errors": []}

    (board.parent / "cumberland.png").unlink()
    with sqlite3.connect(db) as connection:
        connection.execute("UPDATE organizations SET logo_url = 'http://league.example/logo' WHERE slug = 'truro'")
    before = fingerprint((db,))
    assert main(args) == 2
    assert json.loads(capsys.readouterr().out) == {"errors": [
        {"row": "logos.organizations.cumberland.asset_path", "error": "asset file is missing"},
        {"row": "logos.organizations.truro.source_url", "error": "URL must be HTTPS without credentials or a fragment"},
    ]}
    assert fingerprint((db,)) == before


def test_broken_logo_preserves_snapshot_and_database(kb_files, capsys, wire):
    _, board = kb_files
    (board.parent / "cumberland.png").unlink()
    board.write_text("last good")
    before = fingerprint(kb_files)
    wire.reply(200, (FIXTURES / "grayjay.json").read_bytes())
    code, receipt = sync(kb_files, capsys)
    assert code == 2
    assert receipt["errors"] == [
        {"row": "logos.organizations.cumberland.asset_path", "error": "asset file is missing"},
    ]
    assert fingerprint(kb_files) == before


def test_sync_can_reuse_existing_offline_capture(kb_files, capsys, wire):
    db, _ = kb_files
    fixture = FIXTURES / "ccmha.json"
    assert main(["--db", str(db), "ingest", str(fixture), "--format", "ccmha",
                 "--source", "league.example", "--season", "2026-27"]) == 0
    capsys.readouterr()
    wire.reply(200, fixture.read_bytes(), ETag='"v1"')
    assert sync(kb_files, capsys, format="ccmha") == (
        0, dict(NO_CHANGES, fetched=True, reconciled=1, capture=1, snapshot_written=True),
    )
    with sqlite3.connect(db) as connection:
        assert connection.execute("SELECT source_url FROM captures").fetchall() == [(None,)]
    wire.reply(304)
    assert sync(kb_files, capsys, format="ccmha") == (0, dict(NO_CHANGES, not_modified=True))


def test_snapshot_must_not_replace_database(kb_files, capsys, wire):
    db, _ = kb_files
    before = fingerprint((db,))
    code, receipt = sync(kb_files, capsys, extra=("--snapshot", str(db) + "-journal"))
    assert code == 2
    assert receipt["errors"] == [{"error": "snapshot path overlaps the SQLite database or its sidecars"}]
    assert fingerprint((db,)) == before
    assert wire.requests == []


def test_no_ops_and_validation_failure_leave_pending_wal_alone(kb_files, capsys, wire):
    raw = (FIXTURES / "grayjay.json").read_bytes()
    wire.reply(200, raw, ETag='"v1"')
    assert sync(kb_files, capsys)[0] == 0
    db, _ = kb_files
    # Exit without SQLite close so a committed WAL survives with no open connections.
    subprocess.run([sys.executable, "-c", """
import os, sqlite3, sys
connection = sqlite3.connect(sys.argv[1])
assert connection.execute("PRAGMA journal_mode = WAL").fetchone() == ("wal",)
with connection:
    connection.execute("UPDATE organizations SET region = 'Atlantic' WHERE slug = 'truro'")
os._exit(0)
""", str(db)], check=True)
    files = (*kb_files, Path(f"{db}-wal"))
    before = fingerprint(files)

    wire.reply(304)
    assert sync(kb_files, capsys) == (0, dict(NO_CHANGES, not_modified=True))
    assert fingerprint(files) == before
    wire.reply(200, raw)
    assert sync(kb_files, capsys) == (0, dict(NO_CHANGES, fetched=True, unchanged_sha=True))
    assert fingerprint(files) == before
    payload = json.loads(raw)
    payload["data"].append({"game_id": 912})
    wire.reply(200, json.dumps(payload).encode())
    code, receipt = sync(kb_files, capsys)
    assert code == 2
    assert receipt["errors"][0]["row"] == "games[1]"
    assert fingerprint(files) == before


@pytest.mark.parametrize("part", ["headers", "body"])
def test_trickled_response_cannot_extend_request_deadline(kb_files, capsys, monkeypatch, part):
    with socket.create_server(("127.0.0.1", 0)) as listener:
        listener.settimeout(2)
        port = listener.getsockname()[1]
        stop = threading.Event()

        def serve():
            try:
                with listener.accept()[0] as client:
                    request = client.makefile("rb")
                    with request:
                        while request.readline() not in (b"\r\n", b""):
                            pass
                    prefix = b"HTTP/1.1 200 OK\r\nContent-Length: 200\r\nConnection: close\r\n"
                    client.sendall(prefix + (b"\r\n" if part == "body" else b"X-Slow: "))
                    for _ in range(200):
                        if stop.wait(0.03):
                            break
                        client.sendall(b"x")
            except OSError:
                pass

        server = threading.Thread(target=serve, daemon=True)
        server.start()
        monkeypatch.setattr(fetch, "_connection", lambda host, port_, deadline: http.client.HTTPConnection(
            "127.0.0.1", port, timeout=deadline - time.monotonic(),
        ))
        started = time.monotonic()
        try:
            code, receipt = sync(kb_files, capsys, extra=("--timeout", "0.2"))
            elapsed = time.monotonic() - started
        finally:
            stop.set()
            server.join(timeout=2)
    assert code == 2
    assert receipt["errors"] == [{"error": "feed request deadline exceeded"}]
    assert elapsed < 1
    assert not kb_files[1].exists()


def test_invalid_validators_do_not_suppress_future_updates(kb_files, capsys, wire):
    raw = (FIXTURES / "grayjay.json").read_bytes()
    wire.reply(200, raw, ETag="*", **{"Last-Modified": "yesterday"})
    assert sync(kb_files, capsys)[0] == 0
    wire.reply(200, raw + b"\n", ETag='W/"new"')
    assert sync(kb_files, capsys)[0] == 0
    assert not wire.requests[-1][2].keys() & CONDITIONS.keys()
    wire.reply(304)
    assert sync(kb_files, capsys) == (0, dict(NO_CHANGES, not_modified=True))
    assert wire.requests[-1][2]["If-None-Match"] == 'W/"new"'


def test_clean_wal_database_no_ops_never_create_sidecars(kb_files, capsys, wire):
    raw = (FIXTURES / "grayjay.json").read_bytes()
    wire.reply(200, raw, ETag='"v1"')
    assert sync(kb_files, capsys)[0] == 0
    db, _ = kb_files
    connection = sqlite3.connect(db)
    try:
        assert connection.execute("PRAGMA journal_mode = WAL").fetchone() == ("wal",)
    finally:
        connection.close()

    paths = (Path(f"{db}-wal"), Path(f"{db}-shm"))
    before = fingerprint(kb_files)
    assert not any(path.exists() for path in paths)

    wire.reply(304)
    assert sync(kb_files, capsys) == (0, dict(NO_CHANGES, not_modified=True))
    assert not any(path.exists() for path in paths)
    wire.reply(200, raw)
    assert sync(kb_files, capsys) == (0, dict(NO_CHANGES, fetched=True, unchanged_sha=True))
    assert not any(path.exists() for path in paths)
    assert fingerprint(kb_files) == before


def test_wal_sidecar_transition_does_not_create_files(kb_files, capsys, wire, monkeypatch):
    raw = (FIXTURES / "grayjay.json").read_bytes()
    wire.reply(200, raw, ETag='"v1"')
    assert sync(kb_files, capsys)[0] == 0
    db, _ = kb_files
    paths = (Path(f"{db}-wal"), Path(f"{db}-shm"))
    connection = sqlite3.connect(db)
    closed_state = []
    try:
        assert connection.execute("PRAGMA journal_mode = WAL").fetchone() == ("wal",)
        with connection:
            connection.execute("UPDATE organizations SET region = 'Atlantic' WHERE slug = 'truro'")
        assert all(path.exists() for path in paths)

        original_connect = sqlite3.connect

        def close_last_connection_before_read(*args, **kwargs):
            if not closed_state:
                connection.close()
                closed_state.extend(path.exists() for path in paths)
            return original_connect(*args, **kwargs)

        monkeypatch.setattr(sqlite3, "connect", close_last_connection_before_read)
        wire.reply(304)
        assert sync(kb_files, capsys) == (0, dict(NO_CHANGES, not_modified=True))
        assert [path.exists() for path in paths] == closed_state
    finally:
        connection.close()

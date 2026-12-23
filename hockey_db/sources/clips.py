"""Ramblers recordings and the goal clips watch-rams cut from them.

The archive holds one file per game folder, never video: where each file is, its size and its checksum.
"""

from __future__ import annotations

import hashlib
import json
import re
import subprocess
from pathlib import Path

from hockey_db.archive import Archive
from hockey_db.clocks import seconds
from hockey_db.config import Origins
from hockey_db.store import Db

FOLDERS = ("highlights/*/games/*", "games-2025-26-rerun/Games/*")
UNREADABLE = (OSError, ValueError, TypeError, KeyError, AttributeError)


def probe(path: Path) -> float | None:
    """A recording's length in seconds, or None if ffprobe cannot tell."""
    try:
        out = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0",
                              str(path)], check=True, capture_output=True, text=True).stdout
        return float(out)
    except (OSError, ValueError, subprocess.CalledProcessError):
        return None


class Checksums:
    """SHA-256 of large files, remembered by path, size and time changed. Kept beside the archive, not in it."""

    def __init__(self, archive: Archive) -> None:
        self.store = Archive(archive.folder.parent)
        try:
            self.known = self.store.read_json("checksums.json", {})
        except ValueError:
            self.known = {}

    def of(self, path: Path) -> str:
        stat = path.stat()
        key = f"{path}|{stat.st_size}|{stat.st_mtime_ns}"
        if key not in self.known:
            with path.open("rb") as file:
                self.known[key] = hashlib.file_digest(file, "sha256").hexdigest()
            self.store.put_json("checksums.json", self.known)   # at once: these take minutes to redo
        return self.known[key]


# --- collect -------------------------------------------------------------

def collect(archive: Archive, origins: Origins) -> dict:
    """Save what each game folder says about its recording and clips. An unmounted disk changes nothing."""
    rams = origins.rams_archive
    if not (rams.is_dir() and (rams / "highlights").is_dir()):
        return {"rams_archive": "not mounted"}
    checksums = Checksums(archive)
    done = {"games": 0, "changed": 0, "no_game_id": 0, "unreadable": 0, "bad_clips": 0}
    folders = sorted((folder for pattern in FOLDERS for folder in rams.glob(pattern)
                      if (folder / "data/clips_manifest.json").is_file()), key=lambda f: f.as_posix())
    for folder in folders:
        try:
            source = _json(folder / "source/watch_rams_source.json")
            number = source.get("game_id") or _box_game_id(folder)
            if not number:
                done["no_game_id"] += 1
                continue
            name = f"clips/{_safe(folder.name)}-{_safe(str(number))}.json"
            saved = archive.read_json(name, {})
            game, bad = _game(folder, f"mhl:{number}", source, saved, checksums)
        except UNREADABLE:
            done["unreadable"] += 1
            continue
        game["folder"] = folder.relative_to(rams).as_posix()
        done["games"] += 1
        done["bad_clips"] += bad
        done["changed"] += archive.put_json(name, game)
    return done


def _json(path: Path) -> dict:
    return json.loads(path.read_bytes()) if path.is_file() else {}


def _box_game_id(folder: Path):
    box = _json(folder / "data/game_metadata.json").get("box_score") or {}
    return (box.get("_amherst_display") or {}).get("game_id")


def _safe(text: str) -> str:
    return re.sub(r"[^A-Za-z0-9_-]+", "_", text)


def _game(folder: Path, game: str, source: dict, saved: dict, checksums: Checksums) -> tuple[dict, int]:
    """One folder's record, and how many of its goal clips could not be understood."""
    path = folder / "data/clips_manifest.json"
    data = path.read_bytes()
    manifest_sha = hashlib.sha256(data).hexdigest()
    added_at = (saved["added_at"] if saved.get("manifest_sha256") == manifest_sha else int(path.stat().st_mtime))
    earlier = {c["path"]: c for c in saved.get("clips", []) if c["path"]}
    clips, bad = [], 0
    for entry in json.loads(data)["clips"]:
        if entry.get("type") != "goal":
            continue
        try:
            clips.append(_clip(folder, entry, earlier, checksums))
        except UNREADABLE:
            bad += 1
    return {"game": game, "folder": None, "added_at": added_at, "manifest_sha256": manifest_sha,
            "media": _media(folder, game, source, saved.get("media"), checksums),
            "clips": clips, "anchors": _anchors(folder)}, bad


def _media(folder: Path, game: str, source: dict, saved: dict | None, checksums: Checksums) -> dict:
    """The source recording. Once hashed it keeps its id, size and length, even after it is deleted."""
    video = source.get("watch_rams_video_path")
    if video and Path(video).is_file():
        sha = checksums.of(Path(video))
        duration = saved["duration_s"] if saved and saved["id"] == sha else None
        return {"id": sha, "path": video, "bytes": Path(video).stat().st_size,
                "duration_s": duration if duration is not None else probe(Path(video)), "state": "kept"}
    if saved and not saved["id"].startswith("lost:"):
        return saved | {"state": "deleted"}
    return {"id": f"lost:{game}", "path": video or str(folder / "source"), "bytes": None, "duration_s": None,
            "state": "deleted"}


def _clip(folder: Path, entry: dict, earlier: dict, checksums: Checksums) -> dict:
    moment = float(entry["video_time"])
    cut = folder / entry["path"] if entry.get("path") else None
    clip = {"period": int(entry["period"]), "at": seconds(entry["time"]), "team": entry.get("team"),
            "start_s": max(0, moment - float(entry["before_seconds"])),
            "end_s": moment + float(entry["after_seconds"]), "moment_s": moment,
            "path": str(cut) if cut else None, "sha256": None, "bytes": None}
    if clip["at"] is None:
        raise ValueError("a goal clip with no game time")
    if cut and cut.is_file():
        clip["sha256"], clip["bytes"] = checksums.of(cut), cut.stat().st_size
    else:
        before = earlier.get(clip["path"], {})
        clip["sha256"], clip["bytes"], clip["missing"] = before.get("sha256"), before.get("bytes"), True
    return clip


def _anchors(folder: Path) -> list[dict]:
    """Points where the matcher read the game clock in the recording."""
    try:
        entries = _json(folder / "data/event_matching_log.json").get("entries") or []
    except UNREADABLE:
        return []
    anchors = []
    for entry in entries:
        offset = (entry.get("match_result") or {}).get("video_time")
        event = entry.get("event") or {}
        period, elapsed = event.get("period"), event.get("time_elapsed_seconds")
        if offset and period is not None and elapsed is not None:
            anchors.append({"offset_s": offset, "period": int(period), "elapsed_s": int(elapsed)})
    return anchors


# --- load ----------------------------------------------------------------

def load(b: Db, archive: Archive) -> None:
    """Recordings, clips and anchors for known games, then a 'missing' clip for every MHL goal with none."""
    for path in archive.files("clips/*.json"):
        saved = archive.read_json(archive.name(path))
        if b.one("SELECT 1 FROM games WHERE id = ?", saved["game"]) is None:
            continue
        b.read(archive, path, "clips", "clip-manifest", captured_at=saved["added_at"])
        _load_game(b, saved)
    _load_missing(b)


def _load_game(b: Db, saved: dict) -> None:
    game, media = saved["game"], saved["media"]
    b.put("media", ("id",), id=media["id"], origin="flo", path=media["path"], bytes=media["bytes"],
          duration_s=media["duration_s"], added_at=saved["added_at"], state=media["state"])
    for clip in saved["clips"]:
        _load_clip(b, game, media["id"], clip)
    for anchor in saved["anchors"]:
        b.put("media_anchors", ("media", "offset_s"), media=media["id"], offset_s=anchor["offset_s"], game=game,
              period=anchor["period"], elapsed_s=anchor["elapsed_s"], method="scorebug clock")


def _load_clip(b: Db, game: str, media: str, clip: dict) -> None:
    at = clip["at"]
    goal = b.one("SELECT e.id FROM events e JOIN teams t ON t.id = e.team WHERE e.game = ? AND e.kind = 'goal' "
                 "AND e.period = ? AND t.name = ? AND ABS(e.elapsed_s - ?) <= 30 "
                 "ORDER BY ABS(e.elapsed_s - ?), e.id LIMIT 1", game, clip["period"], clip["team"], at, at)
    start = clip["start_s"]
    end = max(start, clip["end_s"])              # a bad window is narrowed, never a failed build
    ready = clip["path"] and clip["sha256"] and not clip.get("missing")
    b.put("clips", ("id",), id=f"{game}:{clip['period']}:{at}:{media[:12]}", game=game, period=clip["period"],
          elapsed_s=at, event=goal, reason=None if goal else "no goal within 30 s for that team", media=media,
          state="ready" if ready else "located", start_s=start, end_s=end,
          moment_s=min(max(clip["moment_s"], start), end), path=clip["path"], sha256=clip["sha256"],
          bytes=clip["bytes"])


def _load_missing(b: Db) -> None:
    goals = b.db.execute("SELECT e.id, e.game, e.period, e.elapsed_s FROM events e JOIN games g ON g.id = e.game "
                         "WHERE g.league = 'MHL' AND e.kind = 'goal' "
                         "AND NOT EXISTS (SELECT 1 FROM clips c WHERE c.event = e.id) ORDER BY e.id").fetchall()
    for event, game, period, at in goals:
        b.put("clips", ("id",), id=f"{event}:none", game=game, period=period, elapsed_s=at, event=event,
              state="missing", reason="no goal clip manifest imported for this game")

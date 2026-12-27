"""Where things are. Every path can be moved with an environment variable, so tests and drills never touch the live files."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

STATE = Path.home() / ".local/state"
SHARE = Path.home() / ".local/share"


def _path(name: str, default: Path) -> Path:
    return Path(os.environ.get(name) or default).expanduser()


def root() -> Path:
    """The private folder this package owns: sources/, hockey.sqlite, exports/, last-run.json."""
    return _path("HOCKEY_DB_ROOT", STATE / "amherst-display/hockey-db")


@dataclass(frozen=True)
class Origins:
    """Other projects' files, only ever read, and only by ``collect``. A build never looks here."""

    kb: Path                 # minor_hockey_kb's SQLite file
    grayjay_schedule: Path   # my-web-scrapers: one folder per run, each with snapshot.json
    grayjay_snapshot: Path   # the newest snapshot, as delivered to watch-rams
    grayjay_results: Path    # my-web-scrapers: <day>/<run>/results.json with raw/ beside it
    bluenose: Path           # folder with bluenose-state-*.json
    mhl_cache: Path          # watch-rams' HockeyTech cache snapshots, with index.json
    readings: Path           # canteen-ops' ScoreSight log
    rams_archive: Path       # watch-rams' recordings and cut clips (a mounted disk)
    mhl_standings: Path | None = None   # the Game TV board's board.json, refreshed every minute
    localgame_logos: Path | None = None # daily GrayJay team logo drops

    @classmethod
    def from_env(cls) -> "Origins":
        grayjay = _path("HOCKEY_DB_GRAYJAY_DIR", SHARE / "curlys-runtimes/my-web-scrapers/output/grayjay")
        return cls(
            kb=_path("HOCKEY_DB_KB", SHARE / "amherst-display/minor-hockey-kb/kb.sqlite"),
            grayjay_schedule=grayjay / "schedule",
            grayjay_snapshot=_path("HOCKEY_DB_GRAYJAY_SNAPSHOT", SHARE / "watch-rams/localgame/grayjay-snapshot.json"),
            grayjay_results=grayjay / "results",
            bluenose=_path("HOCKEY_DB_BLUENOSE_DIR", STATE / "watch-rams"),
            mhl_cache=_path("HOCKEY_DB_MHL_DIR", STATE / "watch-rams/mhl-cache/snapshots"),
            readings=_path("HOCKEY_DB_READINGS", STATE / "canteen-scoresight/verify.jsonl"),
            rams_archive=_path("HOCKEY_DB_RAMS_DIR", Path("/mnt/rams-archive/watch-rams")),
            mhl_standings=_path("HOCKEY_DB_MHL_STANDINGS", SHARE / "watch-rams/game-board/data/board.json"),
            localgame_logos=_path("HOCKEY_DB_LOCALGAME_LOGOS", SHARE / "watch-rams/localgame/logos"),
        )

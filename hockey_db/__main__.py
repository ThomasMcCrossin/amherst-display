"""python3 -m hockey_db <command>. See docs/hockey-db.md."""

from __future__ import annotations

import argparse
import json
import sys
import time
import traceback
from pathlib import Path

from hockey_db import backup, build, config, export, facts, mhl_board, queries
from hockey_db.archive import Archive
from hockey_db.sources import bluenose, board, clips, decisions, grayjay, kb, mhl

COLLECTED = {"kb": kb, "grayjay": grayjay, "bluenose": bluenose, "mhl": mhl, "board": board, "clips": clips}


# What has to be there for a source to count as read. Without it nothing is copied and the run says so.
NEEDED = {"kb": lambda o: o.kb, "grayjay": lambda o: o.grayjay_snapshot, "bluenose": lambda o: o.bluenose,
          "mhl": lambda o: o.mhl_cache, "board": lambda o: o.readings, "clips": lambda o: o.rams_archive / "highlights"}


def where(error: BaseException) -> str:
    """The kind of error and the line, never its text: that can quote a child's name."""
    frame = traceback.extract_tb(error.__traceback__)[-1]
    return f"{type(error).__name__} at {Path(frame.filename).name}:{frame.lineno}"


def collect(archive: Archive, only: list[str] | None = None) -> dict:
    """Every source on its own: one that fails leaves its saved files as they were, and the rest go on."""
    origins, done = config.Origins.from_env(), {}
    for name, source in COLLECTED.items():
        if only and name not in only:
            continue
        try:
            if NEEDED[name](origins).exists():   # raises when a disk is failing
                done[name] = source.collect(archive, origins)
            else:
                done[name] = {"failed": "the source is not there"}
        except Exception as error:
            done[name] = {"failed": where(error)}
    return done


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="hockey_db", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="the nightly job: collect, rebuild, export, back up")
    run.add_argument("--no-backup", action="store_true")
    command = commands.add_parser("collect", help="copy other projects' files into the private archive")
    command.add_argument("source", nargs="*", help=f"any of: {', '.join(COLLECTED)}")
    command = commands.add_parser("rebuild", help="rebuild the database from the archive and swap it in")
    command.add_argument("--allow-fewer", action="store_true", help="accept far fewer games than the last build")
    commands.add_parser("verify", help="rebuild twice elsewhere and compare both with the live file")
    commands.add_parser("export", help="write the reader export files (game-times, minor-facts, mhl-board)")
    for module in (grayjay, decisions, queries, facts, mhl_board, backup):
        module.add_commands(commands)
    args = parser.parse_args(argv)
    if unknown := set(getattr(args, "source", None) or []) - COLLECTED.keys() if args.command == "collect" else None:
        parser.error(f"no such source: {', '.join(sorted(unknown))}")
    root = config.root()
    archive = Archive(root / "sources")
    try:
        result = args.run(args, root, archive) if hasattr(args, "run") else own(args, root, archive)
    except build.Refused as refused:
        result = {"status": "refused", "reason": str(refused)}
    except Exception as error:
        result = {"status": "failed", "reason": where(error)}
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result.get("status", "ok") == "ok" else 1


def own(args, root: Path, archive: Archive) -> dict:
    database = root / "hockey.sqlite"
    if args.command == "verify":
        return build.verify(archive, database)
    with build.only_writer(root):
        if args.command == "collect":
            return outcome(collect=collect(archive, args.source))
        if args.command == "rebuild":
            return {"status": "ok", "sha256": build.rebuild(archive, database, allow_fewer=args.allow_fewer),
                    "rows": build.tables(database)}
        if args.command == "export":
            return outcome(export=export.write_feeds(database, root / "exports"))
        return nightly(args, root, archive, database)


def nightly(args, root: Path, archive: Archive, database: Path) -> dict:
    started = int(time.time())
    steps = {"collect": collect(archive)}
    try:
        steps["rebuild"] = {"sha256": build.rebuild(archive, database), "rows": build.tables(database)}
    except build.Refused as refused:
        steps["rebuild"] = {"failed": str(refused)}
    except Exception as error:
        steps["rebuild"] = {"failed": where(error)}
    if "failed" not in steps["rebuild"]:
        try:
            steps["export"] = export.write_feeds(database, root / "exports")
        except Exception as error:
            steps["export"] = {"failed": where(error)}
        try:
            assets_root = config.Origins.from_env().kb.parent / "assets"
            auto = archive.read_json(kb.AUTO_LOGOS) or {}
            db = build.read_only(database)
            try:
                steps["logos"] = {
                    "missing": queries.missing_logos(db, now=started, assets_root=assets_root),
                    "picked_up": auto.get("picked_up", []),
                    "doubtful": auto.get("doubtful", []),
                }
            finally:
                db.close()
        except Exception as error:
            steps["logos"] = {"warning": where(error)}
    if not args.no_backup:   # also after a failed build: the sources are what matters
        try:
            steps["backup"] = backup.push(archive)
        except build.Refused as refused:
            steps["backup"] = {"failed": str(refused)}
        except Exception as error:
            steps["backup"] = {"failed": where(error)}
    result = outcome(**steps) | {"started_at": started, "finished_at": int(time.time())}
    Archive(root).put_json("last-run.json", result)
    return result


def _failed(part) -> bool:
    """Whether this step, or any feed inside it, says it failed."""
    return isinstance(part, dict) and ("failed" in part or any(map(_failed, part.values())))


def outcome(**steps) -> dict:
    failed = [name for name, step in steps.items() if _failed(step)]
    return {"status": "partial" if failed else "ok", "failed": failed, **steps}


if __name__ == "__main__":
    sys.exit(main())

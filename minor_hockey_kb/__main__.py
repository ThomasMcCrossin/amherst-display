"""Manage a local minor hockey KB and sync configured HTTPS feeds."""

import argparse
import json
import sqlite3
from pathlib import Path

from . import KnowledgeBase, fetch, snapshot
from .sync import sync_feed


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path, help="SQLite file")
    commands = parser.add_subparsers(dest="command", required=True)

    catalog = commands.add_parser("catalog", help="upsert organizations and season teams")
    catalog.add_argument("file", type=Path)
    ingest = commands.add_parser("ingest", help="import a saved JSON payload")
    ingest.add_argument("file", type=Path)
    ingest.add_argument("--format", required=True, choices=("grayjay", "bluenose", "ccmha"))
    ingest.add_argument("--source", required=True)
    ingest.add_argument("--source-url")
    ingest.add_argument("--captured-at")

    lookup = commands.add_parser("lookup")
    lookup.add_argument("name")
    lookup.add_argument("--division", required=True)
    lookup.add_argument("--fuzzy", action="store_true")
    roster = commands.add_parser("roster")
    roster.add_argument("organization")
    games = commands.add_parser("games")
    h2h = commands.add_parser("h2h")
    h2h.add_argument("first")
    h2h.add_argument("second")
    h2h.add_argument("--organizations", action="store_true")
    export = commands.add_parser("export", help="write a read-only season board snapshot to stdout")
    sync = commands.add_parser("sync", help="conditionally sync one HTTPS JSON feed")
    sync.add_argument("--format", required=True, choices=("grayjay", "bluenose", "ccmha"))
    sync.add_argument("--source", required=True)
    sync.add_argument("--url", required=True)
    sync.add_argument("--timeout", type=float, default=fetch.DEFAULT_TIMEOUT)
    sync.add_argument("--max-bytes", type=int, default=fetch.DEFAULT_MAX_BYTES)
    sync.add_argument("--snapshot", type=Path)
    sync.add_argument("--asset-root", type=Path, default=Path("."))
    validate_logos = commands.add_parser("validate-logos", help="check a season's logo references")
    validate_logos.add_argument("--asset-root", type=Path, default=Path("."))
    for command in (ingest, lookup, roster, games, h2h, export, sync, validate_logos):
        command.add_argument("--season", required=True)

    logo = commands.add_parser("logo")
    subject = logo.add_mutually_exclusive_group(required=True)
    subject.add_argument("--team")
    subject.add_argument("--organization")
    logo.add_argument("--asset-root", type=Path)
    args = parser.parse_args(argv)

    if args.command == "sync":
        result = sync_feed(args.db, url=args.url, format=args.format, source=args.source, season=args.season,
                           timeout=args.timeout, max_bytes=args.max_bytes, output=args.snapshot,
                           asset_root=args.asset_root)
        print(json.dumps(result, indent=2))
        return 2 if result["errors"] else 0

    try:
        with KnowledgeBase(args.db, read_only=args.command in ("export", "validate-logos")) as kb:
            if args.command == "catalog":
                kb.import_catalog(json.loads(args.file.read_bytes()))
                result = {"loaded": str(args.file)}
            elif args.command == "ingest":
                result = kb.ingest(
                    args.file.read_bytes(), format=args.format, source=args.source, season=args.season,
                    captured_at=args.captured_at, source_url=args.source_url,
                )
            elif args.command == "lookup":
                result = kb.lookup_team(args.name, season=args.season, division=args.division, fuzzy=args.fuzzy)
            elif args.command == "roster":
                result = kb.organization_roster(args.organization, season=args.season)
            elif args.command == "games":
                result = kb.games(season=args.season)
            elif args.command == "h2h":
                result = kb.head_to_head(
                    args.first, args.second, season=args.season, organizations=args.organizations,
                )
            elif args.command == "export":
                result = kb.export(season=args.season)
            elif args.command == "validate-logos":
                manifest = kb.export(season=args.season)["logos"]
                result = {"errors": snapshot.validate_logos(manifest, args.asset_root)}
            else:
                result = kb.logo(team=args.team, organization=args.organization, asset_root=args.asset_root)
    except (OSError, ValueError, sqlite3.Error, RuntimeError) as err:
        parser.exit(2, f"minor_hockey_kb: {err}\n")
    print(json.dumps(result, indent=2, sort_keys=args.command == "export"))
    return 2 if args.command in ("ingest", "validate-logos") and result["errors"] else 0


if __name__ == "__main__":
    raise SystemExit(main())

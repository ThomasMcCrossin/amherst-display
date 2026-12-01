"""Command-line access to local KB files. No network access is required."""

import argparse
import json
import sqlite3
from pathlib import Path

from . import KnowledgeBase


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
    for command in (ingest, lookup, roster, games, h2h, export):
        command.add_argument("--season", required=True)

    logo = commands.add_parser("logo")
    subject = logo.add_mutually_exclusive_group(required=True)
    subject.add_argument("--team")
    subject.add_argument("--organization")
    logo.add_argument("--asset-root", type=Path)
    args = parser.parse_args(argv)

    try:
        with KnowledgeBase(args.db, read_only=args.command == "export") as kb:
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
            else:
                result = kb.logo(team=args.team, organization=args.organization, asset_root=args.asset_root)
    except (OSError, ValueError, sqlite3.Error) as err:
        parser.exit(2, f"minor_hockey_kb: {err}\n")
    print(json.dumps(result, indent=2, sort_keys=args.command == "export"))
    return 2 if args.command == "ingest" and result["errors"] else 0


if __name__ == "__main__":
    raise SystemExit(main())

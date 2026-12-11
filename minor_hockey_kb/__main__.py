"""Manage a local minor hockey KB and sync configured HTTPS feeds."""

import argparse
import json
import os
import sqlite3
from pathlib import Path

from . import KnowledgeBase, brands, fetch, player_stats, snapshot, storylines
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

    boxscore = commands.add_parser("ingest-boxscore", help="import saved per-player game stats")
    boxscore.add_argument("--format", required=True, choices=player_stats.FORMATS)
    scoresight = commands.add_parser("ingest-scoresight", help="import saved ScoreSight observations")
    for detail in (boxscore, scoresight):
        detail.add_argument("file", type=Path)
        detail.add_argument("--game", required=True, help="canonical ID from the games command")
        detail.add_argument("--source", required=True)
        detail.add_argument("--source-url")
        detail.add_argument("--captured-at")

    leaders = commands.add_parser("scoring-leaders", help="rank a season team's scorers")
    leaders.add_argument("--team", required=True)
    leaders.add_argument("--limit", type=int, default=10)
    totals = commands.add_parser("player-totals", help="total one player's season or career stats")
    totals.add_argument("--season")
    streaks = commands.add_parser("player-streaks", help="show current and best scoring streaks")
    for query in (totals, streaks):
        query.add_argument("player", help="KB player ID, or external player ID with --source")
        query.add_argument("--source")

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
    export.add_argument("--leaders-limit", type=int, help="include up to this many scorers per team")
    export.add_argument("--scoresight-limit", type=int, help="include up to this many recent observations")
    stories = commands.add_parser("storylines", help="write offline pregame review candidates")
    stories.add_argument("--game", required=True, help="canonical upcoming game ID from games")
    stories.add_argument("--as-of", help="ISO 8601 timestamp with an explicit UTC offset (default: now)")
    stories.add_argument("--limit", type=int, default=8)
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
    for command in (ingest, lookup, roster, games, h2h, export, sync, validate_logos,
                    boxscore, scoresight, leaders, streaks, stories):
        command.add_argument("--season", required=True)

    logo = commands.add_parser("logo")
    subject = logo.add_mutually_exclusive_group(required=True)
    subject.add_argument("--team")
    subject.add_argument("--organization")
    logo.add_argument("--asset-root", type=Path)

    share = Path.home() / ".local/share/watch-rams"
    seed = commands.add_parser("brand-seed", help="seed brands from saved GrayJay data (offline)")
    seed.add_argument("--asset-root", required=True, type=Path, help="logo files are copied under here")
    seed.add_argument("--bluenose-teams", type=Path, default=share / "bluenose/teams.json")
    seed.add_argument("--ccmha-cache", type=Path, default=share / "localgame/schedule-cache.json")
    seed.add_argument("--ccmha-logos", type=Path, default=share / "localgame/logos")
    extract = commands.add_parser("brand-extract", help="extract colours from logos (logo or unset brands only)")
    extract.add_argument("--asset-root", required=True, type=Path)
    extract.add_argument("--redo", action="store_true", help="also recompute brands that already have colours")
    manual = commands.add_parser("brand-set", help="set colours, short name or wordmark by hand; seeds and extraction never overwrite them")
    manual.add_argument("--kind", required=True, choices=brands.KINDS)
    manual.add_argument("--subject", required=True, help="organization slug or team id")
    manual.add_argument("--primary")
    manual.add_argument("--secondary")
    manual.add_argument("--accent")
    manual.add_argument("--short-name")
    manual.add_argument("--wordmark")
    manual.add_argument("--note")
    brand_export = commands.add_parser("brand-export", help="write the Game TV brands file")
    brand_export.add_argument("--source", required=True, help="GrayJay host, e.g. ccmha.grayjayleagues.com")
    brand_export.add_argument("--season", help="season to export (default: the newest for the source)")
    brand_export.add_argument("--out", required=True, type=Path)
    args = parser.parse_args(argv)

    if args.command == "sync":
        result = sync_feed(args.db, url=args.url, format=args.format, source=args.source, season=args.season,
                           timeout=args.timeout, max_bytes=args.max_bytes, output=args.snapshot,
                           asset_root=args.asset_root)
        print(json.dumps(result, indent=2))
        return 2 if result["errors"] else 0

    if args.command.startswith("brand-"):
        return _brands(args, parser)

    read_only = args.command in (
        "export", "validate-logos", "scoring-leaders", "player-totals", "player-streaks", "storylines",
    )
    detail_import = args.command in ("ingest-boxscore", "ingest-scoresight")
    try:
        with KnowledgeBase(args.db, read_only=read_only, initialize=not detail_import) as kb:
            if args.command == "catalog":
                kb.import_catalog(json.loads(args.file.read_bytes()))
                result = {"loaded": str(args.file)}
            elif args.command == "ingest":
                result = kb.ingest(
                    args.file.read_bytes(), format=args.format, source=args.source, season=args.season,
                    captured_at=args.captured_at, source_url=args.source_url,
                )
            elif detail_import:
                options = dict(source=args.source, season=args.season, game=args.game,
                               captured_at=args.captured_at, source_url=args.source_url)
                raw = args.file.read_bytes()
                if args.command == "ingest-boxscore":
                    result = kb.ingest_boxscore(raw, format=args.format, **options)
                else:
                    result = kb.ingest_scoresight(raw, **options)
            elif args.command == "scoring-leaders":
                result = kb.scoring_leaders(season=args.season, team=args.team, limit=args.limit)
            elif args.command == "player-totals":
                result = kb.player_totals(args.player, season=args.season, source=args.source)
            elif args.command == "player-streaks":
                result = kb.player_streaks(args.player, season=args.season, source=args.source)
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
                result = kb.export(season=args.season, leaders_limit=args.leaders_limit,
                                   scoresight_limit=args.scoresight_limit)
            elif args.command == "storylines":
                result = storylines.query(kb, season=args.season, game_id=args.game,
                                          as_of_utc=args.as_of, limit=args.limit)
            elif args.command == "validate-logos":
                manifest = kb.export(season=args.season)["logos"]
                result = {"errors": snapshot.validate_logos(manifest, args.asset_root)}
            else:
                result = kb.logo(team=args.team, organization=args.organization, asset_root=args.asset_root)
    except (OSError, ValueError, sqlite3.Error, RuntimeError) as err:
        parser.exit(2, f"minor_hockey_kb: {err}\n")
    print(json.dumps(result, indent=2, sort_keys=args.command == "export"))
    return 2 if args.command in ("ingest", "validate-logos") and result["errors"] else 0


def _brands(args, parser):
    try:
        if args.command == "brand-export":
            with KnowledgeBase(args.db, read_only=True) as kb:
                result = brands.export_brands(kb.db, args.source, args.season)
            args.out.parent.mkdir(parents=True, exist_ok=True)
            temporary = args.out.with_name(args.out.name + ".tmp")
            temporary.write_text(json.dumps(result, indent=2, sort_keys=True, ensure_ascii=False) + "\n")
            os.replace(temporary, args.out)
            print(json.dumps({"out": str(args.out), "teams": len(result["teams"])}))
            return 0
        with KnowledgeBase(args.db) as kb, kb._write():
            if args.command == "brand-seed":
                result = {"bluenose": brands.seed_bluenose(kb.db, args.bluenose_teams, args.asset_root),
                          "ccmha": brands.seed_ccmha(kb.db, args.ccmha_cache, args.ccmha_logos, args.asset_root)}
                result["extract"] = brands.extract_brands(kb.db, args.asset_root)
            elif args.command == "brand-extract":
                result = brands.extract_brands(kb.db, args.asset_root, redo=args.redo)
            else:
                brands.set_manual(kb.db, args.kind, args.subject, primary=args.primary,
                                  secondary=args.secondary, accent=args.accent, short_name=args.short_name,
                                  wordmark=args.wordmark, note=args.note)
                result = brands.get_brand(kb.db, args.kind, args.subject)
    except (OSError, ValueError, KeyError, sqlite3.Error, RuntimeError) as err:
        parser.exit(2, f"minor_hockey_kb: {err}\n")
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

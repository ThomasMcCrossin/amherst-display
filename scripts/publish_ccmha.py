#!/usr/bin/env python3
"""Publish ccmha_games.json: minor hockey games at Amherst Stadium, today and the next 7 days.

Reads the GrayJay snapshot already saved on this computer. It never contacts GrayJay: my-web-scrapers owns
the one daily fetch (my-web-scrapers#652). It commits one file to main with the host's own GitHub SSH key.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

SNAPSHOT = Path.home() / ".local/share/watch-rams/localgame/grayjay-snapshot.json"
ORIGIN = "git@github.com:ThomasMcCrossin/amherst-display.git"
FILE = "ccmha_games.json"
FEED = "grayjay_ccmha_main"
VENUE = "amherst stadium"
DAYS_AHEAD = 7
TOO_OLD = timedelta(hours=36)  # ccmha.html marks the schedule as old after the same time
ATTEMPTS = 3
HALIFAX = ZoneInfo("America/Halifax")


class Refused(Exception):
    """Nothing was published, and the file already online stays as it was."""


def build(snapshot: dict, now: datetime) -> dict:
    if snapshot.get("schema") != "grayjay_snapshot/v1":
        raise Refused("the snapshot has an unknown layout")
    if snapshot.get("complete", {}).get(FEED) is not True:
        raise Refused("the snapshot does not hold the whole schedule")
    captured = datetime.fromisoformat(snapshot["captured_at"])
    if now - captured > TOO_OLD:
        raise Refused(f"the snapshot is from {snapshot['captured_at']}, which is too old")
    today = now.astimezone(HALIFAX).date()
    last = today + timedelta(days=DAYS_AHEAD)
    if snapshot["window_end"] <= last.isoformat():  # that day itself is not in the snapshot
        raise Refused("the snapshot stops before the end of the week")

    games = []
    for row in snapshot["games"]:
        home, away = (row["team_a_name"] or "").strip(), (row["team_b_name"] or "").strip()
        if (row["feed"] != FEED or VENUE not in (row["venue_name"] or "").lower() or not (home and away)
                or not row["starts_at"] or not today.isoformat() <= row["day"] <= last.isoformat()):
            continue
        games.append({
            "league": (row["league_name"] or "CCMHA").strip(),
            # GrayJay lists the visitor first. The file has always called that side home_team; readers rely on it.
            "home_team": home,
            "away_team": away,
            "start": row["starts_at"],
            "end": row["ends_at"],
            "location": row["venue_name"],
            "source": "ccmha",
        })
    games.sort(key=lambda game: (datetime.fromisoformat(game["start"]), game["league"], game["home_team"]))
    captured_utc = captured.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    return {"generated_at": captured_utc, "timezone": "America/Halifax", "games": games}


def publish(payload: dict, origin: str) -> str:
    """Commit the file on top of main. Another push in between means starting again from the new main."""
    text = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"
    for _ in range(ATTEMPTS):
        with tempfile.TemporaryDirectory(prefix="ccmha-games-") as folder:
            # Only the history tip and the one file are downloaded, not the repository's images.
            _git(None, "clone", "-q", "--depth=1", "--filter=blob:none", "--no-checkout", "--branch=main", origin, folder)
            online = _git(folder, "show", f"HEAD:{FILE}")
            if online == text:
                return "unchanged"
            if datetime.fromisoformat(json.loads(online)["generated_at"]) > datetime.fromisoformat(payload["generated_at"]):
                return "newer_online"
            blob = _git(folder, "hash-object", "-w", "--stdin", stdin=text).strip()
            _git(folder, "read-tree", "HEAD")
            _git(folder, "update-index", "--cacheinfo", f"100644,{blob},{FILE}")
            # [skip ci] skips the test workflow. GitHub Pages still publishes the commit.
            _git(folder, "-c", "user.name=amherst-display", "-c", "user.email=actions@users.noreply.github.com",
                 "commit", "-q", "--no-verify", "-m", "chore: minor hockey games from the shared snapshot [skip ci]")
            try:
                _git(folder, "push", "-q", "origin", "HEAD:refs/heads/main")
                return "published"
            except subprocess.CalledProcessError as error:
                failure = error
    raise failure


def _git(folder: str | None, *args: str, stdin: str | None = None) -> str:
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0", "GIT_SSH_COMMAND": "ssh -o BatchMode=yes"}
    return subprocess.run(["git", *args], cwd=folder, env=env, input=stdin, text=True, check=True,
                          stdout=subprocess.PIPE, timeout=120).stdout


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", type=Path, default=SNAPSHOT)
    parser.add_argument("--origin", default=ORIGIN)
    parser.add_argument("--dry-run", action="store_true", help="print the file and publish nothing")
    args = parser.parse_args(argv)
    try:
        payload = build(json.loads(args.snapshot.read_text()), datetime.now(timezone.utc))
        if args.dry_run:
            print(json.dumps(payload, indent=2, ensure_ascii=False))
            return 0
        status = publish(payload, args.origin)
    except Refused as reason:
        print(json.dumps({"status": "refused", "reason": str(reason)}))
        return 1
    print(json.dumps({"status": status, "games": len(payload["games"]), "generated_at": payload["generated_at"]}))
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Stage 1 (code): one packet directory per incident: incident.json + coarse contact sheets."""

from __future__ import annotations

import hashlib
import json
import re
import shutil
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import NamedTemporaryFile, mkdtemp
from typing import Any, Dict, List, Optional

from . import SKILL_DIR, frames
from .incidents import (
    BOUNDS, CLASS_RANK, COARSE, COARSE_ALERT_GOAL, ROUGH_CLASSES,
    build_incidents, clock_to_seconds, game_info, tv_proof_target,
)

PACKET_SCHEMA = "hockey-clip-review/incident@1"
GOAL_FOCUS = {"from": -10.0, "to": 2.0, "step": 0.5}
WHISTLE_FOCUS = {"from": -6.0, "to": 10.0, "step": 0.5}


def slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")


def video_duration(video: Path) -> float:
    out = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", str(video)],
                         capture_output=True, text=True, check=True)
    return float(out.stdout.strip())


def _neighbours(inc: Dict[str, Any], incidents: List[Dict[str, Any]], span: float) -> List[Dict[str, Any]]:
    out = []
    t0 = inc["video_time"]
    for o in incidents:
        if o is inc or o["video_time"] is None or abs(o["video_time"] - t0) > span:
            continue
        if o["kind"] == "goal":
            what = f"goal by {o['rows'][0].get('team')} ({o['rows'][0].get('scorer')})"
        else:
            what = "penalty: " + "; ".join(f"{r.get('team')} {r.get('infraction')}" for r in o["rows"][:3])
        out.append({"id": o["id"], "what": what, "period": o["period"], "time_elapsed": o["time_elapsed"],
                    "placed_t": round(o["video_time"] - t0, 1)})
    return out


def build_packet(inc: Dict[str, Any], game: Dict[str, Any], video: Path, duration: float, root: Path,
                 incidents: List[Dict[str, Any]], source_sha256: str) -> Optional[Path]:
    """Write (or reuse) the packet for one incident. None when the engine never placed it."""
    t0 = inc["video_time"]
    if t0 is None or (inc["kind"] == "penalty" and not 0 <= t0 < duration):
        return None
    pk = root / inc["id"]
    cls = inc["class"]
    before, after, step = COARSE_ALERT_GOAL if (cls == "goal" and game["scorebug_alert"]) else COARSE[cls]
    lo, hi = max(-t0, -before), min(duration - t0, after)
    if hi - lo < 10:  # placed outside what the recording covers
        return None
    p = int(inc["period"] or 0)
    el = clock_to_seconds(inc["time_elapsed"])
    remaining = None if el is None else max(0, (20 * 60 if p <= 3 else 5 * 60) - el)
    bounds = dict(BOUNDS[cls])
    bounds.update(engine_in=round(inc["engine_in"] - t0, 2), engine_out=round(inc["engine_out"] - t0, 2),
                  video_from=round(-t0, 2), video_to=round(duration - t0, 2))
    doc = {
        "schema": PACKET_SCHEMA, "incident_id": inc["id"], "kind": inc["kind"], "class": cls,
        "game": {k: game[k] for k in ("name", "date", "game_id")},
        "teams": {"home": game["home"], "away": game["away"]},
        "period": inc["period"], "time_elapsed": inc["time_elapsed"],
        "time_remaining": inc.get("time_remaining", None if remaining is None else f"{remaining // 60}:{remaining % 60:02d}"),
        "sheet_rows": inc["rows"],
        "video": str(video), "source_sha256": source_sha256, "video_duration": round(duration, 2), "anchor": round(float(t0), 2),
        "engine_window": {"in_t": bounds["engine_in"], "out_t": bounds["engine_out"], "source": inc["engine_source"]},
        "engine_match": inc["match"], "scorebug_alert": game["scorebug_alert"],
        "neighbours": _neighbours(inc, incidents, before + after + 60),
        "bounds": bounds,
        "coarse": {"from": round(lo, 2), "to": round(hi, 2), "step": step},
        "tools": {"python": sys.executable, "skill_dir": str(SKILL_DIR)},
    }
    # A goal clock stop is a search cue. Preserve the wide fallback for a late
    # or misplaced anchor and for the lead-in, celebration and identity cues.
    focus_name, focus_plan = "goal_focus", GOAL_FOCUS
    if cls in ROUGH_CLASSES:
        target = tv_proof_target(inc)
        if target:
            doc["tv_proof_target"] = target
        focus_name, focus_plan = "whistle_focus", WHISTLE_FOCUS
    if cls == "goal" or cls in ROUGH_CLASSES:
        doc[focus_name] = dict(focus_plan, **{
            "from": max(round(lo, 2), focus_plan["from"]),
            "to": min(round(hi, 2), focus_plan["to"]),
        })
    old = None
    if (pk / "incident.json").exists():
        try:
            old = json.loads((pk / "incident.json").read_text())
        except Exception:  # noqa: BLE001
            old = None
    sheets_ok = (bool(old) and old.get("anchor") == doc["anchor"] and old.get("coarse") == doc["coarse"]
                 and old.get("source_sha256") == source_sha256 and old.get("coarse_sheets")
                 and all((pk / s["path"]).is_file() for s in old["coarse_sheets"]))
    focus = doc.get(focus_name)
    focus_sheets = f"{focus_name}_sheets"
    focus_ok = (focus and old and old.get("source_sha256") == source_sha256 and old.get("anchor") == doc["anchor"]
                and old.get(focus_name) == focus and old.get(focus_sheets)
                and all((pk / s["path"]).is_file() for s in old[focus_sheets]))
    pk.mkdir(parents=True, exist_ok=True)
    generation = None
    temp_path = None
    try:
        if sheets_ok:
            doc["coarse_sheets"] = old["coarse_sheets"]
        if focus_ok:
            doc[focus_sheets] = old[focus_sheets]
        if not sheets_ok or (focus and not focus_ok):
            sheets_dir = pk / "sheets"
            sheets_dir.mkdir(exist_ok=True)
            generation = Path(mkdtemp(prefix="packet-", dir=sheets_dir))
            for name, plan, reuse in (("coarse", doc["coarse"], sheets_ok), (focus_name, focus, focus_ok)):
                if plan and not reuse:
                    spacing = plan["step"]
                    try:
                        fr = frames.extract(video, doc["anchor"] + plan["from"], doc["anchor"] + plan["to"], spacing)
                        sheets = frames.make_sheets(fr, doc["anchor"], generation, name, precise=spacing < 1)
                    except (OSError, subprocess.CalledProcessError) as exc:
                        if name == "coarse":
                            raise
                        print(f"{inc['id']}: {name.replace('_', ' ')} unavailable: {exc}", file=sys.stderr, flush=True)
                        sheets = []
                    doc[f"{name}_sheets"] = [
                        dict(s, path=str(Path(s["path"]).relative_to(pk)), step=spacing) for s in sheets
                    ]
        with NamedTemporaryFile(mode="w", dir=pk, delete=False) as temp:
            temp_path = Path(temp.name)
            json.dump(doc, temp, indent=2)
        temp_path.replace(pk / "incident.json")
    except Exception:
        if generation:
            shutil.rmtree(generation)
        if temp_path:
            temp_path.unlink(missing_ok=True)
        raise
    return pk


def build_packets(game_dir: Path, video: Path, root: Path, kinds: Optional[set] = None,
                  only: Optional[List[str]] = None, scorebug_alert: Optional[bool] = None, *,
                  tv_empty_net_windows: bool = False, packet_workers: int = 1) -> Dict[str, Any]:
    """All packets for one game. Returns {"game", "incidents", "packets": {id: path}, "unplaced": [...]}.

    scorebug_alert overrides the game dir's SCOREBOARD_ALERT.txt (e.g. a known-bad broadcast)."""
    game = game_info(game_dir)
    if scorebug_alert is not None:
        game["scorebug_alert"] = bool(scorebug_alert)
    duration = video_duration(video)
    incidents = build_incidents(game_dir, tv_empty_net_windows=tv_empty_net_windows, video_duration=duration)
    sel = [g for g in incidents if not kinds or g["kind"] in kinds or g["class"] in kinds
           or ("wanted" in kinds and g["class"] in ROUGH_CLASSES)]
    sel.sort(key=lambda g: -CLASS_RANK[g["class"]])
    if only:
        sel = [g for g in sel if any(g["id"].startswith(w) for w in only)]
    packets, unplaced = {}, []
    with video.open("rb") as source:
        source_sha256 = hashlib.file_digest(source, "sha256").hexdigest()
    def build(g):
        return build_packet(g, game, video, duration, root, incidents, source_sha256)

    # Each worker writes one incident directory. Keep this separate from
    # the model-call pool and cap concurrent decodes on the review host.
    with ThreadPoolExecutor(max_workers=max(1, min(2, packet_workers))) as pool:
        for g, pk in zip(sel, pool.map(build, sel)):
            if pk is None:
                unplaced.append(g["id"])
            elif g["engine_in"] is not None and g["video_time"] is not None:
                packets[g["id"]] = pk
    return {"game": game, "incidents": incidents, "selected": sel, "packets": packets, "unplaced": unplaced,
            "video_duration": duration}

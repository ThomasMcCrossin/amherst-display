#!/usr/bin/env python3
"""
Check every HockeyTech goal in a processed game against the source recording.

For each goal the pipeline matched, frames are pulled from the source video on both sides
of the matched time (the clip itself ends ~3 s after the goal, before the scorebug updates)
and a cheap vision model (configured explicitly, see scorebug_detect) reads the scorebug in
each frame and says whether a goal is visible. The verdict is then computed here, not by
the model:

  confirmed   the scoring team's score goes up by one across the goal time, the bug clock at
              the goal agrees with HockeyTech (remaining time, within tolerance), AND a frame
              inside the clip window shows the goal itself (puck in net, goal light, the scorer's
              celebration starting)
  score_only  score and clock agree but no frame inside the clip window shows the goal: the
              goal is in the game but maybe not in the clip (09-12 P1 3:58: anchor 34 s late,
              the shipped clip missed the goal). Look at it.
  visual      the bug was frozen, so only the picture could be checked, and it shows a goal
  suspect     the model's reads disagree with HockeyTech (score or clock); look at it
  unclear     the bug could not be read well enough to decide
  missed      HockeyTech has the goal, the recording covers that moment, but no clip was made
  not_recorded the goal happened outside what the recording covers (joined late, ended early)

Writes <game-dir>/data/goal_validation.json and prints a one-line summary per goal.

  .venv/bin/python scripts/validate_goal_clips.py --game-dir "Games/<game>" --video <recording.mp4>

Remove: delete this file; nothing imports it.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

import cv2

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from concurrent.futures import ThreadPoolExecutor  # noqa: E402

from pipeline_progress import progress  # noqa: E402
import vision_api  # noqa: E402
from scorebug_detect import DEFAULT_VISION_BASE_URL, DEFAULT_VISION_MODEL, _jpeg_data_url  # noqa: E402

# Seconds relative to the matched goal time. The bug usually updates the score within
# ~10-40 s of the goal (after the celebration / during the replay), but a Flo operator can
# take minutes (09-16: Valley's P2 goal was still 2-2 on the bug a minute later), so the
# late offsets reach further; any offset at or past the next goal is dropped.
OFFSETS = [-30, -12, -3, 0, 3, 8, 15, 35, 60, 120, 240]
# Celebrations peak ~5-15 s after the goal, so full pictures run past it; -12 covers the shot
# in a clip that starts well before the clock stop.
FULL_FRAME_OFFSETS = {-12, -3, 0, 3, 8, 15}
CLOCK_TOLERANCE_SECONDS = 6
PERIOD_SECONDS = 20 * 60


def _grab(cap, t: float):
    cap.set(cv2.CAP_PROP_POS_MSEC, max(0.0, t) * 1000.0)
    ok, frame = cap.read()
    return frame if ok else None


def _clock_seconds(text: Any) -> Optional[int]:
    m = re.match(r"^\s*(\d{1,2})[:.](\d{2})", str(text or ""))
    return int(m.group(1)) * 60 + int(m.group(2)) if m else None


def _team_key(name: str) -> str:
    # "West Kent Steamers" -> "steamers"; bugs show nicknames or 3-letter codes.
    return (name or "").strip().split()[-1].lower() if name else ""


def ask_vision(frames: List[Dict[str, Any]], goal: Dict[str, Any]) -> Dict[str, Any]:
    api_key = os.environ.get("SCOREBUG_VISION_API_KEY") or os.environ.get("DEEPSEEK_API_KEY")
    if not api_key:
        raise RuntimeError("no vision API key (DEEPSEEK_API_KEY or SCOREBUG_VISION_API_KEY)")
    base_url = (os.environ.get("SCOREBUG_VISION_BASE_URL") or DEFAULT_VISION_BASE_URL).rstrip("/")
    model = os.environ.get("SCOREBUG_VISION_MODEL") or DEFAULT_VISION_MODEL
    if not base_url or not model:
        raise RuntimeError("no vision provider configured (set SCOREBUG_VISION_BASE_URL and SCOREBUG_VISION_MODEL)")
    content: List[Dict[str, Any]] = [{"type": "text", "text": (
        "Frames from one hockey broadcast around a moment when a goal may have been scored. "
        "For each labelled frame, read the on-screen scorebug: both team labels with their "
        "scores, the period, and the game clock exactly as shown. Use null for anything not "
        "visible (replays and graphics often hide the bug). Full frames are included near the "
        "moment itself: for each full picture say whether it shows the goal itself (puck in or "
        "entering the net, goal light, scorer's celebration starting on the ice). A replay, a graphic, "
        "or ordinary play is not the goal."
    )}]
    for f in frames:
        content.append({"type": "text", "text": f'Frame "{f["label"]}" ({f["offset"]:+d} s), top band:'})
        content.append({"type": "image_url", "image_url": {"url": _jpeg_data_url(f["band"], width=1280)}})
        if f.get("full") is not None:
            content.append({"type": "text", "text": f'Frame "{f["label"]}" full picture:'})
            content.append({"type": "image_url", "image_url": {"url": _jpeg_data_url(f["full"], width=640)}})
    content.append({"type": "text", "text": (
        'Reply with JSON only: {"frames": [{"label": "...", "teams": [{"name": "...", "score": n}, '
        '{"name": "...", "score": n}] or null, "period": "..." or null, "clock": "m:ss" or null, '
        '"goal_on_screen": true/false/null (full pictures only, else null)}], '
        '"goal_visible": true/false/null, "notes": "one sentence"}'
    )})
    body: Dict[str, Any] = {
        "model": model,
        "temperature": 0,
        "response_format": {"type": "json_object"},
        "messages": [{"role": "user", "content": content}],
    }
    if "deepseek" in base_url:
        body["thinking"] = {"type": "disabled"}
    payload = vision_api.chat(base_url, api_key, body, 180)
    answer = json.loads(payload["choices"][0]["message"]["content"])
    return {"answer": answer, "usage": payload.get("usage", {}), "model": model}


def _label_matches(key: str, name: str) -> bool:
    return bool(key) and bool(name) and (key in name or name in key or name[:3] == key[:3])


def judge(event: Dict[str, Any], answer: Dict[str, Any], opponent: str = "",
          clip_window: Optional[tuple] = None) -> Dict[str, Any]:
    """Deterministic verdict from the model's per-frame reads.

    clip_window = (start, end) in seconds relative to the matched goal time; a goal only counts
    as visible in the clip when a full picture inside that window shows it.
    """
    key = _team_key(event.get("team", ""))
    other = _team_key(opponent)
    reads = {f.get("label"): f for f in answer.get("frames") or []}

    def score_for_team(read) -> Optional[int]:
        teams = [t for t in (read or {}).get("teams") or [] if isinstance(t.get("score"), int)]
        names = [str(t.get("name") or "").lower() for t in teams]
        for t, name in zip(teams, names):
            if _label_matches(key, name):
                return t["score"]
        # Bugs don't always use the nickname (09-16 showed Valley as "Red Wings"): with two
        # teams on the bug and the opponent recognised, the scorer is the other one.
        if len(teams) == 2 and other:
            hits = [i for i, name in enumerate(names) if _label_matches(other, name)]
            if len(hits) == 1:
                return teams[1 - hits[0]]["score"]
        return None

    before = [score_for_team(reads.get(f"t{o:+d}")) for o in OFFSETS if o < 0]
    after = [score_for_team(reads.get(f"t{o:+d}")) for o in OFFSETS if o > 3]
    before = [s for s in before if s is not None]
    after = [s for s in after if s is not None]
    score_ok = None
    if before and after:
        score_ok = max(after) == before[-1] + 1

    clock_ok, clock_diff = None, None
    expected = event.get("time_remaining_seconds")
    at_goal = [_clock_seconds(reads.get(f"t{o:+d}", {}).get("clock")) for o in (-3, 0, 3)]
    at_goal = [c for c in at_goal if c is not None]
    if expected is not None and at_goal and int(event.get("period") or 0) <= 3:
        clock_diff = min(abs(c - int(expected)) for c in at_goal)
        clock_ok = clock_diff <= CLOCK_TOLERANCE_SECONDS

    lo, hi = clip_window if clip_window else (-3.0, 3.0)
    in_clip = [o for o in sorted(FULL_FRAME_OFFSETS) if lo - 0.5 <= o <= hi + 0.5]
    seen = [reads.get(f"t{o:+d}", {}).get("goal_on_screen") for o in in_clip]
    if any(v is True for v in seen):
        visible_in_clip = True
    elif any(v is False for v in seen):
        visible_in_clip = False
    else:  # older answers without per-frame flags: only the aggregate is available
        visible_in_clip = answer.get("goal_visible") if not in_clip else None
    clocks_seen = [f.get("clock") for f in reads.values() if f.get("clock")]
    frozen_bug = len(clocks_seen) >= 4 and len(set(clocks_seen)) == 1
    if frozen_bug:
        # The bug itself is stuck (Flo operator), so neither score nor clock can confirm;
        # fall back on what the picture shows.
        verdict = "visual" if answer.get("goal_visible") else "unclear"
    elif score_ok is True and clock_ok is not False:
        # The bug proves the goal happened near here; only the picture proves it is in the clip.
        verdict = "confirmed" if visible_in_clip is True else "score_only"
    elif score_ok is False or clock_ok is False:
        verdict = "suspect"
    else:
        verdict = "unclear"
    return {"verdict": verdict, "frozen_bug": frozen_bug, "score_before": before, "score_after": after, "score_increment_ok": score_ok,
            "clock_at_goal": at_goal, "clock_diff_seconds": clock_diff, "clock_ok": clock_ok,
            "goal_visible": answer.get("goal_visible"), "goal_visible_in_clip": visible_in_clip,
            "clip_window_rel": [lo, hi], "notes": answer.get("notes")}


def _covered(event: Dict[str, Any], readings: List[Dict[str, Any]]) -> bool:
    """True when scorebug readings in the goal's period bracket its remaining time."""
    remaining = event.get("time_remaining_seconds")
    clocks = [int(r["game_time_seconds"]) for r in readings
              if r.get("period") == event.get("period") and r.get("game_time_seconds") is not None]
    return remaining is not None and bool(clocks) and min(clocks) <= int(remaining) <= max(clocks)


def validate(game_dir: Path, video: Path, out: Optional[Path] = None) -> Dict[str, Any]:
    log = json.loads((game_dir / "data" / "event_matching_log.json").read_text())
    meta_path = game_dir / "data" / "game_metadata.json"
    info = (json.loads(meta_path.read_text()).get("game_info") or {}) if meta_path.exists() else {}
    teams = [str(info.get("home_team") or ""), str(info.get("away_team") or "")]
    readings_path = game_dir / "data" / "video_timestamps.json"
    readings = json.loads(readings_path.read_text()) if readings_path.exists() else []
    clips = json.loads((game_dir / "data" / "clips_manifest.json").read_text()).get("clips", [])
    clip_by_key = {(c.get("period"), c.get("time")): c for c in clips if c.get("type") == "goal"}
    cap = cv2.VideoCapture(str(video))
    results, usage = [], {"prompt_tokens": 0, "completion_tokens": 0}
    goals = [e for e in log.get("entries", []) if (e.get("event") or {}).get("type") == "goal"]
    progress.stage("validate", total=len(goals), detail="vision check per goal clip")
    jobs = []  # (row, event, clip, frames): frames grabbed serially (one reader), vision calls in parallel
    try:
        for entry in goals:
            event = entry.get("event") or {}
            clip = clip_by_key.get((event.get("period"), event.get("time_boxscore")))
            row: Dict[str, Any] = {"period": event.get("period"), "time_elapsed": event.get("time_boxscore"),
                                   "team": event.get("team"), "player": event.get("player"),
                                   "clip": (clip or {}).get("clip_filename")}
            results.append(row)
            if not clip:
                row.update(verdict="missed" if _covered(event, readings) else "not_recorded",
                           reason=(entry.get("match_result") or {}).get("unreliable_reason"))
                progress.tick(detail=f"P{row['period']} {row['time_elapsed']} {row['verdict']}")
                continue
            t0 = float(clip["video_time"])
            next_goal = min((float(c["video_time"]) for c in clips
                             if c.get("type") == "goal" and float(c.get("video_time") or 0) > t0 + 5), default=None)
            frames = []
            for o in OFFSETS:
                if next_goal is not None and o > 3 and t0 + o >= next_goal - 5:
                    continue
                frame = _grab(cap, t0 + o)
                if frame is None:
                    continue
                band = frame[: max(1, int(frame.shape[0] * 0.22))]
                frames.append({"label": f"t{o:+d}", "offset": o, "band": band,
                               "full": frame if o in FULL_FRAME_OFFSETS else None})
            jobs.append((row, event, clip, frames))
    finally:
        cap.release()

    def check(job):
        row, event, clip, frames = job
        try:
            vision = ask_vision(frames, event)
        except Exception as exc:
            row.update(verdict="unclear", error=str(exc))
            return None
        finally:
            progress.tick(detail=f"P{row['period']} {row['time_elapsed']}")
        window = (-float(clip.get("before_seconds") or 15.0), float(clip.get("after_seconds") or 4.0))
        row.update(video_time=float(clip["video_time"]), **judge(event, vision["answer"], opponent=next(
            (t for t in teams if t and t != event.get("team")), ""), clip_window=window),
            reads=vision["answer"].get("frames"))
        return vision["usage"]

    with ThreadPoolExecutor(max_workers=max(1, int(os.environ.get("VALIDATE_WORKERS", "4") or 4))) as pool:
        for u in pool.map(check, jobs):
            for k in usage:
                usage[k] += int((u or {}).get(k) or 0)
    counts: Dict[str, int] = {}
    for r in results:
        counts[r["verdict"]] = counts.get(r["verdict"], 0) + 1
    report = {"game_dir": str(game_dir), "video": str(video), "counts": counts, "usage": usage, "goals": results}
    progress.finish(", ".join(f"{k} {v}" for k, v in sorted(counts.items())))
    (out or game_dir / "data" / "goal_validation.json").write_text(json.dumps(report, indent=2))
    return report


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--game-dir", required=True, type=Path)
    ap.add_argument("--video", required=True, type=Path)
    ap.add_argument("--out", type=Path, default=None, help="default: <game-dir>/data/goal_validation.json")
    args = ap.parse_args()
    report = validate(args.game_dir.resolve(), args.video.resolve(), args.out)
    for r in report["goals"]:
        extra = "" if r["verdict"] in ("missed", "not_recorded") else (
            f' score {r.get("score_before")}->{r.get("score_after")} clock_diff={r.get("clock_diff_seconds")}'
            f' visible={r.get("goal_visible")} in_clip={r.get("goal_visible_in_clip")}')
        print(f'{r["verdict"]:12} P{r["period"]} {r["time_elapsed"]} {r["team"]} {r["player"]}{extra}')
    print(f'counts={report["counts"]} usage={report["usage"]}')
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

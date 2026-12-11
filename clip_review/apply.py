"""
Stage 4: write overrides.json and feed the reviewed windows to clip cutting and reel building.

  override        the reviewer's (enforced) window replaces the engine's
  keep / unsure / rejected / no_verdict / held_for_human
                  the engine window stays (held ones are listed for a human)
  drop            the clip leaves the reel

Reel modes (default unchanged: goals only):
  goals            main reel = goals
  with-rough       main reel = goals + fights/majors in game order
  separate-rough   main reel = goals; a separate "rough stuff" reel = fights/majors
"""

from __future__ import annotations

import hashlib
import json
import math
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from . import REPO
from penalty_incidents import is_administrative_penalty, is_explicit_notable_penalty, penalty_minutes

from .incidents import CLASS_RANK, ROUGH_CLASSES, penalty_class, tv_proof_target

REEL_MODES = ("goals", "with-rough", "separate-rough")
ENGINE_WINDOW_STATUSES = {"keep", "unsure", "rejected", "no_verdict", "held_for_human"}


def cut_clip(video: Path, start: float, end: float, dest: Path) -> None:
    """Same encode settings as the engine's clip cutter (libx264/aac, faststart)."""
    if str(REPO) not in sys.path:
        sys.path.insert(0, str(REPO))
    import config  # noqa: WPS433
    from highlight_extractor.video_processor import source_audio_covers

    dest.parent.mkdir(parents=True, exist_ok=True)
    duration = max(0.05, float(end) - float(start))
    silence = not source_audio_covers(video, start, duration)
    sample_rate = int(getattr(config, "OUTPUT_AUDIO_SAMPLE_RATE", 48000) or 48000)
    cmd = [
        "nice", "-n", "10", "ffmpeg", "-v", "error", "-nostdin", "-y",
        "-ss", f"{float(start):.3f}", "-t", f"{duration:.3f}", "-i", str(video),
    ]
    if silence:
        cmd += ["-f", "lavfi", "-t", f"{duration:.3f}", "-i", f"anullsrc=channel_layout=stereo:sample_rate={sample_rate}"]
    cmd += ["-map", "0:v:0"]
    if silence:
        cmd += ["-map", "1:a:0", "-shortest"]
    else:
        cmd += ["-map", "0:a?"]
    cmd += [
        "-c:v", config.OUTPUT_CODEC, "-preset", config.OUTPUT_PRESET,
        "-crf", str(config.OUTPUT_CRF), "-c:a", config.OUTPUT_AUDIO_CODEC, "-b:a", config.OUTPUT_AUDIO_BITRATE,
        "-ar", str(config.OUTPUT_AUDIO_SAMPLE_RATE), "-pix_fmt", config.OUTPUT_PIXEL_FORMAT, "-threads", "3",
        "-movflags", "+faststart", "-avoid_negative_ts", "make_zero", str(dest),
    ]
    try:
        subprocess.run(cmd, check=True)
    except subprocess.CalledProcessError:
        dest.unlink(missing_ok=True)
        raise


def _primary_event(inc: Dict[str, Any]) -> Dict[str, Any]:
    if inc["kind"] == "goal" or len(inc["events"]) == 1:
        return dict(inc["events"][0])
    return dict(max(inc["events"], key=lambda e: (
        not is_administrative_penalty(e.get("infraction")), CLASS_RANK[penalty_class(e)],
        is_explicit_notable_penalty(e.get("infraction")), penalty_minutes(e.get("minutes")),
    )))


# official_goal basis (watch-rams#170): a goal HockeyTech placed on the scorebug clock does not
# need the reviewer to keep the engine window unchanged. It needs a reviewer that saw the goal,
# an adversary that checked the same final window, and an event time near the clock-stop anchor.
OFFICIAL_GOAL_MIN_MATCH = 0.9
OFFICIAL_GOAL_MIN_CONFIDENCE = 0.7
OFFICIAL_GOAL_MIN_LEAD_S = 3.0
OFFICIAL_GOAL_MIN_TAIL_S = 1.5
OFFICIAL_GOAL_MAX_ANCHOR_OFFSET_S = 15.0


def _num(value: Any) -> Optional[float]:
    if not isinstance(value, (int, float)) or isinstance(value, bool) or not math.isfinite(value):
        return None
    return float(value)


def _official_goal_proof(result: dict, incident: dict, target: Dict[str, str]) -> dict | None:
    match = incident.get("match") or {}
    match_confidence = _num(match.get("confidence"))
    if (target["kind"] != "goal" or match_confidence is None or match_confidence < OFFICIAL_GOAL_MIN_MATCH
            or match.get("unreliable") or incident.get("video_time", True) is None
            or not result.get("source_sha256")):
        return None
    final = result.get("final") or {}
    verdict = result.get("verdict") or {}
    escalated = result.get("dispute") == "resolved_by_escalation"
    if (final.get("status") not in ("keep", "override") or verdict.get("decision") not in ("keep", "adjust")
            or verdict.get("event_visible") is not True or bool(final.get("escalated")) != escalated
            or bool(result.get("escalated_to")) != escalated):
        return None
    valid = {s["step"] for s in result.get("steps", []) if s.get("valid") and not s.get("cache_override")}
    in_t, out_t, event_t = _num(final.get("in_t")), _num(final.get("out_t")), _num(verdict.get("event_t"))
    confidence = _num(verdict.get("confidence"))
    if None in (in_t, out_t, event_t, confidence) or confidence < OFFICIAL_GOAL_MIN_CONFIDENCE or confidence > 1:
        return None
    if (event_t - in_t < OFFICIAL_GOAL_MIN_LEAD_S or out_t - event_t < OFFICIAL_GOAL_MIN_TAIL_S
            or abs(event_t) > OFFICIAL_GOAL_MAX_ANCHOR_OFFSET_S):
        return None
    if escalated:
        if "r3" not in valid:
            return None
    else:
        round_ = "2" if result.get("dispute") == "resolved_by_second_review" else "1" if result.get("dispute") == "none" else None
        if round_ is None:
            return None
        adversary = "a" + round_
        checked = result.get(adversary) or {}
        reviewed = result.get("r" + round_ + "_final") or {}
        adv_confidence = _num(checked.get("confidence"))
        if (checked.get("agree") is not True or checked.get("objections") or not {"r" + round_, adversary} <= valid
                or adv_confidence is None or adv_confidence < OFFICIAL_GOAL_MIN_CONFIDENCE
                or any(reviewed.get(k) is None or reviewed[k] != final.get(k) for k in ("in_t", "out_t"))):
            return None
        confidence = min(confidence, adv_confidence)
    return {"id": incident["id"].split("_", 1)[1], **target, "status": "proven", "confidence": confidence,
            "escalated": escalated, "basis": "official_goal"}


def game_tv_proof(result: dict, incident: dict) -> dict | None:
    """A visual proof of the kept engine window, else (goals only) the official_goal basis."""
    target = tv_proof_target(incident)
    if target is None:
        return None
    visual = _visual_proof(result, incident, target)
    return visual or _official_goal_proof(result, incident, target)


def _visual_proof(result: dict, incident: dict, target: Dict[str, str]) -> dict | None:
    """Only a validated, corroborated visual verdict on the kept engine window qualifies."""
    final = result.get("final") or {}
    verdict = result.get("verdict") or {}
    evidence = verdict.get("visible_evidence") or {}
    engine = result.get("engine_window") or {}
    if (not result.get("source_sha256") or final.get("status") != "keep" or verdict.get("decision") != "keep"
            or result.get("escalated_to") or final.get("escalated")
            or any(final.get(k) is None or final[k] != engine.get(k) for k in ("in_t", "out_t"))
            or verdict.get("event_visible") is not True or evidence.get("kind") != target["evidence"]
            or not str(evidence.get("identity") or "").strip()):
        return None
    round_ = "2" if result.get("dispute") == "resolved_by_second_review" else "1"
    adversary = "a" + round_
    valid = {s["step"] for s in result.get("steps", []) if s.get("valid") and not s.get("cache_override")}
    checked = result.get(adversary) or {}
    if (checked.get("agree") is not True or checked.get("visible_evidence_confirmed") is not True
            or not {"r" + round_, adversary} <= valid):
        return None
    confidence = verdict["confidence"]
    if not 0.9 <= confidence <= 1:
        return None
    t = evidence["t"]
    if not final["in_t"] < t < final["out_t"]:
        return None
    if not any(e["t"] == t and e["what"].strip() for e in verdict.get("evidence", [])):
        return None
    return {"id": incident["id"].split("_", 1)[1], **target,
            "status": "proven", "confidence": confidence, "escalated": False, "basis": "visual"}


def write_overrides(game_dir: Path, out_dir: Path, video: Path, incidents: List[Dict[str, Any]],
                    results: Dict[str, Dict[str, Any]], meta: Dict[str, Any]) -> Dict[str, Any]:
    rows = []
    for inc in incidents:
        r = results.get(inc["id"])
        final = (r or {}).get("final") or {}
        status = final.get("status") or ("unplaced" if inc["video_time"] is None else "not_reviewed")
        engine = None if inc["engine_in"] is None else {"in": round(inc["engine_in"], 2), "out": round(inc["engine_out"], 2)}
        if status == "override":
            window = {"in": final["in"], "out": final["out"]}
        elif status == "drop":
            window = None
        else:
            window = engine
        v = (r or {}).get("verdict") or {}
        rows.append({"incident_id": inc["id"], "kind": inc["kind"], "class": inc["class"], "period": inc["period"],
                     "time_elapsed": inc["time_elapsed"], "rows": inc["rows"], "status": status, "engine": engine,
                     "final": window, "event_video_time": final.get("event"), "decision": v.get("decision"),
                     "confidence": v.get("confidence"), "reason": v.get("reason"), "dispute": (r or {}).get("dispute"),
                     "objections": final.get("objections"), "clamps": final.get("clamps"), "errors": final.get("errors"),
                     "engine_clip": inc.get("clip_path"), "tv_proof": game_tv_proof(r or {}, inc)})
    doc = {"schema": "clip-review/overrides@1", "game_dir": str(game_dir), "video": str(video),
           "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S"), **meta, "incidents": rows,
           "held_for_human": [x["incident_id"] for x in rows if x["status"] == "held_for_human"],
           "dropped": [x["incident_id"] for x in rows if x["status"] == "drop"]}
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "overrides.json").write_text(json.dumps(doc, indent=2, default=str))
    return doc


def apply_overrides(game_dir: Path, out_dir: Path, video: Path, incidents: List[Dict[str, Any]], overrides: Dict[str, Any],
                    reel_mode: str = "goals", build: bool = False, reel_output_dir: Optional[Path] = None) -> Dict[str, Any]:
    """Cut reviewed clips, write reel manifests, optionally build the reels."""
    if reel_mode not in REEL_MODES:
        raise ValueError(f"reel mode must be one of {REEL_MODES}")
    by_id = {inc["id"]: inc for inc in incidents}
    goals, rough = [], []
    for row in overrides["incidents"]:
        inc = by_id[row["incident_id"]]
        if row["final"] is None:  # dropped, or never placed by the engine
            continue
        if inc["kind"] == "goal":
            goals.append(row)
        elif inc["class"] in ROUGH_CLASSES:
            rough.append(row)
    clips_dir = out_dir / "clips"
    entries: Dict[str, Dict[str, Any]] = {}
    for row in goals + (rough if reel_mode != "goals" else []):
        inc = by_id[row["incident_id"]]
        w = row["final"]
        engine_clip = game_dir / inc["clip_path"] if inc.get("clip_path") else None
        if row["status"] != "override" and engine_clip is not None and engine_clip.exists():
            path = engine_clip
        else:
            path = clips_dir / f"{inc['id']}.mp4"
            stamp = path.with_suffix(".window")
            want = f"{w['in']:.2f}-{w['out']:.2f}"
            if not (path.exists() and stamp.exists() and stamp.read_text() == want):
                cut_clip(video, w["in"], w["out"], path)
                stamp.write_text(want)
        ev = _primary_event(inc)
        if inc["kind"] == "penalty":
            # The Game TV scorer maps clip timestamps against the official elapsed clock.
            ev.update(period=inc["period"], time=inc["time_elapsed"])
        if inc["class"] == "scrum":  # one clip for the whole stoppage; overlays read these fields
            from penalty_incidents import scrum_summary
            ev.update(kind="scrum", penalties=inc["rows"], penalty_count=len(inc["rows"]),
                      infraction=scrum_summary(inc["rows"]), minutes=sum(penalty_minutes(r.get("minutes")) for r in inc["rows"]))
        ev.update(path=str(path), clip_filename=path.name, review_status=row["status"],
                  clip_video_start=w["in"], clip_video_end=w["out"],
                  video_time=row.get("event_video_time") or ev.get("video_time"))
        if row.get("tv_proof") and clips_dir.resolve().is_relative_to(game_dir.resolve()):
            # Export the kept window directly from the reviewed source. The normal
            # reel may reuse a clip built by a previous extraction or restore.
            tv_clip = clips_dir / f"{inc['id']}.tv.mp4"
            partial = tv_clip.with_suffix(".partial.mp4")
            cut_clip(video, w["in"], w["out"], partial)
            with partial.open("rb") as source:
                ev["tv_clip_sha256"] = hashlib.file_digest(source, "sha256").hexdigest()
            partial.replace(tv_clip)
            ev["tv_proof"] = row["tv_proof"]
            ev["tv_clip_path"] = tv_clip.resolve().relative_to(game_dir.resolve()).as_posix()
        entries[inc["id"]] = ev
    reels: Dict[str, List[Dict[str, Any]]] = {}
    order = lambda ids: sorted(ids, key=lambda i: entries[i]["clip_video_start"])  # noqa: E731
    goal_ids = [r["incident_id"] for r in goals if r["incident_id"] in entries]
    rough_ids = [r["incident_id"] for r in rough if r["incident_id"] in entries]
    reels["main"] = [entries[i] for i in order(goal_ids + (rough_ids if reel_mode == "with-rough" else []))]
    if reel_mode == "separate-rough":
        reels["rough_stuff"] = [entries[i] for i in order(rough_ids)]
    manifests = {}
    for name, items in reels.items():
        for i, e in enumerate(items, 1):
            e["index"] = i
        path = out_dir / f"reel_{name}.json"
        path.write_text(json.dumps({"reel_mode": reel_mode, "clips": items}, indent=2, default=str))
        manifests[name] = str(path)
    tv_manifest_sha = hashlib.sha256(Path(manifests["main"]).read_bytes()).hexdigest() if "main" in manifests else None
    built: Dict[str, Any] = {}
    if build:
        dest = reel_output_dir or game_dir / "output"
        for name, mpath in manifests.items():
            if not reels[name]:
                continue
            outp = dest / ("highlights_reviewed.mp4" if name == "main" else "highlights_rough_stuff.mp4")
            cmd = [sys.executable, str(REPO / "scripts" / "build_production_highlight_reel.py"), "--game-dir", str(game_dir),
                   "--clips-manifest", mpath, "--skip-major-approved", "--output", str(outp)]
            proc = subprocess.run(["nice", "-n", "10"] + cmd, cwd=REPO, capture_output=True, text=True)
            built[name] = {"output": str(outp), "ok": proc.returncode == 0,
                           "error": None if proc.returncode == 0 else (proc.stderr or proc.stdout)[-1500:]}
    return {"reel_mode": reel_mode, "manifests": manifests, "clips": {k: v["path"] for k, v in entries.items()}, "built": built, "tv_manifest_sha256": tv_manifest_sha}

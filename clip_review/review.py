"""
Stages 2-3: reviewer and adversary per incident, with the authority bounds enforced in code.

Flow per incident (results under <packet>/out/<contestant>/):
  r1 reviewer -> enforce -> [adversary a1 on the final clip]
     a1 agrees            -> accepted
     a1 disputes          -> r2 fresh reviewer with the objection -> enforce -> a2
        a2 agrees         -> accepted (r2)
        a2 disputes       -> r3 escalation reviewer (a stronger model) with the whole record -> enforce
           r3 valid       -> applied as final (no further challenge): resolved_by_escalation
           r3 fails / none-> held_for_human (engine window kept, escalation error recorded)
Malformed or invalid output is retried (with the check errors) up to `attempts` times.
Every role result is cached by (contestant identity, incident, prompt hash, run tag).
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from . import SKILL_DIR, checker, frames
from .incidents import current_bounds
from pipeline_progress import progress

ADVERSARY_CLASSES = {"goal", "major", "scrum", "fight"}


def prompt_hash(backend: Any, role: str) -> str:
    h = hashlib.sha256()
    h.update(backend.identity().encode())
    h.update(role.encode())
    for p in (SKILL_DIR / "SKILL.md", SKILL_DIR / "scripts" / "check_verdict.py", SKILL_DIR / "verdict.schema.json",
              Path(__file__).with_name("backends.py")):
        h.update(p.read_bytes())
    return h.hexdigest()[:16]


# ---------------------------------------------------------------------------------------
# enforcement: the code's authority over the reviewer
# ---------------------------------------------------------------------------------------
def enforce(verdict: Optional[Dict[str, Any]], incident: Dict[str, Any]) -> Dict[str, Any]:
    """Final window (relative + absolute) for a reviewer verdict, or the engine window."""
    incident = current_bounds(incident)
    b, anchor = incident["bounds"], float(incident["anchor"])
    eng = {"in_t": b["engine_in"], "out_t": b["engine_out"]}

    def out(status: str, w: Optional[Dict[str, float]], **kw: Any) -> Dict[str, Any]:
        res = {"status": status, "in_t": None, "out_t": None, "in": None, "out": None}
        if w:
            res.update(in_t=round(w["in_t"], 2), out_t=round(w["out_t"], 2), **{"in": round(anchor + w["in_t"], 2),
                                                                                "out": round(anchor + w["out_t"], 2)})
        res.update(kw)
        return res

    if not verdict:
        return out("no_verdict", eng)
    clamped, notes = checker.clamp(verdict, incident)
    errors, warnings = checker.check(clamped, incident)
    if errors:
        return out("rejected", eng, errors=errors, warnings=warnings)
    dec = clamped["decision"]
    if dec == "keep":
        return out("keep", eng, warnings=warnings)
    if dec == "unsure":
        return out("unsure", eng, warnings=warnings)
    if dec == "drop":
        return out("drop", None, warnings=warnings)
    t_in, t_out, ev = float(clamped["in_t"]), float(clamped["out_t"]), float(clamped["event_t"])
    trim = b.get("tail_trim")
    if trim is not None and not clamped.get("fight") and t_out - ev > trim:
        new_out = max(ev + trim, t_in + b["len_min"])
        if new_out < t_out:
            notes = list(notes) + [f"tail trimmed from {t_out - ev:.1f} s to {new_out - ev:.1f} s after the event (rule)"]
            t_out = new_out
    return out("override", {"in_t": t_in, "out_t": t_out}, clamps=notes, warnings=warnings,
               event_t=clamped.get("event_t"), event=round(anchor + float(clamped["event_t"]), 2), decision=dec)


def final_sheets(incident: Dict[str, Any], window: Dict[str, Any], dest: Path) -> List[Dict[str, Any]]:
    """Contact sheets of the proposed final clip (+-2 s margin), at most ~40 frames."""
    if window.get("in_t") is None:
        return []
    anchor, video = float(incident["anchor"]), Path(incident["video"])
    b = incident["bounds"]
    lo, hi = max(b["video_from"], window["in_t"] - 2.0), min(b["video_to"], window["out_t"] + 2.0)
    step = max(0.5, math.ceil((hi - lo) / 39 * 2) / 2)
    fr = frames.extract(video, anchor + lo, anchor + hi, step)
    return frames.make_sheets(fr, anchor, dest, "final", precise=step < 1)


def _final_evidence(incident: dict, final: dict, reviewed: dict, proof_dir: Path, tag: str) -> dict:
    """Keep full-window coverage and add an in-window close look at the goal."""
    if final.get("in_t") is None:
        return {"final_sheets": [], "focus_sheets": [], "claim_frame": None}
    proof_dir.mkdir(parents=True, exist_ok=True)
    manifest = proof_dir / "final.json"
    try:
        sheets = json.loads(manifest.read_text())
    except (FileNotFoundError, ValueError):
        sheets = []
    if not sheets or not all(Path(s["path"]).is_file() for s in sheets):
        manifest.unlink(missing_ok=True)
        sheets = final_sheets(incident, final, proof_dir)
        manifest.write_text(json.dumps(sheets))
    claim = reviewed.get("visible_evidence") or {}
    focus, claim_frame = [], None
    center = claim.get("t", reviewed.get("event_t"))
    b = incident["bounds"]
    lo = max(final["in_t"], b["video_from"])
    hi = min(final["out_t"], b["video_to"])
    if incident["class"] == "goal" and center is not None and lo < center < hi:
        video, anchor = Path(incident["video"]), float(incident["anchor"])
        # Leave a margin at the boundaries because evidence outside the clip
        # cannot prove what is visible inside it.
        start, end = max(lo + 0.25, center - 2), min(hi - 0.25, center + 2)
        try:
            nearby = frames.extract(video, anchor + start, anchor + end, 0.5)
            focus = frames.make_sheets(nearby, anchor, proof_dir, f"{tag}_focus", precise=True)
        except (OSError, subprocess.CalledProcessError) as exc:
            print(f"{incident['incident_id']} {tag}: goal focus unavailable: {exc}", file=sys.stderr, flush=True)
        if claim and lo + 0.1 < center < hi - 0.1:
            try:
                image = frames.grab(video, anchor + center)
                if image is not None:
                    path = proof_dir / f"{tag}_claim.jpg"
                    image.save(path, quality=90)
                    claim_frame = {"path": str(path), "t": center}
            except (OSError, subprocess.CalledProcessError) as exc:
                print(f"{incident['incident_id']} {tag}: cited frame unavailable: {exc}", file=sys.stderr, flush=True)
    return {"final_sheets": sheets, "focus_sheets": focus, "claim_frame": claim_frame}


# ---------------------------------------------------------------------------------------
# one role, cached, with retries
# ---------------------------------------------------------------------------------------
def _cached(path: Path, key: str, allow_any: bool) -> Optional[Dict[str, Any]]:
    meta = path.with_suffix(".meta.json")
    if path.exists() and meta.exists():
        try:
            m = json.loads(meta.read_text())
            # CLIP_REVIEW_CACHE_ANY=1 reuses a verdict made under an older prompt/command (the
            # bake-off adds incidents without re-paying for the old ones; enforce() still applies
            # today's floors to it).
            if m.get("ok") and (m.get("key") == key or (allow_any and os.environ.get("CLIP_REVIEW_CACHE_ANY") == "1")):
                return {"verdict": json.loads(path.read_text()), "stats": m.get("stats") or {}, "error": None,
                        "attempts": m.get("attempts"), "cached": True, "cache_override": m.get("key") != key,
                        "log": m.get("log"), "cache_key": key}
        except ValueError:
            pass
    return None


def run_role(backend: Any, role: str, packet: Path, out_dir: Path, tag: str, incident: Dict[str, Any],
             attempts: int = 3, *, allow_any_cache: bool = True, cache_salt: str = "",
             prepare: Optional[Callable[[], dict]] = None, **kw: Any) -> Dict[str, Any]:
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{tag}.json"
    packet_hash = hashlib.sha256((packet / "incident.json").read_bytes()).hexdigest()
    context = [hashlib.sha256(kw[k].read_bytes()).hexdigest()
               for k in ("objection_path", "escalation_path") if kw.get(k) is not None]
    key = "|".join([prompt_hash(backend, role), packet_hash, tag, cache_salt, *context])
    hit = _cached(path, key, allow_any_cache)
    if hit:
        return hit
    # A failed or interrupted refresh must never pair a new verdict with
    # the previous run's successful metadata.
    meta_path = path.with_suffix(".meta.json")
    meta_path.unlink(missing_ok=True)
    if prepare:
        kw.update(prepare())
    total: Dict[str, Any] = {}
    note, res, errors = "", None, []
    n = 0
    label = f"{incident['incident_id']} {tag} ({role}, {backend.name})"
    progress.note(label)
    print(f"{time.strftime('%H:%M:%S')} start {label}", flush=True)
    t_role = time.time()
    for n in range(1, attempts + 1):
        call = getattr(backend, "review" if role == "reviewer" else "adversary")
        res = call(packet, path, retry_note=note, **kw)
        for k, v in (res.get("stats") or {}).items():
            if isinstance(v, (int, float)) and not isinstance(v, bool) and k not in ("returncode",):
                total[k] = round((total.get(k) or 0) + v, 6)
            elif total.get(k) is None:
                total[k] = v
        v = res.get("verdict")
        if res.get("error") or v is None:
            errors = [res.get("error") or "no verdict"]
        elif not isinstance(v, dict) or v.get("role") != role:
            errors = [f"expected a {role} verdict"]
        else:
            if role == "reviewer":
                v2, _ = checker.clamp(v, incident) if not checker.schema_errors(v) else (v, [])
                errors, _w = checker.check(v2, incident)
            else:
                errors, _w = checker.check(v, incident)
        if not errors:
            break
        note = ("Your previous attempt failed the check: " + "; ".join(errors[:6]) +
                ". Write a corrected verdict and run check_verdict.py until it prints OK.")
    ok = not errors
    print(f"{time.strftime('%H:%M:%S')} {'done' if ok else 'FAILED'} {label} in {time.time() - t_role:.0f}s"
          + (f", attempt {n}" if n > 1 else "") + ("" if ok else f": {'; '.join(errors)[:200]}"), flush=True)
    meta = {"key": key, "ok": ok, "attempts": n, "errors": errors, "stats": total, "log": (res or {}).get("log"),
            "backend": backend.name, "role": role, "tag": tag, "at": time.strftime("%Y-%m-%dT%H:%M:%S")}
    meta_path.write_text(json.dumps(meta, indent=2))
    verdict = (res or {}).get("verdict")
    return {"verdict": verdict, "valid": ok, "stats": total, "error": None if ok else "; ".join(errors),
            "attempts": n, "cached": False, "log": meta["log"], "cache_key": key}


# ---------------------------------------------------------------------------------------
# one incident end to end
# ---------------------------------------------------------------------------------------
def review_incident(packet: Path, reviewer: Any, adversary: Optional[Any] = None, run_tag: str = "run1",
                    adversary_all: bool = False, attempts: int = 3, escalator: Optional[Any] = None) -> Dict[str, Any]:
    incident = current_bounds(json.loads((packet / "incident.json").read_text()))
    out_dir = packet / "out" / reviewer.name / run_tag
    t0 = time.time()
    res: Dict[str, Any] = {"incident_id": incident["incident_id"], "class": incident["class"], "kind": incident["kind"],
                           "reviewer": reviewer.name, "adversary": getattr(adversary, "name", None), "run": run_tag,
                           "engine_window": incident["engine_window"], "anchor": incident["anchor"],
                           "source_sha256": incident.get("source_sha256"), "steps": []}

    def step(name: str, r: Dict[str, Any]) -> None:
        res["steps"].append({"step": name, "valid": r.get("valid", r.get("error") is None), "error": r.get("error"),
                             "attempts": r.get("attempts"), "cached": r.get("cached"), "cache_override": r.get("cache_override"),
                             "stats": r.get("stats")})

    r1 = run_role(reviewer, "reviewer", packet, out_dir, "r1", incident, attempts=attempts)
    step("r1", r1)
    valid1 = r1.get("error") is None
    v1 = r1["verdict"] if valid1 else None
    final = enforce(v1, incident)
    res.update(r1=r1["verdict"], r1_final=final)
    res["final"], res["verdict"] = final, v1
    res["malformed"] = not valid1

    if adversary and (incident["class"] in ADVERSARY_CLASSES or adversary_all) and v1 is not None:
        adv_dir = packet / "out" / reviewer.name / run_tag / f"adv-{adversary.name}"
        a1 = _adversary(adversary, packet, adv_dir, "a1", incident, out_dir / "r1.json", final, attempts)
        step("a1", a1)
        res["a1"] = a1["verdict"] if a1.get("error") is None else None
        if res["a1"] is None:
            res["final"] = dict(enforce(None, incident), status="held_for_human", disputed=final,
                                adversary_error=a1.get("error"))
            res["dispute"] = "held_for_human"
        elif not a1["verdict"].get("agree"):
            objection = adv_dir / "objection_a1.json"
            objection.write_text(json.dumps(a1["verdict"], indent=2))
            r2 = run_role(reviewer, "reviewer", packet, adv_dir, "r2", incident, attempts=attempts, objection_path=objection,
                          objection=a1["verdict"], cache_salt=a1["cache_key"])
            step("r2", r2)
            v2 = r2["verdict"] if r2.get("error") is None else None
            final2 = enforce(v2, incident)
            res.update(r2=v2, r2_final=final2)
            a2 = _adversary(adversary, packet, adv_dir, "a2", incident, adv_dir / "r2.json", final2, attempts,
                            review_context=r2["cache_key"]) if v2 else None
            if a2:
                step("a2", a2)
                res["a2"] = a2["verdict"] if a2.get("error") is None else None
            if v2 is not None and (res.get("a2") or {}).get("agree"):
                res["final"], res["verdict"] = final2, v2
                res["dispute"] = "resolved_by_second_review"
            else:
                held = dict(enforce(None, incident), status="held_for_human",
                            disputed=final, objections=a1["verdict"].get("objections"))
                res["final"], res["dispute"] = held, "held_for_human"
                if escalator is not None:
                    _escalate(res, step, escalator, packet, adv_dir, incident, attempts, held,
                              {"r1": res.get("r1"), "r1_final": res.get("r1_final"), "a1": a1["verdict"],
                               "r2": v2, "r2_final": final2, "a2": (a2 or {}).get("verdict"),
                               "r2_error": r2.get("error"), "a2_error": (a2 or {}).get("error")})
        else:
            res["dispute"] = "none"
    res["wall_s"] = round(time.time() - t0, 1)
    tot: Dict[str, float] = {}
    tot_all: Dict[str, float] = {}
    for s in res["steps"]:
        for k in ("input_tokens", "output_tokens", "cache_read_tokens", "cost_usd", "wall_s"):
            v = (s.get("stats") or {}).get(k)
            if isinstance(v, (int, float)):
                tot_all[k] = round(tot_all.get(k, 0) + v, 6)
                if not s.get("cached"):
                    tot[k] = round(tot.get(k, 0) + v, 6)
    res["usage"] = tot  # spent by this invocation
    res["usage_original"] = tot_all  # what the verdicts cost when first produced (cache hits included)
    name = "result.json" if not adversary else f"result_adv-{adversary.name}.json"
    (out_dir / name).write_text(json.dumps(res, indent=2, default=str))
    return res


# statuses from enforce() that mean the escalation produced nothing usable
_ESCALATION_FAILED = {"no_verdict", "rejected"}


def _escalate(res: Dict[str, Any], step: Any, escalator: Any, packet: Path, adv_dir: Path, incident: Dict[str, Any],
              attempts: int, held: Dict[str, Any], record: Dict[str, Any]) -> None:
    """Still disputed after the second review: a stronger reviewer sees the same packet plus the whole
    dispute record and its enforced verdict is final. held_for_human only when the escalation fails."""
    esc_dir = adv_dir / f"esc-{escalator.name}"
    esc_dir.mkdir(parents=True, exist_ok=True)
    record_path = esc_dir / "dispute_record.json"
    record_path.write_text(json.dumps(record, indent=2, default=str))
    try:
        r3 = run_role(escalator, "reviewer", packet, esc_dir, "r3", incident, attempts=attempts,
                      escalation_path=record_path, objection=record.get("a2") or record.get("a1"))
    except Exception as exc:  # noqa: BLE001 - a failed escalation holds the clip, it never sinks the game
        r3 = {"verdict": None, "error": f"escalation crashed: {exc}", "attempts": 0, "cached": False, "stats": {}}
    step("r3", r3)
    v3 = r3["verdict"] if r3.get("error") is None else None
    final3 = enforce(v3, incident)
    res.update(r3=v3, r3_final=final3, escalated_to=escalator.name)
    if v3 is not None and final3["status"] not in _ESCALATION_FAILED:
        res["final"], res["verdict"] = dict(final3, escalated=True, disputed=held.get("disputed")), v3
        res["dispute"] = "resolved_by_escalation"
    else:
        err = r3.get("error") or f"escalation verdict unusable ({final3['status']}: {final3.get('errors')})"
        res["final"] = dict(held, escalation_error=err)
        res["escalation_error"] = err


def _adversary(adversary: Any, packet: Path, adv_dir: Path, tag: str, incident: Dict[str, Any], verdict_path: Path,
               final: Dict[str, Any], attempts: int, *, review_context: str = "") -> Dict[str, Any]:
    reviewed = verdict_path.read_bytes()
    verdict = json.loads(reviewed)
    window = f"{final.get('in_t')}|{final.get('out_t')}|{final['status']}"
    h = hashlib.sha256((packet / "incident.json").read_bytes())
    h.update(window.encode())
    h.update(Path(__file__).read_bytes())
    h.update(Path(frames.__file__).read_bytes())
    frame_key = h.hexdigest()[:24]
    salt = f"{frame_key}|{hashlib.sha256(reviewed).hexdigest()}|{review_context}"

    def prepare() -> dict:
        # Reuse the wide final sheets across rounds with the same window.
        # Bind them to the packet/source and extraction code, and keep each
        # round's event focus separate so its input remains auditable.
        proof_dir = adv_dir / f"frames-{frame_key}"
        evidence = _final_evidence(incident, final, verdict, proof_dir, tag)
        adv_input = adv_dir / f"{tag}_input.json"
        adv_input.write_text(json.dumps({
            "verdict_path": str(verdict_path), "final_status": final["status"],
            "final_in_t": final.get("in_t") or 0.0, "final_out_t": final.get("out_t") or 0.0,
            **evidence,
        }, indent=2))
        return {"adv_input": adv_input}

    # A cached agreement on a different visual claim cannot corroborate this one.
    allow_any_cache = not bool(verdict.get("visible_evidence"))
    return run_role(adversary, "adversary", packet, adv_dir, tag, incident, attempts=attempts,
                    prepare=prepare, cache_salt=salt, allow_any_cache=allow_any_cache)

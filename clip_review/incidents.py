"""Incidents (goals and grouped penalties) from an engine game dir, with the engine's clip windows."""

from __future__ import annotations

import json
import os
import re
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from . import REPO

sys.path.insert(0, str(REPO))
import config  # noqa: E402
from highlight_extractor.time_utils import game_clock_rules_from_context  # noqa: E402
from penalty_incidents import (  # noqa: E402
    NOTABLE_KINDS, SCRUM_CLOCK_TOLERANCE_S, cluster_by_stoppage,
    is_administrative_penalty, review_incident_kind,
)

# A goal clip must show the build-up: the in-point is never less than this many seconds
# before the goal (Tom, 2026-10-08, issue #21). Up to lead_max (45 s) when the play builds longer.
MIN_GOAL_LEAD_S = float(os.environ.get("CLIP_REVIEW_MIN_LEAD_S", "15"))
# ...except a quick goal: a won faceoff or a turnover right before it needs only this much
# (Tom, 2026-10-30: quick goals don't need the long build-up; built-up plays still get it).
MIN_QUICK_GOAL_LEAD_S = float(os.environ.get("CLIP_REVIEW_MIN_QUICK_LEAD_S", "6"))

# Authority bounds per incident class (seconds; *_t values relative to the anchor). The code
# clamps a reviewer's window into these and rejects a verdict that still breaks them.
BOUNDS: Dict[str, Dict[str, float]] = {
    "goal":  {"lead_min": MIN_GOAL_LEAD_S, "lead_min_quick": MIN_QUICK_GOAL_LEAD_S, "lead_max": 45, "tail_min": 8, "tail_max": 25, "len_min": 8, "len_max": 60,
              "near": 30, "relocate_max": 240, "drop_min_confidence": 0.8,
              "tail_min_replay": 5},
    "minor": {"lead_min": 1, "lead_max": 20, "tail_min": 2, "tail_max": 25, "len_min": 9, "len_max": 40,
              "near": 30, "relocate_max": 240, "drop_min_confidence": 0.6},
    "major": {"lead_min": 2, "lead_max": 45, "tail_min": 5, "tail_max": 60, "len_min": 10, "len_max": 90,
              "near": 45, "relocate_max": 360, "drop_min_confidence": 0.7},
    "scrum": {"lead_min": 2, "lead_max": 45, "tail_min": 5, "tail_max": 60, "len_min": 10, "len_max": 90,
              "near": 45, "relocate_max": 360, "drop_min_confidence": 0.7},
    "fight": {"lead_min": 2, "lead_max": 45, "tail_min": 5, "tail_max": 60, "len_min": 10, "len_max": 75,
              "near": 45, "relocate_max": 360, "drop_min_confidence": 0.7, "fight_pre": 10, "fight_post": 10},
}
# Rule-based tail trim (2026-10-08, judges flagged 34-38% of glm/lean clips too_long: dead air
# after the celebration or call). An override's out-point is cut to at most this many seconds
# after the event. CLIP_REVIEW_TAIL_TRIM=0 turns it off. Fights are bounded by fight_post instead.
TAIL_TRIM_ON = os.environ.get("CLIP_REVIEW_TAIL_TRIM", "1") != "0"
for _cls, _trim in (("goal", 16.0), ("minor", 12.0)):
    BOUNDS[_cls]["tail_trim"] = _trim
for _b in BOUNDS.values():
    _b.setdefault("fight_pre", 10)
    _b.setdefault("fight_post", 10)
    _b.setdefault("tail_min_replay", 2)


def current_bounds(incident: Dict[str, Any]) -> Dict[str, Any]:
    """The incident with today's authority floors applied to bounds a packet was built with
    (a packet written before a floor was raised still gets the new floor)."""
    cur = BOUNDS.get(incident.get("class") or "")
    b = incident.get("bounds") or {}
    if not cur:
        return incident
    nb = dict(b, lead_min=max(b.get("lead_min", 0), cur["lead_min"]))
    if "lead_min_quick" in cur:
        nb["lead_min_quick"] = cur["lead_min_quick"]
    if TAIL_TRIM_ON and "tail_trim" in cur:
        nb["tail_trim"] = cur["tail_trim"]
    else:
        nb.pop("tail_trim", None)
    return dict(incident, bounds=nb)

# Coarse contact-sheet range per class: (before, after, step). Scorebug-alert games search wider
# for goals because the anchor can be far off.
COARSE = {"goal": (75.0, 40.0, 1.0), "minor": (60.0, 25.0, 1.5), "major": (120.0, 120.0, 2.0), "scrum": (120.0, 120.0, 2.0),
          "fight": (120.0, 120.0, 2.0)}
COARSE_ALERT_GOAL = (120.0, 60.0, 1.5)
# Candidate coverage after the whistle. The wide search sheets still run to +120 s
# for late action and inaccurate clock anchors. The reviewer sets the actual out-point.
NOTABLE_TAIL_SECONDS = 45.0


def clock_to_seconds(text: Any) -> Optional[int]:
    m = re.match(r"^\s*(\d{1,2})[:.](\d{2})", str(text or ""))
    return int(m.group(1)) * 60 + int(m.group(2)) if m else None


def fmt_clock(sec: Optional[int]) -> str:
    return "?" if sec is None else f"{sec // 60}:{sec % 60:02d}"


def penalty_class(e: Dict[str, Any]) -> str:
    return review_incident_kind([(e.get("infraction"), e.get("minutes"))], [None])


CLASS_RANK = {"goal": 4, "fight": 3, "major": 2, "scrum": 1, "minor": 0}
# Classes that are consequential stoppages: rough-stuff reel, long windows, wider authority bounds.
ROUGH_CLASSES = NOTABLE_KINDS


def tv_proof_target(incident: Dict[str, Any]) -> Optional[Dict[str, str]]:
    if incident["kind"] == "goal":
        return {"kind": "goal", "evidence": "visible_goal"}
    if (incident["kind"] == "penalty" and incident.get("class") in ROUGH_CLASSES
            and incident.get("time_remaining", True) is not None):
        return {"kind": "other", "evidence": "visible_incident"}
    return None


def _penalized_players(rows: List[Dict[str, Any]]) -> List[Optional[tuple]]:
    """Use a team and jersey number when known, including on matching name-only rows."""
    identities = []
    numbers_by_name = defaultdict(set)
    for row in rows:
        team = str(row["team"] or "").strip().casefold()
        name = " ".join(str(row["player"] or "").casefold().split())
        if name in ("?", "unknown", "team", "bench"):
            name = ""
        number = str(row["number"] or "").strip().lstrip("#")
        number = str(int(number)) if number.isdecimal() else ""
        identities.append((team, name, number))
        if name and number:
            numbers_by_name[team, name].add(number)
    players = []
    for team, name, number in identities:
        known_numbers = numbers_by_name.get((team, name), set())
        if number:
            players.append((team, "number", number))
        elif len(known_numbers) == 1:
            players.append((team, "number", next(iter(known_numbers))))
        elif name and not known_numbers:
            players.append((team, "name", name))
        else:
            players.append(None)
    return players


def _review_stoppages(events, key):
    """Attach administrative rows to the nearest stoppage without letting them join two stops."""
    player_calls, administrative = [], []
    for event in events:
        (administrative if is_administrative_penalty(event.get("infraction")) else player_calls).append(event)
    clusters = cluster_by_stoppage(player_calls, key)
    stamps = [(index, *key(event)) for index, cluster in enumerate(clusters) for event in cluster]
    unattached = []
    for event in administrative:
        period, seconds = key(event)
        near = [(abs(seconds - clock), index) for index, p, clock in stamps
                if p == period and clock is not None and seconds is not None]
        distance, nearest = min(near, default=(float("inf"), -1))
        if distance <= SCRUM_CLOCK_TOLERANCE_S:
            clusters[nearest].append(event)
        else:
            unattached.append(event)
    return clusters + cluster_by_stoppage(unattached, key)


def game_info(game_dir: Path) -> Dict[str, Any]:
    meta_path = game_dir / "data" / "game_metadata.json"
    meta = json.loads(meta_path.read_text()) if meta_path.exists() else {}
    info = meta.get("game_info") or {}
    game_id = ""
    for rel, path in (("source/watch_rams_source.json", ("game_id",)), ("data/offline_run.json", ("game_id",)),
                      ("source/source_info.json", ("game", "game_id"))):
        try:
            node: Any = json.loads((game_dir / rel).read_text())
            for k in path:
                node = node.get(k)
            if node:
                game_id = str(node)
                break
        except Exception:  # noqa: BLE001
            continue
    return {"home": str(info.get("home_team") or ""), "away": str(info.get("away_team") or ""),
            "date": str(info.get("date") or ""), "game_id": game_id,
            "scorebug_alert": (game_dir / "data" / "SCOREBOARD_ALERT.txt").exists(), "name": game_dir.name}


def build_incidents(game_dir: Path, *, tv_empty_net_windows: bool = False,
                    video_duration: Optional[float] = None) -> List[Dict[str, Any]]:
    data = game_dir / "data"
    events = json.loads((data / "matched_events.json").read_text())
    manifest_path = data / "clips_manifest.json"
    clips = json.loads(manifest_path.read_text()).get("clips", []) if manifest_path.exists() else []
    clip_by_key = {(c.get("type"), c.get("period"), c.get("time")): c for c in clips}

    incidents: List[Dict[str, Any]] = []
    penalty_events = []
    for e in events:
        etype = e.get("type")
        if etype == "goal":
            vt = e.get("video_time")
            clip = clip_by_key.get(("goal", e.get("period"), e.get("time")))
            before = float((clip or {}).get("before_seconds") or e.get("before_seconds") or config.DEFAULT_CLIP_BEFORE_TIME)
            after = float((clip or {}).get("after_seconds") or e.get("after_seconds") or config.DEFAULT_CLIP_AFTER_TIME)
            source = "clips_manifest" if clip else "engine_default"
            clip_path = (clip or {}).get("path")
            if tv_empty_net_windows and e.get("empty_net"):
                # Empty-net goals often follow a short turnover or clear. Offer
                # that candidate before review. The agents can still hold it.
                before = min(before, 12.0)
                source = "empty_net_candidate"
                clip_path = None
            incidents.append({
                "kind": "goal", "class": "goal", "period": e.get("period"), "time_elapsed": e.get("time"),
                "video_time": vt, "engine_in": None if vt is None else vt - before, "engine_out": None if vt is None else vt + after,
                "engine_source": source,
                "clip_filename": (clip or {}).get("clip_filename"), "clip_path": clip_path,
                "rows": [{"team": e.get("team"), "scorer": e.get("scorer"), "assist1": e.get("assist1"),
                          "assist2": e.get("assist2"), "special": e.get("special"), "empty_net": e.get("empty_net")}],
                "events": [e], "match": {"confidence": e.get("match_confidence"), "refined_by": e.get("refined_by"),
                                         "unreliable": bool(e.get("match_unreliable"))},
            })
        elif etype == "penalty":
            penalty_events.append(e)
    # Penalties at one stoppage (same period, game clock within a few seconds) are one incident.
    metadata_path = data / "game_metadata.json"
    metadata = json.loads(metadata_path.read_text()) if penalty_events and metadata_path.exists() else {}
    box_score = (metadata.get("box_score") or {}).get("_amherst_display") or {}
    clock_rules = game_clock_rules_from_context({
        **(metadata.get("source_game_info") or {}), **(metadata.get("game_info") or {}),
        **box_score, **(box_score.get("game_info") or {}),
    })

    def _stoppage_key(e: Dict[str, Any]) -> Tuple[int, Optional[int]]:
        period = int(e["period"]) if str(e.get("period")).isdigit() else 0
        stamp = re.fullmatch(r"\s*(\d{1,2})[:.]([0-5]\d)\s*", str(e.get("time") or ""))
        seconds = None if stamp is None else int(stamp[1]) * 60 + int(stamp[2])
        if period < 1 or seconds is None or seconds > clock_rules.period_length_seconds(period):
            return period, None
        return period, seconds if config.BOX_SCORE_TIME_IS_ELAPSED else -seconds

    for cluster in _review_stoppages(penalty_events, _stoppage_key):
        first = cluster[0]
        anchor = next((e for e in cluster if e.get("video_time") is not None
                       and 0 <= e["video_time"]
                       and (video_duration is None or e["video_time"] < video_duration)), None)
        period, clock = _stoppage_key(first)
        length = clock_rules.period_length_seconds(period)
        elapsed = clock if config.BOX_SCORE_TIME_IS_ELAPSED or clock is None else length + clock
        elapsed_label = first.get("time")
        if elapsed is not None:
            elapsed_label = str(elapsed_label).strip().replace(".", ":") if config.BOX_SCORE_TIME_IS_ELAPSED else fmt_clock(elapsed)
        rows = []
        for e in cluster:
            player = e.get("player")
            name = player.get("name") if isinstance(player, dict) else player
            number = player.get("number") if isinstance(player, dict) else None
            rows.append({"team": e.get("team"), "player": name, "number": number,
                         "infraction": e.get("infraction"), "minutes": e.get("minutes")})
        cls = review_incident_kind([(r["infraction"], r["minutes"]) for r in rows], _penalized_players(rows))
        vt = anchor["video_time"] if anchor is not None else None
        if cls in ROUGH_CLASSES:
            before = config.SCRUM_BEFORE_SECONDS if cls == "scrum" else config.MAJOR_PENALTY_BEFORE_SECONDS
            after, source = NOTABLE_TAIL_SECONDS, f"review:{cls}"
        else:
            before, after, source = config.PENALTY_ALL_BEFORE_SECONDS, config.PENALTY_ALL_AFTER_SECONDS, "config:penalty_all"
        start, end = None, None
        if vt is not None:
            start, end = max(0.0, vt - before), vt + after
            if video_duration is not None:
                end = min(video_duration, end)
        matched = anchor or first
        incidents.append({
            "kind": "penalty", "class": cls, "period": period or first.get("period"),
            "time_elapsed": elapsed_label,
            "time_remaining": None if elapsed is None else fmt_clock(length - elapsed),
            "video_time": vt, "engine_in": start, "engine_out": end, "engine_source": source,
            "clip_filename": None, "clip_path": None, "rows": rows, "events": cluster,
            "match": {"confidence": matched.get("match_confidence"), "refined_by": matched.get("refined_by"),
                      "unreliable": bool(matched.get("match_unreliable"))},
        })
    incidents.sort(key=lambda g: (g["video_time"] is None, g["video_time"] or 0.0))
    for i, g in enumerate(incidents, 1):
        g["id"] = f"{i:02d}_{g['class']}_p{g['period']}_{str(g['time_elapsed']).replace(':', '-')}"
    return incidents


def describe(inc: Dict[str, Any], teams: Dict[str, Any]) -> str:
    """Plain-text game-sheet description (used by the api backend prompts)."""
    p = int(inc["period"] or 0)
    el = clock_to_seconds(inc["time_elapsed"])
    length = 20 * 60 if p <= 3 else 5 * 60
    remaining = inc.get("time_remaining", fmt_clock(None if el is None else max(0, length - el)))
    head = (f"Period {p}, {inc['time_elapsed']} elapsed ({remaining or '?'} left on the game clock). "
            f"Home: {teams.get('home', '?')}, away: {teams.get('away', '?')}.")
    lines = []
    for r in inc["rows"]:
        if inc["kind"] == "goal":
            assists = ", ".join(a for a in (r.get("assist1"), r.get("assist2")) if a)
            lines.append(f"GOAL by {r.get('team')}: {r.get('scorer')}" + (f" (assists: {assists})" if assists else "")
                         + (f" [{r['special']}]" if r.get("special") else "") + (" [empty net]" if r.get("empty_net") else ""))
        else:
            number = f" #{r['number']}" if r.get("number") else ""
            lines.append(f"PENALTY on {r.get('team')}: {r.get('player')}{number} - {r.get('infraction')} ({r.get('minutes')} min)")
    return head + "\n" + "\n".join(lines)

import copy
import json
from hashlib import sha256

import pytest

from clip_review import apply
from clip_review.apply import game_tv_proof
from clip_review.incidents import build_incidents


@pytest.fixture
def review():
    return {
        "source_sha256": "abc123",
        "final": {"status": "keep", "in_t": -20, "out_t": 10},
        "engine_window": {"in_t": -20, "out_t": 10},
        "verdict": {
            "decision": "keep",
            "event_visible": True,
            "confidence": 0.94,
            "visible_evidence": {"kind": "visible_goal", "t": -1, "identity": "White #17 scores on the 2–1 goal"},
            "evidence": [{"t": -1, "what": "The puck goes in off white #17's stick at the back post"}],
        },
        "a1": {"agree": True, "visible_evidence_confirmed": True},
        "steps": [{"step": "r1", "valid": True}, {"step": "a1", "valid": True}],
    }


INCIDENT = {"id": "04_goal_p1_8-06", "kind": "goal"}
FIGHT = {"id": "08_fight_p2_3-00", "kind": "penalty", "class": "fight"}


@pytest.fixture
def incident_review(review):
    review["verdict"].update(
        confidence=0.90,
        visible_evidence={"kind": "visible_incident", "t": 6, "identity": "White #17 fights red #8"},
        evidence=[{"t": 6, "what": "The two players drop their gloves and grab each other's jerseys"}],
    )
    return review


def test_game_tv_proof_requires_a_cited_live_incident_and_valid_corroboration(review):
    assert game_tv_proof(review, INCIDENT) == {
        "id": "goal_p1_8-06", "kind": "goal", "status": "proven",
        "confidence": 0.94, "escalated": False, "evidence": "visible_goal", "basis": "visual",
    }


@pytest.mark.parametrize(("section", "key", "value"), [
    ("final", "status", "override"),
    ("final", "status", "held_for_human"),
    ("final", "escalated", True),
    ("final", "in_t", -18),
    ("verdict", "decision", "adjust"),
    ("verdict", "confidence", 0.89),
    ("verdict", "event_visible", False),
    ("verdict", "visible_evidence", None),
    ("verdict", "evidence", [{"t": 2, "what": "Celebration"}]),
    ("a1", "agree", False),
    ("a1", "visible_evidence_confirmed", False),
])
def test_game_tv_proof_holds_unsafe_clips(review, section, key, value):
    review[section][key] = value
    assert game_tv_proof(review, INCIDENT) is None


def test_game_tv_proof_holds_failed_adversary_or_escalation(review):
    unresolved = copy.deepcopy(review)
    unresolved["steps"][1]["valid"] = False
    assert game_tv_proof(unresolved, INCIDENT) is None
    review["escalated_to"] = "escalation"
    assert game_tv_proof(review, INCIDENT) is None


def test_game_tv_proof_rejects_cache_bypass(review):
    review["steps"][0]["cache_override"] = True
    assert game_tv_proof(review, INCIDENT) is None


@pytest.mark.parametrize("incident_class", ["fight", "major", "scrum"])
def test_game_tv_emits_other_for_proven_notable_penalties(incident_review, incident_class):
    incident = dict(FIGHT, id=f"08_{incident_class}_p2_3-00", **{"class": incident_class})
    assert game_tv_proof(incident_review, incident) == {
        "id": f"{incident_class}_p2_3-00", "kind": "other", "status": "proven",
        "confidence": 0.90, "escalated": False, "evidence": "visible_incident", "basis": "visual",
    }


@pytest.mark.parametrize(("section", "key", "value"), [
    ("final", "status", "override"),
    ("final", "out_t", 9),
    ("final", "escalated", True),
    ("verdict", "confidence", 0.899),
    ("verdict", "event_visible", False),
    ("verdict", "evidence", []),
    ("verdict", "visible_evidence", {"kind": "visible_goal", "t": 6, "identity": "White #17"}),
    ("verdict", "visible_evidence", {"kind": "visible_incident", "t": 10, "identity": "White #17"}),
    ("a1", "visible_evidence_confirmed", False),
])
def test_game_tv_rejects_unproven_or_changed_penalty_windows(incident_review, section, key, value):
    incident_review[section][key] = value
    assert game_tv_proof(incident_review, FIGHT) is None


def test_game_tv_rejects_even_visually_confirmed_routine_penalties(incident_review):
    assert game_tv_proof(incident_review, dict(FIGHT, **{"class": "minor"})) is None
    assert game_tv_proof(incident_review, dict(FIGHT, time_remaining=None)) is None


def test_game_tv_rejects_penalty_proof_using_escalation_or_cached_override(incident_review):
    escalated = dict(incident_review, escalated_to="escalation")
    assert game_tv_proof(escalated, FIGHT) is None
    incident_review["steps"][1]["cache_override"] = True
    assert game_tv_proof(incident_review, FIGHT) is None


def test_empty_net_candidate_is_chosen_before_review(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    goals = [
        {"type": "goal", "period": 3, "time": "18:19", "video_time": 120, "empty_net": True},
        {"type": "goal", "period": 3, "time": "19:04", "video_time": 200},
    ]
    (data / "matched_events.json").write_text(json.dumps(goals))
    (data / "clips_manifest.json").write_text(json.dumps({"clips": [
        dict(event, before_seconds=32, after_seconds=16, path=f"clips/{index}.mp4")
        for index, event in enumerate(goals)
    ]}))
    [normal, regular] = build_incidents(tmp_path)
    [quick, other] = build_incidents(tmp_path, tv_empty_net_windows=True)
    assert (normal["engine_in"], normal["engine_out"], normal["clip_path"]) == (88, 136, "clips/0.mp4")
    assert (quick["engine_in"], quick["engine_out"], quick["clip_path"]) == (108, 136, None)
    assert other == regular


@pytest.mark.parametrize(("section", "key", "value", "proven"), [
    ("verdict", "confidence", 0.90, True),
    ("verdict", "confidence", 0.899, False),
    ("a1", "agree", False, False),
    ("final", "escalated", True, False),
    ("final", "status", "override", False),
])
def test_reviewed_reel_manifest_only_exports_proven_engine_windows(
    tmp_path, monkeypatch, review, section, key, value, proven
):
    review[section][key] = value
    review["final"].update({"in": 101, "out": 129})
    video = tmp_path / "recording.mp4"
    video.write_bytes(b"reviewed source")
    engine_clip = tmp_path / "engine.mp4"
    engine_clip.write_bytes(b"old extraction")
    incident = dict(INCIDENT, period=1, time_elapsed="8:06", video_time=120,
                    engine_in=100, engine_out=130, rows=[], events=[{"type": "goal"}],
                    clip_path=engine_clip.name, **{"class": "goal"})
    out_dir = tmp_path / "review"

    def cut_fixture(source, start, end, destination):
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(source.read_bytes() + f":{start}-{end}".encode())

    monkeypatch.setattr(apply, "cut_clip", cut_fixture)
    overrides = apply.write_overrides(tmp_path, out_dir, video, [incident], {INCIDENT["id"]: review}, {})
    apply.apply_overrides(tmp_path, out_dir, video, [incident], overrides)
    [clip] = json.loads((out_dir / "reel_main.json").read_text())["clips"]
    if proven:
        assert clip["tv_proof"] == {
            "id": "goal_p1_8-06", "kind": "goal", "evidence": "visible_goal",
            "status": "proven", "confidence": 0.90, "escalated": False, "basis": "visual",
        }
        assert clip["tv_clip_path"] == "review/clips/04_goal_p1_8-06.tv.mp4"
        tv_clip = tmp_path / clip["tv_clip_path"]
        assert tv_clip.read_bytes() == b"reviewed source:100-130"
        assert clip["tv_clip_sha256"] == sha256(b"reviewed source:100-130").hexdigest()
    else:
        assert {"tv_proof", "tv_clip_path", "tv_clip_sha256"}.isdisjoint(clip), (
            f"Remove TV proof fields for {section}.{key}={value!r} via the game_tv_proof gate"
        )
        assert list(out_dir.glob("clips/*.tv.mp4")) == []


# --- official_goal basis (watch-rams#170): shaped like the saved 2026-12-10 Pictou r1/a1 result ---
NAN = float("nan")
OFFICIAL = {"id": "06_goal_p2_19-04", "kind": "goal", "video_time": 2673.35,
            "match": {"confidence": 1.0, "refined_by": "clock_stop", "unreliable": False}}
PROVEN_OFFICIAL = {"id": "goal_p2_19-04", "kind": "goal", "evidence": "visible_goal", "status": "proven",
                   "confidence": 0.7, "escalated": False, "basis": "official_goal"}


@pytest.fixture
def adjusted():
    window = {"status": "override", "in_t": -18.5, "out_t": 3.5, "in": 2666.75, "out": 2688.75, "event_t": -11.9}
    return {
        "source_sha256": "d312", "dispute": "none",
        "engine_window": {"in_t": -32.0, "out_t": 16.0},
        "final": dict(window), "r1_final": dict(window),
        "verdict": {"decision": "adjust", "event_visible": True, "event_t": -11.9, "confidence": 0.86, "evidence": []},
        "a1": {"agree": True, "visible_evidence_confirmed": False, "objections": [], "confidence": 0.7},
        "steps": [{"step": "r1", "valid": True}, {"step": "a1", "valid": True}],
    }


def window(r, in_t=None, out_t=None, event_t=None):
    for key in ("final", "r1_final"):
        r[key].update({k: v for k, v in (("in_t", in_t), ("out_t", out_t)) if v is not None})
    if event_t is not None:
        r["verdict"]["event_t"] = r["final"]["event_t"] = event_t


def test_official_goal_adjust_and_agree_is_proven(adjusted):
    assert game_tv_proof(adjusted, OFFICIAL) == PROVEN_OFFICIAL


def test_official_goal_confidence_is_the_lower_of_reviewer_and_adversary(adjusted):
    adjusted["a1"]["confidence"] = 0.95
    assert game_tv_proof(adjusted, OFFICIAL)["confidence"] == 0.86


@pytest.mark.parametrize("change", [
    lambda r: r["verdict"].update(decision="relocate"),
    lambda r: r["verdict"].update(decision="drop"),
    lambda r: r["verdict"].update(event_visible=False),
    lambda r: r["verdict"].update(confidence=0.69),
    lambda r: window(r, out_t=30.0, event_t=20.0),
    lambda r: window(r, in_t=-30.0, event_t=-20.0),
    lambda r: r["a1"].update(agree=False),
    lambda r: r["a1"].update(objections=["window starts after the shot"]),
    lambda r: r["a1"].update(confidence=0.69),
    lambda r: r["r1_final"].update(out_t=5.0),
    lambda r: r["r1_final"].update(in_t=-17.0),
    lambda r: r["steps"][1].update(valid=False),
    lambda r: r["steps"][0].update(cache_override=True),
    lambda r: r.update(escalated_to="glm"),
    lambda r: r.update(dispute="held_for_human"),
    lambda r: r["final"].update(status="held_for_human"),
    lambda r: r.update(source_sha256=None),
    lambda r: window(r, event_t=NAN),
    lambda r: r["verdict"].update(confidence=NAN),
    lambda r: r["a1"].update(confidence=NAN),
    lambda r: window(r, in_t=NAN),
])
def test_official_goal_holds_unsafe_goals(adjusted, change):
    change(adjusted)
    assert game_tv_proof(adjusted, OFFICIAL) is None


@pytest.mark.parametrize(("event_t", "proven"), [
    (-18.5 + 2.9, False),  # lead under 3 s
    (-15.0, True),  # lead 3.5 s, 15.0 s from the anchor is the limit
    (3.5 - 1.4, False),    # tail under 1.5 s
    (3.5 - 1.5, True),
])
def test_official_goal_event_at_the_window_edge(adjusted, event_t, proven):
    window(adjusted, event_t=event_t)
    assert (game_tv_proof(adjusted, OFFICIAL) is not None) is proven


@pytest.mark.parametrize("match", [
    {"confidence": 0.3, "unreliable": True},
    {"confidence": 0.3, "unreliable": False},
    {"confidence": 1.0, "unreliable": True},
    {"confidence": NAN, "unreliable": False},
    {"confidence": None, "unreliable": False},
    None,
])
def test_official_goal_needs_a_trusted_hockeytech_match(adjusted, match):
    incident = dict(OFFICIAL, match=match) if match is not None else {"id": OFFICIAL["id"], "kind": "goal"}
    assert game_tv_proof(adjusted, incident) is None


def test_official_goal_needs_a_video_time(adjusted):
    assert game_tv_proof(adjusted, dict(OFFICIAL, video_time=None)) is None


def _escalated(r, flag=True):
    r.update(dispute="resolved_by_escalation", escalated_to="glm", final=dict(r["final"], escalated=flag),
             a1={"agree": False, "objections": ["x"], "confidence": 0.9},
             steps=[{"step": s, "valid": s != "a2"} for s in ("r1", "a1", "r2", "a2", "r3")])
    return r


def test_official_goal_resolved_by_valid_escalation_is_proven_and_escalated(adjusted):
    assert game_tv_proof(_escalated(adjusted), OFFICIAL) == dict(PROVEN_OFFICIAL, confidence=0.86, escalated=True)


def test_official_goal_escalation_still_needs_a_visible_goal_inside_the_window(adjusted):
    adjusted["verdict"]["event_visible"] = False
    assert game_tv_proof(_escalated(adjusted), OFFICIAL) is None


def test_official_goal_escalation_needs_a_valid_r3(adjusted):
    _escalated(adjusted)["steps"][-1]["valid"] = False
    assert game_tv_proof(adjusted, OFFICIAL) is None


def test_official_goal_escalation_flag_mismatch_is_not_proven(adjusted):
    assert game_tv_proof(_escalated(adjusted, flag=False), OFFICIAL) is None
    adjusted["dispute"] = "none"
    adjusted["final"]["escalated"] = True
    assert game_tv_proof(adjusted, OFFICIAL) is None


def test_official_goal_never_proves_penalties(adjusted):
    fight = dict(FIGHT, match={"confidence": 1.0, "unreliable": False}, video_time=10)
    assert game_tv_proof(adjusted, fight) is None


def test_visual_keep_path_is_unchanged_and_tagged_visual(review):
    proof = game_tv_proof(review, dict(INCIDENT, match=OFFICIAL["match"], video_time=1))
    assert proof == {"id": "goal_p1_8-06", "kind": "goal", "evidence": "visible_goal", "status": "proven",
                     "confidence": 0.94, "escalated": False, "basis": "visual"}


def test_override_goal_exports_its_reviewed_window_with_proof(tmp_path, monkeypatch, adjusted):
    video = tmp_path / "recording.mp4"
    video.write_bytes(b"reviewed source")
    incident = dict(OFFICIAL, period=2, time_elapsed="19:04", engine_in=2653.25, engine_out=2701.25,
                    rows=[], events=[{"type": "goal"}], clip_path=None, **{"class": "goal"})
    adjusted["final"].update({"in": 2666.75, "out": 2688.75})
    out_dir = tmp_path / "review"

    def cut_fixture(source, start, end, destination):
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(source.read_bytes() + f":{start}-{end}".encode())

    monkeypatch.setattr(apply, "cut_clip", cut_fixture)
    overrides = apply.write_overrides(tmp_path, out_dir, video, [incident], {OFFICIAL["id"]: adjusted}, {})
    apply.apply_overrides(tmp_path, out_dir, video, [incident], overrides)
    [clip] = json.loads((out_dir / "reel_main.json").read_text())["clips"]
    body = b"reviewed source:2666.75-2688.75"
    assert clip["review_status"] == "override"
    assert clip["tv_proof"] == PROVEN_OFFICIAL
    assert clip["tv_clip_path"] == "review/clips/06_goal_p2_19-04.tv.mp4"
    assert (tmp_path / clip["tv_clip_path"]).read_bytes() == body
    assert clip["tv_clip_sha256"] == sha256(body).hexdigest()

import copy

import pytest

from clip_review.apply import game_tv_proof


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


def test_game_tv_proof_requires_a_cited_live_incident_and_valid_corroboration(review):
    assert game_tv_proof(review, INCIDENT) == {
        "id": "goal_p1_8-06", "kind": "goal", "status": "proven",
        "confidence": 0.94, "escalated": False, "evidence": "visible_goal",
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

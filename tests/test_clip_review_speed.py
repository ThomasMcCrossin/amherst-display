import fcntl
import json
import subprocess
import sys
import threading
from pathlib import Path

import pytest
from PIL import Image

from clip_review import packet, review
from clip_review.apply import game_tv_proof
from scripts import review_game

FIXTURES = Path(__file__).parent / "fixtures" / "clip_review_escalation"


def read_json(path):
    return json.loads(path.read_text())


def test_build_packets_bounds_decodes_and_resumes_each_incident(tmp_path, monkeypatch):
    data = tmp_path / "data"
    data.mkdir()
    video = tmp_path / "video.mp4"
    video.write_bytes(b"source a")
    events = [{"type": "goal", "period": 1, "time": time, "video_time": at}
              for time, at in [("1:17", 6), ("2:13", 100), ("8:06", 198.5)]]
    (data / "matched_events.json").write_text(json.dumps(events))
    monkeypatch.setattr(packet, "video_duration", lambda _: 200)
    decodes = []
    simultaneous = threading.Barrier(2)
    wide_count = 0
    active = 0
    peak = 0
    counter_lock = threading.Lock()

    def extract(_video, start, end, step):
        nonlocal wide_count, active, peak
        with counter_lock:
            active += 1
            peak = max(peak, active)
            decodes.append((start, end, step))
            if step == 1:
                wide_count += 1
            wait = step == 1 and wide_count <= 2
        try:
            if wait:
                simultaneous.wait(timeout=5)
            return [(start, Image.new("RGB", (16, 9))), (end, Image.new("RGB", (16, 9)))]
        finally:
            with counter_lock:
                active -= 1

    monkeypatch.setattr(packet.frames, "extract", extract)

    def build(workers=2):
        return packet.build_packets(tmp_path, video, data / "packets", packet_workers=workers)["packets"]

    packets = build(9)
    assert peak == 2
    assert list(packets) == ["01_goal_p1_1-17", "02_goal_p1_2-13", "03_goal_p1_8-06"]
    assert sorted(decodes) == [
        (0, 8, 0.5), (0, 46, 1.0), (25, 140, 1.0),
        (90, 102, 0.5), (123.5, 200, 1.0), (188.5, 200, 0.5),
    ]
    assert all((pk / s["path"]).is_file() for pk in packets.values()
               for s in read_json(pk / "incident.json")["goal_focus_sheets"])
    decodes.clear()
    assert build() == packets
    assert decodes == []
    first = packets["01_goal_p1_1-17"]
    (first / read_json(first / "incident.json")["goal_focus_sheets"][0]["path"]).unlink()
    assert build() == packets
    assert decodes == [(0, 8, 0.5)]
    decodes.clear()
    video.write_bytes(b"source b")
    assert build() == packets
    assert len(decodes) == 6

    make_sheets = packet.frames.make_sheets

    def no_focus(images, anchor, destination, name, **kwargs):
        if name == "goal_focus":
            raise OSError("supplemental output unavailable")
        return make_sheets(images, anchor, destination, name, **kwargs)

    video.write_bytes(b"source c")
    monkeypatch.setattr(packet.frames, "make_sheets", no_focus)
    assert build() == packets
    first_doc = read_json(first / "incident.json")
    assert first_doc["goal_focus_sheets"] == []
    assert [(s["from"], s["to"]) for s in first_doc["coarse_sheets"]] == [(-6, 40)]


class Reviewer:
    name = "first"

    def __init__(self, *, refresh_first=False):
        self.refresh_first = refresh_first

    def identity(self):
        return self.name

    def review(self, packet_path, out_path, **kwargs):
        verdict = read_json(FIXTURES / "r1.json")
        if out_path.stem != "r1" or not self.refresh_first:
            verdict.update(decision="keep", in_t=None, out_t=None, confidence=0.90,
                           visible_evidence={"kind": "visible_goal", "t": -12.5, "identity": "White #17 scores the go-ahead goal"})
        out_path.write_text(json.dumps(verdict))
        return {"verdict": verdict}


class Adversary:
    name = "second"

    def __init__(self, *, first_dispute=False, timeout=False, objection=None):
        self.first_dispute = first_dispute
        self.timeout = timeout
        self.objection = objection
        self.inputs = []

    def identity(self):
        return self.name

    def adversary(self, packet_path, out_path, adv_input, retry_note):
        self.inputs.append(read_json(adv_input))
        verdict = read_json(FIXTURES / "a1.json")
        if not (self.first_dispute and out_path.stem == "a1"):
            verdict.update(agree=True, objections=[], visible_evidence_confirmed=True)
        elif self.objection:
            verdict["objections"][0]["detail"] = self.objection
        out_path.write_text(json.dumps(verdict))
        return {"verdict": verdict, "error": "agent timed out" if self.timeout else None}


@pytest.fixture
def incident(tmp_path, monkeypatch):
    doc = dict(read_json(FIXTURES / "incident.json"), source_sha256="video-content", anchor=60)
    (tmp_path / "incident.json").write_text(json.dumps(doc))
    extracted, grabs = [], []

    def extract(video, start, end, step):
        extracted.append((start, end, step))
        return [(start, Image.new("RGB", (16, 9))), (end, Image.new("RGB", (16, 9)))]

    def grab(video, at):
        grabs.append(at)
        return Image.new("RGB", (960, 540))

    monkeypatch.setattr(review.frames, "extract", extract)
    monkeypatch.setattr(review.frames, "grab", grab)
    return tmp_path, doc, extracted, grabs


def test_adversary_gets_exact_frame_and_reuses_wide_window_and_verdicts(incident):
    path, doc, extracted, grabs = incident
    adversary = Adversary(first_dispute=True)
    result = review.review_incident(path, Reviewer(), adversary)
    first, second = adversary.inputs
    assert (first["final_in_t"], first["final_out_t"]) == (-32, 16)
    assert first["final_sheets"] == second["final_sheets"]
    assert extracted == [(26, 78, 1.5), (45.5, 49.5, 0.5), (45.5, 49.5, 0.5)]
    assert grabs == [47.5, 47.5]
    assert second["claim_frame"]["t"] == -12.5
    with Image.open(second["claim_frame"]["path"]) as image:
        assert image.size == (960, 540)
    proof = game_tv_proof(result, {"id": doc["incident_id"], "kind": "goal"})
    assert (result["dispute"], proof["status"], proof["confidence"]) == ("resolved_by_second_review", "proven", 0.90)

    extracted.clear()
    grabs.clear()
    restarted = Adversary()
    same = review.review_incident(path, Reviewer(), restarted)
    assert same["verdict"] == result["verdict"]
    assert [step["cached"] for step in same["steps"]] == [True] * 4
    assert (restarted.inputs, extracted, grabs) == ([], [], [])

    doc["source_sha256"] = "different-source"
    (path / "incident.json").write_text(json.dumps(doc))
    changed = review.review_incident(path, Reviewer(), restarted)
    assert [step["cached"] for step in changed["steps"]] == [False, False]
    assert grabs == [47.5]


def test_timed_out_adversary_cannot_admit_a_clip_or_poison_resume(incident):
    path, doc, _, _ = incident
    adversary = Adversary(timeout=True)
    result = review.review_incident(path, Reviewer(), adversary, attempts=1)
    assert result["final"]["status"] == "held_for_human"
    assert result["final"]["adversary_error"] == "agent timed out"
    assert result["a1"] is None
    event = {"id": doc["incident_id"], "kind": "goal"}
    assert game_tv_proof(result, event) is None
    result = review.review_incident(path, Reviewer(), Adversary(), attempts=1)
    assert [step["cached"] for step in result["steps"]] == [True, False]
    assert game_tv_proof(result, event)["status"] == "proven"


def test_penalty_adversary_gets_the_live_claim_frame_inside_the_kept_window(incident):
    path, doc, extracted, grabs = incident
    incident_id = "08_fight_p1_8-06"
    doc.update(incident_id=incident_id, kind="penalty", **{"class": "fight"})
    doc["engine_window"].update(in_t=-30, out_t=45)
    doc["bounds"].update(engine_in=-30, engine_out=45)
    (path / "incident.json").write_text(json.dumps(doc))

    class FightReviewer(Reviewer):
        def review(self, packet_path, out_path, **kwargs):
            verdict = read_json(FIXTURES / "r1.json")
            verdict.update(
                incident_id=incident_id, decision="keep", in_t=None, out_t=None, confidence=0.90,
                visible_evidence={"kind": "visible_incident", "t": 12.5, "identity": "White #17 grappling with red #8"},
                evidence=[{"t": 12.5, "what": "Both drop their gloves and grab jerseys"}],
            )
            out_path.write_text(json.dumps(verdict))
            return {"verdict": verdict}

    class FightAdversary(Adversary):
        def adversary(self, packet_path, out_path, adv_input, retry_note):
            result = super().adversary(packet_path, out_path, adv_input, retry_note)
            result["verdict"]["incident_id"] = incident_id
            out_path.write_text(json.dumps(result["verdict"]))
            return result

    adversary = FightAdversary()
    result = review.review_incident(path, FightReviewer(), adversary)
    [evidence] = adversary.inputs
    assert (evidence["final_in_t"], evidence["final_out_t"]) == (-30, 45)
    assert extracted == [(28, 107, 2.5), (70.5, 74.5, 0.5)]
    assert (grabs, evidence["claim_frame"]["t"]) == ([72.5], 12.5)
    with Image.open(evidence["claim_frame"]["path"]) as image:
        assert image.size == (960, 540)
    assert game_tv_proof(result, {"id": incident_id, "kind": "penalty", "class": "fight"}) == {
        "id": "fight_p1_8-06", "kind": "other", "status": "proven", "confidence": 0.90,
        "escalated": False, "evidence": "visible_incident", "basis": "visual",
    }


def test_optional_closeups_can_fail_without_losing_wide_evidence(incident, monkeypatch):
    path, _, _, _ = incident
    extract = review.frames.extract

    def no_closeup(*args):
        raise subprocess.CalledProcessError(1, "ffmpeg")

    monkeypatch.setattr(review.frames, "extract", lambda *args: no_closeup() if args[-1] == 0.5 else extract(*args))
    monkeypatch.setattr(review.frames, "grab", no_closeup)
    adversary = Adversary()
    result = review.review_incident(path, Reviewer(), adversary)
    [evidence] = adversary.inputs
    assert [(s["from"], s["to"]) for s in evidence["final_sheets"]] == [(-34, 18)]
    assert (evidence["focus_sheets"], evidence["claim_frame"]) == ([], None)
    assert (result["final"]["status"], result["dispute"]) == ("keep", "none")


def test_second_review_cache_uses_objection_content(incident):
    path, doc, _, _ = incident
    objection = path / "objection.json"
    for detail in ("starts after possession change", "misses the celebration"):
        objection.write_text(json.dumps({"detail": detail}))
        result = review.run_role(Reviewer(), "reviewer", path, path, "r2", doc, objection_path=objection)
        assert (result["cached"], result["verdict"]["decision"]) == (False, "keep")
    assert review.run_role(Reviewer(), "reviewer", path, path, "r2", doc, objection_path=objection)["cached"]


def test_new_first_verdict_refreshes_second_round_with_same_objection(incident):
    path, _, _, _ = incident
    original = review.review_incident(path, Reviewer(), Adversary(first_dispute=True))
    (path / "out" / "first" / "run1" / "r1.meta.json").unlink()
    refreshed = review.review_incident(path, Reviewer(refresh_first=True), Adversary(first_dispute=True))

    assert original["r1_final"]["status"] == "keep"
    assert refreshed["r1_final"]["status"] == "override"
    assert refreshed["a1"]["objections"] == original["a1"]["objections"]
    assert [step["cached"] for step in refreshed["steps"]] == [False] * 4
    assert refreshed["dispute"] == "resolved_by_second_review"


def test_changed_objection_cannot_reuse_a_dispute_even_in_bakeoff_mode(incident, monkeypatch):
    path, _, _, _ = incident
    original = review.review_incident(path, Reviewer(), Adversary(first_dispute=True))
    (path / "out" / "first" / "run1" / "adv-second" / "a1.meta.json").unlink()
    monkeypatch.setenv("CLIP_REVIEW_CACHE_ANY", "1")
    text = "At +12s the scorer is still next to the bench celebrating"
    refreshed = review.review_incident(path, Reviewer(), Adversary(first_dispute=True, objection=text))

    assert refreshed["a1"]["objections"][0]["detail"] == text
    assert original["a1"]["objections"] != refreshed["a1"]["objections"]
    assert [step["cached"] for step in refreshed["steps"]] == [True, False, False, False]
    assert refreshed["dispute"] == "resolved_by_second_review"


def test_cli_refuses_writing_review_directory_already_in_use(tmp_path, monkeypatch, capsys):
    data = tmp_path / "data"
    out = data / "review"
    out.mkdir(parents=True)
    (data / "matched_events.json").write_text("[]")
    video = tmp_path / "video.mp4"
    video.write_bytes(b"video")
    (out / "summary.json").write_text('{"kept": true}')
    monkeypatch.setattr(sys, "argv", ["review_game.py", "--game-dir", str(tmp_path), "--video", str(video),
                                      "--backend", "api"])
    with (out / ".review.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        assert review_game.main() == 75
    assert capsys.readouterr().err.strip() == f"review already running in {out}"
    assert read_json(out / "summary.json") == {"kept": True}

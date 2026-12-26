import numpy as np

import scorebug_detect


def _patch(monkeypatch, hits, vision_choice=None):
    monkeypatch.setattr(scorebug_detect, "sample_frames", lambda *a, **k: [np.zeros((10, 10, 3), np.uint8)] * 8)
    monkeypatch.setattr(scorebug_detect, "ocr_vote", lambda frames, profiles, engine=None: {
        p.profile_id: hits.get(p.profile_id, 0) for p in profiles})
    calls = []

    def fake_vision(frames, profiles):
        calls.append(True)
        return vision_choice, {"answer": {"choice": vision_choice}}

    monkeypatch.setattr(scorebug_detect, "vision_choose", fake_vision)
    return calls


def test_clear_ocr_winner_skips_vision(monkeypatch):
    calls = _patch(monkeypatch, {"mhl_flo_stacked_topleft": 7, "mhl_yarmouth_home": 1})
    profile, report = scorebug_detect.detect_scorebug_profile("game.mp4")
    assert profile.profile_id == "mhl_flo_stacked_topleft"
    assert report["method"] == "ocr_vote"
    assert not calls


def test_weak_ocr_falls_back_to_vision(monkeypatch):
    calls = _patch(monkeypatch, {"mhl_flo_strip": 2, "flo_legacy_right_banner": 1}, vision_choice="mhl_flo_strip")
    profile, report = scorebug_detect.detect_scorebug_profile("game.mp4")
    assert profile.profile_id == "mhl_flo_strip"
    assert report["method"] == "vision"
    assert calls


def test_close_ocr_vote_asks_vision(monkeypatch):
    # 09-12 Grand Falls: the Summerside crop also reads the Flo strip's clock block.
    calls = _patch(monkeypatch, {"mhl_summerside_home_banner": 4, "mhl_flo_strip": 3}, vision_choice="mhl_flo_strip")
    profile, report = scorebug_detect.detect_scorebug_profile("game.mp4")
    assert profile.profile_id == "mhl_flo_strip"
    assert report["method"] == "vision"
    assert calls


def test_close_ocr_vote_keeps_the_leader_without_vision(monkeypatch):
    _patch(monkeypatch, {"mhl_summerside_home_banner": 4, "mhl_flo_strip": 3}, vision_choice=None)
    profile, report = scorebug_detect.detect_scorebug_profile("game.mp4")
    assert profile.profile_id == "mhl_summerside_home_banner"
    assert report["method"] == "ocr_vote_close"


def test_high_confidence_vision_with_zero_ocr_hits_does_not_override_ocr_leader(monkeypatch):
    # Spring games 3 & 5 (#21): Summerside banner had OCR hits, while vision guessed
    # mhl_flo_stacked_topleft at 0.95 with 0 OCR hits. Keep the OCR-supported leader.
    monkeypatch.setattr(scorebug_detect, "sample_frames", lambda *a, **k: [np.zeros((10, 10, 3), np.uint8)] * 8)
    monkeypatch.setattr(scorebug_detect, "ocr_vote", lambda frames, profiles, engine=None: {
        p.profile_id: {"mhl_summerside_home_banner": 4, "mhl_flo_strip": 3}.get(p.profile_id, 0) for p in profiles})

    def fake_vision(frames, profiles):
        return "mhl_flo_stacked_topleft", {
            "answer": {"choice": "mhl_flo_stacked_topleft", "confidence": 0.95}}

    monkeypatch.setattr(scorebug_detect, "vision_choose", fake_vision)
    profile, report = scorebug_detect.detect_scorebug_profile("game.mp4")
    assert profile.profile_id == "mhl_summerside_home_banner"
    assert report["method"] == "ocr_vote_close"
    assert report["vision_rejected"] == {
        "choice": "mhl_flo_stacked_topleft",
        "confidence": 0.95,
        "ocr_hits": 0,
    }


def test_low_confidence_vision_with_no_ocr_hits_stays_undecided(monkeypatch):
    # Game 5146: every layout read 0, and deepseek picked flo_corner_period_first at 0.65.
    monkeypatch.setattr(scorebug_detect, "sample_frames", lambda *a, **k: [np.zeros((10, 10, 3), np.uint8)] * 8)
    monkeypatch.setattr(scorebug_detect, "ocr_vote", lambda frames, profiles, engine=None: {
        p.profile_id: 0 for p in profiles})

    def fake_vision(frames, profiles):
        return "flo_corner_period_first", {
            "answer": {"choice": "flo_corner_period_first", "confidence": 0.65}}

    monkeypatch.setattr(scorebug_detect, "vision_choose", fake_vision)
    profile, report = scorebug_detect.detect_scorebug_profile("game.mp4")
    assert profile is None
    assert report["method"] == "undecided"
    assert report["vision_rejected"]["choice"] == "flo_corner_period_first"
    assert report["vision_rejected"]["confidence"] == 0.65


def test_high_confidence_vision_is_kept_when_ocr_misses(monkeypatch):
    monkeypatch.setattr(scorebug_detect, "sample_frames", lambda *a, **k: [np.zeros((10, 10, 3), np.uint8)] * 8)
    monkeypatch.setattr(scorebug_detect, "ocr_vote", lambda frames, profiles, engine=None: {
        p.profile_id: 0 for p in profiles})

    def fake_vision(frames, profiles):
        return "flo_corner_clock_right", {
            "answer": {"choice": "flo_corner_clock_right", "confidence": 0.91}}

    monkeypatch.setattr(scorebug_detect, "vision_choose", fake_vision)
    profile, report = scorebug_detect.detect_scorebug_profile("game.mp4")
    assert profile.profile_id == "flo_corner_clock_right"
    assert report["method"] == "vision"
    assert report["vision_confidence"] == 0.91


def test_undecided_returns_none(monkeypatch):
    _patch(monkeypatch, {}, vision_choice=None)
    profile, report = scorebug_detect.detect_scorebug_profile("game.mp4")
    assert profile is None
    assert report["method"] == "undecided"


def test_every_candidate_layout_has_a_vision_reference():
    for profile in scorebug_detect.candidate_profiles():
        if profile.profile_id.startswith(("mhl_flo_", "flo_corner")):
            assert (scorebug_detect.REFERENCE_DIR / f"{profile.profile_id}.png").exists(), profile.profile_id

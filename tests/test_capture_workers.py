"""The scorebug grabber must not bring back the 8-wide ffmpeg fan-out that OOM'd the host."""

from highlight_extractor.ocr_engine import _capture_worker_count, recovery_broadcast


def test_capture_workers_default_to_two_and_cap_at_three(monkeypatch):
    monkeypatch.delenv("OCR_CAPTURE_WORKERS", raising=False)
    assert _capture_worker_count() == 2
    monkeypatch.setenv("OCR_CAPTURE_WORKERS", "8")
    assert _capture_worker_count() == 3
    monkeypatch.setenv("OCR_CAPTURE_WORKERS", "1")
    assert _capture_worker_count() == 1
    monkeypatch.setenv("OCR_CAPTURE_WORKERS", "0")
    assert _capture_worker_count() == 1
    monkeypatch.setenv("OCR_CAPTURE_WORKERS", "nope")
    assert _capture_worker_count() == 2


def test_failed_pin_retries_on_the_layout_the_probe_actually_read():
    assert recovery_broadcast(
        "flo_corner_period_first",
        "flo_corner_clock_right",
        success_rate=0.0005,
        min_success=0.05,
    ) == "flo_corner_clock_right"


def test_failed_pin_falls_back_to_auto_when_the_probe_names_nothing_new():
    assert recovery_broadcast(
        "flo_corner_period_first",
        "flo_corner_period_first",
        success_rate=0.0005,
        min_success=0.05,
    ) == "auto"
    assert recovery_broadcast(
        "flo_corner_period_first",
        "not-a-layout",
        success_rate=0.0,
        min_success=0.05,
    ) == "auto"


def test_healthy_pin_stays_when_the_probe_agrees():
    assert recovery_broadcast(
        "flo_corner_clock_right",
        "flo_corner_clock_right",
        success_rate=0.4,
        min_success=0.05,
    ) == "flo_corner_clock_right"

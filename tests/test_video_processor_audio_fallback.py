"""Regression tests for truncated-audio clip encoding and signal-kill handling (watch-rams#166)."""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from clip_review import apply
from highlight_extractor import video_processor as vp_mod
from highlight_extractor.video_processor import VideoProcessor


def _cfg(**overrides):
    defaults = dict(
        OUTPUT_CODEC="libx264",
        OUTPUT_PRESET="veryfast",
        OUTPUT_CRF=18,
        OUTPUT_AUDIO_CODEC="aac",
        OUTPUT_AUDIO_BITRATE="192k",
        OUTPUT_AUDIO_SAMPLE_RATE=48000,
        OUTPUT_PIXEL_FORMAT="yuv420p",
        OUTPUT_THREADS=None,
        OVERLAY_ENABLED=True,
        OVERLAY_DURATION_SECONDS=5.0,
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def _ffprobe_json(streams, fmt_duration=None):
    payload = {"streams": streams}
    if fmt_duration is not None:
        payload["format"] = {"duration": str(fmt_duration)}
    return json.dumps(payload)


def _assert_inputs_precede_outputs(cmd: list[str]) -> None:
    last_input = max(i for i, tok in enumerate(cmd) if tok == "-i")
    first_output = min(i for i, tok in enumerate(cmd) if tok in {"-filter_complex", "-map"})
    assert last_input < first_output, f"all -i inputs must precede -filter_complex/-map: {cmd}"


def test_window_past_truncated_audio_substitutes_anullsrc_with_overlay(tmp_path, monkeypatch):
    video = tmp_path / "recording.mp4"
    overlay = tmp_path / "overlay.png"
    out = tmp_path / "clip.mp4"

    probes = []
    calls = []

    def fake_probe(cmd, text=True):
        probes.append(cmd)
        return _ffprobe_json([{"start_time": "0.000000", "duration": "126.122667"}], 2570.55)

    def fake_run(cmd, check=True, capture_output=True, text=True):
        calls.append(cmd)
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(vp_mod.subprocess, "check_output", fake_probe)
    monkeypatch.setattr(vp_mod.subprocess, "run", fake_run)

    vp = VideoProcessor(video, _cfg())
    vp._write_source_segment(712.0, 726.0, out, overlay_png=overlay, overlay_seconds=5.0)
    vp._write_source_segment(2241.3, 2255.3, tmp_path / "clip2.mp4")

    assert len(probes) == 1, "audio span probe should be cached per VideoProcessor"
    assert len(calls) == 2

    cmd_overlay = calls[0]
    _assert_inputs_precede_outputs(cmd_overlay)
    assert "-f" in cmd_overlay and "lavfi" in cmd_overlay
    assert "anullsrc=channel_layout=stereo:sample_rate=48000" in cmd_overlay
    assert "-shortest" in cmd_overlay
    assert cmd_overlay[cmd_overlay.index("-map") + 1] == "[v]"
    assert "2:a:0" in cmd_overlay
    assert "0:a?" not in cmd_overlay

    cmd_plain = calls[1]
    _assert_inputs_precede_outputs(cmd_plain)
    assert "anullsrc=channel_layout=stereo:sample_rate=48000" in cmd_plain
    assert "-shortest" in cmd_plain
    assert "1:a:0" in cmd_plain
    assert "0:a?" not in cmd_plain


def test_window_straddling_audio_end_also_uses_anullsrc(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(
        vp_mod.subprocess,
        "check_output",
        lambda cmd, text=True: _ffprobe_json([{"start_time": "0.0", "duration": "126.12"}], 2570.55),
    )
    monkeypatch.setattr(
        vp_mod.subprocess,
        "run",
        lambda cmd, **kw: calls.append(cmd) or subprocess.CompletedProcess(cmd, 0),
    )

    vp = VideoProcessor(tmp_path / "recording.mp4", _cfg())
    vp._write_source_segment(120.0, 134.0, tmp_path / "straddle.mp4")

    cmd = calls[0]
    assert "anullsrc=channel_layout=stereo:sample_rate=48000" in cmd
    assert "-shortest" in cmd
    assert "1:a:0" in cmd
    assert "0:a?" not in cmd


def test_window_inside_audio_duration_keeps_source_audio(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(
        vp_mod.subprocess,
        "check_output",
        lambda cmd, text=True: _ffprobe_json([{"start_time": "0.0", "duration": "126.12"}], 2570.55),
    )
    monkeypatch.setattr(
        vp_mod.subprocess,
        "run",
        lambda cmd, **kw: calls.append(cmd) or subprocess.CompletedProcess(cmd, 0),
    )

    vp = VideoProcessor(tmp_path / "recording.mp4", _cfg())
    vp._write_source_segment(60.0, 74.0, tmp_path / "inside.mp4", overlay_png=tmp_path / "ov.png", overlay_seconds=5.0)

    cmd = calls[0]
    _assert_inputs_precede_outputs(cmd)
    assert "0:a?" in cmd
    assert "lavfi" not in cmd
    assert "-shortest" not in cmd


def test_missing_audio_stream_uses_anullsrc_and_probe_error_falls_back(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(
        vp_mod.subprocess,
        "run",
        lambda cmd, **kw: calls.append(cmd) or subprocess.CompletedProcess(cmd, 0),
    )

    # No audio stream -> silence
    monkeypatch.setattr(vp_mod.subprocess, "check_output", lambda cmd, text=True: _ffprobe_json([], 100.0))
    vp_silent = VideoProcessor(tmp_path / "silent.mp4", _cfg())
    vp_silent._write_source_segment(10.0, 24.0, tmp_path / "s.mp4")
    assert "anullsrc=channel_layout=stereo:sample_rate=48000" in calls[0]
    assert "0:a?" not in calls[0]

    # Container omits per-stream duration, falls back to format duration -> keep source audio
    monkeypatch.setattr(
        vp_mod.subprocess,
        "check_output",
        lambda cmd, text=True: _ffprobe_json([{"start_time": "0.0", "duration": "N/A"}], 100.0),
    )
    vp_na = VideoProcessor(tmp_path / "mkv.mkv", _cfg())
    vp_na._write_source_segment(10.0, 24.0, tmp_path / "na.mp4")
    assert "0:a?" in calls[1]
    assert "lavfi" not in calls[1]

    # ffprobe fails -> conservative fallback keeps source audio mapping
    def fail_probe(cmd, text=True):
        raise subprocess.CalledProcessError(1, cmd)

    monkeypatch.setattr(vp_mod.subprocess, "check_output", fail_probe)
    vp_err = VideoProcessor(tmp_path / "missing.mp4", _cfg())
    vp_err._write_source_segment(10.0, 24.0, tmp_path / "err.mp4")
    assert "0:a?" in calls[2]
    assert "lavfi" not in calls[2]


def test_signal_killed_ffmpeg_does_not_fall_back_to_moviepy(tmp_path, monkeypatch):
    vp = VideoProcessor(tmp_path / "recording.mp4", _cfg())
    vp.video_clip = SimpleNamespace()
    vp.duration = 3000.0
    out = tmp_path / "clip.mp4"
    out.write_bytes(b"")  # partial file created before kill

    monkeypatch.setattr(vp, "_render_overlay_png", lambda text, dest: dest.write_bytes(b"png") or dest)
    monkeypatch.setattr(vp, "_source_audio_covers", lambda start, dur: True)

    def kill_ffmpeg(cmd, **kw):
        raise subprocess.CalledProcessError(-9, cmd, stderr="Killed")

    write_video_calls = []
    monkeypatch.setattr(vp_mod.subprocess, "run", kill_ffmpeg)
    monkeypatch.setattr(vp, "_write_video", lambda clip, path: write_video_calls.append(path))

    result = vp.create_clip(712.0, 726.0, out, overlay_config={"scorer_name": "Coen Miller"})

    assert result is None
    assert write_video_calls == [], "signal-killed ffmpeg must not fall through to MoviePy"
    assert not out.exists(), "partial output from failed ffmpeg should be removed"


def test_signal_killed_concat_reel_does_not_fall_back_to_moviepy(tmp_path, monkeypatch):
    vp = VideoProcessor(tmp_path / "recording.mp4", _cfg())
    out = tmp_path / "reel.mp4"

    def kill_concat(clip_paths, output_path):
        raise RuntimeError("Killed") from subprocess.CalledProcessError(-9, ["ffmpeg"])

    moviepy_calls = []
    monkeypatch.setattr(vp, "_write_concat_reel_ffmpeg", kill_concat)
    monkeypatch.setattr(vp_mod, "VideoFileClip", lambda p: moviepy_calls.append(p))

    assert vp.create_highlights_reel([tmp_path / "c1.mp4"], out) is False
    assert moviepy_calls == []


def test_clip_review_cut_clip_substitutes_anullsrc_past_truncated_audio(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(
        vp_mod.subprocess,
        "check_output",
        lambda cmd, text=True: _ffprobe_json([{"start_time": "0.0", "duration": "126.12"}], 2570.55),
    )
    monkeypatch.setattr(
        apply.subprocess,
        "run",
        lambda cmd, check=True: calls.append(cmd) or subprocess.CompletedProcess(cmd, 0),
    )

    apply.cut_clip(tmp_path / "recording.mp4", 712.0, 726.0, tmp_path / "past.mp4")
    apply.cut_clip(tmp_path / "recording.mp4", 60.0, 74.0, tmp_path / "inside.mp4")

    past_cmd, inside_cmd = calls
    _assert_inputs_precede_outputs(past_cmd)
    assert "anullsrc=channel_layout=stereo:sample_rate=48000" in past_cmd
    assert "1:a:0" in past_cmd and "-shortest" in past_cmd
    assert "0:a?" not in past_cmd

    assert "0:a?" in inside_cmd
    assert "lavfi" not in inside_cmd
    assert "-shortest" not in inside_cmd


@pytest.mark.skipif(
    shutil.which("ffmpeg") is None or shutil.which("ffprobe") is None,
    reason="ffmpeg/ffprobe required for real truncated-audio encode test",
)
def test_real_truncated_audio_mp4_encodes_cleanly_past_audio_eof(tmp_path):
    src = tmp_path / "truncated.mp4"
    subprocess.run(
        [
            "ffmpeg", "-v", "error", "-y",
            "-f", "lavfi", "-i", "testsrc2=size=320x180:rate=30:duration=4",
            "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000:duration=1",
            "-map", "0:v:0", "-map", "1:a:0",
            "-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p",
            "-c:a", "aac", "-b:a", "128k",
            str(src),
        ],
        check=True,
    )

    vp = VideoProcessor(src, _cfg(OUTPUT_PRESET="ultrafast"))
    out = tmp_path / "clip_past_eof.mp4"
    vp._write_source_segment(2.0, 3.5, out)

    probe = json.loads(
        subprocess.check_output(
            [
                "ffprobe", "-v", "error",
                "-show_entries", "format=duration:stream=codec_type,duration",
                "-of", "json", str(out),
            ],
            text=True,
        )
    )
    codec_types = {s["codec_type"] for s in probe["streams"]}
    assert codec_types == {"video", "audio"}
    assert 1.1 <= float(probe["format"]["duration"]) <= 1.9

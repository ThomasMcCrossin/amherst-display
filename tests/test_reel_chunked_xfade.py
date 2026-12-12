import json
import subprocess
from pathlib import Path

import pytest
from PIL import Image

import scripts.build_production_highlight_reel as reel

W, H = 160, 90


def _clip(path: Path, seconds: float, freq: int) -> Path:
    subprocess.run(
        ["ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
         "-f", "lavfi", "-i", f"testsrc=size={W}x{H}:rate=30:duration={seconds}",
         "-f", "lavfi", "-i", f"sine=frequency={freq}:sample_rate=48000:duration={seconds}",
         "-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p", "-c:a", "aac",
         "-shortest", str(path)],
        check=True,
    )
    return path


def _probe(path: Path) -> dict:
    out = subprocess.run(
        ["ffprobe", "-v", "error", "-show_entries", "format=duration:stream=codec_type",
         "-of", "json", str(path)], capture_output=True, text=True, check=True).stdout
    return json.loads(out)


def _make(tmp_path: Path, n: int, secs: float = 1.5):
    clips, overlays = [], []
    for i in range(n):
        clips.append(_clip(tmp_path / f"c{i}.mp4", secs, 200 + 50 * i))
        ov = tmp_path / f"o{i}.png"
        Image.new("RGBA", (80, 20), (255, 0, 0, 200)).save(ov)
        overlays.append(ov)
    return clips, overlays


def _build(tmp_path, clips, overlays, secs, **kw):
    out = tmp_path / "out" / "reel.mp4"
    out.parent.mkdir()
    reel._build_reel(
        clip_paths=clips, overlay_paths=overlays, durations=[secs] * len(clips),
        output_path=out, video_size=(W, H), overlay_w=80, overlay_h=20, overlay_margin=4,
        overlay_seconds=1.0, transition_seconds=0.25, fps_expr="30",
        encoder_preset="ultrafast", crf=30, **kw)
    return out


@pytest.mark.parametrize("n", [10, 3])
def test_reel_duration_streams_and_bounded_graph(tmp_path, monkeypatch, n):
    secs = 1.5
    clips, overlays = _make(tmp_path, n, secs)
    cmds = []
    real = reel._run_ffmpeg

    def spy(cmd, **kw):
        cmds.append(list(cmd))
        return real(cmd, **kw)

    monkeypatch.setattr(reel, "_run_ffmpeg", spy)
    out = _build(tmp_path, clips, overlays, secs)

    info = _probe(out)
    kinds = {s["codec_type"] for s in info["streams"]}
    assert {"video", "audio"} <= kinds
    expected = n * secs - (n - 1) * 0.25
    assert float(info["format"]["duration"]) == pytest.approx(expected, abs=0.3)

    clip_inputs = [
        sum(1 for a in c if a == "-i" ) - sum(1 for a in c if a == "-loop")
        for c in cmds
    ]
    assert max(clip_inputs) <= 4
    if n == 10:
        assert len(cmds) > 1
    # intermediates cleaned up
    assert [p.name for p in out.parent.iterdir()] == ["reel.mp4"]


def test_expired_timeout_raises():
    with pytest.raises(TimeoutError):
        reel._run_ffmpeg(["sleep", "30"], timeout=0.5)
